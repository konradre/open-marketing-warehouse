"""The catalog's ``restatement_days`` against each source's re-pull length.

``Report.restatement_days`` is "days back from today the source still revises" (omw/metrics/schema.py), not
the length of the re-pull. The two coincide for Google Ads (30-day conversion lag plus the click day),
LinkedIn (cost settles over the 7 re-pulled days) and Meta (the weekly reconcile covers its 28 days). They
differ on purpose for Search Console (SEMANTICS.md: "The last 3 days are provisional"; the 10-day re-pull is
a safety margin over Google's 2-3 day lag) and GA4 (3 provisional days inside a 7-day re-pull).

The invariant every source must hold: the re-pull covers every day the source still revises, otherwise a
revision past the re-pull is never loaded and the answer is silently stale.
"""

from __future__ import annotations

import re
from pathlib import Path

from omw.metrics import Catalog
from omw.sources.ga4 import RE_PULL_DAYS as GA4_RE_PULL
from omw.sources.google_ads import RE_PULL_DAYS as GOOGLE_ADS_RE_PULL
from omw.sources.linkedin_ads import RE_PULL_DAYS as LINKEDIN_RE_PULL
from omw.sources.meta_ads.cadences import CADENCES as META_CADENCES
from omw.sources.search_console.windows import DAILY_WINDOW_DAYS as SEARCH_CONSOLE_RE_PULL

ROOT = Path(__file__).resolve().parents[3]

RE_PULL: dict[str, int] = {
    "google_ads": GOOGLE_ADS_RE_PULL,
    "ga4": GA4_RE_PULL,
    "linkedin_ads": LINKEDIN_RE_PULL,
    # The longest scheduled re-pull: the weekly reconcile.
    "meta_ads": max(META_CADENCES["daily"], META_CADENCES["weekly"]),
    "search_console": SEARCH_CONSOLE_RE_PULL,
}

# (source, restatement_days, re-pull days): the documented state. A change to either side must update this
# table on purpose.
EXPECTED_PAIRS: set[tuple[str, int, int]] = {
    ("google_ads", 31, 31),
    ("ga4", 3, 7),
    ("linkedin_ads", 7, 7),
    ("meta_ads", 28, 28),
    ("search_console", 3, 10),
}


def _pairs(catalog: Catalog) -> set[tuple[str, int, int]]:
    pairs: set[tuple[str, int, int]] = set()
    for report in catalog.reports.values():
        if report.restatement_days:
            assert report.source in RE_PULL, f"{report.source}: no known re-pull length"
            pairs.add((report.source, report.restatement_days, RE_PULL[report.source]))
    return pairs


def test_every_restating_source_lists_its_restatement_and_re_pull(catalog: Catalog) -> None:
    pairs = _pairs(catalog)
    assert pairs == EXPECTED_PAIRS, sorted(pairs)
    # One restatement length per source: the reports of one source share its revision behaviour.
    assert len({source for source, _, _ in pairs}) == len(pairs), sorted(pairs)


def test_the_re_pull_covers_every_day_the_source_still_revises(catalog: Catalog) -> None:
    for source, restatement, re_pull in _pairs(catalog):
        assert restatement <= re_pull, (source, restatement, re_pull)


def test_search_console_restatement_is_the_documented_three_provisional_days(catalog: Catalog) -> None:
    semantics = (ROOT / "SEMANTICS.md").read_text(encoding="utf-8")
    match = re.search(r"The last (\d+) days are provisional", semantics)
    assert match is not None
    documented = int(match.group(1))
    assert documented == 3
    reports = [r for r in catalog.reports.values() if r.source == "search_console" and not r.snapshot]
    assert reports
    for report in reports:
        assert report.restatement_days == documented, report.key
    # The re-pull stays longer than the provisional window, a margin over Google's 2-3 day lag.
    assert documented < SEARCH_CONSOLE_RE_PULL
