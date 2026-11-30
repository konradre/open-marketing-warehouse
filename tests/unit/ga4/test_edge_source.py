"""GA4 source edge cases: restated days replace their slice, re-runs are idempotent, properties, the sync log.

The destination's ``delete-insert`` merge is modelled in ``_merge``: every stored row whose merge key appears
in the new rows goes, then the new rows go in. A source that yields a key twice in one run therefore stores
the day twice, which is what these tests guard against.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterator, Sequence
from datetime import UTC, date
from pathlib import Path
from typing import Any

import dlt
import pytest

from omw.pipelines.ga4 import EmptyWindowError, row_counts, run_daily
from omw.sources.ga4 import GRAINS, GA4AccessError, ga4
from omw.sources.ga4.grains import MERGE_KEY
from omw.sources.windows import Window
from tests.unit.ga4.conftest import PROPERTY, FakeGA4Client, fixture_rows

WINDOW = Window(date(2026, 10, 1), date(2026, 10, 3))
OTHER_PROPERTY = "987654321"


def _rows(source: Any, grain: str) -> list[dict[str, Any]]:
    return list(source.resources[grain])


def _merge(table: list[dict[str, Any]], new: list[dict[str, Any]]) -> list[dict[str, Any]]:
    keys = {tuple(r[k] for k in MERGE_KEY) for r in new}
    return [r for r in table if tuple(r[k] for k in MERGE_KEY) not in keys] + new


def _identity(grain: str, row: dict[str, Any]) -> tuple[Any, ...]:
    return tuple(row[k] for k in GRAINS[grain].sort_key)


def _pipeline(tmp_path: Path) -> dlt.Pipeline:
    return dlt.pipeline(
        pipeline_name="ga4_edge",
        destination=dlt.destinations.dummy(completed_prob=1.0),
        dataset_name="ga4",
        pipelines_dir=str(tmp_path),
    )


@pytest.mark.parametrize("grain", sorted(GRAINS))
def test_one_run_yields_each_grain_row_once(grain: str, fake_client: FakeGA4Client) -> None:
    rows = _rows(ga4(property_ids=[PROPERTY], client=fake_client, window=WINDOW), grain)
    counts = Counter(_identity(grain, r) for r in rows)
    assert rows and max(counts.values()) == 1


def test_a_restated_day_is_replaced_not_duplicated(fake_client: FakeGA4Client) -> None:
    table = _rows(ga4(property_ids=[PROPERTY], client=fake_client, window=WINDOW), "core")
    fake_client.restated["core"] = fixture_rows("core_restated_2026-10-03")
    table = _merge(table, _rows(ga4(property_ids=[PROPERTY], client=fake_client, window=WINDOW), "core"))
    by_day = Counter(r["date"] for r in table)
    assert by_day == {date(2026, 10, 1): 1, date(2026, 10, 2): 1, date(2026, 10, 3): 1}
    restated = next(r for r in table if r["date"] == date(2026, 10, 3))
    assert restated["sessions"] == 1010 and restated["total_revenue"] == pytest.approx(1040.0)


def test_a_breakdown_row_dropped_by_a_restatement_leaves_the_day(fake_client: FakeGA4Client) -> None:
    table = _rows(ga4(property_ids=[PROPERTY], client=fake_client, window=WINDOW), "channels")
    day = "20261003"
    kept = [r for r in fixture_rows("channels") if r["dimensionValues"][0]["value"] == day][:1]
    fake_client.restated["channels"] = kept
    table = _merge(table, _rows(ga4(property_ids=[PROPERTY], client=fake_client, window=WINDOW), "channels"))
    on_day = [r for r in table if r["date"] == date(2026, 10, 3)]
    assert [r["channel_group"] for r in on_day] == [kept[0]["dimensionValues"][1]["value"]]


@pytest.mark.parametrize("grain", sorted(GRAINS))
def test_rerunning_the_same_window_is_idempotent(grain: str, fake_client: FakeGA4Client) -> None:
    first = _rows(ga4(property_ids=[PROPERTY], client=fake_client, window=WINDOW), grain)
    second = _rows(ga4(property_ids=[PROPERTY], client=fake_client, window=WINDOW), grain)
    assert first == second
    assert _merge(_merge([], first), second) == second


@pytest.mark.xfail(
    strict=True,
    reason="BUG: property ids are normalised but not de-duplicated: one property is pulled and stored twice",
)
def test_a_property_listed_in_both_forms_is_pulled_once(fake_client: FakeGA4Client) -> None:
    source = ga4(property_ids=[PROPERTY, f"properties/{PROPERTY}"], client=fake_client, window=WINDOW)
    rows = _rows(source, "core")
    assert len(rows) == len({_identity("core", r) for r in rows}) == 3
    assert len(_rows(source, "sync_windows")) == 1


def test_numeric_property_ids_from_config_become_text(fake_client: FakeGA4Client) -> None:
    from_toml: list[Any] = [int(PROPERTY)]  # property_ids = [123456789] in config.toml parses as an int
    source = ga4(property_ids=from_toml, client=fake_client, window=WINDOW)
    rows = _rows(source, "core")
    assert {r["property_id"] for r in rows} == {PROPERTY}
    assert fake_client.calls[0]["property_id"] == PROPERTY


def test_each_property_is_pulled_and_tagged_separately(fake_client: FakeGA4Client) -> None:
    source = ga4(property_ids=[PROPERTY, OTHER_PROPERTY], client=fake_client, window=WINDOW)
    rows = _rows(source, "core")
    assert Counter(r["property_id"] for r in rows) == {PROPERTY: 3, OTHER_PROPERTY: 3}
    assert [c["property_id"] for c in fake_client.calls] == [PROPERTY, OTHER_PROPERTY]
    log = _rows(source, "sync_windows")
    assert sorted(r["property_id"] for r in log) == sorted([PROPERTY, OTHER_PROPERTY])


def test_an_empty_property_list_is_refused(fake_client: FakeGA4Client) -> None:
    with pytest.raises(ValueError, match="property id"):
        ga4(property_ids=[], client=fake_client)


def test_the_default_window_ends_yesterday(fake_client: FakeGA4Client) -> None:
    source = ga4(property_ids=[PROPERTY], client=fake_client, today=date(2026, 10, 5), days=1)
    _rows(source, "core")
    assert fake_client.calls[0]["start"] == fake_client.calls[0]["end"] == date(2026, 10, 4)
    with pytest.raises(ValueError):
        ga4(property_ids=[PROPERTY], client=fake_client, today=date(2026, 10, 5), days=0)


def test_the_window_crosses_a_year_end(fake_client: FakeGA4Client) -> None:
    source = ga4(property_ids=[PROPERTY], client=fake_client, today=date(2027, 1, 2), days=7)
    _rows(source, "core")
    assert fake_client.calls[0]["start"] == date(2026, 12, 26)
    assert fake_client.calls[0]["end"] == date(2027, 1, 1)


def test_the_sync_log_row_records_the_window_and_a_utc_instant(fake_client: FakeGA4Client) -> None:
    source = ga4(property_ids=[PROPERTY], client=fake_client, window=WINDOW, mode="today")
    (row,) = _rows(source, "sync_windows")
    assert row["window_start"] == WINDOW.start and row["window_end"] == WINDOW.end
    assert row["mode"] == "today" and row["property_id"] == PROPERTY
    assert row["loaded_at"].tzinfo is not None and row["loaded_at"].utcoffset() == UTC.utcoffset(None)


class _DeniedSecond(FakeGA4Client):
    def run_report(
        self, property_id: str, start: date, end: date, dimensions: Sequence[str], metrics: Sequence[str]
    ) -> Iterator[dict[str, Any]]:
        if property_id == OTHER_PROPERTY:
            raise GA4AccessError(f"GA4 refused access to property {property_id!r} (HTTP 403)")
        yield from super().run_report(property_id, start, end, dimensions, metrics)


def test_an_access_error_on_any_property_fails_the_run_and_logs_no_sync(tmp_path: Path) -> None:
    pipeline = _pipeline(tmp_path)
    with pytest.raises(Exception) as raised:
        run_daily(
            pipeline,
            today=date(2026, 10, 5),
            property_ids=[PROPERTY, OTHER_PROPERTY],
            client=_DeniedSecond(),
            marts_sql=None,
        )
    chain: list[BaseException] = []
    exc: BaseException | None = raised.value
    while exc is not None:
        chain.append(exc)
        exc = exc.__cause__ or exc.__context__
    assert any(isinstance(e, GA4AccessError) for e in chain)
    assert row_counts(pipeline).get("sync_windows", 0) == 0


def test_a_daily_run_on_an_empty_window_is_a_failure(tmp_path: Path, fake_client: FakeGA4Client) -> None:
    pipeline = _pipeline(tmp_path)
    with pytest.raises(EmptyWindowError):
        run_daily(
            pipeline,
            window=Window(date(2027, 3, 1), date(2027, 3, 7)),
            property_ids=[PROPERTY],
            client=fake_client,
            marts_sql=None,
        )
    assert row_counts(pipeline).get("sync_windows", 0) == 0


def test_a_core_only_run_still_guards_against_an_empty_window(
    tmp_path: Path, fake_client: FakeGA4Client
) -> None:
    pipeline = _pipeline(tmp_path)
    counts = run_daily(
        pipeline, window=WINDOW, property_ids=[PROPERTY], client=fake_client, grains=["core"], marts_sql=None
    )
    assert counts["core"] == 3 and counts["sync_windows"] == 1 and "channels" not in counts


def test_an_hourly_today_run_with_no_rows_is_logged_not_failed(
    tmp_path: Path, fake_client: FakeGA4Client
) -> None:
    pipeline = _pipeline(tmp_path)
    counts = run_daily(
        pipeline,
        window=Window(date(2027, 3, 1), date(2027, 3, 2)),
        mode="today",
        fail_on_empty=False,
        property_ids=[PROPERTY],
        client=fake_client,
        marts_sql=None,
    )
    assert counts.get("core", 0) == 0 and counts["sync_windows"] == 1
