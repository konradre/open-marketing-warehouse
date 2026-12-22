# Merge plan: from `main` to `t27-ruling`

Status: **landed.** `t27-ruling` was squash-merged into `main` as pull request #68, and it is the only branch
of this chain on GitHub; `t21-integrate` to `t26-final-merge` were local working branches and are part of its
history. The page is kept as the record of that landing. What came after is `docs/THREADS.md`, T28. This
page says what each branch on the way from `main` adds,
how far its tests went, which commits wait for the operator's slices ruling, and what that ruling must
decide. The slices design itself is `docs/design/slices-options.md`; the thread entries are
`docs/THREADS.md` (T21 to T25).

## The chain

```
main
 └─ t21-integrate         (98 commits)
     └─ t22-stripe        (4 commits)
         └─ t23-round2-fixes   (111 commits)
             ├─ t24-review              (21 commits)  ─────────────┐
             └─ t24-slices-design       (9 commits)                 │
                 └─ t25-slices-review   (13 commits)  ──────────────┤
                                                                    └─ t26-final-merge (merge + fixes)
                                                                        └─ t27-ruling (the slices ruling)
```

**Land `t27-ruling`, not `t26-final-merge`:** t26 still carries a scoring bug from `t23-round2-fixes`
(18e6dea scored a right number sent with a label as the wrong shape), fixed on t27 in b33a10d.

Every branch is a fast-forward of the one above it, except the fork at `t23-round2-fixes`: `t24-review` and
`t24-slices-design` both start there, and this branch joins them with one `--no-ff` merge.

| Branch | Tip | Adds | Tests (as recorded in its THREADS entry) |
|---|---|---|---|
| `main` | | the reviewed T1-T20 work | 905 passed (aefff3e, as T21 recorded it) |
| `t21-integrate` | cd4d3eb | the round-1 edge tests (`t18-tests-*`) and their fixes (`t19-fix-*`), one merge per area; the slices fixes deferred as strict xfails | 3067 passed, 6 skipped, 21 xfailed |
| `t22-stripe` | 4dd19be | Stripe lifecycle: `cancel_at`, `cancel_at_period_end`, `ended_at` loaded; a churn day after today is a scheduled cancellation; demo canceled subscriptions carry `ended_at`; scripted eval results refreshed | no THREADS entry; not recorded separately (T23 starts from it) |
| `t23-round2-fixes` | d0a021e | round-2 edge tests (119 inputs) and their fixes by area; tests judged wrong corrected or removed; slices still deferred | 4395 passed, 6 skipped, 29 xfailed (11 deferred slices, 18 round-1) |
| `t24-review` | edc89cf | independent review of T21-T23: fixes in eval truth/scoring, metrics (pinned today, shared slugs), backup restore, scheduler fixture resume, demo partial records, checks expiry window, `omw.sources.ids.id_list` for every source's id list; two removed tests restored | 4429 passed, 6 skipped, 27 xfailed |
| `t24-slices-design` | 58eff24 | **slices candidate** (option A): clearing rows for re-pulled days that came back empty, per-account empty-slice failure, LinkedIn split-day cross-check against the account total, `slices-options.md`, and the droppable paused ads/creatives gate as its last commit | 4519 passed, 6 skipped, 12 xfailed |
| `t25-slices-review` | 993c033 | adversarial review of the candidate: findings F1-F8 fixed (Google Ads live gate, LinkedIn run schedule and joined live gate, Meta joined live gate, duplicate LinkedIn ids and answers, capped-window halves, GA4 short paging), O1 and O2 as strict xfails, the verdict | 4543 passed, 6 skipped, 14 xfailed |
| `t26-final-merge` | f1c0bfa | the merge of `t25-slices-review` into `t24-review`, conflicts resolved keeping both sides; LinkedIn ids read through `id_list`; this page | 4580 passed, 6 skipped, 14 xfailed |
| `t27-ruling` | this branch | the operator's slices ruling built (§ "The ruling" below); the eval scoring fix b33a10d; `omw eval rescore`; the seed log names its planned failure | see "Gate on this branch" below |

## Gate on this branch

At the tip of t27-ruling: `uv sync --all-groups`, `ruff check`, `ruff format --check`, `mypy omw` green;
`pytest` **4599 passed, 6 skipped, 9 xfailed** with the integration tests, on a private ClickHouse stack. The
9 strict xfails are T25's O1 (non-atomic ClickHouse merge) and round-1 bugs outside the slices work.

On t26, at ee246c2 (merge plus the LinkedIn id fix): `uv sync --all-groups`, `ruff check`, `ruff format --check`,
`mypy omw` green; `pytest` **4580 passed, 6 skipped, 14 xfailed** with the integration tests, run against a
private ClickHouse stack. The 14 strict xfails are T25's O1 (non-atomic ClickHouse merge) and O2 (a LinkedIn
day still settling), #10 (three cases) and #12, and the round-1 tests still open.

A second full run on the same stack within the hour fails ~35 integration tests with `QUOTA_EXCEEDED`: the
`agent` user's quota allows 1000 queries per hour, and one full run uses most of it. That is the quota doing
its job, not a regression; restart the stack (or wait out the hour) between full runs.

## Commits that depend on the slices ruling

All 22 commits of `t23-round2-fixes..t25-slices-review` are the slices candidate and its review. Nothing in
`t24-review` depends on them. If the operator rejects the candidate, merge `t24-review` alone (it is a
fast-forward of `t23-round2-fixes`) and leave both slices branches out; the 11 deferred-slices strict xfails
of T23 then stay as they are.

From `t24-slices-design` (the candidate):

| Hash | Subject |
|---|---|
| b444bd8 | fix(slices): clear re-pulled days that came back empty and fail an empty slice per account |
| a065cde | fix(linkedin_ads): a split creative day loads only when its batches add up to the account's total |
| 3e098ba | test(meta_ads): an account whose campaigns ended is a sync on every run, one ending in the window is not |
| 709b5c2 | fix(search_console): a property listed twice is read once, and a bare string is refused |
| 80a57c6 | fix(demo): the restatement report counts a day the re-pull cleared as restated to zero |
| b6bed73 | docs: slices options A and B for the LinkedIn capped day, the rejected findings, the separate gate |
| fae79e1 | test: the LinkedIn re-pull answers its whole window, and slices run end to end on ClickHouse |
| c05a61e | docs: T24s entry, and how to drop the ads/creatives gate |
| **58eff24** | **feat(slices): paused ads or creatives make an idle account (r3's gate, droppable)** |

From `t25-slices-review` (the review fixes, all built on the candidate):

| Hash | Subject |
|---|---|
| 4f96fc1 | fix(google_ads): a customer whose campaigns cannot deliver in the window is a sync, not a failed run |
| a9523a5 | fix(linkedin_ads): read the run schedule in the live gate, and read an account listed twice once |
| b34e12b | fix(ga4): an empty page short of the row count fails instead of clearing the days it never reached |
| 1f58680 | test: a creative table loaded before the clearing column takes it and keeps its rows on ClickHouse |
| cf9eaf0 | fix(linkedin_ads): a creative answered twice on any day fails the run, not only on a split day |
| 13d6033 | test: a ClickHouse merge whose insert fails after its delete loses the window's rows (strict xfail) |
| 2a34b37 | fix(linkedin_ads): the halves of a capped window must answer every row its cut-off response named |
| e5665d5 | fix(linkedin_ads): an account is live only when an active campaign sits in an active group with an active creative |
| 54fd68f | fix(meta_ads): join campaigns, ad sets and ads in the live gate |
| 37f6f6d | docs: DESIGN.md §7 reads live from joined levels and schedules, Google Ads included |
| de9aa5f | test(linkedin_ads): a split day still settling between its requests fails every run (strict xfail, ruling) |
| bdcc5c4 | docs: Review T25 verdict on the slices candidate, findings fixed and open |
| 993c033 | docs: T25 entry, the slices review verdict |

On this branch, the merge commit and the LinkedIn `id_list` fix also touch candidate code (the Search
Console and LinkedIn id readers); with the candidate dropped they are not needed.

### The droppable paused-ads gate: 58eff24

58eff24 adds an ads level (Meta) and a creatives level (LinkedIn) to the live gate: an account whose
campaigns are live but whose every ad or creative is paused is judged idle and may come back empty without
failing the run. It was written to be dropped alone, but T25's e5665d5 (LinkedIn) and 54fd68f (Meta) join
those levels to their own campaign or ad set, so **`git revert 58eff24` now conflicts**. To drop the gate on
this branch, remove the `creatives` entry from `live_tests` in `omw/pipelines/linkedin_ads.py` and the
`ads` entry in `omw/pipelines/meta_ads.py` (the joins skip a level `live_tests` leaves out), delete the tests
58eff24 added to `tests/unit/linkedin_ads/test_edge_analytics.py` and `tests/unit/meta_ads/test_edge_run.py`,
and the sentence it added to DESIGN.md §7.

## The ruling (2026-12-17, built on `t27-ruling`)

`docs/design/slices-options.md` §7 holds it. In short: option A; the account total as reference; a split day
that does not add up fails only its account (7b98e6d), and a totals-only mismatch on the run's last day is
withheld for one run instead (a refinement for the operator to confirm, see §7 Q3); impressions, clicks and cost; the ads/creatives gate
kept; Google Ads re-pulls 31 days (fb482f1); every daily window ends on the last day that is over where the
platform books it, `[daily] timezone` for Google Ads, Meta and GA4, UTC for LinkedIn, Pacific for Search
Console (fe109ae). O2 is settled by the per-account failure. Still open: O1, O3 and O4 below.

## The questions the ruling answered (kept for the record)

1. Option A (implemented: cross-check a split LinkedIn day, fail the run when it does not add up) or
   option B (replace split days at creative grain; trades silent loss for silent staleness).
2. Under A, the reference is the account total (`pivot=ACCOUNT`), not the campaign totals the brief named.
   Accept the extra request per split day?
3. Under A, should a split day that does not add up fail the whole LinkedIn run (as now), or only that
   account (its creative rows kept, its sync log row withheld, which needs a per-account sync log path)?
   T25's O2 (strict xfail `de9aa5f`) makes this pressing: a day LinkedIn still settles between the batches
   and the account total fails the run for every account until the day settles.
4. Under A, compare impressions, clicks and cost only (now), or also conversions and engagement?
5. Keep or drop the paused ads/creatives gate (58eff24, see above).
6. #10 and #12: the Google Ads re-pull length (`RE_PULL_DAYS = 30` misses the click day of a conversion on
   day 30) and ending the daily window on the account time zone's last complete day, not the host's
   yesterday (strict xfails; a fix belongs to every source at once).

Checks against real responses T25 asks for before merging (no test can settle them):

- **O3**: whether Meta's campaign-level insights leave deleted or archived campaigns out by default (then a
  deleted campaign's spend disappears from the re-pulled window; the fix is one request parameter).
- **O4**: whether LinkedIn sends `costInLocalCurrency` per element unrounded (option A's 0.01-per-day
  tolerance fails every split day if it rounds per element).

Known and accepted, not a ruling:

- **O1** (strict xfail, integration): dlt's ClickHouse merge runs `DELETE` and `INSERT` as separate
  statements; an insert that fails after its delete empties the window until the pending package loads.
  Predates the candidate; a fix replaces dlt's merge job.
- **O5**: GA4 and Search Console fail the whole source when one property comes back empty, as round 1 asked.

## Decisions taken in this merge

- **Id lists.** T24 made every source read a bare value as one id (`id_list`); T25 made Search Console and
  LinkedIn refuse a bare string. The merge keeps T24's rule for every account or property list, so a bare id
  works the same everywhere, and keeps T25's de-duplication, stripping and blank-id refusal (now in
  `id_list` for every source). Search Console `search_types` is not an id list: a bare string there is
  still refused.
- **THREADS.md.** Both entries kept, in chain order: T24, then T24s and T25.
