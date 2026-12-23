# Replacing re-pulled slices: options for the operator's ruling

Status: **candidate** (thread T24s, branch `t24-slices-design`). Not merged without an operator ruling.

DESIGN.md §4 promises that each sync re-fetches a rolling window and replaces its `(source, report, window)`
slice. dlt's `delete-insert` merge does not do that on its own: it deletes the destination rows whose
**merge-key values appear in the load**, then inserts the load. A day that comes back empty has no row in the
load, so its earlier rows stay and are still counted as spend. A day that comes back *short* (a LinkedIn
request split into batches, one of them short) is worse: its rows delete the whole day and insert only part
of it.

Four attempts were rejected in review (`git log -p` on each):

| Branch | Commit | Review finding |
|---|---|---|
| `t19-fix-slices` | 72cdd11 | (a) every LinkedIn answer claimed the whole window, so a capped creative day whose campaign pivot came back empty was cleared and its loaded rows deleted; (b) an ad account with every campaign paused failed every run and held back the other accounts' sync log |
| `t19r-fix-slices` | 8d7954f | (a) an answer to one campaign batch still claimed its whole `(account, day)`: an empty batch cleared the day; (b) Meta has no ended status, so an account whose campaigns had ended (still `ACTIVE`) failed every run |
| `t19r2-fix-slices` | 18822af | a short (not empty) LinkedIn batch still wiped the day's other rows without an error (the guard caught only batches that answered nothing) |
| `t19r3-fix-slices` | 285d1e9 | the count guard (batches ≥ rows of the cut-off response) is only a lower bound: if the campaign pivot omits a campaign but the batches still total at least the cap, LinkedIn rows are deleted silently. r3 also added a gate that treats paused ads or creatives as an idle account; not ruled on |

The rest of this document: the mechanism every source now shares (§1), the two options for the LinkedIn
capped day (§2), how each rejected finding fares (§3), the separate ads/creatives gate (§4), the strict
xfails (§5) and the questions left for the ruling (§6).

## 1. Every source: clearing rows and per-slice empty windows

Ported from r3 (`omw/sources/slices.py`, `omw/pipelines/sync_log.py`); r3's design of this part was not what
the reviews rejected.

**Semantics.** A sliced report resource yields its rows, then one *clearing row* per `(slice, day)` that a
request asked for and found empty. A slice is the merge key without `date`: a GA4 property, a Google Ads
customer, a Meta account (and ad set at ad level), a LinkedIn account, a Search Console property and search
type. The clearing row carries the merge key and sets `_omw_cleared`, the table's dlt `hard_delete` column:
dlt deletes by its key like any row of the load and never inserts it. On ClickHouse the merge stays one
`DELETE ... WHERE key IN (staging)` and one `INSERT ... SELECT` that skips the flagged rows, in the same load
as the data (`tests/unit/test_slices.py` checks the SQL dlt generates).

Which days a request claims:

| Source | Merge key | One request (`Fetched`) claims |
|---|---|---|
| GA4 | `property_id, date` | the whole window, per property and grain |
| Google Ads | `customer_id, date` | the whole window, per customer and report |
| Meta | `account_id, date` (`+ adset_id` at ad level) | one day per account (one async job per day); days after a pacer stop are never asked, so never claimed |
| Search Console | `site_url, search_type, date` | the whole window, per property and search type |
| LinkedIn | `account_id, date` | only a request that asked for the whole account: a window or half-window; **never a campaign batch** |

A slice that loaded **no row in the whole window** is never cleared: zero rows for a window that should have
data is a failed pull, and a failed pull must not erase the last good one. The daily runs check this per
slice (`run_then_log(per=...)`): a property, a customer, or an ad account that runs a live campaign with no
core rows fails the run, writes no sync log row (the source goes stale in the freshness check) and keeps its
rows. "Live" (Meta, LinkedIn) comes from the entities the same run pulled: Meta campaigns `ACTIVE` with a
schedule reaching into the window (and ad sets, when pulled); LinkedIn campaigns `ACTIVE` (and campaign
groups, when pulled). A run that pulls no campaigns requires rows from every account.

**What it can still lose:** nothing it did not re-read. Rows are deleted only for a key the load re-read,
or for a day a whole-slice request answered empty.

**What it can still keep stale (counted twice or after it is gone):**
- an idle account (by the gate) whose whole window comes back empty keeps any rows it had in the window;
- a breakdown grain (GA4 channels, Search Console countries, LinkedIn creatives, Meta breakdowns) whose
  whole window empties while `core` still has rows keeps its rows; the over-count check (§7) is the backstop;
- a live account whose campaigns were paused during the window is judged idle: an outage that empties its
  whole window is a sync (the rows are kept, not lost, but no alarm is raised).

**API cost:** none. One more row per cleared `(slice, day)` in the load.

## 2. The LinkedIn creative day past the response cap

`adAnalytics` does not paginate and cuts a response off at 15 000 elements without saying so. A creative
day at the cap is re-read in batches of up to 50 campaigns, taken from the campaign pivot of the same day
(`omw/sources/linkedin_ads/analytics.py`). The creative pivot carries no campaign, so the batches are the
only way to split a day. The question is what the batches of a day may delete.

Request cost of a split day today: the cut-off request, one campaign-pivot request, and
`ceil(campaigns / 50)` batches (plus one halving per batch still at the cap).

### Option A: cross-check the day, fail the run when it does not add up (implemented)

**Semantics.** The batches of a split day are all read and checked before any of their rows leaves the
resource. The day loads, and replaces its whole `(account_id, date)` slice like any other day, only when:

1. no creative is answered twice;
2. the batches answered at least as many rows as the cut-off response held, and every creative it named;
3. their impressions, clicks and cost sum to the **account's own total for the day** (`pivot=ACCOUNT`),
   cost within 0.01 of the account currency.

Otherwise the run fails with `SplitDayError` (an `AnalyticsCapError`): nothing of the run loads, nothing is
deleted, no sync log row is written, and the next run tries again.

The brief named "campaign-level totals" as the reference. The campaign pivot is what chose the batches, so
it cannot be the reference: a campaign it omits is omitted from both sides and the sums agree (that is r3's
hole). The account total is an independent request that covers every campaign. Check 2 needs no request
and catches an omitted campaign whose creatives happen to be in the cut-off response.

**What it can still lose:**
- a campaign that *every* reference omits (campaign pivot and account total agree without it): the day is
  replaced without it. That is LinkedIn's own answer, and an unsplit day read in one request would lose it
  the same way; the campaign table of the same run agrees.
- rows with zero impressions, clicks and cost (a row carrying only conversions or engagement), when they
  are also absent from the cut-off response and the row count still reaches it: they go without an error.
  No spend is lost; their conversions and engagement are, until a later re-pull brings them back.
- up to 0.01 of cost per split day read as rounding.

**What it can double count or keep stale:** nothing. A creative answered twice fails the day; batches are
disjoint by campaign; a creative gone from a day that adds up is deleted with the day.

**API cost:** one more request per split `(account, day)`: the account total. Zero when no day is split.

**Failure mode:** loud. When LinkedIn's pivots disagree (they are settled apart; most likely for yesterday)
the whole LinkedIn run fails until they agree. If an account's creative and account pivots never agree,
every run fails and the source goes stale until the operator acts.

### Option B: replace split days at creative grain

**Semantics.** A batch deletes only the creative-level keys it re-loaded: `(account_id, date, creative_id)`.
A day read in one request still replaces its whole `(account_id, date)` slice. dlt has one merge key per
table, so this needs one of:

- B1: merge key `(account_id, date, creative_id)` for the creative table; a whole-day answer then clears the
  creatives that disappeared with clearing rows built from the keys **stored in the warehouse** for the
  window (one `SELECT DISTINCT` before the run, passed into the source). Split days emit no clearing row.
- B2: a second table for split days, clearing each other's keys across tables, and a marts view that unions
  them.

Both change the stored merge key of an existing table, and B1 makes the source read the destination.

**What it can still lose:** nothing on a split day: a short, empty or incomplete batch deletes no row it
did not reload.

**What it can keep stale or double count:** on a split day, every creative the batches did not bring back
keeps its old row, whether it is still right (an omitted campaign) or gone (an invalid-click credit, a
restatement to zero). That is the original bug, confined to split days, and silent: B never fails on a
short batch, so the creative table can drift above the campaign table of the same day (the over-count
check flags it only past 1%).

**API cost:** no extra request; one warehouse query per run (B1).

### Choice

**Option A.** It keeps one merge key and one rule for every day (a day is replaced whole), so nothing
stale stays and nothing is double counted; every inconsistency it can see is a loud failure that deletes
nothing; and it needs no schema migration and no destination read. B trades silent loss for silent
staleness, which is the bug this work set out to fix. A's cost is availability: a pivot that never settles
fails the run until someone looks, which §6 asks the operator to accept or to soften.

## 3. The rejected findings against this branch

Each finding is reproduced by a test that starts from a warehouse holding an earlier healthy load
(`tests/unit/linkedin_ads/test_split_rejections.py` unless named).

| Finding | Option A (this branch) | Option B | Test |
|---|---|---|---|
| 72cdd11 (a): capped day, empty campaign pivot, loaded rows deleted | survives: no request claims a day it did not answer; the day fails ("named no campaign") | survives the same way | `test_r1_a_capped_day_whose_campaign_pivot_is_empty_fails_and_keeps_the_loaded_rows` |
| 72cdd11 (b), 8d7954f (b): paused or ended Meta accounts fail every run | survives: the live gate (§1) is independent of A/B | same | `tests/unit/meta_ads/test_ended_accounts.py`, `test_edge_run.py::test_an_account_that_cannot_deliver_in_the_window_is_still_a_sync` |
| 8d7954f (a): an empty campaign batch cleared the day | survives: a batch claims no day, and an empty batch fails the day | survives (deletes nothing) | `test_r1_an_empty_campaign_batch_fails_and_keeps_the_loaded_rows`, `test_r1_a_campaign_batch_claims_no_day` |
| 18822af: a short batch wiped the day | survives: fails on the row count, or on the account total when the count still reaches the cut-off | survives silently (the missing creatives keep old rows) | `test_r2_a_short_batch_below_the_cut_off_count_...`, `test_r2_a_short_batch_that_still_reaches_the_cut_off_count_fails_on_the_account_total` |
| 285d1e9: the campaign pivot omits a campaign, batches still reach the count | survives: fails on the account total, or on the cut-off rows when the campaign shows there | survives silently | `test_r3_a_campaign_the_pivot_omits_fails_on_the_account_total_even_above_the_cut_off_count`, `test_r3_..._on_the_cut_off_rows_when_it_shows_there` |

With `check_split_day` cut back to r3's guard (row count only), the r2 short-batch-at-the-count test and
both r3 tests fail; cut back to r2's guard (no rows at all), both r2 tests fail as well. The r1 tests cover
behaviour that r2 and r3 already fixed (a batch claims no day) and pass under either guard.

## 4. The paused ads/creatives gate (r3), kept separate

The commit `feat(slices): paused ads or creatives make an idle account (r3's gate, droppable)` adds, when the
run pulls them beside the campaigns, an ads level (Meta: one ad `effective_status` `ACTIVE`) and a creatives
level (LinkedIn: one creative `intendedStatus` `ACTIVE`) to the live gate. It touches only
`omw/pipelines/meta_ads.py`, `omw/pipelines/linkedin_ads.py`, their tests and one sentence of DESIGN.md §7.
It is the last commit on the branch and nothing else depends on it: drop it before merging, or `git revert`
it after. With it, the full gate is green; without it, ruff, mypy, the unit suite and the LinkedIn, Meta
and slices integration modules are green (the other integration modules do not touch it).

What it buys: an account whose campaigns are live but whose every ad or creative is paused or disapproved
may come back empty without failing the run. What it costs: ads and creatives are paused far more often than
campaigns, so more accounts are judged idle; an account whose ads were all paused today but delivered
earlier in the window no longer raises an alarm when an outage empties its window (its rows are kept, not
lost).

## 5. Strict xfails

Now passing, marker removed:
- deferred slices: #31 (the demo report counts a cleared day as restated to zero), #81 (GA4 day gone empty,
  four grains), #82 (GA4 empty property beside a full one), #117 (LinkedIn short capped day);
- round 1: Meta empty day, Meta empty window logged as a sync, LinkedIn empty day, LinkedIn empty window
  logged as a sync (two tests), Search Console empty day, empty property, a property listed twice, a single
  property string, Google Ads empty customer.

Still strict xfail, not covered by this fix (they ask which days a window holds, not how it is replaced):
- #10 (three cases): Google Ads re-pulls `RE_PULL_DAYS = 30` days ending yesterday, so a conversion on the
  30th day after its click misses the click day. The passing tests beside it pin `window.days ==
  RE_PULL_DAYS` and use the same constant as the lag; making both hold needs a separate lag constant (or a
  31-day window), a ruling on the window length.
- #12: the daily window ends on the host's yesterday, not the account time zone's last complete day. GA4,
  Meta and LinkedIn compute their window the same way; a fix belongs to all of them at once.

## 6. Questions for the ruling

1. Option A or B for the LinkedIn capped day.
2. Under A: the reference is the account total (`pivot=ACCOUNT`), not the campaign totals the brief named,
   for the reason in §2. Accept the extra request per split day?
3. Under A: should a split day that does not add up fail the whole LinkedIn run (this branch, as r3), or only
   that account (its creative rows kept, its sync log row withheld)? The second keeps the other accounts
   fresh but needs a per-account sync log path for LinkedIn.
4. Under A: compare impressions, clicks and cost only (this branch), or also conversions and engagement? More
   metrics close the zero-spend row gap and add more ways for unsettled pivots to fail a run.
5. Keep or drop the ads/creatives gate (§4).
6. #10 and #12: the window length and the account-time-zone day end.

## Review T25 (branch `t25-slices-review`)

An independent, adversarial review of this candidate (`git log t23-round2-fixes..58eff24`). Every finding
has a test: `tests/unit/{google_ads,ga4,linkedin_ads,meta_ads}/test_review_t25.py` and
`tests/integration/test_slices_review_t25.py`. Fixed findings are fixed at the source on this branch; open
ones are strict xfails or are written down below with what is missing to test them.

### What holds

- **dlt `hard_delete`.** The installed dlt (1.32.0) generates, for a `delete-insert` table with a merge key and
  no primary key, `DELETE ... WHERE key IN (staging)` and then an `INSERT ... SELECT` from staging
  `WHERE (_omw_cleared IS NULL OR _omw_cleared = false)` (`dlt/destinations/sql_jobs.py`, `gen_merge_sql`,
  `_get_hard_delete_col_and_cond`). dlt's merge-loading page (1.33) says the same: a `bool` hard-delete
  column deletes only on `True`, by `primary_key` or `merge_key`, and a flagged record is not inserted. The
  same page calls the delete-insert "a single atomic transaction"; on ClickHouse it is not (open finding O1).
- **A failed extract leaves nothing behind.** dlt 1.32 extracts into a new package folder per extract
  (`ExtractStorage.__init__`, "so extracts are isolated ie. if they fail") and commits it only after every
  resource is done. A run that raises between batches (`SplitDayError`, an HTTP error, a pacer stop raised
  outside `_paced`) loads and deletes nothing, now or later; the candidate's integration test pins it.
- **A warehouse loaded before the candidate.** dlt adds `_omw_cleared` to an existing report table on the
  first run (ClickHouse fills `false`), no row changes, and a later re-pull clears only the day it should
  (`test_a_table_loaded_before_the_candidate_takes_the_clearing_column_and_keeps_its_rows`).
- **`replace_slices`.** Nothing is cleared that a whole-slice request did not answer empty; a slice that
  loaded no row keeps its rows; Meta's pacer stop claims only fetched days; Search Console, Google Ads and
  GA4 de-duplicate their ids. The four rejected findings stay fixed (the candidate's tests pass unchanged).

### Findings fixed

| # | Finding | Introduced by | Fix | Test |
|---|---|---|---|---|
| F1 | A Google Ads customer whose campaigns cannot deliver (all paused, removed, ended or not yet started) fails every run and holds back the sync log of every customer: Google Ads returns no row for a day without metrics, and the candidate required rows per customer with no live gate (72cdd11 (b) again, on Google Ads) | candidate (`per="customer_id"`) | live gate from the campaign entities: `ENABLED` with `start_date`/`end_date` reaching into the window | `google_ads/test_review_t25.py` |
| F2 | A LinkedIn account whose `ACTIVE` campaigns start after the window (a launch next month) or ended before it fails every run: the gate read `status` alone | candidate | the gate reads `runSchedule` (`run_start`, `run_end`) of campaigns and groups | `test_an_account_whose_active_campaigns_are_scheduled_outside_the_window_is_a_sync` |
| F3 | LinkedIn tested campaigns, groups and creatives apart: an `ACTIVE` campaign in a paused group beside an `ACTIVE` group of paused campaigns, or an `ACTIVE` creative of a paused campaign, made an account that cannot serve live, and it failed every run | candidate (and 58eff24) | `run_then_log` takes a `LiveGate` deciding from several resources together; a campaign must sit in a live group and hold a live creative of its own | `linkedin_ads/test_review_t25.py::test_an_account_whose_live_parts_never_meet_is_a_sync` |
| F4 | Meta likewise: `effective_status` follows the parents but a schedule does not, so an ad set in schedule under an ended campaign, beside a campaign in schedule holding only ended ad sets (or a live ad only in an ended ad set), made the account live; it failed every run | candidate (and 58eff24) | the Meta gate joins campaign → ad set → ad | `meta_ads/test_review_t25.py` |
| F5 | A LinkedIn account id listed twice (or with a stray space) is fetched twice into one load; `delete-insert` keeps both copies: spend counted twice | before the candidate (it fixed the same for Search Console) | ids stripped and de-duplicated; a bare string refused | `test_an_account_listed_twice_is_read_once` |
| F6 | A LinkedIn day read in one request that names a creative (or campaign) twice loads both copies: counted twice. Option A fails this only on a split day | candidate's option A left the unsplit path open | every answer of an account is checked for a repeated `(date, pivot value)`: `AnalyticsDuplicateError` | `test_a_creative_answered_twice_on_an_unsplit_day_fails_instead_of_loading_twice` |
| F7 | A capped LinkedIn window is asked again in halves, and a half that comes back short (under the cap) is trusted: it replaces its days with part of them and clears a day it answered with nothing, although the cut-off response named the rows it left out. Same for a halved campaign batch | candidate (option A held only a split day to its cut-off response) | the halves must answer every `(day, pivot value)` the cut-off response named, else `SplitDayError` | `test_a_short_half_of_a_capped_window_fails_instead_of_replacing_the_day_with_part_of_it` |
| F8 | GA4 paging stops at an empty page even when that page still counts more rows (`rowCount`): before the candidate the days it never reached kept stale rows, with clearing rows they are deleted | candidate (clearing turns a silent short answer into deletions) | such a page raises `GA4PagingError`; paging orders the report on every dimension so one offset is one row. `test_edge_client.py` pinned the old behaviour; that test now expects the error | `ga4/test_review_t25.py` |

### Findings open

- **O1 (strict xfail, integration): the merge is not atomic on ClickHouse.** dlt runs the `DELETE` and then
  the `INSERT ... SELECT` as separate statements (ClickHouse has no transactions). When the insert fails, the
  re-pulled window reads empty until the package loads: dlt keeps it pending and `run_daily` loads it first
  on the next run, while a terminal error abandons it. Reproduced with a `CHECK` constraint that fails the
  insert: all 9 rows of the window are gone. Not specific to the candidate (plain `delete-insert` did the
  same). A fix replaces dlt's merge job: insert first, then delete the older `_dlt_load_id`s of the same keys.
  *Fixed on `t28-fix-o1-atomic-merge`: `omw.pipelines.destination` replaces the merge job with an
  insert-first one (`docs/design/atomic-merge.md`); the xfail is removed.*
- **O2 (strict xfail): option A on a day LinkedIn is still settling.** The batches and the account total of a
  split day are read moments apart. While LinkedIn still revises the day (yesterday, at the default run
  hour), they differ and the whole LinkedIn run fails, for every account. So an account big enough to split
  a day can fail run after run until the day settles. This is the availability cost §2 names; how to soften
  it is a ruling (§6 Q3: fail only that account; or leave the unsettled last day out of split-day checks).
- **O3 (unverified, no test): deleted Meta objects.** Campaign-level insights request no
  `filtering` on `effective_status`. If Meta leaves deleted or archived campaigns (or ads, at ad level) out
  by default, as its Insights documentation is commonly read to say (not confirmed for this API version:
  the current pages do not state it), then deleting a campaign removes its spend from the re-pulled window.
  The candidate adds one case: a day on which it was the only spender is now cleared rather than kept stale.
  The fix is one request parameter; it needs a check against a real account first.
  *Settled by Meta's documentation and fixed in T29: "Manage your ad object's status" lists archived and
  deleted objects as left out of `/<parent>/insights?level=<level>`. The requests now name every status; a real
  deleted campaign is still to be seen in an answer (`docs/DEPLOY.md`, "Upgrade").*
- **O4 (unverified, no test): option A's cost tolerance.** The batches must match the account total within
  0.01 per day. This holds if LinkedIn sends each element's `costInLocalCurrency` unrounded (the recorded
  fixtures do). If it rounds each element to cents, the rounding error of 15 000+ rows would fail every
  split day. Check one real capped day before merging.
- **O5 (availability, by design): GA4 and Search Console.** One property that comes back empty (no sessions
  or impressions in the window) now fails the whole source, which the earlier reviews asked for (#82,
  round 1). These sources have no live signal, and a wrong id or a lost permission already raises (403).
- #10 and #12 as §5 says.

### The ads/creatives gate (§4) after this review

F3 and F4 build on 58eff24: the creatives and ads levels are now joined to their own campaign (or ad set),
not tested on their own. To drop the gate, remove the `creatives` and `ads` entries from `live_tests` in
`omw/pipelines/linkedin_ads.py` and `omw/pipelines/meta_ads.py`; the joins skip a level that `live_tests`
leaves out. A plain `git revert 58eff24` now conflicts.

### Verdict

**Approve for merge, with the fixes on this branch**, subject to the ruling questions of §6 and two checks
against real responses (O3, O4). With F1–F8 fixed, I found no input sequence under which the candidate
deletes rows it did not re-read whole, keeps rows a whole-slice answer replaced, or counts a row twice.
The remaining loss path (O1) predates it and belongs to dlt's merge job. Option A's cost is availability
(O2, O4), and it is loud: a failing run deletes nothing and writes no sync log row. Without this branch's
fixes I would not approve: F1 reintroduces a rejected finding on a source the candidate did not gate, and
F7 is r2's short-batch finding on the window split.

## 7. Operator ruling (2026-12-17)

The operator accepted the recommended answer to each §6 question:

1. **Option A** for the LinkedIn capped day.
2. **The account total (`pivot=ACCOUNT`) is the reference**, with one extra request per split day.
3. **A split day that does not add up fails only that account:** its creative rows for the day are not loaded
   (the earlier rows stay), its sync log row is withheld so the freshness check raises if it persists, and
   the other accounts load and log as usual. The run still exits non-zero after loading the others. This
   also softens O2 (a day still settling fails one account, not the whole source). *Built on `t27-ruling`:
   each LinkedIn account syncs in its own run; any other failure still stops the run at that account.*
   **Refinement (built, for the operator to confirm):** when only the account-total sums of the run's LAST
   day differ (every row came back once), that day is withheld for this run (none of its rows load, none are
   deleted) instead of failing the account, because LinkedIn may still be revising yesterday and a big
   account would otherwise fail every daily run. The next run, where it is no longer the last day, fails the
   account if the sums still differ. Cost: r2 and r3 (a short batch at the count; a campaign the pivot leaves
   out) look the same as settling, so on the last day their alarm comes one run later; no row is lost.
4. **Impressions, clicks and cost only.** Conversions and engagement settle later and would fail more runs.
5. **Keep the ads/creatives gate** (58eff24 plus T25's F3/F4 joins). Without it a live campaign whose every
   ad or creative is paused comes back empty and fails every run, the "healthy account fails every run"
   finding the earlier reviews rejected.
6. **#10:** split the constant. `CONVERSION_LAG_DAYS = 30` stays the lag; the Google Ads re-pull covers the
   lag plus the click day, `RE_PULL_DAYS = CONVERSION_LAG_DAYS + 1`. **#12:** every source's daily window ends
   on the last complete day in the zone the platform books days in: `[daily] timezone` (default `[intraday]
   timezone`) for Google Ads, Meta and GA4 (with accounts in several zones, the westernmost, so every
   account's day is over, without moving the hourly jobs' live day); UTC for LinkedIn, whose adAnalytics books days in UTC whatever the account's zone; Pacific for
   Search Console. *Built on `t27-ruling`.*

Still open after the ruling: O1 (dlt's merge is not atomic on ClickHouse; a fix replaces the merge job with
insert-then-delete-older-loads), O3 and O4 (need one real Meta and one real LinkedIn response).
O1 is fixed on `t28-fix-o1-atomic-merge` (`docs/design/atomic-merge.md`).
