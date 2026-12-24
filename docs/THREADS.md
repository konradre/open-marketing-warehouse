# Build threads

One brief per thread. Each thread: read `CLAUDE.md` and `DESIGN.md`, work on branch `t<N>-<name>`, open one PR.
**Order:** run T1 first and let it merge (it creates `pyproject.toml`, compose and CI). Then run T2–T9 in
parallel, each starting from the `main` that includes T1. Definition of done for
every thread: code + tests with recorded fixtures + the full gate green + a PR whose description lists
"Decisions" and "Follow-ups".

---

## T1 — Skeleton (`t1-skeleton`)

Owns `pyproject.toml`, `deploy/`, `.github/`, `sql/00_*`.

- `pyproject.toml` (uv, Python 3.12): `dlt[clickhouse]`, `clickhouse-connect`, `mcp`, `pydantic`, `pyyaml`;
  dev: `ruff`, `mypy`, `pytest`. Package `omw/` with empty subpackages per `DESIGN.md` §8.
- `deploy/docker-compose.yml`: `clickhouse` (pinned image, healthcheck, named volume), `mcp-clickhouse`
  connected as the `agent` user, and profiles `chat` (LibreChat) and `observability` (Langfuse), both off by
  default. Bind ports to localhost only.
- `sql/`: databases `raw`, `marts`, `ops`; users `pipeline` (write `raw`, `ops`) and `agent`; the agent
  settings profile, constraints and quota exactly as `DESIGN.md` §7.
- Integration tests that prove: `agent` cannot write; cannot read `raw`; cannot raise any capped setting with
  `SET` or a query-level setting; a big result breaks at `max_result_rows`; `mcp-clickhouse` still runs queries
  as `agent`.
- `.github/workflows/ci.yml`: ruff, mypy, unit tests, integration tests with the ClickHouse service.
- `.dlt/secrets.toml.example`, `.env.example`, `Makefile` (`make up`, `make test`, `make gate`).

## T2 — Search Console source (`t2-search-console`)

- dlt source over the Search Console API (`searchanalytics.query`), grains `core` (date), `queries`,
  `pages`, `query_page`, `countries`, `devices`; dimension `searchType` configurable.
- Pagination with `startRow` and `rowLimit`; data lag of about 2–3 days handled by the rolling window.
- **Backfill** of the full 16 months, oldest first, in 90-day chunks; stop at the first failed chunk, keep the
  completed ones, resume from state.
- Daily sync re-fetches the last 10 days and replaces that slice (`DESIGN.md` §4).
- Auth: service account JSON path from secrets; document the property-access step in the README.
- `marts` views per grain with column comments.

## T3 — Meta pacing + cadences (`t3-meta-pacing`)

- Use dlt `facebook_ads` for entities and insights; wrap its HTTP session with the pacer in `omw/pacing/`.
- The pacer reads `x-fb-ads-insights-throttle` and the three usage headers, takes the max, sleeps in proportion
  above ~75%, stops the run cleanly near 100% and on error 4, and records the stop reason in `ops`
  (`DESIGN.md` §5).
- Cadences: daily 7-day re-pull, weekly 28-day reconcile; level `campaign` by default, `ad` configurable.
- Unit tests drive the pacer with recorded header sequences (rising usage, error 4, recovery).

## T4 — Google Ads reports (`t4-google-ads`)

- Custom dlt resources running GAQL through `GoogleAdsService.SearchStream` (REST): `campaign` and
  `ad_group` daily performance (impressions, clicks, cost_micros, conversions, conversions_value), plus
  `campaign` entities.
- `cost_micros` → currency amounts in `marts` with the account currency.
- Rolling 30-day re-pull for conversion lag; replace the slice.
- Fixtures for paginated streams and partial-failure responses.

## T5 — GA4 grains + Stripe (`t5-ga4-stripe`)

- GA4 through dlt `google_analytics`: define report grains `core` (date), `channels`
  (sessionDefaultChannelGroup), `landing_pages`, `campaigns` (sessionCampaignName, source/medium); handle the
  `(other)` row.
- Stripe through dlt `stripe_analytics`: incremental for immutable objects; merge for subscriptions, customers,
  invoices. A `marts` revenue view by date and by campaign key where attribution metadata exists.

## T6 — Metric layer (`t6-metric-layer`)

- `SEMANTICS.md` per `DESIGN.md` §6: every planned measure, unit, grain, window and known traps.
- `metrics/*.yaml` + a pydantic schema; validation in CI.
- `omw/metrics/`: compiler from a metric request to ClickHouse SQL; per-source pre-aggregation CTEs to the
  shared grain for derived cross-source measures (ROAS, CAC); the single-statement `SELECT`/`WITH` guard.
- MCP server `query_metrics` (official MCP Python SDK): `list_metrics`, `list_dimensions`, `query_metrics`
  with `compare` (previous period, week, month, year). Every response carries a mood: serve / disclose /
  clarify / refuse, with a reason and caveats as structured fields.
- Tests for each mood, including: a metric at a grain it lacks → refuse; a non-additive measure summed →
  refuse; a dimension on one side of a cross-source join → refuse; data inside Meta's restatement window →
  disclose.

## T7 — Post-sync checks (`t7-checks`)

- `omw/checks/`: over-count check (breakdown grain ≤ `core` + 1%), freshness per source against a budget,
  row-count sanity against the previous window. Results to `ops.check_results`; `ops.freshness` view for the
  agent.
- A CLI `omw check` that exits non-zero on failure, for the scheduler.

## T8 — LinkedIn Ads source (`t8-linkedin-ads`)

- `rest_api`-based dlt source: ad accounts, campaign groups (including `dailyBudget` and budget optimisation
  fields), campaigns, creatives, and `adAnalytics` daily by campaign.
- Pin `LinkedIn-Version` (YYYYMM) in one constant; warn at start when it is within 3 months of LinkedIn's
  12-month support window and fail when past it.
- OAuth refresh-token flow from secrets; document the app-approval prerequisite.

## T9 — Twenty source (`t9-twenty`)

- `rest_api`-based dlt source over Twenty's REST API (self-hosted base URL from config): companies, people,
  opportunities, with cursor pagination and `updatedAt` incrementals.
- A `marts` pipeline view by stage and by source/campaign key.
- Fixtures shaped from Twenty's public API docs.

## T16 — Intraday syncs (`t16-intraday`)

Every rolling window ends yesterday, so today is never loaded. Re-pulling a whole window every hour would cost
about 24 times the API calls (Meta runs one async report job per day of window, per account). Add a short
window instead, next to the daily and weekly ones, which keep correcting restated days.

- `intraday_window(today)`: yesterday and today, ending today (`omw/sources/windows.py`).
- Mode `today` for Meta Ads, Google Ads, GA4 and Stripe (Stripe: the customers, subscriptions and invoices its
  events since yesterday name, at their newest state, so an old invoice paid today counts; balance transactions
  stay incremental). Each writes `mode = 'today'` to its sync log. `[intraday] timezone` sets the day.
- Jobs `meta_ads_today`, `google_ads_today`, `ga4_today`, `stripe_today`, hourly by default; `twenty` (already
  incremental) moves to hourly. `"off"` in `[schedule]` turns any of them off.
- Freshness: the per-source check ignores `today` rows, so a failing daily or weekly re-pull still turns the
  source stale. A separate `intraday_freshness` check (budget `[checks.intraday_freshness_hours]`, default 3)
  covers each source whose today job is scheduled.
- An hourly job is not retried (its next slot is the retry) and alerts only on news: a sync that starts
  failing, or a post-sync check that newly fails. No hourly expiry warnings.
- Metric layer: an answer whose window reaches today carries a caveat that the day is not over.
- Re-run `omw eval report`; the scheduler smoke test runs the new jobs in fixture mode.

## T21 — Integrate the reviewed edge tests and fixes (`t21-integrate`)

One branch with every reviewed round-1 edge test (T18) and every approved fix (T19), gate green with the
integration tests. Local only: merged with `git merge --no-ff`, one merge per branch, in this order.

**Merged (35):**
- the 18 `t18-tests-*` branches: backup, checks, cli_sql, demo, eval_generate, eval_scoring, eval_tools,
  eval_truth, ga4, google_ads, linkedin_ads, meta_ads, metrics, pacing, scheduler, search_console, stripe,
  twenty;
- `t18-fix-crm-deleted-move`;
- 14 `t19-fix-*`: backup, checks, cli_sql, demo, eval_generate, eval_scoring, eval_tools, eval_truth, ga4,
  google_ads, linkedin_ads, meta_ads, metrics, stripe;
- `t19r-fix-pacing` and `t19r-fix-scheduler`. Each contains its `t19-fix-*` predecessor
  (`git merge-base --is-ancestor` true), so the predecessors came in with them and were not merged on their
  own. Every `t19-fix-*` contains its `t18-tests-*` branch.

**Excluded:** `t19-fix-slices`, `t19r-fix-slices`, `t19r2-fix-slices`, `t19r3-fix-slices`: rejected in review,
the design awaits an operator ruling. None of their commits is in this branch. `t19-fix-pacing` and
`t19-fix-scheduler` were not merged directly (superseded by the `t19r` reworks, which contain them).

**Conflicts (2), resolved by reading both sides:**
- `omw/eval/generate/crm.py` (`t19-fix-eval_generate` onto `t18-fix-crm-deleted-move`): the T19 branch
  carries the same fix (its own copy of the commit) and refines `_stamps` (a record is touched at its last
  change, nothing is stamped after the sync). Took the T19 side, which contains the T18 fix.
- `omw/eval/truth.py` (`t19-fix-eval_truth` onto `t19-fix-eval_tools`): both fixed `label_of` for a missing
  value the same way and differed only in the docstring. Took the eval_truth side.

**Strict xfails.** The stage-move-after-delete xfail was already removed by `t19-fix-eval_generate`; the test
runs and passes. Two more passed once other branches' fixes were in, and lost their marker: `Period`
containing a UTC instant (fixed in `t19-fix-eval_generate`) and `list_campaign_keys --source` quoting (fixed
in `t19-fix-cli_sql`). 21 strict xfails stay: their fixes are in no merged branch (several are the window
slice bugs of the rejected slices branches).

**Campaign-key slug (`t19-fix-metrics`).** `Café Promo` now slugs to `café_promo` (was `caf_promo`). A
re-sync would have rewritten every stored derived key with such a name, and Stripe or Twenty metadata tagged
`caf_promo` would have stopped joining its spend. `omw/metrics/campaign_keys.py` now keeps a derived key
while the campaign keeps its name, and gives a new campaign of that name (on any platform) the stored key;
only a rename derives today's form. Unit tests (`tests/unit/metrics/test_campaign_keys_stored.py`) and an
integration test (`tests/integration/test_campaign_keys.py`); documented in the README's campaign keys
section. The query side is unchanged: Stripe and Twenty still read their key as a column.

**Eval.** `omw eval report` (offline) is green with the same scores. `eval/questions.json` and the results
table regenerate identical; no ground truth changed. `eval/results/scripted.json` changed only in caveat
text (the restatement caveat names its first day; Search Console pages carry their undercount caveat).

**Tests.** `main` (aefff3e): 905 passed. This branch: 3067 passed, 6 skipped (reference SQL that reads a
view-only column, by design), 21 xfailed; ruff, ruff format, mypy green; integration tests ran against a
private ClickHouse stack.

## T23 — Round-2 edge tests and fixes (`t23-round2-fixes`)

Based on `t22-stripe` (round-1 tests and fixes integrated, the Stripe generator fix). Local only. Input: 119
round-2 bug reports and an independent verdict on each (`real` 109, `test_wrong` 8, `duplicate` 2;
`slices_related` 7).

**Merged (18):** every `t20-tests-*` branch (backup, checks, cli_sql, demo, eval_generate, eval_scoring,
eval_tools, eval_truth, ga4, google_ads, linkedin_ads, meta_ads, metrics, pacing, scheduler, search_console,
stripe, twenty) with `git merge --no-ff`, one merge each. No conflicts: they add tests only.

**Fixed (104 `real`, plus duplicate #18 with #17):** one commit per area or root cause, strict xfails
removed. Safety: the SQL guard's `$tag$`-in-a-word heredoc bypass (#50) and invisible-space `INTO OUTFILE`
(#51); the bootstrap's placeholder text inside a password and trailing newlines (#75, #76); `omw check
--source` with an unknown name (#69); freshness counting backfill rows (#87); the pacer behind dlt's
retries (#62, #63, already fixed by round 1: markers removed). Data loss: backup manifests of a failed
BACKUP (#102), `.env` overwritten by `profiles-env.sh` (#77), overlapping `omw schedule run --once` (now
one `flock` beside the heartbeat, #116), the run-log outage e-mail (#113), nested and UUID/IP cells in run
files (#39, #40), `--reps 0` (#74). Then the crashes, wrong numbers and minor bugs of every area: Meta
(#0-#2), pacing (#64-#67), eval truth and scoring (#3-#9, #17, #19-#28, #41-#44), eval tools (#35-#38,
#45, #46), generator and seed (#93-#101), Google Ads (#11, #14-#16), Stripe (#59-#61), Twenty (#78-#80),
GA4 (#84), Search Console (#88, #89, #91), checks and CLI (#47-#49, #68, #70-#73), metrics (#52-#58),
demo (#29, #30, #33, #34), backup (#103-#108), scheduler (#109-#115).

**Test-corrected (8 `test_wrong`):** removed #13 (google_ads) and #83 (ga4) for a bare-string id list (the
config is `Sequence[str]`; dlt refuses a scalar), #85 and #86 (ga4: non-finite metrics, dates with trailing
characters; not what the API sends), #92 (search_console: fractional counts; the API sends whole doubles),
#32 (demo: a multi-day Meta replay no code path asks for) and #118 (linkedin_ads: rows outside the asked
dateRange, from a mock that ignores the request). Corrected #90 (search_console): a pending package that
fails again stops the backfill with the load error and keeps its progress, as DESIGN.md §4 says. Three more
round-2 tests contradicted round-1 behaviour already pinned elsewhere and were corrected, not the source:
the pacer counts both attempts of a retried call (`PacedAdapter`, DESIGN.md §5); a flag or text value in
`submit_answer` is an error row, not no answer; the bootstrap layout test pins the new substitution.

**Deferred (slices):** #10, #12 (Google Ads re-pull length, account-timezone window end), #31 (demo lost
day), #81, #82 (GA4 empty day, empty property), #117 (LinkedIn capped-day batches) keep their strict xfails,
reason ending "awaits the operator's slices design ruling". #118 was both slices and test_wrong: removed.

**Left open:** 18 round-1 strict xfails outside this brief (slice replacement and empty-window logging in
Meta, LinkedIn, Search Console, Google Ads; naive-clock handling in `intraday_today`, freshness, Twenty
cursors; a datetime expiry; the Twenty replay cursor; two generator id/link cases; the Wilson interval
rounding). `omw check` without `--source` still runs over-count and row-count rules for disabled sources
(round-1 tests pin `run_checks(sources=None)`); the freshness budgets are limited to enabled sources.
Fixture mode in the scheduler (`omw/scheduler/modes.py`) still refuses a warehouse a failed demo load left
(it checks `owned` only, not the new `interrupted`).

**Eval.** Three ground truths change because the CRM generator no longer links a deal, note or task to a
record created after it: `opportunities_by_campaign_q3`, `unattributed_pipeline_usd_q3`,
`pipeline_cac_by_campaign_usd_q3`; the rest of `eval/questions.json` changed only by float noise (money is
summed exactly). `omw eval report` (offline) is green with the same scores; `eval/README.md` is unchanged.

**Tests.** 4395 passed, 6 skipped, 29 xfailed (11 deferred slices, 18 round-1); ruff, ruff format, mypy
green; integration tests ran against a private ClickHouse stack. Work was split across parallel agents by
area, each ordered most severe first; the integration gate found two follow-ups (the expected balance mart
status, the bootstrap layout test), fixed in their own commits.

## T24 — Independent review of T21-T23 (`t24-review`)

Based on `t23-round2-fixes`. Local only. A sceptical review of everything on the branch that is not on
`main`: T21's merges, T22's Stripe lifecycle and T23's round-2 fixes. Parallel agents reviewed it by area:
eval truth, Stripe, campaign keys with metrics and eval tools, removed tests with xfails, and the T23 fix
commits. Two more reviewed the round-1 (`t19-fix-*`) commits T21 merged. Each finding was reproduced before
it was fixed. Every fix has a test that failed before it and passes after.

**Re-checked and confirmed.**
- **Eval ground truths.** `opportunities_by_campaign_q3`, `unattributed_pipeline_usd_q3` and
  `pipeline_cac_by_campaign_usd_q3` were recomputed from the raw Twenty and ad rows, outside `truth.py`. They
  match.
- **The rest of `eval/questions.json`.** Every other change since `4dd19be` is float noise. T22's 135
  active subscriptions and 9451 USD follow from the generator's customers.
- **Bug #7 (exact Decimal money).** Correct.
- **T22's Stripe lifecycle.** Status, `canceled_at`, `cancel_at`, `cancel_at_period_end` and `ended_at` at
  the world's today match Stripe's documented semantics. The shaper reads the item-level period first.
- **Tests T23 removed or rewrote.** All seven removals and the #90 correction are justified against the
  upstream APIs and DESIGN.md §4. So are the three tests T23 changed outside the verdict list. No other
  assertion was loosened.
- **Strict xfails.** All 29 were strict, and each failed for the bug its reason names.
- **SQL guard and the agent user.** The guard fixes open no bypass. The `agent` user's grants and profile
  are as on `main`.

**Fixed (one commit each).**
- **Generator: notes and tasks.** A note or task attached to a company could still name one created after it
  (#100 was only half fixed: the default seed drew none, 29 of seeds 1-30 do). Published answers are
  unchanged.
- **Eval README.** The "corrections to the ground truth" table did not list T23's three changed answers.
- **Eval `by()`.** It summed floats row by row while `total()` used the compensated sum.
- **Compiler time zones (regression from #54).** It read the wall clock for Stripe and Twenty even when the
  caller pinned `today`, so eval answers depended on the date they ran. `compile_request` gains `utc_today`.
- **T21 campaign keys.** An old ASCII slug that two names shared (`Promo ü`, `Promo` → `promo`) was handed
  to new campaigns, joining another campaign's spend. "Keeps its name" now compares slugs.
- **Demo partial record (safety regression from 6196c73).** A failed first load with nothing landed recorded
  an empty partial fingerprint. A later eval seed then read as the demo's own, and `demo load` or `demo drop`
  removed it without `--force`. A daily sync could also mark a failed first load complete. The record now
  names its snapshot. It never covers an empty fingerprint or a seeded warehouse.
- **Scheduler fixture mode (T23 left this open).** It resumes a failed daily sync and records its own
  partial loads.
- **Backup restore (#104 came back on failure).** A restore that failed after the drops lost the newer
  backups' records. They are now written back first.
- **`omw check` wording.** It said a switched-off source named with `--source` was "left out of the
  checks", then ran its rules (round 1 pins that it is checked). The warning and the README now say only
  freshness and expiry are skipped.
- **Eval scoring.** Three fixes contradicted each other or were incomplete:
  - a label of spaces beside a value scored `wrong_number` (#24 against #17);
  - a 5000-digit `limit` escaped as `ValueError` (#38);
  - the truth's top-N tie used `==` while the scorer used its tolerance (#19 against #20);
  - two truth labels that differ only by case made every label case-exact (#22).
- **Id lists.**
  - T23 removed #13 and #83 as test_wrong while the round-1 Search Console xfail called the same
    behaviour a bug.
  - Meta's pipeline split `account_ids = "act_123"` into characters.
  - Search Console loaded a property listed twice twice.
  - `omw.sources.ids.id_list` now reads all four sources. Both Search Console xfails pass and lose their
    markers, and #13 and #83 are restored.
- **Meta replay (#32).** It answered a multi-day run with its first day. It now answers 400, and the test
  is restored.
- **Expiry warning window.** A negative `checks.expiry_warn_days` silenced every warning; it now reads as 0.
- **Docs.**
  - The Stripe key needs read access to events.
  - `cancel_at_period_end` also covers a canceled subscription.
  - The Meta leads `date` is in the account's time zone, not UTC.
  - `run_backfill` raises when a pending package fails again.

**Refuted or by design.**
- The scheduler flock is released when the scheduler crashes. Two `--once` runs exit 0 and a second loop
  exits 1.
- The checks source filter still covers every enabled source in the hourly sweep.
- Freshness ignoring backfill rows does not clash with the intraday `mode = 'today'` rows.
- Google Ads ids are stored without dashes as before.
- Bootstrap passwords: `&`, `\`, `/`, `'`, `$()`, backticks and a trailing newline all stay literal.
- The Twenty dedup keys on `updatedAt`.
- Stripe: past churn as `canceled_at == ended_at` is an immediate cancellation. Terminal events winning a
  tie is safe, because Stripe never reactivates a canceled subscription.
- The over-count threshold is 1%.
- Leads already loaded under the UTC date are moot: no real account is connected yet.
- Extra zero or empty rows in a metrics answer are not a difference by design.

**Left open.**
- **Stripe deleted customers.** A deleted customer loaded earlier stays in `raw.stripe___customers` with
  `deleted = false`: the hourly merge leaves deletions out and removes no row. No mart reads the column.
- **Twenty soft deletes.** If Twenty does not bump `updatedAt` on a soft delete, the two copies tie in the
  dedup. This cannot be checked offline.
- **Scheduler same-second attempts.** `runs.py` picks a slot's latest attempt by a whole-second
  `started_at`. With `retry_minutes = 0`, two attempts can tie (not reproduced).
- **Search Console pages trap.** The operator should confirm whether Google drops anonymised queries when
  results are grouped by page alone.
- **Generator: deleted deals.** It attaches notes and tasks to deals already deleted. This is the existing
  round-1 strict xfail, and fixing it moves seed data.
- **Disabled sources in `omw check`.** Without `--source`, it still runs the over-count and row-count rules
  for disabled sources (round 1 pins `sources=None`).
- **Slices.** Not touched; awaits the operator's ruling.

**Tests.** 4429 passed, 6 skipped, 27 xfailed (T23: 4395 passed, 29 xfailed). The 27 strict xfails are
11 deferred slices and 16 round-1. ruff, ruff format and mypy are green. The integration tests ran against
a private ClickHouse stack. `omw eval report` (offline) is green with the same scores, and
`eval/questions.json` and `eval/results/scripted.json` are unchanged.

## T24s — Slices design candidate (`t24-slices-design`)

Based on `t23-round2-fixes`. Local only; a **candidate for an operator ruling**, not merged without one. The
options, what each can still lose or keep stale, their API cost, the rejected findings and the questions for
the ruling are in `docs/design/slices-options.md`.

**Ported from `t19r3-fix-slices` (285d1e9):** clearing rows (`omw/sources/slices.py`): a re-pulled day found
empty is deleted with its slice through dlt's `hard_delete`, in the same load; a whole slice (property,
customer, account) found empty is a failed pull instead, checked per slice (`run_then_log(per=...)`), with the
campaign-level live gate for Meta and LinkedIn. r3's ads/creatives gate is the branch's last commit, alone.

**Chosen for the LinkedIn capped day: option A.** A day split by campaign loads only when its batches add up
against references that did not choose them: no creative twice, at least the cut-off response's rows and
every creative it named, and the account's own impressions, clicks and cost for the day (`pivot=ACCOUNT`,
one request per split day). Otherwise `SplitDayError` fails the run and nothing of it loads. Option B
(creative-grain replacement) is written up, not built.

**Also fixed:** Search Console reads a property listed twice once and refuses a bare string; the demo
restatement report counts a cleared day as restated to zero.

**Strict xfails.** Passing: #31, #81 (four), #82, #117 and ten round-1 slice tests. Left: #10 (three) and #12,
which ask which days a Google Ads window holds, not how it is replaced; and the eight round-1 xfails outside
slices. The LinkedIn integration test's restated runs now answer the whole window with the revised day
replaced (a one-day answer for a 7-day window clears the other days, as it should).

**Tests.** 4519 passed, 6 skipped, 12 xfailed; ruff, ruff format, mypy green; integration tests ran against a
private ClickHouse stack. `omw eval report` (offline) is green and leaves `eval/` unchanged.

## T25 — Adversarial review of the slices candidate (`t25-slices-review`)

Based on `t24-slices-design`. Local only. The verdict, the findings and their tests are in
`docs/design/slices-options.md`, "Review T25": **approve option A for merge with this branch's fixes**,
subject to the §6 ruling and two checks against real responses (Meta deleted objects, LinkedIn cost
rounding).

**Fixed (F1–F8):**
- the live gates:
  - Google Ads now has one (an idle customer failed every run);
  - LinkedIn reads the run schedule;
  - LinkedIn and Meta join their levels (`LiveGate` in `run_then_log`);
- double counting: a LinkedIn account listed twice, and a creative answered twice on an unsplit day;
- short answers that cleared real rows: a short half of a capped LinkedIn window, and an empty GA4 page
  short of its row count.

**Strict xfails added:**
- dlt's ClickHouse merge is not atomic (integration);
- option A fails the LinkedIn run while a split day is still settling (needs the ruling).

**Tests.** 4543 passed, 6 skipped, 14 xfailed; ruff, ruff format, mypy green; integration tests ran against a
private ClickHouse stack. `omw eval report` (offline) is green and leaves `eval/` unchanged.

## T28 — Remaining expected failures, round-3 edge tests and the insert-first merge (`t28-integrate`)

Based on `main` after #68. Four runs of parallel agents on local branches, joined on one branch: a fix and an
independent read-only review for every strict xfail that #68 left, a third round of edge tests on the code
#68 added (with a verifier for every reported bug), fixes and reviews for what that round found, and the
reviewers' follow-up notes.

**Closed from earlier "left open" lists** (T23, T25): every strict xfail.
- dlt's ClickHouse merge deleted before it inserted, so a failed insert lost the window. Loads now go through
  `omw.pipelines.destination`: insert the new load, then delete the older loads of its keys, each step safe
  to run again (`docs/design/atomic-merge.md`).
- naive clocks in the freshness check, the backup windows and the Twenty cursor; a `datetime` expiry;
- the generator: a note or task on an opportunity already deleted, Google ad-group ids that collided across
  campaigns; the demo replay cursor that named no record; Wilson bounds just inside 0 and 1.

**Round 3: 302 tests, 10 bugs, all confirmed and fixed.**
- Meta's hourly job took its day from `[daily] timezone` when no day was passed (2);
- `omw eval rescore`: an in-place re-score of a `--full` recording dropped its tool results, a failed write
  truncated the input, a kept detail string described the unrounded answer (3);
- Google Ads: the restatement caveat was dated by the live day instead of the re-pull's day (the fix dates it
  per source: account day, UTC for LinkedIn, Pacific for Search Console), the live gate could judge a window
  other than the one queried, the help text still said 30 days (3);
- LinkedIn: the live gate and each account's source worked out their windows separately (1);
- scoring: an answer of rows without a number scored as a wrong number (1).

**Decisions.**
- `restatement_days` stays "the days the source still revises" (`SEMANTICS.md`), not the re-pull length:
  Search Console 3 inside a 10-day re-pull, GA4 3 inside 7. `tests/unit/metrics/test_restatement_vs_repull.py`
  lists every pair and fails when one moves.
- `dlt` is pinned to the 1.32 line, because the insert-first merge builds on dlt's merge internals.
- Rows that carry no number or name are "no answer", for every answer shape.
- A credential expiry is judged by its UTC day (`docs/DEPLOY.md`, "Credential expiry"): it warns through
  the day and fails after it.
- A re-scored run is flushed to disk before it replaces its input.

**Left open.**
- The insert-first merge shows a window twice, not empty, if its last delete fails or a query lands between
  its steps; the over-count check is the backstop and the next re-pull repairs it.
- The account-day lookup in the Meta source runs even when a window is passed, and its rule is written in two
  places; the evaluation generator's LinkedIn and CRM child-id builders use the pattern fixed for Google ad
  groups; `_utc_iso`
  in the Twenty source does not pad years below 1000; the Wilson interval does not reject z < 0.
- Two checks against real responses, unchanged from T25: Meta deleted objects, LinkedIn cost rounding.

**Tests.** No xfail is left. Counts are in the pull request.

## T29 — Removed Meta objects, the ad list and the win rate (`t29-removed-ads-win-rate`)

Started from what an agent that pauses ads and grades market segments would have to read, and found that the
warehouse could not answer it, or answered it wrong.

**Bugs fixed.**
- **Archiving a Meta campaign erased its recent spend** (open item O3). Meta leaves archived and deleted
  objects out of account insights at campaign and ad level unless the request names their status, and each
  sync replaces its whole (account, day) window. The requests now name every documented status, at every
  level and breakdown. A test compares the list with the SDK's, so a new status fails an upgrade first.
- **A deleted or archived Meta object stayed `ACTIVE` in the lists for ever**, with its budget. The lists were
  merged on id, and Meta no longer returns such an object. Each load now replaces an account's whole list; a
  list cut short by the pacer replaces nothing.
- **`SELECT *`, or any read of `created_time` or `updated_time`, failed on the Meta campaign and ad set
  lists**: a plain `DateTime` declared over a Nullable raw column. An integration test now reads every column
  of every mart.
- A campaign archived before the first sync had spend but no campaign key; its key now comes from the insights.

**Added.**
- `marts.meta_ads_ad_list` and `meta_ad_count`: every ad with its status and creation day, delivering or not.
- `win_rate`, `average_won_amount`, `lost_opportunities`, `lost_amount`, and the company's `segment` and
  `subSegment` as dimensions. `win_rate` has no value until the closed-lost stages are configured.

**From T28's list.** One helper (`cadence_today`) holds the Meta day rule and the source no longer looks the
day up when a window is passed; `_utc_iso` pads years below 1000; the Wilson interval refuses z < 0. The
evaluation generator's child ids are left as they are: a test already holds them unique per campaign, and new
ids would change recorded ground truth.

**Decisions.**
- An account that lists nothing gets an empty list, unlike a report window that comes back empty: a list is a
  snapshot, and the next run writes it again. The run logs a warning.
- Archived and deleted objects are not pulled into the lists: Meta refuses `DELETED` on them, and an account may
  hold 100 000 archived ads.

**Left open.**
- One real response with a deleted campaign in it (`docs/DEPLOY.md`, "Upgrade"); LinkedIn cost rounding (O4).
- `win_rate` counts deals by the day they were created. By the day they closed needs a `became_lost` beside
  `became_won` in the timeline; for a long sales cycle that is the better number over a short period.
- `SEMANTICS.md` and the metric list changed, so an evaluation run from here on is not comparable with the
  recorded ones.
- No source for call recordings.

## T30 — Decision data for Meta ads (`t30-ads-decision-data`)

A program that pauses ads could not use this warehouse: all clicks instead of link clicks, conversions only inside JSON,
ad rows only for ad sets that were live at pull time, and no record of the days that were pulled. It needs to know that
a zero is a zero. The design is in `docs/design/ads-decision-data.md`.

**Added.** The `raw` table `meta_ads___decision_days`, one row per pull that holds a whole account day; the `raw`
table `meta_ads___decision_loads`, two rows per load of the campaigns report (it began, it ended; each
names the working folder it comes from); three
`marts` views that unfold it (`meta_ads_decision_days`, `_campaigns`, `_ads`); the setting
`sources.meta_ads.decision_events`; the command `decision --since`; the check `decision_data`; and the reader
`omw.decision_data.read_decision_data`. Without the setting
nothing is requested, made or checked.

**Seen and not changed here.** An empty answer clears a day of the campaigns report only for an account that has a
row on another day of the same window, from any campaign (the report is replaced by account and day, and
`omw.sources.slices.replace_slices` builds its clearing rows from the keys it was given). An account whose every day of
the window comes back empty keeps its older rows, for the hourly window of two days most of all. For the decision data
that errs to the safe side: the row keeps speaking against a zero until somebody confirms the day. For the ordinary
report it is a number Meta no longer gives.

**Built three times.** The first version kept the day, its campaigns and its ads in three tables and compared them in SQL at
every read. A review found eleven serious ways for one day's truth to come apart between the three. Now a day is one
row, and everything one pull can show is checked before it is written. The second version carried what earlier pulls had
seen from row to row; two runs at once, a failed run or a later report could lose it. Now the table only grows, and the
view weighs all of it at every read. A second table with notes from other reports and from people was tried and taken
out again: most of what a review found was about the order of notes and pulls. Both now arrive as part of a pull.

**Found while building.**
- Meta ignores `action_report_time` since 2025-06-10: a website conversion is dated on the day it happened. The day of
  the ad cannot be asked for, so nothing here pretends to.
- The SDK's cursor ends at an empty page even when Meta announces another. The decision reports are paged here instead.
- `pipeline.load()` leaves a package that was extracted and not normalized, and the next `pipeline.run(source)` then loads
  that one and returns without reading `source`. The Meta runs now use `omw.pipelines.pending.drain`.

**Left open.**
- The other seven sources still call `pipeline.load()` alone before a run (see the last point above). A crash between
  extract and normalize makes their next run load the old package only; the one after it is right again.
- No real account has been read. Exact equality of conversions between the grains is the strict choice; if Meta's own
  numbers differ, days stay unknown (nothing is paused) and the check says so. Whether a conversion can be counted in
  both windows is not documented either.
- When Meta leaves `inline_link_clicks` out, the `link_click` action of the same 1-day window stands in for it. Whether
  the two always agree is not documented.
- Meta reports 37 months back. An older account can never have its whole history here.
- Every pull is kept (about eleven rows per account and day in a year). Nothing prunes them yet.
- The pacing cost on a new app's lowest tier: watch `ops.pacing_events` in the first week.
- `ops.sync_runs` counts the rows of a run's last load, which is the decision data when it is switched on.
- One empty table joined the evaluation's schema, so a run from here on is not comparable with the recorded ones.
- Review round five changed how doubt is kept: what the campaigns report shows of a day is stored as a witness row before
  that report is replaced, so the view doubts an empty answer for any day, however old. The last word on a day is counted
  by the account's calendar. One run has one budget for older days, over all its accounts. A day that was not read again
  in time fails the check at any age, so after a long outage the check stays red until `decision --since` has caught up.
- Two runs of the Meta source share one dlt working folder. Each load now holds it alone (30 minutes of waiting at most),
  and the decision loads check that they carried their rows. The ordinary daily load holds the folder while it reads
  Meta, so an hourly run behind a paced daily load can end with "busy" and is started again by the scheduler.
- Review round six made the pieces of that one step. Every run of the Meta source, the hourly one too, puts what the
  campaigns report shows on record, checks that the rows are stored, and only then replaces the report, in one hold of the
  folder. The folder is held by its path, also while the pipeline is built. A witness no longer speaks against a day
  somebody confirmed as empty; only a later pull that shows delivery does. An event that is named with a count of zero is
  no delivery, and neither is the id of what an action was aimed at.
- What is the account's is said by one rule each: the day it was made is the earliest any pull ever said, its currency
  and time zone those of its newest pull. A day pulled under another currency or time zone is not whole and is pulled
  again; there is no account-wide conflict any more. A wrong early day of creation asks for history that may be out of
  reach.
- The check and `decision --since` use one rule for when a day's figures are overdue (`finality.read_by`). A day that
  missed its last daily read stays failed until it is read; before, it passed again once it was a week old.
- `verify_parts` asks once for the whole span, and a day's `pulls` entry now also says whether it is usable and the day
  of creation, so a pull of another day that changes either is noticed. Whoever stored the old two-part entries must
  read again.
- The hourly path of the Meta source is not run against the database by any test: the test account answers one day per
  request. A unit test proves the order (record, then replace, in one hold) for all three modes.

**Known limits when the review stopped.** Twelve rounds of review ended with these open. They were found by reading
the code, and no test here reproduces one. Most need two working folders on one warehouse, a run that dies or is
stopped at one moment, or a clock that is set back. Every round found about as many new ones as the round before had
closed, so read this list as the least there is. One working folder per warehouse keeps clear of the first, the
second and the fourth; account ids written without `act_` of the third; `--accept-empty` for one day at a time, given
while no run of the account is under way, of the fifth and the sixth. Only a fix keeps clear of the rest.
- *One folder per warehouse is checked too late.* The check runs when a load of the campaigns report begins. Before it,
  a second folder still loads a package it had left behind (and so can replace a newer report), installs the decision
  views again, and can append witness rows. `decision --since` from a second folder is not checked at all.
- *Without `decision_events` nothing is checked.* The loads table exists only with the setting, and a run that does not
  install the views (`apply_sql` off) skips the check against a warehouse that has an owner.
- *An account written as `act_123` in the account list* is looked up under that spelling when a dead load is searched
  for, and the record is stored under `123`. With the event removed from the setting, the dead load is not found.
- *The word that a load ended* is checked in storage by load and phase; the view matches account, load and folder. An
  end under another folder's name can pass the check. An empty load id is taken and replaced by a new one.
- *A confirmation can overtake a conversion.* A run that read a conversion and has not stored it yet finishes its read
  before the confirmation begins and stores after it. The view then takes the confirmed zero.
- *The same `--accept-empty` command, given again after a stop,* is refused for a day whose pull failed in the stopped
  run (its reason is no longer the dispute), and accepts a day that was confirmed, shown to have delivery, and came
  into dispute again since the command was first given. Nothing remembers which answer the operator looked at.
- *Two readings of the clock.* Whether a named day is over is decided at one reading and the confirmation is stamped
  at a later one. A clock set across midnight between them confirms a running day; a day that left the retention
  window between them is passed over without a word.
- *A pacer stop before the named accounts are checked* ends the command without an error, and a stop while the
  accounts are read raises before the stop is written to `ops.pacing_events`.
- *Tests.* A check of only the first row of an answer for a stray date, and a missing `date_stop` read as the day
  asked for, would both pass the unit tests.
