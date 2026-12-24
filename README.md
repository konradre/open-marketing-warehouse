# open-marketing-warehouse

An open-source data layer for marketing agents: scheduled ingestion pipelines, a ClickHouse warehouse, and a
read-only SQL path for the agent. `DESIGN.md` is the source of truth; `docs/THREADS.md` lists the build
threads.

**Status:** the seven sources, the post-sync checks, the metric layer and the read-path evaluation are in
place. `make demo` below runs all of it on synthetic data.

## Quickstart: the demo

Needs Docker (with Compose v2) and [uv](https://docs.astral.sh/uv/). No platform account, no API key and no
`.env` file.

```bash
git clone https://github.com/konradre/open-marketing-warehouse.git
cd open-marketing-warehouse
make demo
```

The first run pulls the images; after that it takes about 20 seconds. `make demo` does six things and prints
each one:

1. **Generate.** A synthetic company is written to `data/demo/` as fixture files: 90 days of all seven
   sources, in the JSON shapes the platform APIs answer with, in two snapshots. `initial/` is what every API
   said yesterday. `restated/` is what it says today: one more day, and the recent days revised the way each
   platform revises them (Meta and Google Ads conversions still arriving, Search Console and GA4 days still
   filling in, Stripe invoices going from `open` to `paid`, Twenty deals moving stage).
2. **First load.** The real dlt pipelines load `initial/` in fixture mode: Search Console through its
   16-month chunked backfill, the others through one wide window. Fixture mode swaps one thing, the HTTP
   transport: the clients, the paging, the dlt sources, the merges and the marts SQL are the production code.
   Nothing leaves the machine.
3. **Daily sync.** Each pipeline runs its ordinary daily sync against `restated/`, re-fetches its rolling
   window and replaces it. The demo prints how many days came back with different numbers and that no row
   exists twice.
4. **Marts.** The views in `marts`, and one campaign key shared by the ad platforms, GA4 (`utm_campaign`),
   Stripe (customer metadata) and Twenty (the `campaignKey` field), printed as a table.
5. **Checks.** Freshness, over-count and row-count (`omw check`), all passing.
6. **Five questions** through `query_metrics` as the `agent` user, one answer mood each:

```
[2/5] What did each Meta campaign spend over the last 7 days, in dollars?
  query_metrics({"metrics": ["meta_spend", "meta_clicks"], "dimensions": ["campaign_key"], "filters": {"currency": "USD"}, "time_range": "last_7_days"})
  mood: disclose
  caveat: meta_ads.campaigns: days from 2026-10-21 on are inside the source's 28-day restatement window and may still change
    campaign_key         meta_spend  meta_clicks
    gadgets_launch       1,772.10    2,493
    lead_gen_ebook       1,322.65    1,462
    ...
[4/5] What was our spend last week?
  mood: clarify
  reason: 'spend' can mean 3 metrics; ask for one by name
[5/5] How many people did our Meta ads reach in total over the last 7 days?
  mood: refuse
  reason: meta_reach is not additive: it can only be asked at its own grain ...
```

The other two are a plain `serve` (organic clicks by device over settled days) and a cross-source `disclose`
(return on ad spend per campaign key: three ad platforms joined to Stripe revenue).

**The data agrees with itself.** A campaign has one key everywhere. Its clicks on the ad platforms become
its sessions in GA4. A lead-gen campaign's conversions are the lead forms Meta and LinkedIn list, and a
share of those leads are the people and opportunities in Twenty. A sales campaign's conversions are
sign-ups; half become paying Stripe customers whose metadata carries the key, and a deal won in Twenty
becomes a Stripe customer too. GA4's key events are the Stripe sign-ups of that day. The known traps are in
on purpose: named Search Console queries cover about two thirds of the clicks (the rest is anonymised),
GA4 folds the long tail into `(other)`, Meta's ad level leaves out a paused ad set, there are two
currencies, and one LinkedIn campaign is named differently and gets its key by hand.

**The demo only replaces its own data.** It loads the same `raw` tables the real pipelines load, so it
refuses to run on a warehouse that holds anything else (a real sync, the evaluation seed) unless you pass
`--force` (`make demo DEMO_ARGS=--force`). `make demo-drop` removes what it loaded.

The steps on their own, and the knobs:

```bash
uv run omw demo generate --days 120 --seed 7 --today 2026-11-18   # fixtures only; the same arguments give the same files
uv run omw demo load --snapshot initial                           # empty the warehouse, load the whole history
uv run omw demo load --snapshot restated                          # one daily sync; prints what it restated
uv run omw demo ask                                               # the five answers again
uv run omw demo run --verbose                                     # everything, with the pipelines' own log lines
```

To see a check fail and the metric layer say so, plant a fault: `uv run omw demo run --fault overcount` counts
GA4's channel grain twice on three recent days. The over-count check fails on exactly those days, and a sixth
question about sessions by channel is answered with that failure as a caveat. The run still exits 0, because
the failure is the one the fault is there to cause.

The code is in `omw/demo/`: `world.py` and `funnel.py` (the company), `fixtures/` (the generator, one module
per source), `replay/` (fixture mode) and `load.py` (the pipeline calls).

## Boundary

- The agent reads only from the warehouse, in SQL, through a `SELECT`-only user with row, time, memory and
  per-hour caps that it cannot raise (`sql/00_*.sql`, proven by `tests/integration/`).
- The agent writes only through the platform APIs, with a narrow token per platform. Out of scope here.
- The pipelines pull the platforms on a schedule, from one process. Pacing lives there.

## Stack

- Ingestion: [dlt](https://dlthub.com)
- Warehouse: [ClickHouse](https://clickhouse.com)
- Agent read path: [mcp-clickhouse](https://github.com/ClickHouse/mcp-clickhouse), connected as the `agent` user
- Optional, off by default: LibreChat (`chat` profile), Langfuse (`observability` profile)

## Development setup

For work on the repo, or to load your own accounts. Needs Docker (with Compose v2) and
[uv](https://docs.astral.sh/uv/).

```bash
cp .env.example .env            # laptop defaults; change the passwords for anything shared
cp .dlt/secrets.toml.example .dlt/secrets.toml
uv sync --all-groups
make up                         # ClickHouse on 127.0.0.1:8123/9000, mcp-clickhouse on 127.0.0.1:8000/mcp
make test                       # unit + integration tests against the running stack
```

On first start the ClickHouse container runs `sql/00_*.sql`: the `raw`, `marts` and `ops` databases, the
`pipeline` and `agent` users, the agent's settings profile, quota and grants. After editing those files on a
running container, `make bootstrap` re-applies them.

`make gate` runs what CI runs: `ruff`, `mypy`, unit tests, then the integration tests with the compose stack.

Optional UIs need their secrets in `.env` (see the comments in `.env.example`):

```bash
make chat                       # LibreChat on 127.0.0.1:3080, with the warehouse MCP server wired in
make observability              # Langfuse on 127.0.0.1:3000
deploy/profiles-env.sh .env     # first boot: fills the LIBRECHAT_* and LANGFUSE_* secrets with random values
make profiles-smoke             # boots both profiles and proves they answer (CI runs this on every push)
make scheduler-smoke            # builds the scheduler image and runs every job once in fixture mode (CI too)
```

## Sources

### Search Console

`omw.sources.search_console` pulls `searchanalytics.query` into one table per grain (`core`, `queries`,
`pages`, `query_page`, `countries`, `devices`) and exposes them as `marts.search_console_<grain>` views.

**Search Console access** (one-time, per property):

1. In Google Cloud, enable the *Google Search Console API* on a project and create a service account with
   a JSON key (IAM & Admin > Service accounts > Keys). Save the file outside the repo.
2. In Search Console, open the property > Settings > Users and permissions > Add user, and add the service
   account's email (`...@...iam.gserviceaccount.com`) with *Full* or *Restricted* permission. Without this
   step the API answers 403 and the sync stops with a message naming the property.
3. Put the key path and the properties in `.dlt/secrets.toml` under `[sources.search_console]`
   (`site_urls` exactly as Search Console names them: `sc-domain:example.com` or `https://example.com/`).

Then:

```bash
uv run python -m omw.pipelines.search_console backfill   # the 16 months Google keeps, oldest first, 90-day chunks
uv run python -m omw.pipelines.search_console daily      # re-fetch the last 10 days and replace them
```

The backfill is resumable: each chunk is its own load, a failed chunk stops the run and keeps the completed
ones, and the next run continues from the last completed chunk (progress lives in the dlt state, next to
the data). The daily sync replaces the whole `(property, search type, day)` slice it fetched, so Google's
2–3 day restatement never leaves duplicates. A daily run that loads no `core` rows fails.

### Meta Ads

`omw.sources.meta_ads` pulls the lists of campaigns, ad sets and ads and daily insights at campaign level
(and at ad level for live ad sets, with `--level ad`), exposed as `marts.meta_ads_campaigns` and
`marts.meta_ads_ads`; `--breakdown age_gender|countries|placements` (repeatable, or
`sources.meta_ads.breakdowns`) pulls campaign-level breakdown presets into `marts.meta_ads_age_gender`,
`marts.meta_ads_countries` and `marts.meta_ads_placements`, each checked against the campaigns grain;
`marts.meta_ads_campaign_list` and `marts.meta_ads_ad_set_list` list the entities with their statuses,
schedules and budgets in the account currency, and `marts.meta_ads_ad_list` every ad with its status and
creation day, also one that never delivered (each load replaces an account's lists, so an archived or deleted
object leaves them; its spend stays in the insights); `--leads` (or `sources.meta_ads.leads`) pulls the lead-ads
submissions of every ad into `marts.meta_ads_leads` as counts only, the answers stay in `raw`. Every API call goes through the pacer in `omw/pacing/`: it reads Meta's usage headers,
slows down above 75% utilisation, and ends the run cleanly near 100% or on a rate-limit error, writing the
reason to `ops.pacing_events` instead of retrying into the limit. A run that ended early loads the days it
completed and is not logged as a sync, so an account whose runs keep stopping fails the freshness check.

Setup: create a system user in Meta Business Settings, give it `ads_read` on the ad accounts, generate a
token, and put the token, the account ids (without `act_`) and the token's expiry date in
`.dlt/secrets.toml` under `[sources.meta_ads]`. The sync warns 7 days before the expiry and refuses to run
after it.

```bash
uv run python -m omw.pipelines.meta_ads daily              # re-fetch the last 7 days and replace them
uv run python -m omw.pipelines.meta_ads weekly             # reconcile the last 28 days (Meta restates that far back)
uv run python -m omw.pipelines.meta_ads daily --level ad   # ad-level insights for live ad sets
uv run python -m omw.pipelines.meta_ads daily --leads      # also the lead-ads submissions (token needs leads_retrieval)
uv run python -m omw.pipelines.meta_ads decision --since 2026-01-01   # fill the decision data from that day on
```

**Decision data** is for a program that pauses ads. Name the one conversion of each account under
`sources.meta_ads.decision_events` (find it with `SELECT DISTINCT JSONExtractString(arrayJoin(JSONExtractArrayRaw(actions)),
'action_type') FROM marts.meta_ads_campaigns`), and the daily and weekly runs also fill
`marts.meta_ads_decision_days`, `_campaigns` and `_ads`. A day counts only when `whole = 1`: every ad is there, and the
ads, the campaigns and the account's own total agree. Any other day is unknown, whatever its row says. How a program
reads this safely is in `docs/design/ads-decision-data.md`.

### Google Ads

`omw.sources.google_ads` runs GAQL through the REST `searchStream` endpoint: daily campaign and ad group
performance (impressions, clicks, cost, conversions, conversion value) plus the campaign list, exposed as
`marts.google_ads_campaigns`, `marts.google_ads_ad_groups`, `marts.google_ads_search_terms` (the search term grain,
which undercounts campaigns because Google withholds low-volume terms), `marts.google_ads_asset_groups` (Performance
Max asset groups) and `marts.google_ads_campaign_list`. Google
attributes conversions for up to 30 days after the click, so the daily run re-fetches the last 31 days (the
lag plus the click day) and replaces them.
`cost_micros` is kept as Google reports it; the views divide it into a `Decimal` amount in the account
currency.

**Google Ads access** (one-time):

1. In the manager (MCC) account, apply for a developer token under Tools > API Center (test-account access
   is immediate; production access needs Google's approval).
2. In Google Cloud, enable the Google Ads API and create an OAuth client (desktop or web). Run the OAuth
   consent once for a user with access to the accounts and keep the refresh token.
3. Put the developer token, client id and secret, refresh token, the manager account id
   (`login_customer_id`) and the client account ids (`customer_ids`, digits only) in `.dlt/secrets.toml`
   under `[sources.google_ads]`. A customer the token cannot see fails the run with Google's
   `authorizationError` in the message.

```bash
uv run python -m omw.pipelines.google_ads daily    # re-fetch the last 31 days and replace them
```

The API version is pinned in `omw/sources/google_ads/client.py` (`api_version` in config overrides it);
Google sunsets each version about a year after release.

### GA4

`omw.sources.ga4` runs the Data API `runReport` for four grains (`core` by day, `channels`, `landing_pages`,
`campaigns` by session campaign/source/medium), exposed as `marts.ga4_<grain>`. GA4 folds high-cardinality
values into an `(other)` row; the row is kept and flagged with `is_other` so the breakdowns still sum to
`core`. The daily run re-fetches the last 7 days (GA4 revises recent days) and replaces them;
`--days 400` does a first load.

Access: enable the *Google Analytics Data API* on a Google Cloud project, create a service account with a
JSON key, and add its email as a *Viewer* on each property (GA4 Admin > Property access management). Put the
key path and the numeric property ids in `.dlt/secrets.toml` under `[sources.ga4]`.

```bash
uv run python -m omw.pipelines.ga4 daily              # last 7 days
uv run python -m omw.pipelines.ga4 daily --days 400   # first load
```

### Stripe

`omw.sources.stripe` lists customers and subscriptions in full and merges them on id, loads every invoice on
its first run and from then on re-fetches the invoices
created in the last 90 days and merges them (they change until paid or voided), and appends balance
transactions incrementally. Those are immutable but for one field: a transaction is loaded while `pending`
and becomes `available` later, so `marts.stripe_balance` derives its status from `available_on`.
Attribution metadata (`campaign_key`, `utm_source`, `utm_medium`,
`utm_campaign`) is lifted from each object's `metadata`. `marts.stripe_revenue` is one row per paid invoice
with the campaign key resolved invoice → subscription → customer; `marts.stripe_revenue_daily` sums it by
day, currency and campaign key; `marts.stripe_subscriptions` lists subscriptions with their attribution;
`marts.stripe_balance` is one row per balance transaction (charges, refunds, disputes, payouts, fees) for net
revenue after refunds and fees.

Access: create a restricted API key (Developers > API keys) with read access to customers, subscriptions,
invoices, balance transactions and events (the hourly `stripe_today` reads the events), and put it in `.dlt/secrets.toml` under `[sources.stripe]`.

```bash
uv run python -m omw.pipelines.stripe daily
```

### LinkedIn Ads

`omw.sources.linkedin_ads` loads ad accounts, campaign groups (with their daily/total budgets and the
budget-optimisation flag), campaigns and creatives through dlt's declarative `rest_api` resources, and
daily campaign and creative analytics (`adAnalytics`, pivots `CAMPAIGN` and `CREATIVE`), exposed as
`marts.linkedin_ads_campaigns`, `marts.linkedin_ads_creatives` and `marts.linkedin_ads_campaign_list`. The daily run re-fetches the last 7 days and replaces them.
`adAnalytics` does not paginate and limits a response to 15 000 elements, so a response that reaches the
limit is never trusted: the window is split by date, then a single day by campaign, and a request that
cannot be made smaller fails the run instead of loading a short slice. The
`LinkedIn-Version` header is pinned in `omw/sources/linkedin_ads/version.py`; every run warns three months
before LinkedIn retires that version and refuses to run after it.

**LinkedIn Ads access** (one-time): create an app in the LinkedIn Developer Portal, associate it with a
company page, and request the *Advertising API* product. LinkedIn reviews the application (this takes
days to weeks and needs a business justification); until it is approved the app cannot read ad data. Then
run the 3-legged OAuth flow once with the `r_ads` and `r_ads_reporting` scopes for a user who has at least
Viewer access on the ad accounts, keep the refresh token (valid for a year), and put the client id, secret,
refresh token and sponsored account ids in `.dlt/secrets.toml` under `[sources.linkedin_ads]`.

`--leads` (or `sources.linkedin_ads.leads`) also pulls the lead-gen form responses submitted inside the window
into `marts.linkedin_ads_leads` as counts only; the token then needs the `r_marketing_leadgen_automation` scope.

```bash
uv run python -m omw.pipelines.linkedin_ads daily    # re-fetch the last 7 days and replace them
uv run python -m omw.pipelines.linkedin_ads daily --leads   # also the lead-gen form responses
```

### Twenty (CRM)

`omw.sources.twenty` loads companies, people, opportunities, notes, tasks and timeline activities from a self-hosted Twenty through dlt's
declarative `rest_api` resources: cursor paging (`starting_after`), incremental on `updatedAt` (only
records changed since the last run), merged on id, plus a deleted-records pass per object (`deletedAt`
filter, incremental on `deletedAt`) so soft-deleted records drop out of the marts. `marts.twenty_pipeline` is one row per opportunity
with its stage, amount, company, point of contact and the campaign key resolved opportunity → person →
company; `marts.twenty_pipeline_by_stage` sums it by stage, currency and campaign key; `marts.twenty_activity` is one
row per note or task and the company, person or opportunity it is attached to, with the opportunity's campaign key.

`marts.twenty_timeline` is Twenty's own change feed (`timelineActivities`): one row per event on a company,
person, opportunity, note or task, dated by the day it happened, with the fields an update changed and, for
an opportunity, the stage it left and the stage it entered. It dates what the pipeline view cannot:
`crm_stage_changes` counts stage moves by the day they happened and `crm_wins` the moves into a closed-won
stage, where `won_opportunities` dates a win by the day the opportunity was created. The before and after
values of an edit stay in `raw`. The feed grows with every edit; `--no-timeline` (or
`sources.twenty.timeline = false`) leaves it out of a run. Both shapes of the object Twenty has shipped are
read (`name` with `opportunityId`, and the type snapshot with `targetOpportunityId`).

**Twenty access**: create an API key in Twenty (Settings > Developers > API keys) and put it with the
instance URL in `.dlt/secrets.toml` under `[sources.twenty]`. For attribution, add custom fields named
`campaignKey`, `utmSource`, `utmMedium` and `utmCampaign` (text) to the objects your sign-up flow writes
to; the pipeline reads them when present and leaves the columns empty otherwise. Two more, `segment` and
`subSegment` (text or select) on companies, split `win_rate`, `average_won_amount` and the pipeline metrics by
market.

**Closed-won stages**: `marts.twenty_pipeline.is_won` marks the opportunities in a closed-won stage, and the
`won_opportunities` and `won_amount` metrics read it. Twenty's default pipeline ends in `CUSTOMER`; a
workspace that renames that stage or closes deals in several names them as Twenty stores them (upper snake
case), in `.dlt/config.toml` or on the command line. The next sync rewrites the view:

```toml
[sources.twenty]
won_stages = ["CLOSED_WON", "RENEWED"]
lost_stages = ["CLOSED_LOST"]
```

```bash
uv run python -m omw.pipelines.twenty daily --won-stage CLOSED_WON --won-stage RENEWED
```

`is_lost` marks the closed-lost stages the same way (`lost_stages`, `--lost-stage`). Twenty's default
pipeline has no lost stage, so the default is none; an opportunity that is neither won nor lost is open. `win_rate` is won / (won + lost)
and has no value until the lost stages are named.

```bash
uv run python -m omw.pipelines.twenty daily    # everything changed since the last run
```

## Running it on a host

[`docs/DEPLOY.md`](docs/DEPLOY.md) is the operator's guide: a VPS or a laptop, where each secret lives, the
schedule, alerts, backup and restore, log rotation and upgrades. In short:

```bash
make scheduler                  # the `scheduler` profile: every source on its cadence, one job at a time
make schedule                   # every job, its next slot and how its last run ended
make job JOB=ga4                # one job now: the sync, its post-sync checks, the run log, the failure hook
make backup && make backup-verify   # BACKUP ... TO Disk, then the restore drill into scratch databases
```

- **Cadences** (`[schedule]` in `.dlt/config.toml`, UTC): every source once a day on its own rolling window;
  Meta daily with a 7-day re-pull and weekly with the 28-day reconcile, which replaces the daily run on its
  day. `"off"` takes a source out of the schedule and out of the checks.
- **Hourly:** every rolling window ends yesterday, so `meta_ads_today`, `google_ads_today`, `ga4_today` and
  `stripe_today` re-fetch yesterday and today once an hour (Stripe through its events), and Twenty's
  incremental sync runs hourly. Set `[intraday] timezone` to the ad accounts' timezone; the daily windows end on
  the last day that is over in `[daily] timezone` (default the same; with accounts in several zones, the
  westernmost). An answer whose
  window reaches today says the day is not over.
- **A job that fails is retried** twice, half an hour apart (`[scheduler] retries`, `retry_minutes`); the
  hook fires when the last attempt has failed too. An hourly job is not retried (its next slot is) and
  alerts only on news: a sync that starts failing, a check that newly fails.
- **After every sync**, the checks of that source run, and once an hour all of them do, so a source that
  stopped syncing turns stale between its own slots. `omw sync <job>` exits 1 when the sync failed and 3
  when it loaded but a check failed, and sends a webhook and/or an e-mail (`[alerts]` in
  `.dlt/secrets.toml`) either way.
- **systemd timers** instead of the container loop: `deploy/systemd/`, rendered from the same schedule by
  `omw schedule systemd`.
- **Rehearsal without credentials:** `omw schedule run --fixtures <dir>` runs the same loop against the
  demo's fixture files.

## Post-sync checks

`omw check` runs after the syncs and exits non-zero on any failure, so a scheduler sees it:

- **over-count**: every breakdown grain (Search Console queries/pages/countries/devices, GA4 channels/landing
  pages/campaigns, Google ad groups, Meta ads) must not exceed its `core` grain by more than 1% on any
  group over the last 28 days;
- **freshness**: every source's last successful sync must be within its budget (`[checks.freshness_hours]`
  in `.dlt/config.toml`); a source that never synced, an empty sync log or an expired Meta token fails.
  A run that pulled nothing, or that the Meta pacer ended early, is not a successful sync;
- **row-count sanity**: the last 7 days of each core grain against the 7 before: a collapse to zero fails,
  a swing beyond 3x warns;
- **expiry**: a credential with a recorded end date (`token_expires_at` in the source's section of
  `.dlt/secrets.toml`) warns 14 days ahead and fails after the day; LinkedIn's pinned API version warns
  three months before it leaves support.

A source whose jobs are all `"off"` in `[schedule]` is left out of the freshness and expiry checks; its
over-count and row-count rules still run, as they do for a source named with `omw check --source`.

Results go to `ops.check_results`; `ops.freshness` is the view the agent can read (one row per source
with the latest verdict).

```bash
uv run omw check                 # all sources
uv run omw check --source ga4    # one source
```

## Metric layer

`SEMANTICS.md` says what every measure means. `metrics/*.yaml` defines the metrics (one report grain per
`marts` view, one measure per entry, derived cross-source measures such as `roas`, `cac` and
`pipeline_cac`), validated by the pydantic schema in `omw/metrics/schema.py` on every test run.
`omw.metrics.server` is the `query_metrics` MCP server (stdio): `list_metrics`, `list_dimensions` and
`query_metrics(metrics, dimensions, filters, time_range, compare)`. `time_range` is `{start, end}` or a
name (`yesterday`, `last_7_days`, `last_30_days`, `last_90_days`, `month_to_date`, `last_month`,
`year_to_date`, `today`) resolved against the server's clock. It compiles one `SELECT` per request (one CTE
per source for cross-source measures, joined on the common grain), checks it is a single `SELECT`/`WITH`,
runs it as the `agent` user, and answers with a mood: `serve`, `disclose` (with caveats), `clarify` (with
candidates) or `refuse` (with the reason). The latest post-sync verdicts (`ops.check_verdicts`, written by
`omw check`) become caveats: a stale source, or a failed over-count or row-count check on a report the
answer used, is disclosed next to the numbers.

What the layer will and will not answer is declared in the YAML and checked on every test run:

- **How a metric aggregates.** `aggregation` is `sum`, `rate` (recomputed at the requested grain),
  `distinct` (a distinct count over a report declared `row_level`, recounted at any grain) or `native` (a
  count the source already deduplicated per row, such as Meta reach or GA4 daily users: served only at its
  own grain). `omw/metrics/ddl.py` checks the declarations against the views in `sql/`: every dimension
  and metric column exists, a `row_level` view does not group, and no `sum` reads a column the view's own
  comment calls not additive.
- **Money needs a currency.** A measure in a currency (spend, revenue, budgets, ROAS, CAC) asked without
  the `currency` dimension or a filter on one currency answers `clarify`; it is never added up across
  currencies.
- **Snapshots.** Campaign and budget lists and the subscription list are declared `snapshot`: the state at
  the last sync, no `date`, so `time_range` is optional and `compare` is refused.
- **Comparisons.** `compare` is `previous_period` (as many days just before), `week` (7 days earlier),
  `month` or `year` (the calendar period before: September against 1 to 31 August). The answer states both
  windows in its `comparison` field.

```bash
uv run python -m omw.metrics.setup     # once: creates marts.campaign_keys (the cross-platform campaign key mapping)
uv run python -m omw.metrics.server    # the MCP server on stdio; OMW_CLICKHOUSE_HOST / OMW_AGENT_PASSWORD from the environment
```

**Campaign keys.** `marts.campaign_keys` maps each platform's campaign id to one cross-platform key. Every
Meta, Google Ads and LinkedIn Ads sync derives a key for each campaign it loaded: the slug of the campaign
name (`Widgets - Prospecting` → `widgets_prospecting`), so campaigns named alike on two platforms share a key
and Stripe or Twenty attribution metadata only has to carry that slug. The slug keeps letters of any script
(`Café Promo` → `café_promo`, `Распродажа` → `распродажа`). Before T19 it kept ASCII letters only
(`caf_promo`; a name with no ASCII letter or digit had no key): a key stored under that rule is kept while the
campaign keeps its name (up to case, spacing or Unicode form), and a new campaign of the same name on another
platform gets the stored key too, so metadata tagged with the older form keeps joining. An older form that two
different names shared (`Promo ü` and `Promo` were both `promo`) stays with the rows that hold it and goes to
no new campaign. A rename derives today's form; to move a campaign to it
without a rename, retag its Stripe and Twenty metadata, then `omw campaign-keys set` the new key. Rows set by
hand outrank derived ones and survive every sync:

```bash
uv run omw campaign-keys sync                                   # derive keys now (each ad sync does this too)
uv run omw campaign-keys sync --dry-run                         # print the keys a sync would add or change; write nothing
uv run omw campaign-keys set google_ads 20010002 widgets_q4 --name "Generic - Widgets"
uv run omw campaign-keys list --source google_ads
```

## Evaluation

`eval/README.md` reports how the two read paths compare on 134 marketing questions with known answers:
schema plus raw SQL through mcp-clickhouse against `SEMANTICS.md` plus `query_metrics`. `make eval-seed`
loads a deterministic synthetic warehouse for every source and grain, and `make eval-report` runs the
offline planners through both arms and rewrites the results. A real-model run is optional
(`uv sync --group eval`, then `uv run omw eval run --planner model`).

## Layout

```
omw/            Python package: sources/, pacing/ (Meta header-aware pacer), pipelines/, checks/, metrics/ (schema, compiler, MCP server), eval/ (read-path evaluation harness), demo/ (synthetic fixtures, fixture mode, `make demo`), scheduler/ (job table, `omw sync`, the loop, failure hook, systemd units), backup/ (backup, restore drill, restore)
metrics/        metric definitions (YAML), validated by omw/metrics/schema.py
SEMANTICS.md    business semantics for the agent
eval/           read-path evaluation: README.md (results), questions.json (ground truth), results/
sql/            ClickHouse DDL; 00_* is the bootstrap (databases, users, profile, quota, grants), NN_<source>_* marts views
deploy/         docker-compose.yml, ClickHouse config and init script, LibreChat config, scheduler/ (image), systemd/ (timer units)
docs/           DEPLOY.md (running it on one host), THREADS.md (build briefs)
tests/          unit/ (no services), integration/ (ClickHouse + mcp-clickhouse), fixtures/<source>/
```
