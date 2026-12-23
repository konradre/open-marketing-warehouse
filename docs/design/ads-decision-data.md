# Decision data for Meta ads

Status: built on `t30-ads-decision-data`, not merged. Read by one kind of client: a program that pauses ads.

## The problem

The reports in `marts.meta_ads_*` answer questions, and a number that is a little short is a caveat. A program that pauses
ads reads the same shortfall as "this ad converts nothing" and stops a winner. So every number needs its proof: was the
day pulled, is all of it here, and does it agree with what the platform says in total?

## One pull, one row

A pull asks Meta for three reports of one day, one after the other: the account, every campaign, every ad. All of it goes
into **one row** of `raw.meta_ads___decision_days`, keyed by account and day, with the campaigns and the ads packed inside.
ClickHouse stores a row whole or not at all, so a day is never half loaded and never loses an ad. It changes only by being replaced, and
then its `pull_id` is another one. The views in `marts` pick the newest row of a day and unfold it.

Everything is checked before the row is written. A pull that fails a check is stored too, with `whole` 0, the reason and no numbers.

| Checked | Why |
|---|---|
| Every row is of the account and the day that were asked for | Otherwise one account's spend judges another's ads |
| Spend and impressions are in every row; no number is blank, negative or a fraction where none can be | A blank is not a zero |
| The event's conversions come by their `7d_click` and `1d_view` parts | `value` follows each ad set's own setting |
| Link clicks are both in `inline_link_clicks` and among the actions, or in neither | Meta leaves out a field that is zero. This tells it from a field that got lost |
| No campaign and no ad has two rows in the pull | |
| The campaigns add up to the account, and the ads of each campaign to it: spend, impressions and link clicks within 1% or one unit; conversions after a click and after a view exactly, each kind on its own | This catches the ad whose only conversion is missing |
| A day that delivered before, or that the campaigns report shows spend for, is not empty now | Three empty answers agree with one another |
| Every announced page was read, an empty one in between included | The SDK's cursor stops there |

What is asked for:

- **Every ad by its own status.** The ad set's status is not filtered: an ad in a set that was paused since has spent money and may have converted.
- **`inline_link_clicks`**, not `clicks`, which counts likes and expands.
- **One event per account.** Two rules on one page count a lead twice.
- **Days that are over** in the account's own time zone. An account that does not state its time zone or currency has no decision data.

**The date of a conversion.** Since 2025-06-10 Meta ignores `action_report_time`. An action on Meta (a link click) counts on the
day of the impression; a conversion elsewhere (a form on the website) counts on the day it happened
([Meta, Insights best practices](https://developers.facebook.com/documentation/ads-commerce/marketing-api/insights/best-practices)).
So the spend that earned a conversion may lie up to seven days before it, and a client decides how long it waits before it calls spend wasted.

## When a pull fails

The newest pull of a day counts, whether or not it worked. If the platform corrected a day and the pull that saw the correction broke off, the
earlier numbers may be wrong, so they are not shown again until a pull succeeds. Two cases keep the earlier pull: the pacer stopped the
new one before it had read any answer, and the process died before its load. Nothing was learned that contradicts it, and it is as old as the freshness check allows.

| What went wrong | What follows |
|---|---|
| Meta's answer fails a check, or a report ends as failed | That day is unknown. The other days go on |
| Meta refuses, or the connection breaks | That day is unknown and the account's other days are not asked for. The run exits with 1, and the scheduler tries again |
| The pacer stops | The run ends cleanly with the days it has. `ops.pacing_events` holds the reason |
| A day stays empty although it had delivered | It stays unknown. When somebody has looked and Meta is right: `decision --since <day> --accept-empty` |

Days nobody has pulled come first, the newest of them leading. Days that failed before come last, so one that never works does not hold up the rest.

## Reading it safely

1. Read `_days` for the account: `date`, `whole`, `event`, `pull_id`, `campaign_rows`, `ad_rows`. Use only days with `whole = 1` and the event you
   decide on. A day before `account_created` is known to be empty. Any other day is unknown.
2. Read `_ads` and `_campaigns` in pages with a fixed order (`ORDER BY account_id, date, ad_id`), each page under the row limit of your user: the `agent` profile
   cuts a longer result off without an error.
3. Count. For every day of step 1, the rows with that day's `pull_id` must be exactly `ad_rows` and `campaign_rows`. If not, the read was cut short or a new pull arrived: start again.

On a whole day, an ad without a row delivered nothing. `tests/integration/test_meta_decision.py` holds this reader (`read_ads`).

**Changing the event.** Days that were pulled for the earlier event keep it in the column `event`. The check `decision_data` fails until `decision --since` has pulled them again.

## The check

`decision_data` starts from the configured accounts, so one that was never pulled fails too. A day is due once it has been over in the account's own zone for as
long as the source's freshness budget. It warns when whole days show link clicks and never a conversion: then the event's name is probably wrong.
Taking an account out of the setting ends its pulls and its check. What was stored stays.

## Cost

Three report jobs per account and day: 21 for the daily window, 84 for the weekly one. A backfill needs three per missing day, in loads of 28
days; the pacer may stop it, and the same command goes on from there. One day in memory at a time; 5,000 ads make a row of about 300 KB before compression.
