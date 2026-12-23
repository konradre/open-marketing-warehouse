# Decision data for Meta ads

Status: built on `t30-ads-decision-data`, not merged. Read by one kind of client: a program that pauses ads.

## The problem

The reports in `marts.meta_ads_*` answer questions, and a number that is a little short is a caveat. A program that pauses
ads reads the same shortfall as "this ad converts nothing" and stops a winner. So every number needs its proof: was the
day pulled, is all of it here, and does it agree with what the platform says in total?

## One pull, one row

A pull asks Meta for three reports of one day, one after the other: the account, every campaign, every ad. All of it goes
into **one row** of `raw.meta_ads___decision_days`, with the campaigns and the ads packed inside. ClickHouse stores a row whole or not
at all, so a day is never half loaded and never loses an ad. A row never changes and is never deleted: a new pull is a new row with
a new `pull_id`, and **the pull that began last counts**, whichever run finished first. The views in `marts` pick that one, a single copy of it, and unfold it.

Everything is checked before the row is written. A pull that fails a check is stored too, with `whole` 0, the reason and no numbers.

| Checked | Why |
|---|---|
| Every row is of the account and the one day that were asked for, first and last date alike | Otherwise one account's spend judges another's ads |
| Spend and impressions are in every row; no number is blank, negative or a fraction where none can be | A blank is not a zero |
| The event's conversions come by their `7d_click` and `1d_view` parts | `value` follows each ad set's own setting |
| Every action says what it is, and a report with link clicks has the link click among its actions | Otherwise `actions` got lost, and the conversions with it |
| `inline_link_clicks`, which Meta leaves out when it is zero, is taken from the `link_click` action when that has any | Two clicks too few make a good ad a dead one |
| No campaign and no ad has two rows in the pull; ads have their campaign, and campaigns their account total | A missing parent is not a zero, however small its children are |
| The campaigns add up to the account, and the ads of each campaign to it: spend, impressions and link clicks within 1% or one unit; conversions after a click and after a view exactly, each kind on its own | This catches the ad whose only conversion is missing |
| A day that ever showed delivery, in a broken pull or in the campaigns report too, is not empty now | Three empty answers agree with one another |
| Every announced page was read, an empty one in between included, and the report ends | The SDK's cursor stops at an empty page |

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
new one before it had received a page, and the process died before its load. Nothing is known then that contradicts it, but it grows old, and the check says so.

| What went wrong | What follows |
|---|---|
| Meta's answer fails a check, or a report ends as failed | That day is unknown. The other days go on |
| Meta refuses, or the connection breaks | That day is unknown and the account's other days are not asked for. The run exits with 1, and the scheduler tries again |
| The pacer stops | The run ends cleanly with the days it has. `ops.pacing_events` holds the reason |
| A day stays empty although it had delivered | It stays unknown. When somebody has looked and Meta is right: `decision --since <day> --accept-empty <account>:<day>`. It holds for that day only, until delivery shows again |
| The campaigns report has delivery for a day stored as empty | The next run reads that day again, however old it is |

Days nobody has pulled come first, the newest of them leading. Days that failed before come last, so one that never works does not hold up the rest.

## Reading it safely

`omw.decision_data.read_decision_data` is the reader; use it or do the same:

1. Read `_days` for one account and range. Use only days with `whole = 1` and the event you decide on. A day before `account_created` is known
   to be empty. Any other day is unknown. The last days are read again every day: look at `pulled_at` too.
2. Read `_campaigns` and `_ads` in pages with a fixed order, each page under the row limit of your user. The `agent` profile cuts a longer result off without an error.
3. Read `_days` again. It must be the same, every row must carry the `pull_id` of its day, and every whole day must have exactly `campaign_rows` and `ad_rows` rows.
   If not, a new pull arrived or the read was cut short: start again.

On a usable day, an ad without a row delivered nothing.

**Changing the event.** Days that were pulled for the earlier event keep it in the column `event` until `decision --since` has pulled them again.

## The check

`decision_data` starts from the configured accounts, so one that was never pulled fails too. A day is due once it has been over in the account's own zone for as
long as the source's freshness budget. It fails for a day that is not whole, was counted for another event, or lies in the last seven and was not read again for a day longer than that.
It warns when older days carry another event, and when the last 28 days show link clicks and no conversion: then the event's name is probably wrong.
Taking an account out of the setting ends its pulls and its check. What was stored stays.

## Cost

Three report jobs per account and day: 21 for the daily window, 84 for the weekly one. A backfill needs three per missing day, in loads of 28
days; the pacer may stop it, and the same command goes on from there. One day in memory at a time; 5,000 ads make a row of about 300 KB before compression.
Meta reports 37 months back; an older account's first days cannot be had, and the run says so.
