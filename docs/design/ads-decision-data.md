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
a new `pull_id`, and **the pull that began last counts**, whichever run finished first. Of two that began in the same moment the failed one counts. The views in `marts` pick that one, a single copy of it, and unfold it.

**Nothing is carried from one pull to the next.** The day view weighs every pull of a day at each read, so two runs at once cannot undo each other. What a row of the view was judged from is named by two of its columns: `pull_id`, the newest pull, and
`pulls`, how many there are.

Everything one pull can show is checked before its row is written. A pull that fails a check is stored too, with `whole` 0, the reason and no numbers.

| Checked | Why |
|---|---|
| Every row is of the account and the one day that were asked for, first and last date alike | Otherwise one account's spend judges another's ads |
| Spend and impressions are in every row; no number is blank, negative or a fraction where none can be | A blank is not a zero |
| The event's conversions come by their `7d_click` and `1d_view` parts | `value` follows each ad set's own setting |
| Every action says what it is, and a report with link clicks has the link click among its actions | Otherwise `actions` got lost, and the conversions with it |
| `inline_link_clicks`, which Meta leaves out when it is zero, is taken from the `link_click` action in the same 1-day window when that has any; an action without that window makes the day unknown | Two clicks too few make a good ad a dead one |
| No campaign and no ad has two rows in the pull; ads have their campaign, and campaigns their account total | A missing parent is not a zero, however small its children are |
| The campaigns add up to the account, and the ads of each campaign to it: spend, impressions and link clicks within 1% or one unit; conversions after a click and after a view exactly, each kind on its own | This catches the ad whose only conversion is missing |
| Every announced page was read, an empty one in between included, and the report ends | The SDK's cursor stops at an empty page |

**Three empty answers agree with one another**, so an empty day needs more than that. It is not usable when:
- any pull ever showed delivery on it: an impression, spend, a link click or a conversion, on a row of this account and this day. A pull that broke off counts from its first page, also when the pacer stopped it on a good answer; or
- the ordinary report of the campaigns shows any activity on it, before or after the run that pulls the day has loaded that report anew. Such a pull is stored as not whole and remembers the delivery.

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
new one before Meta had answered with anything, and the process died before its load. Nothing is stored then that contradicts it, but it grows old, and the check says so. The pacer may also stop on an answer that was fine but came
close to the limit: it is read, and the day is unknown until it is pulled again.

| What went wrong | What follows |
|---|---|
| Meta's answer fails a check, or a report ends as failed | That day is unknown. The other days go on |
| Meta refuses, or the connection breaks | That day is unknown and the account's other days are not asked for. The run exits with 1, and the scheduler tries again |
| The pacer stops | The run ends cleanly with the days it has. `ops.pacing_events` holds the reason |
| A day stays empty although it had delivered | It stays unknown. When somebody has looked and Meta is right: `decision --since <day> --accept-empty <account>:<day>`. That pulls the day once more, and when the answer is empty again it is the confirmation. It holds for that day until a pull shows delivery that was still being read when the confirmation began, or later; what the campaigns report keeps saying no longer counts |

Days nobody has pulled come first, the newest of them leading. Then the usable ones, the longest unread first. Days that cannot be used come last, so one that never works does not hold up the rest: a scheduled run tries the seven of
them that waited longest, however old they are, and a backfill tries all.

**The last word on a day.** Meta changes a day for 28 days, and the daily and weekly runs read it again meanwhile. Their last read may still be too early, or may have failed to come. So a day is read once more after those 28 days, by any run, seven per run at most.

## Reading it safely

`omw.decision_data.read_decision_data` is the reader; use it or do the same:

1. Read `_days` for one account and range. Use only days with `whole = 1` and the event you decide on. A day before `account_created` is known
   to be empty. Any other day is unknown. The last days are read again every day: look at `pulled_at` too.
2. Read `_campaigns` and `_ads` in pages with a fixed order, each page under the row limit of your user. The `agent` profile cuts a longer result off without an error.
3. Read `_days` again. It must be the same, every row must carry the `pull_id` of its day, and every whole day must have exactly `campaign_rows` and `ad_rows` rows.
   If not, a new pull arrived or the read was cut short: start again. A pull that is on its way needs no flag: a day is one row, so you get the pull before it or the pull after it, never a part of either.
4. The account's currency, time zone and day of creation must be the same over the whole range. The reader refuses a range in which they changed. Meta leaves the day of creation out at times; one pull that has it is enough.

The `agent` user has 1,000 queries an hour for everything. The reader never asks more than 200: read a long history of a large account in parts, then ask `read_pulls` for the whole range and
compare it with the `pulls` of the parts. If they differ, something came in between: read again.

On a usable day, an ad without a row delivered nothing.

**Changing the event.** Days that were pulled for the earlier event keep it in the column `event` until `decision --since` has pulled them again.

## The check

`decision_data` starts from the configured accounts. One without any day yet is a warning: it was made today, or its first run is still to come. An account that cannot be read ends its run with an error. A day is due once it has been over in the account's own zone for as
long as the source's freshness budget. It fails for a day that is not whole, was counted for another event, or is one that the daily or the weekly run should have read again and did not (a day later than that budget).
It warns when older days cannot be used, carry another event, or were not read again within a week after Meta stopped changing them, because whoever needs the whole history then knows nothing, and when the last 28 days show link clicks and no conversion: then the event's name is probably wrong.
Taking an account out of the setting ends its pulls and its check. What was stored stays.

## Cost

Three report jobs per account and day: 21 for the daily window, 84 for the weekly one. A backfill needs three per missing day, in loads of 28
days; the pacer may stop it, and the same command goes on from there. One day in memory at a time; 5,000 ads make a row of about 300 KB before compression.
Meta reports 37 months back; an older account's first days cannot be had, and the run says so.
