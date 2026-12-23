# Decision data for Meta ads

Status: built on `t30-ads-decision-data`, not merged. Read by one kind of client: a program that pauses or scales ads.

## The problem

The reports in `marts.meta_ads_*` answer questions, and a number that is a little short is a caveat. A program that pauses
ads reads the same shortfall as "this ad converts nothing" and stops a winner. So every number needs its proof: was the
day pulled, is all of it here, and does it agree with what the platform says in total?

## One pull per account and day

A pull asks Meta for three reports of one day, one after the other: the account, every campaign, every ad. Every row gets
the `pull_id`. The day's record holds the account's total and how many rows the other two returned.

| Rule | Reason |
|---|---|
| Ads are asked for by every status of their own; the ad set's status is not filtered | An ad in a set that was paused since has spent money and may have converted |
| `inline_link_clicks`, not `clicks` | `clicks` counts likes and expands |
| One event per account, read from its `7d_click` and `1d_view` parts | `value` follows each ad set's own setting; two rules on one page count a lead twice |
| A day is pulled only once it is over in the account's time zone | A running day is always short |
| A fraction, a missing window, a second row or a wrong date is the day's `problem`, and none of its rows is used | Guessing would look like data |

**The date of a conversion.** Since 2025-06-10 Meta ignores `action_report_time`. An action on Meta (a link click) counts on the
day of the impression; a conversion elsewhere (a form on the website) counts on the day it happened
([Meta, Insights best practices](https://developers.facebook.com/documentation/ads-commerce/marketing-api/insights/best-practices)).
So the spend that earned a conversion may lie up to seven days before it, and a client decides how long it waits before it calls spend wasted.

## When a day is whole

`marts.meta_ads_decision_days` recomputes it from the stored rows at every read. Nothing is trusted because a load said so.

1. The pull had no `problem`.
2. The stored rows are as many as were returned. A load in progress, or a lost row, fails here.
3. No campaign and no ad has two rows.
4. The campaigns add up to the account: spend, impressions and link clicks within 1% or one unit, conversions exactly.
5. The ads of each campaign add up to it, by the same measure. This catches the ad whose only conversion is missing.

`_campaigns` and `_ads` show rows of whole days only. On a whole day an ad without a row delivered nothing. A day that is not
listed was never pulled. `account_created` tells the days before which there was nothing to pull.

**Reading it safely.** Read `_days`, then the rows, then `_days` again. The same `pull_id`s mean that no load finished in between.

**Changing the event.** Days that were pulled for the earlier event keep it, in the column `event`; a client uses only days that carry the event
it decides on. The check `decision_data` fails until `decision --since` has pulled the rest again.

## Cost

Three report jobs per account and day: 21 for the daily window, 84 for the weekly one. A backfill needs three per missing day, in
loads of 28 days; the pacer may stop it, and the same command goes on from there.
