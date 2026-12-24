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

**Nothing is carried from one pull to the next.** The day view weighs every pull of a day at each read, so two runs at once cannot undo each other. Which rows of the day a row of the view was judged from is named by two of its columns: `pull_id`, the newest pull, and
`pulls`, how many there are. **The verdict itself is judged from more than those rows:** a load of the campaigns report that began makes `whole` 0 for an empty day while it is open, and a pull of another day can move `account_created`. Whoever keeps a verdict, or compares two reads, keeps `whole`, `reason` and `account_created` beside the two; the reader `omw.decision_data.read_decision_data` does, and its last comparison (`verify_parts`) holds all five against the warehouse.

Everything one pull can show is checked before its row is written. A pull that fails a check is stored too, with `whole` 0, the reason and no numbers.

| Checked | Why |
|---|---|
| Every row is of the account and the one day that were asked for, first and last date alike | Otherwise one account's spend judges another's ads |
| Spend and impressions are in every row; no number is blank, negative or a fraction where none can be | A blank is not a zero |
| The event's conversions come by their `7d_click` and `1d_view` parts | `value` follows each ad set's own setting |
| Every action says what it is, and a report with link clicks has the link click among its actions | Otherwise `actions` got lost, and the conversions with it |
| `inline_link_clicks`, which Meta leaves out when it is zero, is taken from the `link_click` action in the same 1-day window when that has any; an action without that window makes the day unknown | Two clicks too few make a good ad a dead one |
| No campaign and no ad has two rows in the pull; ads have their campaign, and campaigns their account total | A missing parent is not a zero, however small its children are |
| The campaigns add up to the account, and the ads of each campaign to it, **to the unit**: spend, impressions, link clicks, and conversions after a click and after a view, each on its own | Whoever decides on this data decides on exact totals. A day that is a cent apart is a day nobody can use, and one missing conversion is one ad judged wrongly |
| Every announced page was read, an empty one in between included, and the report ends | The SDK's cursor stops at an empty page |

**A day that does not add up is unknown, however little is missing.** There is no tolerance: its pull is stored as one that failed, every run asks for it again like for any day that cannot be used, and the check fails for it while it is due. Where Meta's own totals differ by a cent as a rule, no day of that account is ever usable; the first read of a real account shows whether they do.
Nothing pulls a whole day again once Meta has had its last word on it, after 28 days, and no command does: a day that is whole adds up, and a day that does not is asked for again by itself. `--accept-empty` is no such command: it is taken only for a day whose empty answer is in dispute (below), and it ends with an error, before anything is pulled, for a day that is whole, for a day that is unknown for any other reason, for a day that is not over by the account's calendar of now, for a day Meta no longer reports on, for an account that is no part of the run and for one that cannot be read now. A named day that is whole and was confirmed before is done and is passed over, so a command that was stopped half way is given again as it was. **A confirmation is of the answer somebody looked at:** right before the day is asked for, the view must still judge it by the same pull and still call it disputed; when a pull arrived in between, the day is not asked for, and the run reports it as a day to look at again.

**Three empty answers agree with one another**, so an empty day needs more than that. It is not usable when:
- any pull ever showed delivery on it: an impression, spend, a link click or a conversion, on a row of this account and this day. One number above zero is enough, also in an answer that cannot be read as an exact count (an event with a window missing), and
  in the readable rows of a page that is otherwise broken. A pull that broke off counts from its first page, also when the pacer stopped it on a good answer; or
- the ordinary report of the campaigns shows on it what this data counts: an impression, spend, or a link click or the account's own event with a count above zero (`counted_action`: `value` and the attribution windows count, each named in `is_count` after Meta's reference of the action statistics; every other field says what the action was of, and counts nothing, whatever number it holds). **That word is stored as a row of its own, a witness, before the run replaces the report** (`witness_activity`), by every run of the source, the hourly one too, and again by every decision run. **And once more right after the load, in the same hold:** an hourly run pulls no decision data, and a conversion it has just brought in for a day that was known as zero stands against that zero at once, not from the next run on. The look at the report, the witness rows, the proof that they are in the warehouse and the load that replaces the report are one hold of the pipeline's folder: no other run writes between them, and a load that lost the rows ends the run before anything is replaced.
  So it outlives the replacement, a failed pull and a stopped run, and it reaches any day, however old and however final its pull: the view holds every empty answer for that day to be unknown, and the day is pulled again like any other that cannot be used.
  A witness is never a day's newest pull; a day only a witness knows was never pulled. **A witness does not speak against a confirmation** (`--accept-empty`), whenever it was written: it repeats what a report showed before, and whoever confirmed the day had that report. Only a later pull that shows delivery does.

**A load of the campaigns report is on record from before it begins until somebody has looked at what it left** (`begin_load`, `report_load`, `raw.meta_ads___decision_loads`). Every run of the source writes that its load has begun, replaces the report, looks at what the report shows then (`witness_activity`), and only then writes that the load has ended, under the id of the word that it began; all of it in one hold of the folder, and also when the load fails, because the report is what it is by then. A process that dies between leaves the load begun. **While an account has a load that began and did not end, the view believes no empty answer for a day from the first day of that load on** (`reason`: the report is being loaded, and nobody has looked yet). So nobody reads a zero that a conversion, loaded a moment ago, stands against. A day that delivered is no empty answer, and a day somebody confirmed as empty is believed through a load.

**Nothing but its own second word ends a load:** no clock is asked, and no other load, however late it began. Each word carries the name of the working folder it comes from (`omw.pipelines.pending.writers`: made once, kept beside the folder's lock, so who holds the lock is who writes under the name) and the conversion the account counted then. **A load is ended only by a word of the folder that began it**: the view matches the two by id and by folder. The next run of that folder finds the load, knows that it is dead because it holds the folder itself, looks at the report for the conversion the dead load counted (which need not be today's, and need not be configured any more: the run asks for every account whose report it can replace), and ends it before it begins its own.

**One warehouse takes the Meta reports from one working folder.** Two folders would replace each other's reports unseen: they share the destination's staging tables, and neither holds the other's lock. So a run that finds a word of another folder in the warehouse, about any account, begun or ended, replaces nothing and ends with `LoadUnderWayError`, which names that folder. It checks before its own word and once more after it, and looks at the report again after that; two folders that begin in the same moment therefore both take their word back, or one does, and nothing is replaced by the one that saw the other. That second check relies on a word being readable as soon as it is stored, which holds on one ClickHouse server and not on a replicated one that answers reads from a replica that lags. The rule is kept for the Meta source, through its load record; the other sources have no such record, and loading them from two folders at once is not supported either. The check runs when a load of the campaigns report begins, and what a second folder can still do before it is listed in `docs/THREADS.md` (T30, "Known limits when the review stopped").

A row is stored under the day it begins, so the days a load replaces are the days it asked for: an answer with a row that begins or ends on another day than the one asked ends the load of that day with an error (`omw.sources.meta_ads.source`), and nothing of it is stored.

The price: the empty days of the window (two days for the hourly run, seven and 28 for the daily and the weekly) are unknown for as long as each load takes, to a reader who asks in that moment; and after a process was killed, or when the look itself fails, until the next run of the same folder. **A second folder never loads the Meta reports of this warehouse**, a hand run from a developer's checkout included. A folder that is lost for good takes its name with it: whoever knows that nothing of it runs any more adds its name, which the error gives, as a line of the file `.<pipeline>.writer` beside the folder that goes on; that folder then counts the lost one's words as its own and ends what it left. The same step settles two folders that both wrote before either saw the other: a person says which one goes on. A name that is added while its folder still runs, and a copy of a folder that is run beside the original, let two folders load at once: nothing can tell them apart. The scheduler keeps its folder on the volume `scheduler-state`, so a restart loses nothing.

**The pipeline's folder is held by one run at a time** (`omw.pipelines.pending.alone`), by its path, also while the pipeline is built: dlt wipes a folder that has no state yet. The directory is found once (`pending.pipelines_home`: the one given, else the one dlt is configured with, else dlt's own) and given to dlt outright, so the folder that is locked is the folder that is built. A hold belongs to one thread of one process: a process forked inside it waits like any other. Whoever waits longer than 30 minutes ends with `PipelineBusyError`.

**A package an earlier run left behind is finished first** (`pending.drain`), and a job of it that failed for good is an error of the run that finishes it, whatever dlt is set to do about such jobs. Where dlt raises on them itself (its default) the package stays, and every run ends there until somebody has looked at it (`dlt pipeline <name> drop-pending-packages` when it cannot be loaded). What a lost package did not store is not in the warehouse, so the next plan asks for it again.

An answer whose account total is nothing while a campaign or an ad shows something does not add up, like any other that is apart. So nobody can confirm a day as empty on it.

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
new one before Meta had answered with anything, and the process died before its load. (An answer that a report has failed is an answer, also when it is the one the pacer stops on: that day is unknown.) Nothing is stored then that contradicts it, but it grows old, and the check says so. The pacer may also stop on an answer that was fine but came
close to the limit: it is read, and the day is unknown until it is pulled again.

| What went wrong | What follows |
|---|---|
| Meta's answer fails a check, or a report ends as failed | That day is unknown. The other days go on |
| Meta refuses, or the connection breaks | That day is unknown and the account's other days are not asked for. The run exits with 1, and the scheduler tries again |
| The pacer stops | The run ends cleanly with the days it has. `ops.pacing_events` holds the reason |
| A day stays empty although it had delivered | It stays unknown. When somebody has looked and Meta is right: `decision --since <day> --accept-empty <account>:<day>`. That pulls the day once more, and when the answer is empty again it is the confirmation. It is taken for such a day only: any other day that is named ends the command with an error before anything is pulled. It holds for that day until a pull shows delivery that was still being read when the confirmation began, or later; what the campaigns report keeps saying no longer counts |

Days nobody has pulled come first, the newest of them leading. Then the usable ones, the longest unread first. Days that cannot be used come last, so one that never works does not hold up the rest: a scheduled run tries the seven of
them that waited longest, however old they are, and a backfill tries all.

**The last word on a day.** Meta changes a day for 28 days, and the daily and weekly runs read it again meanwhile. Their last read may still be too early, or may have failed to come. So a day is read once more after those 28 days, counted
**by the account's own calendar** (`finality.is_final`, the one rule for the loader, the check and the reader): a read at three in the morning UTC is still the evening before in Los Angeles.

**The budget is the run's, not the account's.** Over all its accounts together one run takes, besides its windows, the seven unusable older days that waited longest and the seven days that waited longest for their last read: 14 days, 42 report jobs at most.
A backfill tries every unusable day, and reads every day **that it names** that is due for its last read; of the days before `--since` it takes seven like any run. That is how a long gap is caught up: `decision --since <first day of the gap>`.

**Two runs of this source share one working folder.** A package one of them has extracted and not loaded is taken by the other's load, which then returns without its own rows. So each load holds the folder alone (`pending.alone`, up to 30 minutes of waiting, then an error
the scheduler retries; the ordinary daily load holds it for as long as it reads Meta, so behind a daily load that is being paced an hourly run can end that way), a decision run asks Meta first and holds the folder only for the load itself, every load is checked to have carried its rows and made again if not, and every pull is checked to be stored.

## Reading it safely

`omw.decision_data.read_decision_data` is the reader; use it or do the same:

1. Read `_days` for one account and range. Use only days with `whole = 1` and the event you decide on. A day before `account_created` is known
   to be empty. Any other day is unknown. The last days are read again every day: look at `pulled_at` too.
2. Read `_campaigns` and `_ads` in pages with a fixed order, each page under the row limit of your user. The `agent` profile cuts a longer result off without an error.
3. Read `_days` again. It must be the same, every row must carry the `pull_id` of its day, and every whole day must have exactly `campaign_rows` and `ad_rows` rows.
   If not, a new pull arrived or the read was cut short: start again. A pull that is on its way needs no flag: a day is one row, so you get the pull before it or the pull after it, never a part of either.
4. The account's currency, time zone and day of creation are the account's, not the range's, and the view says them alike on every row, from **every** pull of the account. **The day of creation is the earliest any pull ever said**, whichever day that pull was of
   and whatever was said since: a later word can ask for more history and never excuse a day (Meta leaves it out at times; one pull that has it is enough). **Nor does it excuse a day on which delivery was seen**, by a pull or by a witness: when that day is earlier than any word of the account's making, it is the day the history starts. The loader asks for days from that day on too. **Currency and time zone are those of the pull that began last.**
   A day whose own newest pull was made under another currency or time zone is not whole, and is pulled again like any day that cannot be used; a day that is the odd one after that repair, on the next run. A wrong early day of creation asks for history that may
   be out of Meta's reach: then the account never has its whole history, and the check says which days are missing.
5. `final` names the usable days whose pull was the last word. Any other usable day may still be restated.

The `agent` user has 1,000 queries an hour for everything. The reader never asks more than 200: read a long history of a large account in parts, then call `verify_parts` with all of them. It checks that the parts are of one account and event, agree on its
currency, time zone and day of creation, and that each range still holds exactly what its part was read from: the same pulls, **judged alike** (`pulls` names the pull, how many rows the day has, whether it is usable and the day of creation, because a pull of any
other day can change the last two). It asks once for the whole span, a query for every 5,000 days, however many parts there are. If not, something came in between: read again.

On a usable day, an ad without a row delivered nothing.

**Changing the event.** Days that were pulled for the earlier event keep it in the column `event` until `decision --since` has pulled them again.

## The check

`decision_data` starts from the configured accounts. One without any day yet is a warning: it was made today, or its first run is still to come. An account that cannot be read ends its run with an error. A day is due once it has been over in the account's own zone for as
long as the source's freshness budget. It fails for a day that is not whole, was counted for another event, or is one that should have been read again and was not (a day later than that budget): by the daily run in its first week, by the weekly one after, and then once more for the last word.
**A day that looks whole and was not read again in time fails at any age, until a read comes:** its figures are old, and nothing else shows that to whoever reads them. One rule says when (`finality.read_by`, counted in elapsed time, so it never steps back on a night the clocks change), for the check and for the backfill alike: in its first
week a day is read within the last day; after that within the last week, and never before its last daily read was due, so a day that missed its daily reads does not pass again by growing older. After a long outage that can be many days; `decision --since` from the
first of them reads every one of them again and clears it. Days pulled under another currency or time zone than the account has now fail like any day that is not whole (above).
It warns when older days cannot be used, carry another event **or were never pulled though the account was there** (from the day it was made, or from the first day Meta still reports on; how many days are older than that is said too), because whoever needs the whole history then knows nothing. An account that no pull ever learned the making of gets that warning as well, and so does one whose first days are older than Meta's reports and were never stored: they cannot be had any more, however complete the rest is. How far Meta reports back is counted from the account's day now, as the loader counts it, not from the day that is due. It warns of whole days that are not exact (above), and when the last 28 days show link clicks and no conversion: then the event's name is probably wrong. All warnings of an account are named together.
A new account therefore warns until `decision --since <the day it was made>` has run.
Taking an account out of the setting ends its pulls and its check. What was stored stays.

## Cost

Three report jobs per account and day: 21 for the daily window, 84 for the weekly one, and up to 42 more per run for older days (above). A backfill needs three per missing day, in loads of 28
days; the pacer may stop it, and the same command goes on from there. One load of 28 days in memory at a time; 5,000 ads make a day of about 300 KB before compression.
Meta reports 37 months back; an older account's first days cannot be had, and the run says so.
