-- sql/20_meta_ads_marts_decision.sql
-- Decision data for Meta ads (docs/design/ads-decision-data.md). raw.meta_ads___decision_days holds one row per account
-- and pull with everything it returned of one day, checked before it was written. Nothing in it is ever changed. The day
-- view picks the pull that began last and holds it against every other pull of the day, and against the witness rows: what
-- the ordinary report of the campaigns showed of the day, stored before that report was replaced. The other two unfold the
-- pulls it accepts. Applied by omw.pipelines.meta_decision. SQL SECURITY DEFINER keeps raw invisible.
CREATE OR REPLACE VIEW marts.meta_ads_decision_days (
    source LowCardinality(String) COMMENT 'Always meta_ads',
    report LowCardinality(String) COMMENT 'Always decision_days',
    account_id LowCardinality(String) COMMENT 'Meta ad account id without the act_ prefix',
    date Date COMMENT 'Day in the ad account time zone. Only days that were over when they were pulled',
    whole UInt8 COMMENT '1: every ad of the day is here, and every total equals the rows below it to the unit (the account its campaigns, each campaign its ads). 0: the day is unknown, and the zeros in its row mean nothing. A day without a row here was never pulled: unknown too',
    reason String COMMENT 'Why the day is not whole, empty when it is',
    event LowCardinality(String) COMMENT 'The one Meta action type counted as a conversion in this pull',
    currency LowCardinality(String) COMMENT 'Currency of the ad account, as its newest pull says, whichever day that pull was of',
    timezone LowCardinality(String) COMMENT 'IANA time zone of the ad account, as its newest pull says. A day that was pulled under another currency or time zone is not whole',
    spend Decimal(38, 9) COMMENT 'The account total Meta reports for the day, in the account currency. Means nothing unless whole = 1',
    impressions UInt64 COMMENT 'The account total. Means nothing unless whole = 1',
    link_clicks UInt64 COMMENT 'The account total of clicks on links (inline_link_clicks, 1-day click window). Means nothing unless whole = 1',
    conversions UInt64 COMMENT 'The account total of the event: within 7 days of a click or 1 day of a view. A conversion outside Meta is dated on the day it happened, not on the day of the ad. Means nothing unless whole = 1',
    campaign_rows UInt64 COMMENT 'How many rows meta_ads_decision_campaigns has for this pull. Fewer were read: the read was cut short',
    ad_rows UInt64 COMMENT 'How many rows meta_ads_decision_ads has for this pull. Fewer were read: the read was cut short',
    pull_id String COMMENT 'Identity of the pull. The rows of one pull never change, and a new pull has a new id',
    pulls UInt64 COMMENT 'How many rows of the day are stored, pulls and witnesses. Together with pull_id it names the rows of the day this row was judged from. The verdict is judged from more than those: a load of the campaigns report that began can make whole 0, and a pull of another day can move account_created. Whoever keeps a verdict keeps whole, reason and account_created with the two',
    pulled_at DateTime64(6, 'UTC') COMMENT 'When the pull began (UTC)',
    account_created Date COMMENT 'Day the ad account was made: the EARLIEST day any pull of the account ever said, whichever day that pull was of and whether or not a newer pull replaced it. Or the first day on which delivery was ever seen, when that is earlier still. Every day before it is known to hold nothing. 1970-01-01: no pull ever knew'
) DEFINER = CURRENT_USER SQL SECURITY DEFINER AS
WITH
    -- Of two pulls that began in the same moment the failed one counts: then nobody knows.
    newest AS (
        SELECT account_id, date, whole, problem, delivery_seen, event, currency, timezone, spend, impressions, link_clicks,
               conversions_click, conversions_view, campaign_rows, ad_rows, pull_id, pulled_at, account_created
        FROM raw.meta_ads___decision_days WHERE NOT ifNull(witness, false)
        ORDER BY pulled_at DESC, whole ASC, pull_id DESC LIMIT 1 BY account_id, date
    ),
    -- An empty answer is believed when no pull of the day and no witness ever showed delivery, or when somebody confirmed the
    -- day and every PULL that showed any had ended before the pull that confirmed it began. A witness does not speak against a
    -- confirmation, whenever it was written: it repeats what a report showed before, and whoever confirmed had that report.
    seen AS (
        SELECT account_id, date, uniqExact(pull_id) AS pulls, countIf(delivery_seen) AS deliveries,
               countIf(confirmed_empty) AS confirmations, maxIf(pulled_at, confirmed_empty) AS confirmed_at,
               maxIf(finished_at, delivery_seen AND NOT ifNull(witness, false)) AS pull_seen_at
        FROM raw.meta_ads___decision_days GROUP BY account_id, date
    ),
    -- What is the account's and not a day's, from EVERY pull of it, one rule each, and no two pulls can tie. The day it was
    -- made is the earliest any pull ever said: a later word can only ask for more history, never excuse a day. Nor does it
    -- excuse a day on which delivery was seen, by a pull or by a witness: then the account is as old as that day at least,
    -- whatever was said of its making (and where nobody ever said, the day stays unknown: 1970-01-01 is the least). Its currency and time zone are those of the pull that began last (of two in one
    -- moment, the one with the greater id).
    known AS (
        SELECT account_id,
               minIf(account_created, account_created > toDate('1970-01-01') AND NOT ifNull(witness, false)) AS said,
               minIf(date, delivery_seen) AS delivered, countIf(delivery_seen) AS deliveries,
               if(deliveries > 0, least(said, delivered), said) AS created,
               argMaxIf(currency, (pulled_at, pull_id), NOT ifNull(witness, false)) AS currency,
               argMaxIf(timezone, (pulled_at, pull_id), NOT ifNull(witness, false)) AS timezone
        FROM raw.meta_ads___decision_days GROUP BY account_id
    ),
    -- The loads of the campaigns report (raw.meta_ads___decision_loads): each began, and ended once somebody had looked
    -- at what the report shows after it. The second word carries the id of the first, and nothing but that word ends a
    -- load, and only when it comes from the working folder that began it (writer): no clock is asked, and no other load,
    -- however late it began. A load that began and did not end left a report
    -- nobody has looked at, and a conversion it brought in may stand against a day that is known as empty.
    -- An account without one has no row here: whatever the join puts in its place (join_use_nulls), it holds no day.
    loading AS (
        SELECT account_id, min(first_day) AS first_day, count() AS open
        FROM (
            SELECT account_id, load_id, writer, minIf(first_day, phase = 'begun') AS first_day
            FROM raw.meta_ads___decision_loads GROUP BY account_id, load_id, writer
            HAVING countIf(phase = 'begun') > 0 AND countIf(phase = 'ended') = 0
        ) GROUP BY account_id
    )
SELECT 'meta_ads' AS source, 'decision_days' AS report, d.account_id AS account_id, d.date AS date, toUInt8(reason = '') AS whole,
       multiIf(
           d.currency != k.currency OR d.timezone != k.timezone,
           'the day was pulled under another currency or time zone than the account has now',
           NOT d.whole, if(d.problem = '', 'the pull failed', d.problem),
           NOT d.delivery_seen AND s.deliveries > 0 AND (s.confirmations = 0 OR s.pull_seen_at >= s.confirmed_at),
           'Meta answers that nothing was delivered, and delivery has been seen',
           NOT d.delivery_seen AND s.confirmations = 0 AND ifNull(l.open, 0) > 0 AND ifNull(d.date >= l.first_day, 0),
           'the report of the campaigns is being loaded, and nobody has looked yet at what it shows now', '') AS reason,
       d.event AS event, k.currency AS currency, k.timezone AS timezone,
       d.spend AS spend, toUInt64(d.impressions) AS impressions, toUInt64(d.link_clicks) AS link_clicks,
       toUInt64(d.conversions_click + d.conversions_view) AS conversions,
       toUInt64(d.campaign_rows) AS campaign_rows, toUInt64(d.ad_rows) AS ad_rows,
       d.pull_id AS pull_id, s.pulls AS pulls, d.pulled_at AS pulled_at, k.created AS account_created
FROM newest AS d
INNER JOIN seen AS s ON s.account_id = d.account_id AND s.date = d.date
INNER JOIN known AS k ON k.account_id = d.account_id
LEFT JOIN loading AS l ON l.account_id = d.account_id;

CREATE OR REPLACE VIEW marts.meta_ads_decision_campaigns (
    source LowCardinality(String) COMMENT 'Always meta_ads',
    report LowCardinality(String) COMMENT 'Always decision_campaigns',
    account_id LowCardinality(String) COMMENT 'Meta ad account id without the act_ prefix',
    currency LowCardinality(String) COMMENT 'Currency of the ad account',
    date Date COMMENT 'Day in the ad account time zone. Whole days only: read meta_ads_decision_days for the days that are missing',
    campaign_id String COMMENT 'Meta campaign id, whatever its status. No row on a whole day: it delivered nothing',
    spend Decimal(38, 9) COMMENT 'Amount spent in the account currency. Never add it to the ads grain',
    impressions UInt64 COMMENT 'Times an ad of the campaign was on screen',
    link_clicks UInt64 COMMENT 'Clicks on links',
    conversions UInt64 COMMENT 'Conversions of the event named in meta_ads_decision_days',
    pull_id String COMMENT 'The pull the row belongs to. Use it only beside the day with the same pull_id'
) DEFINER = CURRENT_USER SQL SECURITY DEFINER AS
SELECT 'meta_ads' AS source, 'decision_campaigns' AS report, r.account_id AS account_id, r.currency AS currency, r.date AS date,
       c.1 AS campaign_id, c.2 AS spend, c.3 AS impressions, c.4 AS link_clicks, c.5 + c.6 AS conversions, r.pull_id AS pull_id
FROM (
    SELECT account_id, date, currency, pull_id, campaigns FROM raw.meta_ads___decision_days
    WHERE pull_id IN (SELECT pull_id FROM marts.meta_ads_decision_days WHERE whole) LIMIT 1 BY pull_id
) AS r
ARRAY JOIN JSONExtract(r.campaigns, 'Array(Tuple(String, Decimal(38, 9), UInt64, UInt64, UInt64, UInt64))') AS c;

CREATE OR REPLACE VIEW marts.meta_ads_decision_ads (
    source LowCardinality(String) COMMENT 'Always meta_ads',
    report LowCardinality(String) COMMENT 'Always decision_ads',
    account_id LowCardinality(String) COMMENT 'Meta ad account id without the act_ prefix',
    currency LowCardinality(String) COMMENT 'Currency of the ad account',
    date Date COMMENT 'Day in the ad account time zone. Whole days only: read meta_ads_decision_days for the days that are missing',
    campaign_id String COMMENT 'Meta campaign id',
    adset_id String COMMENT 'Meta ad set id',
    ad_id String COMMENT 'Meta ad id, whatever its own status or that of its ad set. No row on a whole day: it delivered nothing',
    spend Decimal(38, 9) COMMENT 'Amount spent in the account currency. Never add it to the campaigns grain',
    impressions UInt64 COMMENT 'Times the ad was on screen',
    link_clicks UInt64 COMMENT 'Clicks on links',
    conversions UInt64 COMMENT 'Conversions of the event named in meta_ads_decision_days',
    pull_id String COMMENT 'The pull the row belongs to. Use it only beside the day with the same pull_id'
) DEFINER = CURRENT_USER SQL SECURITY DEFINER AS
SELECT 'meta_ads' AS source, 'decision_ads' AS report, r.account_id AS account_id, r.currency AS currency, r.date AS date,
       a.1 AS campaign_id, a.2 AS adset_id, a.3 AS ad_id, a.4 AS spend, a.5 AS impressions, a.6 AS link_clicks,
       a.7 + a.8 AS conversions, r.pull_id AS pull_id
FROM (
    SELECT account_id, date, currency, pull_id, ads FROM raw.meta_ads___decision_days
    WHERE pull_id IN (SELECT pull_id FROM marts.meta_ads_decision_days WHERE whole) LIMIT 1 BY pull_id
) AS r
ARRAY JOIN JSONExtract(r.ads, 'Array(Tuple(String, String, String, Decimal(38, 9), UInt64, UInt64, UInt64, UInt64))') AS a;
