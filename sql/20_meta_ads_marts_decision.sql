-- sql/20_meta_ads_marts_decision.sql
-- Decision data for Meta ads (docs/design/ads-decision-data.md): which days are whole, and the rows of those days only.
-- A day is whole when the stored rows are exactly the ones its pull returned and the three grains agree. That is
-- recomputed here from the rows on every read, so a load in progress, a lost row or a failed pull reads as not whole.
-- Applied by omw.pipelines.meta_ads after a load that pulled decision data. SQL SECURITY DEFINER keeps raw invisible.
CREATE OR REPLACE VIEW marts.meta_ads_decision_days (
    source LowCardinality(String) COMMENT 'Always meta_ads',
    account_id LowCardinality(String) COMMENT 'Meta ad account id without the act_ prefix',
    date Date COMMENT 'Day in the ad account time zone. Only days that were over when they were pulled',
    whole UInt8 COMMENT '1: every row of the day is here and the grains agree. 0: treat every number of the day as unknown, never as zero. A day without a row here was never pulled: unknown too',
    reason String COMMENT 'Why the day is not whole, empty when it is',
    event LowCardinality(String) COMMENT 'The one Meta action type counted as a conversion in this pull',
    currency LowCardinality(String) COMMENT 'ISO 4217 currency of the ad account',
    spend Decimal(38, 9) COMMENT 'The account total Meta reports for the day, in the account currency',
    impressions UInt64 COMMENT 'The account total',
    link_clicks UInt64 COMMENT 'The account total of clicks on links (inline_link_clicks, 1-day click window)',
    conversions UInt64 COMMENT 'The account total of the event: within 7 days of a click or 1 day of a view. A conversion outside Meta is dated on the day it happened, not on the day of the ad',
    pull_id String COMMENT 'Identity of the pull. The same list of pull_ids before and after a read means nothing was loaded in between',
    pulled_at DateTime64(6, 'UTC') COMMENT 'When the pull began (UTC)',
    account_created Date COMMENT 'Day the ad account was made. Every day before it is known to hold nothing. 1970-01-01: Meta did not say'
) DEFINER = CURRENT_USER SQL SECURITY DEFINER AS
WITH
    days AS (
        SELECT * FROM raw.meta_ads___decision_days ORDER BY pulled_at DESC, pull_id DESC LIMIT 1 BY account_id, date
    ),
    ads AS (
        SELECT pull_id, campaign_id, count() AS n, uniqExact(ad_id) AS ids, sum(spend) AS spend, sum(impressions) AS impressions,
               sum(link_clicks) AS link_clicks, sum(conversions_click + conversions_view) AS conversions
        FROM raw.meta_ads___decision_ads GROUP BY pull_id, campaign_id
    ),
    campaigns AS (
        SELECT pull_id, campaign_id, count() AS n, sum(spend) AS spend, sum(impressions) AS impressions,
               sum(link_clicks) AS link_clicks, sum(conversions_click + conversions_view) AS conversions
        FROM raw.meta_ads___decision_campaigns GROUP BY pull_id, campaign_id
    ),
    -- Each campaign beside the sum of its ads. One that stands on one side only is compared with nothing.
    pairs AS (
        SELECT pull_id, campaign_id, sum(c_n) AS c_n, sum(a_n) AS a_n, sum(a_ids) AS a_ids,
               sum(c_spend) AS c_spend, sum(a_spend) AS a_spend, sum(c_impr) AS c_impr, sum(a_impr) AS a_impr,
               sum(c_clicks) AS c_clicks, sum(a_clicks) AS a_clicks, sum(c_conv) AS c_conv, sum(a_conv) AS a_conv
        FROM (
            SELECT pull_id, campaign_id, n AS c_n, 0 AS a_n, 0 AS a_ids, spend AS c_spend, toDecimal128(0, 9) AS a_spend,
                   impressions AS c_impr, 0 AS a_impr, link_clicks AS c_clicks, 0 AS a_clicks, conversions AS c_conv, 0 AS a_conv
            FROM campaigns
            UNION ALL
            SELECT pull_id, campaign_id, 0, n, ids, toDecimal128(0, 9), spend, 0, impressions, 0, link_clicks, 0, conversions FROM ads
        ) GROUP BY pull_id, campaign_id
    ),
    sums AS (
        SELECT pull_id, sum(c_n) AS campaign_rows, sum(a_n) AS ad_rows, max(c_n) AS campaign_copies, sum(a_ids) AS ad_ids,
               sum(c_spend) AS spend, sum(c_impr) AS impressions, sum(c_clicks) AS link_clicks, sum(c_conv) AS conversions,
               countIf(abs(c_spend - a_spend) > greatest(1, c_spend / 100) OR abs(c_impr - a_impr) > greatest(1, c_impr / 100)
                       OR abs(c_clicks - a_clicks) > greatest(1, c_clicks / 100) OR c_conv != a_conv) AS campaigns_off
        FROM pairs GROUP BY pull_id
    )
SELECT 'meta_ads' AS source, d.account_id AS account_id, d.date AS date, reason = '' AS whole,
       multiIf(
           d.problem != '', d.problem,
           s.campaign_rows != d.campaign_rows OR s.ad_rows != d.ad_rows, 'stored rows are not the ones that were pulled',
           s.campaign_copies > 1 OR s.ad_ids != s.ad_rows, 'one campaign or ad has two rows',
           abs(s.spend - d.spend) > greatest(1, d.spend / 100) OR abs(s.impressions - d.impressions) > greatest(1, d.impressions / 100)
               OR abs(s.link_clicks - d.link_clicks) > greatest(1, d.link_clicks / 100)
               OR s.conversions != d.conversions_click + d.conversions_view, 'the campaigns do not add up to the account',
           s.campaigns_off > 0, 'the ads of a campaign do not add up to it',
           '') AS reason,
       d.event AS event, d.currency AS currency, d.spend AS spend, toUInt64(d.impressions) AS impressions,
       toUInt64(d.link_clicks) AS link_clicks, toUInt64(d.conversions_click + d.conversions_view) AS conversions,
       d.pull_id AS pull_id, d.pulled_at AS pulled_at, d.account_created AS account_created
FROM days AS d LEFT JOIN sums AS s ON s.pull_id = d.pull_id;

CREATE OR REPLACE VIEW marts.meta_ads_decision_campaigns (
    source LowCardinality(String) COMMENT 'Always meta_ads',
    account_id LowCardinality(String) COMMENT 'Meta ad account id without the act_ prefix',
    currency LowCardinality(String) COMMENT 'ISO 4217 currency of the ad account',
    date Date COMMENT 'Day in the ad account time zone. Whole days only: read meta_ads_decision_days for the days that are missing',
    campaign_id String COMMENT 'Meta campaign id, whatever its status. No row on a whole day: it delivered nothing',
    spend Decimal(38, 9) COMMENT 'Amount spent in the account currency. Never add it to the ads grain',
    impressions UInt64 COMMENT 'Times an ad of the campaign was on screen',
    link_clicks UInt64 COMMENT 'Clicks on links',
    conversions UInt64 COMMENT 'Conversions of the event named in meta_ads_decision_days',
    pull_id String COMMENT 'The pull the row belongs to'
) DEFINER = CURRENT_USER SQL SECURITY DEFINER AS
SELECT 'meta_ads' AS source, r.account_id AS account_id, r.currency AS currency, r.date AS date, r.campaign_id AS campaign_id, r.spend AS spend,
       toUInt64(r.impressions) AS impressions, toUInt64(r.link_clicks) AS link_clicks,
       toUInt64(r.conversions_click + r.conversions_view) AS conversions, r.pull_id AS pull_id
FROM raw.meta_ads___decision_campaigns AS r
WHERE r.pull_id IN (SELECT pull_id FROM marts.meta_ads_decision_days WHERE whole);

CREATE OR REPLACE VIEW marts.meta_ads_decision_ads (
    source LowCardinality(String) COMMENT 'Always meta_ads',
    account_id LowCardinality(String) COMMENT 'Meta ad account id without the act_ prefix',
    currency LowCardinality(String) COMMENT 'ISO 4217 currency of the ad account',
    date Date COMMENT 'Day in the ad account time zone. Whole days only: read meta_ads_decision_days for the days that are missing',
    campaign_id String COMMENT 'Meta campaign id',
    adset_id String COMMENT 'Meta ad set id',
    ad_id String COMMENT 'Meta ad id, whatever its own status or that of its ad set. No row on a whole day: it delivered nothing',
    spend Decimal(38, 9) COMMENT 'Amount spent in the account currency. Never add it to the campaigns grain',
    impressions UInt64 COMMENT 'Times the ad was on screen',
    link_clicks UInt64 COMMENT 'Clicks on links',
    conversions UInt64 COMMENT 'Conversions of the event named in meta_ads_decision_days',
    pull_id String COMMENT 'The pull the row belongs to'
) DEFINER = CURRENT_USER SQL SECURITY DEFINER AS
SELECT 'meta_ads' AS source, r.account_id AS account_id, r.currency AS currency, r.date AS date, r.campaign_id AS campaign_id, r.adset_id AS adset_id,
       r.ad_id AS ad_id, r.spend AS spend, toUInt64(r.impressions) AS impressions, toUInt64(r.link_clicks) AS link_clicks,
       toUInt64(r.conversions_click + r.conversions_view) AS conversions, r.pull_id AS pull_id
FROM raw.meta_ads___decision_ads AS r
WHERE r.pull_id IN (SELECT pull_id FROM marts.meta_ads_decision_days WHERE whole);
