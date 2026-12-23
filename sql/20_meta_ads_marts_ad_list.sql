-- Meta Ads ad list (DESIGN.md §4): every ad that is neither archived nor deleted, as last pulled, delivering or not.
-- The ads report (marts.meta_ads_ads) has a row only for a day an ad delivered; an ad that never delivered is only here.
-- Applied by omw.pipelines.meta_ads after each load that fetched entities. SQL SECURITY DEFINER keeps raw invisible to
-- the agent.
CREATE OR REPLACE VIEW marts.meta_ads_ad_list (
    source LowCardinality(String) COMMENT 'Always meta_ads',
    account_id LowCardinality(String) COMMENT 'Meta ad account id without the act_ prefix',
    campaign_id String COMMENT 'Meta campaign the ad belongs to',
    campaign_name String COMMENT 'Campaign name at the last pull',
    adset_id String COMMENT 'Meta ad set the ad belongs to',
    adset_name String COMMENT 'Ad set name at the last pull',
    ad_id String COMMENT 'Meta ad id',
    ad_name String COMMENT 'Ad name at the last pull',
    status LowCardinality(String) COMMENT 'Configured status of the ad itself: ACTIVE or PAUSED. Archived and deleted ads are not listed',
    effective_status LowCardinality(String) COMMENT 'Status after its ad set, campaign and review: ACTIVE, PAUSED, ADSET_PAUSED, CAMPAIGN_PAUSED, PENDING_REVIEW, DISAPPROVED, WITH_ISSUES, ... It does not follow an ad set or campaign past its end date',
    created_date Date COMMENT 'Day the ad was created (UTC)',
    created_time DateTime COMMENT 'When the ad was created (UTC)',
    updated_time DateTime COMMENT 'When it was last changed in Meta (UTC)'
) DEFINER = CURRENT_USER SQL SECURITY DEFINER AS
SELECT 'meta_ads' AS source, d.account_id AS account_id, d.campaign_id AS campaign_id, c.name AS campaign_name,
       d.adset_id AS adset_id, s.name AS adset_name, d.id AS ad_id, d.name AS ad_name, d.status AS status,
       d.effective_status AS effective_status, toDate(ifNull(d.created_time, toDateTime(0))) AS created_date,
       ifNull(d.created_time, toDateTime(0)) AS created_time, ifNull(d.updated_time, toDateTime(0)) AS updated_time
FROM raw.meta_ads___ads AS d
LEFT JOIN raw.meta_ads___ad_sets AS s ON s.id = d.adset_id
LEFT JOIN raw.meta_ads___campaigns AS c ON c.id = d.campaign_id;
