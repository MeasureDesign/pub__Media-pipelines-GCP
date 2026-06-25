-- =============================================================================
-- Media L0 - Google Ads - single-country template
--
-- Purpose:
--   Build the L0 (raw layer) consolidated Google Ads table for one market.
--   Aggregates daily performance from multiple DTS-populated source tables
--   into a single, reporting-ready table with derived metrics (cpc, ctr,
--   cpm, cpv, cpa), standardized metadata (country, platform, timestamps),
--   and a deterministic row identifier for idempotent MERGE.
--
-- Method:
--   MERGE (UPSERT) keyed on a deterministic `unique_row_id`.
--     - WHEN MATCHED and any tracked column differs → UPDATE the row and
--       bump `last_update_timestamp` (only on real change, so the audit
--       timestamp reflects actual data revisions, not just re-runs).
--     - WHEN NOT MATCHED → INSERT a new row with both timestamps set to now.
--   Safe to re-run for any historical window without creating duplicates.
--
--   The date window is declared once via DECLARE variables. The MERGE ON
--   clause references start_date/end_date directly so BigQuery prunes the
--   target to the loaded partitions instead of scanning the whole table.
--   DECLARE values are constant expressions the planner evaluates statically,
--   which is what enables partition pruning - a `t.date = s.date` predicate
--   would NOT prune, since the planner can't see source values at plan time.
--
-- Inputs (replace placeholders with concrete values):
--   <PROJECT_ID>            GCP project hosting the datasets
--   <EXPORT_DATASET>        Dataset where Google Ads DTS writes (e.g. raw_googleads)
--   <L0_DATASET>            Dataset where the L0 table lives
--   <CUSTOMER_ID>           Google Ads customer ID suffix used by DTS tables
--   <COUNTRY_CODE>          ISO country code constant for this market (e.g. CZ)
--   <MARKET_LABEL>          Free-text market label for reporting (e.g. "Brand X CZ")
--
-- Source tables (all DTS-populated):
--   p_ads_CampaignBasicStats_<CUSTOMER_ID>   click & cost metrics, daily partitioned
--   p_ads_VideoNonClickStats_<CUSTOMER_ID>   video view metrics, daily partitioned
--   p_ads_Customer_<CUSTOMER_ID>             account metadata (name, currency)
--   <L0_DATASET>.L0_GAds_campaign_names_all  campaign-name history (daily snapshot,
--                                            used to capture campaign renames)
--
-- Output:
--   <L0_DATASET>.L0_GAds_all - partitioned by `date`, one row per
--   (date × account × campaign).
--
-- Date window:
--   Default DYNAMIC: last 30 days, leaves today out (today's data is incomplete).
--   The 30-day window covers Google Ads late attribution adjustments.
--   For one-off historical loads, swap to the STATIC DATE block in the DECLARE
--   section below.
--
-- Scheduling:
--   Designed to run daily as a Scheduled Query or Dataform action. Idempotent;
--   safe to re-run for the same window multiple times.
--
-- One-time bootstrap (run once before the first MERGE):
--   CREATE OR REPLACE TABLE `<PROJECT_ID>.<L0_DATASET>.L0_GAds_all`
--   PARTITION BY date
--   AS SELECT * FROM (<paste the staging SELECT here>) WHERE FALSE;
-- =============================================================================


-- ---------------------------------------------------------------------------
-- Date window: single source of truth, used by every CTE below and by the
-- MERGE ON clause for partition pruning. Switch between DYNAMIC (production)
-- and STATIC (backfill) by commenting/uncommenting the relevant pair.
-- ---------------------------------------------------------------------------
/* DYNAMIC DATE FOR ALL QUERIES - rolling 30-day window, leaves today out
   (today's data is incomplete; 30 days covers Google Ads late attribution) */
DECLARE start_date DATE DEFAULT CURRENT_DATE() - 30;
DECLARE end_date   DATE DEFAULT CURRENT_DATE() - 1;

/* STATIC DATE FOR ALL QUERIES - uncomment for explicit historical backfill */
--DECLARE start_date DATE DEFAULT DATE '2024-05-16';
--DECLARE end_date   DATE DEFAULT DATE '2025-05-17';


MERGE INTO `<PROJECT_ID>.<L0_DATASET>.L0_GAds_all` AS t
USING (

WITH

-- ---------------------------------------------------------------------------
-- campaign_names: daily snapshot of campaign names. Joined on
-- (campaign_id, date) so historical rows reflect the campaign name as it
-- was on that day, not the current name. The QUALIFY guards against the
-- source table having multiple rows per (campaign_id, date_downloaded) -
-- without it, any duplicates would silently multiply downstream metrics.
-- ---------------------------------------------------------------------------
campaign_names AS (
  SELECT
    campaign_id,
    campaign_name,
    date_downloaded
  FROM `<PROJECT_ID>.<L0_DATASET>.L0_GAds_campaign_names_all`
  WHERE date_downloaded BETWEEN start_date AND end_date
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY campaign_id, date_downloaded
    ORDER BY campaign_name
  ) = 1
),


-- ---------------------------------------------------------------------------
-- campaign_stats: core performance metrics from DTS CampaignBasicStats.
-- Cost is converted from micros (Google Ads native unit) to standard currency.
-- IFNULL on dimensions defends against NULL keys causing silent row loss
-- in downstream joins.
-- ---------------------------------------------------------------------------
campaign_stats AS (
  SELECT
    IFNULL(CAST(customer_id AS STRING), "N/A")    AS account_id,
    IFNULL(CAST(campaign_id AS STRING), "N/A")    AS campaign_id,
    segments_date                                 AS date,
    IFNULL(SUM(metrics_cost_micros / 1000000), 0) AS cost,        -- micros → currency unit
    IFNULL(SUM(metrics_impressions), 0)           AS impressions,
    IFNULL(SUM(metrics_clicks), 0)                AS clicks,
    IFNULL(SUM(metrics_conversions), 0)           AS conversions,
    IFNULL(SUM(metrics_conversions_value), 0)     AS revenue,
  FROM `<PROJECT_ID>.<EXPORT_DATASET>.p_ads_CampaignBasicStats_<CUSTOMER_ID>`
  WHERE DATE(_PARTITIONTIME) BETWEEN start_date AND end_date
  GROUP BY ALL
),


-- ---------------------------------------------------------------------------
-- video_stats: video views from DTS VideoNonClickStats. Kept separate
-- because not every campaign has video data - LEFT JOINed below so
-- non-video rows aren't dropped.
-- ---------------------------------------------------------------------------
video_stats AS (
  SELECT
    IFNULL(CAST(customer_id AS STRING), "N/A") AS account_id,
    IFNULL(CAST(campaign_id AS STRING), "N/A") AS campaign_id,
    segments_date                              AS date,
    IFNULL(SUM(metrics_video_views), 0)        AS video_view,
  FROM `<PROJECT_ID>.<EXPORT_DATASET>.p_ads_VideoNonClickStats_<CUSTOMER_ID>`
  WHERE DATE(_PARTITIONTIME) BETWEEN start_date AND end_date
  GROUP BY ALL
),


-- ---------------------------------------------------------------------------
-- customer_data: account-level metadata (currency). One row per account_id.
-- QUALIFY picks the latest partition to handle accounts whose currency
-- changes mid-flight (rare but possible).
-- ---------------------------------------------------------------------------
customer_data AS (
  SELECT
    IFNULL(CAST(customer_id AS STRING), "N/A") AS account_id,
    IFNULL(customer_currency_code, "N/A")      AS account_currency
  FROM `<PROJECT_ID>.<EXPORT_DATASET>.p_ads_Customer_<CUSTOMER_ID>`
  WHERE DATE(_PARTITIONTIME) BETWEEN start_date AND end_date
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY customer_id
    ORDER BY _PARTITIONTIME DESC
  ) = 1
),


-- ---------------------------------------------------------------------------
-- combined: join click metrics with video views, account currency, and
-- the daily campaign-name snapshot. LEFT JOIN throughout so campaign_stats
-- drives the result - missing video / currency / name don't drop rows.
-- Each upstream CTE is already deduplicated, so no GROUP BY is needed here.
-- ---------------------------------------------------------------------------
combined AS (
  SELECT
    cs.date,
    cs.account_id,
    IFNULL(cd.account_currency, "N/A")    AS account_currency,
    cs.campaign_id,
    IFNULL(cn.campaign_name, "N/A")       AS campaign_name,
    cs.cost,
    cs.impressions,
    cs.clicks,
    cs.conversions,
    cs.revenue,
    IFNULL(vs.video_view, 0)              AS video_view
  FROM campaign_stats cs
  LEFT JOIN video_stats vs
    ON  cs.account_id  = vs.account_id
    AND cs.campaign_id = vs.campaign_id
    AND cs.date        = vs.date
  LEFT JOIN customer_data cd
    ON  cs.account_id  = cd.account_id
  LEFT JOIN campaign_names cn
    ON  cs.campaign_id = cn.campaign_id
    AND cs.date        = cn.date_downloaded
),


-- ---------------------------------------------------------------------------
-- final_data: add derived metrics (cpc, ctr, cpm, cpv, cpa) and metadata
-- (country, platform, market label, export_timestamp). All derived metrics
-- are NULL-safe (denominator 0 → 0, never a divide-by-zero error). Values
-- rounded to 2 decimals to match reporting conventions.
--
-- Note: derived metrics use raw column values, not SUM() - each row already
-- represents a single (date × account × campaign) aggregate from upstream.
-- ---------------------------------------------------------------------------
final_data AS (
  SELECT
    date,
    account_id,
    account_currency,
    campaign_id,
    campaign_name,

    ROUND(cost, 2)         AS spend,
    clicks,
    impressions,
    ROUND(conversions, 2)  AS conversions,
    ROUND(revenue, 2)      AS revenue,
    video_view,

    -- Derived metrics (NULL-safe; 0 denominator returns 0, not error)
    IF(clicks      = 0, 0, ROUND(cost / clicks,            2)) AS cpc,
    IF(impressions = 0, 0, ROUND(clicks / impressions * 100, 2)) AS ctr,
    IF(impressions = 0, 0, ROUND(cost / impressions * 1000,  2)) AS cpm,
    IF(video_view  = 0, 0, ROUND(cost / video_view,          2)) AS cpv,
    IF(conversions = 0, 0, ROUND(cost / conversions,         2)) AS cpa,

    -- Metadata
    "<COUNTRY_CODE>"     AS country,
    "google ads"         AS platform,
    "<MARKET_LABEL>"     AS market,
    CURRENT_TIMESTAMP()  AS export_timestamp
  FROM combined
)


-- ---------------------------------------------------------------------------
-- Final staging SELECT used as MERGE source. Adds last_update_timestamp and
-- the deterministic unique_row_id used as the MERGE key.
-- ---------------------------------------------------------------------------
SELECT
  *,
  CURRENT_TIMESTAMP() AS last_update_timestamp,

  -- Deterministic unique row identifier used as the MERGE key.
  -- Format: <date>_<platform>_<country>_ac-<account_id>_ca-<campaign_id>_<n>
  -- The trailing <n> from ROW_NUMBER() should always be 1 given properly
  -- deduplicated upstream CTEs; it's kept as a safety net for edge cases.
  -- Spaces are replaced with hyphens so the id is safe and human-readable.
  REGEXP_REPLACE(
    CONCAT(
      date, "_",
      platform, "_",
      country,
      "_ac-", account_id,
      "_ca-", campaign_id,
      "_",
      ROW_NUMBER() OVER (PARTITION BY date, campaign_id ORDER BY campaign_name)
    ),
    " ", "-"
  ) AS unique_row_id

FROM final_data

) AS s


-- ===========================================================================
-- MERGE key: deterministic unique_row_id ensures the same logical row in
-- successive runs maps to the same target row.
--
-- The date predicate prunes the target to the load window so the MERGE scans
-- only the relevant partitions instead of the whole table. It references the
-- DECLARE variables (constant expressions the planner evaluates statically),
-- so it stays in sync with the window the source was built from - including
-- MANUAL backfills. Must NOT be t.date = s.date: the planner can't prune on
-- source values.
-- ===========================================================================
ON t.unique_row_id = s.unique_row_id
   AND t.date BETWEEN start_date AND end_date

-- ===========================================================================
-- WHEN MATCHED + any tracked column differs → UPDATE.
-- Listing columns explicitly (instead of UPDATE SET t.* = s.*) means
-- last_update_timestamp only bumps when something actually changed - the
-- timestamp is meaningful audit data, not just "this row was seen again".
--
-- IS DISTINCT FROM (rather than !=) makes the comparison NULL-safe:
--   NULL != 'foo'              → NULL  (treated as FALSE - change missed!)
--   NULL IS DISTINCT FROM 'foo' → TRUE
-- Upstream CTEs use IFNULL defaults, but IS DISTINCT FROM is the defensive
-- default and costs nothing.
-- ===========================================================================
WHEN MATCHED AND (
  t.spend         IS DISTINCT FROM s.spend         OR
  t.clicks        IS DISTINCT FROM s.clicks        OR
  t.impressions   IS DISTINCT FROM s.impressions   OR
  t.conversions   IS DISTINCT FROM s.conversions   OR
  t.revenue       IS DISTINCT FROM s.revenue       OR
  t.video_view    IS DISTINCT FROM s.video_view    OR
  t.cpc           IS DISTINCT FROM s.cpc           OR
  t.ctr           IS DISTINCT FROM s.ctr           OR
  t.cpm           IS DISTINCT FROM s.cpm           OR
  t.cpv           IS DISTINCT FROM s.cpv           OR
  t.cpa           IS DISTINCT FROM s.cpa           
)
THEN UPDATE SET
  t.spend                 = s.spend,
  t.clicks                = s.clicks,
  t.impressions           = s.impressions,
  t.conversions           = s.conversions,
  t.revenue               = s.revenue,
  t.video_view            = s.video_view,
  t.cpc                   = s.cpc,
  t.ctr                   = s.ctr,
  t.cpm                   = s.cpm,
  t.cpv                   = s.cpv,
  t.cpa                   = s.cpa,
  t.last_update_timestamp = CURRENT_TIMESTAMP()


-- ===========================================================================
-- WHEN NOT MATCHED → INSERT. Both timestamps set to now since this is the
-- row's first appearance in the target.
-- ===========================================================================
WHEN NOT MATCHED THEN
INSERT (
  date, account_id, account_currency, campaign_id, campaign_name,
  spend, clicks, impressions, conversions, revenue, video_view,
  cpc, ctr, cpm, cpv, cpa,
  country, platform, market,
  export_timestamp, last_update_timestamp, unique_row_id
)
VALUES (
  s.date, s.account_id, s.account_currency, s.campaign_id, s.campaign_name,
  s.spend, s.clicks, s.impressions, s.conversions, s.revenue, s.video_view,
  s.cpc, s.ctr, s.cpm, s.cpv, s.cpa,
  s.country, s.platform, s.market,
  CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP(), s.unique_row_id
);
