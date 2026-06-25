-- =============================================================================
-- Media L0 - Sklik - single-market template
--
-- Purpose:
--   Build the L0 (raw layer) consolidated Sklik table for one market.
--   Aggregates daily campaign performance from Keboola-loaded raw tables
--   into a single, reporting-ready table with derived metrics (CPC, CTR,
--   CPM, CPA), standardized metadata (country, platform, market, timestamps),
--   and a deterministic `unique_row_id` for idempotent MERGE.
--
-- Method:
--   MERGE (UPSERT) keyed on a deterministic `unique_row_id`.
--     - WHEN MATCHED and any tracked column differs → UPDATE the row and
--       bump `last_update_timestamp` (only on real change).
--     - WHEN NOT MATCHED → INSERT a new row with both timestamps set to now.
--   Safe to re-run for any historical window without creating duplicates.
--
--   IS DISTINCT FROM (rather than !=) makes change detection NULL-safe.
--
--   The date window is declared once via DECLARE variables. The MERGE ON
--   clause references start_date/end_date directly so BigQuery prunes the
--   target to the loaded partitions instead of scanning the whole table.
--   DECLARE values are constant expressions the planner evaluates statically,
--   which is what enables partition pruning - a `t.date = s.date` predicate
--   would NOT prune, since the planner can't see source values at plan time.
--
-- Inputs (replace placeholders with concrete values):
--   <PROJECT_ID>          GCP project hosting the datasets
--   <DATASET_ID>          Dataset where the Keboola Sklik writer lands raw data
--   <L0_DATASET>          Dataset where the L0 table lives
--   <COUNTRY_CODE>        ISO country code constant for this market (e.g. CZ)
--   <MARKET_LABEL>        Free-text market label for reporting (e.g. "Brand X CZ")
--   <ACCOUNT_CURRENCY>    Currency code (e.g. CZK, EUR) - Sklik typically has
--                         one currency per account; for multi-account setups
--                         with mixed currencies, replace with a CASE on
--                         account_id or a join to an accounts dim table.
--
-- Source tables (Keboola Sklik writer output):
--   <DATASET_ID>.sklik_campaigns   campaign lookup - id, name, accountId
--   <DATASET_ID>.sklik_stats       daily metrics - date, id (campaign id),
--                                  impressions, clicks, conversions,
--                                  totalMoney (in haléře = CZK × 100)
--
-- Output:
--   <L0_DATASET>.L0_Sklik_all - partitioned by `date`, one row per
--   (date × account × campaign).
--
-- Date window:
--   Default DYNAMIC: last 7 days, leaves today out (today's data is incomplete).
--   7-day rolling window covers Sklik's late attribution adjustments
--   (typically shorter than Google Ads but non-zero). For one-off historical
--   loads, swap to the STATIC DATE block in the DECLARE section below.
--
-- Scheduling:
--   Daily, as a Scheduled Query (or Keboola Flow orchestrator after the
--   raw Sklik writer step). Idempotent.
--
-- One-time bootstrap (run once before the first MERGE):
--   CREATE OR REPLACE TABLE `<PROJECT_ID>.<L0_DATASET>.L0_Sklik_all`
--   PARTITION BY date
--   AS SELECT * FROM (<paste the staging SELECT here>) WHERE FALSE;
-- =============================================================================


-- ---------------------------------------------------------------------------
-- Date window: single source of truth, used by the source filter below and
-- by the MERGE ON clause for partition pruning. Switch between DYNAMIC
-- (production) and STATIC (backfill) by commenting/uncommenting the pair.
-- ---------------------------------------------------------------------------
/* DYNAMIC DATE FOR ALL QUERIES - rolling 7-day window, leaves today out
   (today's data is incomplete; 7 days covers Sklik late attribution) */
DECLARE start_date DATE DEFAULT CURRENT_DATE() - 7;
DECLARE end_date   DATE DEFAULT CURRENT_DATE() - 1;

/* STATIC DATE FOR ALL QUERIES - uncomment for explicit historical backfill */
--DECLARE start_date DATE DEFAULT DATE '2024-01-01';
--DECLARE end_date   DATE DEFAULT DATE '2024-12-31';


MERGE INTO `<PROJECT_ID>.<L0_DATASET>.L0_Sklik_all` AS t
USING (

WITH

-- ---------------------------------------------------------------------------
-- campaign_names: campaign lookup from the Keboola Sklik writer. One row
-- per campaign_id. IFNULL defaults guard against NULL values silently
-- breaking the downstream join.
-- ---------------------------------------------------------------------------
campaign_names AS (
  SELECT DISTINCT
    CAST(id AS STRING)         AS campaign_id,
    IFNULL(name, "N/A")        AS campaign_name,
    CAST(accountId AS STRING)  AS account_id
  FROM `<PROJECT_ID>.<DATASET_ID>.sklik_campaigns`
),


-- ---------------------------------------------------------------------------
-- campaign_stats: daily metrics from the Keboola Sklik writer.
-- The campaign id column in the stats table is `id` (not campaign_id).
-- Sklik stores spend in haléře (= CZK × 100), so divide by 100 to get the
-- standard currency unit.
-- ---------------------------------------------------------------------------
campaign_stats AS (
  SELECT
    date                           AS date,
    CAST(id AS STRING)             AS campaign_id,
    IFNULL(SUM(impressions), 0)    AS impressions,
    IFNULL(SUM(clicks), 0)         AS clicks,
    IFNULL(SUM(conversions), 0)    AS conversions,
    IFNULL(SUM(totalMoney) / 100, 0) AS spend          -- haléře → CZK
  FROM `<PROJECT_ID>.<DATASET_ID>.sklik_stats`
  WHERE date BETWEEN start_date AND end_date
  GROUP BY ALL
),


-- ---------------------------------------------------------------------------
-- combined: join campaign stats with campaign metadata. LEFT JOIN so stats
-- without a matched campaign (rare - usually means the campaign was deleted
-- after the stats run) still flow through with "N/A" name.
--
-- Kept separate from campaign_stats on purpose: campaign_stats aggregates
-- via GROUP BY ALL on a clean (date × campaign_id) key. Pulling the
-- campaign_names join into that CTE would force account_id / campaign_name
-- into the GROUP BY, tying aggregation to campaign metadata - and if a
-- campaign_id ever resolved to more than one metadata row, metrics would
-- multiply before aggregation. Aggregating first, enriching after, avoids
-- that entirely.
-- ---------------------------------------------------------------------------
combined AS (
  SELECT
    s.date,
    IFNULL(n.account_id, "N/A")       AS account_id,
    s.campaign_id,
    IFNULL(n.campaign_name, "N/A")    AS campaign_name,
    s.spend,
    s.impressions,
    s.clicks,
    s.conversions
  FROM campaign_stats s
  LEFT JOIN campaign_names n
    ON s.campaign_id = n.campaign_id
),


-- ---------------------------------------------------------------------------
-- final_data: add derived metrics (CPC, CTR, CPM, CPA) and metadata
-- constants (country, platform, market, currency, export_timestamp).
-- Derived metrics are NULL-safe (denominator 0 → 0, no divide-by-zero).
-- ---------------------------------------------------------------------------
final_data AS (
  SELECT
    date,
    account_id,
    "<ACCOUNT_CURRENCY>"    AS account_currency,
    campaign_id,
    campaign_name,

    ROUND(spend, 2)         AS spend,
    impressions,
    clicks,
    ROUND(conversions, 2)   AS conversions,

    -- Derived metrics (NULL-safe; 0 denominator returns 0, not error)
    IF(clicks      = 0, 0, ROUND(spend / clicks,             2)) AS cpc,
    IF(impressions = 0, 0, ROUND(clicks / impressions * 100, 2)) AS ctr,
    IF(impressions = 0, 0, ROUND(spend / impressions * 1000, 2)) AS cpm,
    IF(conversions = 0, 0, ROUND(spend / conversions,        2)) AS cpa,

    -- Metadata
    "<COUNTRY_CODE>"        AS country,
    "sklik"                 AS platform,
    "<MARKET_LABEL>"        AS market,
    CURRENT_TIMESTAMP()     AS export_timestamp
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
  -- deduplicated upstream CTEs; kept as a safety net for edge cases.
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
-- STATIC backfills. Must NOT be t.date = s.date: the planner can't prune on
-- source values.
-- ===========================================================================
ON t.unique_row_id = s.unique_row_id
   AND t.date BETWEEN start_date AND end_date


-- ===========================================================================
-- WHEN MATCHED + any tracked column differs → UPDATE.
-- Listing columns explicitly (instead of UPDATE SET t.* = s.*) means
-- last_update_timestamp only bumps when something actually changed -
-- meaningful audit data, not "this row was seen again".
--
-- campaign_name is updated (Sklik campaign renames should propagate) but is
-- intentionally NOT part of the change-detection condition or the MERGE key,
-- so a rename alone won't create a duplicate row.
--
-- IS DISTINCT FROM is NULL-safe:
--   NULL != 'foo'              → NULL  (treated as FALSE → change missed!)
--   NULL IS DISTINCT FROM 'foo' → TRUE
-- ===========================================================================
WHEN MATCHED AND (
  t.spend         IS DISTINCT FROM s.spend         OR
  t.impressions   IS DISTINCT FROM s.impressions   OR
  t.clicks        IS DISTINCT FROM s.clicks        OR
  t.conversions   IS DISTINCT FROM s.conversions   OR
  t.cpc           IS DISTINCT FROM s.cpc           OR
  t.ctr           IS DISTINCT FROM s.ctr           OR
  t.cpm           IS DISTINCT FROM s.cpm           OR
  t.cpa           IS DISTINCT FROM s.cpa
)
THEN UPDATE SET
  t.spend                 = s.spend,
  t.impressions           = s.impressions,
  t.clicks                = s.clicks,
  t.conversions           = s.conversions,
  t.cpc                   = s.cpc,
  t.ctr                   = s.ctr,
  t.cpm                   = s.cpm,
  t.cpa                   = s.cpa,
  t.last_update_timestamp = CURRENT_TIMESTAMP()


-- ===========================================================================
-- WHEN NOT MATCHED → INSERT. Both timestamps set to now since this is the
-- row's first appearance in the target.
-- ===========================================================================
WHEN NOT MATCHED THEN
INSERT (
  date, account_id, account_currency, campaign_id, campaign_name,
  spend, impressions, clicks, conversions,
  cpc, ctr, cpm, cpa,
  country, platform, market,
  export_timestamp, last_update_timestamp, unique_row_id
)
VALUES (
  s.date, s.account_id, s.account_currency, s.campaign_id, s.campaign_name,
  s.spend, s.impressions, s.clicks, s.conversions,
  s.cpc, s.ctr, s.cpm, s.cpa,
  s.country, s.platform, s.market,
  CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP(), s.unique_row_id
);
