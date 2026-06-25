-- =============================================================================
-- Media L0 - DV360 - single-market template (line-item granularity)
--
-- Purpose:
--   Build the L0 (raw layer) consolidated DV360 table from Report Scheduler
--   exports, with line-item-level granularity for full drill-down (Advertiser
--   → Campaign → Insertion Order → Line Item). Aggregates daily performance
--   into one reporting-ready table with standardized metadata (country,
--   platform, timestamps) and a deterministic `unique_row_id` for
--   idempotent MERGE.
--
-- Method:
--   DV360 Report Scheduler creates a NEW table on every run with a timestamp
--   in its name (e.g. report_CZ_dv360_<partner>_<advertiser>_<dates>...).
--   Each table holds a rolling 14-day snapshot. We pick the LATEST table
--   via INFORMATION_SCHEMA.TABLES, then MERGE its contents into the L0.
--
--   NEVER query the export tables with `report_*_*` wildcards - that would
--   union 5+ daily exports together and multiply every row by the number of
--   surviving tables in the dataset (table expiry × days).
--
--   The query uses EXECUTE IMMEDIATE because the source table name is
--   dynamic; FORMAT injects the resolved name into the MERGE body.
--
--   MERGE (UPSERT) keyed on a deterministic `unique_row_id`.
--     - WHEN MATCHED and any tracked column differs → UPDATE the row and
--       bump `last_update_timestamp` (only on real change).
--     - WHEN NOT MATCHED → INSERT a new row.
--   Safe to re-run for any historical window without creating duplicates.
--
--   IS DISTINCT FROM (rather than !=) makes change detection NULL-safe.
--
-- Inputs (replace placeholders with concrete values):
--   <PROJECT_ID>            GCP project hosting the datasets
--   <EXPORT_DATASET>        Dataset where DV360 Report Scheduler writes
--   <L0_DATASET>            Dataset where the L0 table lives
--   <COUNTRY_CODE>          ISO country code constant for this market (e.g. CZ)
--   <PARTNER_ID>            DV360 Partner ID
--   <ADVERTISER_ID>         DV360 Advertiser ID for this market
--
-- Source tables:
--   Daily Report Scheduler exports named:
--     report_<COUNTRY_CODE>_dv360_<PARTNER_ID>_<ADVERTISER_ID>_<startdate>_<enddate>_<exportdate>_<exporttime>
--
-- Output:
--   <L0_DATASET>.L0_DV360_all - PARTITION BY date, one row per
--   (date × advertiser × campaign × insertion_order × line_item).
--
-- Scheduling:
--   Daily, AFTER the DV360 Report Scheduler runs (so the latest export is
--   already in the dataset).
--
-- One-time bootstrap (run once before the first MERGE):
--   CREATE OR REPLACE TABLE `<PROJECT_ID>.<L0_DATASET>.L0_DV360_all`
--   PARTITION BY date
--   AS SELECT * FROM (<paste the staging SELECT here>) WHERE FALSE;
-- =============================================================================


-- ---------------------------------------------------------------------------
-- Dynamic table resolution: find the latest Report Scheduler export. Uses
-- INFORMATION_SCHEMA.TABLES (modern alternative to the legacy __TABLES__
-- pseudo-column). Picks the newest table by creation_time.
-- ---------------------------------------------------------------------------
DECLARE latest_table STRING;
DECLARE full_query   STRING;

SET latest_table = (
  SELECT table_name
  FROM `<PROJECT_ID>.<EXPORT_DATASET>.INFORMATION_SCHEMA.TABLES`
  WHERE STARTS_WITH(table_name, 'report_<COUNTRY_CODE>_dv360_<PARTNER_ID>_<ADVERTISER_ID>_')
  ORDER BY creation_time DESC
  LIMIT 1
);


-- ---------------------------------------------------------------------------
-- Defensive guard: if the source table wasn't resolved (e.g. Report
-- Scheduler hasn't produced any output yet, or all exports expired via
-- dataset retention), abort with a clear error rather than running a
-- malformed query with a NULL table name.
-- ---------------------------------------------------------------------------
IF latest_table IS NULL THEN
  RAISE USING MESSAGE = 'L0_DV360_all: could not resolve latest export table. Check Report Scheduler runs and dataset retention.';
END IF;


-- ---------------------------------------------------------------------------
-- Build the MERGE query with the resolved table name. FORMAT injects the
-- latest_table value into the %s placeholder. EXECUTE IMMEDIATE then runs
-- the assembled query.
-- ---------------------------------------------------------------------------
SET full_query = FORMAT("""

MERGE INTO `<PROJECT_ID>.<L0_DATASET>.L0_DV360_all` AS t
USING (

  WITH

  -- ----------------------------------------------------------------------
  -- click_metrics: line-item-level metrics from the latest export.
  -- Hierarchy: Advertiser → Campaign → Insertion Order → Line Item.
  -- IFNULL defaults guard against NULL keys; CAST IDs to STRING for
  -- consistency with other L0 templates and joinability across pipelines.
  -- ----------------------------------------------------------------------
  click_metrics AS (
    SELECT
      date,
      IFNULL(advertiser, "N/A")                          AS advertiser,
      IFNULL(CAST(advertiser_id AS STRING), "N/A")       AS advertiser_id,
      IFNULL(advertiser_currency, "N/A")                 AS advertiser_currency,
      IFNULL(campaign, "N/A")                            AS campaign_name,
      IFNULL(CAST(campaign_id AS STRING), "N/A")         AS campaign_id,
      IFNULL(insertion_order, "N/A")                     AS insertion_order,
      IFNULL(CAST(insertion_order_id AS STRING), "N/A")  AS insertion_order_id,
      IFNULL(line_item, "N/A")                           AS line_item,
      IFNULL(CAST(line_item_id AS STRING), "N/A")        AS line_item_id,
      IFNULL(SUM(impressions), 0)                        AS impressions,
      IFNULL(CAST(SUM(billable_impressions) AS INT64), 0) AS billable_impressions,
      IFNULL(SUM(clicks), 0)                             AS clicks,
      IFNULL(CAST(SUM(total_conversions) AS INT64), 0)   AS conversions,
      IFNULL(ROUND(SUM(revenue_advertiser_currency), 2), 0)    AS spend,
      IFNULL(ROUND(SUM(media_cost_advertiser_currency), 2), 0) AS media_cost,
      "<COUNTRY_CODE>"                                   AS country,
      "dv360"                                            AS platform,
      CURRENT_TIMESTAMP()                                AS export_timestamp
    FROM `<PROJECT_ID>.<EXPORT_DATASET>.%s`
    GROUP BY ALL
  )

  -- ----------------------------------------------------------------------
  -- Final staging SELECT. Adds last_update_timestamp and the deterministic
  -- unique_row_id used as the MERGE key.
  --
  -- unique_row_id format:
  --   <date>_<platform>_<country>_ad-<advertiser_id>_io-<io_id>_li-<line_item_id>
  --
  -- Note: campaign_id is not in the unique_row_id because line_item implies
  -- a single campaign (DV360 hierarchy is strict). campaign_id is still
  -- tracked in WHEN MATCHED to catch rare line-item migrations.
  -- ----------------------------------------------------------------------
  SELECT
    *,
    CURRENT_TIMESTAMP() AS last_update_timestamp,
    REGEXP_REPLACE(
      CONCAT(
        date, "_",
        platform, "_",
        country,
        "_ad-", advertiser_id,
        "_io-", insertion_order_id,
        "_li-", line_item_id
      ),
      " ", "-"
    ) AS unique_row_id
  FROM click_metrics

) AS s


/* ===== MERGE key =====
 * Deterministic unique_row_id ensures the same logical row in successive
 * runs maps to the same target row.
 *
 * The constant date predicate prunes the target to the last ~15 days so the
 * MERGE scans only recent partitions instead of the whole table. It must be a
 * constant expression (CURRENT_DATE/DATE_SUB), not t.date = s.date - the
 * planner can't prune on values from the source. Keep the window slightly
 * wider than the export's 14-day snapshot so boundary rows stay MATCHED and
 * aren't re-inserted as duplicates.
 */
  
ON t.unique_row_id = s.unique_row_id
AND t.date >= DATE_SUB(CURRENT_DATE(), INTERVAL 14 DAY)

/* ===== WHEN MATCHED + any tracked column differs → UPDATE =====
 * Listing columns explicitly (instead of UPDATE SET t.* = s.*) means
 * last_update_timestamp only bumps when something actually changed -
 * meaningful audit data, not "this row was seen again".
 *
 * IS DISTINCT FROM is NULL-safe:
 *   NULL != 'foo'              → NULL  (treated as FALSE → change missed!)
 *   NULL IS DISTINCT FROM 'foo' → TRUE
 */
WHEN MATCHED AND (
  t.spend                IS DISTINCT FROM s.spend                OR
  t.media_cost           IS DISTINCT FROM s.media_cost           OR
  t.impressions          IS DISTINCT FROM s.impressions          OR
  t.billable_impressions IS DISTINCT FROM s.billable_impressions OR
  t.clicks               IS DISTINCT FROM s.clicks               OR
  t.conversions          IS DISTINCT FROM s.conversions          OR
  t.advertiser           IS DISTINCT FROM s.advertiser           OR
  t.advertiser_currency  IS DISTINCT FROM s.advertiser_currency  OR
  t.campaign_id          IS DISTINCT FROM s.campaign_id          OR
  t.insertion_order      IS DISTINCT FROM s.insertion_order      OR
  t.line_item            IS DISTINCT FROM s.line_item
)
THEN UPDATE SET
  t.spend                 = s.spend,
  t.media_cost            = s.media_cost,
  t.impressions           = s.impressions,
  t.billable_impressions  = s.billable_impressions,
  t.clicks                = s.clicks,
  t.conversions           = s.conversions,
  t.advertiser            = s.advertiser,
  t.advertiser_currency   = s.advertiser_currency,
  t.campaign_id           = s.campaign_id,
  t.insertion_order       = s.insertion_order,
  t.line_item             = s.line_item,
  t.last_update_timestamp = CURRENT_TIMESTAMP()


/* ===== WHEN NOT MATCHED → INSERT =====
 * Both timestamps set to now since this is the row's first appearance.
 */
WHEN NOT MATCHED THEN
INSERT (
  date,
  advertiser, advertiser_id, advertiser_currency,
  campaign_name, campaign_id,
  insertion_order, insertion_order_id,
  line_item, line_item_id,
  impressions, billable_impressions, clicks, conversions,
  spend, media_cost,
  country, platform,
  export_timestamp, last_update_timestamp, unique_row_id
)
VALUES (
  s.date,
  s.advertiser, s.advertiser_id, s.advertiser_currency,
  s.campaign_name, s.campaign_id,
  s.insertion_order, s.insertion_order_id,
  s.line_item, s.line_item_id,
  s.impressions, s.billable_impressions, s.clicks, s.conversions,
  s.spend, s.media_cost,
  s.country, s.platform,
  CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP(), s.unique_row_id
);

""", latest_table);


-- ---------------------------------------------------------------------------
-- Execute the assembled MERGE.
-- ---------------------------------------------------------------------------
EXECUTE IMMEDIATE full_query;
