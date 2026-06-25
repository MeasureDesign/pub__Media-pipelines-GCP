-- =============================================================================
-- Media L0 - Meta Ads - single-market template (Scheduled Query)
--
-- Purpose:
--   Build the L0 (raw layer) consolidated Meta Ads table for one market.
--   Aggregates daily campaign performance from the Meta DTS insights source
--   into a single, reporting-ready table with derived metrics (avg_cpm,
--   avg_cpc, avg_ctr), standardized metadata (platform, country, timestamps),
--   and a deterministic `unique_row_id` for idempotent MERGE.
--
-- Method:
--   MERGE (UPSERT) keyed on a deterministic `unique_row_id`.
--     - WHEN MATCHED and any tracked metric differs → UPDATE the row and bump
--       `last_update_timestamp` (only on real change, so the audit timestamp
--       reflects actual data revisions, not just re-runs).
--     - WHEN NOT MATCHED → INSERT a new row.
--   Safe to re-run for any historical window without creating duplicates.
--
--   IS DISTINCT FROM (rather than !=) makes change detection NULL-safe.
--
--   The date window is declared once via DECLARE variables. The MERGE ON
--   clause references start_date/end_date directly so BigQuery prunes the
--   target to the loaded partitions instead of scanning the whole table.
--   DECLARE values are constant expressions the planner evaluates statically,
--   which is what enables partition pruning - a `t.date_start = s.date_start`
--   predicate would NOT prune, since the planner can't see source values at
--   plan time.
--
-- Inputs (replace placeholders with concrete values):
--   <PROJECT_ID>          GCP project hosting the datasets
--   <EXPORT_DATASET>      Dataset where Meta DTS writes the insights table
--   <L0_DATASET>          Dataset where the L0 table lives
--   <META_INSIGHTS_TABLE> Name of the Meta DTS insights table
--   <COUNTRY_CODE>        ISO country code constant for this market (e.g. CZ)
--   <ALLOWED_ACCOUNT_ID>  Ad account ID whitelist for this market
--
-- Source table (Meta DTS):
--   <EXPORT_DATASET>.<META_INSIGHTS_TABLE>   daily campaign insights,
--                                            partitioned by _PARTITIONDATE
--
-- Output:
--   <L0_DATASET>.L0_Meta_all - PARTITION BY date_start, one row per
--   (date_start × account × campaign).
--
-- Date window:
--   Default DYNAMIC: last 30 days, leaves today out (today's data is
--   incomplete). For one-off historical loads, swap to the STATIC DATE block
--   in the DECLARE section below.
--
-- Scheduling:
--   Daily, as a Scheduled Query (after the Meta DTS transfer has run).
--   Idempotent - safe to re-run for the same window multiple times.
--
-- One-time bootstrap (run once before the first MERGE):
--   CREATE OR REPLACE TABLE `<PROJECT_ID>.<L0_DATASET>.L0_Meta_all`
--   PARTITION BY date_start
--   AS SELECT * FROM (<paste the staging SELECT here>) WHERE FALSE;
-- =============================================================================


-- ---------------------------------------------------------------------------
-- Date window: single source of truth, used by the source filter below and
-- by the MERGE ON clause for partition pruning. Switch between DYNAMIC
-- (production) and STATIC (backfill) by commenting/uncommenting the pair.
-- ---------------------------------------------------------------------------
/* DYNAMIC DATE FOR ALL QUERIES - rolling 30-day window, leaves today out
   (today's data is incomplete; window covers Meta late attribution) */
DECLARE start_date DATE DEFAULT CURRENT_DATE() - 30;
DECLARE end_date   DATE DEFAULT CURRENT_DATE() - 1;

/* STATIC DATE FOR ALL QUERIES - uncomment for explicit historical backfill */
--DECLARE start_date DATE DEFAULT DATE '2024-01-01';
--DECLARE end_date   DATE DEFAULT DATE '2024-12-31';


MERGE INTO `<PROJECT_ID>.<L0_DATASET>.L0_Meta_all` AS t
USING (

  -- ----------------------------------------------------------------------
  -- campaign_data_all: daily campaign-level metrics from the Meta DTS
  -- insights source. IFNULL defaults guard against NULL keys breaking the
  -- unique_row_id / downstream joins. Derived metrics (avg_cpm, avg_cpc,
  -- avg_ctr) are NULL-safe (0 denominator returns 0, not a divide error).
  -- GROUP BY ALL aggregates to one row per grouped dimension set - no
  -- separate DISTINCT needed (GROUP BY ALL already yields unique groups).
  -- Source filtered to the date window and this market's allowed account.
  -- ----------------------------------------------------------------------
  WITH campaign_data_all AS (
    SELECT
      DateStart                             AS date_start,
      IFNULL(AdAccountId, "N/A")            AS account_id,
      IFNULL(AccountCurrency, "N/A")        AS currency,
      IFNULL(CampaignId, "N/A")             AS campaign_id,
      IFNULL(CampaignName, "N/A")           AS campaign_name,
      IFNULL(Objective, "N/A")              AS objective,
      IFNULL(SUM(Spend), 0)                 AS spend,
      IFNULL(SUM(Impressions), 0)           AS impressions,
      IF(SUM(Impressions) = 0, 0, ROUND((SUM(Spend) / SUM(Impressions)) * 1000, 2)) AS avg_cpm,
      IFNULL(SUM(Clicks), 0)                AS link_clicks,
      IF(SUM(Clicks) <= 0, 0, ROUND(SUM(Spend) / SUM(Clicks), 2)) AS avg_cpc,
      IF(IFNULL(SUM(Impressions), 0) <= 0, 0, ROUND((SUM(Clicks) / SUM(Impressions)) * 100, 2)) AS avg_ctr,
      "meta ads"                            AS platform,
      "<COUNTRY_CODE>"                      AS country,
      CURRENT_TIMESTAMP()                   AS export_timestamp
    FROM `<PROJECT_ID>.<EXPORT_DATASET>.<META_INSIGHTS_TABLE>`
    WHERE _PARTITIONDATE BETWEEN start_date AND end_date
      AND AdAccountId = "<ALLOWED_ACCOUNT_ID>"
    GROUP BY ALL
  )

  -- ----------------------------------------------------------------------
  -- Final staging SELECT. Adds last_update_timestamp and the deterministic
  -- unique_row_id used as the MERGE key.
  --
  -- unique_row_id format:
  --   <date_start>_<platform>_<country>_ac-<account_id>_ca-<campaign_id>_<n>
  --
  -- The trailing <n> from ROW_NUMBER() should always be 1 given the unique
  -- grouping above; kept as a safety net for edge cases. REGEXP_REPLACE
  -- hyphenates spaces so the id is safe and human-readable.
  -- ----------------------------------------------------------------------
  SELECT
    *,
    CURRENT_TIMESTAMP() AS last_update_timestamp,
    REGEXP_REPLACE(
      CONCAT(
        date_start, "_", platform, "_", country,
        "_ac-", account_id, "_ca-", campaign_id, "_",
        ROW_NUMBER() OVER (PARTITION BY date_start, campaign_id ORDER BY campaign_name)
      ),
      " ", "-"
    ) AS unique_row_id
  FROM campaign_data_all
) AS s


-- ===========================================================================
-- MERGE key: deterministic unique_row_id ensures the same logical row in
-- successive runs maps to the same target row.
--
-- The date_start predicate prunes the target to the load window so the MERGE
-- scans only the relevant partitions instead of the whole table. It references
-- the DECLARE variables (constant expressions the planner evaluates
-- statically), so it stays in sync with the window the source was built from -
-- including STATIC backfills. Must NOT be t.date_start = s.date_start: the
-- planner can't prune on source values.
-- ===========================================================================
ON t.unique_row_id = s.unique_row_id
AND t.date_start BETWEEN start_date AND end_date


-- ===========================================================================
-- WHEN MATCHED + any tracked metric differs → UPDATE.
-- Only metrics are tracked here. campaign_name, objective, and currency are
-- intentionally NOT compared or updated - name/dimension handling is owned
-- elsewhere, so L0 sets them on first INSERT and never overwrites them.
--
-- IS DISTINCT FROM is NULL-safe:
--   NULL != 'foo'              → NULL  (treated as FALSE → change missed!)
--   NULL IS DISTINCT FROM 'foo' → TRUE
-- ===========================================================================
WHEN MATCHED AND (
  t.spend         IS DISTINCT FROM s.spend       OR
  t.link_clicks   IS DISTINCT FROM s.link_clicks OR
  t.avg_cpc       IS DISTINCT FROM s.avg_cpc     OR
  t.avg_ctr       IS DISTINCT FROM s.avg_ctr     OR
  t.impressions   IS DISTINCT FROM s.impressions OR
  t.avg_cpm       IS DISTINCT FROM s.avg_cpm
)
THEN UPDATE SET
  t.spend                 = s.spend,
  t.link_clicks           = s.link_clicks,
  t.avg_cpc               = s.avg_cpc,
  t.avg_ctr               = s.avg_ctr,
  t.impressions           = s.impressions,
  t.avg_cpm               = s.avg_cpm,
  t.last_update_timestamp = CURRENT_TIMESTAMP()


-- ===========================================================================
-- WHEN NOT MATCHED → INSERT. Both timestamps set to now since this is the
-- row's first appearance in the target.
-- ===========================================================================
WHEN NOT MATCHED THEN
INSERT (
  date_start, account_id, currency, campaign_id, campaign_name, objective,
  spend, impressions, avg_cpm, link_clicks, avg_cpc, avg_ctr,
  platform, country, export_timestamp, last_update_timestamp, unique_row_id
)
VALUES (
  s.date_start, s.account_id, s.currency, s.campaign_id, s.campaign_name, s.objective,
  s.spend, s.impressions, s.avg_cpm, s.link_clicks, s.avg_cpc, s.avg_ctr,
  s.platform, s.country, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP(), s.unique_row_id
);
