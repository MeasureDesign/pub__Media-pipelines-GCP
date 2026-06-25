-- =============================================================================
-- Media L0 - Google Ads campaign names accumulator - single-account template
--
-- Purpose:
--   Maintain a long-term historical log of Google Ads campaign names as they
--   appear in each day's DTS snapshot. Serves as the lookup source for the
--   main L0 GAds MERGE query, so historical rows reflect the campaign name
--   as it was on that day (not the current name).
--
-- Method:
--   MERGE with INSERT-only semantics (no UPDATE branch). Each unique
--   combination of (campaign_id, campaign_name, date_downloaded) becomes one
--   row.
--
--   Including `campaign_name` in the MERGE key is intentional: if a campaign
--   is renamed mid-day, both name variants are preserved for that day. This
--   is the correct behavior for an audit-style accumulator.
--
--   The date window is declared once via DECLARE variables. The MERGE ON
--   clause references start_date/end_date directly so BigQuery prunes the
--   target to the loaded partitions instead of scanning the whole table -
--   especially valuable here, since this accumulator grows without bound.
--   DECLARE values are constant expressions the planner evaluates statically,
--   which is what enables partition pruning - a predicate comparing to source
--   values would NOT prune.
--
-- Inputs (replace placeholders with concrete values):
--   <PROJECT_ID>            GCP project hosting the datasets
--   <EXPORT_DATASET>        Dataset where Google Ads DTS writes (e.g. raw_googleads)
--   <L0_DATASET>            Dataset where the accumulator table lives
--   <CUSTOMER_ID>           Google Ads customer ID suffix used by DTS tables
--
-- Source table:
--   p_ads_Campaign_<CUSTOMER_ID>   daily snapshot of campaign metadata
--                                  (id, name, status, start date, ...)
--
-- Output:
--   <L0_DATASET>.L0_GAds_campaign_names_all
--     PARTITION BY date_downloaded, CLUSTER BY campaign_id.
--     One row per (campaign_id × campaign_name × date_downloaded).
--
-- Date window:
--   Default DYNAMIC: last 7 days. Comfortable buffer against the DTS source
--   retention (60-90 days) while keeping per-run cost low. For one-off
--   historical loads, swap to the STATIC DATE block in the DECLARE section
--   below.
--
-- Scheduling:
--   Designed to run daily as a Scheduled Query or Dataform action, before
--   the main L0 GAds MERGE that depends on this table.
--
-- One-time bootstrap (run once before the first MERGE):
--   CREATE OR REPLACE TABLE `<PROJECT_ID>.<L0_DATASET>.L0_GAds_campaign_names_all`
--   PARTITION BY date_downloaded
--   CLUSTER BY campaign_id
--   AS SELECT * FROM (<paste the staging SELECT here>) WHERE FALSE;
-- =============================================================================


-- ---------------------------------------------------------------------------
-- Date window: single source of truth, used by the source filter below and
-- by the MERGE ON clause for partition pruning. Switch between DYNAMIC
-- (production) and STATIC (backfill) by commenting/uncommenting the pair.
-- ---------------------------------------------------------------------------
/* DYNAMIC DATE FOR ALL QUERIES - rolling 7-day window, leaves today out
   (today's data is incomplete; 7-day buffer against DTS source retention) */
DECLARE start_date DATE DEFAULT CURRENT_DATE() - 7;
DECLARE end_date   DATE DEFAULT CURRENT_DATE() - 1;

/* STATIC DATE FOR ALL QUERIES - uncomment for explicit historical backfill */
--DECLARE start_date DATE DEFAULT DATE '2024-01-01';
--DECLARE end_date   DATE DEFAULT DATE '2024-12-31';


MERGE INTO `<PROJECT_ID>.<L0_DATASET>.L0_GAds_campaign_names_all` AS t
USING (

WITH

-- ---------------------------------------------------------------------------
-- campaign_names: one row per (account × campaign × name × partition_date)
-- from the DTS snapshot. DISTINCT defends against the rare case where the
-- DTS source emits multiple identical rows in a single partition. IFNULL
-- defaults guard against NULL values silently breaking joins downstream.
-- ---------------------------------------------------------------------------
campaign_names AS (
  SELECT DISTINCT
    IFNULL(CAST(customer_id AS STRING), "N/A") AS account_id,
    IFNULL(CAST(campaign_id AS STRING), "N/A") AS campaign_id,
    IFNULL(campaign_name, "N/A")               AS campaign_name,
    campaign_start_date,
    DATE(_PARTITIONTIME)                       AS date_downloaded
  FROM `<PROJECT_ID>.<EXPORT_DATASET>.p_ads_Campaign_<CUSTOMER_ID>`
  WHERE DATE(_PARTITIONTIME) BETWEEN start_date AND end_date
)


-- ---------------------------------------------------------------------------
-- Final staging SELECT used as MERGE source. Filters out NULL partition
-- dates defensively (shouldn't happen, but a NULL date_downloaded would
-- corrupt partitioning in the target table).
-- ---------------------------------------------------------------------------
SELECT
  account_id,
  campaign_id,
  campaign_name,
  campaign_start_date,
  date_downloaded
FROM campaign_names
WHERE date_downloaded IS NOT NULL

) AS s


-- ===========================================================================
-- MERGE key: (campaign_id, campaign_name, date_downloaded).
-- Including campaign_name is intentional - captures mid-day renames as
-- separate rows, preserving the full audit trail.
-- IS NOT DISTINCT FROM (rather than =) is NULL-safe; while upstream IFNULL
-- prevents NULLs in practice, this is the defensive default.
--
-- The date_downloaded range predicate prunes the target to the load window
-- so the MERGE scans only the relevant partitions instead of the whole
-- (ever-growing) table. It references the DECLARE variables (constant
-- expressions the planner evaluates statically), so it stays in sync with
-- the window the source was built from - including STATIC backfills.
-- ===========================================================================
ON  t.campaign_id       IS NOT DISTINCT FROM s.campaign_id
AND t.campaign_name     IS NOT DISTINCT FROM s.campaign_name
AND t.date_downloaded   IS NOT DISTINCT FROM s.date_downloaded
AND t.date_downloaded   BETWEEN start_date AND end_date


-- ===========================================================================
-- WHEN NOT MATCHED → INSERT.
-- No UPDATE branch: this is an append-only audit log. Re-running for the
-- same window is a no-op (existing rows are simply skipped).
--
-- All columns must be listed in INSERT, including date_downloaded -
-- otherwise rows land in the NULL partition and the partitioning is broken.
-- ===========================================================================
WHEN NOT MATCHED THEN
INSERT (
  account_id,
  campaign_id,
  campaign_name,
  campaign_start_date,
  date_downloaded
)
VALUES (
  s.account_id,
  s.campaign_id,
  s.campaign_name,
  s.campaign_start_date,
  s.date_downloaded
);
