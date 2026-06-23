# Day-by-day backfill for a BigQuery Data Transfer Service config (Meta/Facebook Ads).
#
# Why this exists: the Facebook Ads DTS connector doesn't run a multi-day backfill
# cleanly - runs are queued around 45 min apart and a new manual backfill can't be started
# while other runs are still pending/running. This script triggers one run per day
# sequentially and waits for the config to be idle before kicking off the next day,
# so the queue never collides and no day gets skipped.
#
# Safety: it will NOT wait forever. If the config stays busy longer than MAX_WAIT,
# the script aborts (exit 1) instead of piling runs into a stuck queue - better to
# stop and let a human investigate than to leave it hanging overnight.
#
# Usage: set PROJECT_ID / LOCATION / TRANSFER_CONFIG_ID and the date range, then run.
# Script starts below:

#!/bin/bash

PROJECT_ID="PROJECT_ID"
LOCATION="europe"
TRANSFER_CONFIG_ID="CONFIG_ID"
START_DATE="2026-01-01"
END_DATE="2026-01-10"

CONFIG="projects/$PROJECT_ID/locations/$LOCATION/transferConfigs/$TRANSFER_CONFIG_ID"

# How long we're willing to wait for the config to become free before giving up.
MAX_WAIT=1800            # max seconds to wait per day (30 min)
SLEEP_INTERVAL=60        # poll interval while waiting for the config to be free
DELAY_BETWEEN_RUNS=60    # fixed pause (seconds) between consecutive days, on top of the busy-wait

# Returns 0 (true) if a run is currently active on the config (PENDING/RUNNING),
# otherwise 1. Lists the last 5 runs and looks for any non-terminal state.
is_run_active() {
  local active
  active=$(bq ls --transfer_run --max_results=5 --format=json "$CONFIG" 2>/dev/null \
    | jq -r '.[].state' \
    | grep -E '^(PENDING|RUNNING)$' \
    | head -n 1)
  [[ -n "$active" ]]
}

# Inclusive loop - also covers END_DATE (fixes a bug from the original version).
# String comparison works here because dates are in ISO YYYY-MM-DD format.
CURRENT_DATE="$START_DATE"
first_iteration=1
while [[ ! "$CURRENT_DATE" > "$END_DATE" ]]; do

  # Fixed courtesy delay between days (skipped before the very first day),
  # giving DTS room to settle on top of the busy-wait below.
  if (( first_iteration )); then
    first_iteration=0
  else
    echo "$(date +%H:%M:%S) - waiting ${DELAY_BETWEEN_RUNS}s before next day..."
    sleep "$DELAY_BETWEEN_RUNS"
  fi

  # Before triggering the next day, wait until the config is free.
  # Abort if it stays busy beyond MAX_WAIT (likely a stuck/failed run).
  waited=0
  while is_run_active; do
    if (( waited >= MAX_WAIT )); then
      echo "$(date +%H:%M:%S) - ERROR: config still busy after ${MAX_WAIT}s while waiting for ${CURRENT_DATE}. Aborting." >&2
      exit 1
    fi
    echo "$(date +%H:%M:%S) - DTS still busy, waiting ${SLEEP_INTERVAL}s... (${waited}/${MAX_WAIT})"
    sleep "$SLEEP_INTERVAL"
    (( waited += SLEEP_INTERVAL ))
  done

  RUN_TIME="${CURRENT_DATE}T00:00:00.00Z"
  echo "Starting transfer for ${RUN_TIME}"
  bq mk \
    --transfer_run \
    --run_time "$RUN_TIME" \
    "$CONFIG"

  # Short pause so the API has time to register the new run before we poll for it.
  sleep 5
  CURRENT_DATE=$(date -I -d "$CURRENT_DATE + 1 day")
done

echo "All transfers from ${START_DATE} to ${END_DATE} have been initiated."
