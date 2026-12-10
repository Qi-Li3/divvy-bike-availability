-- CityBikes October 2026 Divvy dump -> typed, flagged inventory-change events.
-- Requires a relation cb_raw with the dump schema (tag, id, nuid, name, latitude, longitude,
-- bikes, free, extra JSON, timestamp). Template tokens {{...}} are filled by
-- analysis/run_citybikes_analysis.py with fixed constants.
-- Source semantics (citybikes/analytics collect.py + export.sh):
--   * a row is stored only when (bikes, free) changes for key (tag, id, extra.uid);
--   * "timestamp" is the collector's SQLite CURRENT_TIMESTAMP at insert = receipt time, UTC;
--   * extra.last_updated is the operator-reported update time (UTC), used for freshness.
-- Station key: nuid (= extra.uid = GBFS station_id). CityBikes "id" is not unique per nuid.
CREATE OR REPLACE VIEW cb_events AS
WITH typed AS (
    SELECT nuid,
           id AS citybikes_id,
           extra->>'uid' AS extra_uid,
           name AS station_name,
           latitude, longitude,
           bikes, free,
           TRY_CAST(extra->>'slots' AS INTEGER) AS slots,
           TRY_CAST(extra->>'renting' AS INTEGER) AS renting,
           TRY_CAST(extra->>'returning' AS INTEGER) AS returning_flag,
           TRY_CAST(extra->>'virtual' AS BOOLEAN) AS is_virtual,
           TRY_CAST(extra->>'ebikes' AS INTEGER) AS ebikes,
           TRY_CAST(extra->>'last_updated' AS TIMESTAMP) AS last_updated_utc,
           "timestamp" AS ts_utc
    FROM cb_raw
), aged AS (
    SELECT *,
           epoch(ts_utc - last_updated_utc) AS source_age_s
    FROM typed
), staled AS (
    SELECT *,
           -- same freshness rule as spark/stream_station_status.py (> 300 s old or > 60 s ahead)
           (last_updated_utc IS NULL OR source_age_s > {{stale_s}} OR source_age_s < -60) AS is_stale
    FROM aged
), eligible AS (
    SELECT *,
           COALESCE(is_virtual = FALSE AND slots > 2 AND bikes >= 0 AND renting = 1
                    AND NOT is_stale, FALSE) AS eligible_state
    FROM staled
)
SELECT *,
       eligible_state AND bikes = 0                      AS empty_flag,
       eligible_state AND bikes <= 2                     AS fixed_flag,
       eligible_state AND bikes * 100 <= slots * 10      AS rel10_flag,
       eligible_state AND bikes * 100 <= slots * 15      AS rel15_flag,
       eligible_state AND bikes * 100 <= slots * 20      AS rel20_flag
FROM eligible;
