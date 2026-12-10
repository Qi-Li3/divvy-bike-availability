-- Shared views for the post-submission follow-up analysis.
-- Created by analysis/run_feedback_analysis.py after it registers:
--   silver_status            committed Spark Silver (read-only, original 1,578 snapshots)
--   supplemental_status      locally transformed Bronze snapshots absent from Silver (/tmp)
--   station_metadata_archive archived station_information (2026-12-06, -07, -09)
-- Nothing is written back to Silver; the combination is a view only.

CREATE OR REPLACE VIEW metadata_versions AS
SELECT DISTINCT metadata_version, metadata_collected_at_utc
FROM station_metadata_archive;

CREATE OR REPLACE VIEW status_combined AS
SELECT station_id, station_name, latitude, longitude, capacity, snapshot_ts,
       bikes_available, is_installed, is_renting, is_stale_report,
       is_valid_snapshot, shortage_flag,
       'silver_committed' AS data_source
FROM silver_status
UNION ALL
SELECT station_id, station_name, latitude, longitude, capacity, snapshot_ts,
       bikes_available, is_installed, is_renting, is_stale_report,
       is_valid_snapshot, shortage_flag,
       'bronze_local_supplement' AS data_source
FROM supplemental_status;

-- original : Silver only, scoped with the archived 2026-12-07 metadata (as in the submission;
--            its station list and fields are identical to 2026-12-06, verified in validation).
-- extended : Silver + supplement, each snapshot scoped with the latest archived metadata
--            collected at or before it (ASOF join), so Dec 9 metadata is never applied to Dec 6-7.
CREATE OR REPLACE VIEW status_versioned AS
SELECT 'original' AS analysis_dataset, c.*, '2026-12-07' AS metadata_version
FROM status_combined c
WHERE c.data_source = 'silver_committed'
UNION ALL
SELECT 'extended' AS analysis_dataset, c.*, mv.metadata_version
FROM status_combined c
ASOF LEFT JOIN metadata_versions mv
    ON c.snapshot_ts >= mv.metadata_collected_at_utc;

-- Eligible observation (identical for every shortage rule):
--   valid Spark snapshot (installed, renting, fresh, non-negative count)
--   AND coded operational location (non-empty short_name in the applicable metadata)
--   AND capacity > 2 (tiny racks excluded explicitly).
CREATE OR REPLACE VIEW status_flagged AS
WITH base AS (
    SELECT v.*,
           m.short_name,
           m.capacity AS metadata_capacity,
           COALESCE(TRIM(m.short_name) <> '', FALSE) AS is_coded,
           timezone('America/Chicago', v.snapshot_ts AT TIME ZONE 'UTC') AS local_ts,
           CASE WHEN v.snapshot_ts < TIMESTAMP '2026-12-08 00:00:00' THEN 'A' ELSE 'B' END
               AS observation_window
    FROM status_versioned v
    LEFT JOIN station_metadata_archive m
        ON m.metadata_version = v.metadata_version
       AND m.station_id = v.station_id
), eligible AS (
    SELECT *,
           COALESCE(is_valid_snapshot AND is_coded AND capacity > 2, FALSE) AS eligible_obs
    FROM base
)
SELECT *,
       eligible_obs AND bikes_available = 0                        AS empty_flag,
       eligible_obs AND bikes_available <= 2                       AS fixed_flag,
       eligible_obs AND bikes_available * 100 <= capacity * 10     AS rel10_flag,
       eligible_obs AND bikes_available * 100 <= capacity * 15     AS rel15_flag,
       eligible_obs AND bikes_available * 100 <= capacity * 20     AS rel20_flag
FROM eligible;

CREATE OR REPLACE VIEW status_original AS
SELECT * FROM status_flagged WHERE analysis_dataset = 'original';

CREATE OR REPLACE VIEW status_extended AS
SELECT * FROM status_flagged WHERE analysis_dataset = 'extended';
