-- Local DuckDB re-implementation of the cleaning rules in spark/stream_station_status.py
-- for archived Bronze GBFS station_status envelopes that are NOT in committed Silver.
-- Run by analysis/prepare_feedback_status.py, which creates:
--   bronze_files(source_object VARCHAR, local_path VARCHAR, metadata_version VARCHAR)
--   transform_metadata(metadata_version, station_id, station_name, latitude, longitude, capacity)
-- and substitutes {file_list} with the local paths of the downloaded envelopes.
-- Rules mirrored from Spark (session time zone UTC):
--   snapshot_ts      = to_timestamp(collected_at)
--   bikes_available  = coalesce(num_bikes_available, mechanical + ebike when either is present)
--   is_physical      = coalesce(is_virtual_station, false) = false   (feed has no field -> false)
--   report_age       = unix_timestamp(snapshot_ts) - last_reported  (whole seconds, floor)
--   is_stale_report  = last_reported IS NULL OR age > 300 OR age < -60
--   is_valid         = physical AND installed = 1 AND renting = 1 AND bikes >= 0 AND NOT stale
--   shortage_flag    = is_valid AND bikes_available <= 2          (original fixed rule, kept)
--   duplicates on (station_id, snapshot_ts) dropped
WITH raw AS (
    SELECT filename AS local_path, collected_at, feed
    FROM read_json(
        {file_list},
        format = 'auto',
        filename = true,
        columns = {
            'collected_at': 'VARCHAR',
            'feed': 'STRUCT(last_updated BIGINT, ttl INTEGER, version VARCHAR,
                     data STRUCT(stations STRUCT(
                        station_id VARCHAR,
                        num_bikes_available INTEGER,
                        num_bikes_available_types STRUCT(mechanical INTEGER, ebike INTEGER),
                        num_docks_available INTEGER,
                        is_installed INTEGER,
                        is_renting INTEGER,
                        is_returning INTEGER,
                        last_reported BIGINT)[]))'
        }
    )
),
exploded AS (
    SELECT f.source_object,
           f.metadata_version,
           CAST(CAST(r.collected_at AS TIMESTAMPTZ) AS TIMESTAMP) AS snapshot_ts,
           UNNEST(r.feed.data.stations) AS s
    FROM raw r
    JOIN bronze_files f ON f.local_path = r.local_path
),
typed AS (
    SELECT CAST(s.station_id AS VARCHAR) AS station_id,
           snapshot_ts,
           source_object,
           metadata_version,
           s.last_reported AS last_reported_epoch,
           COALESCE(
               s.num_bikes_available,
               CASE WHEN s.num_bikes_available_types.mechanical IS NOT NULL
                      OR s.num_bikes_available_types.ebike IS NOT NULL
                    THEN COALESCE(s.num_bikes_available_types.mechanical, 0)
                       + COALESCE(s.num_bikes_available_types.ebike, 0)
               END) AS bikes_available,
           s.num_docks_available AS docks_available,
           s.is_installed, s.is_renting, s.is_returning
    FROM exploded
),
joined AS (
    SELECT t.*,
           m.station_name, m.latitude, m.longitude, m.capacity,
           CASE WHEN m.station_id IS NOT NULL THEN FALSE END AS is_virtual_station,
           CAST(floor(epoch_us(t.snapshot_ts) / 1000000) AS BIGINT)
               - t.last_reported_epoch AS report_age_seconds
    FROM typed t
    LEFT JOIN transform_metadata m
        ON m.metadata_version = t.metadata_version
       AND m.station_id = t.station_id
),
flagged AS (
    SELECT *,
           (last_reported_epoch IS NULL OR report_age_seconds > 300
             OR report_age_seconds < -60) AS is_stale_report,
           (COALESCE(is_virtual_station, FALSE) = FALSE) AS is_physical
    FROM joined
),
clean AS (
    SELECT *,
           (is_physical AND is_installed = 1 AND is_renting = 1
             AND bikes_available IS NOT NULL AND bikes_available >= 0
             AND NOT is_stale_report) AS is_valid_snapshot
    FROM flagged
)
SELECT station_id, station_name, latitude, longitude, capacity,
       snapshot_ts,
       make_timestamp(last_reported_epoch * 1000000) AS last_reported_ts,
       bikes_available, docks_available,
       is_installed, is_renting, is_returning, is_virtual_station,
       report_age_seconds, is_stale_report, is_physical, is_valid_snapshot,
       (is_valid_snapshot AND bikes_available <= 2) AS shortage_flag,
       CAST(NULL AS BIGINT) AS batch_id,
       CAST(snapshot_ts AS DATE) AS event_date,
       metadata_version,
       source_object
FROM clean
QUALIFY row_number() OVER (PARTITION BY station_id, snapshot_ts ORDER BY source_object) = 1
