# Data sources and challenges

## 1. Divvy GBFS station status

- Official auto-discovery URL: https://gbfs.divvybikes.com/gbfs/2.3/gbfs.json
- The collector resolves the English `station_status` endpoint from the directory at runtime.
- Rate: one poll per minute. The feed contains 2,085 location records per poll; the collector records the actual count (`station_records`) in each Bronze envelope. At this rate the pipeline receives about 3.0 million station snapshots per day (2,085 × 1,440).
- Fields: `station_id`, `num_bikes_available`, `num_bikes_available_types`, `num_docks_available`, `is_installed`, `is_renting`, `is_returning`, `last_reported`.
- Challenge: GBFS is a current snapshot, not historical data. Every response is archived in GCS Bronze; Spark flags reports more than five minutes old.
- Processed in this project (final Silver): 1,578 snapshots and 3,290,130 station-status records, 2026-12-06 04:58:05 UTC to 2026-12-07 07:27:01 UTC (26.482 hours; 1,578 of 1,590 expected minute slots, about 99.25%). Source: `outputs/final_data_integrity.json`.
- The earlier fixed Bronze recovery target was 1,526 snapshots over 25.616 hours (1,526 of 1,538 minute slots, about 99.22%; `outputs/bronze_collection_coverage.json`). All 1,526 are in Silver, and 52 more snapshots were processed during recovery.
- Data quality in the final window: 1,500,963 of 3,290,130 snapshots are stale (report older than five minutes). Coded stations: 79,185 of 1,868,352 stale (about 4.24%). Uncoded locations: all 1,421,778 stale.

## 2. Divvy GBFS station information

- Discovered from the same official directory.
- 2,085 location records: 1,184 with a `short_name` station code and 901 without. Of the 901 uncoded locations, 868 have "Public Rack" in their name and 653 have capacity ≤ 2.
- Fields used: `station_id`, `short_name`, `name`, `lat`, `lon`, `capacity`. The current feed has no `is_virtual_station`.
- Refresh: once per day; joined to status by `station_id`.
- Challenge: virtual locations should not be mixed into physical docking-station shortage rankings. Because `is_virtual_station` is absent, Spark sets it to `false` (every location counts as physical). The operational analyses (Q1, Q2, Q3, Q5, Q8) therefore use only coded locations as a proxy for docking stations. This is evidence-based, not a verified physical/virtual classification. Q7 keeps the entire feed for data quality.

## 3. Divvy historical trip data

- Official page: https://divvybikes.com/system-data
- Project window: 12 monthly ZIP/CSV files from October 2025 through September 2026. The cleaned data has a `2025-09` partition with only 71 boundary records (rides started on 2025-09-30); it is not a complete month.
- Volume is strongly seasonal: July 2026 had about 6.31 times the trips of January 2026 (`outputs/eda_monthly_trip_volume.csv`). Annual averages therefore may not represent December demand.
- Scale: 6,171,785 raw rows, 236,705,265 ZIP bytes and 1,233,745,894 CSV bytes (ingestion manifest, `outputs/metrics.json`). After cleaning: 6,171,721 rows, 0 duplicate `ride_id`s. Silver trip Parquet is about 305.69 MiB (measured on the staged local copy).
- One row per trip. Fields include `ride_id`, `rideable_type`, `started_at`, `ended_at`, start/end station IDs and names, coordinates, and `member_casual`.
- The ingest script records exact rows, ZIP bytes, CSV bytes and SHA-256 for each month and writes an aggregate manifest.
- Challenges: monthly release lag, missing station IDs, malformed timestamps, duplicate ride IDs, and long-duration outliers. Trip station IDs (e.g., `CHI01622`) do not equal GBFS `station_id`; they match GBFS `short_name`. Invalid/non-positive durations are removed; durations over 24 hours are flagged and retained for EDA.
- Timestamp handling: trip CSV timestamps have no timezone offset and are interpreted as America/Chicago local wall time. GBFS collection timestamps are UTC.

## Rights and handling

The official Divvy Data License Agreement permits access and analysis but prohibits redistribution of the data as a stand-alone dataset. This is a non-commercial course project; raw data stays in the user's GCS bucket and is excluded from GitHub and the submission ZIP. Source: https://divvybikes.com/data-license-agreement
