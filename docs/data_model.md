# Data model

| Entity | Grain | Primary key | Important fields | Purpose |
|---|---|---|---|---|
| `stations` | One current station/location | `station_id` | `station_name`, `latitude`, `longitude`, `capacity`, `is_virtual_station` (absent from the current feed; Spark sets it to `false`) | Identify stations; virtual locations cannot currently be identified from this field |
| `station_status` | One station per collected snapshot | (`station_id`, `snapshot_ts`) | `bikes_available`, `docks_available`, `is_installed`, `is_renting`, `is_valid_snapshot`, `shortage_flag`, `is_stale_report` | Measure availability over time without overwriting earlier observations |
| `trips` | One completed ride | `ride_id` | `started_at`, `ended_at`, `start_station_id`, `end_station_id`, `member_casual`, `rideable_type`, `duration_seconds`, `duration_outlier` | Measure historical departures and rider-type patterns |
| `station_id_mapping` (DuckDB, built at analysis time) | One GBFS station with a non-empty `short_name` | `station_id` (unique `trip_station_id`) | `station_id` (GBFS), `trip_station_id` (= trimmed GBFS `short_name`) | Translate trip-history station IDs to GBFS station IDs; defines the operational scope |
| `operational_status` (DuckDB view) | Same as `station_status`, coded locations only | (`station_id`, `snapshot_ts`) | All `station_status` fields | `station_status` inner-joined to `station_id_mapping`; input to Q1, Q2, Q3, Q5, Q8 |

## Relationships

- `stations.station_id` 1-to-many `station_status.station_id`.
- `trips.start_station_id` does **not** equal GBFS `station_id`. Trip IDs look like `CHI01622`; GBFS IDs are UUIDs or 19-digit numeric strings, and a direct join matches 0 IDs. Trip IDs correspond to the GBFS `short_name` field instead.
- Trips link to stations through `station_id_mapping`: `TRIM(trips.start_station_id)` = `station_id_mapping.trip_station_id` (GBFS `short_name`) → `station_id_mapping.station_id` = `station_status.station_id`. The mapping is 1-to-1. `analysis/run_queries.py` builds it from `local_data/station_information.json` (staged by `infra/stage_silver.sh`) and fails if it is empty or any `short_name` is duplicated.
- `station_status` is a time-series fact table; its composite key preserves one observation per station per poll. The final dataset has 0 duplicate `(station_id, snapshot_ts)` rows and exactly 2,085 rows per snapshot (`outputs/final_data_integrity.json`).
- Q3 (`03_shortage_episodes`) has one row per station with at least one shortage episode, not one row per episode. Sum `shortage_episodes` to count episodes.

## Mapping coverage (final run)

| Check | Count |
|---|---|
| GBFS station records | 2,085 |
| Non-empty GBFS `short_name` values | 1,184 |
| Duplicate `short_name` values | 0 |
| Unique historical departure station IDs | 1,987 |
| Direct ID matches | 0 |
| Historical IDs matched through `short_name` | 1,164 |
| Stations in Q5 (`05_demand_vs_shortage`; `metrics.json` → `q5_matched_stations`) | 1,156 |

## Operational scope

The GBFS feed contains 2,085 locations: 1,184 with a `short_name` station code and 901 without. Q1, Q2, Q3, Q5 and Q8 read `operational_status` (coded locations only). Q7 reads `station_status` and keeps the entire feed for data-quality analysis. Q4 and Q6 use trip history only.

The scope is applied only in DuckDB. Spark Streaming and MongoDB keep their original logic and contain all locations.

This scope is an **evidence-based proxy, not a verified physical/virtual classification**. The feed has no `is_virtual_station`. Of the 901 uncoded locations, 868 have "Public Rack" in their name and 653 have capacity ≤ 2; no coded location has either. Median capacity is 2 for uncoded locations and 15 for coded ones. In the final Silver window all 1,421,778 uncoded snapshots are stale (0 valid), so the restriction removes no valid snapshots. Coded stations have 1,868,352 snapshots, of which 79,185 (about 4.24%) are stale and 1,787,782 are valid. The scope is based on `short_name`. Counts come from `outputs/eda_station_metadata.csv` and `outputs/eda_scope_comparison.csv`. See README section 4 for the full evidence table, why the 0–2 threshold is misleading for small racks, and the limitations of the proxy.

Unmapped stations are **excluded** from Q5 (inner joins). Their historical demand is unknown, not zero, and recording it as 0 would bias the demand/shortage comparison toward false zero-demand points. Within a matched station, an hour with no departures is an observed zero and is kept as 0.

## Business metric

- `is_valid_snapshot = TRUE` when the station is physical, installed, renting, has a non-null/non-negative bike count, and its last report is no more than five minutes old.
- `shortage_flag = TRUE` when the snapshot is valid and `bikes_available` is 0, 1 or 2.
- `shortage_rate = shortage_snapshots / valid_snapshots`. Operational queries compute it over coded locations only. Q7 counts cover the entire feed.
- A station ranking (Q1) requires at least 10 valid snapshots (1,176 stations in the final run). Many stations can tie on shortage rate (156 at 100% in the final run), so the first row is not necessarily uniquely worst. Its order is deterministic: shortage rate desc, empty rate desc, average available bikes asc, capacity desc, `station_id` asc. Capacity is a heuristic tie-breaker, not evidence of demand or rebalancing priority. Always show the denominator and time window.
- Q5 demand vs. shortage is a descriptive station-hour comparison only. Each station-hour needs ≥ 10 valid snapshots, and `shortage_rate` and `avg_daily_departures` are unrounded. Final run: 27,400 rows from 1,156 matched stations (25,060 positive-departure, 2,340 zero-departure); Pearson r ≈ −0.02337 (`outputs/metrics.json` → `q5_pearson_correlation`). A near-zero correlation is descriptive. It does not show that demand never affects shortage. The status window is about 26.48 hours, mostly one Sunday in December.
- Departures measure observed usage, not unmet demand: an empty station can suppress departures. The annual (366-day) average may differ from current December demand.
