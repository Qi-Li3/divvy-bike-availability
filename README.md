# Divvy Bike Availability Monitoring

**Course:** ADSP 32030 — Final Project  
**Owner:** Qi Li  
**Business question:** Which Chicago Divvy stations most often have 0–2 bikes, and during which local hours do shortages occur?

## Post-submission Improvements Based on Instructor Feedback

> **Scope.** This section and [`docs/feedback_revision.md`](docs/feedback_revision.md) describe a **supplemental follow-up analysis** added after submission, in response to three suggestions in the instructor's informational draft feedback: a longer observation window with a ranking-stability check, a capacity-relative shortage definition, and a geographic map. **Everything below this section is the original submitted analysis and is unchanged.** That includes the Q1–Q8 results, `outputs/*.csv`, `metrics.json`, the validation files, the presentation and the speaker notes. The previously recorded presentation describes the original submitted analysis only. Supplemental outputs are kept separately in [`outputs/feedback_revision/`](outputs/feedback_revision/).

| Topic | Original submission | Supplemental follow-up |
|---|---|---|
| Station-status data | 1,578 snapshots, 3,290,130 records (Dec 5 22:58 → Dec 7 01:27 Chicago) | **1,817 snapshots, 3,788,607 records:** Window A (Dec 5 22:58 → Dec 7 02:44, 1,655 snapshots) and Window B (Dec 8 22:32 → Dec 9 01:12, 162 snapshots), separated by a **43.8-hour collection interruption** |
| Additional records | — | **239 archived Bronze snapshots / 498,477 records** absent from committed Silver, transformed **locally with DuckDB**. This is separate from the previously demonstrated Spark Structured Streaming pipeline; the Spark rules were re-implemented and checked against Spark output on 8,340 rows with 0 differences. No cloud resource or GCS object was changed. |
| Shortage definition | Fixed: ≤ 2 bikes | Primary: **≤ 10% of capacity** (15% and 20% as sensitivity checks). These are heuristic thresholds. |
| Tiny racks | Already excluded: the operational scope keeps only coded GBFS locations, and none has capacity ≤ 2 | Explicit `capacity > 2` filter as well. The relative rule further improves comparability across station sizes. |

**Key supplemental results.** Full numbers, denominators and caveats are in [`docs/feedback_revision.md`](docs/feedback_revision.md).

- **Threshold sensitivity (original data, same 1,787,782 eligible observations).**
  - Shortage observations: fixed ≤ 2 = 474,032 (26.5%); 10% = 253,774 (14.2%); 15% = 427,174 (23.9%); 20% = 614,878 (34.4%).
  - Stations short in 100% of observations: 156 / 55 / 120 / 222 of 1,176.
  - Top-20 overlap with the fixed rule: 16/20 (10%), 20/20 (15%), 18/20 (20%).
  - The lower 10% rate reflects the **changed definition, not better bike availability**.
- **Ranking stability.** Matched-time comparison over Sat Dec 5 23:00–01:00 vs Tue Dec 8 23:00–01:00, using 110 common minute slots and 1,089 stations with ≥ 80% coverage in each window.
  - Spearman ρ = 0.386.
  - The Top-10 (1/10) and Top-20 (3/20) overlaps are dominated by ties: 125 and 138 stations sit at 100%.
  - 58 stations were short in every matched observation of both windows, and 73 were short ≥ 50% of the time in both.
  - Among the 283 stations short at least once, rankings were not stable (ρ = −0.276).
  - Two late-evening intervals cannot establish a recurring weekly pattern.
- **Hourly shortage (fixed vs 10%).** Most local hours are observed on only one date. Window B adds only hours 22–01. Observed hourly peaks are not usual peaks.
- **Historical demand (trips, Oct 2025 – Sep 2026; 261 weekdays, 104 weekend days).**
  - Weekday peaks at 17:00 (1,954 departures/day) and 08:00 (1,215); weekend peaks at 15:00 (1,366).
  - December 2025 (23 weekdays, 8 weekend days): weekday 17:00 (516/day), weekend 15:00 (282/day). December demand is about one-sixth of summer demand.
  - Trip departures are observed usage and **cannot replace historical station inventory**.
- **Map.** Top 20 stations under the 10% rule on the extended data, restricted to 1,070 stations with ≥ 80% coverage in each window. All 20 are short in 100% of their observations, and 32 eligible stations share that rate.

| Figure | Output |
|---|---|
| Threshold sensitivity | [`shortage_threshold_comparison.png`](outputs/feedback_revision/shortage_threshold_comparison.png), [`capacity_relative_top20.png`](outputs/feedback_revision/capacity_relative_top20.png) |
| Coverage | [`collection_coverage.png`](outputs/feedback_revision/collection_coverage.png), [`extended_data_integrity.json`](outputs/feedback_revision/extended_data_integrity.json) |
| Stability | [`station_shortage_stability.png`](outputs/feedback_revision/station_shortage_stability.png), [`station_stability_summary.json`](outputs/feedback_revision/station_stability_summary.json) |
| Hourly | [`hourly_shortage_comparison.png`](outputs/feedback_revision/hourly_shortage_comparison.png) |
| Demand | [`historical_weekday_weekend_demand.png`](outputs/feedback_revision/historical_weekday_weekend_demand.png), [`december_weekday_weekend_demand.png`](outputs/feedback_revision/december_weekday_weekend_demand.png) |
| Map | [`station_shortage_map.png`](outputs/feedback_revision/station_shortage_map.png), [`station_shortage_map.html`](outputs/feedback_revision/station_shortage_map.html) (Leaflet; needs internet for tiles), [`station_shortage_map_data.csv`](outputs/feedback_revision/station_shortage_map_data.csv) |

![Station shortage map](outputs/feedback_revision/station_shortage_map.png)

**Reproduce.** Run `python analysis/prepare_feedback_status.py` and then `python analysis/run_feedback_analysis.py`. The first script uses read-only GCS access and works in `/tmp`; the second runs `sql/feedback/01–13`. `analysis/run_queries.py` still runs only the original Q1–Q8.

**Validation.** All 57 checks in [`validation_summary.json`](outputs/feedback_revision/validation_summary.json) passed. They include exact reproduction of the original results, an independent pandas recomputation of the capacity-relative aggregates, and Bronze ↔ Silver ↔ supplement reconciliation. Operational recommendations remain heuristic and were not validated in real-world deployment.

**Remaining limitations.**
- The data is still **not a full week of continuous availability monitoring**: two windows, about 1.2 days of observed snapshots, mostly one December Sunday. The observation-window concern is reduced, not resolved.
- Ranking stability rests on two two-hour evening intervals.
- The 10% rule is a heuristic.
- Coded locations are a proxy for physical stations.
- The supplemental Parquet lives in `/tmp` and is regenerated, not committed.

## Post-submission Extension: One Month of Historical Station Availability (CityBikes, October 2026)

> **Scope.** A second supplemental analysis addressing the observation-window concern with **30 complete local days (Oct 1–30, 2026)** of third-party station-inventory data. Details, denominators and caveats are in [`docs/citybikes_history.md`](docs/citybikes_history.md); outputs are in [`outputs/citybikes_history/`](outputs/citybikes_history/). The original submission and the first follow-up above are unchanged. **October and December are not one continuous period**, and the three datasets are different in kind: December GBFS = self-collected regular snapshots; October CityBikes = third-party **inventory-change events**; Divvy trips = completed trips.
>
> **Attribution.** Bike-share data by CityBikes contributors and available from https://data.citybik.es. Citation: CityBikes contributors. (2026) Bike-share data retrieved from https://data.citybik.es. The data is licensed under **ODbL v1.0**; derivative database outputs in `outputs/citybikes_history/` are offered under ODbL v1.0 with provenance retained, no ownership is claimed, and the operator's own terms (Divvy Data License Agreement) may also apply ([`LICENSE_NOTICE.md`](outputs/citybikes_history/LICENSE_NOTICE.md)). The raw dump (14,732,001 bytes, 1,616,897 records) is not committed.

**Method.** Rows are written only when a station's `(bikes, free)` changes, so rates are **time-weighted**: valid shortage duration / valid duration from state intervals (`LEAD` before filtering), each state carried for at most **6 h** (1 h / 24 h / uncapped as sensitivity), split at local-hour boundaries. Eligible states: non-virtual, `extra.slots` > 2, renting, fresh (≤ 300 s). Primary rule: bikes ≤ 10% of `extra.slots`. Station key: native ID (`nuid` = GBFS `station_id`); identities are never merged by name.

**Key results (primary 6 h policy).**

- **Coverage:** 1,185 stations; 532,685 valid of 853,200 possible station-hours (62.4%). No network-wide collection gap > 15 min (max 360 s). The cap mostly changes coverage (36%–98%), not the rate (16.0%–17.7%) or the station ranking (ρ ≥ 0.968 vs primary).
- **Overall:** 90,726 / 532,685 valid station-hours = **17.0%** relative shortage (15%: 24.7%; 20%: 34.2%; fixed ≤ 2: 25.8%; empty: 6.9%).
- **Daily:** 12.5% (Fri Oct 2) to 23.4% (Sun Oct 11); equal-day mean 17.0%, SD 2.3 pp.
- **Hourly** (fixed panel of 586 well-observed stations; hours need ≥ 20 adequately covered dates; 05:00–06:00 not ranked): peak **11:00 (23.3%)**, low 07:00 (14.6%). 11:00 was the daily peak on 6 of 18 fully covered dates — the peak hour varies by day.
- **Weekday vs weekend:** 16.8% (22 days) vs 17.6% (8 days); weekdays peak at 11:00 with a 16:00 dip, weekends peak later at 15:00.
- **Daily ranking stability** (242 stations with ≥ 80% coverage on all 30 days, 29 consecutive-day pairs): median Spearman **0.54**, median Top-20 overlap **7 / 20** (not a tie artefact). **No station is short (≥ 50% of the day) on ≥ 80% of days**; 16 are on ≥ 50% of days, mostly in the Loop / West Loop — shortage at the worst stations is recurrent but intermittent.
- **October vs December:** 2,077 / 2,082 October IDs match December GBFS IDs one-to-one (all within 100 m); 561 comparable stations. Station-rate Spearman **0.39**; Top-20 overlap 6 / 20; ≥ 50% stations: 5 (Oct) vs 97 (Dec). December's ~1.3-day window produces far more extreme station rates; its Top 20 should not be read as a stable monthly ranking. Source, method, season and coverage all differ; no causal claim.
- **Validation:** 37 / 37 checks passed ([`validation_summary.json`](outputs/citybikes_history/validation_summary.json)), including an independent pandas recomputation of duration totals and synthetic known-duration tests across midnight, stale events, the cap and a network gap.

| Figure | Output |
|---|---|
| Daily / hourly / weekday–weekend | [`daily_shortage.png`](outputs/citybikes_history/daily_shortage.png), [`hourly_shortage.png`](outputs/citybikes_history/hourly_shortage.png), [`weekday_weekend_shortage.png`](outputs/citybikes_history/weekday_weekend_shortage.png) |
| Carry-forward sensitivity | [`carry_forward_sensitivity.png`](outputs/citybikes_history/carry_forward_sensitivity.png) |
| Stability / ranking | [`daily_ranking_stability.png`](outputs/citybikes_history/daily_ranking_stability.png), [`historical_station_ranking.png`](outputs/citybikes_history/historical_station_ranking.png) |
| October vs December | [`october_december_comparison.png`](outputs/citybikes_history/october_december_comparison.png), [`october_december_summary.json`](outputs/citybikes_history/october_december_summary.json) |
| Map | [`historical_shortage_map.png`](outputs/citybikes_history/historical_shortage_map.png) |

**Reproduce.** `python analysis/run_citybikes_analysis.py` (downloads the dump to `/tmp/divvy_citybikes/` with `curl` if missing, runs `sql/citybikes/01–17` in DuckDB, writes outputs and validation; no cloud resources).

**Limitations.** Change events do not record renting/status changes without a count change; valid coverage is partial and selective (quiet stations and nights under-represented); the 6 h cap and 10% threshold are judgment calls; the hourly panel was adopted after the universe-wide coverage check failed; one month and one season only; descriptive, not causal, and not unmet demand.

## 1. Business problem and audience

Divvy riders can arrive at a station and find no bikes. Divvy **operations and rebalancing teams** are the target audience. Their rebalancing capacity is limited, so they need to decide which stations and time periods to look at first. This project ranks stations by the share of valid snapshots with 0–2 available bikes. It also compares those patterns with historical trip departures at the same station and local hour, using a station-ID mapping through GBFS `short_name` (section 4). The result is a descriptive prioritization signal. It is not a claim that trip demand caused a shortage, and it has not been tested in real-world rebalancing.

> **Status of results.** The outputs in `outputs/` are the **final results for the processed collection window**. Final Silver station status covers **2026-12-06 04:58:05 UTC to 2026-12-07 07:27:01 UTC** (2026-12-05 22:58 to 2026-12-07 01:27 Chicago time). That is **26.482 hours**, **1,578 GBFS snapshots** and **3,290,130 station-status records** (`outputs/final_data_integrity.json`, `outputs/eda_summary.json`). The window covers all 24 Chicago local hours, but most of it is a single day, **Sunday, December 6, 2026**. Results describe that window only. They do not establish recurring daily, weekday or seasonal patterns (section 14).
>
> **Validation status.** The SQL/MQL cross-check, the independent check of the Claude MCP output (11/11), the Bronze-vs-Silver sample comparison and the final dataset integrity checks all passed (section 9). Checkpoint recovery was run and validated (section 10). The SQL/MQL and Claude MCP checks use the **original validity scope** (`is_valid_snapshot` over the entire feed) and earlier, short windows. They are kept separate from the operational analysis scope (section 4). The operational recommendations remain heuristic and were not validated through real-world deployment.

### Final dataset at a glance

| Item | Value | Source |
|---|---|---|
| Cleaned historical trip records | 6,171,721 (0 duplicate `ride_id`s) | `final_data_integrity.json`, `metrics.json` |
| Station-status records (Silver) | 3,290,130 (0 duplicate `(station_id, snapshot_ts)` rows) | `final_data_integrity.json` |
| GBFS snapshots | 1,578 (exactly 2,085 rows in every snapshot) | `final_data_integrity.json` |
| GBFS locations | 2,085, of which 1,184 coded stations form the operational scope | `final_data_integrity.json`, `metrics.json` |
| Station-status coverage | 26.482 hours; 1,578 of 1,590 expected minute slots (≈ 99.25%) | `final_data_integrity.json`, `eda_summary.json` |
| Recovery target | 1,526 of 1,526 Bronze target snapshots matched in Silver, plus 52 additional snapshots processed | `final_data_integrity.json` |
| Valid operational snapshots | 1,787,782 | `metrics.json` |
| Operational shortage snapshots | 474,032 (shortage rate ≈ 26.52% = 474,032 / 1,787,782) | `metrics.json` |

## 2. Data sources

| Source | What it contains | Size / rate used in this project | Access and challenge |
|---|---|---|---|
| GBFS `station_status` | Station ID, available bikes/docks, installed/renting state, last report time | One poll per minute; **2,085 station records per poll** (1,184 with a GBFS `short_name` station code, 901 without; see section 4). At that rate the feed produces about **3 million station snapshots per day** (estimate: 2,085 × 1,440 = 3,002,400). The collector records the actual count (`station_records`) in each Bronze envelope. **Processed in this project:** 1,578 snapshots, 3,290,130 records. | Public JSON, discovered from the official [GBFS directory](https://gbfs.divvybikes.com/gbfs/2.3/gbfs.json). A feed is a current snapshot, so the project stores each poll and flags reports older than five minutes. |
| GBFS `station_information` | Station ID, name, coordinates, capacity | Refreshed at most once per day into `bronze/gbfs/station_information/latest.json`. The exact count is recorded in the envelope (2,085 locations). | Same public GBFS directory. Metadata changes less often than availability. It is joined to `station_status` by GBFS `station_id`. **The current feed has no `is_virtual_station` field** (see below). |
| Divvy trip history | One row per ride: start/end time, start/end station, rider type and bike type | Twelve monthly ZIP/CSV files, October 2025–September 2026: **6,171,785 raw rows**, 236,705,265 ZIP bytes, **1,233,745,894 CSV bytes** (`metrics.json`, from the ingestion manifest). 6,171,721 rows after cleaning. | Public monthly downloads from the official [Divvy System Data page](https://divvybikes.com/system-data). The publisher releases files monthly. Fields and station IDs can be missing or change over time. **Trip station IDs use a different scheme from GBFS station IDs** (see section 4). |

The live GBFS directory currently advertises a 60-second TTL. The collector resolves the English `station_status` and `station_information` URLs from that directory instead of hardcoding feed paths.

**`is_virtual_station` fallback.** `spark/stream_station_status.py` reads the schema of the metadata snapshot. If `is_virtual_station` is present, Spark uses it. If it is absent, as in the current Divvy feed, Spark sets `is_virtual_station = false` for every station. In that case `is_physical` is true for all stations. **Limitation:** virtual or non-dock locations in the feed cannot be identified this way, so Spark and MongoDB do not exclude them. The `is_installed`, `is_renting`, valid-count and freshness filters still apply. The physical-station rule is enforced only if Divvy adds the field back. As a partial mitigation, the DuckDB operational analyses (Q1, Q2, Q3, Q5, Q8) are restricted to locations with a station code (section 4). That restriction is an evidence-based proxy, not a verified physical/virtual classification.

**Access conditions.** Divvy's [Data License Agreement](https://divvybikes.com/data-license-agreement) permits access and analysis but prohibits distributing the data as a stand-alone dataset. This is a non-commercial course analysis using aggregate results only. Raw data is stored in the user's GCS bucket and is not included in GitHub or the submission ZIP. See also [`docs/data_sources.md`](docs/data_sources.md).

## 3. Architecture

```mermaid
flowchart LR
  S[Divvy GBFS status] --> C[Cloud Scheduler<br/>every minute]
  C --> R[Cloud Run collector]
  R --> B[(GCS Bronze<br/>raw JSON)]
  T[Divvy monthly ZIP/CSV] --> I[Python downloader]
  I --> B
  B --> P[Spark Structured Streaming<br/>+ Spark batch]
  P --> V[(GCS Silver<br/>Parquet)]
  P --> M[(MongoDB Atlas<br/>stations + last 90 min status)]
  V --> D[DuckDB SQL]
  D --> G[(Gold<br/>query outputs + charts)]
  M --> A[Claude Code + MongoDB MCP<br/>read-only]
  G --> A
```

**Network path to Atlas.** The Dataproc cluster nodes have internal IP addresses only. Outbound traffic to MongoDB Atlas and PyPI goes through Cloud NAT `divvy-nat` on Cloud Router `divvy-nat-router`. NAT uses a reserved static egress IP named `divvy-nat-ip`. That single IP is the address allowlisted in Atlas Network Access. See section 6E.

### Bronze / Silver / Gold

- **Bronze — raw source:** immutable, timestamped GBFS JSON snapshots and extracted monthly trip CSVs in GCS. Each trip month has an ingestion manifest.
- **Silver — cleaned data:** Spark validates status records, joins GBFS station metadata, flags stale/invalid records and writes Parquet, one deterministic directory per micro-batch (`silver/station_status/batch_id=N/`). Spark batch processing cleans trip rows and writes Parquet partitioned by trip month. **GCS Silver keeps the complete station-status history.** MongoDB Atlas stores station metadata and **only the most recent 90 minutes** of status documents for interactive queries.
- **Gold — query-ready results:** DuckDB runs the SQL suite over a local, validated copy of Silver Parquet. Operational queries (Q1, Q2, Q3, Q5, Q8) read the `operational_status` view, which contains only locations with a station code. Q7 reads the entire feed (section 4). CSV results, metrics and charts are written to `outputs/`.

See [`docs/layers.md`](docs/layers.md).

## 4. Data model

| Entity | Grain | Key | Main use |
|---|---|---|---|
| `stations` | One current GBFS station/location | `station_id` (GBFS) | Name, location, capacity and `is_virtual_station` (currently always `false`, see section 2) |
| `station_status` | One station per collected snapshot | (`station_id`, `snapshot_ts`) | Available bikes, docks, station state, freshness and shortage flag |
| `trips` | One completed ride | `ride_id` | Trip start/end times, start/end station, rider type and duration |

How the joins work in the code:

- **`stations` ↔ `station_status`:** Spark broadcast-joins on GBFS `station_id` during streaming. In the final outputs, `station_status_missing_station_name` is 0, so every status record matched a metadata record.
- **`trips` ↔ stations:** Spark does not join trips to station metadata. `spark/transform_trip_history.py` only cleans trip rows and keeps the trip file's own `start_station_name`/`start_station_id` columns. Query 04 groups departures by `trips.start_station_id`. The join to GBFS happens in DuckDB, through a station-ID mapping table (below).
- **Why a mapping is needed:** trip-history station IDs look like `CHI01622`. GBFS `station_id` values are UUIDs or 19-digit numeric strings. A direct join matches 0 IDs. The trip-history ID corresponds to the GBFS `short_name` field instead.

#### Station-ID mapping: `trips.start_station_id` → GBFS `short_name` → GBFS `station_id`

1. `infra/stage_silver.sh` copies the latest GBFS station-information snapshot (`bronze/gbfs/station_information/latest.json`) to `local_data/station_information.json`.
2. `analysis/run_queries.py` reads that file and builds a DuckDB table `station_id_mapping(station_id PRIMARY KEY, trip_station_id UNIQUE)`. `trip_station_id` is the trimmed GBFS `short_name`. Stations with an empty `short_name` are skipped. The script fails if the mapping is empty or if any `short_name` is duplicated.
3. `sql/05_demand_vs_shortage.sql` uses `TRIM(trips.start_station_id)` = `station_id_mapping.trip_station_id`, then `station_id_mapping.station_id` = `station_status.station_id`, at Chicago local-hour grain.

Verified mapping coverage (final run):

| Check | Count |
|---|---|
| GBFS station records | 2,085 |
| GBFS records with a non-empty `short_name` (`metrics.json` → `station_id_mapping_count`) | 1,184 |
| Duplicate `short_name` values | 0 |
| Unique historical departure station IDs (`trips.start_station_id`, trimmed) | 1,987 |
| Direct ID matches (`start_station_id` = GBFS `station_id`) | 0 |
| Historical IDs matched through `short_name` | 1,164 |
| GBFS stations in Q5 (mapped, with history, with ≥ 10 valid snapshots in at least one station-hour; `metrics.json` → `q5_matched_stations`) | 1,156 |

**Unmapped stations are excluded, not given zero demand.** Q5 uses `INNER JOIN`s to the mapping table and to the set of stations that appear in trip history. A GBFS station with no `short_name`, or one whose `short_name` never appears in trip history, has *unknown* historical demand, not zero demand. Setting its departures to 0 would add false zero-demand points and bias the comparison. Inside a matched station, a local hour with no departures is a real observed zero (`LEFT JOIN` + `COALESCE(..., 0)`). Q5 results therefore describe only the 1,156 matched stations, not the whole network.

**Departures measure observed usage, not unmet demand.** A trip appears in history only if a bike was available. A station that is often empty may show *low* departures because riders could not start a trip there. Departures are also averaged over 366 local days (October 2025–September 2026), and trip volume is strongly seasonal (section 6L). An annual average can differ substantially from current December demand, which is when the status data was collected.

#### Operational scope: locations with a station code

The GBFS feed contains **2,085 locations**: **1,184** have a non-empty `short_name` (station code) and **901** do not. `analysis/run_queries.py` creates a DuckDB view `operational_status` that inner-joins `station_status` to `station_id_mapping`, so it contains only the 1,184 coded locations.

| Query | Scope |
|---|---|
| Q1 station ranking, Q2 shortage by hour, Q3 shortage episodes, Q5 demand vs. shortage, Q8 availability distribution | `operational_status` (coded locations only) |
| Q7 data quality | `station_status` (entire feed, all 2,085 locations) |
| Q4 trip demand, Q6 rider-type patterns | Trip history only; no GBFS scope applies |

The scope is applied **only at the DuckDB analysis layer**. Spark Structured Streaming and MongoDB keep their existing processing logic: Silver Parquet and `divvy.station_status` still contain all locations, with the same `is_valid_snapshot` and `shortage_flag` rules.

Q7 keeps the entire feed on purpose, so that data-quality problems in uncoded locations stay visible. Its `station_status_valid_physical` and `station_status_shortage` counts therefore describe the whole feed. `metrics.json` reports the operational counts separately (`operational_scope_*`, `operational_valid_snapshots`, `operational_shortage_snapshots`, `operational_shortage_rate`).

**Why coded locations are used as the operational scope.** This is an **evidence-based proxy, not a verified physical/virtual classification.** The feed has no `is_virtual_station` field (section 2), so the project cannot confirm which locations are docking stations. The evidence that uncoded locations are mostly not docking stations:

| Evidence (final window) | Coded (1,184) | Uncoded (901) |
|---|---|---|
| Name contains "Public Rack" | 0 | 868 |
| Capacity ≤ 2 | 0 | 653 |
| Capacity min / median / max | 4 / 15 / 72 | 1 / 2 / 120 |
| Status snapshots | 1,868,352 | 1,421,778 |
| Stale snapshots | 79,185 (≈ 4.24%) | 1,421,778 (all) |
| Valid snapshots | 1,787,782 | 0 |
| Shortage snapshots | 474,032 | 0 |

Sources: capacity and snapshot counts come from `outputs/eda_station_metadata.csv` and `outputs/eda_scope_comparison.csv` (written by `analysis/run_eda.py`). The "Public Rack" counts were computed directly from `local_data/station_information.json`; `run_eda.py` does not write them to an output file.

**Why the 0–2 bike threshold is misleading for small public racks.** The shortage rule is a fixed absolute threshold: 0, 1 or 2 bikes. A location with capacity 1 or 2 can never hold more than 2 bikes, so every valid snapshot there would count as a shortage, even when the rack is full. 653 of the 901 uncoded locations have capacity ≤ 2 (median 2, versus 15 for coded locations). If these locations reported fresh data and were included, they would fill the top of the Q1 ranking with 100% shortage rates and inflate the network-wide rate. Those rates would reflect rack size, not unmet need. Public racks are also likely non-dock locations, so their reported bike counts may not represent rentable inventory the same way a dock does.

Limitations of the proxy:

- Some uncoded locations may be real docking stations, and some coded locations may not be. 33 uncoded locations lack "Public Rack" in their name, and 248 have capacity above 2.
- In the final window every uncoded snapshot is stale, so the restriction removes no valid snapshots. Q1, Q2, Q3 and Q8 all filter on `is_valid_snapshot`, so they give the same results as an entire-feed run would. Q5 already required a `short_name` mapping. The restriction is a safeguard for later collection windows, where uncoded locations may report fresh data.
- If Divvy restores `is_virtual_station`, use that field instead of the proxy.

See [`docs/data_model.md`](docs/data_model.md) for field lists.

## 5. Tools and their roles

| Tool | Course tool? | Role in this project |
|---|---|---|
| Cloud Run + Cloud Scheduler | — | Invoke the collector every minute without keeping a laptop running. |
| Google Cloud Storage | — | Low-cost object storage for Bronze, Silver and the Spark streaming checkpoint. Holds the complete history. |
| **Spark** (Dataproc) | Yes | Structured Streaming incrementally reads new GBFS snapshot files and writes cleaned station snapshots to Silver and MongoDB. Spark batch distributes the 12-month trip transformation across a two-worker cluster. The GCS checkpoint enables stop/restart recovery (section 10). |
| Cloud NAT + reserved static IP | — | Gives the internal-IP Dataproc cluster one stable egress address that can be allowlisted in Atlas. |
| Secret Manager | — | Holds the Atlas writer URI (`divvy-mongodb-uri`). The streaming job reads it at runtime. |
| **MongoDB Atlas** | Yes | Document store for station metadata and recent status snapshots. A compound unique index prevents duplicate station/time records, and a 90-minute TTL index bounds the recent-status collection. Used for the MQL side of the SQL/MQL cross-check and for MCP queries. |
| **DuckDB** | Yes | Local SQL analytics directly over Parquet: the eight-query suite, EDA and all validation scripts. Column projection and partitions reduce unnecessary reads. |
| **Claude Code + MongoDB MCP** | Yes | Read-only interpretation of verified aggregate results, using the `divvy_ro` user and `--readOnly`. It cannot write to Atlas. Its numerical output was checked independently against Silver (section 9). |

## 6. Run the pipeline

The execution sequence is A → L below. Sections 9 and 10 describe the validation and recovery steps that were run after section H.

### Requirements

- An existing course GCP project with the required APIs already permitted and available credits/free-tier access.
- `gcloud` authenticated to that project (Cloud Shell was used for this project).
- A MongoDB Atlas **free M0** cluster with two database users:
  - a **writer** user for the Spark sink. Its URI is stored only in Secret Manager.
  - **`divvy_ro`**, a read-only user (`read` role on `divvy`), for the SQL/MQL cross-check and Claude MCP.
- Python 3.10+ and Node.js (for `npx mongodb-mcp-server`).

**Do not upgrade the GCP project to a billing account or create a paid resource.** If Cloud Run, Cloud Scheduler or Dataproc is not available under the course project/credits, stop and ask the instructor before proceeding. Dataproc is temporary. Stop it between sessions and delete it and the project-specific NAT resources after the final demo (section 16).

### A. Install dependencies

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

#### Local temporary storage: `local_data` symlink

The Cloud Shell home disk is about 5 GB, which is too small for staged Silver Parquet plus the environment. `local_data` in this repo is therefore a **temporary symlink** to `/tmp/divvy_project_data`. `/tmp` sits on the larger, ephemeral VM disk:

```bash
mkdir -p /tmp/divvy_project_data
ln -s /tmp/divvy_project_data local_data
```

Measured size of the final staged copy (`du -sb`): Silver trip Parquet 320,543,540 bytes (≈ 305.69 MiB) and Silver station-status Parquet 78,920,420 bytes (≈ 75.26 MiB), so plan for at least ≈ 400 MiB of free temporary space. The Bronze sample used by `validate_bronze_silver.py` (section 9) is small: three JSON snapshots.

`/tmp` is cleared when the Cloud Shell VM is recycled. If that happens, re-create the directory and re-run `bash infra/stage_silver.sh`, then repeat the committed-batch check (section 10). GCS remains the source of truth. The symlink and its contents are git-ignored. Remove the symlink (`rm local_data`) once local analysis is finished.

### B. Deploy the live collector

```bash
export REGION=us-central1
export BUCKET="qili2-scalable-data-2026-divvy-qi-20261205"
bash infra/deploy_collector.sh
gcloud scheduler jobs run divvy-poll --location "$REGION"
```

Check that new objects appear under `gs://$BUCKET/bronze/gbfs/station_status/`. Cloud Scheduler continues to call the collector once per minute.

### C. Download the 12-month trip history

```bash
python ingest/download_trip_history.py \
  --months 202510,202511,202512,202601,202602,202603,202604,202605,202606,202607,202608,202609 \
  --bucket "$BUCKET"
```

If a month is not available from the official S3 archive, remove only that month and rerun. The script writes one manifest per month plus `bronze/trips/ingest_summary.json`. The summary contains the actual total row count and file sizes (6,171,785 rows and 1,233,745,894 CSV bytes for this project).

### D. Configure Atlas securely

1. Create an Atlas free M0 cluster and a `divvy` database.
2. Create the writer user for the Spark sink and the separate read-only user `divvy_ro` (`read` role on `divvy`).
3. Do not put credentials in the repo. Atlas Network Access is configured in step E. It allows the static Cloud NAT IP for Dataproc and your current client IP for read-only verification and MCP.

### E. Create the Spark cluster, Cloud NAT and Atlas allowlist

The Dataproc cluster (`divvy-spark`, image 2.2-debian12, one master plus two `e2-standard-2` workers) uses **internal IP addresses only**. Nodes therefore cannot reach Atlas or PyPI directly. The project-specific egress setup is:

| Resource | Name |
|---|---|
| Reserved static external IP (regional) | `divvy-nat-ip` |
| Cloud Router | `divvy-nat-router` |
| Cloud NAT | `divvy-nat` (uses `divvy-nat-ip` as its only NAT IP) |

The commands below are the reference setup, in the `default` VPC network that `create_spark_cluster.sh` uses (`--network default`), in `us-central1`. The deployed NAT covers only the `default` subnet (`--nat-custom-subnet-ip-ranges=default`), not all subnets:

```bash
gcloud compute addresses create divvy-nat-ip --region "$REGION"
gcloud compute routers create divvy-nat-router --network default --region "$REGION"
gcloud compute routers nats create divvy-nat \
  --router divvy-nat-router --region "$REGION" \
  --nat-custom-subnet-ip-ranges=default \
  --nat-external-ip-pool divvy-nat-ip
```

Create the cluster:

```bash
bash infra/create_spark_cluster.sh
```

`infra/create_spark_cluster.sh` passes `--no-address` and `--network default`, so the nodes get internal IPs only. Dataproc requires Private Google Access on the subnet for internal-IP-only clusters. The script also creates the `divvy-spark` service account if needed and grants it project-level `roles/dataproc.worker`, `roles/storage.objectAdmin` and `roles/secretmanager.secretAccessor`. It grants the Dataproc service agent `roles/iam.serviceAccountUser` on that account.

**Dataproc staging and temporary buckets.** Dataproc uses a staging bucket (job files, driver output) and a temporary bucket (job history, ephemeral data). The script does not set `--bucket` or `--temp-bucket`, so Dataproc uses or creates its default buckets. Look up the actual names (read-only):

```bash
gcloud dataproc clusters describe divvy-spark --region "$REGION" \
  --format='value(config.configBucket,config.tempBucket)'
```

The `divvy-spark` service account must be able to read and write objects in both buckets, as well as in `$BUCKET`. In the checked-in script this comes from the project-level `roles/storage.objectAdmin` binding, which applies to every bucket in the project. **Documentation gap:** the repository does not record whether any additional bucket-level IAM bindings were applied to the staging or temporary buckets during deployment. If job submission fails with a storage permission error, check the IAM policy of those two buckets before changing anything.

**Atlas IP allowlisting.** Look up the reserved NAT address and add it to Atlas → Network Access as a single `/32` entry:

```bash
gcloud compute addresses describe divvy-nat-ip --region "$REGION" --format='value(address)'
```

All Dataproc nodes egress through this one static IP, so the allowlist entry survives cluster stop/start and re-creation. For local verification and MCP (sections I–J), also allow your current client IP. Cloud Shell's public IP can change between sessions, so update or remove that entry as needed. Do not use `0.0.0.0/0`.

**Python dependencies on the Dataproc master.** `infra/dataproc_init.sh` installs nothing. The streaming job also needs `pymongo`, `google-cloud-secret-manager` and `google-auth`. **After Cloud NAT was configured**, these were installed on the Dataproc master (`divvy-spark-m`) into the Python environment PySpark uses. The master has no external IP, so connect over IAP SSH and install into Dataproc's conda Python:

```bash
gcloud compute ssh divvy-spark-m --zone "$ZONE" --tunnel-through-iap
# on the master:
sudo /opt/conda/default/bin/python -m pip install \
  pymongo google-cloud-secret-manager google-auth
```

`$ZONE` is the cluster's zone (`gcloud dataproc clusters describe divvy-spark --region "$REGION" --format='value(config.gceClusterConfig.zoneUri)'`). In the streaming job, both Secret Manager access and the MongoDB writes (`foreachBatch` + `toLocalIterator`) run on the driver, which is why installing on the master is enough. These packages live on the master's boot disk. They survive `clusters stop/start` but must be reinstalled if the cluster is deleted and re-created.

**Writer credential in Secret Manager.** Store the Atlas *writer* URI in Secret Manager (secret `divvy-mongodb-uri`; the input is hidden and never written to the repo):

```bash
bash infra/create_mongo_secret.sh
```

The `divvy-spark` service account has `roles/secretmanager.secretAccessor`. The streaming job reads the latest secret version at startup. The read-only `divvy_ro` credential is **not** stored in Secret Manager. It is supplied locally only, through the `MONGODB_READONLY_URI` environment variable (sections I–J).

### F. Run Spark Structured Streaming

```bash
bash infra/run_stream.sh
```

The job reads new Bronze status files (`maxFilesPerTrigger=30`, 30-second trigger), joins the daily station metadata and writes Silver Parquet to `gs://$BUCKET/silver/station_status/batch_id=N/`. It upserts status documents from the last 90 minutes into Atlas. Its checkpoint is `gs://$BUCKET/checkpoints/station_status`. Atlas has a TTL index on `snapshot_ts` with `expireAfterSeconds=5400`. The job also writes only snapshots newer than 90 minutes. **MongoDB therefore holds at most about 90 minutes of status. GCS Silver holds the complete history.** Confirm job status and logs in Dataproc before continuing.

#### Stop and restart Dataproc without losing streaming progress

The streaming checkpoint is in GCS, not on the cluster, so the cluster can be stopped between sessions to save credits:

```bash
# 1. Stop the streaming job (find its ID first)
gcloud dataproc jobs list --cluster divvy-spark --region "$REGION" --state-filter active
gcloud dataproc jobs kill JOB_ID --region "$REGION"

# 2. Stop the cluster (VMs stop; disks and installed packages are kept)
gcloud dataproc clusters stop divvy-spark --region "$REGION"

# 3. Later: start it again and resubmit the same job
gcloud dataproc clusters start divvy-spark --region "$REGION"
bash infra/run_stream.sh
```

- **Do not delete or change `gs://$BUCKET/checkpoints/station_status`.** `run_stream.sh` reuses that path, so Spark resumes from the last committed batch instead of reprocessing all of Bronze.
- The collector keeps writing Bronze while the cluster is stopped. On restart, Spark catches up on the backlog, `maxFilesPerTrigger=30` at a time. Backlog snapshots go to Silver Parquet. Only snapshots newer than 90 minutes go to MongoDB, so Atlas will show a gap for the stopped period while GCS stays complete.
- Cloud NAT and `divvy-nat-ip` are unchanged, so the Atlas allowlist still works after restart.
- **Status:** this procedure was run and validated in this project (section 10).

### G. Transform historical trips with Spark

```bash
bash infra/run_trip_transform.sh
```

The batch job:

- reads the 12 monthly CSVs from Bronze;
- profiles raw missing values and outliers before cleaning;
- removes invalid and non-positive durations;
- deduplicates `ride_id`;
- flags trips longer than 24 hours;
- writes Silver Parquet partitioned by trip month, plus a raw quality summary.

It does not join trips to GBFS station metadata (see section 4).

Divvy trip CSV timestamps have no timezone offset. The job interprets them as America/Chicago local wall time, parses them in that timezone and stores timestamp instants in Parquet. DuckDB converts them to America/Chicago for local reporting. GBFS timestamps are UTC.

### H. Stage Silver and run DuckDB analysis

```bash
bash infra/stage_silver.sh      # copies Silver and the latest GBFS station_information.json from GCS into local_data/
# Before running analysis: confirm that every local batch_id directory is committed (section 10)
python analysis/run_queries.py  # SQL suite, metrics.json, charts
python analysis/run_eda.py      # EDA outputs (section 6L)
```

`local_data` may be a symbolic link to `/tmp/divvy_project_data` (section 6A). If Cloud Shell has recycled its VM, `/tmp` is empty: re-create the directory and the symlink, then re-run `stage_silver.sh`.

`stage_silver.sh` copies every `batch_id=N` directory it finds in GCS Silver. It does not check the streaming checkpoint, so a batch that Spark was still writing when you staged can be copied too. The committed-batch check in section 10 must be done after every staging and before `run_queries.py`.

`run_queries.py` builds `station_id_mapping` and the `operational_status` view (coded locations only, section 4) before running the SQL. The SQL suite creates eight result tables and four charts in `outputs/`:

- station ranking;
- local-hour shortage rates;
- shortage episodes using `LAG`;
- station-hour trip demand;
- a demand/shortage comparison at station-hour grain, joined through the `short_name` station-ID mapping (section 4);
- rider-type patterns;
- data-quality profiling (entire feed);
- availability distribution.

`python analysis/run_eda.py` writes the EDA outputs described in section 6L.

### I. Cross-check the key number with SQL and MQL

`analysis/verify_sql_mql.py` compares valid-snapshot and shortage-snapshot counts in DuckDB (staged Silver Parquet) with the same counts in MongoDB (MQL aggregation). Both use the **same fixed 60-minute window**. The window end comes from the required `CROSSCHECK_WINDOW_END` variable. Set it to **10 minutes before execution**, truncated to the minute, in UTC:

- The 10-minute lag lets the last Scheduler polls, Spark micro-batches (30-second trigger) and the Silver re-stage finish, so both stores hold the complete window.
- 60 + 10 = 70 minutes, which is inside the 90-minute MongoDB retention, so no documents in the window have expired yet.
- The script removes the timezone and compares against naive UTC timestamps, so the value **must** be UTC (`+00:00`).

Use only the read-only `divvy_ro` URI:

```bash
bash infra/stage_silver.sh   # re-stage so DuckDB has the latest Silver files
export CROSSCHECK_WINDOW_END="$(date -u -d '10 minutes ago' +%Y-%m-%dT%H:%M:00+00:00)"
read -r -s -p "Read-only Atlas URI (divvy_ro): " MONGODB_READONLY_URI
echo
export MONGODB_READONLY_URI
python analysis/verify_sql_mql.py
unset MONGODB_READONLY_URI CROSSCHECK_WINDOW_END
```

The script exits non-zero if the counts disagree. It writes `outputs/sql_mql_crosscheck.json` with the window start/end, both counts and `counts_match`. Results are in section 9. Because MongoDB keeps only 90 minutes, the cross-check can only be run on a recent window. It cannot be re-run later for the same window.

### J. Claude Code + MongoDB MCP

Follow [`mcp/README.md`](mcp/README.md). The project uses a **project-scoped** MCP server for Claude Code, defined in `.mcp.json` at the repo root:

- server name `divvy-mongodb`;
- the official `mongodb-mcp-server` with `--readOnly`;
- the connection string taken from the `MONGODB_READONLY_URI` environment variable.

No credentials are stored in the file. The archived Claude MCP analysis (`outputs/claude_mcp_analysis.md`, window 2026-12-06 08:26–08:41 UTC) filters on `is_valid_snapshot` over the entire feed. MongoDB has no `operational_status` view. Its numbers were independently checked against Silver with `analysis/validate_claude_mcp.py` (section 9). Project instructions are in [`CLAUDE.md`](CLAUDE.md), and the analysis skill is in [`.claude/skills/divvy-analysis/SKILL.md`](.claude/skills/divvy-analysis/SKILL.md). The same content is mirrored in `agent_instructions.md` and `skills.md`. These restrict Claude to verified outputs, require denominators and time windows, and prohibit causal claims or invented metrics.

### K. Collection coverage: Bronze recovery target vs. final Silver

Two different coverage figures exist. Do not mix them:

| Scope | Snapshots | Window (UTC) | Hours | Expected / observed minute slots | Minute coverage | Source |
|---|---|---|---|---|---|---|
| **Bronze recovery target** (fixed before the streaming restart) | 1,526 | 2026-12-06 04:58:05 – 2026-12-07 06:35:04 | 25.616 | 1,538 / 1,526 (12 missing, 0 duplicate) | ≈ 99.22% | `outputs/bronze_collection_coverage.json` |
| **Final Silver** (used by all outputs) | 1,578 | 2026-12-06 04:58:05 – 2026-12-07 07:27:01 | 26.482 | 1,590 / 1,578 | ≈ 99.25% | `outputs/final_data_integrity.json`, `outputs/eda_summary.json` |

The recovery target was the set of Bronze snapshots that existed before the streaming job was restarted. All 1,526 are in Silver. The final Silver window also contains 52 additional snapshots that the collector produced while recovery was running. Both scopes have the same two collection gaps longer than 120 seconds (maximum 750.51 s), which explain the 12 missing minute slots.

### L. Exploratory data analysis (`analysis/run_eda.py`)

`run_eda.py` reads the staged Silver Parquet and writes the outputs below. It asserts that the monthly, duration, report-age and scope tables each sum back to the full row counts. **All EDA consistency checks passed** (`eda_summary.json` → `eda_consistency_checks_passed: true`).

| Output | Contents |
|---|---|
| `outputs/eda_monthly_trip_volume.csv` / `.png` | Cleaned trips per trip month |
| `outputs/eda_trip_duration.csv` / `.png` | Trips per duration band (log-scale chart) |
| `outputs/eda_report_age.csv` / `.png` | Status snapshots per GBFS report-age band |
| `outputs/eda_station_metadata.csv` | Location count and capacity statistics, coded vs. uncoded |
| `outputs/eda_scope_comparison.csv` | Snapshots, stale, valid and shortage counts, coded vs. uncoded |
| `outputs/eda_summary.json` | Row/column counts, duration statistics, Silver snapshot coverage, consistency-check flag |

**Historical trip data** (`eda_summary.json`, `metrics.json`):

| Measure | Value |
|---|---|
| Raw trip records | 6,171,785 |
| Cleaned trip records | 6,171,721 |
| Cleaned trip columns | 16 |
| Median / mean duration | 9.22 / 15.20 min |
| P95 / P99 duration | 37.53 / 81.5 min |
| Trips longer than 24 hours | 5,342 |

**Seasonality.** Monthly volume is strongly seasonal. July 2026 (869,101 trips) had about 6.31 times the volume of January 2026 (137,782). The `2025-09` row contains only **71 boundary records**: rides that started on 2025-09-30, at the boundary of the October 2025–September 2026 download window (`trip_month` is derived from `started_at`). Do not treat it as a complete month.

**Station-status data quality (final window).**

| Measure | Coded stations | Uncoded locations | Entire feed |
|---|---|---|---|
| Status snapshots | 1,868,352 | 1,421,778 | 3,290,130 |
| Stale snapshots (report > 5 min old) | 79,185 (≈ 4.24%) | 1,421,778 (100%) | 1,500,963 |
| Valid snapshots | 1,787,782 | 0 | 1,787,782 |

Missing station IDs, missing station names, missing bike counts and negative bike counts are all 0 (`07_data_quality.csv`). In the report-age profile (`eda_report_age.csv`, entire feed), 54.35% of snapshots were reported 1–5 minutes earlier and 44.30% more than 60 minutes earlier. The old reports come almost entirely from the uncoded locations.

**How EDA informed the pipeline design:**

- **Missing station IDs → station mapping.** 1,289,476 cleaned trips (about 21%) have no `start_station_id`, and trip IDs never equal GBFS IDs directly. Q4 drops trips without a station ID. Q5 joins through the `short_name` mapping and excludes unmapped stations rather than giving them zero demand.
- **Deduplication and invalid durations.** The raw profile found 35 duplicate `ride_id`s and 29 non-positive durations. Spark removes them (64 rows in total, raw → cleaned). The final dataset has 0 duplicate `ride_id`s.
- **Extreme durations.** Trips over 24 hours (5,342 after cleaning) are flagged (`duration_outlier`) rather than deleted, so they stay visible in EDA and Q7.
- **Freshness filtering.** 1,500,963 of 3,290,130 snapshots (≈ 45.6%) are stale. Without the five-minute freshness rule, stale counts would be treated as current inventory.
- **Operational station scope.** `eda_station_metadata.csv` and `eda_scope_comparison.csv` show that uncoded locations are small (median capacity 2), are mostly named "Public Rack", and reported only stale data in this window. This supports restricting Q1, Q2, Q3, Q5 and Q8 to coded locations (section 4). The scope is based on `short_name`, not on a verified physical/virtual classification.
- **Seasonality → interpretation of Q5.** Annual departures are dominated by summer months, so Q5 compares a year-long usage average with a December status window and is labelled descriptive only.
- **Minimum sample size.** Q1 requires ≥ 10 valid snapshots per station, and Q5 requires ≥ 10 per station-hour.

## 7. Query suite

Scope labels: **[operational]** = `operational_status`, the 1,184 locations with a station code; **[entire feed]** = all 2,085 locations; **[trips]** = trip history only (section 4).

1. `01_station_shortage_rank.sql` **[operational]** — rank stations by shortage rate, with denominators. Requires ≥ 10 valid snapshots per station. Ranking is deterministic: shortage rate descending, then empty (0-bike) rate descending, then average available bikes ascending, then capacity descending, then `station_id` ascending. **Capacity is a heuristic tie-breaker**, not evidence of actual demand or of the best rebalancing priority.
2. `02_shortage_by_hour.sql` **[operational]** — compare shortage rates by Chicago local hour.
3. `03_shortage_episodes.sql` **[operational]** — use `LAG` to detect shortage episodes. One output row per station with at least one episode. An episode starts when a valid snapshot is in shortage and the previous valid snapshot was not, or when more than 2 minutes have passed since the previous valid snapshot.
4. `04_trip_demand_by_station_hour.sql` **[trips]** — average daily departures by trip-file `start_station_id` and hour.
5. `05_demand_vs_shortage.sql` **[operational]** — compare historical average daily departures with observed shortage at station-hour grain. Trip IDs are mapped to GBFS IDs through `short_name` (section 4); unmapped stations are excluded. Each station-hour requires **≥ 10 valid snapshots**, and Q5 outputs **unrounded** `shortage_rate` and `avg_daily_departures` (Q4 rounds its averages; Q5 does not).
6. `06_member_casual_patterns.sql` **[trips]** — rider-type patterns by weekday and hour.
7. `07_data_quality.sql` **[entire feed]** — missing values, invalid counts, stale reports and duration outliers. Its status counts cover all 2,085 locations.
8. `08_availability_distribution.sql` **[operational]** — distribution of available bikes across valid snapshots.

`analysis/verify_sql_mql.py` independently computes the cross-check using MongoDB aggregation (MQL).

## 8. Final findings

All status-based findings cover the final Silver window: **2026-12-06 04:58 UTC to 2026-12-07 07:27 UTC (26.48 hours, 1,578 snapshots)**, operational scope (1,184 coded stations). Sources: `outputs/metrics.json`, `outputs/run_summary.json` and the query CSVs.

### Network-wide shortage

- **1,787,782 valid operational snapshots**, of which **474,032** had 0–2 bikes: shortage rate **≈ 26.52%** (474,032 / 1,787,782).
- Availability distribution (Q8, same denominator): 0 bikes 5.03%, 1–2 bikes 21.48%, 3–5 bikes 39.78%, 6–10 bikes 25.95%, 11+ bikes 7.76%.
- Because every uncoded snapshot was stale, the entire-feed Q7 counts (`station_status_valid_physical`, `station_status_shortage`) equal the operational counts in this window. That equality is specific to this window.

### Station ranking (Q1)

- **1,176 stations** met the ≥ 10 valid snapshots rule (minimum 199 valid snapshots per ranked station).
- **156 stations are tied at a 100% shortage rate**: every valid snapshot had 0–2 bikes. Among them, **7 stations had 0 bikes in every valid snapshot** (100% empty rate): Western Ave & 79th St, Pulaski Rd & 54th St, Humboldt Park Fieldhouse, Pulaski Rd & Ann Lurie Pl, Richmond St & Bloomingdale Ave, Sacramento Ave & 51st St, and Tripp Ave & 15th St. Tripp Ave & 15th St has only 630 valid snapshots, fewer than the others.
- **Western Ave & 79th St is listed first, but it is not uniquely worst.** It ties with Pulaski Rd & 54th St and Humboldt Park Fieldhouse on shortage rate (1.0), empty rate (1.0), average bikes (0.0) and capacity (15). Its first position comes only from the final `station_id` tie-breaker. `metrics.json` → `top_shortage_station` reports the first row of this ordering, not a unique maximum.
- Below the 7 always-empty stations, the remaining 149 stations at 100% shortage are ordered by empty rate, then average bikes. Use the whole tied group, not a single "top" station, as the priority list.
- At the other end, 685 of the 1,176 ranked stations (≈ 58%) had no shortage snapshots in the window. 313 stations had a shortage rate of 50% or more.
- A station that is empty for 26 hours may be persistently empty or may have an operational or reporting condition that GBFS does not show. The ranking cannot distinguish these, so field confirmation is needed before acting on it.

### Shortage by local hour (Q2)

- All **24 Chicago local hours** are represented. Hourly shortage rates range from **25.38% (22:00)** to **28.01% (12:00, 19,187 / 68,508 valid snapshots)**.
- The spread is small (about 2.6 percentage points), and each hour from 02:00 to 22:00 comes from a single day (mostly Sunday, December 6, 2026). Hours 23, 0 and 1 have more snapshots because the 26.48-hour window covers them on two nights. **The 12 PM peak is a single-day observation. It is not a recurring daily pattern**, and it says nothing about weekdays or other seasons.

### Shortage episodes (Q3)

- Q3 returns **491 rows: one per station with at least one shortage episode.** Together they contain **5,774 episodes** (sum of `shortage_episodes`). The 491 figure is a station count, not an episode count.
- The most fragmented station is Elston Ave & Cortland St (200 episodes, 1,220 shortage snapshots), which means its inventory repeatedly crossed the 0–2 threshold. Episode counts are also split by collection gaps and stale reports longer than 2 minutes, so they are not exact counts of distinct real-world events.

### Demand vs. shortage (Q5)

- **27,400 station-hour records** from **1,156 matched stations** (25,060 with positive historical departures, 2,340 with zero). Every record has ≥ 10 valid snapshots.
- Pearson correlation between historical average daily departures and observed shortage rate: **r ≈ −0.02337** (`metrics.json` → `q5_pearson_correlation`).
- This is a **descriptive** result. It compares a year of observed departures with about one day of December status. **Departures are observed usage, not unmet demand:** an empty station can suppress departures. A near-zero linear correlation does **not** show that demand never affects shortage. The relationship may be non-linear, may depend on time lags or season, or may be masked by the mismatch between the two periods.

### Rider-type patterns (Q6, trip history only)

- Member departures peak at weekday commute hours (largest cell: Tuesday 17:00, 81,604 member trips). Casual departures peak on weekend afternoons (Saturday 15:00, 40,280). These are annual totals for October 2025–September 2026, not December patterns.

### What the findings support

- A **heuristic** short list for rebalancing review: the stations tied at the top of Q1, read with their denominators.
- They do **not** support causal claims, recurring hourly patterns, or a validated rebalancing policy. None of the recommendations has been tested in real operations.

## 9. Validation

Each layer checks a different thing. The SQL/MQL and Claude MCP checks use the **original validity scope** (`is_valid_snapshot` over the entire feed) and short, early windows. They are not checks of the operational-scope results in section 8.

| Layer | Script | Evidence file | Scope / window | Result |
|---|---|---|---|---|
| SQL vs. MQL | `analysis/verify_sql_mql.py` | `outputs/sql_mql_crosscheck.json` | Original validity scope; 2026-12-06 07:25–08:25 UTC | DuckDB and MongoDB both returned 68,008 valid and 18,193 shortage snapshots (rate 0.26751). `counts_match: true`, rate difference 0.0. |
| Claude MCP output | `analysis/validate_claude_mcp.py` | `outputs/claude_mcp_validation.json` | Original validity scope; 2026-12-06 08:26:01.258–08:41:01.258 UTC (inclusive, millisecond precision to match BSON) | Recomputed from archived Silver Parquet in DuckDB. **11/11 checks passed**: 18,055 valid, 4,816 shortage (26.67%), 1,157 stations, 16 snapshot batches, 1,148 eligible, 300 always short, 10 partially short, 838 never short, 62 always empty, and the same top-5 ranking. |
| Bronze vs. Silver | `analysis/validate_bronze_silver.py [BRONZE_DIR]` | `outputs/bronze_silver_validation.json` | Original Spark validity rules; 3 sampled Bronze snapshots (2026-12-06 04:58, 06:59, 08:50 UTC) | **6,255 Bronze rows vs. 6,255 Silver rows**: 0 duplicate, 0 missing, 0 extra and 0 mismatched station rows. Stale, valid and shortage counts match in every snapshot. `all_checks_passed: true`. |
| Final dataset integrity | Not a checked-in script (see below) | `outputs/final_data_integrity.json` | Final Silver + trips | 3,290,130 status rows; 2,085 stations; 1,578 snapshots, each with exactly 2,085 rows; 0 duplicate status rows; 6,171,721 trips with 0 duplicate `ride_id`s; 1,526/1,526 recovery target snapshots matched, 0 missing, 52 additional; row count matches the recovery total. `all_checks_passed: true`. |
| EDA consistency | `analysis/run_eda.py` | `outputs/eda_summary.json` | Final Silver + trips | Monthly, duration, report-age and scope tables each sum to the full row counts. `eda_consistency_checks_passed: true`. |

Notes:

- `validate_bronze_silver.py` reads Bronze JSON files from a local directory (default `/tmp/divvy_bronze_validation`). The repository does not record how those three files were copied from GCS. The three sampled snapshots all come from the pre-recovery batches (0–34). Recovery batches were checked by the integrity checks (counts, duplicates, target matching), not by a field-level Bronze comparison.
- `final_data_integrity.json`, `streaming_recovery_metrics.json`, `bronze_collection_coverage.json` and `analysis_runtime.json` were produced by commands run outside the checked-in scripts. They are recorded evidence. Re-creating them requires repeating those checks by hand.
- **AI numerical results were independently checked** (Claude MCP layer above). The interpretation and the operational recommendations remain heuristic and were not validated through real-world deployment.

## 10. Checkpoint recovery

The streaming job was stopped and later restarted from the same GCS checkpoint (section 6F). Evidence: `outputs/streaming_recovery_metrics.json` (job `e50f9132e65343f8a99b52800895325e`) and `outputs/final_data_integrity.json`.

| Item | Value |
|---|---|
| Last committed batch before restart | 34 (batches 0–34 = 462,870 Silver rows, 222 snapshots) |
| First recovery batch | 35 |
| Final committed batch | 90 |
| Committed recovery batches | 56 (35–90) |
| Additional Silver rows written by recovery | 2,827,260 |
| Total Silver rows after recovery | 3,290,130 (462,870 + 2,827,260), matching `final_data_integrity.json` |
| Committed batches in the final dataset | 91 (0–90), all complete |

- **Catch-up.** Batches 35–77 and 79 each processed the 30-file maximum (62,550 rows = 30 snapshots × 2,085). Batch 78 processed 21 snapshots and batch 80 processed 5. Batches 81–90 each processed 1 snapshot, the rate at which the collector writes them. That is the evidence that recovery caught up with live ingestion.
- **Batch 91** was not committed when the final dataset was staged. Its output was **excluded from the local analytical copy only**. No cloud data or checkpoint files were deleted.
- The per-batch "estimated snapshots" in the metrics file are rows ÷ 2,085. The exact snapshot count comes from `final_data_integrity.json`.

**Local staging and checkpoint validation procedure.** A Spark micro-batch counts as complete only when the checkpoint has a commit record for its batch ID (`gs://$BUCKET/checkpoints/station_status/commits/N`). `foreachBatch` writes Silver to `silver/station_status/batch_id=N/` *before* the commit is recorded. An in-progress or failed batch can therefore leave a `batch_id=N` directory in GCS without a commit. `stage_silver.sh` copies every `batch_id=N` directory and does not check this. The procedure used for the final dataset, which must be repeated after every staging:

1. Stage Silver with `bash infra/stage_silver.sh`.
2. List the committed batch IDs in the checkpoint's `commits/` directory (read-only), and the `batch_id=N` directories in `local_data/silver/station_status/`.
3. Remove from the **local copy only** any `batch_id=N` directory that has no commit record. Never delete or edit anything under `gs://$BUCKET/silver/` or `gs://$BUCKET/checkpoints/`. Spark rewrites an uncommitted batch to the same deterministic path when it retries.
4. Run the integrity checks: every snapshot has 2,085 rows, there are no duplicate `(station_id, snapshot_ts)` rows, the total row count equals the committed-batch row total, and every recovery target snapshot is present.
5. Only then run `run_queries.py` and `run_eda.py`.

The final local copy contains exactly the 91 committed batch directories (`batch_id=0` … `batch_id=90`). No checked-in script automates steps 2–4.

## 11. Performance

**Measured** (single runs; the hardware of the analysis environment is not recorded in the output files):

| Measure | Value | Source |
|---|---|---|
| First recovery batch (35) | 62,550 rows in a 47.402 s trigger | `streaming_recovery_metrics.json` |
| First recovery batch throughput | ≈ 1,320 rows/s (1,319.56) | `streaming_recovery_metrics.json` |
| Eight DuckDB queries + CSV, metrics and chart output (`run_queries.py`) | 18.145 s wall-clock | `analysis_runtime.json` |
| EDA + figures (`run_eda.py`) | 6.138 s wall-clock | `analysis_runtime.json` |
| Total local analysis | 24.283 s wall-clock over 6,171,721 trips and 3,290,130 status rows | `analysis_runtime.json` |
| Raw historical trip CSV | 1,233,745,894 bytes (ZIP: 236,705,265 bytes) | `metrics.json` (ingestion manifest) |
| Silver historical trip Parquet | 320,543,540 bytes ≈ 305.69 MiB, about 3.85 × smaller than the CSV | `du -sb` on the staged local copy |
| Silver station-status Parquet | 78,920,420 bytes ≈ 75.26 MiB | `du -sb` on the staged local copy |

The 1,320 rows/s figure applies **only to batch 35**. It is not the sustained average throughput of the streaming job. The metrics file records the duration of that batch only. Batch 35 also took longer than the 30-second trigger interval, so during catch-up each batch started as soon as the previous one ended.

**Estimates** (not measured): about 3 million station snapshots per day at one poll per minute (2,085 × 1,440).

## 12. Business rules and quality checks

- Physical stations only. **Limitation:** the current GBFS metadata has no `is_virtual_station`, so the code treats every station as physical (section 2). Virtual stations cannot be identified directly.
- Operational analyses (Q1, Q2, Q3, Q5, Q8) are restricted to the 1,184 locations with a station code. This is an evidence-based proxy, not a verified physical/virtual classification (section 4). Q7 keeps the entire feed for data-quality analysis.
- A valid status requires an installed, renting station (physical per the rule above), a non-null, non-negative bike count, and a report no more than five minutes old.
- Low availability means 0–2 bikes inclusive.
- Station rankings (Q1) require at least 10 valid snapshots per station; Q5 requires at least 10 per station-hour. Every rate is shown with its denominator.
- Trip durations <=0 are excluded. Durations >24 hours are flagged and remain visible in EDA.
- Trip timestamps and GBFS timestamps are stored as UTC. Local-hour reporting converts them to America/Chicago.
- MongoDB status documents expire after **90 minutes**. The full history remains in GCS Silver Parquet.
- Trip departures can be compared with GBFS shortage only through the `short_name` mapping (section 4). Direct ID matches are 0, so unmapped stations are excluded from Q5.

## 13. Reproducibility

- Spark reads the monthly trip files as distributed partitions across two workers and incrementally processes new status snapshots. This avoids repeatedly loading the growing trip and time-series history into one machine.
- Parquet is partitioned by event date/trip month. DuckDB reads Parquet directly and projects only the fields each query needs.
- MongoDB has a unique `(station_id, snapshot_ts)` index and a 90-minute TTL index on `snapshot_ts` (`expireAfterSeconds=5400`). **GCS Silver Parquet keeps the complete status history**, so any historical analysis must use Silver, not MongoDB. An MCP answer covers only the window still in MongoDB.
- Spark checkpoints are stored in GCS (`checkpoints/station_status`), which is why the cluster can be stopped and restarted without reprocessing (sections 6F and 10). Each micro-batch writes to a deterministic batch path. MongoDB uses an upsert on the station/time key.
- Only committed batches enter the analytical dataset (section 10).
- `outputs/` is generated from actual Silver data. No final result is hard-coded into the code. `analysis/run_eda.py` asserts that its scope-comparison snapshot total equals the full status row count (3,290,130 in the final run), so no snapshot is lost when splitting coded and uncoded locations.
- Execution sequence to reproduce the outputs from existing GCS data: section 6H (stage, committed-batch check, `run_queries.py`, `run_eda.py`), then `validate_claude_mcp.py` and `validate_bronze_silver.py` (section 9). `verify_sql_mql.py` requires a recent window that is still in MongoDB.

## 14. Known analytical limitations

- **Short observation window.** About 26.48 hours, mostly one Sunday in December. No weekday, multi-week or seasonal status pattern can be inferred. The hourly peak is a single-day observation.
- **Ties in Q1.** 156 stations share a 100% shortage rate. Order within ties depends on tie-breakers (capacity, `station_id`) that are not evidence of priority.
- **Departures are observed usage, not unmet demand.** Empty stations can suppress departures, and annual averages differ from December demand. The near-zero Q5 correlation does not show that demand has no effect.
- **No causal inference.** Joining departures and shortage describes association only.
- **Operational scope is a proxy** based on `short_name`, not a verified physical/virtual classification. `is_virtual_station` is absent from the feed.
- **Absolute 0–2 threshold.** Not comparable across stations of very different capacity. Small racks (capacity ≤ 2) are always "short" by construction.
- **Stale reports** are excluded, so stations that stop reporting drop out of the denominator instead of being counted as short.
- **Validation scope.** SQL/MQL and Claude MCP checks cover short, early windows in the original validity scope. The Bronze/Silver field-level check sampled 3 pre-recovery snapshots. Recommendations were not validated in real operations.
- **Manual evidence files.** The integrity, recovery, Bronze-coverage and runtime JSON files were produced outside the checked-in scripts.

## 15. Final presentation and submission

- Build the final deck and notes: `python presentation/build_deck.py`.
- Record an approximately 10-minute presentation (under 15 minutes). Show:
  - the slides;
  - the live collector and GCS objects;
  - the saved Spark streaming recovery evidence (the cluster is stopped);
  - a DuckDB query on the frozen committed Silver data;
  - the saved SQL/MQL cross-check and independent MCP validation;
  - a live read-only MCP metadata query (recent status may have expired under TTL);
  - a short repo walkthrough.
- Submit the GitHub repository link, a ZIP of code/SQL/slides/materials (no raw data), and the MP4/Zoom recording.

See [`docs/recording_checklist.md`](docs/recording_checklist.md) and [`presentation/speaker_script.md`](presentation/speaker_script.md) for the demo sequence. Never show or commit keys, passwords, tokens or connection strings.

## 16. Resource shutdown and cleanup

**Current state (2026-12-07):** the Dataproc cluster `divvy-spark` is **stopped**, not deleted. GCS data (Bronze, Silver, checkpoint) and the Atlas cluster are retained.

**Between sessions** (keeps the cluster, disks, installed packages and checkpoint): kill the streaming job and stop the cluster, as in section 6F.

**After the final demo**, delete the project's compute and network resources:

```bash
bash infra/cleanup.sh
```

`cleanup.sh` deletes, in order: the Scheduler job `divvy-poll`, the Cloud Run service `divvy-collector`, the Dataproc cluster `divvy-spark`, and then the project-specific network resources (`divvy-nat`, `divvy-nat-router`, `divvy-nat-ip`). It preserves the GCS bucket and Atlas. To delete the GCS bucket too, set `DELETE_DATA=1` explicitly. A reserved static IP keeps incurring a charge while it exists.

The three network deletions in `cleanup.sh` do not ignore errors, so the script stops if one of them fails (for example, if a resource was already deleted). In that case, delete whichever network resources remain, in this order:

```bash
gcloud compute routers nats delete divvy-nat --router divvy-nat-router --region "$REGION" --quiet
gcloud compute routers delete divvy-nat-router --region "$REGION" --quiet
gcloud compute addresses delete divvy-nat-ip --region "$REGION" --quiet
```

Then remove the `divvy-nat-ip` address and any temporary client-IP entries from Atlas Network Access. Remove the local `local_data` symlink and `/tmp/divvy_project_data`. Delete only the resources named above. Do not delete other resources in the course project.
