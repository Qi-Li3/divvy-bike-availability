# Post-submission follow-up: instructor feedback

This document describes a **supplemental** analysis added after the final project was submitted. The submitted project includes the presentation, recorded live demos, Q1–Q8 SQL, `outputs/*.csv`, `outputs/metrics.json` and the validation files. All of that is **unchanged**, and the recorded presentation describes only the original submitted analysis. Every number below comes from the files in [`outputs/feedback_revision/`](../outputs/feedback_revision/), produced by the scripts listed in [Reproducibility](#reproducibility).

The instructor's informational draft feedback suggested:

1. Extend the station-status observation window and investigate whether station rankings are stable across days.
2. Use a capacity-relative shortage definition or exclude tiny racks.
3. Add a geographic map of the stations that run short most often.

| Suggestion | What was done | Resolved? |
|---|---|---|
| 1. Longer window and ranking stability | Processed the 239 archived Bronze snapshots that were never committed to Silver. Compared a matched two-hour late-evening interval on two different days. | **Partly.** The data grows from 1,578 to 1,817 snapshots, but it is still two separate windows (about 1.2 days of observed snapshots), not a week of continuous monitoring. |
| 2. Capacity-relative shortage | Primary rule: bikes ≤ 10% of capacity. Sensitivity rules: 15% and 20%. Racks with capacity ≤ 2 are explicitly excluded. | Yes, as a heuristic definition. |
| 3. Geographic map | Static PNG on a real basemap, an interactive Leaflet HTML map, and the map data CSV. | Yes. |

---

## 1. Data: original vs extended observation windows

| | Original submission | Extended (this follow-up) |
|---|---|---|
| Snapshots | 1,578 (committed Spark batches 0–90) | **1,817** = 1,578 Silver + **239** supplemental |
| Station-status records | 3,290,130 | **3,788,607** = 3,290,130 + **498,477** |
| Chicago local time | Dec 5 22:58 → Dec 7 01:27 | **Window A:** Dec 5 22:58 → Dec 7 02:44 (1,655 snapshots, 27.8 h span)<br>**Window B:** Dec 8 22:32 → Dec 9 01:12 (162 snapshots, 2.7 h span) |
| Gaps | Two gaps > 120 s (750 s and 120.5 s) | The same two gaps inside Window A, plus a **43.8-hour collection interruption** between the windows |
| Station metadata | Dec 7 archive (identical content to Dec 6) | Dec 6 / Dec 7 for Window A; Dec 9 for Window B |

Sources: `extended_data_integrity.json`, `collection_coverage_by_day.csv`, `collection_gaps.csv`, `supplemental_processing_manifest.json`.

![Collection coverage](../outputs/feedback_revision/collection_coverage.png)

**This is not 74 hours of monitoring.** Window A is about 27.8 hours, and most of it is Sunday, Dec 6. Window B is 2.7 hours of a Tuesday night into Wednesday. No data exists between them.

### How the 239 supplemental snapshots were processed

`analysis/prepare_feedback_status.py` performs a **local, lightweight DuckDB transformation**. It is not a new Dataproc or Spark Structured Streaming run. The Cloud Run collector, Spark job, Dataproc, Cloud Scheduler and MongoDB were not restarted or modified, and no GCS object was written or deleted.

1. It lists all 1,817 Bronze `station_status` objects (read-only) and parses the exact collection timestamp from each object name.
2. It compares those timestamps with the distinct `snapshot_ts` values in committed Silver. Result: 1,578 objects are already in Silver, 239 are not, and no Silver timestamp lacks a Bronze object.
3. It downloads **only the 239 missing objects** (193.6 MB) to `/tmp/divvy_feedback/` and checks each against its GCS MD5 hash. It verifies that each envelope's `collected_at` equals the timestamp in the object name (0 mismatches).
4. It applies [`sql/feedback/00_transform_supplemental_status.sql`](../sql/feedback/00_transform_supplemental_status.sql), a line-by-line DuckDB re-implementation of the cleaning and validity rules in `spark/stream_station_status.py`:
   - bike-count fallback,
   - `is_physical` fallback,
   - `report_age_seconds`,
   - stale reports (> 300 s or < −60 s),
   - `is_valid_snapshot`,
   - the original fixed `shortage_flag`,
   - de-duplication on `(station_id, snapshot_ts)`.

   Each snapshot uses the **latest archived metadata collected at or before it**: Dec 7 metadata for the 77 Window A snapshots, Dec 9 metadata for the 162 Window B snapshots. The Dec 9 station list is never applied to Dec 6–7.
5. **Fidelity check.** The same transform was run on 4 Bronze files that Spark had already processed (first, middle and last of Silver). It reproduced all **8,340** Silver rows exactly, across all 19 columns, with 0 differences in either direction (`EXCEPT ALL`).
6. It writes the supplemental Parquet to `/tmp/divvy_feedback/supplemental_status/`. That location is outside Git and outside the Silver directory; `*.parquet` is also git-ignored. Silver and the supplement are combined **only through a DuckDB view** (`sql/feedback/01_status_views.sql`).

Integrity of the combined data:
- 1,817 unique snapshots.
- 0 duplicate `(station_id, snapshot_ts)` pairs, checked in DuckDB and in pandas.
- Metadata match rate 100% in both windows.
- Exactly 2,085 rows per snapshot in Window A and 2,086 in Window B.
- No missing or non-positive capacities.
- Coded locations were installed 100% of the time, renting 97.9% (A) / 98.3% (B), and stale 4.3% (A) / 3.4% (B).

---

## 2. Capacity-relative shortage (original 1,578-snapshot data)

**Definitions.** All four rules use the **same eligible observations**. An observation is eligible when it is a valid Spark snapshot (installed, renting, fresh, non-negative count), at a coded operational location (non-empty GBFS `short_name` in the Dec 7 archive), with capacity > 2.

| Rule | Condition |
|---|---|
| Fixed (original) | `bikes_available <= 2` |
| **Relative 10% (primary)** | `bikes_available * 100 <= capacity * 10` |
| Relative 15% (sensitivity) | `bikes_available * 100 <= capacity * 15` |
| Relative 20% (sensitivity) | `bikes_available * 100 <= capacity * 20` |

The 10% / 15% / 20% thresholds are **heuristic operational choices**, not empirically optimized decision rules.

**Tiny racks.** The original submission already excluded tiny uncoded racks: its operational scope keeps only coded GBFS locations. In the Dec 7 metadata, 653 of the 901 uncoded locations have capacity ≤ 2, and no coded location does (minimum capacity is 4). The explicit `capacity > 2` filter therefore removes no additional observations here; it is kept as a guard. The capacity-relative rule further improves comparability across station sizes. A 2-bike threshold means "one-sixth full" at a 12-dock station but "nearly empty" at a 40-dock station.

| Rule | Eligible obs | Shortage obs | Shortage rate | Stations short in 100% of obs (of 1,176) | Top-20 overlap with fixed |
|---|---:|---:|---:|---:|---:|
| Fixed ≤ 2 | 1,787,782 | 474,032 | 26.5% | 156 | 20/20 |
| **Relative 10%** | 1,787,782 | **253,774** | **14.2%** | **55** | **16/20** |
| Relative 15% | 1,787,782 | 427,174 | 23.9% | 120 | 20/20 |
| Relative 20% | 1,787,782 | 614,878 | 34.4% | 222 | 18/20 |

Window: 2026-12-05 22:58 → 2026-12-07 01:27 Chicago; 1,578 snapshots. Source: `shortage_threshold_comparison.csv`, `capacity_relative_station_ranking.csv`.

- **The lower 10% rate reflects the changed definition, not an improvement in bike availability.** The observations are identical. Only the rule for calling an observation a "shortage" changed.
- Counts rise monotonically from 10% → 15% → 20%, both overall and for every station.
- The fixed-rule ranking reproduces the original Q1 order exactly (all 1,176 stations), and the fixed hourly counts reproduce Q2 exactly.
- Ranking rule: ≥ 10 eligible observations per station, then the original tie-break order (rate ↓, empty rate ↓, average bikes ↑, capacity ↓ nulls last, `station_id` ↑).
- **Ties.** 55 stations are short in 100% of observations under the 10% rule, so the "Top 20" is a tie-broken subset of a 55-station tie group. Several stations have far fewer observations than the window allows; for example, Tripp Ave & 15th St has 630.

![Threshold comparison](../outputs/feedback_revision/shortage_threshold_comparison.png)
![Top 20 capacity-relative](../outputs/feedback_revision/capacity_relative_top20.png)

---

## 3. Multi-window comparison and ranking stability (10% rule)

### A. Full-window descriptive comparison

| Window | Snapshots | Span | Local hours of day covered | Stations (≥ 10 obs) | Eligible obs | Relative shortage obs | Relative rate | Empty rate |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| A (Dec 5 22:58 → Dec 7 02:44) | 1,655 | 27.8 h | 24 | 1,176 | 1,874,475 | 264,668 | 14.1% | 5.0% |
| B (Dec 8 22:32 → Dec 9 01:12) | 162 | 2.7 h | 4 (22, 23, 0, 1) | 1,167 | 184,930 | 25,529 | 13.8% | 5.4% |

Source: `window_shortage_comparison.csv`; station rankings per window are in `window_station_ranking.csv`.

The two windows differ greatly in length and in time-of-day coverage. The difference between their overall rates **must not** be read as a weekday-versus-weekend effect.

### B. Matched-time stability

**Intervals (Chicago local time, end exclusive):**
- A: Sat Dec 5 23:00 → Sun Dec 6 01:00
- B: Tue Dec 8 23:00 → Wed Dec 9 01:00

Both intervals cover the same two local hours.

**Grid.** Each snapshot maps to a local (hour, minute) slot, with at most one collected snapshot per slot per window (the earliest is kept; no slot had two). Window A observed 110 of the 120 slots (the 750-second collection gap at 22:58–23:10 removes 23:00–23:09); Window B observed all 120. The **110 common slots** are the identical observation opportunities used for both windows (`matched_time_snapshots.csv`).

**Stations.** A station is compared when it is:
- present in both windows,
- coded in both windows' metadata,
- capacity > 2, with identical capacity in both windows,
- observed (eligible) in **≥ 80% of the 110 common slots in each window**.

Of the 2,087 station IDs seen, **1,089 are eligible**. Exclusions: 901 not coded, 92 below the coverage threshold, 3 not present in both windows, 2 with a capacity change.

| Metric (n = 1,089 stations) | Value |
|---|---|
| Pooled relative rate, A vs B | 14.9% (17,711 / 118,572) vs 14.3% (17,003 / 118,630) |
| Spearman ρ (average ranks for ties) | **0.386** (p ≈ 6 × 10⁻⁴⁰) |
| Spearman ρ excluding the 806 stations at 0% in both windows (n = 283) | **−0.276** |
| Top-10 overlap | 1/10 |
| Top-20 overlap / Jaccard | 3/20 / 0.081 |
| Stations at 100% in A / in B / in both | 125 / 138 / **58** (Jaccard 0.28; 46% of A's 100% group is also 100% in B) |
| Stations ≥ 50% in both windows ("consistently high") | 73 |
| Station-level change (B − A) | mean −0.6 pp, median 0, mean absolute 15.7 pp; 169 stations changed by ≥ 50 pp |

Sources: `station_shortage_stability.csv` (one row per station, with `exclusion_reason`, both rates, ranks, change and the flags `top20_both_windows` and `rate_ge_50pct_both_windows`) and `station_stability_summary.json`.

![Stability](../outputs/feedback_revision/station_shortage_stability.png)

**Interpretation.**
- **Top-K overlap is not meaningful here.** The deterministic Top-10/Top-20 cut falls inside groups of 125 (A) and 138 (B) stations tied at 100%. Which tied stations enter the Top-20 is decided by the secondary tie-breaks (empty rate, average bikes, capacity, `station_id`), so 3/20 understates agreement.
- **The tie-aware view is more informative.** 58 stations were short in every matched observation of both windows, and 73 were short at least half the time in both. These are the most defensible "persistently short" candidates in this data.
- **The overall ρ = 0.386 is driven by two groups.** 806 stations were never short in either window, and a stable core was always short. Among the 283 stations short at least once, rankings are **not** stable (ρ = −0.276); many were short in one evening and not the other.
- **These are two single late-evening intervals**: a Saturday night and a Tuesday night. They **cannot establish a recurring weekly, weekday or weekend pattern**, and a two-hour rate per station rests on about 110 observations.

---

## 4. Hourly shortage: fixed vs 10% rule

Source: `hourly_shortage_comparison.csv`. Every row gives eligible observations, shortage observations, rate, number of observed local dates, unique sampled minutes and snapshots for one combination of dataset (original Silver / extended A+B / Window A / Window B), rule and local hour. Hourly sums reconcile exactly with the overall totals.

| Dataset | Rule | Overall rate | Highest observed hour | Lowest observed hour |
|---|---|---:|---|---|
| Original Silver | Fixed ≤ 2 | 26.5% | 12:00 (28.0%) | 22:00 (25.4%) |
| Original Silver | Relative 10% | 14.2% | 08:00 (15.5%) | 22:00 (12.6%) |
| Extended A + B | Relative 10% | 14.1% | 08:00 (15.5%) | 21:00 (12.9%) |
| Window B only | Relative 10% | 13.8% | 23:00 (13.9%) | 22:00 (13.7%) — only hours 22, 23, 0, 1 observed |

- **Coverage is very limited.** Most hours are observed on **one local date**, and no hour on more than three. Window B adds data only for 22:00–01:59. The extended hourly profile is therefore almost identical to Window A.
- **Peak hours.** The fixed rule's peak hour (12:00) and the relative rule's peak hour (08:00) differ, but the hourly curves are flat (range about 3 pp).
- An observed peak hour is **not** evidence of the usual peak hour across weeks.

![Hourly](../outputs/feedback_revision/hourly_shortage_comparison.png)

---

## 5. Historical weekday/weekend and winter demand (trip history)

**Data.** The 6,171,721 cleaned trips, restricted to complete Chicago local calendar months: **2025-10-01 → 2026-09-30**, 6,171,650 trips. 71 trips on the local boundary date 2025-09-30 are excluded. Local time uses the project convention `timezone('America/Chicago', started_at AT TIME ZONE 'UTC')`.

**Normalization.** Averages divide by the number of **calendar days** of each day type (Mon–Fri vs Sat–Sun; public holidays are not separated). Raw weekday totals are never compared with raw weekend totals. The City of Chicago historical station-status API was not used.

| Period | Day type | Calendar days | Departures | Avg departures / day | Peak hour (avg / day) |
|---|---|---:|---:|---:|---|
| Oct 2025 – Sep 2026 | Weekday | 261 | 4,427,910 | 16,965 | 17:00 (1,954); secondary peak 08:00 (1,215) |
| Oct 2025 – Sep 2026 | Weekend | 104 | 1,743,740 | 16,767 | 15:00 (1,366); broad midday plateau |
| December 2025 | Weekday | 23 | 113,956 | 4,955 | 17:00 (516); secondary peak 08:00 (387) |
| December 2025 | Weekend | 8 | 26,589 | 3,324 | 15:00 (282) |

**Monthly / seasonal** (`historical_monthly_demand.csv`). Average daily departures range from **4,445 (January 2026)** and **4,534 (December 2025)** to **28,036 (July 2026)**. By meteorological season: winter (Dec–Feb) 5,331/day, spring 15,424, summer 27,171, autumn 19,485. Autumn mixes Oct–Nov 2025 with Sep 2026. All 12 monthly totals equal the existing EDA (`outputs/eda_monthly_trip_volume.csv`). That file groups by trip-month partition, and its `2025-09` row holds exactly the 71 excluded boundary trips.

**Implications for the December observation window.**
- December demand is about one-sixth of summer demand.
- In December, the weekend daily average is about two-thirds of the weekday average (3,324 vs 4,955).
- The commute peaks (08:00, 17:00) appear only on weekdays.
- The status window is mostly a December Sunday. Its availability pattern is therefore not representative of weekday commute periods or warmer months.

**Limitation.** Completed departures are **observed usage**, not latent or unmet demand. An empty station suppresses departures. Trip history **cannot reconstruct historical station inventory**, so these results describe demand context, not historical shortages.

![Historical demand](../outputs/feedback_revision/historical_weekday_weekend_demand.png)
![December demand](../outputs/feedback_revision/december_weekday_weekend_demand.png)

---

## 6. Geographic map of stations that run short most often

Source: `extended_station_ranking.csv`, `station_shortage_map_data.csv`, `station_shortage_map.png`, `station_shortage_map.html`.

- **Data:** extended Windows A + B pooled (1,817 snapshots); 10% rule.
- **Eligibility:** eligible observations (valid, coded, capacity > 2) in **≥ 80% of snapshots in each window** (A: 1,655; B: 162). This keeps poorly observed stations, or stations seen in only one window, from being prioritized automatically. **1,070** of the 1,182 coded stations with eligible observations qualify; 112 are excluded for low coverage.
- **Ranking:** the original tie-break order. Ties are disclosed: all Top-20 stations are short in 100% of their observations, and **32** eligible stations share that rate.
- **Weighting:** Window A has about 10× more snapshots than Window B, so it dominates the pooled rate. Per-window counts and rates are in the CSV.
- **Coordinates:** taken from the archived GBFS metadata carried on each status record. Validation confirms that every highlighted station has valid Chicago-area coordinates, matches the archived metadata, and appears in the ranking with the same rank.
- **Basemap:** Esri World Light Gray Canvas tiles ("Tiles © Esri — Esri, DeLorme, NAVTEQ"). CARTO raster tiles were tried first but returned "API KEY REQUIRED" placeholder images, so they were not used.
- **HTML map:** Leaflet 1.9.4 from the unpkg CDN, so viewing it needs an internet connection. It shows tooltips with name, capacity, relative and fixed rates, empty rate, observation counts and per-window coverage, plus a Top-20 table.

![Station shortage map](../outputs/feedback_revision/station_shortage_map.png)

**Pattern (descriptive only).** The Top 20 fall into two groups:
- **11 neighborhood stations** across the Southwest, West, North and South Sides. Ten have capacity 11–15; Kedzie Ave & Milwaukee Ave has 31. Their empty rates range from 8.9% to 100%. Three of them (Pulaski Rd & 54th St, Humboldt Park Fieldhouse, Pulaski Rd & Ann Lurie Pl) had 0 bikes in every observation.
- **9 Loop / West Loop stations** (capacity 17–72; inset on the map). They were always at or below 10% of capacity, but often not completely empty; empty rates range from 5.5% (Daley Center Plaza) to 85.7% (Franklin St & Randolph St).

This describes about 1.2 days of observed snapshots, mostly one December weekend. It is not evidence of recurring rebalancing needs or of their causes.

---

## 7. Validation

[`outputs/feedback_revision/validation_summary.json`](../outputs/feedback_revision/validation_summary.json) records **57 checks; all passed** in the final run. Highlights:

- **Original data unchanged:** Silver 3,290,130 records / 1,578 snapshots; trips 6,171,721 rows with 6,171,721 unique `ride_id`s. Q1–Q8 SQL, original outputs, Spark, collector, infra and presentation are untouched in Git. `analysis/run_queries.py` still globs only `sql/01–08`.
- **Metadata:** the Dec 6 and Dec 7 archives are identical. The Dec 7 archive has 1,184 coded locations, and its 2,085 station IDs match Silver exactly.
- **Reproduction:** all four threshold results, the 1,176 ranked stations, 100%-station counts and Top-20 overlaps match the verified values. The fixed-rule ranking reproduces the original Q1 order, and the hourly fixed counts reproduce Q2.
- **Independent recomputation:**
  - pyarrow/pandas, reading the Silver Parquet and the raw metadata JSON without DuckDB, reproduces all original threshold aggregates.
  - A pandas re-implementation of the metadata assignment reproduces the extended per-window relative-10% counts.
  - SciPy's Spearman ρ equals the Pearson correlation of the SQL-computed average ranks.
- **Extended data:**
  - Bronze 1,817 = 1,578 in Silver + 239 processed.
  - 0 envelope/filename timestamp mismatches; rows per snapshot equal each envelope's `station_records`.
  - Local transform matches Spark output exactly on 8,340 rows.
  - 0 duplicate pairs; record totals reconcile in DuckDB and pandas.
  - 100% metadata match; capacities valid and equal to the assigned metadata.
  - One between-window gap of 43.8 h.
- **Analyses:** hourly sums equal overall totals; matched windows use identical slot sets with at most one snapshot per slot; matched stations are comparable; demand calendar-day denominators match a Python calendar count; demand and monthly totals reconcile.
- **Outputs:** the map Top 20 match the ranking, have valid coordinates and meet the per-window coverage threshold. All PNG, HTML and CSV outputs are non-empty and readable.

Validation covers numerical consistency and reproduction. The operational interpretation (which stations to prioritize) is heuristic and has not been validated in real-world deployment.

---

## Reproducibility

```bash
# 1. Restore archived metadata + the 239 missing Bronze snapshots to /tmp and build the
#    supplemental Parquet (read-only GCS access; ~200 MB in /tmp; nothing written to GCS/Silver)
python analysis/prepare_feedback_status.py

# 2. Run sql/feedback/01-13, write outputs/feedback_revision/*, figures, maps and validation
python analysis/run_feedback_analysis.py
```

- **Prerequisites:** `local_data/silver/{station_status,trips}` (the persistent copy behind the `local_data` symlink) and read access to the course GCS bucket.
- **Work directory:** temporary files go to `/tmp/divvy_feedback` (override with `DIVVY_FEEDBACK_WORKDIR`). If Cloud Shell clears `/tmp`, re-run step 1; it downloads only the missing snapshots again. This was tested after a Cloud Shell reload: the rebuilt supplement reproduced all 14 CSV outputs byte for byte.
- **Downloads:** the bulk copy uses `gcloud storage cp -I` with a 300 s timeout. In Cloud Shell, its worker processes were seen to hang after copying, so the script kills the process group on timeout. The Python client was observed to stall, and `gsutil -m` copied only a few files. Every file is then checked against its GCS MD5, and any missing or corrupt file is re-fetched with the Python client.
- **Map tiles:** the PNG map needs internet access for basemap tiles; without it, the script falls back to a labeled coordinate-only plot.

**Files:**
- `analysis/prepare_feedback_status.py`: Bronze listing, missing-snapshot download, local transform, fidelity check.
- `analysis/run_feedback_analysis.py`: views, SQL execution, stability metrics, integrity, validation.
- `analysis/feedback_figures.py`: PNG figures and the HTML map.
- `sql/feedback/00–13*.sql`: all substantive DuckDB logic. `00` is the transform, `01` the shared views, `02–13` the analyses.

---

## Remaining limitations

- **Still not continuous monitoring.** The data is two windows with a 43.8-hour gap and about 1.2 days of observed snapshots: mostly one Sunday plus 2.7 hours of a Tuesday night. It still does not constitute a full week of continuous availability monitoring, so the instructor's observation-window concern is reduced, not resolved.
- **Stability rests on two late-evening intervals.** No weekday/weekend or recurring pattern can be inferred. The rankings of intermittently short stations were not stable between the two evenings.
- **Heuristic threshold.** The 10% rule (and 15% / 20%) is a heuristic. Shortage rates change with the definition, not with availability.
- **Ties dominate the top of every ranking.** Top-K lists are tie-broken subsets.
- **Operational scope is a proxy.** Coded GBFS locations stand in for physical stations. The feed has no `is_virtual_station`, so virtual stations were not verified or excluded.
- **Separate processing path.** The supplemental snapshots were processed locally with DuckDB, separately from the previously demonstrated Spark Structured Streaming pipeline. MongoDB was not updated (and keeps only 90 minutes anyway).
- **Trip history cannot replace historical station inventory.** Departures are observed usage, not unmet demand. December 2025 demand describes a different year than the December 2026 status window.
- **Supplemental data is temporary.** The supplemental Parquet lives in `/tmp` and is not committed; it is regenerated by step 1.
- **The presentation describes the original submission.** The previously recorded presentation and speaker notes describe the original submitted analysis, not this follow-up.
