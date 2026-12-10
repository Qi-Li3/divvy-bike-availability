# One month of historical station availability: CityBikes, October 2026

This document describes a **second supplemental analysis**, added after submission to address the instructor's observation-window concern more directly. The original submission (Q1–Q8, `outputs/*.csv`, `metrics.json`, the validation files, the presentation) and the first follow-up ([`docs/feedback_revision.md`](feedback_revision.md), [`outputs/feedback_revision/`](../outputs/feedback_revision/)) are **unchanged**. Every number below comes from [`outputs/citybikes_history/`](../outputs/citybikes_history/), produced by `analysis/run_citybikes_analysis.py` and `sql/citybikes/01–17`.

> **Attribution.** Bike-share data by CityBikes contributors and available from https://data.citybik.es.
>
> **Citation.** CityBikes contributors. (2026) Bike-share data retrieved from https://data.citybik.es.
>
> **License.** The CityBikes data is licensed under the Open Database License (ODbL) v1.0. The derivative database outputs in `outputs/citybikes_history/` are offered under ODbL v1.0 with provenance retained; no ownership of the data is claimed. The underlying station data comes from the Divvy GBFS feed and may also be subject to the operator's terms (Divvy Data License Agreement). See [`outputs/citybikes_history/LICENSE_NOTICE.md`](../outputs/citybikes_history/LICENSE_NOTICE.md).

## Three different datasets — do not merge them

| Dataset | What a row is | Period | Collected by | Used for |
|---|---|---|---|---|
| **December GBFS** (original + first follow-up) | One station status in a **regular one-minute snapshot** of the whole feed | Dec 5 22:58 → Dec 9 01:12 Chicago, two windows, ~30.4 h of observed snapshots (1,817 snapshots, 3,788,607 records) | This project's Cloud Run collector + Spark Streaming (+ 239 locally processed Bronze snapshots) | Original Q1–Q8 and first follow-up |
| **October CityBikes** (this analysis) | One **inventory-change event**: stored only when a station's `(bikes, free)` changes | Oct 1–30, 2026 Chicago (30 complete local days) | Third party: CityBikes contributors | Time-weighted monthly, daily and hourly shortage; daily ranking stability |
| **Divvy trips** | One **completed trip** | Oct 2025 – Sep 2026 | Divvy public trip history | Demand (Q4–Q6; historical demand in the first follow-up) |

**October and December are not one continuous period.** There is no station-availability data between Oct 31 and Dec 5 in this project, and the two sources differ in method, season and coverage. The October analysis does not change any December result.

---

## 1. Provenance

| Item | Value |
|---|---|
| Download URL | <https://data.citybik.es/dumps/by-network/2026/202610-divvy-stats.parquet> |
| Documentation / collector | <https://data.citybik.es/>, <https://github.com/citybikes/analytics/blob/master/collect.py> |
| File | 14,732,001 bytes; stored at `/tmp/divvy_citybikes/` and **not committed** (raw data is not redistributed) |
| Records | 1,616,897; 1 network tag (`divvy`) |
| Identities | 2,079 CityBikes `id`s; 2,082 native IDs (`nuid`); 2,082 (`id`, `nuid`) pairs; 2,089 distinct names |
| Timestamps | 2026-10-01 00:01:19 → 2026-10-31 23:59:31 UTC; 31 UTC dates |
| Schema | `tag, id, nuid, name, latitude, longitude, bikes, free, extra (JSON), timestamp` |
| `extra` keys used | `uid`, `renting`, `returning`, `last_updated`, `slots`, `virtual`, `ebikes` |

The source characteristics were re-verified on every run (`validation_summary.json` → `source_file_matches_verified_characteristics`).

### How the collector creates rows (event structure)

From `collect.py` and the dump export script:

- The collector polls the Divvy GBFS feed (the platform cycle is roughly every 60–120 s) and **inserts a row only when `(bikes, free)` changes** for the key `(tag, id, extra.uid)`. The export deduplicates again on the same fields within the month.
- `timestamp` is the SQLite `CURRENT_TIMESTAMP` at insert, i.e. the **collector receipt time in UTC**. `extra.last_updated` is the operator-reported update time, also UTC.
- A change in `renting`, `returning` or `last_updated` alone, **without a count change, is not recorded**.

So rows are **state-change events, not snapshots**. Counting rows would overweight busy stations and busy hours. Every rate in this analysis is **time-weighted** (section 3).

## 2. Data quality

Source: [`data_quality.csv`](../outputs/citybikes_history/data_quality.csv), [`station_identity_mapping.csv`](../outputs/citybikes_history/station_identity_mapping.csv), [`network_gaps.csv`](../outputs/citybikes_history/network_gaps.csv), [`network_events_by_hour.csv`](../outputs/citybikes_history/network_events_by_hour.csv), [`interval_distribution.csv`](../outputs/citybikes_history/interval_distribution.csv), [`coverage_by_day.csv`](../outputs/citybikes_history/coverage_by_day.csv).

| Check | Result |
|---|---|
| Missing values | 0 missing in `nuid`, `bikes`, `free`, coordinates, `slots`, `renting`, `virtual`, `last_updated` |
| JSON extraction | `extra` is typed with DuckDB `->>` + `TRY_CAST` (`sql/citybikes/01_events.sql`); no field failed to parse (0 missing after casting) |
| Negative counts | 0 negative `bikes`, 0 negative `free` |
| Count vs capacity | `bikes > slots` in 8,401 rows; `bikes + free > slots` in 36,176; `bikes + free < slots` in 1,398,356 (disabled docks / e-bikes outside docks). **`extra.slots` is used as capacity, not `bikes + free`.** |
| Virtual flag | `virtual = false` in every row |
| Not renting | `renting = 0` in 1,820 rows (all also `returning = 0`); excluded from valid time |
| Freshness | Age = `timestamp − last_updated`: median 84 s, p90 152 s. **104,564 rows are stale** (> 300 s old, the same rule as `spark/stream_station_status.py`; 102,744 of them > 1 h old). 0 rows more than 60 s in the future. Stale states are excluded from valid time. |
| Capacity ≤ 2 | 17,847 rows; 653 stations always have `slots ≤ 2` and 666 have it at least once. These public racks are excluded (shortage is true by construction). |
| Capacity changes | 64 stations report more than one `slots` value. Each event uses its own `slots`; the station-level capacity shown is the value with the longest valid duration. |
| Duplicates / conflicts | 0 duplicate `(nuid, timestamp)` rows, 0 conflicting groups, 0 consecutive unchanged states (consistent with the dedup design) |
| Identity: `nuid` vs `extra.uid` | Identical in every row. **`nuid` is the station key** (it is the GBFS `station_id`). |
| One-to-many IDs | 3 CityBikes `id`s each map to 2 `nuid`s: Peterson Park / Forest Glen public racks; "Washington Blvd & Peoria St Public Rack" (until Oct 6) and "Peoria St & Washington Blvd" (from Oct 6); two "Laflin St & 51st St" public racks. They are **listed, not merged** (identities are never merged by name). Each `nuid` has exactly one CityBikes `id`. |
| Renames | 7 `nuid`s carry 2 names in the month (mostly "Overflow Ebike Corral" renames); coordinates are constant for every `nuid`. |
| Network coverage | 32,598 distinct collector timestamps (~50 rows each). Every local hour of every date has collector activity (37–53 collector timestamps per local hour). **Largest network-wide silence: 360 s; 0 gaps > 900 s**, so no network interruption is excluded. |
| Inter-event intervals | For the 1,575,723 intervals starting in the target period: median 4.0 min, p90 49 min, p99 663 min, max 730.8 h. 30,013 intervals exceed 6 h but hold **70.8% of all raw interval duration** (52.7% for eligible-state intervals). |
| Multi-day observation | 1,185 stations have valid duration in the period; 17,526 station-days (of 1,185 × 30 = 35,550) reach ≥ 80% valid coverage; 242 stations reach it on all 30 days. |

**Time zone.** All timestamps are UTC and are converted with `timezone('America/Chicago', ts AT TIME ZONE 'UTC')`. The whole target period is CDT (UTC−5); a validation check confirms there is no DST change between Oct 1 and Oct 31 05:00 UTC. The target period is **Oct 1 00:00 → Oct 31 00:00 Chicago** = 2026-10-01 05:00 → 2026-10-31 05:00 UTC = 720 hours. The dump's last 19 hours (Oct 31 local) are used only as the end point for intervals that start before the period end.

## 3. Method: time-weighted shortage from change events

1. **Events** (`01_events.sql`). Each event is **eligible** when `virtual = false`, `slots > 2`, `bikes ≥ 0`, `renting = 1`, and the report is fresh (age ≤ 300 s and ≥ −60 s). Shortage flags are computed only for eligible states:
   - **primary:** `bikes * 100 <= slots * 10` (bikes ≤ 10% of capacity; integer arithmetic, no rounding);
   - sensitivity: 15%, 20%; fixed `bikes ≤ 2`; empty `bikes = 0`.
2. **Intervals** (`03_intervals.sql`). `LEAD(timestamp)` over **all** events of a station, **before** any filtering, so a valid state is never carried through a later stale or not-renting event. Each state lasts from its event to the next event of the same station. Nothing is extrapolated **before** a station's first event. A station's last event is carried at most to the dump end.
3. **Network interruptions** (`02_network_gaps.sql`). Any network-wide silence > 900 s would truncate intervals at its start. None occurred in October.
4. **Carry-forward cap.** An unchanged state is trusted for at most **6 hours** (primary, fixed before seeing results). Sensitivity: 1 h, 24 h, and uncapped (bounded only by network-wide interruptions). Time beyond the cap is **excluded**, not imputed. A cap is needed because a feed that freezes (stale `last_updated`) produces no new event, so a long silence can hide a station outage.
5. **Splitting** (`04_station_hour.sql`). Intervals are clipped to the target period and split at hour boundaries (UTC hours are also local hours because the offset is a whole number of hours). Durations are summed per station × local hour.
6. **Rates.** `rate = shortage seconds / valid seconds`, aggregated over whatever grain is reported. **Event counts are never used as weights.**
7. **Universe and coverage.** The universe is the 1,185 stations with any valid duration. Possible time = 1,185 × 720 h = 853,200 station-hours. Possible time per date = valid + invalid-state + carry-forward-excluded + network-gap-excluded + unobserved; the decomposition is validated to sum exactly.

## 4. Coverage and the carry-forward cap

Source: [`carry_forward_sensitivity.csv`](../outputs/citybikes_history/carry_forward_sensitivity.csv) / [`.png`](../outputs/citybikes_history/carry_forward_sensitivity.png), [`coverage_by_day.csv`](../outputs/citybikes_history/coverage_by_day.csv).

| Policy | Valid station-hours | Coverage of 853,200 | Relative shortage | Fixed ≤ 2 | Empty | Stations ≥ 80% coverage | Station-rate Spearman vs 6 h* |
|---|---|---|---|---|---|---|---|
| 1 h cap | 309,811 | 36.3% | 17.7% | 24.8% | 6.4% | 92 | 0.968 |
| **6 h cap (primary)** | **532,685** | **62.4%** | **17.0%** | **25.8%** | **6.9%** | **586** | 1 |
| 24 h cap | 691,142 | 81.0% | 16.0% | 26.8% | 6.7% | 799 | 0.998 |
| Uncapped (network-supported) | 833,323 | 97.7% | 16.0% | 28.9% | 7.5% | 1,160 | 0.997 |

\* Spearman of station rates under each policy vs the primary, on the 586 stations eligible under the 6 h policy.

- **The cap drives coverage much more than it drives the rate.** The network-wide relative rate moves only between 16.0% and 17.7% across policies, and station rankings barely change (ρ ≥ 0.968). Daily valid coverage under the primary policy is 59.7%–64.6% on every date.
- **Selection bias.** The 6 h cap drops 300,638 valid-state station-hours relative to uncapped. 14.3% of that dropped time is relative shortage, slightly lower than the primary rate (17.0%), but the fixed-rule and empty rates rise when more long states are admitted. Dropped time is concentrated in long no-change periods (quiet stations and nights; see the hourly coverage in section 6). Quiet stations are therefore under-represented, and night hours are less well covered than daytime.
- **Coverage is not "complete monitoring".** Even uncapped, valid time covers 97.7% of possible station-hours, and the uncapped policy assumes that an unchanged count means an unchanged, functioning station, which the source cannot confirm.

## 5. Overall and daily findings (primary policy)

Source: [`daily_shortage.csv`](../outputs/citybikes_history/daily_shortage.csv) / [`.png`](../outputs/citybikes_history/daily_shortage.png), [`citybikes_summary.json`](../outputs/citybikes_history/citybikes_summary.json).

**Overall, Oct 1–30 (1,185 stations, 532,685 valid station-hours, 62.4% coverage):**

| Rule | Shortage station-hours | Rate |
|---|---|---|
| **Bikes ≤ 10% of capacity (primary)** | **90,726** | **17.0%** |
| ≤ 15% | — | 24.7% |
| ≤ 20% | — | 34.2% |
| Fixed ≤ 2 bikes | — | 25.8% |
| Empty | — | 6.9% |

Rates are monotonic in the threshold (validated per station-hour and overall).

**Daily.** The pooled daily relative rate ranged from **12.5% (Fri Oct 2) to 23.4% (Sun Oct 11)**. The equal-day mean was 17.0% (SD 2.3 percentage points across the 30 days). Pooled and equal-day means are almost identical because daily valid time is similar (16,977–18,376 station-hours per day). Each day had 946–1,157 stations with valid duration and 501–624 stations with ≥ 80% station-day coverage. Oct 1 has 4,101 unobserved station-hours because no state is extrapolated before a station's first event in the dump.

## 6. Hourly findings

Source: [`hourly_shortage.csv`](../outputs/citybikes_history/hourly_shortage.csv) / [`.png`](../outputs/citybikes_history/hourly_shortage.png), [`hourly_by_date_shortage.csv`](../outputs/citybikes_history/hourly_by_date_shortage.csv), [`hourly_by_date_shortage_panel.csv`](../outputs/citybikes_history/hourly_by_date_shortage_panel.csv).

**Coverage rule.** A (date, hour) cell is adequate when valid time covers ≥ 80% of the station set for that hour, and an hour is ranked only if it has ≥ 20 adequate dates.

- Measured against the **whole universe**, only 5 of 720 cells are adequate, because quiet stations drop out of valid time under the cap. The universe-wide pooled rate is therefore reported only as context (its station composition changes by hour).
- **Deviation, disclosed:** the hour ranking uses a **fixed panel** of the 586 stations with ≥ 80% valid coverage over the month (the ranking-eligible set). This panel was adopted after the universe-based adequacy check returned almost no adequate cells. It keeps the station composition fixed across hours. On the panel, 662 of 720 cells are adequate.
- **Hours 05:00 and 06:00 have fewer than 20 adequate dates** (11 and 7) and are not ranked.

**Results (panel, equal-day mean over adequate dates):**

- **Highest: 11:00, 23.3%.** Late morning and midday (10:00–13:00) are 21.8%–23.3%.
- **Lowest ranked hour: 07:00, 14.6%.**
- The universe-wide pooled profile has the same peak (11:00, 19.9%) and low (07:00, 14.2%).
- **Peak recurrence.** On the 18 dates where all 22 rankable hours are adequate, 11:00 was the daily peak on 6 dates. 10:00 and 15:00 were the peak on 2 dates each, and eight other hours on 1 date each. The late-morning peak is the most frequent single peak, but **the daily peak hour is not the same every day**.
- The range across dates is wide (for example, 14.6%–41.7% at 11:00), so day-to-day variation is larger than the differences between neighbouring hours.

## 7. Weekday vs weekend

Source: [`weekday_weekend_shortage.csv`](../outputs/citybikes_history/weekday_weekend_shortage.csv) / [`.png`](../outputs/citybikes_history/weekday_weekend_shortage.png). Weekend = Sat–Sun; holidays are not separated.

| | Days | Valid station-hours | Relative (pooled) | Relative (equal-day) | Fixed ≤ 2 | Empty |
|---|---|---|---|---|---|---|
| Weekday | 22 | 391,174 | 16.8% | 16.8% | 25.5% | 7.0% |
| Weekend | 8 | 141,512 | 17.6% | 17.6% | 26.6% | 6.7% |

The overall levels are close. **The hourly shapes differ.**

- **Weekdays:** a morning rise to a peak at 11:00 (19.8%), a dip at 16:00, and a second rise around 18:00–19:00. The low is at 07:00 (14.0%).
- **Weekends:** a later, broader peak at 15:00 (21.2%), with the low at 05:00 (13.7%).

This is one month with 8 weekend days; it is descriptive, not a seasonal pattern.

## 8. Daily station-ranking stability

Source: [`daily_station_shortage.csv`](../outputs/citybikes_history/daily_station_shortage.csv), [`daily_ranking_stability.csv`](../outputs/citybikes_history/daily_ranking_stability.csv) / [`.png`](../outputs/citybikes_history/daily_ranking_stability.png), [`station_day_coverage_sensitivity.csv`](../outputs/citybikes_history/station_day_coverage_sensitivity.csv), [`persistent_shortage_stations.csv`](../outputs/citybikes_history/persistent_shortage_stations.csv).

**Station set.** A station-day is well observed when its valid time is ≥ 80% of 24 h. The **consistent set** is the **242 stations** that are well observed on all 30 days. Threshold sensitivity for "well observed on all 30 days":

| Threshold | 50% | 60% | 70% | **80%** | 90% |
|---|---|---|---|---|---|
| Stations | 534 | 475 | 367 | **242** | 88 |

The consistent set is not a random sample: it over-represents active stations. A second comparison uses all stations well observed on both days of each pair (436–567 stations).

**Consecutive-day comparisons (29 pairs, consistent set, n = 242):**

| Metric | Median | Range |
|---|---|---|
| Spearman ρ (average ranks for ties) | **0.54** | 0.29 – 0.70 |
| Spearman ρ, pairwise well-observed set (n = 436–567) | 0.56 | — |
| Top-20 overlap (deterministic Q1-style tie-break) | **7 / 20** | 4 – 10 |
| Top-20 Jaccard | 0.21 | — |
| Jaccard of stations with ≥ 50% shortage that day | 0.24 | 0.11 – 0.50 |

**Ties are not driving the Top-20 churn.** On every day, exactly one station sat at the 20th-place rate, and stations at 100% for a whole day were rare (0–1 per day). This is unlike the December data, where Top-20 sets fell inside large ties at 100%.

**Persistent vs intermittent.** A "high" day means relative shortage on ≥ 50% of the station's valid time that day. The **pre-set** rule calls a station persistent when it is high on ≥ 80% of its well-observed days, with at least 20 well-observed days.

- 565 stations have ≥ 20 well-observed days.
  - **0 meet the persistent rule**; the highest share is 79.3% (Franklin St & Lake St, 23 of 29 days).
  - 371 are intermittent (high on at least one day but on fewer than 80% of days).
  - 194 were never high.
- 246 stations have fewer than 20 well-observed days and are not classified.
- Labeled sensitivity for the persistence share: high on ≥ 70% of days, 1 station; ≥ 60%, 10; **≥ 50%, 16** (14 of them inside the Loop / West Loop map-inset area; the others are University Ave & 57th St and Rush St & Hubbard St).
- The median within-station SD of daily rates is 16.3 percentage points.

**Interpretation.** Moderately ranked stations stay moderately ranked (ρ ≈ 0.5 day to day). However, the specific set of worst stations changes substantially from one day to the next: about 7 of the Top 20 carry over. Shortage at the worst stations is **recurrent but intermittent**: a group of Loop / West Loop stations is high on half to four-fifths of days, and no station is short every day.

## 9. October station ranking and map

Source: [`historical_station_ranking.csv`](../outputs/citybikes_history/historical_station_ranking.csv) / [`.png`](../outputs/citybikes_history/historical_station_ranking.png), [`historical_shortage_map.png`](../outputs/citybikes_history/historical_shortage_map.png).

**Ranking rules.**

- **Eligibility:** capacity > 2 and valid duration ≥ 80% of 720 h. **586 of 1,185 stations** qualify; the others are omitted, not treated as zero.
- **Order** (the original Q1 order): relative rate desc, empty rate desc, average bikes asc, capacity desc, station key asc. Capacity is only a tie-breaker.
- **Ties:** no eligible station is at 100%. Exactly one station has the 20th-place rate (44.2%), so the Top 20 is not decided by tie-breaks.

**Top of the ranking.** Monthly rates run from **60.6% (#1, Franklin St & Lake St, capacity 40)** to 44.2% (#20, Wacker Dr & Washington St). Of the Top 20:

- 18 lie in the Loop / West Loop area shown in the map's Loop inset;
- #12 University Ave & 57th St (Hyde Park) and #19 North Ave Beach are the exceptions;
- 11 are high on at least half of their well-observed days (● on the map).

The map colours all 586 eligible stations by their monthly rate. It reuses the Esri basemap and Loop-inset approach of the first follow-up.

## 10. October vs December

Source: [`october_december_matching.csv`](../outputs/citybikes_history/october_december_matching.csv), [`october_december_comparison.csv`](../outputs/citybikes_history/october_december_comparison.csv) / [`.png`](../outputs/citybikes_history/october_december_comparison.png), [`october_december_summary.json`](../outputs/citybikes_history/october_december_summary.json), [`october_december_hourly_profile.csv`](../outputs/citybikes_history/october_december_hourly_profile.csv).

**Matching.** October `nuid` was matched to December GBFS `station_id` (the committed Silver station dimension, 2,085 locations) by exact equality.

- Both keys are unique on their side, so the join is one-to-one (validated: no many-to-many).
- **2,077 of 2,082 October IDs matched (99.8%)**. All 2,077 have coordinates within 100 m (maximum 98.7 m), so 0 matches were rejected and no ID is ambiguous.
- **5 October-only IDs:** two public racks, Seeley Ave & Addison St, St. Clair St & Erie St 1, and Clark St & Lake St.
- **8 December-only IDs**, including a warehouse location.
- **Clark St & Lake St** appears under a different ID in each month. Because identities are never merged by name, it is **not** matched.

**Comparable sample: 561 stations.** These are verified matches that are October ranking-eligible (≥ 80% coverage) **and** December map-eligible (≥ 80% coverage in each December window). Capacity is equal in both months for 94.5% of them.

**December reference** (committed outputs; not recomputed): 1,817 snapshots, 3,788,607 records, ~30.43 h of observed snapshots, and 290,197 relative-shortage observations out of 2,059,405 eligible observations = **14.09%**. That figure is a share of snapshot observations over ~1.3 days. The October 17.0% is a time-weighted share over 30 days on a different station universe. **The two headline rates are not directly comparable.**

| Comparable stations (n = 561) | October (time-weighted) | December (snapshot share) |
|---|---|---|
| Pooled relative rate | 18.8% | 19.6% |
| Mean station rate | 18.7% | 19.6% |
| Stations ≥ 50% | 5 | 97 |
| Stations at 100% | 0 | 14 |

- **Station-rate Spearman ρ = 0.39** (n = 561); 0.37 on the 530 stations with equal capacity in both months.
- Top-20 overlap (deterministic order): **6 / 20**.
- Of the stations ≥ 50% in either month, **3** are ≥ 50% in both (Jaccard 0.03).
- **Hourly profile.** The December original window is mostly Sunday Dec 6, with most hours observed on one date. It is compared against October Sundays (4 dates) and all October days. The hourly shapes do not agree: Spearman ρ = 0.08 between October Sundays and December. October Sundays peak at 11:00 (22.9%); the December single-day profile peaks at 08:00 (15.5%) and is lowest at 22:00.

**Interpretation.** The pooled levels are similar, but December's short window produces far more extreme station rates: 97 stations ≥ 50% and 14 at 100%, against 5 and 0 over a month. This is consistent with ~1.3 days of observation pushing station rates towards the extremes. The moderate station correlation (0.39) and the small Top-20 overlap mean **the December Top-20 should not be read as a stable monthly ranking**.

**Explaining differences.** Differences between the months can come from:

- **source:** third-party change events vs self-collected snapshots;
- **method:** time-weighted with a 6 h cap vs share of snapshot observations;
- **season:** October vs early December (December trip demand is about one-sixth of summer demand, see the first follow-up);
- **coverage:** 30 days vs ~1.3 days, with different eligibility rules.

None of these comparisons is causal.

## 11. Validation

All **37 / 37** executed checks passed ([`validation_summary.json`](../outputs/citybikes_history/validation_summary.json)). They include:

- **Inputs and identity:** source file characteristics (bytes, records, IDs, names, first/last timestamp, UTC dates); identity handling (`nuid` has one CityBikes `id` and equals `extra.uid`; one-to-many IDs listed, not merged); 0 duplicates or conflicts; invalid states never counted as valid time.
- **Intervals:** no negative or misordered intervals and no overlaps; no duration outside Oct 1–30 local; no DST change in the period; hour splitting preserves interval durations exactly (raw and valid).
- **Bounds:** shortage ≤ valid and valid ≤ possible per station-hour; station-day valid ≤ 24 h; the coverage decomposition sums exactly to possible time.
- **Thresholds and reconciliation:** monotonic thresholds per station-hour and overall; daily, hourly, date-hour, station-day and coverage totals reconcile with the station-hour table; weekday + weekend totals reconcile (22 + 8 days); valid duration is monotonic in the cap.
- **Ranking rules:** the station ranking uses the stated 80% coverage threshold; the hour ranking uses the stated adequacy rule; daily stability uses the stated station-day threshold.
- **Matching:** one-to-one ID join, no many-to-many; comparable stations coordinate-verified.
- **Independent pandas recomputation:** total valid and relative-shortage seconds (6 h cap), month and Oct 15, computed from raw Parquet with JSON parsing, `groupby().shift()`, the cap and day clipping, without DuckDB or hour splitting. It matches to floating-point precision.
- **Synthetic tests with known durations**, run through the same SQL 01–04 and 13:
  - a state crossing local midnight;
  - a stale event that stops carry-forward;
  - a 9 h gap capped at 6 h;
  - the last event carried only up to the cap;
  - a capacity-2 rack that is never eligible;
  - a network gap that truncates an interval.
- **Outputs:** all figures readable; all CSVs readable; no raw data in outputs; existing project and first-follow-up files unchanged in git.

These checks validate the computation. They do not validate CityBikes' collection itself, and the operational recommendations remain heuristic and were not tested in real-world deployment.

## 12. Reproduction

```bash
python analysis/run_citybikes_analysis.py
```

- The script downloads the Parquet file with `curl` to `/tmp/divvy_citybikes/` if it is missing; set `DIVVY_CITYBIKES_WORKDIR` to use another scratch directory.
- It runs `sql/citybikes/01–17` in DuckDB with fixed constants filled into `{{tokens}}`: stale 300 s, network gap 900 s, the period bounds, coverage thresholds 0.8, high-shortage 0.5, match distance 100 m, and ≥ 20 adequate dates per ranked hour.
- It writes `outputs/citybikes_history/` and runs the validation.
- It needs `local_data/silver/station_status_stations/` (December station dimension) and the committed `outputs/feedback_revision/` CSVs. It does **not** re-download December Bronze data.
- No cloud resource is used or changed. Run time is a few minutes.
- `analysis/run_queries.py` still runs only the original Q1–Q8.

## 13. Limitations

- **Change events, not snapshots.** Renting or status changes without a count change are not recorded, so a station that stops renting with unchanged counts keeps its last state until the next event or the cap.
- **Coverage is partial and selective.** The primary policy covers 62.4% of possible station-hours. Excluded time is concentrated in quiet stations and night hours. Results describe well-observed station-time, not complete monitoring.
- **The 6 h cap is a judgment call.** It was fixed in advance; the rate varies only between 16.0% and 17.7% across the caps, but coverage varies from 36% to 98%.
- **The hourly panel was adopted after the universe-based adequacy check failed**, and it represents active stations. Hours 05:00–06:00 are not ranked.
- **One month, one season.** October 2026 only. Weekday/weekend and hourly patterns are descriptive and should not be generalized to other months.
- **The 10% threshold is a heuristic.** Capacity comes from `extra.slots`, which changes at 64 stations.
- **Physical vs virtual.** `virtual` is false for every row, and capacity ≤ 2 racks are excluded. This is a proxy, not a verified physical-station classification.
- **No demand or causal claim.** No trip data is joined here. Shortage is not unmet demand, and no cause is inferred.
- **Third-party data.** Collection completeness depends on CityBikes. Their collector stores receipt time, so event times can lag the actual change by up to one polling cycle.
