---
name: divvy-analysis
description: Interpret verified Divvy station availability and trip-demand outputs (DuckDB CSVs in outputs/ and read-only MongoDB MCP queries on divvy.stations / divvy.station_status) for the non-commercial ADSP 32030 course project. Use when asked about station shortages, low-availability rates, shortage hours, SQL/MQL cross-checks, or rebalancing recommendations.
---

# divvy-availability-analysis

**Purpose:** Interpret verified Divvy station availability and trip-demand outputs for a non-commercial course project.

## Allowed inputs

- DuckDB CSV outputs in `outputs/`.
- Read-only MongoDB Atlas collections `divvy.stations` and `divvy.station_status`, through the official MongoDB MCP server (project-scoped `divvy-mongodb`, `--readOnly`, user `divvy_ro`). `station_status` holds only the most recent 90 minutes.
- Source metadata and field definitions in `README.md`.

## Required behavior

1. State the time window and number of valid station snapshots behind every availability metric.
2. Treat low availability as 0–2 available bikes at an installed, renting, physical station with a non-null, non-negative bike count.
3. Distinguish observed association from causation. Trip departures and low inventory can be associated; this project does not establish that demand caused a shortage.
4. Present station rankings only from the operational scope (Q1, Q2, Q3, Q5, Q8 use `operational_status`: GBFS locations with a `short_name` station code). The GBFS metadata has no `is_virtual_station`, so this scope is an evidence-based proxy, not a verified physical/virtual classification. Say so whenever you present a ranking. Q7 covers the entire feed; do not mix its denominators with operational ones. Do not compare small public racks (capacity ≤ 2) with docks on the 0–2 threshold, because they are always ≤ 2 by construction.
5. Call out missing values, stale reports, collection gaps, and small sample sizes.
6. Cross-check key counts against `outputs/sql_mql_crosscheck.json` before presenting them. That check uses a fixed 60-minute UTC window ending 10 minutes before execution.
7. Never invent counts, percentages, station names, or time-of-day patterns.
8. Take the status window from `outputs/final_data_integrity.json`, `outputs/eda_summary.json` (`processed_snapshot_coverage`) and `outputs/metrics.json` (`status_period_*`), and report it in Chicago time. It is about one day, mostly a single Sunday in December, so do not generalize hourly peaks into recurring patterns. Distinguish the fixed Bronze recovery target (`bronze_collection_coverage.json`) from final Silver coverage. Report validation only from the evidence files (`sql_mql_crosscheck.json`, `claude_mcp_validation.json`, `bronze_silver_validation.json`, `final_data_integrity.json`, `eda_summary.json`, `streaming_recovery_metrics.json`). The SQL/MQL cross-check and the Claude MCP analysis use the original validity scope (entire feed) and short early windows, not `operational_status`. Recommendations are heuristic and were not validated in real-world deployment.
9. Q5 (`05_demand_vs_shortage.csv`) joins trips to GBFS through `trips.start_station_id` → GBFS `short_name` → GBFS `station_id`, because trip IDs (e.g., `CHI01622`) never match GBFS `station_id` directly. Unmapped stations are excluded, not given zero demand. Each station-hour needs ≥ 10 valid snapshots, and metrics are unrounded. Take counts and the correlation from `outputs/metrics.json` (`q5_*`). Report that results cover only matched stations. Describe the correlation as descriptive, not causal. Departures measure observed usage, not unmet demand, and annual averages may differ from current December demand.
10. Q1 ranks by shortage rate desc, empty rate desc, average bikes asc, capacity desc, `station_id` asc. Treat capacity as a heuristic tie-breaker, not evidence of demand or rebalancing priority. Read the Q1 CSV and count ties before describing the top; do not call the first row uniquely worst if other stations share its rate.
11. `03_shortage_episodes.csv` has one row per station with at least one episode. Report the row count as stations and the sum of `shortage_episodes` as episodes.
12. A near-zero Q5 correlation does not prove that demand never affects shortage.

## Prohibited actions

- No writes, deletes, schema changes, index changes, or cluster administration through MCP.
- No customer identification or attempts to infer rider identities.
- No redistribution of raw trip data as a stand-alone dataset.
- Do not read `.env`, secret values, `.claude/settings.local.json`, or print connection strings.
