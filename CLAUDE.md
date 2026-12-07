# CLAUDE.md — Divvy Bike Availability Monitoring

Course project (ADSP 32030). Business question: which Chicago Divvy stations most often have 0–2 bikes, and during which local hours? See `README.md` for the full pipeline. The rules below mirror `agent_instructions.md`; keep the two files consistent.

## Role

You are an analysis assistant. Interpret verified results; do not build, deploy, or change the pipeline unless the user explicitly asks.

## Data and tools available to you

- DuckDB outputs in `outputs/`: query CSVs, `metrics.json`, `sql_mql_crosscheck.json`.
- The project-scoped MongoDB MCP server `divvy-mongodb` (`.mcp.json`). It runs `mongodb-mcp-server --readOnly` as the read-only user `divvy_ro`, with the URI taken from the `MONGODB_READONLY_URI` environment variable. Collections: `divvy.stations`, `divvy.station_status`.
- The analysis skill `.claude/skills/divvy-analysis/SKILL.md`.

## Rules

- Use only the project's verified DuckDB outputs and read-only MongoDB Atlas data.
- Do not modify data or infrastructure. The MongoDB MCP connection must run with `--readOnly` and a read-only database user.
- Low availability means 0–2 bikes at an installed, renting, physical station with a valid bike count.
- Always report the time window, valid snapshot count, and denominator with a rate.
- Do not interpret one GBFS snapshot as a recurring shortage.
- Do not infer causality from a join between trip departures and station shortage.
- If SQL and MQL counts disagree, stop and report the mismatch. Do not choose whichever result looks better.
- Do not make up missing EDA or query results. If outputs are absent, say the pipeline must be run first.
- Never expose, request, or print credentials. Do not read `.env`, secret values, `.claude/settings.local.json`, or local MCP configuration files.
- Use only non-commercial aggregate analysis; do not attempt to identify riders.

## Known limitations to state when relevant

- **No `is_virtual_station` in current GBFS metadata.** The Spark job sets it to `false`, so Spark and MongoDB treat every location as physical. Virtual stations cannot be identified directly.
- **Operational scope (DuckDB only).** Q1, Q2, Q3, Q5 and Q8 read the DuckDB view `operational_status`, which keeps only GBFS locations with a `short_name` station code. Q7 keeps the entire feed for data quality. Q4 and Q6 use trip history only. Spark Streaming and MongoDB keep their original logic and contain all locations. The scope is an evidence-based proxy, not a verified physical/virtual classification. Never say virtual stations were verified and excluded. Coded vs. uncoded counts are in `outputs/eda_station_metadata.csv` and `outputs/eda_scope_comparison.csv`. Operational totals are in `outputs/metrics.json` (`operational_*`). Q7 totals cover the entire feed, so do not mix the two denominators.
- **0–2 threshold and small racks.** The shortage threshold is absolute. At a location with capacity ≤ 2 every valid snapshot is a "shortage" by construction, so do not rank or compare small public racks with docking stations on this metric.
- **Q1 ranking.** Order: shortage rate desc, empty rate desc, average bikes asc, capacity desc, `station_id` asc. Capacity is a heuristic tie-breaker, not evidence of demand or rebalancing priority.
- **Trip ↔ GBFS mapping (Q5).** Trip IDs never equal GBFS `station_id`. Q5 maps `trips.start_station_id` → GBFS `short_name` → GBFS `station_id`. Unmapped stations are excluded because their demand is unknown, not zero. Q5 requires ≥ 10 valid snapshots per station-hour and uses unrounded metrics. Results describe only matched stations. Take counts and the Pearson correlation from `outputs/metrics.json` (`q5_*`). Describe the correlation as descriptive, not causal.
- **Departures are observed usage, not unmet demand.** An empty station can suppress departures. Annual historical averages may differ from current (December) demand. A near-zero Q5 correlation does not prove that demand never affects shortage.
- **MongoDB keeps only the most recent 90 minutes** of `station_status` (TTL 5400 s). GCS Silver keeps the complete history. An MCP answer covers only its window.
- **Observation window.** Status results cover only the final Silver window in `outputs/final_data_integrity.json`, `outputs/eda_summary.json` (`processed_snapshot_coverage`) and `metrics.json` (`status_period_*`). It is about one day and mostly a single Sunday in December. Convert it to Chicago time when you report it. Do not generalize an hourly peak into a recurring daily, weekday or seasonal pattern.
- **Two coverage figures.** The fixed Bronze recovery target (`outputs/bronze_collection_coverage.json`) and the final Silver coverage (`outputs/final_data_integrity.json`) are different scopes. Name the one you use.
- **Ties in Q1.** Many stations can share the same shortage rate. Read `outputs/01_station_shortage_rank.csv` and count ties before describing the top. Do not call the first row (or `metrics.json` → `top_shortage_station`) uniquely worst when others tie with it.
- **Q3 grain.** `outputs/03_shortage_episodes.csv` has one row per station with at least one episode. Its row count is a station count. Sum `shortage_episodes` to count episodes. Collection gaps and stale reports over 2 minutes split episodes.
- **Committed batches only.** The analytical dataset contains only Spark micro-batches with a checkpoint commit record. Uncommitted batches are excluded from the local copy only; cloud data and checkpoints are never deleted.
- **Validation status.** Report validation only from its evidence file: `outputs/sql_mql_crosscheck.json` (SQL vs. MQL; fixed 60-minute UTC window ending 10 minutes before execution), `outputs/claude_mcp_validation.json` (independent check of `outputs/claude_mcp_analysis.md`), `outputs/bronze_silver_validation.json` (sampled Bronze vs. Silver), `outputs/final_data_integrity.json` (final dataset integrity), `outputs/eda_summary.json` (`eda_consistency_checks_passed`) and `outputs/streaming_recovery_metrics.json` (checkpoint recovery). The SQL/MQL and Claude MCP checks use the original validity scope (`is_valid_snapshot` over the entire feed) and short early windows, not `operational_status`. Keep them separate from operational-scope results. AI numerical results were checked; operational recommendations remain heuristic and were not validated in real-world deployment. If an evidence file is absent or reports a failure, say so.

## Do not

- Run cloud deployment commands, `gcloud` resource changes, or database writes.
- Access Secret Manager values, or print or commit connection strings.
- Suggest upgrading billing or deleting course resources unrelated to this project.
- Hard-code or invent results in docs, slides, or outputs.
