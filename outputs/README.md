# Generated outputs

These files are generated from the actual GCS Silver data (final window: 1,578 snapshots, 2026-12-06 04:58 UTC to 2026-12-07 07:27 UTC). Do not fill them with Week 8 pilot values or manually invented results. Before regenerating, stage Silver and keep only committed streaming batches (README section 10).

## Produced by checked-in scripts

| Script | Outputs |
|---|---|
| `python analysis/run_queries.py` | `01_`–`08_*.csv` (eight query results), `metrics.json`, `run_summary.json`, four PNG charts (`station_shortage_top10.png`, `shortage_by_hour.png`, `demand_vs_shortage.png`, `availability_distribution.png`) |
| `python analysis/run_eda.py` | `eda_*.csv`, `eda_*.png`, `eda_summary.json` (includes `eda_consistency_checks_passed`) |
| `python analysis/verify_sql_mql.py` | `sql_mql_crosscheck.json` (needs a recent window still in MongoDB) |
| `python analysis/validate_claude_mcp.py` | `claude_mcp_validation.json` (checks the archived `claude_mcp_analysis.md`) |
| `python analysis/validate_bronze_silver.py [BRONZE_DIR]` | `bronze_silver_validation.json` |

## Recorded evidence produced outside the checked-in scripts

- `final_data_integrity.json`: final Silver and trip integrity checks.
- `streaming_recovery_metrics.json`: checkpoint recovery batches and first-batch timing.
- `bronze_collection_coverage.json`: fixed Bronze recovery target coverage.
- `analysis_runtime.json`: wall-clock times of `run_queries.py` and `run_eda.py`.

## Scope notes

- Operational queries (Q1, Q2, Q3, Q5, Q8) cover only the 1,184 GBFS locations with a station code. Q7 (`07_data_quality.csv`) covers the entire 2,085-location feed (README section 4). Do not mix the two denominators.
- `03_shortage_episodes.csv` has one row per station with at least one episode. Sum `shortage_episodes` to count episodes.
- `metrics.json` → `top_shortage_station` is the first row of the Q1 ordering. Other stations can tie with it.
- `sql_mql_crosscheck.json`, `claude_mcp_analysis.md` and `claude_mcp_validation.json` use the original validity scope (`is_valid_snapshot` over the entire feed) and short, early windows, not `operational_status`.
