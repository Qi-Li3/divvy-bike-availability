"""Independently validate the archived Claude MCP results."""

import json
from pathlib import Path
import duckdb

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "outputs"
DATA = ROOT / "local_data" / "silver" / "station_status"

con = duckdb.connect()
con.execute("SET TimeZone='UTC'")

pattern = str(DATA / "**" / "*.parquet")

con.execute(f"""
    CREATE VIEW status AS
    SELECT *
    FROM read_parquet(
        '{pattern}',
        hive_partitioning=true,
        union_by_name=true
    )
""")

# Match MongoDB BSON millisecond timestamp precision.
# Use the original MCP validity scope, not operational_status.
con.execute("""
    CREATE VIEW mcp_window AS
    SELECT *
    FROM status
    WHERE is_valid_snapshot = TRUE
      AND DATE_TRUNC('milliseconds', snapshot_ts)
          BETWEEN TIMESTAMP '2026-12-06 08:26:01.258'
              AND TIMESTAMP '2026-12-06 08:41:01.258'
""")

overall = con.execute("""
    SELECT
        COUNT(*) AS valid_snapshots,
        COUNT(*) FILTER (
            WHERE shortage_flag
        ) AS shortage_snapshots,
        ROUND(
            COUNT(*) FILTER (WHERE shortage_flag)
            * 100.0 / NULLIF(COUNT(*), 0), 2
        ) AS shortage_pct,
        COUNT(DISTINCT station_id) AS station_count,
        COUNT(DISTINCT snapshot_ts) AS snapshot_batches
    FROM mcp_window
""").fetchone()

con.execute("""
    CREATE VIEW station_stats AS
    SELECT
        station_id,
        ANY_VALUE(station_name) AS station_name,
        COUNT(*) AS valid_snapshots,
        COUNT(*) FILTER (
            WHERE shortage_flag
        ) AS shortage_count,
        COUNT(*) FILTER (WHERE shortage_flag)
            * 1.0 / COUNT(*) AS shortage_rate,
        AVG(bikes_available) AS avg_bikes,
        MAX(bikes_available) AS max_bikes,
        MAX(capacity) AS capacity
    FROM mcp_window
    GROUP BY station_id
    HAVING COUNT(*) >= 10
""")

groups = con.execute("""
    SELECT
        COUNT(*) AS eligible_stations,
        COUNT(*) FILTER (
            WHERE shortage_rate = 1
        ) AS always_short,
        COUNT(*) FILTER (
            WHERE shortage_rate > 0
              AND shortage_rate < 1
        ) AS partially_short,
        COUNT(*) FILTER (
            WHERE shortage_rate = 0
        ) AS never_short,
        COUNT(*) FILTER (
            WHERE max_bikes = 0
        ) AS always_empty
    FROM station_stats
""").fetchone()

# Reproduce Claude's original ranking, not the updated Q1.
top5 = con.execute("""
    SELECT
        station_name,
        valid_snapshots,
        shortage_count,
        ROUND(shortage_rate, 4) AS shortage_rate,
        ROUND(avg_bikes, 2) AS avg_bikes,
        capacity
    FROM station_stats
    ORDER BY shortage_rate DESC,
             avg_bikes ASC,
             capacity DESC,
             station_name ASC
    LIMIT 5
""").df()

expected = {
    "valid_snapshots": 18055,
    "shortage_snapshots": 4816,
    "shortage_pct": 26.67,
    "station_count": 1157,
    "snapshot_batches": 16,
    "eligible_stations": 1148,
    "always_short": 300,
    "partially_short": 10,
    "never_short": 838,
    "always_empty": 62
}

actual = dict(zip(expected.keys(), overall + groups))

expected_top5 = [
    "Orleans St & Merchandise Mart Plaza",
    "University Ave & 57th St",
    "Franklin St & Lake St",
    "Rush St & Superior St",
    "Kedzie Ave & Milwaukee Ave"
]

actual_top5 = top5["station_name"].tolist()

checks = {
    key: actual[key] == value
    for key, value in expected.items()
}

checks["top5_ranking"] = actual_top5 == expected_top5

result = {
    "source": "Archived Silver Parquet via DuckDB",
    "reference": "outputs/claude_mcp_analysis.md",
    "window_start_utc": "2026-12-06T08:26:01.258Z",
    "window_end_utc": "2026-12-06T08:41:01.258Z",
    "window_inclusive": True,
    "scope": "Original is_valid_snapshot filter",
    "expected_mcp_results": expected,
    "actual_duckdb_results": actual,
    "expected_top5": expected_top5,
    "actual_top5": json.loads(
        top5.to_json(orient="records")
    ),
    "checks": checks,
    "all_checks_passed": all(checks.values())
}

(OUT / "claude_mcp_validation.json").write_text(
    json.dumps(result, indent=2)
)

print("========== CLAUDE MCP VALIDATION ==========")

for key in expected:
    print(
        f"{key}: MCP={expected[key]}, "
        f"DuckDB={actual[key]}, "
        f"match={checks[key]}"
    )

print("\n========== TOP 5 ==========")
print(top5.to_string(index=False))

print("\nTop 5 match:", checks["top5_ranking"])
print("All checks passed:", result["all_checks_passed"])
print("Saved: outputs/claude_mcp_validation.json")

con.close()
assert result["all_checks_passed"], "MCP validation mismatch"
