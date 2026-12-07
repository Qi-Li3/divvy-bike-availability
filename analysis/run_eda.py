"""Profile Silver data and generate reproducible EDA outputs."""

import json
from pathlib import Path

import duckdb
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "local_data" / "silver"
OUT = ROOT / "outputs"
OUT.mkdir(exist_ok=True)

con = duckdb.connect()
con.execute("SET TimeZone='UTC'")

for table, folder in [
    ("trips", "trips"),
    ("status", "station_status")
]:
    pattern = str(DATA / folder / "**" / "*.parquet")
    con.execute(f"""
        CREATE VIEW {table} AS
        SELECT * FROM read_parquet(
            '{pattern}',
            hive_partitioning=true,
            union_by_name=true
        )
    """)

summary = {}

# 1. Data shape
for table in ["trips", "status"]:
    summary[f"{table}_rows"] = con.execute(
        f"SELECT COUNT(*) FROM {table}"
    ).fetchone()[0]

    summary[f"{table}_columns"] = len(
        con.execute(f"DESCRIBE {table}").fetchall()
    )

# 2. Monthly trip volume
monthly = con.execute("""
    SELECT CAST(trip_month AS VARCHAR) AS month,
           COUNT(*) AS trips
    FROM trips
    GROUP BY 1
    ORDER BY 1
""").df()

monthly.to_csv(
    OUT / "eda_monthly_trip_volume.csv", index=False
)

fig, ax = plt.subplots(figsize=(10, 4.8))
ax.bar(monthly["month"], monthly["trips"])
ax.set_title("Monthly Divvy trip volume")
ax.set_ylabel("Trips")
ax.tick_params(axis="x", rotation=45)
ax.grid(axis="y", alpha=0.2)
fig.tight_layout()
fig.savefig(OUT / "eda_monthly_trip_volume.png", dpi=180)
plt.close(fig)

# 3. Trip duration statistics and distribution
duration_stats = con.execute("""
    SELECT
        MIN(duration_seconds) / 60.0 AS min_minutes,
        AVG(duration_seconds) / 60.0 AS mean_minutes,
        MEDIAN(duration_seconds) / 60.0 AS median_minutes,
        QUANTILE_CONT(duration_seconds, 0.95) / 60.0
            AS p95_minutes,
        QUANTILE_CONT(duration_seconds, 0.99) / 60.0
            AS p99_minutes,
        MAX(duration_seconds) / 60.0 AS max_minutes,
        COUNT(*) FILTER (
            WHERE duration_seconds > 86400
        ) AS over_24h
    FROM trips
""").df()

summary["trip_duration"] = (
    duration_stats.iloc[0].to_dict()
)

duration = con.execute("""
    WITH binned AS (
        SELECT CASE
            WHEN duration_seconds <= 300 THEN 1
            WHEN duration_seconds <= 900 THEN 2
            WHEN duration_seconds <= 1800 THEN 3
            WHEN duration_seconds <= 3600 THEN 4
            WHEN duration_seconds <= 7200 THEN 5
            WHEN duration_seconds <= 86400 THEN 6
            ELSE 7
        END AS bin
        FROM trips
    )
    SELECT bin, COUNT(*) AS trips
    FROM binned
    GROUP BY bin
    ORDER BY bin
""").df()

duration_labels = {
    1: "0-5 min",
    2: "5-15 min",
    3: "15-30 min",
    4: "30-60 min",
    5: "1-2 hr",
    6: "2-24 hr",
    7: ">24 hr"
}

duration["duration_band"] = duration["bin"].map(
    duration_labels
)

duration.to_csv(
    OUT / "eda_trip_duration.csv", index=False
)

fig, ax = plt.subplots(figsize=(9, 4.8))
ax.bar(duration["duration_band"], duration["trips"])
ax.set_yscale("log")
ax.set_title("Trip duration distribution")
ax.set_ylabel("Trip count (log scale)")
ax.tick_params(axis="x", rotation=25)
fig.tight_layout()
fig.savefig(OUT / "eda_trip_duration.png", dpi=180)
plt.close(fig)

# 4. GBFS report freshness
freshness = con.execute("""
    WITH binned AS (
        SELECT CASE
            WHEN report_age_seconds IS NULL THEN 1
            WHEN report_age_seconds < -60 THEN 2
            WHEN report_age_seconds < 0 THEN 3
            WHEN report_age_seconds <= 60 THEN 4
            WHEN report_age_seconds <= 300 THEN 5
            WHEN report_age_seconds <= 1800 THEN 6
            WHEN report_age_seconds <= 3600 THEN 7
            ELSE 8
        END AS bin
        FROM status
    )
    SELECT bin, COUNT(*) AS snapshots
    FROM binned
    GROUP BY bin
    ORDER BY bin
""").df()

freshness_labels = {
    1: "Missing",
    2: "<-60 sec",
    3: "-60 to 0 sec",
    4: "0-60 sec",
    5: "1-5 min",
    6: "5-30 min",
    7: "30-60 min",
    8: ">60 min"
}

freshness["report_age_band"] = freshness["bin"].map(
    freshness_labels
)

freshness["share_pct"] = (
    freshness["snapshots"]
    / freshness["snapshots"].sum() * 100
)

freshness.to_csv(
    OUT / "eda_report_age.csv", index=False
)

fig, ax = plt.subplots(figsize=(10, 5))
ax.bar(
    freshness["report_age_band"],
    freshness["share_pct"]
)
ax.set_title("GBFS report age distribution")
ax.set_ylabel("Share of all snapshots (%)")
ax.tick_params(axis="x", rotation=30)
fig.tight_layout()
fig.savefig(OUT / "eda_report_age.png", dpi=180)
plt.close(fig)

# 5. Station metadata and scope comparison
metadata = json.loads(
    (ROOT / "local_data" / "station_information.json")
    .read_text()
)

stations = metadata["feed"]["data"]["stations"]

mapping = [
    (
        str(s["station_id"]),
        bool(s.get("short_name")),
        s.get("capacity")
    )
    for s in stations
]

con.execute("""
    CREATE TABLE metadata (
        station_id VARCHAR,
        has_station_code BOOLEAN,
        capacity INTEGER
    )
""")

con.executemany(
    "INSERT INTO metadata VALUES (?, ?, ?)", mapping
)

station_profile = con.execute("""
    SELECT has_station_code,
           COUNT(*) AS stations,
           MIN(capacity) AS min_capacity,
           MEDIAN(capacity) AS median_capacity,
           AVG(capacity) AS mean_capacity,
           MAX(capacity) AS max_capacity,
           COUNT(*) FILTER (
               WHERE capacity <= 2
           ) AS capacity_le_2
    FROM metadata
    GROUP BY 1
    ORDER BY 1 DESC
""").df()

station_profile.to_csv(
    OUT / "eda_station_metadata.csv", index=False
)

scope_profile = con.execute("""
    SELECT m.has_station_code,
           COUNT(*) AS snapshots,
           COUNT(*) FILTER (
               WHERE s.is_stale_report
           ) AS stale_snapshots,
           COUNT(*) FILTER (
               WHERE s.is_valid_snapshot
           ) AS valid_snapshots,
           COUNT(*) FILTER (
               WHERE s.is_valid_snapshot
                 AND s.shortage_flag
           ) AS shortage_snapshots
    FROM status s
    LEFT JOIN metadata m USING (station_id)
    GROUP BY 1
    ORDER BY 1 DESC
""").df()

scope_profile.to_csv(
    OUT / "eda_scope_comparison.csv", index=False
)

# 6. Processed snapshot coverage
coverage = con.execute("""
    WITH timestamps AS (
        SELECT DISTINCT snapshot_ts
        FROM status
    ), gaps AS (
        SELECT snapshot_ts,
               EPOCH(snapshot_ts -
                   LAG(snapshot_ts) OVER (
                       ORDER BY snapshot_ts
                   )
               ) AS gap_seconds
        FROM timestamps
    )
    SELECT
        MIN(snapshot_ts) AS first_snapshot_utc,
        MAX(snapshot_ts) AS last_snapshot_utc,
        COUNT(*) AS snapshots,
        COUNT(DISTINCT DATE_TRUNC(
            'minute', snapshot_ts
        )) AS observed_minutes,
        DATE_DIFF(
            'minute',
            DATE_TRUNC('minute', MIN(snapshot_ts)),
            DATE_TRUNC('minute', MAX(snapshot_ts))
        ) + 1 AS expected_minutes,
        MAX(gap_seconds) AS max_gap_seconds,
        COUNT(*) FILTER (
            WHERE gap_seconds > 120
        ) AS gaps_over_120_seconds
    FROM gaps
""").df()

summary["processed_snapshot_coverage"] = (
    coverage.iloc[0].to_dict()
)

# 7. Output consistency checks
assert int(monthly["trips"].sum()) == summary["trips_rows"]
assert int(duration["trips"].sum()) == summary["trips_rows"]
assert int(freshness["snapshots"].sum()) == summary["status_rows"]
assert int(scope_profile["snapshots"].sum()) == summary["status_rows"]

summary["eda_consistency_checks_passed"] = True

(OUT / "eda_summary.json").write_text(
    json.dumps(summary, indent=2, default=str)
)

print("========== MONTHLY TRIP VOLUME ==========")
print(monthly.to_string(index=False))

print("\n========== TRIP DURATION ==========")
print(duration_stats.to_string(index=False))

print("\n========== REPORT AGE ==========")
print(freshness.to_string(index=False))

print("\n========== STATION METADATA ==========")
print(station_profile.to_string(index=False))

print("\n========== SCOPE COMPARISON ==========")
print(scope_profile.to_string(index=False))

print("\n========== EDA SUMMARY ==========")
print(json.dumps(summary, indent=2, default=str))

print("\nAll EDA consistency checks passed.")
con.close()
