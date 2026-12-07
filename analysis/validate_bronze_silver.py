"""Independently validate sampled Bronze GBFS records against Silver."""

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "local_data"
OUT = ROOT / "outputs"

bronze_dir = Path(
    sys.argv[1] if len(sys.argv) > 1
    else "/tmp/divvy_bronze_validation"
)

con = duckdb.connect()
con.execute("SET TimeZone='UTC'")

pattern = str(
    DATA / "silver" / "station_status" / "**" / "*.parquet"
)

con.execute(f"""
    CREATE VIEW status AS
    SELECT *
    FROM read_parquet(
        '{pattern}',
        hive_partitioning=true,
        union_by_name=true
    )
""")

metadata = json.loads(
    (DATA / "station_information.json").read_text()
)

virtual_flags = {
    str(s["station_id"]): bool(s.get("is_virtual_station"))
    for s in metadata["feed"]["data"]["stations"]
}

results = []

files = sorted(bronze_dir.glob("*.json"))
assert files, "No Bronze JSON files found"

for path in files:
    envelope = json.loads(path.read_text())

    snapshot = datetime.fromisoformat(
        envelope["collected_at"].replace("Z", "+00:00")
    ).astimezone(timezone.utc)

    snapshot_epoch = int(snapshot.timestamp())
    raw_stations = envelope["feed"]["data"]["stations"]

    expected = {}

    # Independent Python calculation from raw GBFS.
    for station in raw_stations:
        sid = str(station["station_id"])

        assert sid not in expected, (
            f"Duplicate raw station ID: {sid}"
        )

        bikes = station.get("num_bikes_available")

        if bikes is None:
            types = station.get(
                "num_bikes_available_types"
            ) or {}

            mechanical = types.get("mechanical")
            ebikes = types.get("ebike")

            if mechanical is not None or ebikes is not None:
                bikes = (mechanical or 0) + (ebikes or 0)

        last_reported = station.get("last_reported")

        age = (
            snapshot_epoch - int(last_reported)
            if last_reported is not None
            else None
        )

        stale = (
            age is None or age > 300 or age < -60
        )

        installed = station.get("is_installed")
        renting = station.get("is_renting")

        assert installed is not None
        assert renting is not None

        valid = (
            not virtual_flags.get(sid, False)
            and installed == 1
            and renting == 1
            and bikes is not None
            and bikes >= 0
            and not stale
        )

        shortage = valid and bikes <= 2

        expected[sid] = (
            bikes,
            age,
            stale,
            valid,
            shortage
        )

    # Retrieve the corresponding Silver snapshot.
    rows = con.execute("""
        SELECT
            station_id,
            bikes_available,
            report_age_seconds,
            is_stale_report,
            is_valid_snapshot,
            shortage_flag
        FROM status
        WHERE snapshot_ts = CAST(? AS TIMESTAMP)
    """, [
        snapshot.replace(tzinfo=None)
    ]).fetchall()

    actual = {
        str(row[0]): tuple(row[1:])
        for row in rows
    }

    missing = set(expected) - set(actual)
    extra = set(actual) - set(expected)

    mismatched = [
        sid for sid in expected.keys() & actual.keys()
        if expected[sid] != actual[sid]
    ]

    result = {
        "source_file": path.name,
        "snapshot_utc": snapshot.isoformat(),
        "bronze_rows": len(raw_stations),
        "silver_rows": len(rows),
        "duplicate_silver_rows": len(rows) - len(actual),
        "missing_station_ids": len(missing),
        "extra_station_ids": len(extra),
        "mismatched_station_rows": len(mismatched),
        "bronze_stale": sum(r[2] for r in expected.values()),
        "silver_stale": sum(r[2] is True for r in actual.values()),
        "bronze_valid": sum(r[3] for r in expected.values()),
        "silver_valid": sum(r[3] is True for r in actual.values()),
        "bronze_shortage": sum(r[4] for r in expected.values()),
        "silver_shortage": sum(r[4] is True for r in actual.values())
    }

    result["passed"] = (
        len(raw_stations) == len(rows)
        and not missing
        and not extra
        and not mismatched
        and len(rows) == len(actual)
    )

    results.append(result)

    print(json.dumps(result, indent=2))

    if mismatched:
        for sid in mismatched[:5]:
            print(
                sid,
                "Bronze:", expected[sid],
                "Silver:", actual[sid]
            )

summary = {
    "validation_scope": "Original Spark validity rules",
    "snapshots_checked": len(results),
    "total_bronze_rows_checked": sum(
        r["bronze_rows"] for r in results
    ),
    "total_silver_rows_checked": sum(
        r["silver_rows"] for r in results
    ),
    "results": results,
    "all_checks_passed": all(
        r["passed"] for r in results
    )
}

(OUT / "bronze_silver_validation.json").write_text(
    json.dumps(summary, indent=2)
)

print("\n========== FINAL VALIDATION ==========")
print("Snapshots checked:", summary["snapshots_checked"])
print("Bronze rows checked:", summary["total_bronze_rows_checked"])
print("Silver rows checked:", summary["total_silver_rows_checked"])
print("All checks passed:", summary["all_checks_passed"])
print("Saved: outputs/bronze_silver_validation.json")

con.close()

assert summary["all_checks_passed"]
