"""Cross-check the same last-60-minute shortage metric in DuckDB and MongoDB."""
import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
import duckdb
from pymongo import MongoClient

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "local_data" / "silver" / "station_status"
OUT = ROOT / "outputs"


def main():
    uri = os.environ.get("MONGODB_READONLY_URI")
    if not uri:
        raise SystemExit("Set MONGODB_READONLY_URI to an Atlas read-only connection string; this script will not use a write URI.")
    parquet_files = list(DATA.rglob("*.parquet"))
    if not parquet_files:
        raise SystemExit("No station-status Silver Parquet found. Run and stage the Spark stream first.")
    window_end = datetime.fromisoformat(os.environ["CROSSCHECK_WINDOW_END"])
    cutoff_aware = window_end - timedelta(minutes=60)
    end_naive = window_end.replace(tzinfo=None)
    cutoff_naive = cutoff_aware.replace(tzinfo=None)

    con = duckdb.connect()
    pattern = str(DATA / "**" / "*.parquet").replace("\\", "/")
    con.execute(f"CREATE VIEW status AS SELECT * FROM read_parquet('{pattern}', hive_partitioning=true, union_by_name=true)")
    sql_result = con.execute("""
        SELECT COUNT(*) AS valid_snapshots,
               COUNT(*) FILTER (WHERE shortage_flag) AS shortage_snapshots
        FROM status
        WHERE is_valid_snapshot = TRUE AND snapshot_ts >= ? AND snapshot_ts < ?
    """, [cutoff_naive, end_naive]).fetchone()
    sql_total, sql_low = map(int, sql_result)
    sql_rate = sql_low / sql_total if sql_total else 0.0

    client = MongoClient(uri, serverSelectionTimeoutMS=15000)
    collection = client[os.environ.get("MONGODB_DATABASE", "divvy")]["station_status"]
    pipeline = [
        {"$match": {"is_valid_snapshot": True, "snapshot_ts": {"$gte": cutoff_naive, "$lt": end_naive}}},
        {"$group": {"_id": None, "valid_snapshots": {"$sum": 1},
                    "shortage_snapshots": {"$sum": {"$cond": ["$shortage_flag", 1, 0]}}}},
    ]
    rows = list(collection.aggregate(pipeline, allowDiskUse=False))
    mongo_total = int(rows[0]["valid_snapshots"]) if rows else 0
    mongo_low = int(rows[0]["shortage_snapshots"]) if rows else 0
    mongo_rate = mongo_low / mongo_total if mongo_total else 0.0

    result = {
        "window_start_utc": cutoff_aware.isoformat(),
        "window_end_utc": window_end.isoformat(),
        "duckdb": {"valid_snapshots": sql_total, "shortage_snapshots": sql_low, "shortage_rate": sql_rate},
        "mongodb_mql": {"valid_snapshots": mongo_total, "shortage_snapshots": mongo_low, "shortage_rate": mongo_rate},
        "counts_match": sql_total > 0 and sql_total == mongo_total and sql_low == mongo_low,
        "rate_difference": abs(sql_rate - mongo_rate),
    }
    OUT.mkdir(exist_ok=True)
    (OUT / "sql_mql_crosscheck.json").write_text(json.dumps(result, indent=2))
    print(json.dumps(result, indent=2))
    if not result["counts_match"]:
        raise SystemExit("SQL/MQL counts do not match. Check ingestion lag, duplicate batches, and TTL window.")
    client.close()
    con.close()


if __name__ == "__main__":
    main()
