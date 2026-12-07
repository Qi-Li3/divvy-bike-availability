"""Run the DuckDB SQL suite against locally staged Silver Parquet and export Gold results."""
import json
from pathlib import Path
import duckdb
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "local_data" / "silver"
OUT = ROOT / "outputs"
OUT.mkdir(exist_ok=True)


def parquet_glob(folder: Path) -> str:
    files = list(folder.rglob("*.parquet")) if folder.exists() else []
    if not files:
        raise FileNotFoundError(f"No Parquet files found under {folder}. Run Spark and stage GCS Silver first.")
    return str(folder / "**" / "*.parquet").replace("\\", "/")


def main():
    status_path = parquet_glob(DATA / "station_status")
    trip_path = parquet_glob(DATA / "trips")
    con = duckdb.connect()
    con.execute("SET TimeZone='UTC'")
    con.execute(f"CREATE VIEW station_status AS SELECT * FROM read_parquet('{status_path}', hive_partitioning=true, union_by_name=true)")
    con.execute(f"CREATE VIEW trips AS SELECT * FROM read_parquet('{trip_path}', hive_partitioning=true, union_by_name=true)")

    # Map historical trip IDs (short_name) to GBFS station IDs.
    metadata = json.loads(
        (ROOT / "local_data" / "station_information.json").read_text()
    )

    def find_stations(obj):
        if isinstance(obj, dict):
            if isinstance(obj.get("stations"), list):
                return obj["stations"]
            for value in obj.values():
                result = find_stations(value)
                if result:
                    return result
        return []

    mapping = [
        (str(st["station_id"]).strip(),
         str(st["short_name"]).strip())
        for st in find_stations(metadata)
        if st.get("station_id") and st.get("short_name")
    ]

    if not mapping:
        raise ValueError("Station ID mapping is empty.")

    if len({r[1] for r in mapping}) != len(mapping):
        raise ValueError("Duplicate GBFS short_name values.")

    con.execute("""
        CREATE TABLE station_id_mapping (
            station_id VARCHAR PRIMARY KEY,
            trip_station_id VARCHAR UNIQUE
        )
    """)
    con.executemany(
        "INSERT INTO station_id_mapping VALUES (?, ?)", mapping
    )

    print(f"Station ID mappings loaded: {len(mapping)}")

    # Operational scope: GBFS stations with a station code.
    con.execute("""
        CREATE VIEW operational_status AS
        SELECT s.*
        FROM station_status s
        INNER JOIN station_id_mapping m
            ON s.station_id = m.station_id
    """)

    query_files = sorted((ROOT / "sql").glob("0*.sql"))
    summary = {"station_status_parquet_glob": status_path, "trip_parquet_glob": trip_path, "queries": {}}
    result_frames = {}
    for path in query_files:
        sql = path.read_text()
        df = con.execute(sql).df()
        name = path.stem
        df.to_csv(OUT / f"{name}.csv", index=False)
        result_frames[name] = df
        summary["queries"][name] = {"rows_returned": int(len(df)), "output": f"outputs/{name}.csv"}
        print(f"{name}: {len(df)} rows")

    # A compact metrics file used by the slide deck and recording script.
    metrics = {}
    quality = result_frames.get("07_data_quality")
    if quality is not None and not quality.empty:
        metrics.update({str(r["metric"]): r["value"] for _, r in quality.iterrows()})
    rank = result_frames.get("01_station_shortage_rank")
    if rank is not None and not rank.empty:
        metrics["top_shortage_station"] = str(rank.iloc[0]["station_name"])
        metrics["top_shortage_rate"] = float(rank.iloc[0]["shortage_rate"])
    hourly = result_frames.get("02_shortage_by_hour")
    if hourly is not None and not hourly.empty:
        peak = hourly.sort_values("shortage_rate", ascending=False).iloc[0]
        metrics["peak_shortage_hour_local"] = int(peak["local_hour"])
        metrics["peak_shortage_rate"] = float(peak["shortage_rate"])
    # Source manifests are written by the downloader and staged from GCS.
    manifest_path = ROOT / "local_data" / "ingest_summary.json"
    if manifest_path.exists():
        ingest = json.loads(manifest_path.read_text())
        metrics["trip_months"] = ingest.get("months", [])
        metrics["trip_rows_from_manifest"] = ingest.get("total_trip_rows")
        metrics["trip_csv_bytes"] = ingest.get("total_csv_bytes")
        metrics["trip_zip_bytes"] = ingest.get("total_zip_bytes")
    quality_dir = ROOT / "local_data" / "silver" / "trip_quality"
    quality_files = sorted(p for p in quality_dir.glob("*.json") if p.name != "_SUCCESS") if quality_dir.exists() else []
    if quality_files:
        trip_quality = json.loads(quality_files[0].read_text())
        metrics.update(trip_quality)
    period = con.execute("""
        SELECT MIN(started_at), MAX(started_at), COUNT(DISTINCT CAST(timezone('America/Chicago', started_at AT TIME ZONE 'UTC') AS DATE))
        FROM trips
    """).fetchone()
    metrics["trip_period_start_utc"] = str(period[0]) if period[0] is not None else None
    metrics["trip_period_end_utc"] = str(period[1]) if period[1] is not None else None
    metrics["trip_local_days_observed"] = int(period[2] or 0)
    status_period = con.execute("SELECT MIN(snapshot_ts), MAX(snapshot_ts), COUNT(DISTINCT station_id) FROM station_status").fetchone()
    metrics["status_period_start_utc"] = str(status_period[0]) if status_period[0] is not None else None
    metrics["status_period_end_utc"] = str(status_period[1]) if status_period[1] is not None else None
    metrics["status_station_count"] = int(status_period[2] or 0)
    # Keep operational metrics separate from all-feed quality metrics.
    scope = con.execute("""
        SELECT COUNT(DISTINCT station_id),
               COUNT(*),
               COUNT(*) FILTER (WHERE is_valid_snapshot),
               COUNT(*) FILTER (
                   WHERE is_valid_snapshot AND shortage_flag
               )
        FROM operational_status
    """).fetchone()

    metrics["operational_scope_station_count"] = int(scope[0])
    metrics["operational_scope_rows"] = int(scope[1])
    metrics["operational_valid_snapshots"] = int(scope[2])
    metrics["operational_shortage_snapshots"] = int(scope[3])
    metrics["operational_shortage_rate"] = (
        scope[3] / scope[2] if scope[2] else None
    )
    metrics["station_id_mapping_count"] = len(mapping)

    demand = result_frames.get("05_demand_vs_shortage")
    if demand is not None and not demand.empty:
        metrics["q5_station_hour_rows"] = len(demand)
        metrics["q5_matched_stations"] = int(
            demand["station_id"].nunique()
        )
        correlation = demand["avg_daily_departures"].corr(
            demand["shortage_rate"]
        )
        metrics["q5_pearson_correlation"] = (
            float(correlation)
            if __import__("math").isfinite(correlation)
            else None
        )

    metrics["generated_at_utc"] = __import__("datetime").datetime.now(__import__("datetime").timezone.utc).isoformat()
    (OUT / "metrics.json").write_text(json.dumps(metrics, indent=2, default=str))
    (OUT / "run_summary.json").write_text(json.dumps(summary, indent=2))

    # Charts use only query outputs; no numbers are manually entered.
    if rank is not None and not rank.empty:
        top = rank.head(10).iloc[::-1]
        plt.figure(figsize=(10, 6))
        plt.barh(
            top["station_name"],
            top["empty_rate"] * 100,
            label="0 bikes"
        )
        plt.barh(
            top["station_name"],
            (top["shortage_rate"] - top["empty_rate"]) * 100,
            left=top["empty_rate"] * 100,
            label="1–2 bikes"
        )
        plt.xlim(0, 100)
        plt.xlabel("Share of valid snapshots (%)")
        plt.title("Top 10 stations by shortage severity")
        plt.legend(loc="lower right")
        plt.tight_layout()
        plt.savefig(OUT / "station_shortage_top10.png", dpi=180)
        plt.close()
    if hourly is not None and not hourly.empty:
        plt.figure(figsize=(8, 4.5))
        plt.plot(hourly["local_hour"], hourly["shortage_rate"] * 100, marker="o")
        plt.xticks(range(0, 24, 2))
        plt.xlabel("Local hour (America/Chicago)")
        plt.ylabel("Shortage snapshots (%)")
        plt.title("Shortage rate by hour")
        plt.grid(True, alpha=0.25)
        plt.tight_layout()
        plt.savefig(OUT / "shortage_by_hour.png", dpi=180)
        plt.close()
    distribution = result_frames.get("08_availability_distribution")
    if distribution is not None and not distribution.empty:
        plt.figure(figsize=(7, 4))
        plt.bar(distribution["availability_band"], distribution["valid_snapshots"])
        plt.xlabel("Available bikes at a valid snapshot")
        plt.ylabel("Snapshot count")
        plt.title("Station availability distribution")
        plt.tight_layout()
        plt.savefig(OUT / "availability_distribution.png", dpi=180)
        plt.close()
    demand = result_frames.get("05_demand_vs_shortage")
    if demand is not None and not demand.empty:
        plt.figure(figsize=(7, 5))
        plt.scatter(demand["avg_daily_departures"], demand["shortage_rate"] * 100, alpha=0.6)
        plt.xlabel("Average daily departures per station-hour")
        plt.ylabel("Shortage snapshots (%)")
        plt.title("Trip demand and station shortage")
        plt.tight_layout()
        plt.savefig(OUT / "demand_vs_shortage.png", dpi=180)
        plt.close()
    print(json.dumps(metrics, indent=2, default=str))
    con.close()


if __name__ == "__main__":
    main()
