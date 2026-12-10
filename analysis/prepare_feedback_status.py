"""Post-submission follow-up: locally transform archived Bronze status snapshots
that are absent from committed Silver.

This is a lightweight, local DuckDB transformation. It is NOT a new Dataproc
Spark Structured Streaming run, and it never writes to GCS or to the original
Silver directory. Steps:

1. Download the three archived station_information envelopes (read-only).
2. List all archived Bronze station_status objects and parse the exact
   collection timestamp from each object name.
3. Compare those timestamps with the distinct snapshot_ts values in committed
   Silver and download ONLY the missing snapshots to a /tmp work directory.
4. Verify each downloaded envelope's collected_at against its object name.
5. Apply sql/feedback/00_transform_supplemental_status.sql, which mirrors the
   cleaning/validity rules of spark/stream_station_status.py, using the latest
   archived metadata collected at or before each snapshot.
6. Fidelity check: re-run the same transform on a few Bronze files that ARE in
   Silver and compare every column with the Spark-produced Silver rows.
7. Write the supplemental Parquet dataset under the work directory and a small
   manifest (no raw data) to outputs/feedback_revision/.

Usage:  python analysis/prepare_feedback_status.py
Env:    DIVVY_FEEDBACK_WORKDIR (default /tmp/divvy_feedback)
"""
from __future__ import annotations

import base64
import datetime as dt
import hashlib
import json
import os
import re
import shutil
import signal
import subprocess
from pathlib import Path

import duckdb
import pandas as pd
from google.cloud import storage

ROOT = Path(__file__).resolve().parents[1]
SILVER_STATUS = ROOT / "local_data" / "silver" / "station_status"
SQL_DIR = ROOT / "sql" / "feedback"
OUT = ROOT / "outputs" / "feedback_revision"
WORK = Path(os.environ.get("DIVVY_FEEDBACK_WORKDIR", "/tmp/divvy_feedback"))

BUCKET = "qili2-scalable-data-2026-divvy-qi-20261205"
STATUS_PREFIX = "bronze/gbfs/station_status/"
METADATA_OBJECTS = {
    # version label -> archived object (collected_at is read from the envelope)
    "2026-12-06": "bronze/gbfs/station_information/dt=2026-12-06/stations_20261206T045805858022Z.json",
    "2026-12-07": "bronze/gbfs/station_information/dt=2026-12-07/stations_20261207T045901880209Z.json",
    "2026-12-09": "bronze/gbfs/station_information/dt=2026-12-09/stations_20261209T043210647790Z.json",
}
STAMP_RE = re.compile(r"status_(\d{8}T\d{6}\d{6})Z\.json$")
# Spread of already-processed Bronze files used for the transform fidelity check.
FIDELITY_SAMPLE_SIZE = 4
PREFETCH_TIMEOUT_S = 300

SILVER_COLUMNS = [
    "station_id", "station_name", "latitude", "longitude", "capacity", "snapshot_ts",
    "last_reported_ts", "bikes_available", "docks_available", "is_installed", "is_renting",
    "is_returning", "is_virtual_station", "report_age_seconds", "is_stale_report",
    "is_physical", "is_valid_snapshot", "shortage_flag", "event_date",
]


def stamp_to_ts(stamp: str) -> pd.Timestamp:
    return pd.Timestamp(dt.datetime.strptime(stamp, "%Y%m%dT%H%M%S%f"))


def run(con, sql: str) -> None:
    """Execute a statement and consume its result (required by DuckDB 2.x)."""
    con.execute(sql).fetchall()


def md5_b64(path: Path) -> str:
    return base64.b64encode(hashlib.md5(path.read_bytes()).digest()).decode()


def download(bucket, object_name: str, target: Path, md5: str | None = None) -> Path:
    """Read-only download, verified against the object's GCS MD5 (re-used if already verified)."""
    target.parent.mkdir(parents=True, exist_ok=True)
    if md5 is None:
        meta_blob = bucket.get_blob(object_name)
        if meta_blob is None:
            raise FileNotFoundError(object_name)
        md5 = meta_blob.md5_hash
    blob = bucket.blob(object_name)
    if not (target.exists() and md5_b64(target) == md5):
        # Library CRC32C falls back to slow pure Python here; integrity is checked with MD5 instead.
        blob.download_to_filename(str(target), checksum=None)
        if md5_b64(target) != md5:
            raise IOError(f"MD5 mismatch after download: {object_name}")
    return target


def prefetch(objects: list[str], target_dir: Path) -> str:
    """Optional fast path: bulk read-only copy (`gcloud storage cp -I`) of objects not yet present.

    Every file is still verified against its GCS MD5 by download() afterwards, which also
    re-fetches with the Python client anything missing or corrupt. (In Cloud Shell the Python
    client's transfers were observed to stall and `gsutil -m` silently copied only a few files,
    while `gcloud storage cp` was fast.)
    """
    todo = [o for o in objects if not (target_dir / Path(o).name).exists()]
    if not todo:
        return "all files already present"
    if shutil.which("gcloud"):
        cmd = ["gcloud", "storage", "cp", "-I", str(target_dir) + "/"]
    elif shutil.which("gsutil"):
        cmd = ["gsutil", "-q", "cp", "-I", str(target_dir)]
    else:
        return "no CLI available; using Python client"
    target_dir.mkdir(parents=True, exist_ok=True)
    uris = "\n".join(f"gs://{BUCKET}/{o}" for o in todo) + "\n"
    # Own process group + no output pipes, so a CLI whose worker processes hang after copying
    # (observed with `gcloud storage cp` in Cloud Shell) can be killed cleanly after a timeout.
    proc = subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.DEVNULL,
                            stderr=subprocess.DEVNULL, text=True, start_new_session=True)
    status = "completed"
    try:
        proc.communicate(uris, timeout=PREFETCH_TIMEOUT_S)
    except subprocess.TimeoutExpired:
        os.killpg(proc.pid, signal.SIGTERM)
        proc.wait(timeout=30)
        status = f"stopped after {PREFETCH_TIMEOUT_S}s timeout"
    present = sum((target_dir / Path(o).name).exists() for o in todo)
    return (f"{cmd[0]} prefetch {status}: {present}/{len(todo)} objects present, exit code {proc.returncode} "
            "(all files are MD5-verified next)")


def load_metadata(bucket) -> tuple[pd.DataFrame, pd.DataFrame]:
    rows, versions = [], []
    for version, obj in METADATA_OBJECTS.items():
        path = download(bucket, obj, WORK / "metadata" / Path(obj).name)
        env = json.loads(path.read_text())
        stations = env["feed"]["data"]["stations"]
        collected = pd.Timestamp(env["collected_at"]).tz_convert("UTC").tz_localize(None)
        versions.append({"metadata_version": version, "object": obj,
                         "collected_at_utc": collected, "stations": len(stations),
                         "unique_station_ids": len({s["station_id"] for s in stations}),
                         "coded_stations": sum(1 for s in stations if str(s.get("short_name") or "").strip())})
        for s in stations:
            rows.append({
                "metadata_version": version,
                "station_id": str(s["station_id"]),
                "station_name": s.get("name"),
                "latitude": float(s["lat"]) if s.get("lat") is not None else None,
                "longitude": float(s["lon"]) if s.get("lon") is not None else None,
                "capacity": int(s["capacity"]) if s.get("capacity") is not None else None,
                "short_name": (str(s.get("short_name")).strip() if s.get("short_name") else None),
            })
    meta = pd.DataFrame(rows).drop_duplicates(["metadata_version", "station_id"])
    return meta, pd.DataFrame(versions).sort_values("collected_at_utc")


def metadata_version_for(ts: pd.Timestamp, versions: pd.DataFrame) -> str:
    """Latest archived metadata collected at or before the snapshot."""
    eligible = versions[versions["collected_at_utc"] <= ts]
    if eligible.empty:
        raise ValueError(f"No archived metadata at or before {ts}")
    return str(eligible.iloc[-1]["metadata_version"])


def transform(con, files: pd.DataFrame) -> None:
    """files: source_object, local_path, metadata_version -> table supplemental."""
    con.register("bronze_files_df", files[["source_object", "local_path", "metadata_version"]])
    run(con, "CREATE OR REPLACE TABLE bronze_files AS SELECT * FROM bronze_files_df")
    file_list = "[" + ", ".join("'" + p.replace("'", "''") + "'" for p in files["local_path"]) + "]"
    sql = (SQL_DIR / "00_transform_supplemental_status.sql").read_text().replace("{file_list}", file_list)
    run(con, f"CREATE OR REPLACE TABLE transformed AS {sql}")


def main() -> None:
    WORK.mkdir(parents=True, exist_ok=True)
    OUT.mkdir(parents=True, exist_ok=True)
    (WORK / "duckdb_tmp").mkdir(exist_ok=True)
    client = storage.Client()
    bucket = client.bucket(BUCKET)

    meta, versions = load_metadata(bucket)

    # --- List Bronze and compare exact timestamps with committed Silver.
    listing = []
    for blob in client.list_blobs(BUCKET, prefix=STATUS_PREFIX):
        m = STAMP_RE.search(blob.name)
        if m:
            listing.append({"source_object": blob.name, "stamp": m.group(1), "bytes": blob.size,
                            "md5": blob.md5_hash})
    bronze = pd.DataFrame(listing)
    bronze["filename_ts"] = bronze["stamp"].map(stamp_to_ts)
    print(f"Bronze status objects listed: {len(bronze)}")

    con = duckdb.connect()
    run(con, "SET TimeZone='UTC'")
    run(con, f"SET temp_directory='{WORK / 'duckdb_tmp'}'")
    silver_glob = str(SILVER_STATUS / "**" / "*.parquet")
    run(con, f"CREATE VIEW silver AS SELECT * FROM read_parquet('{silver_glob}', hive_partitioning=true, union_by_name=true)")
    silver_ts = con.execute("SELECT DISTINCT snapshot_ts FROM silver").df()["snapshot_ts"]
    silver_set = set(pd.to_datetime(silver_ts))
    bronze["in_silver"] = bronze["filename_ts"].isin(silver_set)
    missing = bronze[~bronze["in_silver"]].sort_values("filename_ts").reset_index(drop=True)
    silver_not_in_bronze = len(silver_set - set(bronze["filename_ts"]))
    print(f"Silver snapshots: {len(silver_set)}; Bronze already in Silver: {int(bronze['in_silver'].sum())}; "
          f"missing from Silver: {len(missing)}; Silver ts without Bronze object: {silver_not_in_bronze}")

    # --- Download only the missing snapshots; verify envelope timestamps.
    dl_dir = WORK / "bronze_status_missing"
    print(prefetch(missing["source_object"].tolist(), dl_dir))
    missing["local_path"] = [str(download(bucket, o, dl_dir / Path(o).name, h))
                            for o, h in zip(missing["source_object"], missing["md5"])]
    envelope_ts, record_counts = [], []
    for p in missing["local_path"]:
        env = json.loads(Path(p).read_text())
        envelope_ts.append(pd.Timestamp(env["collected_at"]).tz_convert("UTC").tz_localize(None))
        record_counts.append(env.get("station_records"))
    missing["envelope_ts"] = envelope_ts
    missing["envelope_station_records"] = record_counts
    ts_mismatch = int((missing["envelope_ts"] != missing["filename_ts"]).sum())
    if ts_mismatch:
        raise ValueError(f"{ts_mismatch} envelopes have collected_at different from the object name")
    missing["metadata_version"] = [metadata_version_for(t, versions) for t in missing["filename_ts"]]

    # --- Transform the missing snapshots.
    con.register("meta_df", meta)
    run(con, "CREATE TABLE transform_metadata AS SELECT * FROM meta_df")
    transform(con, missing)
    run(con, "CREATE TABLE supplemental AS SELECT * FROM transformed")

    sup_dir = WORK / "supplemental_status"
    if sup_dir.exists():
        shutil.rmtree(sup_dir)
    sup_dir.mkdir(parents=True)
    sup_file = sup_dir / "supplemental_status.parquet"
    run(con, f"COPY (SELECT * FROM supplemental ORDER BY snapshot_ts, station_id) TO '{sup_file}' (FORMAT PARQUET)")

    stats = con.execute("""
        SELECT COUNT(*), COUNT(DISTINCT snapshot_ts), COUNT(DISTINCT station_id),
               COUNT(*) - COUNT(DISTINCT (station_id, snapshot_ts)),
               COUNT(*) FILTER (WHERE station_name IS NULL),
               COUNT(*) FILTER (WHERE capacity IS NULL),
               MIN(snapshot_ts), MAX(snapshot_ts)
        FROM supplemental
    """).fetchall()[0]
    per_snapshot = con.execute("""
        SELECT MIN(n), MAX(n) FROM (SELECT snapshot_ts, COUNT(*) n FROM supplemental GROUP BY 1)
    """).fetchall()[0]
    by_version = con.execute("""
        SELECT metadata_version, COUNT(DISTINCT snapshot_ts) snapshots, COUNT(*) records,
               COUNT(*) FILTER (WHERE station_name IS NOT NULL) matched_records,
               COUNT(*) FILTER (WHERE station_name IS NOT NULL) * 1.0 / COUNT(*) metadata_match_rate,
               MIN(snapshot_ts) first_ts, MAX(snapshot_ts) last_ts
        FROM supplemental GROUP BY 1 ORDER BY 1
    """).df()
    # Envelope station_records must equal rows per snapshot (no rows lost while exploding).
    con.register("missing_tbl", missing[["source_object", "envelope_station_records"]])
    rows_vs_envelope = con.execute("""
        SELECT COUNT(*) FROM (
            SELECT f.source_object, COUNT(s.station_id) n
            FROM bronze_files f LEFT JOIN supplemental s USING (source_object) GROUP BY 1) x
        JOIN missing_tbl m USING (source_object)
        WHERE x.n <> m.envelope_station_records
    """).fetchall()[0][0]

    # --- Fidelity check against Spark-produced Silver rows.
    in_silver = bronze[bronze["in_silver"]].sort_values("filename_ts").reset_index(drop=True)
    idx = sorted({round(i * (len(in_silver) - 1) / (FIDELITY_SAMPLE_SIZE - 1)) for i in range(FIDELITY_SAMPLE_SIZE)})
    sample = in_silver.iloc[idx].copy()
    fid_dir = WORK / "bronze_status_fidelity_sample"
    print(prefetch(sample["source_object"].tolist(), fid_dir))
    sample["local_path"] = [str(download(bucket, o, fid_dir / Path(o).name, h))
                           for o, h in zip(sample["source_object"], sample["md5"])]
    sample["metadata_version"] = [metadata_version_for(t, versions) for t in sample["filename_ts"]]
    transform(con, sample)
    cols = ", ".join(SILVER_COLUMNS)
    ts_list = ", ".join(f"TIMESTAMP '{t}'" for t in sample["filename_ts"])
    run(con, f"CREATE TABLE silver_sample AS SELECT {cols} FROM silver WHERE snapshot_ts IN ({ts_list})")
    fid = con.execute(f"""
        SELECT (SELECT COUNT(*) FROM transformed),
               (SELECT COUNT(*) FROM silver_sample),
               (SELECT COUNT(*) FROM (SELECT {cols} FROM transformed EXCEPT ALL SELECT {cols} FROM silver_sample)),
               (SELECT COUNT(*) FROM (SELECT {cols} FROM silver_sample EXCEPT ALL SELECT {cols} FROM transformed))
    """).fetchall()[0]
    fidelity = {
        "description": "Same local transform applied to Bronze files already processed by Spark; "
                       "all 19 Silver columns compared row by row (EXCEPT ALL both directions).",
        "sample_objects": sample["source_object"].tolist(),
        "metadata_versions_used": sample["metadata_version"].tolist(),
        "local_transform_rows": fid[0],
        "spark_silver_rows": fid[1],
        "rows_only_in_local_transform": fid[2],
        "rows_only_in_spark_silver": fid[3],
        "passed": fid[0] == fid[1] and fid[2] == 0 and fid[3] == 0,
    }
    print(f"Fidelity check: {fidelity}")
    shutil.rmtree(fid_dir, ignore_errors=True)

    manifest = {
        "generated_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        "processing": "Local DuckDB transformation of archived Bronze JSON "
                      "(sql/feedback/00_transform_supplemental_status.sql). Not a Dataproc/Spark Streaming run. "
                      "No GCS objects or original Silver files were modified.",
        "bronze_bucket": BUCKET,
        "bronze_prefix": STATUS_PREFIX,
        "bronze_objects_listed": int(len(bronze)),
        "bronze_bytes_listed": int(bronze["bytes"].sum()),
        "silver_distinct_snapshots": len(silver_set),
        "bronze_objects_already_in_silver": int(bronze["in_silver"].sum()),
        "silver_snapshots_without_bronze_object": silver_not_in_bronze,
        "bronze_objects_missing_from_silver": int(len(missing)),
        "bronze_objects_downloaded": int(len(missing)),
        "bronze_bytes_downloaded": int(missing["bytes"].sum()),
        "envelope_vs_filename_timestamp_mismatches": ts_mismatch,
        "rows_vs_envelope_station_records_mismatches": int(rows_vs_envelope),
        "supplemental_records": stats[0],
        "supplemental_unique_snapshots": stats[1],
        "supplemental_unique_stations": stats[2],
        "supplemental_duplicate_station_snapshot_pairs": stats[3],
        "supplemental_records_without_metadata": stats[4],
        "supplemental_records_missing_capacity": stats[5],
        "supplemental_first_snapshot_utc": str(stats[6]),
        "supplemental_last_snapshot_utc": str(stats[7]),
        "supplemental_min_rows_per_snapshot": per_snapshot[0],
        "supplemental_max_rows_per_snapshot": per_snapshot[1],
        "metadata_versions": versions.assign(collected_at_utc=versions["collected_at_utc"].astype(str)).to_dict("records"),
        "metadata_assignment_rule": "latest archived station_information collected at or before snapshot_ts",
        "supplemental_by_metadata_version": by_version.astype({"first_ts": str, "last_ts": str}).to_dict("records"),
        "transform_fidelity_check": fidelity,
        "supplemental_parquet": str(sup_file),
        "supplemental_parquet_bytes": sup_file.stat().st_size,
    }
    (OUT / "supplemental_processing_manifest.json").write_text(json.dumps(manifest, indent=2, default=str))
    print(json.dumps({k: v for k, v in manifest.items() if k not in ("metadata_versions",)}, indent=2, default=str))
    con.close()


if __name__ == "__main__":
    main()
