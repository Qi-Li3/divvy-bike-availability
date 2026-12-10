"""Post-submission follow-up analysis (instructor feedback).

Runs the DuckDB SQL files in sql/feedback/ (01-13) over:
  * the ORIGINAL committed Silver station status (read-only, 1,578 snapshots),
  * the supplemental snapshots prepared by analysis/prepare_feedback_status.py (/tmp),
  * the cleaned historical trips,
and writes CSV / JSON / PNG / HTML outputs to outputs/feedback_revision/.

It never touches the original Q1-Q8 SQL, outputs, Silver data, GCS or cloud resources.
analysis/run_queries.py still globs only sql/0*.sql (non-recursive), so these files are
not picked up by the original pipeline.

Usage:
  python analysis/prepare_feedback_status.py   # once: builds /tmp supplemental Parquet
  python analysis/run_feedback_analysis.py
"""
from __future__ import annotations

import calendar
import datetime as dt
import json
import os
import subprocess
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd
import pyarrow.dataset as pads
from scipy import stats

import feedback_figures as figs

ROOT = Path(__file__).resolve().parents[1]
SILVER = ROOT / "local_data" / "silver"
SQL_DIR = ROOT / "sql" / "feedback"
OUT = ROOT / "outputs" / "feedback_revision"
WORK = Path(os.environ.get("DIVVY_FEEDBACK_WORKDIR", "/tmp/divvy_feedback"))
SUPPLEMENT = WORK / "supplemental_status" / "supplemental_status.parquet"
MANIFEST = OUT / "supplemental_processing_manifest.json"

MATCHED_MIN_COVERAGE = 0.80   # share of common minute slots, required in each window
MAP_MIN_COVERAGE = 0.80       # share of snapshots, required in Window A and in Window B
TOP_K = (10, 20)
HIST_PERIOD = ("2025-10-01", "2026-09-30")
DEC_PERIOD = ("2025-12-01", "2025-12-31")

# Verified results of the original submission / expected reproduction targets.
EXPECTED = {
    "silver_records": 3_290_130,
    "silver_snapshots": 1_578,
    "trip_rows": 6_171_721,
    "bronze_objects": 1_817,
    "supplemental_snapshots": 239,
    "ranked_stations": 1_176,
    "thresholds": {
        "fixed_le_2": {"valid_obs": 1_787_782, "shortage_obs": 474_032, "stations_100pct": 156, "top20_overlap": 20},
        "relative_10pct": {"valid_obs": 1_787_782, "shortage_obs": 253_774, "stations_100pct": 55, "top20_overlap": 16},
        "relative_15pct": {"valid_obs": 1_787_782, "shortage_obs": 427_174, "stations_100pct": 120, "top20_overlap": 20},
        "relative_20pct": {"valid_obs": 1_787_782, "shortage_obs": 614_878, "stations_100pct": 222, "top20_overlap": 18},
    },
}


# --------------------------------------------------------------------------- helpers
def run(con, sql: str, params=None) -> None:
    (con.execute(sql, params) if params else con.execute(sql)).fetchall()


def df(con, sql: str, params=None) -> pd.DataFrame:
    return (con.execute(sql, params) if params else con.execute(sql)).df()


def scalar(con, sql: str):
    return con.execute(sql).fetchall()[0][0]


def sql_file(stem: str) -> str:
    return (SQL_DIR / f"{stem}.sql").read_text()


def query(con, stem: str, table: str | None = None, params=None) -> pd.DataFrame:
    result = df(con, sql_file(stem), params)
    if table:
        con.register("_tmp_result", result)
        run(con, f"CREATE OR REPLACE TABLE {table} AS SELECT * FROM _tmp_result")
        con.unregister("_tmp_result")
    print(f"{stem}: {len(result)} rows")
    return result


def save_csv(frame: pd.DataFrame, name: str) -> Path:
    path = OUT / name
    frame.to_csv(path, index=False)
    return path


class Checks:
    def __init__(self):
        self.items = []

    def add(self, name: str, passed, expected=None, actual=None, detail: str | None = None):
        passed = bool(passed)
        self.items.append({"check": name, "passed": passed, "expected": expected,
                           "actual": actual, "detail": detail})
        print(f"[{'PASS' if passed else 'FAIL'}] {name}: expected={expected} actual={actual}")
        return passed


def to_native(obj):
    if isinstance(obj, dict):
        return {str(k): to_native(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [to_native(v) for v in obj]
    if isinstance(obj, (np.integer,)):
        return int(obj)
    if isinstance(obj, (np.floating,)):
        return None if np.isnan(obj) else float(obj)
    if isinstance(obj, (np.bool_,)):
        return bool(obj)
    if isinstance(obj, (pd.Timestamp, dt.datetime, dt.date)):
        return str(obj)
    if isinstance(obj, float) and np.isnan(obj):
        return None
    return obj


def write_json(name: str, payload: dict) -> None:
    (OUT / name).write_text(json.dumps(to_native(payload), indent=2, default=str))


# --------------------------------------------------------------------------- setup
def load_metadata_archive() -> pd.DataFrame:
    rows = []
    for path in sorted((WORK / "metadata").glob("stations_*.json")):
        env = json.loads(path.read_text())
        collected = pd.Timestamp(env["collected_at"]).tz_convert("UTC").tz_localize(None)
        version = collected.strftime("%Y-%m-%d")
        for s in env["feed"]["data"]["stations"]:
            rows.append({
                "metadata_version": version,
                "metadata_collected_at_utc": collected,
                "station_id": str(s["station_id"]),
                "short_name": str(s["short_name"]).strip() if s.get("short_name") else None,
                "station_name": s.get("name"),
                "latitude": s.get("lat"),
                "longitude": s.get("lon"),
                "capacity": s.get("capacity"),
            })
    meta = pd.DataFrame(rows)
    if sorted(meta["metadata_version"].unique()) != ["2026-12-06", "2026-12-07", "2026-12-09"]:
        raise FileNotFoundError("Archived metadata missing; run analysis/prepare_feedback_status.py first.")
    return meta


def connect(meta: pd.DataFrame):
    if not SUPPLEMENT.exists():
        raise FileNotFoundError(f"{SUPPLEMENT} not found; run analysis/prepare_feedback_status.py first.")
    (WORK / "duckdb_tmp").mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    run(con, "SET TimeZone='UTC'")
    run(con, f"SET temp_directory='{WORK / 'duckdb_tmp'}'")
    status_glob = str(SILVER / "station_status" / "**" / "*.parquet")
    trips_glob = str(SILVER / "trips" / "**" / "*.parquet")
    run(con, f"CREATE VIEW silver_status AS SELECT * FROM read_parquet('{status_glob}', hive_partitioning=true, union_by_name=true)")
    run(con, f"CREATE VIEW supplemental_status AS SELECT * FROM read_parquet('{SUPPLEMENT}')")
    run(con, f"CREATE VIEW trips AS SELECT * FROM read_parquet('{trips_glob}', hive_partitioning=true, union_by_name=true)")
    con.register("_meta", meta)
    run(con, "CREATE TABLE station_metadata_archive AS SELECT * FROM _meta")
    con.unregister("_meta")
    run(con, sql_file("01_status_views"))
    return con


# --------------------------------------------------------------------------- analyses
def topk_ties(frame: pd.DataFrame, rate_col: str, rank_col: str, k: int) -> dict:
    ordered = frame.sort_values(rank_col)
    cutoff_rate = ordered.iloc[k - 1][rate_col]
    tied = frame[np.isclose(frame[rate_col], cutoff_rate, rtol=0, atol=1e-12)]
    return {"rate_at_cutoff": float(cutoff_rate),
            "stations_with_cutoff_rate": int(len(tied)),
            "tied_stations_inside_top_k": int((tied[rank_col] <= k).sum()),
            "tied_stations_outside_top_k": int((tied[rank_col] > k).sum())}


def stability_metrics(stab: pd.DataFrame, matched_snaps: pd.DataFrame) -> dict:
    elig = stab[stab["eligible"]].copy()
    rho, p_value = stats.spearmanr(elig["rel10_rate_a"], elig["rel10_rate_b"])  # average ranks for ties
    rho_sql_ranks = float(np.corrcoef(elig["avg_rank_a"], elig["avg_rank_b"])[0, 1])
    summary = {
        "primary_rule": "bikes_available * 100 <= capacity * 10",
        "matched_intervals_local": {
            "A": "2026-12-05 23:00 to 2026-12-06 01:00 America/Chicago (end exclusive)",
            "B": "2026-12-08 23:00 to 2026-12-09 01:00 America/Chicago (end exclusive)",
        },
        "slot_definition": "local (hour, minute); at most one collected snapshot per slot per window (earliest kept)",
        "possible_slots": 120,
        "slots_observed_a": int((matched_snaps["observation_window"] == "A").sum()),
        "slots_observed_b": int((matched_snaps["observation_window"] == "B").sum()),
        "common_slots": int(matched_snaps.loc[matched_snaps["observation_window"] == "A", "is_common_slot"].sum()),
        "snapshots_dropped_as_second_in_slot": int((matched_snaps["snapshots_in_slot"] - 1).sum()),
        "coverage_threshold_each_window": MATCHED_MIN_COVERAGE,
        "stations_seen_in_matched_slots": int(len(stab)),
        "exclusions": stab["exclusion_reason"].fillna("eligible").value_counts().to_dict(),
        "eligible_stations": int(len(elig)),
        "spearman_rho": float(rho),
        "spearman_p_value": float(p_value),
        "spearman_from_sql_average_ranks": rho_sql_ranks,
        "pooled_rel10_rate_a": float(elig["rel10_obs_a"].sum() / elig["valid_obs_a"].sum()),
        "pooled_rel10_rate_b": float(elig["rel10_obs_b"].sum() / elig["valid_obs_b"].sum()),
        "valid_obs_a": int(elig["valid_obs_a"].sum()),
        "valid_obs_b": int(elig["valid_obs_b"].sum()),
        "station_rate_change_b_minus_a": {
            "mean": float(elig["rel10_rate_change_b_minus_a"].mean()),
            "median": float(elig["rel10_rate_change_b_minus_a"].median()),
            "mean_absolute": float(elig["rel10_rate_change_b_minus_a"].abs().mean()),
            "stations_abs_change_ge_0_5": int((elig["rel10_rate_change_b_minus_a"].abs() >= 0.5).sum()),
        },
        "stations_zero_rate_both_windows": int(((elig["rel10_rate_a"] == 0) & (elig["rel10_rate_b"] == 0)).sum()),
        "stations_with_any_shortage_a": int((elig["rel10_rate_a"] > 0).sum()),
        "stations_with_any_shortage_b": int((elig["rel10_rate_b"] > 0).sum()),
        "top_k": {},
    }
    for k in TOP_K:
        a = set(elig.loc[elig["rank_a"] <= k, "station_id"])
        b = set(elig.loc[elig["rank_b"] <= k, "station_id"])
        summary["top_k"][f"top{k}"] = {
            "overlap": len(a & b),
            "jaccard": len(a & b) / len(a | b),
            "ties_at_cutoff_a": topk_ties(elig, "rel10_rate_a", "rank_a", k),
            "ties_at_cutoff_b": topk_ties(elig, "rel10_rate_b", "rank_b", k),
        }
    # Tie-aware views: deterministic Top-K cut through large groups of stations tied at 100%.
    full_a = set(elig.loc[elig["rel10_rate_a"] == 1, "station_id"])
    full_b = set(elig.loc[elig["rel10_rate_b"] == 1, "station_id"])
    summary["tie_aware"] = {
        "note": ("Top-K membership inside a tie group is decided by the secondary tie-breaks "
                 "(empty rate, average bikes, capacity, station_id), so Top-K overlap understates "
                 "agreement when many stations tie at 100%. These metrics avoid the arbitrary cut."),
        "stations_100pct_a": len(full_a),
        "stations_100pct_b": len(full_b),
        "stations_100pct_both": len(full_a & full_b),
        "jaccard_100pct_groups": len(full_a & full_b) / len(full_a | full_b) if full_a | full_b else None,
        "share_of_a_100pct_also_100pct_in_b": len(full_a & full_b) / len(full_a) if full_a else None,
    }
    nonzero = elig[(elig["rel10_rate_a"] > 0) | (elig["rel10_rate_b"] > 0)]
    rho_nz, p_nz = stats.spearmanr(nonzero["rel10_rate_a"], nonzero["rel10_rate_b"])
    summary["spearman_excluding_stations_zero_in_both"] = {
        "stations": int(len(nonzero)), "spearman_rho": float(rho_nz), "p_value": float(p_nz)}
    both_top20 = elig[(elig["rank_a"] <= 20) & (elig["rank_b"] <= 20)].sort_values("rank_a")
    high_both = elig[(elig["rel10_rate_a"] >= 0.5) & (elig["rel10_rate_b"] >= 0.5)]
    summary["consistently_high_definition"] = (
        "in the deterministic Top 20 of both matched windows; secondary list: relative shortage "
        "rate >= 50% in both matched windows (heuristic cut-off)")
    summary["stations_top20_both_windows"] = both_top20[
        ["station_id", "station_name", "capacity_a", "rank_a", "rank_b", "rel10_rate_a", "rel10_rate_b"]
    ].to_dict("records")
    summary["stations_rate_ge_50pct_both_windows"] = int(len(high_both))
    summary["stations_rate_ge_50pct_both_windows_list"] = high_both.sort_values(
        ["rel10_rate_a", "rel10_rate_b", "station_id"], ascending=[False, False, True])[
        ["station_id", "station_name", "capacity_a", "rel10_rate_a", "rel10_rate_b"]].to_dict("records")
    summary["interpretation_limits"] = [
        "Two single two-hour late-evening intervals (a Saturday night into Sunday, and a Tuesday night "
        "into Wednesday, local time); they cannot establish a recurring weekly or weekday pattern.",
        "Rates in a 2-hour window are coarse (at most ~one observation per common minute slot per station).",
    ]
    return summary


# --------------------------------------------------------------------------- independent checks
def pandas_original_threshold_check(meta: pd.DataFrame) -> dict:
    """Recompute original threshold counts with pyarrow/pandas (no DuckDB)."""
    dataset = pads.dataset(str(SILVER / "station_status"), format="parquet", partitioning="hive")
    table = dataset.to_table(columns=["station_id", "capacity", "bikes_available", "is_valid_snapshot"])
    frame = table.to_pandas()
    m7 = meta[meta["metadata_version"] == "2026-12-07"]
    coded = set(m7.loc[m7["short_name"].fillna("").str.strip() != "", "station_id"])
    elig = frame[frame["is_valid_snapshot"].fillna(False) & frame["station_id"].isin(coded)
                 & (frame["capacity"] > 2)]
    b, c = elig["bikes_available"], elig["capacity"]
    out = {"rows_read": int(len(frame)), "valid_obs": int(len(elig)),
           "fixed_le_2": int((b <= 2).sum()),
           "relative_10pct": int((b * 100 <= c * 10).sum()),
           "relative_15pct": int((b * 100 <= c * 15).sum()),
           "relative_20pct": int((b * 100 <= c * 20).sum())}
    g = elig.assign(rel10=(b * 100 <= c * 10)).groupby("station_id")
    st = g.agg(n=("rel10", "size"), s=("rel10", "sum"))
    st = st[st["n"] >= 10]
    out["ranked_stations"] = int(len(st))
    out["relative_10pct_stations_100pct"] = int((st["s"] == st["n"]).sum())
    return out


def pandas_extended_check(meta: pd.DataFrame) -> dict:
    """Recompute the extended relative-10% totals per window with pandas (no DuckDB)."""
    cols = ["station_id", "snapshot_ts", "capacity", "bikes_available", "is_valid_snapshot"]
    silver = pads.dataset(str(SILVER / "station_status"), format="parquet", partitioning="hive").to_table(columns=cols).to_pandas()
    sup = pd.read_parquet(SUPPLEMENT, columns=cols)
    frame = pd.concat([silver, sup], ignore_index=True)
    versions = (meta[["metadata_version", "metadata_collected_at_utc"]].drop_duplicates()
                .sort_values("metadata_collected_at_utc"))
    ts = pd.to_datetime(frame["snapshot_ts"])
    frame["metadata_version"] = None
    for _, v in versions.iterrows():  # latest metadata at or before snapshot
        frame.loc[ts >= v["metadata_collected_at_utc"], "metadata_version"] = v["metadata_version"]
    coded = meta[meta["short_name"].fillna("").str.strip() != ""][["metadata_version", "station_id"]]
    coded = coded.assign(is_coded=True)
    frame = frame.merge(coded, on=["metadata_version", "station_id"], how="left")
    frame["is_coded"] = frame["is_coded"].fillna(False).astype(bool)
    frame["window"] = np.where(ts < pd.Timestamp("2026-12-08"), "A", "B")
    elig = frame[frame["is_valid_snapshot"].fillna(False) & frame["is_coded"] & (frame["capacity"] > 2)]
    rel = elig["bikes_available"] * 100 <= elig["capacity"] * 10
    out = {"combined_rows": int(len(frame)),
           "duplicate_pairs": int(frame.duplicated(["station_id", "snapshot_ts"]).sum())}
    for w in ("A", "B"):
        mask = elig["window"] == w
        out[f"window_{w}_valid_obs"] = int(mask.sum())
        out[f"window_{w}_rel10_obs"] = int(rel[mask].sum())
    return out


# --------------------------------------------------------------------------- main
def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    checks = Checks()
    meta = load_metadata_archive()
    manifest = json.loads(MANIFEST.read_text())
    con = connect(meta)

    # ---------------- 1. Capacity-relative sensitivity on ORIGINAL Silver
    ranking = query(con, "02_capacity_relative_station_ranking", "fb_capacity_relative_station_ranking")
    thresholds = query(con, "03_shortage_threshold_comparison", "fb_shortage_threshold_comparison")
    save_csv(ranking, "capacity_relative_station_ranking.csv")
    save_csv(thresholds, "shortage_threshold_comparison.csv")

    # ---------------- 2. Extended coverage
    coverage = query(con, "04_collection_coverage_by_day", "fb_collection_coverage_by_day")
    gaps = query(con, "05_collection_gaps", "fb_collection_gaps")
    save_csv(coverage, "collection_coverage_by_day.csv")
    save_csv(gaps, "collection_gaps.csv")
    hourly_snaps = df(con, """
        SELECT date_trunc('hour', local_ts) AS local_hour_start, data_source,
               COUNT(DISTINCT snapshot_ts) AS snapshots
        FROM status_extended GROUP BY 1, 2 ORDER BY 1, 2""")

    # ---------------- 3. Multi-window comparison and matched-time stability
    matched = query(con, "06_matched_time_snapshots", "fb_matched_time_snapshots")
    save_csv(matched, "matched_time_snapshots.csv")
    windows = query(con, "07_window_shortage_comparison", "fb_window_shortage_comparison")
    save_csv(windows, "window_shortage_comparison.csv")
    window_rank = query(con, "08_window_station_ranking", "fb_window_station_ranking")
    save_csv(window_rank, "window_station_ranking.csv")
    stab = query(con, "09_matched_window_station_rates", "fb_matched_window_station_rates",
                 {"min_coverage": MATCHED_MIN_COVERAGE})
    stab["top20_both_windows"] = stab["eligible"] & (stab["rank_a"] <= 20) & (stab["rank_b"] <= 20)
    stab["rate_ge_50pct_both_windows"] = stab["eligible"] & (stab["rel10_rate_a"] >= 0.5) & (stab["rel10_rate_b"] >= 0.5)
    save_csv(stab, "station_shortage_stability.csv")
    stability = stability_metrics(stab, matched)
    write_json("station_stability_summary.json", stability)

    # ---------------- 4. Hourly
    hourly = query(con, "10_hourly_shortage_comparison", "fb_hourly_shortage_comparison")
    save_csv(hourly, "hourly_shortage_comparison.csv")

    # ---------------- 5. Historical demand
    hist = query(con, "11_daytype_hourly_demand", None, {"period_start": HIST_PERIOD[0], "period_end": HIST_PERIOD[1]})
    dec = query(con, "11_daytype_hourly_demand", None, {"period_start": DEC_PERIOD[0], "period_end": DEC_PERIOD[1]})
    monthly = query(con, "12_monthly_demand")
    save_csv(hist, "historical_weekday_weekend_demand.csv")
    save_csv(dec, "december_weekday_weekend_demand.csv")
    save_csv(monthly, "historical_monthly_demand.csv")

    # ---------------- 6. Extended ranking and map data
    ext_rank = query(con, "13_extended_station_ranking", "fb_extended_station_ranking",
                     {"min_coverage": MAP_MIN_COVERAGE})
    save_csv(ext_rank, "extended_station_ranking.csv")
    map_cols = ["rel10_rank", "station_id", "station_name", "latitude", "longitude", "capacity",
                "capacity_changed", "valid_obs", "valid_obs_a", "valid_obs_b", "total_snapshots",
                "observation_coverage", "observation_coverage_a", "observation_coverage_b",
                "rel10_shortage_rate", "rel10_shortage_rate_a", "rel10_shortage_rate_b",
                "empty_rate", "fixed_shortage_rate", "map_eligible"]
    map_data = ext_rank[map_cols].copy()
    map_data["is_top20"] = map_data["rel10_rank"].le(20).fillna(False)
    map_data["map_layer"] = np.where(map_data["is_top20"], "top20_highlight",
                                     np.where(map_data["map_eligible"], "eligible_background",
                                              "excluded_low_coverage"))
    save_csv(map_data, "station_shortage_map_data.csv")

    # ---------------- Extended integrity
    integ = df(con, """
        SELECT COUNT(*) AS rows, COUNT(DISTINCT snapshot_ts) AS snapshots,
               COUNT(DISTINCT station_id) AS stations,
               COUNT(*) - COUNT(DISTINCT (station_id, snapshot_ts)) AS duplicate_pairs,
               COUNT(*) FILTER (WHERE data_source = 'silver_committed') AS silver_rows,
               COUNT(*) FILTER (WHERE data_source = 'bronze_local_supplement') AS supplement_rows,
               COUNT(DISTINCT snapshot_ts) FILTER (WHERE data_source = 'silver_committed') AS silver_snapshots,
               COUNT(DISTINCT snapshot_ts) FILTER (WHERE data_source = 'bronze_local_supplement') AS supplement_snapshots
        FROM status_extended""").iloc[0].to_dict()
    per_window = df(con, """
        WITH per_snap AS (
            SELECT observation_window, snapshot_ts, COUNT(*) AS n FROM status_extended GROUP BY 1, 2)
        SELECT e.observation_window,
               COUNT(DISTINCT e.snapshot_ts) AS snapshots,
               COUNT(*) AS records,
               MIN(e.snapshot_ts) AS first_utc, MAX(e.snapshot_ts) AS last_utc,
               MIN(e.local_ts) AS first_local, MAX(e.local_ts) AS last_local,
               epoch(MAX(e.snapshot_ts) - MIN(e.snapshot_ts)) / 3600.0 AS span_hours,
               COUNT(DISTINCT date_trunc('minute', e.snapshot_ts)) AS observed_minute_slots,
               date_diff('minute', date_trunc('minute', MIN(e.snapshot_ts)), date_trunc('minute', MAX(e.snapshot_ts))) + 1 AS expected_minute_slots,
               string_agg(DISTINCT e.metadata_version, ',') AS metadata_versions,
               COUNT(*) FILTER (WHERE e.metadata_capacity IS NOT NULL OR e.station_name IS NOT NULL) * 1.0 / COUNT(*) AS rows_matched_to_metadata_rate,
               COUNT(*) FILTER (WHERE e.short_name IS NOT NULL OR e.metadata_capacity IS NOT NULL) * 1.0 / COUNT(*) AS rows_matched_to_window_metadata_rate,
               (SELECT MIN(n) FROM per_snap p WHERE p.observation_window = e.observation_window) AS min_rows_per_snapshot,
               (SELECT MAX(n) FROM per_snap p WHERE p.observation_window = e.observation_window) AS max_rows_per_snapshot,
               COUNT(*) FILTER (WHERE e.capacity IS NULL) AS rows_missing_capacity,
               COUNT(*) FILTER (WHERE e.capacity <= 0) AS rows_nonpositive_capacity,
               COUNT(*) FILTER (WHERE e.is_coded AND e.capacity <= 2) AS coded_rows_capacity_le_2,
               COUNT(*) FILTER (WHERE e.capacity IS DISTINCT FROM e.metadata_capacity) AS rows_capacity_differs_from_metadata,
               COUNT(*) FILTER (WHERE e.is_coded) AS coded_rows,
               COUNT(DISTINCT e.station_id) FILTER (WHERE e.is_coded) AS coded_stations,
               COUNT(*) FILTER (WHERE e.is_stale_report) * 1.0 / COUNT(*) AS stale_share_all_rows,
               COUNT(*) FILTER (WHERE e.is_coded AND e.is_stale_report) * 1.0 / NULLIF(COUNT(*) FILTER (WHERE e.is_coded), 0) AS stale_share_coded_rows,
               COUNT(*) FILTER (WHERE e.is_coded AND e.is_installed = 1) * 1.0 / NULLIF(COUNT(*) FILTER (WHERE e.is_coded), 0) AS installed_share_coded_rows,
               COUNT(*) FILTER (WHERE e.is_coded AND e.is_renting = 1) * 1.0 / NULLIF(COUNT(*) FILTER (WHERE e.is_coded), 0) AS renting_share_coded_rows,
               COUNT(*) FILTER (WHERE e.is_valid_snapshot) AS valid_rows_all_feed,
               COUNT(*) FILTER (WHERE e.eligible_obs) AS eligible_obs,
               COUNT(*) FILTER (WHERE e.eligible_obs) * 1.0 / NULLIF(COUNT(*) FILTER (WHERE e.is_coded), 0) AS eligible_share_coded_rows
        FROM status_extended e
        GROUP BY e.observation_window ORDER BY 1""")
    between = gaps[gaps["is_between_windows"]]
    within = gaps[~gaps["is_between_windows"]]
    integrity = {
        "processing_note": ("Window A after 2026-12-07 07:27:01 UTC and all of Window B were transformed locally "
                            "from archived Bronze JSON with DuckDB (sql/feedback/00_transform_supplemental_status.sql), "
                            "not by a new Dataproc Spark Structured Streaming run. Supplemental Parquet is kept in "
                            f"{SUPPLEMENT.parent} (not in Git, not in the Silver directory); original Silver and "
                            "supplement are combined only through a DuckDB view."),
        "bronze_objects_listed": manifest["bronze_objects_listed"],
        "bronze_objects_already_in_silver": manifest["bronze_objects_already_in_silver"],
        "bronze_objects_processed_locally": manifest["bronze_objects_downloaded"],
        "envelope_vs_filename_timestamp_mismatches": manifest["envelope_vs_filename_timestamp_mismatches"],
        "transform_fidelity_check": manifest["transform_fidelity_check"],
        "original_silver": {"records": integ["silver_rows"], "snapshots": integ["silver_snapshots"]},
        "supplemental": {"records": integ["supplement_rows"], "snapshots": integ["supplement_snapshots"],
                         "records_without_metadata": manifest["supplemental_records_without_metadata"],
                         "records_missing_capacity": manifest["supplemental_records_missing_capacity"],
                         "by_metadata_version": manifest["supplemental_by_metadata_version"]},
        "combined": {"records": integ["rows"], "unique_snapshots": integ["snapshots"],
                     "unique_station_ids": integ["stations"],
                     "duplicate_station_snapshot_pairs": integ["duplicate_pairs"]},
        "windows": per_window.to_dict("records"),
        "collection_gaps_over_120s_within_windows": within.to_dict("records"),
        "collection_interruption_between_windows": between.to_dict("records"),
        "metadata_versions_used": {"original_analysis": "2026-12-07 (identical content to 2026-12-06)",
                                   "extended_analysis": "ASOF: latest archived metadata collected at or before each snapshot"},
        "description_caveat": ("Observed snapshots in two separate windows with a collection interruption between "
                               "them; this is not continuous multi-day monitoring."),
    }
    write_json("extended_data_integrity.json", integrity)

    # ---------------- Figures
    fig_status = figs.make_all(OUT, WORK, thresholds=thresholds, ranking=ranking, hourly_snaps=hourly_snaps,
                               gaps=gaps, stab=stab, stability=stability, hourly=hourly, hist=hist, dec=dec,
                               map_data=map_data, windows=windows)

    # ---------------- Validation
    validate(con, checks, meta, manifest, ranking, thresholds, coverage, gaps, matched, windows, stab,
             stability, hourly, hist, dec, monthly, ext_rank, map_data, integrity, fig_status)
    con.close()


def validate(con, checks, meta, manifest, ranking, thresholds, coverage, gaps, matched, windows, stab,
             stability, hourly, hist, dec, monthly, ext_rank, map_data, integrity, fig_status) -> None:
    # Original data unchanged
    checks.add("original_silver_record_count", scalar(con, "SELECT COUNT(*) FROM silver_status") == EXPECTED["silver_records"],
               EXPECTED["silver_records"], int(scalar(con, "SELECT COUNT(*) FROM silver_status")))
    checks.add("original_silver_snapshot_count", scalar(con, "SELECT COUNT(DISTINCT snapshot_ts) FROM silver_status") == EXPECTED["silver_snapshots"],
               EXPECTED["silver_snapshots"], int(scalar(con, "SELECT COUNT(DISTINCT snapshot_ts) FROM silver_status")))
    trip_rows, trip_ids = con.execute("SELECT COUNT(*), COUNT(DISTINCT ride_id) FROM trips").fetchall()[0]
    checks.add("historical_trip_count", trip_rows == EXPECTED["trip_rows"] and trip_ids == EXPECTED["trip_rows"],
               {"rows": EXPECTED["trip_rows"], "unique_ride_ids": EXPECTED["trip_rows"]},
               {"rows": int(trip_rows), "unique_ride_ids": int(trip_ids)})

    # Metadata
    m6 = meta[meta.metadata_version == "2026-12-06"].drop(columns=["metadata_version", "metadata_collected_at_utc"]).sort_values("station_id").reset_index(drop=True)
    m7 = meta[meta.metadata_version == "2026-12-07"].drop(columns=["metadata_version", "metadata_collected_at_utc"]).sort_values("station_id").reset_index(drop=True)
    checks.add("dec06_dec07_metadata_identical", m6.equals(m7), True, bool(m6.equals(m7)),
               "Justifies using 2026-12-07 metadata for all original Silver snapshots.")
    coded7 = int((m7["short_name"].fillna("") != "").sum())
    checks.add("dec07_coded_operational_locations", coded7 == 1184, 1184, coded7)
    silver_ids = set(df(con, "SELECT DISTINCT station_id FROM silver_status")["station_id"])
    checks.add("dec07_station_ids_match_silver", set(m7["station_id"]) == silver_ids, 2085,
               {"dec07": int(m7["station_id"].nunique()), "silver": len(silver_ids),
                "symmetric_difference": len(set(m7["station_id"]) ^ silver_ids)})
    cap_le2 = int(((m7["short_name"].fillna("") != "") & (m7["capacity"] <= 2)).sum())
    checks.add("coded_locations_with_capacity_le_2_dec07", True, "reported", cap_le2,
               "Informational: tiny racks are excluded by the explicit capacity > 2 filter regardless.")

    # Threshold reproduction
    for _, row in thresholds.iterrows():
        exp = EXPECTED["thresholds"][row["rule"]]
        act = {"valid_obs": int(row["valid_obs"]), "shortage_obs": int(row["shortage_obs"]),
               "stations_100pct": int(row["stations_100pct_shortage"]), "top20_overlap": int(row["top20_overlap_with_fixed"])}
        checks.add(f"threshold_reproduction_{row['rule']}", act == exp, exp, act)
    checks.add("ranked_stations_min10_obs", len(ranking) == EXPECTED["ranked_stations"], EXPECTED["ranked_stations"], int(len(ranking)))
    counts = thresholds.set_index("rule")["shortage_obs"]
    checks.add("relative_counts_monotonic_10_15_20",
               counts["relative_10pct"] < counts["relative_15pct"] < counts["relative_20pct"],
               "rel10 < rel15 < rel20", [int(counts[r]) for r in ("relative_10pct", "relative_15pct", "relative_20pct")])
    st_mono = bool(((ranking.rel10_shortage_obs <= ranking.rel15_shortage_obs) & (ranking.rel15_shortage_obs <= ranking.rel20_shortage_obs)).all())
    checks.add("relative_counts_monotonic_per_station", st_mono, True, st_mono)
    fixed_matches = scalar(con, """SELECT COUNT(*) FROM status_original
                                   WHERE eligible_obs AND fixed_flag IS DISTINCT FROM shortage_flag""")
    checks.add("fixed_flag_equals_original_shortage_flag", fixed_matches == 0, 0, int(fixed_matches))
    # Original Q1 order reproduced by the fixed-rule ranking
    q1 = pd.read_csv(ROOT / "outputs" / "01_station_shortage_rank.csv", dtype={"station_id": str})
    ours = ranking.sort_values("fixed_rank")["station_id"].astype(str).tolist()
    checks.add("fixed_rank_reproduces_original_q1_order", ours == q1["station_id"].tolist(), int(len(q1)),
               {"rows": len(ours), "identical_order": ours == q1["station_id"].tolist()})
    q2 = pd.read_csv(ROOT / "outputs" / "02_shortage_by_hour.csv")
    ours_h = hourly[(hourly.dataset == "original_silver") & (hourly.rule == "fixed_le_2")][["local_hour", "valid_obs", "shortage_obs"]]
    merged = q2.merge(ours_h, on="local_hour")
    same_h = len(merged) == 24 and (merged.valid_snapshots == merged.valid_obs).all() and (merged.shortage_snapshots == merged.shortage_obs).all()
    checks.add("original_hourly_fixed_reproduces_q2", same_h, "24 hours identical to outputs/02_shortage_by_hour.csv", bool(same_h))

    # Independent pandas recomputation
    pdc = pandas_original_threshold_check(meta)
    sql_vals = {"valid_obs": int(thresholds.valid_obs.iloc[0]), **{r: int(counts[r]) for r in counts.index},
                "ranked_stations": int(len(ranking)),
                "relative_10pct_stations_100pct": int(thresholds.set_index("rule").loc["relative_10pct", "stations_100pct_shortage"])}
    pd_vals = {k: pdc[k] for k in sql_vals}
    checks.add("independent_pandas_original_threshold_aggregates", pd_vals == sql_vals, sql_vals, pd_vals,
               "pyarrow/pandas recomputation from Silver Parquet and the raw Dec 7 metadata JSON (no DuckDB).")
    pde = pandas_extended_check(meta)
    w = windows[windows.comparison == "full_window"].set_index("observation_window")
    sql_ext = {"window_A_valid_obs": int(w.loc["A", "valid_obs"]), "window_A_rel10_obs": int(w.loc["A", "rel10_shortage_obs"]),
               "window_B_valid_obs": int(w.loc["B", "valid_obs"]), "window_B_rel10_obs": int(w.loc["B", "rel10_shortage_obs"])}
    pd_ext = {k: pde[k] for k in sql_ext}
    checks.add("independent_pandas_extended_rel10_by_window", pd_ext == sql_ext, sql_ext, pd_ext,
               "pandas recomputation with Python-side ASOF metadata assignment.")

    # Extended data
    comb = integrity["combined"]
    checks.add("supplemental_snapshots_reconcile", manifest["bronze_objects_listed"] == EXPECTED["bronze_objects"]
               and manifest["bronze_objects_already_in_silver"] + manifest["bronze_objects_downloaded"] == manifest["bronze_objects_listed"]
               and manifest["supplemental_unique_snapshots"] == manifest["bronze_objects_downloaded"] == EXPECTED["supplemental_snapshots"],
               {"bronze": 1817, "in_silver": 1578, "processed": 239},
               {"bronze": manifest["bronze_objects_listed"], "in_silver": manifest["bronze_objects_already_in_silver"],
                "processed": manifest["bronze_objects_downloaded"], "supplemental_snapshots": manifest["supplemental_unique_snapshots"]})
    checks.add("envelope_timestamps_match_filenames", manifest["envelope_vs_filename_timestamp_mismatches"] == 0, 0,
               manifest["envelope_vs_filename_timestamp_mismatches"])
    checks.add("supplement_rows_match_envelope_station_records", manifest["rows_vs_envelope_station_records_mismatches"] == 0, 0,
               manifest["rows_vs_envelope_station_records_mismatches"])
    checks.add("local_transform_fidelity_vs_spark_silver", manifest["transform_fidelity_check"]["passed"], True,
               {k: manifest["transform_fidelity_check"][k] for k in ("local_transform_rows", "spark_silver_rows",
                "rows_only_in_local_transform", "rows_only_in_spark_silver")})
    checks.add("combined_unique_snapshots", comb["unique_snapshots"] == EXPECTED["bronze_objects"], EXPECTED["bronze_objects"], comb["unique_snapshots"])
    checks.add("combined_no_duplicate_station_snapshot_pairs", comb["duplicate_station_snapshot_pairs"] == 0
               and pde["duplicate_pairs"] == 0, 0, {"duckdb": comb["duplicate_station_snapshot_pairs"], "pandas": pde["duplicate_pairs"]})
    checks.add("combined_records_reconcile", comb["records"] == EXPECTED["silver_records"] + manifest["supplemental_records"] == pde["combined_rows"],
               EXPECTED["silver_records"] + manifest["supplemental_records"], {"duckdb": comb["records"], "pandas": pde["combined_rows"]})
    win = {r["observation_window"]: r for r in integrity["windows"]}
    checks.add("window_snapshot_counts", win["A"]["snapshots"] == 1655 and win["B"]["snapshots"] == 162,
               {"A": 1655, "B": 162}, {"A": win["A"]["snapshots"], "B": win["B"]["snapshots"]})
    checks.add("coverage_by_day_reconciles", int(coverage.snapshots.sum()) == comb["unique_snapshots"]
               and int(coverage.silver_committed_snapshots.sum()) == EXPECTED["silver_snapshots"],
               {"snapshots": comb["unique_snapshots"], "silver": 1578},
               {"snapshots": int(coverage.snapshots.sum()), "silver": int(coverage.silver_committed_snapshots.sum())})
    checks.add("metadata_match_rate_each_window", all(abs(win[x]["rows_matched_to_window_metadata_rate"] - 1) < 1e-12 for x in "AB"),
               1.0, {x: win[x]["rows_matched_to_window_metadata_rate"] for x in "AB"})
    checks.add("station_rows_per_snapshot", win["A"]["min_rows_per_snapshot"] == win["A"]["max_rows_per_snapshot"] == 2085
               and win["B"]["min_rows_per_snapshot"] == win["B"]["max_rows_per_snapshot"] == 2086,
               {"A": 2085, "B": 2086},
               {x: (win[x]["min_rows_per_snapshot"], win[x]["max_rows_per_snapshot"]) for x in "AB"})
    checks.add("no_missing_or_invalid_capacity", all(win[x]["rows_missing_capacity"] == 0 and win[x]["rows_nonpositive_capacity"] == 0 for x in "AB"),
               0, {x: (win[x]["rows_missing_capacity"], win[x]["rows_nonpositive_capacity"]) for x in "AB"})
    checks.add("row_capacity_equals_assigned_metadata_capacity", all(win[x]["rows_capacity_differs_from_metadata"] == 0 for x in "AB"),
               0, {x: win[x]["rows_capacity_differs_from_metadata"] for x in "AB"})
    between = gaps[gaps.is_between_windows]
    checks.add("single_interruption_between_windows", len(between) == 1, "1 gap, about 43.8 h",
               {"gaps": int(len(between)), "hours": float(between.gap_hours.iloc[0]) if len(between) else None})

    # Hourly reconciliation
    ok_h = True
    totals = {"original_silver": ("status_original", None), "extended_all": ("status_extended", None),
              "extended_window_A": ("status_extended", "A"), "extended_window_B": ("status_extended", "B")}
    detail = {}
    for ds, (view, wnd) in totals.items():
        cond = f"AND observation_window = '{wnd}'" if wnd else ""
        v, f_, r_ = con.execute(f"SELECT COUNT(*), COUNT(*) FILTER (WHERE fixed_flag), COUNT(*) FILTER (WHERE rel10_flag) FROM {view} WHERE eligible_obs {cond}").fetchall()[0]
        h = hourly[hourly.dataset == ds]
        hv_f = h[h.rule == "fixed_le_2"]; hv_r = h[h.rule == "relative_10pct"]
        good = hv_f.valid_obs.sum() == v == hv_r.valid_obs.sum() and hv_f.shortage_obs.sum() == f_ and hv_r.shortage_obs.sum() == r_
        detail[ds] = {"valid_obs": int(v), "fixed": int(f_), "rel10": int(r_), "hourly_sums_match": bool(good)}
        ok_h &= bool(good)
    checks.add("hourly_aggregates_reconcile_with_totals", ok_h, True, detail)

    # Matched-window stability
    ma = matched[matched.is_common_slot]
    same_slots = sorted(zip(ma[ma.observation_window == "A"].slot_hour, ma[ma.observation_window == "A"].slot_minute)) == \
        sorted(zip(ma[ma.observation_window == "B"].slot_hour, ma[ma.observation_window == "B"].slot_minute))
    max_one = bool((matched.groupby(["observation_window", "slot_hour", "slot_minute"]).size() == 1).all())
    checks.add("matched_windows_use_identical_common_slots", same_slots and max_one, True,
               {"identical_slot_sets": bool(same_slots), "max_one_snapshot_per_slot": max_one,
                "common_slots": stability["common_slots"]})
    elig = stab[stab.eligible]
    comparable = bool((elig.capacity_a == elig.capacity_b).all() and (elig.capacity_a > 2).all()
                      and (elig.coverage_a >= MATCHED_MIN_COVERAGE).all() and (elig.coverage_b >= MATCHED_MIN_COVERAGE).all()
                      and elig.coded_a.all() and elig.coded_b.all())
    checks.add("matched_stations_comparable", comparable, True,
               {"eligible_stations": int(len(elig)), "coverage_threshold": MATCHED_MIN_COVERAGE})
    checks.add("spearman_scipy_equals_sql_average_rank_pearson",
               abs(stability["spearman_rho"] - stability["spearman_from_sql_average_ranks"]) < 1e-9,
               stability["spearman_rho"], stability["spearman_from_sql_average_ranks"])

    # Historical demand
    def day_counts(start, end):
        d0, d1 = dt.date.fromisoformat(start), dt.date.fromisoformat(end)
        days = [d0 + dt.timedelta(n) for n in range((d1 - d0).days + 1)]
        return {"weekday": sum(d.weekday() < 5 for d in days), "weekend": sum(d.weekday() >= 5 for d in days)}
    for label, frame, period in (("historical", hist, HIST_PERIOD), ("december_2025", dec, DEC_PERIOD)):
        py_days = day_counts(*period)
        sql_days = frame.groupby("day_type")["calendar_days"].first().astype(int).to_dict()
        in_period = scalar(con, f"""SELECT COUNT(*) FROM trips WHERE CAST(timezone('America/Chicago', started_at AT TIME ZONE 'UTC') AS DATE)
                                    BETWEEN DATE '{period[0]}' AND DATE '{period[1]}'""")
        recon = int(frame.departures.sum()) == int(in_period)
        avg_ok = np.allclose(frame.avg_daily_departures, frame.departures / frame.calendar_days)
        checks.add(f"{label}_demand_denominators_and_counts", sql_days == py_days and recon and avg_ok,
                   {"calendar_days": py_days, "departures": int(in_period)},
                   {"calendar_days": sql_days, "departures": int(frame.departures.sum()), "avg_matches": bool(avg_ok)})
    excluded = int(trip_rows) - int(hist.departures.sum())
    checks.add("trips_outside_complete_months_reported", True, "reported", excluded,
               "Trips whose Chicago local start date is outside 2025-10-01..2026-09-30 (boundary dates).")
    checks.add("monthly_demand_reconciles", int(monthly.departures.sum()) == int(hist.departures.sum()) and len(monthly) == 12,
               int(hist.departures.sum()), int(monthly.departures.sum()))

    # Map
    top = map_data[map_data.is_top20]
    rk = ext_rank.set_index("station_id")
    in_rank = all(sid in rk.index and rk.loc[sid, "rel10_rank"] == r for sid, r in zip(top.station_id, top.rel10_rank))
    coords = bool(top.latitude.between(41.5, 42.2).all() and top.longitude.between(-88.1, -87.4).all()
                  and top.latitude.notna().all() and top.longitude.notna().all())
    checks.add("map_top20_in_ranking_with_valid_coordinates", len(top) == 20 and in_rank and coords, 20,
               {"top20": int(len(top)), "match_ranking": bool(in_rank), "valid_coordinates": coords})
    meta_coord = meta.merge(top[["station_id", "latitude", "longitude"]], on="station_id", suffixes=("_meta", ""))
    coord_match = bool(len(meta_coord) > 0 and np.allclose(meta_coord.latitude_meta, meta_coord.latitude)
                       and np.allclose(meta_coord.longitude_meta, meta_coord.longitude))
    checks.add("map_coordinates_match_archived_metadata", coord_match, True, coord_match)
    checks.add("map_top20_meet_coverage_threshold_each_window",
               bool((top.observation_coverage_a >= MAP_MIN_COVERAGE).all() and (top.observation_coverage_b >= MAP_MIN_COVERAGE).all()),
               f">= {MAP_MIN_COVERAGE} in A and in B",
               {"min_a": float(top.observation_coverage_a.min()), "min_b": float(top.observation_coverage_b.min())})
    elig_map = map_data[map_data.map_eligible]
    tied_top = int((elig_map.rel10_shortage_rate == top.rel10_shortage_rate.min()).sum())
    checks.add("map_top20_tie_disclosure", True, "reported",
               {"rate_at_rank_20": float(top.rel10_shortage_rate.min()), "eligible_stations_with_that_rate": tied_top})

    # Files
    for name, ok in fig_status.items():
        checks.add(f"figure_{name}", ok["ok"], "non-empty, readable", ok.get("detail"))
    csv_ok = {}
    for path in sorted(OUT.glob("*.csv")):
        try:
            csv_ok[path.name] = len(pd.read_csv(path)) > 0
        except Exception as exc:  # noqa: BLE001
            csv_ok[path.name] = f"error: {type(exc).__name__}"
    checks.add("all_csv_outputs_nonempty_readable", all(v is True for v in csv_ok.values()), True, csv_ok)

    # Original project untouched
    protected = ["sql/01_station_shortage_rank.sql", "sql/02_shortage_by_hour.sql", "sql/03_shortage_episodes.sql",
                 "sql/04_trip_demand_by_station_hour.sql", "sql/05_demand_vs_shortage.sql",
                 "sql/06_member_casual_patterns.sql", "sql/07_data_quality.sql", "sql/08_availability_distribution.sql",
                 "analysis/run_queries.py", "spark", "collector", "infra", "presentation", "outputs/metrics.json"]
    protected += [str(p.relative_to(ROOT)) for p in (ROOT / "outputs").glob("*") if p.is_file()]
    diff = subprocess.run(["git", "status", "--porcelain", "--", *protected], cwd=ROOT, capture_output=True, text=True)
    checks.add("original_artifacts_unchanged_in_git", diff.returncode == 0 and diff.stdout.strip() == "", "",
               diff.stdout.strip() or "clean")
    original_glob = [p.name for p in sorted((ROOT / "sql").glob("0*.sql"))]
    expected_glob = [f"0{i}_" for i in range(1, 9)]
    checks.add("run_queries_glob_still_only_q1_q8", len(original_glob) == 8 and all(n.startswith(e) for n, e in zip(original_glob, expected_glob)),
               "sql/01..08 only", original_glob)

    summary = {
        "generated_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        "checks_total": len(checks.items),
        "checks_passed": sum(c["passed"] for c in checks.items),
        "checks_failed": [c["check"] for c in checks.items if not c["passed"]],
        "all_checks_passed": all(c["passed"] for c in checks.items),
        "checks": checks.items,
    }
    write_json("validation_summary.json", summary)
    print(f"Validation: {summary['checks_passed']}/{summary['checks_total']} passed; failed: {summary['checks_failed']}")


if __name__ == "__main__":
    main()
