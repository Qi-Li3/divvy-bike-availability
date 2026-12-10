"""Historical station availability extension: CityBikes October 2026 Divvy dump.

Third-party data: "Bike-share data by CityBikes contributors and available from
https://data.citybik.es." Licensed under ODbL v1.0 (see docs/citybikes_history.md).

The dump stores inventory-CHANGE events (a row only when bikes/free changes), not regular
snapshots, so shortage is estimated as a TIME-WEIGHTED share: valid shortage duration / valid
observed duration, using state-persistence intervals between successive events
(LEAD over all events), a 6 h carry-forward cap (sensitivity: 1 h, 24 h, uncapped), and
hour-boundary splitting. All substantive logic is in sql/citybikes/*.sql (DuckDB).

Usage:  python analysis/run_citybikes_analysis.py
Data:   /tmp/divvy_citybikes/202610-divvy-stats.parquet (downloaded with curl if missing)
Writes: outputs/citybikes_history/  (aggregate derivative outputs only; no raw data)
"""
from __future__ import annotations

import datetime as dt
import json
import os
import re
import subprocess
from pathlib import Path
from zoneinfo import ZoneInfo

import duckdb
import numpy as np
import pandas as pd
from scipy import stats

import citybikes_figures as figs

ROOT = Path(__file__).resolve().parents[1]
SQL_DIR = ROOT / "sql" / "citybikes"
OUT = ROOT / "outputs" / "citybikes_history"
WORK = Path(os.environ.get("DIVVY_CITYBIKES_WORKDIR", "/tmp/divvy_citybikes"))
PARQUET = WORK / "202610-divvy-stats.parquet"
SOURCE_URL = "https://data.citybik.es/dumps/by-network/2026/202610-divvy-stats.parquet"
SILVER_STATION_DIM = ROOT / "local_data" / "silver" / "station_status_stations"
DEC_RANKING = ROOT / "outputs" / "feedback_revision" / "extended_station_ranking.csv"
DEC_HOURLY = ROOT / "outputs" / "feedback_revision" / "hourly_shortage_comparison.csv"
DEC_WINDOWS = ROOT / "outputs" / "feedback_revision" / "window_shortage_comparison.csv"

EXPECTED = {"bytes": 14_732_001, "records": 1_616_897, "ids": 2_079, "nuids": 2_082, "names": 2_089,
            "first_ts": "2026-10-01 00:01:19", "last_ts": "2026-10-31 23:59:31", "utc_dates": 31}
CHICAGO = ZoneInfo("America/Chicago")
PERIOD_LOCAL = (dt.datetime(2026, 10, 1), dt.datetime(2026, 10, 31))   # [start, end) = Oct 1-30
STALE_S = 300                    # same rule as spark/stream_station_status.py
NETWORK_GAP_S = 900              # network-wide silence treated as a collection interruption
MIN_STATION_DAY_COVERAGE = 0.80  # station-day valid duration / 24 h
MIN_STATION_COVERAGE = 0.80      # station valid duration / period hours (ranking, map)
MIN_CELL_COVERAGE = 0.80         # (date, hour) valid station-hours / universe stations
HIGH_RATE = 0.50                 # "high shortage" station-day: relative shortage >= 50% of valid time
PERSISTENT_SHARE = 0.80          # persistent = high on >= 80% of well-observed days
MIN_DAYS_FOR_CLASS = 20          # well-observed days needed to classify a station
MAX_MATCH_DISTANCE_M = 100.0
COVERAGE_SENSITIVITY = (0.5, 0.6, 0.7, 0.8, 0.9)
MIN_ADEQUATE_DATES_PER_HOUR = 20  # an hour enters the hour ranking only with >= 20 adequate dates


# --------------------------------------------------------------------------- helpers
def to_utc_naive(local: dt.datetime) -> dt.datetime:
    return local.replace(tzinfo=CHICAGO).astimezone(dt.timezone.utc).replace(tzinfo=None)


def run(con, sql: str) -> None:
    con.execute(sql).fetchall()


def df(con, sql: str) -> pd.DataFrame:
    return con.execute(sql).df()


def scalar(con, sql: str):
    return con.execute(sql).fetchall()[0][0]


def render(stem: str, tokens: dict) -> str:
    sql = (SQL_DIR / f"{stem}.sql").read_text()
    for k, v in tokens.items():
        sql = sql.replace("{{" + k + "}}", str(v))
    left = re.findall(r"\{\{(\w+)\}\}", sql)
    if left:
        raise KeyError(f"unfilled tokens in {stem}: {left}")
    return sql


def query(con, stem: str, tokens: dict, table: str | None = None) -> pd.DataFrame:
    result = df(con, render(stem, tokens))
    if table:
        con.register("_tmp_result", result)
        run(con, f"CREATE OR REPLACE TABLE {table} AS SELECT * FROM _tmp_result")
        con.unregister("_tmp_result")
    print(f"{stem}: {len(result)} rows", flush=True)
    return result


def save_csv(frame: pd.DataFrame, name: str) -> None:
    frame.to_csv(OUT / name, index=False)


def to_native(obj):
    if isinstance(obj, dict):
        return {str(k): to_native(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [to_native(v) for v in obj]
    if isinstance(obj, np.integer):
        return int(obj)
    if isinstance(obj, np.floating):
        return None if np.isnan(obj) else float(obj)
    if isinstance(obj, np.bool_):
        return bool(obj)
    if isinstance(obj, (pd.Timestamp, dt.datetime, dt.date)):
        return str(obj)
    if isinstance(obj, float) and np.isnan(obj):
        return None
    if obj is pd.NA:
        return None
    return obj


def write_json(name: str, payload: dict) -> None:
    (OUT / name).write_text(json.dumps(to_native(payload), indent=2, default=str))


class Checks:
    def __init__(self):
        self.items = []

    def add(self, name, passed, expected=None, actual=None, detail=None):
        passed = bool(passed)
        self.items.append({"check": name, "passed": passed, "expected": to_native(expected),
                           "actual": to_native(actual), "detail": detail})
        print(f"[{'PASS' if passed else 'FAIL'}] {name}: expected={expected} actual={actual}", flush=True)


# --------------------------------------------------------------------------- setup
def ensure_parquet() -> None:
    WORK.mkdir(parents=True, exist_ok=True)
    if not PARQUET.exists():
        print(f"Downloading {SOURCE_URL}", flush=True)
        subprocess.run(["curl", "-sSfL", "-o", str(PARQUET), SOURCE_URL], check=True)


def base_tokens(data_end_utc: str) -> dict:
    p0, p1 = (to_utc_naive(t) for t in PERIOD_LOCAL)
    return {
        "stale_s": STALE_S, "network_gap_s": NETWORK_GAP_S, "data_end_utc": data_end_utc,
        "period_start_utc": p0, "period_end_utc": p1,
        "period_start_local": PERIOD_LOCAL[0], "period_last_day_local": PERIOD_LOCAL[1] - dt.timedelta(days=1),
        "period_hours": int((p1 - p0).total_seconds() // 3600),
        "min_station_day_coverage": MIN_STATION_DAY_COVERAGE, "min_station_coverage": MIN_STATION_COVERAGE,
        "min_cell_coverage": MIN_CELL_COVERAGE, "high_rate": HIGH_RATE,
        "max_match_distance_m": MAX_MATCH_DISTANCE_M, "min_adequate_dates": MIN_ADEQUATE_DATES_PER_HOUR,
    }


def build_core(con, tokens: dict) -> None:
    """Events -> network gaps -> intervals -> station-hour table (+ universe)."""
    for stem in ("01_events", "02_network_gaps", "03_intervals", "04_station_hour"):
        code = "\n".join(l for l in render(stem, tokens).splitlines() if not l.strip().startswith("--"))
        for statement in code.split(";"):
            if statement.strip():
                run(con, statement)


def connect() -> duckdb.DuckDBPyConnection:
    (WORK / "duckdb_tmp").mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    run(con, "SET TimeZone='UTC'")
    run(con, f"SET temp_directory='{WORK / 'duckdb_tmp'}'")
    return con


# --------------------------------------------------------------------------- stability
def deterministic_rank(frame: pd.DataFrame, rate: str) -> pd.Series:
    order = frame.sort_values([rate, "empty_rate", "avg_bikes", "capacity", "nuid"],
                              ascending=[False, False, True, False, True])
    return pd.Series(np.arange(1, len(order) + 1), index=order.index).reindex(frame.index)


def daily_stability(daily: pd.DataFrame, ranking: pd.DataFrame, universe: list[str], dates: list) -> tuple:
    cap = ranking.set_index("nuid")["capacity"]
    grid = pd.MultiIndex.from_product([universe, dates], names=["nuid", "local_date"]).to_frame(index=False)
    d = grid.merge(daily, on=["nuid", "local_date"], how="left")
    d["coverage"] = d["coverage"].fillna(0.0)
    d["capacity"] = d["nuid"].map(cap)
    cov = d.pivot(index="nuid", columns="local_date", values="coverage")

    sensitivity = []
    for thr in COVERAGE_SENSITIVITY:
        days_ok = (cov >= thr).sum(axis=1)
        sensitivity.append({"coverage_threshold": thr, "stations_all_30_days": int((days_ok == len(dates)).sum()),
                            "stations_ge_25_days": int((days_ok >= 25).sum()),
                            "stations_ge_20_days": int((days_ok >= 20).sum()),
                            "station_days_meeting": int((cov >= thr).values.sum())})
    consistent = cov.index[(cov >= MIN_STATION_DAY_COVERAGE).all(axis=1)].tolist()

    rows = []
    for a, b in zip(dates[:-1], dates[1:]):
        for set_name, members in (("consistent_all_days", consistent), ("pairwise_both_days", None)):
            da = d[d.local_date == a].set_index("nuid")
            db = d[d.local_date == b].set_index("nuid")
            if members is None:
                members = [n for n in universe if da.at[n, "coverage"] >= MIN_STATION_DAY_COVERAGE
                           and db.at[n, "coverage"] >= MIN_STATION_DAY_COVERAGE]
            if len(members) < 3:
                rows.append({"date_a": a, "date_b": b, "station_set": set_name, "stations": len(members)})
                continue
            A = da.loc[members].reset_index()
            B = db.loc[members].reset_index()
            rho = stats.spearmanr(A["rel10_rate"], B["rel10_rate"])[0]
            A["rk"], B["rk"] = deterministic_rank(A, "rel10_rate"), deterministic_rank(B, "rel10_rate")
            ta, tb = set(A.nuid[A.rk <= 20]), set(B.nuid[B.rk <= 20])
            fa, fb = set(A.nuid[A.rel10_rate >= 1]), set(B.nuid[B.rel10_rate >= 1])
            ha, hb = set(A.nuid[A.rel10_rate >= HIGH_RATE]), set(B.nuid[B.rel10_rate >= HIGH_RATE])
            cut_a = A.loc[A.rk == 20, "rel10_rate"].iloc[0]
            rows.append({
                "date_a": a, "date_b": b, "station_set": set_name, "stations": len(members),
                "spearman_rho": rho,
                "top20_overlap": len(ta & tb), "top20_jaccard": len(ta & tb) / len(ta | tb),
                "rate_at_rank20_a": cut_a,
                "stations_tied_at_rank20_rate_a": int(np.isclose(A.rel10_rate, cut_a, atol=1e-12).sum()),
                "stations_100pct_a": len(fa), "stations_100pct_b": len(fb), "stations_100pct_both": len(fa & fb),
                "jaccard_100pct": len(fa & fb) / len(fa | fb) if fa | fb else np.nan,
                "stations_high_a": len(ha), "stations_high_b": len(hb), "stations_high_both": len(ha & hb),
                "jaccard_high": len(ha & hb) / len(ha | hb) if ha | hb else np.nan,
            })
    stab = pd.DataFrame(rows)

    # Station persistence over well-observed days
    ok = d[d.coverage >= MIN_STATION_DAY_COVERAGE]
    per = ok.groupby("nuid").agg(days_meeting_coverage=("local_date", "count"),
                                 days_high=("rel10_rate", lambda s: int((s >= HIGH_RATE).sum())),
                                 days_full=("rel10_rate", lambda s: int((s >= 1).sum())),
                                 days_any_shortage=("rel10_rate", lambda s: int((s > 0).sum())),
                                 mean_daily_rate=("rel10_rate", "mean"),
                                 sd_daily_rate=("rel10_rate", "std"),
                                 min_daily_rate=("rel10_rate", "min"),
                                 max_daily_rate=("rel10_rate", "max")).reset_index()
    per["share_days_high"] = per.days_high / per.days_meeting_coverage
    per["classification"] = np.select(
        [per.days_meeting_coverage < MIN_DAYS_FOR_CLASS,
         per.share_days_high >= PERSISTENT_SHARE,
         per.days_high >= 1],
        ["insufficient_observed_days", "persistent_high_shortage", "intermittent_high_shortage"],
        default="never_high_shortage")
    per["high_on_majority_of_days"] = (per.days_meeting_coverage >= MIN_DAYS_FOR_CLASS) & (per.share_days_high >= 0.5)
    per = per.merge(ranking[["nuid", "station_name", "capacity", "latitude", "longitude", "coverage",
                             "rel10_shortage_rate", "empty_rate", "rel10_rank"]], on="nuid", how="left")
    per = per.sort_values(["classification", "share_days_high", "mean_daily_rate", "nuid"],
                          ascending=[True, False, False, True])
    return stab, per, pd.DataFrame(sensitivity), consistent, d


# --------------------------------------------------------------------------- October vs December
def october_december(con, tokens: dict, hourly_by_date: pd.DataFrame) -> tuple:
    dim = pd.read_parquet(SILVER_STATION_DIM)[["station_id", "station_name", "latitude", "longitude", "capacity"]]
    dec = pd.read_csv(DEC_RANKING, dtype={"station_id": str})
    con.register("dec_dim", dim)
    con.register("dec_rank", dec)
    match = query(con, "15_october_december_matching", tokens, "cb_oct_dec_matching")
    m = match.copy()
    both = m[m.in_october & m.in_december]
    m["coordinate_consistent"] = m.coordinate_distance_m <= MAX_MATCH_DISTANCE_M
    m["verified_match"] = m.in_october & m.in_december & m.coordinate_consistent
    m["capacity_equal"] = (m.oct_capacity == m.dec_capacity)
    m["comparable"] = m.verified_match & m.oct_ranking_eligible.fillna(False).astype(bool) & \
        m.dec_eligible.fillna(False).astype(bool)
    comp = m[m.comparable].copy()

    def overlap(a: set, b: set) -> dict:
        return {"october": len(a), "december": len(b), "both": len(a & b),
                "jaccard": len(a & b) / len(a | b) if a | b else None}

    rho, p = stats.spearmanr(comp.oct_rel10_rate, comp.dec_rel10_rate)
    same_cap = comp[comp.capacity_equal]
    rho_cap = stats.spearmanr(same_cap.oct_rel10_rate, same_cap.dec_rel10_rate)[0]
    o_sorted = comp.sort_values(["oct_rel10_rate", "oct_empty_rate", "station_key"], ascending=[False, False, True])
    d_sorted = comp.sort_values(["dec_rel10_rate", "dec_empty_rate", "station_key"], ascending=[False, False, True])
    o20, d20 = set(o_sorted.station_key[:20]), set(d_sorted.station_key[:20])

    dec_w = pd.read_csv(DEC_WINDOWS)
    full = dec_w[dec_w.comparison == "full_window"]
    dec_total_valid = int(full.valid_obs.sum())
    dec_total_rel10 = int(full.rel10_shortage_obs.sum())

    summary = {
        "methodology_note": ("October = CityBikes inventory-change events, time-weighted shortage duration / "
                             "valid duration (6 h carry-forward cap); December = self-collected GBFS snapshots, "
                             "share of valid regularly sampled observations. Different source, season, method, "
                             "coverage and eligibility; differences are descriptive, not causal."),
        "matching": {
            "october_native_ids": int(m.in_october.sum()),
            "december_gbfs_ids": int(m.in_december.sum()),
            "exact_id_matches": int(len(both)),
            "match_rate_of_october_ids": len(both) / int(m.in_october.sum()),
            "october_only_ids": m.loc[m.in_october & ~m.in_december, "station_key"].tolist(),
            "december_only_ids": m.loc[~m.in_october & m.in_december, "station_key"].tolist(),
            "coordinate_inconsistent_matches": m.loc[m.in_october & m.in_december & ~m.coordinate_consistent,
                                                     ["station_key", "oct_name", "dec_name", "coordinate_distance_m"]
                                                     ].to_dict("records"),
            "verified_matches": int(m.verified_match.sum()),
            "max_distance_verified_m": float(m.loc[m.verified_match, "coordinate_distance_m"].max()),
            "ambiguous_ids": ("none: nuid unique per October station and station_id unique in December; "
                              "the 3 CityBikes ids shared by two nuids are irrelevant because matching uses nuid"),
        },
        "comparable_stations": int(len(comp)),
        "comparable_definition": (f"verified match AND October coverage >= {MIN_STATION_COVERAGE:.0%} of period hours "
                                  "AND December map eligibility (>= 80% coverage in each December window)"),
        "capacity_equal_share_comparable": float(comp.capacity_equal.mean()),
        "october_pooled_rel10_rate_comparable": None,
        "december_station_rates_source": "outputs/feedback_revision/extended_station_ranking.csv (committed)",
        "spearman_rho": float(rho), "spearman_p_value": float(p),
        "spearman_rho_capacity_equal_only": float(rho_cap), "capacity_equal_stations": int(len(same_cap)),
        "high_shortage_overlap_rate_ge_50pct": overlap(set(comp.station_key[comp.oct_rel10_rate >= HIGH_RATE]),
                                                       set(comp.station_key[comp.dec_rel10_rate >= HIGH_RATE])),
        "full_shortage_overlap_rate_100pct": overlap(set(comp.station_key[comp.oct_rel10_rate >= 1]),
                                                     set(comp.station_key[comp.dec_rel10_rate >= 1])),
        "top20_overlap_deterministic": len(o20 & d20),
        "top20_tie_note": (f"Within the comparable set: December has {int((comp.dec_rel10_rate >= 1).sum())} stations at 100% "
                           f"and {int(np.isclose(comp.dec_rel10_rate, d_sorted.dec_rel10_rate.iloc[19]).sum())} at its 20th-place rate; "
                           f"October has {int((comp.oct_rel10_rate >= 1).sum())} at 100% and "
                           f"{int(np.isclose(comp.oct_rel10_rate, o_sorted.oct_rel10_rate.iloc[19]).sum())} at its 20th-place rate."),
        "december_pooled_rel10_rate_comparable": float((comp.dec_rel10_rate * comp.dec_valid_obs).sum()
                                                       / comp.dec_valid_obs.sum()),
        "mean_station_rate_october": float(comp.oct_rel10_rate.mean()),
        "mean_station_rate_december": float(comp.dec_rel10_rate.mean()),
        "december_overall": {"valid_obs": dec_total_valid, "rel10_shortage_obs": dec_total_rel10,
                             "rel10_rate": dec_total_rel10 / dec_total_valid,
                             "source": "outputs/feedback_revision/window_shortage_comparison.csv"},
    }

    # Hourly profiles: October (all days, Sundays, weekdays) vs December (committed hourly CSV)
    hb = hourly_by_date.copy()
    hb["dow"] = pd.to_datetime(hb.local_date).dt.day_of_week
    def prof(sub):
        g = sub.groupby("local_hour")[["rel10_shortage_station_hours", "valid_station_hours"]].sum()
        return g.rel10_shortage_station_hours / g.valid_station_hours
    dh = pd.read_csv(DEC_HOURLY)
    dec_orig = dh[(dh.dataset == "original_silver") & (dh.rule == "relative_10pct")].set_index("local_hour")
    profiles = pd.DataFrame({
        "october_all_days": prof(hb),
        "october_sundays": prof(hb[hb.dow == 6]),
        "october_weekdays": prof(hb[hb.dow < 5]),
        "december_original_silver": dec_orig["shortage_rate"],
        "december_original_silver_local_dates": dec_orig["observed_local_dates"],
    }).reset_index().rename(columns={"index": "local_hour"})
    summary["hourly_profile_note"] = ("December original Silver window is mostly Sunday Dec 6 (most hours observed on one "
                                      "date); compared against October Sundays (4 dates) and all October days.")
    summary["october_sundays"] = sorted({str(x) for x in hb.loc[hb.dow == 6, "local_date"]})
    summary["hourly_profile_spearman_oct_sundays_vs_december"] = float(
        stats.spearmanr(profiles.october_sundays, profiles.december_original_silver)[0])
    return m, comp, summary, profiles


# --------------------------------------------------------------------------- validation helpers
def pandas_recompute(tokens: dict) -> dict:
    """Independent pandas computation of 6 h-policy valid and shortage seconds (no DuckDB)."""
    raw = pd.read_parquet(PARQUET, columns=["nuid", "bikes", "extra", "timestamp"])
    ex = pd.DataFrame([json.loads(x) if isinstance(x, str) else x for x in raw["extra"]])
    f = pd.DataFrame({"nuid": raw.nuid, "bikes": raw.bikes, "ts": pd.to_datetime(raw.timestamp),
                      "slots": pd.to_numeric(ex["slots"]), "renting": pd.to_numeric(ex["renting"]),
                      "virtual": ex["virtual"].astype(bool),
                      "lu": pd.to_datetime(ex["last_updated"])})
    age = (f.ts - f.lu).dt.total_seconds()
    f["eligible"] = (~f.virtual) & (f.slots > 2) & (f.bikes >= 0) & (f.renting == 1) & (age <= STALE_S) & (age >= -60)
    f["rel10"] = f.eligible & (f.bikes * 100 <= f.slots * 10)
    f = f.sort_values(["nuid", "ts"])
    data_end = pd.Timestamp(tokens["data_end_utc"])
    nxt = f.groupby("nuid")["ts"].shift(-1).fillna(data_end)
    end = np.minimum(nxt, f.ts + pd.Timedelta(hours=6))
    p0, p1 = pd.Timestamp(tokens["period_start_utc"]), pd.Timestamp(tokens["period_end_utc"])

    def clipped(lo, hi):
        s = np.maximum(f.ts, lo)
        e = np.minimum(end, hi)
        return ((e - s).dt.total_seconds()).clip(lower=0)
    whole = clipped(p0, p1)
    d0 = to_utc_naive(dt.datetime(2026, 10, 15))
    one_day = clipped(pd.Timestamp(d0), pd.Timestamp(d0 + dt.timedelta(days=1)))
    return {"valid_s": float(whole[f.eligible].sum()), "rel10_s": float(whole[f.rel10].sum()),
            "oct15_valid_s": float(one_day[f.eligible].sum()), "oct15_rel10_s": float(one_day[f.rel10].sum())}


def synthetic_test(gap_s: int) -> dict:
    """Known-duration scenario across local midnight, a stale event, a long gap and dump end."""
    ext = lambda slots, lu, renting=1: json.dumps({"uid": "S", "renting": renting, "returning": 1, "slots": slots,
                                                   "virtual": False, "last_updated": lu})
    def L(day, h, m=0):  # local Chicago -> naive UTC
        return to_utc_naive(dt.datetime(2026, 10, day, h, m))
    rows = []
    def ev(nuid, ts, bikes, slots, stale=False):
        lu = (ts - dt.timedelta(hours=2 if stale else 0, seconds=60)).strftime("%Y-%m-%dT%H:%M:%S")
        rows.append({"tag": "divvy", "id": f"id-{nuid}", "nuid": nuid, "name": nuid, "latitude": 41.9,
                     "longitude": -87.6, "bikes": bikes, "free": slots - bikes, "extra": ext(slots, lu), "timestamp": ts})
    ev("S1", L(1, 22, 30), 0, 10)            # empty -> shortage, crosses local midnight
    ev("S1", L(2, 1, 15), 5, 10)             # valid, not shortage
    ev("S1", L(2, 3, 0), 6, 10, stale=True)  # stale -> invalid; previous state must stop here
    ev("S1", L(2, 4, 0), 1, 10)              # shortage, next event 9 h later (6 h cap applies)
    ev("S1", L(2, 13, 0), 7, 10)             # last event; dump ends 01:00 Oct 3 local (period ends 00:00)
    ev("S2", L(1, 23, 0), 1, 2)              # tiny rack (capacity 2): never eligible
    ev("S2", L(2, 2, 0), 0, 2)
    con = connect()
    con.register("_syn", pd.DataFrame(rows))
    run(con, "CREATE TABLE cb_raw AS SELECT tag, id, nuid, name, latitude, longitude, bikes::INTEGER AS bikes, "
             "free::INTEGER AS free, extra::JSON AS extra, timestamp::TIMESTAMP AS timestamp FROM _syn")
    p0, p1 = to_utc_naive(dt.datetime(2026, 10, 1)), to_utc_naive(dt.datetime(2026, 10, 3))
    tok = base_tokens(str(L(3, 1, 0)))
    tok.update({"period_start_utc": p0, "period_end_utc": p1, "network_gap_s": gap_s, "period_hours": 48})
    build_core(con, tok)
    run(con, "CREATE TABLE cb_daily_station_shortage AS " + render("13_daily_station_shortage", tok))
    day = df(con, "SELECT nuid, local_date, valid_hours, rel10_hours, empty_hours, fixed_hours FROM cb_daily_station_shortage ORDER BY 1, 2")
    hours = df(con, """SELECT CAST(local_hour_start AS DATE) d, EXTRACT(hour FROM local_hour_start)::INT h,
                       valid_s_6h, rel10_s_6h, invalid_s_6h, cf_excluded_s_6h, network_gap_excluded_s, valid_s_1h, valid_s_unc
                       FROM cb_station_hour WHERE nuid = 'S1' ORDER BY 1, 2""")
    universe = df(con, "SELECT nuid FROM cb_universe")["nuid"].tolist()
    con.close()
    return {"daily": day, "hours": hours, "universe": universe}


# --------------------------------------------------------------------------- main
def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    ensure_parquet()
    checks = Checks()
    con = connect()
    run(con, f"CREATE VIEW cb_raw AS SELECT * FROM read_parquet('{PARQUET}')")
    data_end = str(scalar(con, "SELECT MAX(timestamp) FROM cb_raw"))
    tok = base_tokens(data_end)
    print("tokens:", {k: str(v) for k, v in tok.items()}, flush=True)
    build_core(con, tok)

    quality = query(con, "05_data_quality", tok)
    identity = query(con, "06_identity_mapping", tok)
    save_csv(quality, "data_quality.csv")
    save_csv(identity, "station_identity_mapping.csv")
    gaps = df(con, "SELECT * FROM cb_network_gaps")
    save_csv(gaps if len(gaps) else pd.DataFrame(columns=["gap_start_utc", "gap_end_utc", "gap_s"]), "network_gaps.csv")

    coverage = query(con, "07_coverage_by_day", tok, "cb_coverage_by_day")
    daily = query(con, "08_daily_shortage", tok, "cb_daily_shortage")
    hourly_by_date = query(con, "09_hourly_by_date", {**tok, "station_set": "cb_universe"}, "cb_hourly_by_date")
    wkwe = query(con, "11_weekday_weekend", tok, "cb_weekday_weekend")
    sens = query(con, "12_carry_forward_sensitivity", tok, "cb_cf_sensitivity")
    station_day = query(con, "13_daily_station_shortage", tok, "cb_daily_station_shortage")
    ranking = query(con, "14_historical_station_ranking", tok, "cb_historical_station_ranking")
    run(con, "CREATE OR REPLACE TABLE cb_ranking_panel AS SELECT nuid FROM cb_historical_station_ranking WHERE ranking_eligible")
    hourly_by_date_panel = query(con, "09_hourly_by_date", {**tok, "station_set": "cb_ranking_panel"},
                                 "cb_hourly_by_date_panel")
    hourly = query(con, "10_hourly_shortage", tok, "cb_hourly_shortage")
    intervals = query(con, "16_interval_distribution", tok)
    net_hour = query(con, "17_network_events_by_hour", tok)
    for frame, name in ((coverage, "coverage_by_day.csv"), (daily, "daily_shortage.csv"),
                        (hourly, "hourly_shortage.csv"), (hourly_by_date, "hourly_by_date_shortage.csv"),
                        (hourly_by_date_panel, "hourly_by_date_shortage_panel.csv"),
                        (wkwe, "weekday_weekend_shortage.csv"), (station_day, "daily_station_shortage.csv"),
                        (ranking, "historical_station_ranking.csv"), (intervals, "interval_distribution.csv"),
                        (net_hour, "network_events_by_hour.csv")):
        save_csv(frame, name)

    # Policy sensitivity: station ranking agreement with the primary policy
    st_pol = df(con, """SELECT nuid, SUM(valid_s_1h) v1, SUM(rel10_s_1h) r1, SUM(valid_s_6h) v6, SUM(rel10_s_6h) r6,
                               SUM(valid_s_24h) v24, SUM(rel10_s_24h) r24, SUM(valid_s_unc) vu, SUM(rel10_s_unc) ru
                        FROM cb_station_hour JOIN cb_universe USING (nuid) GROUP BY 1""")
    elig6 = st_pol[st_pol.v6 >= MIN_STATION_COVERAGE * tok["period_hours"] * 3600]
    rho_vs = {}
    for k in ("1", "6", "24", "u"):
        rho_vs[k] = float(stats.spearmanr(elig6[f"r{k}"] / elig6[f"v{k}"], elig6.r6 / elig6.v6)[0])
    sens["spearman_station_rates_vs_6h_primary_on_6h_eligible"] = [rho_vs["1"], rho_vs["6"], rho_vs["24"], rho_vs["u"]]
    save_csv(sens, "carry_forward_sensitivity.csv")

    universe = df(con, "SELECT nuid FROM cb_universe ORDER BY 1")["nuid"].tolist()
    dates = sorted(pd.to_datetime(coverage.local_date).dt.date.tolist())
    station_day["local_date"] = pd.to_datetime(station_day.local_date).dt.date
    stab, persist, cov_sens, consistent, sd_grid = daily_stability(station_day, ranking, universe, dates)
    save_csv(stab, "daily_ranking_stability.csv")
    save_csv(persist, "persistent_shortage_stations.csv")
    save_csv(cov_sens, "station_day_coverage_sensitivity.csv")

    match, comp, od_summary, profiles = october_december(con, tok, hourly_by_date)
    save_csv(match, "october_december_matching.csv")
    comp_out = comp[["station_key", "oct_name", "dec_name", "coordinate_distance_m", "oct_capacity", "dec_capacity",
                     "capacity_equal", "oct_coverage", "oct_rel10_rate", "oct_empty_rate", "oct_fixed_rate",
                     "dec_valid_obs", "dec_rel10_rate", "dec_empty_rate", "dec_fixed_rate"]]
    save_csv(comp_out, "october_december_comparison.csv")
    save_csv(profiles, "october_december_hourly_profile.csv")

    # ---------------- summary metrics
    tot = df(con, """SELECT SUM(valid_s_6h)/3600 v, SUM(rel10_s_6h)/3600 r10, SUM(rel15_s_6h)/3600 r15,
                            SUM(rel20_s_6h)/3600 r20, SUM(fixed_s_6h)/3600 f, SUM(empty_s_6h)/3600 e
                     FROM cb_station_hour JOIN cb_universe USING (nuid)""").iloc[0]
    od_summary["october_pooled_rel10_rate_comparable"] = float(
        (comp.oct_rel10_rate * comp.oct_coverage).sum() / comp.oct_coverage.sum())
    pc = stab[stab.station_set == "consistent_all_days"]
    pw = stab[stab.station_set == "pairwise_both_days"]
    cls = persist.classification.value_counts().to_dict()
    adequate_hours = hourly[hourly.hour_rankable]
    summary = {
        "source": {"url": SOURCE_URL, "bytes": PARQUET.stat().st_size,
                   "attribution": "Bike-share data by CityBikes contributors and available from https://data.citybik.es.",
                   "license": "ODbL v1.0"},
        "target_period_local": f"{PERIOD_LOCAL[0].date()} to {(PERIOD_LOCAL[1] - dt.timedelta(days=1)).date()} (30 complete days)",
        "target_period_utc": [str(tok["period_start_utc"]), str(tok["period_end_utc"])],
        "data_end_utc": data_end,
        "network_gaps_over_threshold": int(len(gaps)), "network_gap_threshold_s": NETWORK_GAP_S,
        "universe_stations": len(universe),
        "possible_station_hours": len(universe) * tok["period_hours"],
        "valid_station_hours_6h": float(tot.v),
        "valid_coverage_6h": float(tot.v / (len(universe) * tok["period_hours"])),
        "rel10_shortage_station_hours": float(tot.r10),
        "rel10_rate": float(tot.r10 / tot.v), "rel15_rate": float(tot.r15 / tot.v),
        "rel20_rate": float(tot.r20 / tot.v), "fixed_rate": float(tot.f / tot.v), "empty_rate": float(tot.e / tot.v),
        "daily_rel10_rate": {"min": float(daily.rel10_shortage_rate.min()), "max": float(daily.rel10_shortage_rate.max()),
                             "mean_equal_day": float(daily.rel10_shortage_rate.mean()),
                             "sd": float(daily.rel10_shortage_rate.std()),
                             "min_date": str(daily.loc[daily.rel10_shortage_rate.idxmin(), "local_date"]),
                             "max_date": str(daily.loc[daily.rel10_shortage_rate.idxmax(), "local_date"])},
        "hourly": {"panel_stations": int(ranking.ranking_eligible.sum()),
                   "hours_with_min_adequate_dates": int(len(adequate_hours)),
                   "min_adequate_dates_per_hour": MIN_ADEQUATE_DATES_PER_HOUR,
                   "universe_cells_adequate": int((hourly_by_date.cell_coverage >= MIN_CELL_COVERAGE).sum()),
                   "panel_cells_adequate": int((hourly_by_date_panel.cell_coverage >= MIN_CELL_COVERAGE).sum()),
                   "cells_total": int(len(hourly_by_date_panel)),
                   "peak_hour_equal_day": (int(adequate_hours.loc[adequate_hours.panel_rel10_equal_day_mean.idxmax(), "local_hour"])
                                           if len(adequate_hours) else None),
                   "peak_rate_equal_day": float(adequate_hours.panel_rel10_equal_day_mean.max()) if len(adequate_hours) else None,
                   "low_hour_equal_day": (int(adequate_hours.loc[adequate_hours.panel_rel10_equal_day_mean.idxmin(), "local_hour"])
                                          if len(adequate_hours) else None),
                   "low_rate_equal_day": float(adequate_hours.panel_rel10_equal_day_mean.min()) if len(adequate_hours) else None,
                   "universe_peak_hour_pooled": int(hourly.loc[hourly.rel10_pooled_rate.idxmax(), "local_hour"]),
                   "universe_peak_rate_pooled": float(hourly.rel10_pooled_rate.max()),
                   "universe_low_hour_pooled": int(hourly.loc[hourly.rel10_pooled_rate.idxmin(), "local_hour"]),
                   "universe_low_rate_pooled": float(hourly.rel10_pooled_rate.min()),
                   "times_daily_peak": hourly.set_index("local_hour")["times_daily_peak"].to_dict(),
                   "dates_with_all_rankable_hours_adequate": int(hourly.dates_with_all_rankable_hours_adequate.iloc[0]),
                   "non_rankable_hours": hourly.loc[~hourly.hour_rankable, "local_hour"].tolist()},
        "weekday_weekend": wkwe[wkwe.local_hour.isna()].set_index("day_type")[
            ["dates", "valid_station_hours", "rel10_pooled_rate", "rel10_equal_day_mean", "fixed_pooled_rate",
             "empty_pooled_rate"]].to_dict("index"),
        "ranking": {"eligible_stations": int(ranking.ranking_eligible.sum()),
                    "eligible_at_100pct": int((ranking.ranking_eligible & (ranking.rel10_shortage_rate >= 1)).sum()),
                    "rate_at_rank20": float(ranking.loc[ranking.rel10_rank == 20, "rel10_shortage_rate"].iloc[0])},
        "stability": {"consistent_set_stations": len(consistent),
                      "consistent_spearman_median": float(pc.spearman_rho.median()),
                      "consistent_spearman_min": float(pc.spearman_rho.min()),
                      "consistent_spearman_max": float(pc.spearman_rho.max()),
                      "consistent_top20_overlap_median": float(pc.top20_overlap.median()),
                      "consistent_top20_jaccard_median": float(pc.top20_jaccard.median()),
                      "consistent_jaccard_high_median": float(pc.jaccard_high.median()),
                      "consistent_jaccard_100pct_median": float(pc.jaccard_100pct.median()),
                      "consistent_tied_at_rank20_median": float(pc.stations_tied_at_rank20_rate_a.median()),
                      "pairwise_stations_min": int(pw.stations.min()), "pairwise_stations_max": int(pw.stations.max()),
                      "pairwise_spearman_median": float(pw.spearman_rho.median()),
                      "classification_counts": cls,
                      "classification_rule": (f"well-observed day = station-day coverage >= {MIN_STATION_DAY_COVERAGE:.0%}; "
                                              f"high = relative shortage >= {HIGH_RATE:.0%} of valid time; persistent = high on "
                                              f">= {PERSISTENT_SHARE:.0%} of well-observed days; requires >= {MIN_DAYS_FOR_CLASS} "
                                              "well-observed days"),
                      "persistence_share_sensitivity": {
                          f"high_on_ge_{int(t * 100)}pct_of_days": int(((persist.days_meeting_coverage >= MIN_DAYS_FOR_CLASS)
                                                                        & (persist.share_days_high >= t)).sum())
                          for t in (0.5, 0.6, 0.7, 0.8)},
                      "stations_with_ge20_well_observed_days": int((persist.days_meeting_coverage >= MIN_DAYS_FOR_CLASS).sum()),
                      "max_share_days_high": float(persist.loc[persist.days_meeting_coverage >= MIN_DAYS_FOR_CLASS,
                                                               "share_days_high"].max()),
                      "within_station_daily_sd_median": float(persist.loc[persist.days_meeting_coverage >= MIN_DAYS_FOR_CLASS,
                                                                           "sd_daily_rate"].median())},
        "carry_forward": sens.to_dict("records"),
        "october_december": od_summary,
    }
    write_json("october_december_summary.json", od_summary)
    write_json("citybikes_summary.json", summary)

    fig_status = figs.make_all(OUT, ROOT, daily=daily, coverage=coverage, hourly=hourly, hourly_by_date=hourly_by_date,
                               wkwe=wkwe, sens=sens, stab=stab, ranking=ranking, persist=persist, comp=comp,
                               profiles=profiles, summary=summary)

    validate(con, checks, tok, quality, identity, coverage, daily, hourly_by_date, hourly, wkwe, sens, station_day,
             ranking, stab, consistent, sd_grid, match, comp, fig_status, summary)
    con.close()


def validate(con, checks, tok, quality, identity, coverage, daily, hourly_by_date, hourly, wkwe, sens, station_day,
             ranking, stab, consistent, sd_grid, match, comp, fig_status, summary) -> None:
    q = quality.set_index("metric")["value"]
    ts = lambda e: str(dt.datetime.fromtimestamp(e, dt.timezone.utc).replace(tzinfo=None))
    actual = {"bytes": PARQUET.stat().st_size, "records": int(q["records"]), "ids": int(q["distinct_citybikes_id"]),
              "nuids": int(q["distinct_nuid"]), "names": int(q["distinct_names"]),
              "first_ts": ts(q["first_timestamp_epoch"]), "last_ts": ts(q["last_timestamp_epoch"]),
              "utc_dates": int(q["observed_utc_dates"])}
    checks.add("source_file_matches_verified_characteristics", actual == EXPECTED, EXPECTED, actual)

    # Identity
    ids_per_nuid = int(scalar(con, "SELECT MAX(n) FROM (SELECT nuid, COUNT(DISTINCT citybikes_id) n FROM cb_events GROUP BY 1)"))
    checks.add("station_key_nuid_has_single_citybikes_id_and_equals_extra_uid",
               ids_per_nuid == 1 and int(q["nuid_differs_from_extra_uid"]) == 0, {"ids_per_nuid": 1, "nuid_ne_uid": 0},
               {"ids_per_nuid": ids_per_nuid, "nuid_ne_uid": int(q["nuid_differs_from_extra_uid"])})
    shared = identity[identity.relation == "citybikes_id_shared_by_multiple_nuids"]
    checks.add("one_to_many_ids_reported_not_merged", ranking.nuid.is_unique and len(shared) == 6,
               "3 CityBikes ids x 2 nuids listed; nuid unique in station outputs",
               {"rows_listed": int(len(shared)), "ranking_nuid_unique": bool(ranking.nuid.is_unique)})
    checks.add("no_duplicate_or_conflicting_station_timestamps",
               int(q["duplicate_nuid_timestamp_rows"]) == 0 and int(q["conflicting_nuid_timestamp_groups"]) == 0,
               0, {"duplicates": int(q["duplicate_nuid_timestamp_rows"]), "conflicts": int(q["conflicting_nuid_timestamp_groups"])})
    checks.add("invalid_observations_excluded_from_valid_time",
               scalar(con, """SELECT COUNT(*) FROM cb_intervals WHERE eligible_state AND
                              (is_stale OR renting <> 1 OR slots <= 2 OR bikes < 0 OR is_virtual)""") == 0,
               0, "eligible_state never true for stale / not renting / capacity<=2 / negative / virtual rows")

    # Intervals
    neg = scalar(con, "SELECT COUNT(*) FROM cb_intervals WHERE end_raw_utc < start_utc OR end_6h_utc < start_utc OR end_1h_utc > end_6h_utc OR end_6h_utc > end_24h_utc OR end_24h_utc > end_unc_utc OR end_unc_utc > end_raw_utc")
    ovl = scalar(con, "SELECT COUNT(*) FROM cb_intervals WHERE next_ts_utc IS NOT NULL AND end_raw_utc > next_ts_utc")
    checks.add("no_negative_or_overlapping_intervals", neg == 0 and ovl == 0, 0, {"negative_or_misordered": int(neg), "overlapping": int(ovl)})
    rng = con.execute("SELECT MIN(hour_utc), MAX(hour_utc), MIN(CAST(local_hour_start AS DATE)), MAX(CAST(local_hour_start AS DATE)) FROM cb_station_hour").fetchall()[0]
    inside = rng[0] >= tok["period_start_utc"] and rng[1] + dt.timedelta(hours=1) <= tok["period_end_utc"]
    checks.add("no_duration_outside_target_period", inside and str(rng[2]) == "2026-10-01" and str(rng[3]) == "2026-10-30",
               "2026-10-01..2026-10-30 local", [str(x) for x in rng])
    offs = con.execute(f"""SELECT DISTINCT epoch(timezone('America/Chicago', h AT TIME ZONE 'UTC') - h) / 3600
                           FROM (SELECT UNNEST(generate_series(TIMESTAMP '{tok['period_start_utc']}', TIMESTAMP '{tok['period_end_utc']}', INTERVAL 1 HOUR)) h)""").fetchall()
    checks.add("chicago_offset_constant_in_period_no_dst_change", [o[0] for o in offs] == [-5.0], [-5.0], [o[0] for o in offs])
    split = con.execute(f"""
        SELECT (SELECT SUM(observed_raw_s) FROM cb_station_hour),
               (SELECT SUM(epoch(LEAST(end_raw_utc, TIMESTAMP '{tok['period_end_utc']}') - GREATEST(start_utc, TIMESTAMP '{tok['period_start_utc']}')))
                FROM cb_intervals WHERE LEAST(end_raw_utc, TIMESTAMP '{tok['period_end_utc']}') > GREATEST(start_utc, TIMESTAMP '{tok['period_start_utc']}')),
               (SELECT SUM(valid_s_6h) FROM cb_station_hour),
               (SELECT SUM(epoch(LEAST(end_6h_utc, TIMESTAMP '{tok['period_end_utc']}') - GREATEST(start_utc, TIMESTAMP '{tok['period_start_utc']}')))
                FROM cb_intervals WHERE eligible_state AND LEAST(end_6h_utc, TIMESTAMP '{tok['period_end_utc']}') > GREATEST(start_utc, TIMESTAMP '{tok['period_start_utc']}'))""").fetchall()[0]
    checks.add("hour_splitting_preserves_interval_durations", abs(split[0] - split[1]) < 1e-3 and abs(split[2] - split[3]) < 1e-3,
               "pieces sum = clipped interval durations", {"raw": [float(split[0]), float(split[1])], "valid_6h": [float(split[2]), float(split[3])]})
    bad = con.execute("""SELECT
        COUNT(*) FILTER (WHERE rel10_s_6h > valid_s_6h + 1e-6 OR empty_s_6h > fixed_s_6h + 1e-6 OR fixed_s_6h > valid_s_6h + 1e-6
                         OR rel15_s_6h > valid_s_6h + 1e-6 OR rel20_s_6h > valid_s_6h + 1e-6
                         OR rel10_s_1h > valid_s_1h + 1e-6 OR rel10_s_24h > valid_s_24h + 1e-6 OR rel10_s_unc > valid_s_unc + 1e-6),
        COUNT(*) FILTER (WHERE valid_s_6h + invalid_s_6h + cf_excluded_s_6h + network_gap_excluded_s > observed_raw_s + 1e-6
                         OR observed_raw_s > 3600 + 1e-6),
        COUNT(*) FILTER (WHERE rel10_s_6h > rel15_s_6h + 1e-6 OR rel15_s_6h > rel20_s_6h + 1e-6)
        FROM cb_station_hour""").fetchall()[0]
    checks.add("shortage_never_exceeds_valid_duration", bad[0] == 0, 0, int(bad[0]))
    checks.add("valid_never_exceeds_possible_station_hour", bad[1] == 0, 0, int(bad[1]))
    checks.add("relative_thresholds_monotonic_per_station_hour", bad[2] == 0, 0, int(bad[2]))
    t = summary
    checks.add("relative_thresholds_monotonic_overall", t["rel10_rate"] <= t["rel15_rate"] <= t["rel20_rate"],
               "rel10 <= rel15 <= rel20", [t["rel10_rate"], t["rel15_rate"], t["rel20_rate"]])
    checks.add("station_day_valid_le_24h", bool((station_day.valid_hours <= 24 + 1e-9).all()), "<= 24 h",
               float(station_day.valid_hours.max()))
    decomp = (coverage.valid_station_hours + coverage.invalid_state_station_hours + coverage.carry_forward_excluded_station_hours
              + coverage.network_gap_excluded_station_hours + coverage.unobserved_station_hours)
    checks.add("coverage_decomposition_sums_to_possible", np.allclose(decomp, coverage.possible_station_hours, atol=1e-6),
               "valid+invalid+cf+gap+unobserved = possible", float((decomp - coverage.possible_station_hours).abs().max()))

    # Reconciliation
    total_v = float(scalar(con, "SELECT SUM(valid_s_6h)/3600 FROM cb_station_hour JOIN cb_universe USING (nuid)"))
    total_r = float(scalar(con, "SELECT SUM(rel10_s_6h)/3600 FROM cb_station_hour JOIN cb_universe USING (nuid)"))
    sums = {"station_hour": total_v, "daily": float(daily.valid_station_hours.sum()),
            "hourly_by_date": float(hourly_by_date.valid_station_hours.sum()), "hourly": float(hourly.valid_station_hours.sum()),
            "station_day": float(station_day.valid_hours.sum()), "coverage": float(coverage.valid_station_hours.sum())}
    checks.add("daily_and_hourly_duration_totals_reconcile", all(abs(v - total_v) < 1e-3 for v in sums.values())
               and abs(daily.rel10_shortage_station_hours.sum() - total_r) < 1e-3 and abs(hourly.rel10_shortage_station_hours.sum() - total_r) < 1e-3,
               total_v, sums)
    tot_rows = wkwe[wkwe.local_hour.isna()]
    hr_rows = wkwe[wkwe.local_hour.notna()]
    checks.add("weekday_weekend_totals_reconcile",
               abs(tot_rows.valid_station_hours.sum() - total_v) < 1e-3 and abs(hr_rows.valid_station_hours.sum() - total_v) < 1e-3
               and abs(tot_rows.rel10_shortage_station_hours.sum() - total_r) < 1e-3
               and dict(zip(tot_rows.day_type, tot_rows.dates)) == {"weekday": 22, "weekend": 8},
               {"weekday_days": 22, "weekend_days": 8, "valid_h": total_v},
               {"days": dict(zip(tot_rows.day_type, tot_rows.dates)), "valid_h": float(tot_rows.valid_station_hours.sum())})
    pol = sens.set_index("policy")
    checks.add("carry_forward_valid_duration_monotonic_in_cap",
               pol.loc["1h_cap", "valid_station_hours"] <= pol.loc["6h_cap_primary", "valid_station_hours"]
               <= pol.loc["24h_cap", "valid_station_hours"] <= pol.loc["uncapped_network_supported", "valid_station_hours"],
               "1h <= 6h <= 24h <= uncapped", pol["valid_station_hours"].tolist())

    # Rankings / coverage thresholds
    re_ = ranking[ranking.ranking_eligible]
    checks.add("ranking_uses_stated_coverage_threshold", bool((re_.coverage >= MIN_STATION_COVERAGE).all())
               and ranking[~ranking.ranking_eligible].rel10_rank.isna().all() and re_.rel10_rank.is_unique,
               f">= {MIN_STATION_COVERAGE}", {"eligible": int(len(re_)), "min_coverage": float(re_.coverage.min())})
    hr_ok = bool((hourly.loc[hourly.hour_rankable, "panel_dates_adequate_coverage"] >= MIN_ADEQUATE_DATES_PER_HOUR).all()
                 and (hourly.loc[~hourly.hour_rankable, "panel_dates_adequate_coverage"] < MIN_ADEQUATE_DATES_PER_HOUR).all())
    checks.add("hour_ranking_uses_stated_adequacy_rule", hr_ok and summary["hourly"]["peak_hour_equal_day"] in
               hourly.loc[hourly.hour_rankable, "local_hour"].tolist(),
               f"cell coverage >= {MIN_CELL_COVERAGE} on the fixed panel; rankable hours >= {MIN_ADEQUATE_DATES_PER_HOUR} adequate dates",
               {"rankable_hours": int(hourly.hour_rankable.sum()), "non_rankable": summary["hourly"]["non_rankable_hours"]})
    cons_ok = bool((sd_grid[sd_grid.nuid.isin(consistent)].coverage >= MIN_STATION_DAY_COVERAGE).all())
    pw = stab[stab.station_set == "pairwise_both_days"]
    checks.add("daily_stability_uses_stated_station_day_threshold", cons_ok and len(stab) == 2 * 29,
               f"consistent set >= {MIN_STATION_DAY_COVERAGE} on all 30 days; 29 consecutive pairs x 2 sets",
               {"consistent_stations": len(consistent), "rows": int(len(stab)), "pairwise_n_range": [int(pw.stations.min()), int(pw.stations.max())]})

    # ID matching
    dec_dim_unique = scalar(con, "SELECT COUNT(*) = COUNT(DISTINCT station_id) FROM dec_dim")
    dec_rank_unique = scalar(con, "SELECT COUNT(*) = COUNT(DISTINCT station_id) FROM dec_rank")
    no_m2m = match.station_key.is_unique and bool(dec_dim_unique) and bool(dec_rank_unique) and \
        len(match) == int(match.in_october.sum()) + int(match.in_december.sum()) - int((match.in_october & match.in_december).sum())
    checks.add("id_matching_is_one_to_one_no_many_to_many", no_m2m, True,
               {"rows": int(len(match)), "matched": int((match.in_october & match.in_december).sum())})
    checks.add("comparable_stations_coordinate_verified", bool((comp.coordinate_distance_m <= MAX_MATCH_DISTANCE_M).all()),
               f"<= {MAX_MATCH_DISTANCE_M} m", float(comp.coordinate_distance_m.max()))

    # Independent pandas recomputation
    pdv = pandas_recompute(tok)
    sqlv = con.execute(f"""SELECT SUM(valid_s_6h), SUM(rel10_s_6h),
                                  SUM(valid_s_6h) FILTER (WHERE CAST(local_hour_start AS DATE) = DATE '2026-10-15'),
                                  SUM(rel10_s_6h) FILTER (WHERE CAST(local_hour_start AS DATE) = DATE '2026-10-15')
                           FROM cb_station_hour""").fetchall()[0]
    sq = dict(zip(["valid_s", "rel10_s", "oct15_valid_s", "oct15_rel10_s"], map(float, sqlv)))
    checks.add("independent_pandas_duration_weighted_recomputation",
               all(abs(sq[k] - pdv[k]) <= 1e-6 * max(1.0, sq[k]) for k in sq), sq, pdv,
               "pandas: JSON parsing, groupby-shift intervals, 6 h cap and day clipping without hour splitting or DuckDB")

    # Synthetic tests
    syn = synthetic_test(gap_s=10**9)
    dly = syn["daily"].set_index(["nuid", syn["daily"].local_date.astype(str)])
    exp = {("S1", "2026-10-01"): (1.5, 1.5, 1.5, 1.5), ("S1", "2026-10-02"): (15.0, 7.25, 1.25, 7.25)}
    got = {k: tuple(round(float(dly.loc[k, c]), 6) for c in ("valid_hours", "rel10_hours", "empty_hours", "fixed_hours"))
           for k in exp if k in dly.index}
    h = syn["hours"]
    h22 = h[(h.d.astype(str) == "2026-10-01") & (h.h == 22)].valid_s_6h.sum()
    h0 = h[(h.d.astype(str) == "2026-10-02") & (h.h == 0)].valid_s_6h.sum()
    h1 = h[(h.d.astype(str) == "2026-10-02") & (h.h == 1)][["valid_s_6h", "rel10_s_6h"]].sum()
    h3 = h[(h.d.astype(str) == "2026-10-02") & (h.h == 3)][["valid_s_6h", "invalid_s_6h"]].sum()
    oct2 = h[h.d.astype(str) == "2026-10-02"]
    cf = float(oct2.cf_excluded_s_6h.sum()) / 3600
    v1 = float(oct2.valid_s_1h.sum()) / 3600
    vu = float(oct2.valid_s_unc.sum()) / 3600
    ok = (got == exp and h22 == 1800 and h0 == 3600 and float(h1.valid_s_6h) == 3600 and float(h1.rel10_s_6h) == 900
          and float(h3.valid_s_6h) == 0 and float(h3.invalid_s_6h) == 3600 and abs(cf - 8.0) < 1e-9
          and abs(v1 - 3.0) < 1e-9 and abs(vu - 23.0) < 1e-9 and syn["universe"] == ["S1"])
    checks.add("synthetic_intervals_midnight_stale_cap_and_end", ok,
               {"daily": exp, "22h_oct1_s": 1800, "00h_oct2_s": 3600, "01h_valid_rel10_s": [3600, 900], "03h_valid_invalid_s": [0, 3600],
                "cf_excluded_oct2_h": 8.0, "valid_1h_cap_oct2_h": 3.0, "valid_uncapped_oct2_h": 23.0, "universe": ["S1"]},
               {"daily": got, "22h_oct1_s": float(h22), "00h_oct2_s": float(h0), "01h_valid_rel10_s": [float(h1.valid_s_6h), float(h1.rel10_s_6h)],
                "03h_valid_invalid_s": [float(h3.valid_s_6h), float(h3.invalid_s_6h)], "cf_excluded_oct2_h": cf,
                "valid_1h_cap_oct2_h": v1, "valid_uncapped_oct2_h": vu, "universe": syn["universe"]},
               "Event at 22:30 (empty) -> 01:15 crosses local midnight; stale event stops carry-forward; 9 h gap capped at 6 h; "
               "last event carried until the period end only up to the cap; capacity-2 rack never eligible.")
    syn_gap = synthetic_test(gap_s=8 * 3600)
    g2 = syn_gap["hours"]
    g2 = g2[g2.d.astype(str) == "2026-10-02"]
    checks.add("synthetic_network_gap_truncates_interval",
               abs(float(g2.valid_s_6h.sum()) / 3600 - 9.0) < 1e-9 and abs(float(g2.network_gap_excluded_s.sum()) / 3600 - 9.0) < 1e-9,
               {"valid_oct2_h": 9.0, "gap_excluded_oct2_h": 9.0},
               {"valid_oct2_h": float(g2.valid_s_6h.sum()) / 3600, "gap_excluded_oct2_h": float(g2.network_gap_excluded_s.sum()) / 3600},
               "A network-wide silence > threshold starting at the 04:00 event removes that 9 h interval entirely.")

    # Outputs
    for name, st in fig_status.items():
        checks.add(f"figure_{name}", st["ok"], "non-empty, readable", st.get("detail"))
    csv_ok = {}
    for p in sorted(OUT.glob("*.csv")):
        try:
            csv_ok[p.name] = len(pd.read_csv(p)) > 0 or p.name == "network_gaps.csv"
        except Exception as exc:  # noqa: BLE001
            csv_ok[p.name] = f"error: {type(exc).__name__}"
    checks.add("all_csv_outputs_readable", all(v is True for v in csv_ok.values()), True, csv_ok)
    raw_files = [p.name for p in OUT.iterdir() if p.suffix in (".parquet", ".zip", ".db", ".duckdb")]
    checks.add("no_raw_citybikes_data_in_outputs", not raw_files, [], raw_files)
    diff = subprocess.run(["git", "status", "--porcelain", "--", "outputs/feedback_revision", "sql/feedback", "sql/0*.sql",
                           "analysis/run_queries.py", "analysis/run_feedback_analysis.py", "analysis/prepare_feedback_status.py",
                           "analysis/feedback_figures.py", "spark", "collector", "infra", "presentation"]
                          + [str(p.relative_to(ROOT)) for p in (ROOT / "outputs").glob("*") if p.is_file()],
                          cwd=ROOT, capture_output=True, text=True)
    checks.add("existing_project_and_feedback_outputs_unchanged", diff.returncode == 0 and diff.stdout.strip() == "", "",
               diff.stdout.strip() or "clean")

    result = {"generated_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
              "checks_total": len(checks.items), "checks_passed": sum(c["passed"] for c in checks.items),
              "checks_failed": [c["check"] for c in checks.items if not c["passed"]],
              "all_checks_passed": all(c["passed"] for c in checks.items), "checks": checks.items}
    write_json("validation_summary.json", result)
    print(f"Validation: {result['checks_passed']}/{result['checks_total']} passed; failed: {result['checks_failed']}", flush=True)


if __name__ == "__main__":
    main()
