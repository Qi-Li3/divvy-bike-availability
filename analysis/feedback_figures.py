"""Figures for the post-submission follow-up analysis.

Every number plotted comes from a DataFrame produced by the SQL files in sql/feedback/.
Palette: reference data-viz palette (blue = primary capacity-relative rule, gray = context /
original baseline, orange = secondary series or highlight).
"""
from __future__ import annotations

import html
import io
import json
import math
import time
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.dates as mdates  # noqa: E402
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
import requests  # noqa: E402
from matplotlib.patches import Rectangle  # noqa: E402
from PIL import Image  # noqa: E402

BLUE, BLUE_DARK, BLUE_LIGHT = "#257de0", "#1757ac", "#9dc8f7"
ORANGE, AQUA, YELLOW = "#f47230", "#00b894", "#f2a600"
GRAY, GRAY_LIGHT = "#8a8a8a", "#c8c8c8"
INK, INK_2 = "#191919", "#666666"
DPI = 160
# Esri World Light Gray Canvas (base + reference labels); no API key required.
# (CARTO raster tiles were tested first and returned "API KEY REQUIRED" placeholder images.)
ESRI = "https://server.arcgisonline.com/ArcGIS/rest/services/Canvas/{layer}/MapServer/tile/{z}/{y}/{x}"
TILE_LAYERS = ("World_Light_Gray_Base", "World_Light_Gray_Reference")
TILE_ATTRIBUTION = "Basemap tiles © Esri — Esri, DeLorme, NAVTEQ (World Light Gray Canvas)"
USER_AGENT = "divvy-course-analysis/1.0 (non-commercial course project)"

plt.rcParams.update({
    "font.size": 9.5, "axes.edgecolor": GRAY_LIGHT, "axes.labelcolor": INK, "xtick.color": INK_2,
    "ytick.color": INK_2, "axes.titlecolor": INK, "axes.titlesize": 11, "axes.titleweight": "bold",
    "axes.spines.top": False, "axes.spines.right": False, "axes.grid": True, "grid.color": "#ececec",
    "grid.linewidth": 0.8, "axes.axisbelow": True, "legend.frameon": False,
})


def _finish(fig, path: Path, note: str | None = None) -> None:
    fig.tight_layout()
    if note:
        fig.text(0.01, -0.01, note, ha="left", va="top", fontsize=7.5, color=INK_2, wrap=True)
    fig.savefig(path, dpi=DPI, bbox_inches="tight")
    plt.close(fig)


def _check_png(path: Path) -> dict:
    try:
        img = plt.imread(path)
        return {"ok": path.stat().st_size > 0 and img.size > 0,
                "detail": {"bytes": path.stat().st_size, "pixels": f"{img.shape[1]}x{img.shape[0]}"}}
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "detail": f"{type(exc).__name__}: {exc}"}


# --------------------------------------------------------------------------- 1. thresholds
def threshold_comparison(thresholds: pd.DataFrame, path: Path) -> None:
    t = thresholds.sort_values("rule_order")
    labels = ["Fixed\n≤ 2 bikes", "Relative\n≤ 10% (primary)", "Relative\n≤ 15%", "Relative\n≤ 20%"]
    colors = [GRAY, BLUE, BLUE_LIGHT, BLUE_LIGHT]
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.4))
    ax = axes[0]
    bars = ax.bar(labels, t["shortage_rate"] * 100, color=colors, width=0.6)
    for b, (_, r) in zip(bars, t.iterrows()):
        ax.text(b.get_x() + b.get_width() / 2, b.get_height() + 0.6,
                f"{r.shortage_rate:.1%}\n{int(r.shortage_obs):,} / {int(r.valid_obs):,}",
                ha="center", va="bottom", fontsize=8, color=INK)
    ax.set_ylabel("Shortage observations (% of eligible observations)")
    ax.set_ylim(0, max(t["shortage_rate"] * 100) * 1.3)
    ax.set_title("Observation-level shortage rate")
    ax = axes[1]
    bars = ax.bar(labels, t["stations_100pct_shortage"], color=colors, width=0.6)
    for b, (_, r) in zip(bars, t.iterrows()):
        ax.text(b.get_x() + b.get_width() / 2, b.get_height() + 3,
                f"{int(r.stations_100pct_shortage)}\nTop-20 overlap {int(r.top20_overlap_with_fixed)}/20",
                ha="center", va="bottom", fontsize=8, color=INK)
    ax.set_ylabel(f"Stations short in 100% of observations (of {int(t.stations_ranked_min10_obs.iloc[0]):,})")
    ax.set_ylim(0, max(t["stations_100pct_shortage"]) * 1.3)
    ax.set_title("Stations always short under each rule")
    fig.suptitle("Same 1,787,782 eligible observations, four shortage definitions "
                 "(original window, 2026-12-05 22:58 to 12-07 01:27 Chicago)", fontsize=10.5, color=INK)
    _finish(fig, path, "Differences reflect the changed definition, not a change in bike availability. "
                       "Eligible = valid, coded operational location, capacity > 2. 10% / 15% / 20% are heuristic thresholds.")


# --------------------------------------------------------------------------- 2. top 20
def capacity_relative_top20(ranking: pd.DataFrame, path: Path) -> None:
    top = ranking.sort_values("rel10_rank").head(20).iloc[::-1]
    names = [f"{r.station_name}  (cap {int(r.capacity)}, fixed rank {int(r.fixed_rank)})" for r in top.itertuples()]
    empty = top["empty_rate"] * 100
    rest = (top["rel10_shortage_rate"] - top["empty_rate"]) * 100
    fig, ax = plt.subplots(figsize=(10, 7.2))
    ax.barh(names, empty, color=BLUE_DARK, label="0 bikes", height=0.7, edgecolor="white", linewidth=1)
    ax.barh(names, rest, left=empty, color=BLUE_LIGHT, label="1 bike up to 10% of capacity", height=0.7,
            edgecolor="white", linewidth=1)
    for y, r in enumerate(top.itertuples()):
        ax.text(r.rel10_shortage_rate * 100 + 1, y, f"{r.rel10_shortage_rate:.0%}  (n={int(r.valid_obs)})",
                va="center", fontsize=7.5, color=INK)
    ax.set_xlim(0, 118)
    ax.set_xticks(range(0, 101, 20))
    ax.set_xlabel("Share of eligible observations (%)")
    ax.grid(axis="y", visible=False)
    ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.07), ncol=2, fontsize=8)
    ties = int((ranking["rel10_shortage_rate"] == top["rel10_shortage_rate"].min()).sum())
    ax.set_title("Top 20 stations by capacity-relative shortage (bikes ≤ 10% of capacity)")
    _finish(fig, path, f"Original Silver window (1,578 snapshots, 1,176 stations with ≥ 10 eligible observations). "
                       f"{ties} stations share the 20th-place rate; order among ties follows the original tie-break "
                       "(empty rate, average bikes, capacity, station_id).")


# --------------------------------------------------------------------------- 3. coverage
def collection_coverage(hourly_snaps: pd.DataFrame, gaps: pd.DataFrame, path: Path) -> None:
    h = hourly_snaps.pivot_table(index="local_hour_start", columns="data_source", values="snapshots",
                                 aggfunc="sum", fill_value=0).sort_index()
    for c in ("silver_committed", "bronze_local_supplement"):
        if c not in h:
            h[c] = 0
    x = pd.to_datetime(h.index)
    width = pd.Timedelta(minutes=54)
    fig, ax = plt.subplots(figsize=(11.5, 4))
    ax.bar(x, h["silver_committed"], width=width, align="edge", color=BLUE,
           label="Committed Spark Silver (original submission)")
    ax.bar(x, h["bronze_local_supplement"], width=width, align="edge", bottom=h["silver_committed"],
           color=ORANGE, label="Archived Bronze, transformed locally (supplement)")
    between = gaps[gaps["is_between_windows"]]
    for r in between.itertuples():
        ax.axvspan(pd.Timestamp(r.gap_start_local), pd.Timestamp(r.gap_end_local), color="#f2f2f2", zorder=0)
        mid = pd.Timestamp(r.gap_start_local) + (pd.Timestamp(r.gap_end_local) - pd.Timestamp(r.gap_start_local)) / 2
        ax.text(mid, 33, f"Collection interruption\n{r.gap_hours:.1f} h, no data", ha="center", va="center",
                fontsize=9, color=INK_2)
    ax.set_ylim(0, 78)
    ax.set_yticks(range(0, 61, 15))
    ax.set_ylabel("Snapshots collected per local hour")
    ax.xaxis.set_major_locator(mdates.HourLocator(byhour=[0, 12]))
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%a %b %d\n%H:%M"))
    ax.legend(loc="upper center", ncol=2, fontsize=8, bbox_to_anchor=(0.5, 1.0))
    total = int(h.values.sum())
    ax.set_title(f"Observed GBFS snapshots by Chicago local hour ({total:,} snapshots; Window A and Window B)")
    _finish(fig, path, "Not continuous monitoring: two windows separated by a collection interruption. "
                       "Window A: Dec 5 22:58 to Dec 7 02:44; Window B: Dec 8 22:32 to Dec 9 01:12 (Chicago).")


# --------------------------------------------------------------------------- 4. stability
def stability_scatter(stab: pd.DataFrame, stability: dict, path: Path) -> None:
    e = stab[stab["eligible"]].copy()
    both = e[(e["rank_a"] <= 20) & (e["rank_b"] <= 20)]
    rng = np.random.default_rng(7)
    jitter = lambda n: rng.uniform(-0.8, 0.8, n)  # noqa: E731  (display only; disclosed on chart)
    fig, ax = plt.subplots(figsize=(7.2, 6.6))
    ax.plot([0, 100], [0, 100], color=GRAY_LIGHT, linewidth=1.2, zorder=1)
    ax.scatter(e["rel10_rate_a"] * 100 + jitter(len(e)), e["rel10_rate_b"] * 100 + jitter(len(e)),
               s=12, color=BLUE, alpha=0.35, linewidths=0, label="Eligible station", zorder=2)
    ax.scatter(both["rel10_rate_a"] * 100, both["rel10_rate_b"] * 100, s=46, color=ORANGE,
               edgecolor="white", linewidth=1.2, label="Top 20 in both windows", zorder=3)
    ax.set_xlim(-3, 103)
    ax.set_ylim(-3, 103)
    ax.set_xlabel("Window A relative shortage rate (%)  ·  Sat Dec 5 23:00 to Sun 01:00")
    ax.set_ylabel("Window B relative shortage rate (%)  ·  Tue Dec 8 23:00 to Wed 01:00")
    t10, t20 = stability["top_k"]["top10"], stability["top_k"]["top20"]
    txt = (f"n = {stability['eligible_stations']} stations (≥ {stability['coverage_threshold_each_window']:.0%} of "
           f"{stability['common_slots']} common minute slots in each window)\n"
           f"Spearman ρ = {stability['spearman_rho']:.3f}\n"
           f"Top-10 overlap {t10['overlap']}/10 · Top-20 overlap {t20['overlap']}/20 "
           f"(Jaccard {t20['jaccard']:.2f})\n"
           f"{stability['stations_zero_rate_both_windows']} stations at 0% in both windows\n"
           f"Ties at 100%: {stability['tie_aware']['stations_100pct_a']} (A), {stability['tie_aware']['stations_100pct_b']} (B), "
           f"{stability['tie_aware']['stations_100pct_both']} in both; Top-K cuts fall inside these ties")
    ax.text(0.02, 0.98, txt, transform=ax.transAxes, va="top", fontsize=8, color=INK,
            bbox={"facecolor": "white", "edgecolor": GRAY_LIGHT, "boxstyle": "round,pad=0.4"})
    ax.legend(loc="center", bbox_to_anchor=(0.62, 0.42), fontsize=8, frameon=True, facecolor="white",
              edgecolor=GRAY_LIGHT)
    ax.set_title("Matched-time station shortage stability (bikes ≤ 10% of capacity)")
    _finish(fig, path, "Blue points jittered ±0.8 pp for visibility only. Two 2-hour late-evening intervals cannot "
                       "establish a recurring weekly pattern.")


# --------------------------------------------------------------------------- 5. hourly
def hourly_comparison(hourly: pd.DataFrame, path: Path) -> None:
    panels = [("original_silver", "Original Silver (submission)"), ("extended_all", "Extended: Windows A + B"),
              ("extended_window_A", "Extended: Window A only"), ("extended_window_B", "Extended: Window B only")]
    fig, axes = plt.subplots(2, 2, figsize=(11.5, 7), sharex=True, sharey=True)
    for ax, (ds, title) in zip(axes.flat, panels):
        sub = hourly[hourly["dataset"] == ds]
        for rule, color, label, style in (("fixed_le_2", GRAY, "Fixed ≤ 2 bikes", "--"),
                                          ("relative_10pct", BLUE, "Relative ≤ 10% of capacity", "-")):
            s = sub[sub["rule"] == rule].set_index("local_hour").reindex(range(24))
            ax.plot(s.index, s["shortage_rate"] * 100, style, color=color, marker="o", markersize=3.5,
                    linewidth=2, label=label)
        snaps = sub[sub["rule"] == "fixed_le_2"]
        dates = sorted({d for v in snaps["local_dates"].dropna() for d in v.split(";")})
        ax.set_title(f"{title}", fontsize=10)
        ax.text(0.01, 0.30, f"{int(snaps['snapshots'].sum()):,} snapshots · {len(snaps)} local hours with data\n"
                            f"dates: {dates[0]} … {dates[-1]}" if dates else "no data",
                transform=ax.transAxes, va="top", fontsize=7.5, color=INK_2)
        ax.set_xticks(range(0, 24, 2))
        ax.set_xlim(-0.5, 23.5)
    for ax in axes[1]:
        ax.set_xlabel("Chicago local hour")
    for ax in axes[:, 0]:
        ax.set_ylabel("Shortage (% of eligible observations)")
    axes[0, 0].set_ylim(0, None)
    axes[0, 0].legend(loc="lower right", fontsize=8)
    fig.suptitle("Shortage rate by local hour: fixed vs capacity-relative definition", fontsize=11.5, color=INK)
    _finish(fig, path, "Most hours are observed on only one local date (Window B covers hours 22, 23, 0, 1 only). "
                       "An observed peak hour is not evidence of the usual peak across weeks.")


# --------------------------------------------------------------------------- 6/7. demand
def demand_lines(frame: pd.DataFrame, path: Path, title: str) -> None:
    fig, ax = plt.subplots(figsize=(9.5, 4.8))
    for dtype, color in (("weekday", BLUE), ("weekend", ORANGE)):
        s = frame[frame["day_type"] == dtype].sort_values("local_hour")
        days = int(s["calendar_days"].iloc[0])
        ax.plot(s["local_hour"], s["avg_daily_departures"], color=color, linewidth=2, marker="o", markersize=3.5)
        peak = s.loc[s["avg_daily_departures"].idxmax()]
        ax.annotate(f"{dtype.capitalize()} ({days} days)\npeak {int(peak.local_hour):02d}:00, "
                    f"{peak.avg_daily_departures:,.0f}/day",
                    (peak.local_hour, peak.avg_daily_departures), xytext=(10, 4), textcoords="offset points",
                    fontsize=8, color=INK)
    ax.set_xticks(range(0, 24, 2))
    ax.set_xlabel("Chicago local hour of trip start")
    ax.set_ylabel("Average departures per calendar day")
    ax.set_ylim(0, frame["avg_daily_departures"].max() * 1.18)
    ax.set_xlim(-0.5, 23.5)
    p0, p1 = frame["period_start_local"].iloc[0], frame["period_end_local"].iloc[0]
    ax.set_title(f"{title} ({str(p0)[:10]} to {str(p1)[:10]})")
    _finish(fig, path, "Completed departures = observed usage, not latent or unmet demand; trip history cannot "
                       "reconstruct historical station inventory. Denominator = calendar days of each day type.")


# --------------------------------------------------------------------------- 8. map
def _merc(lon, lat):
    x = np.radians(lon) * 6378137.0
    y = np.log(np.tan(np.pi / 4 + np.radians(lat) / 2)) * 6378137.0
    return x, y


def _tile_xy(lon, lat, z):
    n = 2 ** z
    x = (lon + 180.0) / 360.0 * n
    y = (1 - math.log(math.tan(math.radians(lat)) + 1 / math.cos(math.radians(lat))) / math.pi) / 2 * n
    return x, y


def _fetch_tile(session, layer: str, z: int, x: int, y: int, cache: Path) -> np.ndarray:
    f = cache / f"{layer}_{z}_{x}_{y}.img"
    if not f.exists():
        r = session.get(ESRI.format(layer=layer, z=z, x=x, y=y), timeout=20)
        r.raise_for_status()
        if not r.headers.get("content-type", "").startswith("image/"):
            raise ValueError(f"non-image tile response for {layer} {z}/{x}/{y}")
        f.write_bytes(r.content)
        time.sleep(0.05)
    return np.asarray(Image.open(io.BytesIO(f.read_bytes())).convert("RGBA"), dtype=float) / 255.0


def _basemap(ax, lon_min, lon_max, lat_min, lat_max, cache: Path, z: int = 11) -> tuple[bool, str]:
    cache.mkdir(parents=True, exist_ok=True)
    x0, y0 = _tile_xy(lon_min, lat_max, z)
    x1, y1 = _tile_xy(lon_max, lat_min, z)
    tx = range(int(x0), int(x1) + 1)
    ty = range(int(y0), int(y1) + 1)
    session = requests.Session()
    session.headers["User-Agent"] = USER_AGENT
    n = 2 ** z
    def t2lon(x): return x / n * 360.0 - 180.0  # noqa: E704
    def t2lat(y): return math.degrees(math.atan(math.sinh(math.pi * (1 - 2 * y / n))))  # noqa: E704
    left, top = _merc(t2lon(tx.start), t2lat(ty.start))
    right, bottom = _merc(t2lon(tx.stop), t2lat(ty.stop))
    layers_used = []
    for i, layer in enumerate(TILE_LAYERS):
        try:
            img = np.concatenate([np.concatenate([_fetch_tile(session, layer, z, x, y, cache) for x in tx], axis=1)
                                  for y in ty], axis=0)
        except Exception:  # noqa: BLE001  labels layer is optional
            if i == 0:
                raise
            continue
        ax.imshow(img, extent=(left, right, bottom, top), zorder=0.5 + i, interpolation="lanczos")
        layers_used.append(layer)
    return True, f"{len(tx) * len(ty)} Esri tiles per layer at zoom {z}: {', '.join(layers_used)}"


LOOP_BOX = (-87.646, -87.614, 41.876, 41.890)   # lon_min, lon_max, lat_min, lat_max (display inset only)


def _plot_stations(ax, elig, top, small=9, big=150, font=6.8):
    ex, ey = _merc(elig["longitude"].to_numpy(), elig["latitude"].to_numpy())
    ax.scatter(ex, ey, s=small, color="#5d6b7a", alpha=0.6, linewidths=0, zorder=3,
               label=f"Eligible coded station (n={len(elig):,}, incl. Top 20)")
    tx, ty = _merc(top["longitude"].to_numpy(), top["latitude"].to_numpy())
    ax.scatter(tx, ty, s=big, color=ORANGE, edgecolor="white", linewidth=1.5, zorder=4,
               label="Top 20 relative shortage (numbered by rank)")
    for (x, y, r) in zip(tx, ty, top["rel10_rank"]):
        ax.text(x, y, str(int(r)), ha="center", va="center", fontsize=font, color="white",
                fontweight="bold", zorder=5)


def _frame(ax, lon_min, lon_max, lat_min, lat_max):
    x0, y0 = _merc(lon_min, lat_min)
    x1, y1 = _merc(lon_max, lat_max)
    ax.set_xlim(x0, x1)
    ax.set_ylim(y0, y1)
    ax.set_xticks([])
    ax.set_yticks([])
    ax.grid(False)
    for sp in ax.spines.values():
        sp.set_visible(True)
        sp.set_color(GRAY)


def station_map_png(map_data: pd.DataFrame, path: Path, cache: Path) -> dict:
    elig = map_data[map_data["map_eligible"]]
    top = map_data[map_data["is_top20"]].sort_values("rel10_rank")
    tied = int((elig["rel10_shortage_rate"] == top["rel10_shortage_rate"].min()).sum())
    pad = 0.015
    lon_min, lon_max = elig["longitude"].min() - pad, elig["longitude"].max() + pad
    lat_min, lat_max = elig["latitude"].min() - pad, elig["latitude"].max() + pad
    fig = plt.figure(figsize=(14, 11))
    ax = fig.add_axes([0.0, 0.04, 0.55, 0.9])
    basemap_used, basemap_note = False, ""
    try:
        basemap_used, basemap_note = _basemap(ax, lon_min, lon_max, lat_min, lat_max, cache, z=11)
    except Exception as exc:  # noqa: BLE001
        basemap_note = f"basemap unavailable ({type(exc).__name__}); plain Web-Mercator coordinates shown"
    _plot_stations(ax, elig, top)
    _frame(ax, lon_min, lon_max, lat_min, lat_max)
    ax.legend(loc="lower left", fontsize=8.5, frameon=True, facecolor="white", edgecolor=GRAY_LIGHT)
    ax.text(0.01, 0.995, TILE_ATTRIBUTION if basemap_used else "No basemap: Web-Mercator projected coordinates only",
            transform=ax.transAxes, ha="left", va="top", fontsize=7, color=INK_2,
            bbox={"facecolor": "white", "alpha": 0.85, "edgecolor": "none", "pad": 1})
    # Loop inset (display aid only) when several Top-20 stations cluster downtown.
    in_loop = top[top["longitude"].between(LOOP_BOX[0], LOOP_BOX[1]) & top["latitude"].between(LOOP_BOX[2], LOOP_BOX[3])]
    inset_note = None
    if len(in_loop) >= 2:
        bx0, by0 = _merc(LOOP_BOX[0], LOOP_BOX[2])
        bx1, by1 = _merc(LOOP_BOX[1], LOOP_BOX[3])
        ax.add_patch(Rectangle((bx0, by0), bx1 - bx0, by1 - by0, fill=False, edgecolor=INK, linewidth=1, zorder=6))
        ins = ax.inset_axes([0.47, 0.56, 0.52, 0.43])
        try:
            _basemap(ins, *LOOP_BOX, cache, z=14)
        except Exception:  # noqa: BLE001
            pass
        e_loop = elig[elig["longitude"].between(LOOP_BOX[0], LOOP_BOX[1]) & elig["latitude"].between(LOOP_BOX[2], LOOP_BOX[3])]
        _plot_stations(ins, e_loop, in_loop, small=22, big=170, font=7.5)
        _frame(ins, *LOOP_BOX)
        ins.set_title("Loop / West Loop detail", fontsize=8.5, color=INK, pad=3)
        inset_note = f"{len(in_loop)} Top-20 stations in Loop inset"
    # Side table
    tab = fig.add_axes([0.57, 0.04, 0.42, 0.9])
    tab.axis("off")
    tab.text(0, 1.0, "Top 20 stations: bikes ≤ 10% of capacity", fontsize=12, fontweight="bold", color=INK, va="top")
    tab.text(0, 0.968, "Rank · station · capacity · relative shortage · empty · eligible obs (Window A + B)",
             fontsize=8, color=INK_2, va="top")
    yy = 0.935
    for r in top.itertuples():
        name = r.station_name if len(r.station_name) <= 40 else r.station_name[:38] + "…"
        tab.text(0, yy, f"{int(r.rel10_rank):>2}", fontsize=8.5, color=ORANGE, fontweight="bold", va="top")
        tab.text(0.05, yy, name, fontsize=8.5, color=INK, va="top")
        tab.text(0.05, yy - 0.018,
                 f"cap {int(r.capacity)} · short {r.rel10_shortage_rate:.1%} · empty {r.empty_rate:.1%} · "
                 f"n = {int(r.valid_obs):,} ({int(r.valid_obs_a):,} + {int(r.valid_obs_b):,})",
                 fontsize=7.5, color=INK_2, va="top")
        yy -= 0.041
    snaps_a = int(round(top["valid_obs_a"].iloc[0] / top["observation_coverage_a"].iloc[0]))
    snaps_b = int(round(top["valid_obs_b"].iloc[0] / top["observation_coverage_b"].iloc[0]))
    tab.text(0, yy - 0.01,
             f"Eligibility: valid observation, coded station, capacity > 2, and an eligible observation in ≥ 80% of\n"
             f"snapshots in EACH window (A: {snaps_a:,}, B: {snaps_b:,}). {tied} eligible stations share the 20th-place rate\n"
             f"({top['rel10_shortage_rate'].min():.1%}); order within ties: empty rate, average bikes, capacity, station_id.\n"
             "Pooled A + B: Window A has ~10× more snapshots and dominates. About 1.2 days of observed\n"
             "snapshots, mostly one weekend; descriptive only, not a recurring pattern. 10% is a heuristic.",
             fontsize=7.5, color=INK_2, va="top")
    fig.suptitle("Where Divvy stations ran short most often (extended observation windows, Dec 5–9, 2026)",
                 x=0.01, ha="left", fontsize=13, color=INK)
    fig.savefig(path, dpi=DPI, bbox_inches="tight")
    plt.close(fig)
    return {"basemap": basemap_used, "basemap_note": basemap_note, "inset": inset_note,
            "eligible_stations_tied_at_rank20_rate": tied}


def station_map_html(map_data: pd.DataFrame, path: Path) -> None:
    elig = map_data[map_data["map_eligible"]].copy()
    cols = ["rel10_rank", "station_id", "station_name", "latitude", "longitude", "capacity", "valid_obs",
            "valid_obs_a", "valid_obs_b", "observation_coverage", "observation_coverage_a",
            "observation_coverage_b", "rel10_shortage_rate", "empty_rate",
            "fixed_shortage_rate", "is_top20"]
    records = json.loads(elig[cols].to_json(orient="records"))
    top = elig[elig["is_top20"]].sort_values("rel10_rank")
    total = int(map_data["total_snapshots"].iloc[0])
    tied = int((elig["rel10_shortage_rate"] == top["rel10_shortage_rate"].min()).sum())
    rows = "\n".join(
        f"<tr><td>{int(r.rel10_rank)}</td><td>{html.escape(r.station_name)}</td><td>{int(r.capacity)}</td>"
        f"<td>{r.rel10_shortage_rate:.1%}</td><td>{r.empty_rate:.1%}</td><td>{int(r.valid_obs):,}</td>"
        f"<td>{int(r.valid_obs_a):,} / {int(r.valid_obs_b):,}</td><td>{r.observation_coverage_a:.1%} / {r.observation_coverage_b:.1%}</td></tr>"
        for r in top.itertuples())
    page = f"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8">
<title>Divvy relative shortage map (extended windows)</title>
<meta name="viewport" content="width=device-width, initial-scale=1">
<link rel="stylesheet" href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css">
<script src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js"></script>
<style>
 .viz-root {{ --surface-1:#ffffff; --text-primary:#191919; --text-secondary:#666666; --series-1:{ORANGE}; --context:#5d6b7a; }}
 body {{ margin:0; font-family: system-ui, -apple-system, Segoe UI, Roboto, sans-serif; color:var(--text-primary); background:var(--surface-1); }}
 header {{ padding:12px 16px 4px; }} h1 {{ font-size:18px; margin:0 0 4px; }}
 p.note {{ font-size:12px; color:var(--text-secondary); margin:2px 0; max-width:1100px; }}
 #map {{ height:640px; margin:8px 16px; border:1px solid #ddd; }}
 table {{ border-collapse:collapse; margin:8px 16px 24px; font-size:12px; }}
 th, td {{ border-bottom:1px solid #eee; padding:4px 8px; text-align:left; }} th {{ color:var(--text-secondary); font-weight:600; }}
 .rank-icon {{ background:var(--series-1); color:#fff; border:2px solid #fff; border-radius:50%; text-align:center;
   font:bold 11px/18px system-ui, sans-serif; box-shadow:0 0 2px rgba(0,0,0,.4); }}
 .legend {{ background:#fff; padding:6px 8px; font-size:12px; line-height:18px; border-radius:4px; box-shadow:0 0 3px rgba(0,0,0,.3); }}
 .dot {{ display:inline-block; width:10px; height:10px; border-radius:50%; margin-right:6px; vertical-align:middle; }}
</style></head>
<body class="viz-root">
<header>
<h1>Where Divvy stations ran short most often: bikes &le; 10% of capacity</h1>
<p class="note">Extended observation data: Window A (Dec 5 22:58 &ndash; Dec 7 02:44 Chicago) and Window B (Dec 8 22:32 &ndash; Dec 9 01:12),
{total:,} observed snapshots with a 43.8-hour collection interruption between them. Stations shown: valid, coded operational locations with capacity &gt; 2
and an eligible observation in &ge; 80% of snapshots in <em>each</em> window. Window A has ~10&times; more snapshots than Window B and dominates the pooled rate.
{tied} eligible stations share the 20th-place rate; order within ties: empty rate, average bikes, capacity, station_id.</p>
<p class="note">Descriptive only: about 1.2 days of observed snapshots, mostly one weekend; not a recurring pattern. 10% is a heuristic threshold.
Hover or click a marker for details; the Top 20 are also listed in the table below.</p>
</header>
<div id="map" role="img" aria-label="Map of Chicago Divvy stations with the Top 20 relative-shortage stations highlighted"></div>
<table><caption style="text-align:left;font-weight:600;padding:4px 0">Top 20 stations (deterministic tie-break: empty rate, average bikes, capacity, station_id)</caption>
<thead><tr><th>Rank</th><th>Station</th><th>Capacity</th><th>Relative shortage</th><th>Empty</th><th>Eligible obs</th><th>Obs A / B</th><th>Coverage A / B</th></tr></thead>
<tbody>
{rows}
</tbody></table>
<script>
const stations = {json.dumps(records)};
const map = L.map('map');
const esri = 'https://server.arcgisonline.com/ArcGIS/rest/services/Canvas/';
L.tileLayer(esri + 'World_Light_Gray_Base/MapServer/tile/{{z}}/{{y}}/{{x}}', {{
  attribution: 'Tiles &copy; Esri &mdash; Esri, DeLorme, NAVTEQ', maxZoom: 16 }}).addTo(map);
L.tileLayer(esri + 'World_Light_Gray_Reference/MapServer/tile/{{z}}/{{y}}/{{x}}', {{ maxZoom: 16 }}).addTo(map);
const pct = v => (v === null ? 'n/a' : (100 * v).toFixed(1) + '%');
const esc = s => String(s).replace(/[&<>"']/g, c => ({{'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}}[c]));
const info = s => `<b>${{esc(s.station_name)}}</b>${{s.is_top20 ? ' &middot; rank ' + s.rel10_rank : ''}}<br>` +
  `Capacity: ${{s.capacity}}<br>Relative shortage (&le;10%): ${{pct(s.rel10_shortage_rate)}}<br>` +
  `Empty (0 bikes): ${{pct(s.empty_rate)}}<br>Fixed &le;2 rate: ${{pct(s.fixed_shortage_rate)}}<br>` +
  `Eligible obs: ${{s.valid_obs.toLocaleString()}} (A ${{s.valid_obs_a.toLocaleString()}} / B ${{s.valid_obs_b.toLocaleString()}})<br>` +
  `Coverage: ${{pct(s.observation_coverage_a)}} of Window A, ${{pct(s.observation_coverage_b)}} of Window B snapshots`;
const bounds = [];
stations.filter(s => !s.is_top20).forEach(s => {{
  bounds.push([s.latitude, s.longitude]);
  L.circleMarker([s.latitude, s.longitude], {{radius: 3.5, color: '#ffffff', weight: 0.6, fillColor: '#5d6b7a', fillOpacity: 0.65}})
   .bindTooltip(info(s)).addTo(map);
}});
stations.filter(s => s.is_top20).sort((a, b) => b.rel10_rank - a.rel10_rank).forEach(s => {{
  bounds.push([s.latitude, s.longitude]);
  L.marker([s.latitude, s.longitude], {{icon: L.divIcon({{className: 'rank-icon', html: s.rel10_rank, iconSize: [22, 22]}}),
    zIndexOffset: 1000, title: s.station_name}}).bindTooltip(info(s)).bindPopup(info(s)).addTo(map);
}});
map.fitBounds(bounds, {{padding: [10, 10]}});
const legend = L.control({{position: 'bottomleft'}});
legend.onAdd = () => {{ const d = L.DomUtil.create('div', 'legend');
  d.innerHTML = '<span class="dot" style="background:{ORANGE}"></span>Top 20 (numbered)<br>' +
                '<span class="dot" style="background:#5d6b7a"></span>Other eligible station (n=' + (stations.length - 20) + ')';
  return d; }};
legend.addTo(map);
</script>
</body></html>
"""
    path.write_text(page, encoding="utf-8")


# --------------------------------------------------------------------------- driver
def make_all(out: Path, work: Path, *, thresholds, ranking, hourly_snaps, gaps, stab, stability, hourly,
             hist, dec, map_data, windows) -> dict:
    status = {}
    jobs = {
        "shortage_threshold_comparison.png": lambda p: threshold_comparison(thresholds, p),
        "capacity_relative_top20.png": lambda p: capacity_relative_top20(ranking, p),
        "collection_coverage.png": lambda p: collection_coverage(hourly_snaps, gaps, p),
        "station_shortage_stability.png": lambda p: stability_scatter(stab, stability, p),
        "hourly_shortage_comparison.png": lambda p: hourly_comparison(hourly, p),
        "historical_weekday_weekend_demand.png": lambda p: demand_lines(
            hist, p, "Historical average daily departures by hour, weekday vs weekend"),
        "december_weekday_weekend_demand.png": lambda p: demand_lines(
            dec, p, "December 2025 average daily departures by hour, weekday vs weekend"),
    }
    for name, job in jobs.items():
        path = out / name
        try:
            job(path)
            status[name] = _check_png(path)
        except Exception as exc:  # noqa: BLE001
            status[name] = {"ok": False, "detail": f"{type(exc).__name__}: {exc}"}
        print(f"figure {name}: {status[name]}")
    path = out / "station_shortage_map.png"
    try:
        info = station_map_png(map_data, path, work / "tiles")
        status["station_shortage_map.png"] = _check_png(path)
        status["station_shortage_map.png"]["detail"] = {**status["station_shortage_map.png"]["detail"], **info}
    except Exception as exc:  # noqa: BLE001
        status["station_shortage_map.png"] = {"ok": False, "detail": f"{type(exc).__name__}: {exc}"}
    print(f"figure station_shortage_map.png: {status['station_shortage_map.png']}")
    path = out / "station_shortage_map.html"
    try:
        station_map_html(map_data, path)
        text = path.read_text(encoding="utf-8")
        n_top = sum(1 for r in json.loads(text.split("const stations = ", 1)[1].split(";\n", 1)[0]) if r["is_top20"])
        status["station_shortage_map.html"] = {"ok": path.stat().st_size > 0 and n_top == 20,
                                               "detail": {"bytes": path.stat().st_size, "top20_markers": n_top,
                                                          "renderer": "Leaflet 1.9.4 (CDN) + Esri World Light Gray Canvas tiles"}}
    except Exception as exc:  # noqa: BLE001
        status["station_shortage_map.html"] = {"ok": False, "detail": f"{type(exc).__name__}: {exc}"}
    print(f"figure station_shortage_map.html: {status['station_shortage_map.html']}")
    return status
