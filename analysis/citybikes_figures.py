"""Figures for the CityBikes October 2026 historical availability extension.

Every plotted number comes from DataFrames produced by sql/citybikes/*.sql (or the stability /
comparison frames derived from them in run_citybikes_analysis.py). Reuses the palette and the
Esri basemap helpers of analysis/feedback_figures.py.
"""
from __future__ import annotations

from pathlib import Path

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from matplotlib.patches import Rectangle

from feedback_figures import (BLUE, BLUE_DARK, BLUE_LIGHT, DPI, GRAY, GRAY_LIGHT, INK, INK_2, LOOP_BOX, ORANGE,
                              TILE_ATTRIBUTION, _basemap, _check_png, _finish, _frame, _merc)

SOURCE_NOTE = "Bike-share data by CityBikes contributors and available from https://data.citybik.es (ODbL v1.0)."
PERIOD = "Oct 1–30, 2026 (Chicago local)"


def _weekend_shading(ax, dates):
    for d in dates:
        if pd.Timestamp(d).dayofweek >= 5:
            ax.axvspan(pd.Timestamp(d) - pd.Timedelta(hours=12), pd.Timestamp(d) + pd.Timedelta(hours=12),
                       color="#f3f3f3", zorder=0, linewidth=0)


def daily_figure(daily: pd.DataFrame, coverage: pd.DataFrame, path: Path) -> None:
    d = daily.copy()
    d["local_date"] = pd.to_datetime(d.local_date)
    c = coverage.copy()
    c["local_date"] = pd.to_datetime(c.local_date)
    fig, (ax, ax2) = plt.subplots(2, 1, figsize=(10, 6.2), sharex=True, gridspec_kw={"height_ratios": [2.3, 1]})
    _weekend_shading(ax, d.local_date)
    _weekend_shading(ax2, d.local_date)
    ax.plot(d.local_date, d.fixed_shortage_rate * 100, color=GRAY, lw=1.6, marker="o", ms=3,
            label="Fixed rule: ≤ 2 bikes")
    ax.plot(d.local_date, d.rel10_shortage_rate * 100, color=BLUE, lw=2.2, marker="o", ms=3.5,
            label="Primary: bikes ≤ 10% of capacity")
    ax.plot(d.local_date, d.empty_rate * 100, color=BLUE_LIGHT, lw=1.4, marker="o", ms=2.5, label="Empty (0 bikes)")
    ax.set_ylabel("Share of valid station-time (%)")
    ax.set_ylim(0, max(d.fixed_shortage_rate.max() * 100 * 1.15, 5))
    ax.legend(loc="upper left", ncol=3, fontsize=8.5)
    ax.set_title(f"Daily time-weighted shortage, {PERIOD}", loc="left")
    ax2.bar(c.local_date, c.valid_coverage * 100, color=BLUE_LIGHT, width=0.7)
    ax2.set_ylabel("Valid coverage (%)")
    ax2.set_ylim(0, 100)
    ax2.xaxis.set_major_formatter(plt.matplotlib.dates.DateFormatter("%b %d"))
    fig.autofmt_xdate(rotation=0, ha="center")
    n = int(coverage.universe_stations.iloc[0])
    _finish(fig, path,
            f"Rate = shortage station-hours / valid station-hours per local day (6 h carry-forward cap); shaded = weekend. "
            f"Coverage = valid station-hours / ({n:,} stations × 24 h). "
            f"Inventory-change events, not snapshots. {SOURCE_NOTE}")


def hourly_figure(hourly: pd.DataFrame, path: Path, panel_n: int) -> None:
    h = hourly.sort_values("local_hour")
    fig, (ax, ax2) = plt.subplots(2, 1, figsize=(10, 6.4), sharex=True, gridspec_kw={"height_ratios": [2.3, 1]})
    ax.fill_between(h.local_hour, h.panel_rel10_min_across_dates * 100, h.panel_rel10_max_across_dates * 100,
                    color=BLUE_LIGHT, alpha=0.45, linewidth=0, label="Panel: range across adequately covered dates")
    ax.plot(h.local_hour, h.panel_rel10_equal_day_mean * 100, color=BLUE, lw=2.2, marker="o", ms=3.5,
            label=f"Panel (n = {panel_n:,}): equal-day mean")
    ax.plot(h.local_hour, h.rel10_pooled_rate * 100, color=GRAY, lw=1.4, ls="--",
            label="All universe stations: pooled (composition varies)")
    ax.set_ylabel("Bikes ≤ 10% of capacity (% of valid time)")
    ax.legend(loc="upper left", ncol=1, fontsize=8.3)
    ax.set_title(f"Hourly time-weighted shortage by local hour, {PERIOD}", loc="left")
    ax2.bar(h.local_hour, h.panel_dates_adequate_coverage, color=BLUE_LIGHT, width=0.7, label="Adequate dates (of 30)")
    ax2.bar(h.local_hour, h.times_daily_peak, color=ORANGE, width=0.4, label="Dates on which hour was the daily peak")
    ax2.set_ylabel("Dates")
    ax2.set_ylim(0, 31)
    ax2.legend(loc="lower left", bbox_to_anchor=(0, 1.0), fontsize=7.8, ncol=2)
    ax2.set_xlabel("Local hour (America/Chicago, CDT)")
    ax2.set_xticks(range(0, 24, 2))
    nd = int(h.dates_with_all_rankable_hours_adequate.iloc[0])
    nonrank = ", ".join(f"{int(x):02d}:00" for x in h.loc[~h.hour_rankable.astype(bool), "local_hour"])
    _finish(fig, path,
            f"Panel = stations with valid duration ≥ 80% of 720 h (fixed composition). A date-hour cell is adequate when ≥ 80% "
            f"of panel station-time is valid (6 h carry-forward cap); the equal-day mean and range use adequate cells only. "
            f"Hours with < 20 adequate dates ({nonrank or 'none'}) are not ranked. Peak recurrence: daily peak among rankable hours on "
            f"the {nd} dates where all rankable hours are adequate. {SOURCE_NOTE}")


def weekday_weekend_figure(wkwe: pd.DataFrame, path: Path) -> None:
    h = wkwe[wkwe.local_hour.notna()].copy()
    tot = wkwe[wkwe.local_hour.isna()].set_index("day_type")
    fig, ax = plt.subplots(figsize=(10, 4.6))
    for dtp, col in (("weekday", BLUE), ("weekend", ORANGE)):
        s = h[h.day_type == dtp].sort_values("local_hour")
        ax.plot(s.local_hour, s.rel10_pooled_rate * 100, color=col, lw=2.2, marker="o", ms=3.5,
                label=f"{dtp.capitalize()} ({int(tot.loc[dtp, 'dates'])} days): overall "
                      f"{tot.loc[dtp, 'rel10_pooled_rate']:.1%}")
    ax.set_xlabel("Local hour (America/Chicago, CDT)")
    ax.set_ylabel("Bikes ≤ 10% of capacity (% of valid time)")
    ax.set_xticks(range(0, 24, 2))
    ax.legend(loc="upper left")
    ax.set_title(f"Weekday vs weekend hourly shortage, {PERIOD}", loc="left")
    _finish(fig, path, "Pooled station-hour rates (6 h carry-forward cap). Weekend = Sat–Sun (Oct 3–4, 10–11, 17–18, 24–25); "
                       f"holidays not separated. Descriptive comparison of one month. {SOURCE_NOTE}")


def carry_forward_figure(sens: pd.DataFrame, path: Path) -> None:
    s = sens.sort_values("policy_order")
    labels = ["1 h cap", "6 h cap\n(primary)", "24 h cap", "Uncapped\n(network-supported)"]
    cols = [GRAY, BLUE, GRAY, GRAY]
    fig, axes = plt.subplots(1, 3, figsize=(12, 4.2))
    for ax, col, title, fmt in ((axes[0], "valid_coverage", "Valid coverage of possible station-hours", "{:.1%}"),
                                (axes[1], "rel10_shortage_rate", "Relative shortage rate (≤ 10%)", "{:.1%}"),
                                (axes[2], "spearman_station_rates_vs_6h_primary_on_6h_eligible",
                                 "Station-rate Spearman vs primary", "{:.3f}")):
        vals = s[col].to_numpy()
        ax.bar(range(4), vals, color=cols, width=0.65)
        for i, v in enumerate(vals):
            ax.text(i, v, fmt.format(v), ha="center", va="bottom", fontsize=8.5, color=INK)
        ax.set_xticks(range(4))
        ax.set_xticklabels(labels, fontsize=8)
        ax.set_title(title, fontsize=10, loc="left")
        ax.set_ylim(0, max(vals.max() * 1.18, 0.01))
    fig.suptitle(f"Carry-forward cap sensitivity, {PERIOD}", x=0.01, ha="left", fontsize=12, fontweight="bold")
    excl = s.set_index("policy").loc["6h_cap_primary"]
    share, rate = excl.rel10_share_of_excluded, excl.rel10_shortage_rate
    direction = ("higher than" if share > rate * 1.05 else "lower than" if share < rate * 0.95 else "close to")
    _finish(fig, path,
            f"Cap fixed in advance at 6 h (not chosen by results). Versus uncapped, the 6 h cap drops "
            f"{excl.valid_excluded_vs_uncapped_station_hours:,.0f} valid-state station-hours; {share:.1%} of that dropped time "
            f"is relative shortage, {direction} the primary rate ({rate:.1%}). Dropped time comes from long no-change "
            f"periods (quiet stations, nights), so coverage is selective even where the rate moves little. {SOURCE_NOTE}")


def stability_figure(stab: pd.DataFrame, path: Path, consistent_n: int) -> None:
    s = stab.copy()
    s["date_b"] = pd.to_datetime(s.date_b)
    c = s[s.station_set == "consistent_all_days"]
    p = s[s.station_set == "pairwise_both_days"]
    fig, (ax, ax2) = plt.subplots(2, 1, figsize=(10, 6.2), sharex=True)
    ax.plot(c.date_b, c.spearman_rho, color=BLUE, lw=2.2, marker="o", ms=3.5,
            label=f"Consistent set (n = {consistent_n:,}, ≥ 80% coverage every day)")
    ax.plot(p.date_b, p.spearman_rho, color=GRAY, lw=1.4, marker="o", ms=2.5,
            label=f"Pairwise well-observed (n = {int(p.stations.min()):,}–{int(p.stations.max()):,})")
    ax.set_ylim(0, 1)
    ax.set_ylabel("Spearman ρ, day vs previous day")
    ax.legend(loc="lower left", fontsize=8.5)
    ax.set_title(f"Day-to-day stability of station shortage rankings, {PERIOD}", loc="left")
    ax2.plot(c.date_b, c.jaccard_high, color=BLUE, lw=2, marker="o", ms=3, label="Jaccard: stations ≥ 50% shortage")
    ax2.plot(c.date_b, c.top20_jaccard, color=ORANGE, lw=1.6, marker="o", ms=3, label="Jaccard: deterministic Top 20")
    ax2.set_ylim(0, 1)
    ax2.set_ylabel("Set overlap (Jaccard)")
    ax2.legend(loc="lower left", fontsize=8.5, ncol=2)
    ax2.xaxis.set_major_formatter(plt.matplotlib.dates.DateFormatter("%b %d"))
    tie = int(c.stations_tied_at_rank20_rate_a.max())
    _finish(fig, path,
            f"x = later day of each consecutive pair. Spearman uses average ranks (ties). Top-20 sets use the Q1-style tie-break; "
            f"at most {tie} station(s) share the 20th-place rate on any day, so Top-20 churn is not a tie artefact. "
            f"'≥ 50% shortage' = relative shortage on at least half of the station's valid time that day. {SOURCE_NOTE}")


def ranking_figure(ranking: pd.DataFrame, persist: pd.DataFrame, path: Path) -> None:
    e = ranking[ranking.ranking_eligible].sort_values("rel10_rank")
    top = e.head(20)
    maj = set(persist.loc[persist.high_on_majority_of_days, "nuid"])
    fig, (ax, ax2) = plt.subplots(1, 2, figsize=(13, 6.2), gridspec_kw={"width_ratios": [1, 1.5]})
    ax.hist(e.rel10_shortage_rate * 100, bins=np.arange(0, 102.5, 5), color=BLUE_LIGHT, edgecolor="white")
    ax.set_xlabel("Station relative shortage rate (% of valid time)")
    ax.set_ylabel("Ranking-eligible stations")
    ax.set_title(f"Distribution across {len(e):,} stations", loc="left", fontsize=10)
    y = np.arange(len(top))[::-1]
    colors = [ORANGE if n in maj else BLUE for n in top.nuid]
    ax2.barh(y, top.rel10_shortage_rate * 100, color=colors, height=0.7)
    ax2.set_yticks(y)
    ax2.set_yticklabels([f"{int(r)}. {n[:34]}" for r, n in zip(top.rel10_rank, top.station_name)], fontsize=7.8)
    for yy, r in zip(y, top.itertuples()):
        ax2.text(r.rel10_shortage_rate * 100 + 0.8, yy,
                 f"cap {int(r.capacity)} · high {int(r.days_high_shortage)}/{int(r.days_meeting_coverage)} d",
                 va="center", fontsize=7.2, color=INK_2)
    ax2.set_xlim(0, 135)
    ax2.set_xlabel("Relative shortage rate (%)")
    ax2.set_title("Top 20 by Q1-style order (orange = ≥ 50% shortage on ≥ half of well-observed days)", loc="left", fontsize=10)
    cut = top.rel10_shortage_rate.iloc[-1]
    tied = int(np.isclose(e.rel10_shortage_rate, cut, atol=1e-12).sum())
    fig.suptitle(f"October station ranking: bikes ≤ 10% of capacity, {PERIOD}", x=0.01, ha="left",
                 fontsize=12, fontweight="bold")
    _finish(fig, path,
            f"Eligible = capacity > 2 and valid duration ≥ 80% of 720 h. {tied} eligible station(s) share the 20th-place rate "
            f"({cut:.1%}); order within ties: empty rate, average bikes, capacity, station key. 'high x/y d' = days with ≥ 50% "
            f"shortage / days with ≥ 80% coverage. {SOURCE_NOTE}")


def oct_dec_figure(comp: pd.DataFrame, profiles: pd.DataFrame, summary: dict, path: Path) -> None:
    fig, (ax, ax2) = plt.subplots(1, 2, figsize=(12.5, 5.2))
    ax.scatter(comp.dec_rel10_rate * 100, comp.oct_rel10_rate * 100, s=9, color=BLUE, alpha=0.45, linewidths=0)
    ax.plot([0, 100], [0, 100], color=GRAY, lw=1, ls="--")
    ax.set_xlabel("December station rate (% of valid GBFS snapshots)")
    ax.set_ylabel("October station rate (% of valid time)")
    ax.set_xlim(-2, 102)
    ax.set_ylim(-2, 102)
    ax.set_title(f"Station rates, n = {len(comp):,} comparable stations; Spearman ρ = {summary['spearman_rho']:.2f}",
                 loc="left", fontsize=10)
    p = profiles.sort_values("local_hour")
    ax2.plot(p.local_hour, p.october_all_days * 100, color=BLUE, lw=2.2, label="October, all 30 days")
    ax2.plot(p.local_hour, p.october_sundays * 100, color=BLUE_LIGHT, lw=2, label="October Sundays (4 days)")
    ax2.plot(p.local_hour, p.december_original_silver * 100, color=ORANGE, lw=2,
             label="December original Silver (mostly Sun Dec 6)")
    ax2.set_xlabel("Local hour (America/Chicago)")
    ax2.set_ylabel("Bikes ≤ 10% of capacity (%)")
    ax2.set_xticks(range(0, 24, 3))
    ax2.legend(loc="upper left", fontsize=8.3)
    ax2.set_title("Hourly profile (pooled)", loc="left", fontsize=10)
    fig.suptitle("October 2026 (CityBikes) vs December 2026 (self-collected GBFS) — not one continuous period",
                 x=0.01, ha="left", fontsize=12, fontweight="bold")
    _finish(fig, path,
            "October: time-weighted inventory-change events, Oct 1–30. December: share of regularly sampled snapshots, "
            "Dec 5–9 windows (~1.3 days). Different source, season, method and coverage — descriptive comparison only, "
            f"no causal interpretation. Matching on native station ID = GBFS station_id with coordinates ≤ 100 m. {SOURCE_NOTE}")


def map_figure(ranking: pd.DataFrame, persist: pd.DataFrame, path: Path, cache: Path) -> dict:
    e = ranking[ranking.ranking_eligible].copy()
    maj = set(persist.loc[persist.high_on_majority_of_days, "nuid"])
    e["majority"] = e.nuid.isin(maj)
    top = e[e.rel10_rank <= 20].sort_values("rel10_rank")
    cut = top.rel10_shortage_rate.iloc[-1]
    tied = int(np.isclose(e.rel10_shortage_rate, cut, atol=1e-12).sum())
    bins = [0, 0.05, 0.15, 0.30, 0.50, 1.0001]
    labels = ["< 5%", "5–15%", "15–30%", "30–50%", "≥ 50%"]
    colors = ["#d9e9fb", BLUE_LIGHT, "#5fa3ec", BLUE, BLUE_DARK]
    e["bin"] = pd.cut(e.rel10_shortage_rate, bins=bins, labels=labels, right=False, include_lowest=True)
    pad = 0.015
    lon_min, lon_max = e.longitude.min() - pad, e.longitude.max() + pad
    lat_min, lat_max = e.latitude.min() - pad, e.latitude.max() + pad
    fig = plt.figure(figsize=(14, 11))
    ax = fig.add_axes([0.0, 0.04, 0.56, 0.9])
    used, note = False, ""
    try:
        used, note = _basemap(ax, lon_min, lon_max, lat_min, lat_max, cache, z=11)
    except Exception as exc:  # noqa: BLE001
        note = f"basemap unavailable ({type(exc).__name__})"

    def draw(a, frame, tops, small, big, font):
        for lab, col in zip(labels, colors):
            s_ = frame[frame.bin == lab]
            x, y = _merc(s_.longitude.to_numpy(), s_.latitude.to_numpy())
            a.scatter(x, y, s=small, color=col, edgecolor="white", linewidth=0.3, zorder=3, label=f"{lab} (n={len(s_):,})")
        tx, ty = _merc(tops.longitude.to_numpy(), tops.latitude.to_numpy())
        a.scatter(tx, ty, s=big, color=ORANGE, edgecolor="white", linewidth=1.4, zorder=4, label="Top 20 (numbered by rank)")
        for x, y, r in zip(tx, ty, tops.rel10_rank):
            a.text(x, y, str(int(r)), ha="center", va="center", fontsize=font, color="white", fontweight="bold", zorder=5)
    draw(ax, e, top, 12, 150, 6.8)
    _frame(ax, lon_min, lon_max, lat_min, lat_max)
    ax.legend(loc="lower left", fontsize=8.5, frameon=True, facecolor="white", edgecolor=GRAY_LIGHT,
              title="Monthly relative shortage (% of valid time)", title_fontsize=8.5)
    ax.text(0.01, 0.995, TILE_ATTRIBUTION if used else "No basemap: Web-Mercator coordinates only",
            transform=ax.transAxes, ha="left", va="top", fontsize=7, color=INK_2,
            bbox={"facecolor": "white", "alpha": 0.85, "edgecolor": "none", "pad": 1})
    in_loop = top[top.longitude.between(LOOP_BOX[0], LOOP_BOX[1]) & top.latitude.between(LOOP_BOX[2], LOOP_BOX[3])]
    if len(in_loop) >= 2:
        bx0, by0 = _merc(LOOP_BOX[0], LOOP_BOX[2])
        bx1, by1 = _merc(LOOP_BOX[1], LOOP_BOX[3])
        ax.add_patch(Rectangle((bx0, by0), bx1 - bx0, by1 - by0, fill=False, edgecolor=INK, linewidth=1, zorder=6))
        ins = ax.inset_axes([0.47, 0.56, 0.52, 0.43])
        try:
            _basemap(ins, *LOOP_BOX, cache, z=14)
        except Exception:  # noqa: BLE001
            pass
        loop = e[e.longitude.between(LOOP_BOX[0], LOOP_BOX[1]) & e.latitude.between(LOOP_BOX[2], LOOP_BOX[3])]
        draw(ins, loop, in_loop, 30, 170, 7.5)
        _frame(ins, *LOOP_BOX)
        ins.set_title("Loop / West Loop detail", fontsize=8.5, color=INK, pad=3)
    tab = fig.add_axes([0.58, 0.04, 0.41, 0.9])
    tab.axis("off")
    tab.text(0, 1.0, "Top 20 stations: bikes ≤ 10% of capacity, October", fontsize=12, fontweight="bold", color=INK, va="top")
    tab.text(0, 0.968, "Rank · station · capacity · month rate · empty · days ≥ 50% / well-observed days", fontsize=8,
             color=INK_2, va="top")
    yy = 0.935
    for r in top.itertuples():
        name = r.station_name if len(r.station_name) <= 40 else r.station_name[:38] + "…"
        mark = " ●" if r.majority else ""
        tab.text(0, yy, f"{int(r.rel10_rank):>2}", fontsize=8.5, color=ORANGE, fontweight="bold", va="top")
        tab.text(0.05, yy, name + mark, fontsize=8.5, color=INK, va="top")
        tab.text(0.05, yy - 0.018, f"cap {int(r.capacity)} · short {r.rel10_shortage_rate:.1%} · empty {r.empty_rate:.1%} · "
                                   f"high {int(r.days_high_shortage)}/{int(r.days_meeting_coverage)} d · cov {r.coverage:.0%}",
                 fontsize=7.5, color=INK_2, va="top")
        yy -= 0.041
    n_maj_top = int(top.majority.sum())
    tab.text(0, yy - 0.01,
             f"● = ≥ 50% shortage on at least half of its well-observed days ({n_maj_top} of the Top 20; {len(maj)} stations\n"
             f"overall). No station meets the pre-set 'persistent' rule (≥ 80% of days). Eligible: capacity > 2 and valid\n"
             f"duration ≥ 80% of 720 h (6 h carry-forward cap); n = {len(e):,}; others omitted (not zero). {tied} eligible\n"
             f"station(s) at the 20th-place rate ({cut:.1%}); order within ties: empty rate, average bikes, capacity, key.\n"
             "One month of inventory-change events; descriptive, not a forecast or a cause.",
             fontsize=7.5, color=INK_2, va="top")
    fig.suptitle(f"Where Divvy stations ran short: bikes ≤ 10% of capacity, {PERIOD}",
                 x=0.01, ha="left", fontsize=13, color=INK)
    fig.text(0.01, 0.01, SOURCE_NOTE, fontsize=7.5, color=INK_2)
    fig.savefig(path, dpi=DPI, bbox_inches="tight")
    plt.close(fig)
    return {"basemap": used, "basemap_note": note, "mapped_stations": int(len(e)), "tied_at_rank20_rate": tied,
            "top20_in_loop_inset": int(len(in_loop)), "majority_days_high_marked_in_top20": n_maj_top}


def make_all(out: Path, root: Path, *, daily, coverage, hourly, hourly_by_date, wkwe, sens, stab, ranking, persist,
             comp, profiles, summary) -> dict:
    cache = Path("/tmp/divvy_citybikes/tiles")
    status = {}
    jobs = {
        "daily_shortage": lambda p: daily_figure(daily, coverage, p),
        "hourly_shortage": lambda p: hourly_figure(hourly, p, summary["hourly"]["panel_stations"]),
        "weekday_weekend_shortage": lambda p: weekday_weekend_figure(wkwe, p),
        "carry_forward_sensitivity": lambda p: carry_forward_figure(sens, p),
        "daily_ranking_stability": lambda p: stability_figure(stab, p, summary["stability"]["consistent_set_stations"]),
        "historical_station_ranking": lambda p: ranking_figure(ranking, persist, p),
        "october_december_comparison": lambda p: oct_dec_figure(comp, profiles, summary["october_december"], p),
        "historical_shortage_map": lambda p: map_figure(ranking, persist, p, cache),
    }
    for name, job in jobs.items():
        path = out / f"{name}.png"
        extra = job(path)
        status[name] = _check_png(path)
        if isinstance(extra, dict):
            status[name]["detail"] = {**status[name]["detail"], **extra} if isinstance(status[name]["detail"], dict) else extra
    return status
