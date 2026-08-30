"""Phase 0.2/0A — forensic audit of all XAUUSD tick datasets + broker-clock model.

Read-only over output/sim_cache/ tick parquets and the preserved live deal
export. No repairs. Emits:
  output/fresh_research/data_audit.csv          (per-day quality rows)
  output/fresh_research/data_audit.json         (per-month summaries + anomalies)
  output/fresh_research/broker_clock_analysis.csv
  output/fresh_research/broker_clock_analysis.json

Terminology: "stored clock" = the timestamp values as stored in the parquets
(labeled UTC by the legacy loader). This audit tests what the stored clock
actually is; it does NOT assume the label is correct.

Run: python scripts/fresh_data_audit.py
"""
from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd

import sys as _sys
_sys.path.insert(0, str(__import__("pathlib").Path(__file__).resolve().parents[1] / "src"))
from zgb_sim.holdout_guard import enforce_frame  # gauntlet P1-2

ROOT = Path(__file__).resolve().parents[1]
CACHE = ROOT / "output" / "sim_cache"
OUT = ROOT / "fresh_out" if False else ROOT / "output" / "fresh_research"
OUT.mkdir(parents=True, exist_ok=True)

POINT = 0.01
TICK_FILES = [
    ("XAUUSD", "ticks_XAUUSD_202602.parquet"),
    ("XAUUSD", "ticks_XAUUSD_202603.parquet"),
    ("XAUUSD", "ticks_XAUUSD_202604.parquet"),
    ("XAUUSD", "ticks_XAUUSD_202605.parquet"),
    ("XAUUSD", "ticks_XAUUSD_202606.parquet"),
    ("XAUUSD", "ticks_XAUUSD_202607.parquet"),
    ("XAUUSD", "ticks_XAUUSD_202608.parquet"),
    ("XAUUSD.sc", "ticks_XAUUSD.sc_202605.parquet"),
]

JUMP_PTS = 300          # 1-tick mid jump > $3.00 flagged
GAP_S = 300             # intraweek quote gap > 5 min flagged
FREEZE_S = 120          # identical bid+ask run lasting > 2 min flagged


def audit_month(sym: str, fname: str, daily_rows: list, anomalies: list,
                clock: dict) -> dict:
    df = enforce_frame(pd.read_parquet(CACHE / fname), source=f"fresh_data_audit:{fname}")
    df = df.reset_index(drop=True)
    ts = df["ts"]
    bid = df["bid"].to_numpy()
    ask = df["ask"].to_numpy()
    mid = (bid + ask) / 2.0
    spread_pts = (ask - bid) / POINT

    n = len(df)
    dt_s = ts.diff().dt.total_seconds().to_numpy()

    # --- integrity ---
    n_backward = int((dt_s < 0).sum())
    n_dup_full = int(df.duplicated().sum())
    n_dup_ts = int(ts.duplicated().sum())          # ms-timestamp collisions
    n_zero_neg_spread = int((spread_pts <= 0).sum())
    n_missing = int(df[["bid", "ask"]].isna().any(axis=1).sum())

    # price jumps (tick-to-tick mid)
    jump = np.abs(np.diff(mid)) / POINT
    n_jumps = int((jump > JUMP_PTS).sum())
    max_jump = float(jump.max()) if len(jump) else 0.0

    # freezes: runs of identical (bid, ask); measure wall duration of runs
    same = np.concatenate([[False], (np.diff(bid) == 0) & (np.diff(ask) == 0)])
    # run ids increment when value changes
    run_id = np.cumsum(~same)
    rs = pd.Series(ts.values).groupby(run_id).agg(["min", "max", "size"])
    rs["dur"] = (rs["max"] - rs["min"]).dt.total_seconds()
    freezes = rs[(rs["dur"] > FREEZE_S) & (rs["size"] > 10)]
    n_freezes = int(len(freezes))
    max_freeze_s = float(rs["dur"].max()) if len(rs) else 0.0

    # weekday/weekend under stored clock
    dow = ts.dt.dayofweek
    n_weekend = int((dow >= 5).sum())

    # gaps: > GAP_S while inside the same stored-clock day, excluding the
    # 23:5x -> 01:00 daily break and weekend boundary
    gap_mask = dt_s > GAP_S
    gap_idx = np.where(gap_mask)[0]
    intraweek_gaps = []
    for i in gap_idx:
        t0, t1 = ts.iloc[i - 1], ts.iloc[i]
        if t0.dayofweek == 4 and t1.dayofweek == 0:
            continue                       # weekend
        if (t0.hour >= 23) and (t1.hour <= 1):
            continue                       # daily maintenance break
        intraweek_gaps.append((str(t0), str(t1), float(dt_s[i])))
    n_gaps = len(intraweek_gaps)
    worst_gaps = sorted(intraweek_gaps, key=lambda g: -g[2])[:5]

    # --- per-day rows ---
    d = ts.dt.date
    day_grp = pd.DataFrame({
        "d": d, "spread": spread_pts,
        "bid": bid, "ask": ask, "ts": ts.values,
    }).groupby("d")
    for day, g in day_grp:
        sp = g["spread"]
        daily_rows.append({
            "symbol": sym, "date": str(day), "dow": pd.Timestamp(day).dayofweek,
            "n_ticks": len(g),
            "first_tick": str(g["ts"].min())[11:23],
            "last_tick": str(g["ts"].max())[11:23],
            "spread_p50": round(float(sp.quantile(.5)), 1),
            "spread_p90": round(float(sp.quantile(.9)), 1),
            "spread_p99": round(float(sp.quantile(.99)), 1),
            "spread_max": round(float(sp.max()), 1),
            "zero_neg_spread": int((sp <= 0).sum()),
        })

    # --- clock evidence ---
    # weekly session boundaries: per ISO week, first & last tick
    iso = ts.dt.isocalendar()
    wk = pd.DataFrame({"y": iso["year"], "w": iso["week"], "ts": ts.values})
    for (y, w), g in wk.groupby(["y", "w"]):
        t0, t1 = pd.Timestamp(g["ts"].min()), pd.Timestamp(g["ts"].max())
        clock["weekly_boundaries"].append({
            "symbol": sym, "iso_week": f"{y}-W{int(w):02d}",
            "open_dow": int(t0.dayofweek), "open_time": str(t0)[11:19],
            "close_dow": int(t1.dayofweek), "close_time": str(t1)[11:19],
        })
    # hourly density (stored clock)
    hcount = ts.dt.hour.value_counts().sort_index()
    hk = f"{sym}_{fname[-14:-8]}"
    clock["hourly_density"][hk] = {int(k): int(v) for k, v in hcount.items()}
    # news anchor: per stored-clock day, the top-3 1-minute-range minutes
    m1 = pd.DataFrame({"mid": mid}, index=pd.DatetimeIndex(ts.values))
    rng = m1["mid"].resample("1min").agg(lambda x: x.max() - x.min() if len(x) else np.nan)
    rng = rng.dropna()
    rdf = pd.DataFrame({"rng": rng})
    rdf["d"] = rdf.index.date
    rdf["mod"] = rdf.index.strftime("%H:%M")
    top = rdf.sort_values("rng", ascending=False).groupby("d").head(3)
    votes = top["mod"].value_counts().head(12)
    clock["news_anchor_minutes"][hk] = {k: int(v) for k, v in votes.items()}

    # --- month summary ---
    summ = {
        "symbol": sym, "file": fname, "rows": n,
        "range": [str(ts.min()), str(ts.max())],
        "days": int(d.nunique()),
        "dup_full_records": n_dup_full,
        "dup_ms_timestamps": n_dup_ts,
        "backward_timestamps": n_backward,
        "missing_bid_ask": n_missing,
        "zero_or_negative_spread": n_zero_neg_spread,
        "weekend_ticks_stored_clock": n_weekend,
        "spread_pts": {q: round(float(np.quantile(spread_pts, p)), 1)
                       for q, p in [("p50", .5), ("p75", .75), ("p90", .9),
                                    ("p95", .95), ("p99", .99)]}
        | {"min": round(float(spread_pts.min()), 1),
           "max": round(float(spread_pts.max()), 1)},
        "mid_jumps_gt_300pt": n_jumps, "max_1tick_jump_pts": round(max_jump, 1),
        "quote_freezes_gt_120s": n_freezes,
        "max_freeze_s": round(max_freeze_s, 1),
        "intraweek_gaps_gt_300s": n_gaps,
        "worst_gaps": worst_gaps,
    }
    # anomaly classification
    def anom(desc, sev, cause, detail=""):
        anomalies.append({"symbol": sym, "file": fname, "finding": desc,
                          "severity": sev, "likely_cause": cause,
                          "detail": detail})
    if n_backward:
        anom(f"{n_backward} backward timestamps", "P1", "DATA_SOURCE")
    if n_zero_neg_spread:
        anom(f"{n_zero_neg_spread} zero/neg spreads", "P2", "DATA_SOURCE")
    if n_weekend:
        anom(f"{n_weekend} weekend ticks under stored clock", "P1", "TIMEZONE",
             "weekend ticks under a correct broker clock should be ~0")
    if n_gaps:
        anom(f"{n_gaps} intraweek gaps > {GAP_S}s", "P2",
             "BROKER_HISTORY", f"worst={worst_gaps[:2]}")
    if n_jumps:
        anom(f"{n_jumps} 1-tick mid jumps > {JUMP_PTS}pt", "P2",
             "EXPECTED_MARKET_BEHAVIOR", f"max={max_jump:.0f}pt")
    if n_freezes:
        anom(f"{n_freezes} identical-quote runs > {FREEZE_S}s", "P3",
             "EXPECTED_MARKET_BEHAVIOR", "quiet-period stale quotes")
    print(f"[{fname}] rows={n:,} gaps={n_gaps} jumps={n_jumps} "
          f"spread_max={summ['spread_pts']['max']}")
    return summ


def clock_lag_scan(clock: dict) -> None:
    """Live-deal timestamps vs .sc tick stream: median |deal px - quote| at
    candidate clock offsets. Minimum at offset 0 => deals share the stored clock."""
    deals_p = OUT / "live_evidence" / "deals_live_21478621.csv"
    ticks_p = CACHE / "ticks_XAUUSD.sc_202605.parquet"
    if not (deals_p.exists() and ticks_p.exists()):
        clock["deal_clock_lag_scan"] = "SKIPPED — evidence missing"
        return
    deals = pd.read_csv(deals_p)
    deals = deals[(deals.symbol == "XAUUSD.sc") & (deals.type.isin([0, 1]))]
    deals["ts"] = pd.to_datetime(deals["time_msc"], unit="ms", utc=True).astype("datetime64[ms, UTC]")
    lo, hi = pd.Timestamp("2026-05-01", tz="UTC"), pd.Timestamp("2026-05-15", tz="UTC")
    deals = deals[(deals.ts >= lo) & (deals.ts < hi)].sort_values("ts")
    ticks = pd.read_parquet(ticks_p).sort_values("ts")
    ticks["ts"] = ticks["ts"].astype("datetime64[ms, UTC]")
    res = {}
    for off_h in [-3, -2, -1, 0, 1, 2, 3]:
        d = deals.copy()
        d["ts_shift"] = (d["ts"] + pd.Timedelta(hours=off_h)).astype("datetime64[ms, UTC]")
        m = pd.merge_asof(d, ticks, left_on="ts_shift", right_on="ts",
                          direction="nearest", tolerance=pd.Timedelta("10s"),
                          suffixes=("", "_tick"))
        ok = m.dropna(subset=["bid"])
        if len(ok) == 0:
            res[off_h] = {"matched": 0}
            continue
        err = np.minimum(np.abs(ok.price - ok.bid), np.abs(ok.price - ok.ask)) / POINT
        res[off_h] = {"matched": int(len(ok)),
                      "median_err_pts": round(float(err.median()), 1),
                      "p90_err_pts": round(float(err.quantile(.9)), 1)}
    clock["deal_clock_lag_scan"] = {
        "n_deals_tested": int(len(deals)),
        "offsets_h": res,
        "note": "deal price vs nearest .sc quote after shifting deal clock by "
                "offset; correct clock ==> minimal error at that offset",
    }


def main() -> None:
    daily_rows: list = []
    anomalies: list = []
    clock: dict = {"weekly_boundaries": [], "hourly_density": {},
                   "news_anchor_minutes": {}}
    months = [audit_month(sym, f, daily_rows, anomalies, clock)
              for sym, f in TICK_FILES]

    clock_lag_scan(clock)

    pd.DataFrame(daily_rows).to_csv(OUT / "data_audit.csv", index=False)
    pd.DataFrame(clock["weekly_boundaries"]).to_csv(
        OUT / "broker_clock_analysis.csv", index=False)
    (OUT / "data_audit.json").write_text(json.dumps(
        {"generated": "fresh_data_audit.py", "months": months,
         "anomalies": anomalies}, indent=1))
    (OUT / "broker_clock_analysis.json").write_text(json.dumps(clock, indent=1))
    print(f"\nwrote data_audit.csv ({len(daily_rows)} day-rows), "
          f"data_audit.json ({len(anomalies)} anomalies), "
          f"broker_clock_analysis.csv/json")


if __name__ == "__main__":
    main()
