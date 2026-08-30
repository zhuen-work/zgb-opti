"""Phase 0.2 — feed identity study: XAUUSD (sim acct) vs XAUUSD.sc (live acct).

Overlap window: 2026-05-01 -> 2026-05-15 08:53 (extent of the .sc pull).
Read-only. Emits output/fresh_research/feed_identity/{feed_identity.json,
daily_compare.csv, matched_sample.csv}.

Run: python scripts/fresh_feed_identity.py
"""
from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pandas as pd

import sys as _sys
_sys.path.insert(0, str(__import__("pathlib").Path(__file__).resolve().parents[1] / "src"))
from zgb_sim.holdout_guard import enforce_frame  # gauntlet P1-2

ROOT = Path(__file__).resolve().parents[1]
CACHE = ROOT / "output" / "sim_cache"
OUT = ROOT / "output" / "fresh_research" / "feed_identity"
OUT.mkdir(parents=True, exist_ok=True)
POINT = 0.01

a = enforce_frame(pd.read_parquet(CACHE / "ticks_XAUUSD_202605.parquet"), source="feed_identity:plain")  # sim-acct symbol
b = enforce_frame(pd.read_parquet(CACHE / "ticks_XAUUSD.sc_202605.parquet"), source="feed_identity:sc")  # live-acct symbol
lo = max(a.ts.min(), b.ts.min())
hi = min(a.ts.max(), b.ts.max())
a = a[(a.ts >= lo) & (a.ts <= hi)].reset_index(drop=True)
b = b[(b.ts >= lo) & (b.ts <= hi)].reset_index(drop=True)
print(f"overlap {lo} -> {hi}:  XAUUSD={len(a):,}  XAUUSD.sc={len(b):,}")

res: dict = {"overlap": [str(lo), str(hi)],
             "n_XAUUSD": int(len(a)), "n_XAUUSD.sc": int(len(b)),
             "tick_count_ratio_sc_over_plain": round(len(b) / len(a), 4)}

# --- daily counts ---
da = a.groupby(a.ts.dt.date).size()
db = b.groupby(b.ts.dt.date).size()
daily = pd.DataFrame({"XAUUSD": da, "XAUUSD.sc": db}).fillna(0).astype(int)
daily["ratio"] = (daily["XAUUSD.sc"] / daily["XAUUSD"]).round(3)

# --- exact ms-timestamp matches ---
a2 = a.copy(); b2 = b.copy()
a2["key"] = a2.ts.astype("int64")   # ns epoch
b2["key"] = b2.ts.astype("int64")
m = a2.merge(b2, on="key", suffixes=("_p", "_s"))
res["exact_ms_timestamp_matches"] = int(len(m))
res["match_rate_vs_sc"] = round(len(m) / len(b), 4)
res["match_rate_vs_plain"] = round(len(m) / len(a), 4)
if len(m):
    bid_d = (m.bid_s - m.bid_p) / POINT
    ask_d = (m.ask_s - m.ask_p) / POINT
    res["on_matched_ticks"] = {
        "bid_diff_pts": {"mean": round(float(bid_d.mean()), 3),
                         "p50": round(float(bid_d.quantile(.5)), 2),
                         "p05": round(float(bid_d.quantile(.05)), 2),
                         "p95": round(float(bid_d.quantile(.95)), 2),
                         "identical_pct": round(float((bid_d == 0).mean() * 100), 2)},
        "ask_diff_pts": {"mean": round(float(ask_d.mean()), 3),
                         "p50": round(float(ask_d.quantile(.5)), 2),
                         "p05": round(float(ask_d.quantile(.05)), 2),
                         "p95": round(float(ask_d.quantile(.95)), 2),
                         "identical_pct": round(float((ask_d == 0).mean() * 100), 2)},
        "both_identical_pct": round(float(((bid_d == 0) & (ask_d == 0)).mean() * 100), 2),
    }
    m.head(200)[["ts_p", "bid_p", "ask_p", "bid_s", "ask_s"]].to_csv(
        OUT / "matched_sample.csv", index=False)

# --- spread distributions ---
for tag, df in [("XAUUSD", a), ("XAUUSD.sc", b)]:
    sp = (df.ask - df.bid) / POINT
    res[f"spread_{tag}"] = {q: round(float(sp.quantile(p)), 1)
                            for q, p in [("p50", .5), ("p90", .9), ("p99", .99)]} \
                           | {"max": round(float(sp.max()), 1),
                              "min": round(float(sp.min()), 1)}

# --- nearest-quote comparison on a 1s grid (feed shape, not just matches) ---
ga = a.set_index("ts")[["bid", "ask"]].resample("1s").last().dropna()
gb = b.set_index("ts")[["bid", "ask"]].resample("1s").last().dropna()
g = ga.join(gb, lsuffix="_p", rsuffix="_s", how="inner")
mid_p = (g.bid_p + g.ask_p) / 2
mid_s = (g.bid_s + g.ask_s) / 2
d1 = (mid_s - mid_p) / POINT
res["grid_1s"] = {"n": int(len(g)),
                  "mid_diff_pts": {"p50": round(float(d1.quantile(.5)), 2),
                                   "p05": round(float(d1.quantile(.05)), 2),
                                   "p95": round(float(d1.quantile(.95)), 2),
                                   "max_abs": round(float(d1.abs().max()), 1)}}

# --- lead/lag via cross-correlation of 1s mid changes ---
r_p = mid_p.diff().fillna(0).to_numpy()
r_s = mid_s.diff().fillna(0).to_numpy()
lags = range(-5, 6)
cc = {}
for L in lags:
    if L < 0:
        c = np.corrcoef(r_p[-L:], r_s[:L])[0, 1]
    elif L > 0:
        c = np.corrcoef(r_p[:-L], r_s[L:])[0, 1]
    else:
        c = np.corrcoef(r_p, r_s)[0, 1]
    cc[L] = round(float(c), 4)
res["leadlag_corr_1s"] = cc
res["leadlag_best"] = max(cc, key=cc.get)

# --- extreme events shared? top spread seconds in each feed ---
sp_s = ((b.ask - b.bid) / POINT)
top_sc = b.loc[sp_s.nlargest(20).index, ["ts", "bid", "ask"]]
shared = 0
for _, row in top_sc.iterrows():
    w = a[(a.ts >= row.ts - pd.Timedelta("2s")) & (a.ts <= row.ts + pd.Timedelta("2s"))]
    if len(w) and ((w.ask - w.bid) / POINT).max() >= (row.ask - row.bid) / POINT - 3:
        shared += 1
res["top20_sc_spread_events_present_in_plain"] = shared

# --- symbol specs diff (preserved exports) ---
LE = ROOT / "output" / "fresh_research" / "live_evidence"
try:
    sp_live = json.load(open(LE / "symbol_specs_live_21478621.json"))
    sp_sim = json.load(open(LE / "symbol_specs_sim_18912087.json"))
    keys = ["digits", "point", "trade_tick_size", "trade_tick_value",
            "trade_contract_size", "volume_min", "volume_max", "volume_step",
            "trade_stops_level", "trade_freeze_level", "trade_mode",
            "filling_mode", "swap_long", "swap_short", "swap_mode",
            "margin_initial", "spread_float", "trade_exemode"]
    diff = {}
    live_sc = sp_live.get("XAUUSD.sc") or {}
    sim_pl = sp_sim.get("XAUUSD") or {}
    for k in keys:
        v1, v2 = sim_pl.get(k), live_sc.get(k)
        diff[k] = {"XAUUSD@sim": v1, "XAUUSD.sc@live": v2, "equal": v1 == v2}
    res["spec_diff"] = diff
except Exception as e:
    res["spec_diff"] = f"UNAVAILABLE: {e}"

daily.to_csv(OUT / "daily_compare.csv")
(OUT / "feed_identity.json").write_text(json.dumps(res, indent=1, default=str))
print(json.dumps({k: v for k, v in res.items() if k not in ("spec_diff",)},
                 indent=1, default=str))
