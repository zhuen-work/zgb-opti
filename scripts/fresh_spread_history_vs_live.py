"""Phase 0.3 (T3) — does MT5-served tick history reproduce live execution
conditions? Live quote logs do not exist; the strongest available live
evidence is deal-level: every SL/TP execution embeds the live quote that
triggered it. Tests:

  A. Live SL slippage distribution (deal fill vs recorded SL level) — pure
     live measurement, no history needed.
  B. SL reachability in served history: for each live SL exit, did the served
     tick stream's trigger-side quote actually cross the SL level within +/-60s
     of the live exit? Not-crossed => served history understates live extremes.
  C. 2026-05-29 08:57 case study (documented live stop-cascade).
  D. Served spread distribution by month (context: the 31-32pt Feb-Jul ceiling).

Proxy caveat: outside 2026-05-01..15 the live symbol (.sc) has no tick pull;
plain XAUUSD is used with the measured +1pt/side markup adjustment
(feed_identity.json). Rows are labeled feed=exact|proxy accordingly.

Run: python scripts/fresh_spread_history_vs_live.py
"""
from __future__ import annotations

import json
import re
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
CACHE = ROOT / "output" / "sim_cache"
OUT = ROOT / "output" / "fresh_research"
POINT = 0.01
MARKUP_PTS = 1.0     # measured: plain bid = .sc bid - 1pt, plain ask = .sc ask + 1pt

deals = pd.read_csv(OUT / "live_evidence" / "deals_live_21478621.csv")
deals = deals[deals.symbol == "XAUUSD.sc"].copy()
deals["ts"] = pd.to_datetime(deals["time_msc"], unit="ms", utc=True).astype("datetime64[ms, UTC]")

sl_re = re.compile(r"\[sl (\d+\.\d+)\]")
exits = deals[(deals.entry == 1) & deals.comment.fillna("").str.contains(r"\[sl ")].copy()
exits["sl_level"] = exits.comment.str.extract(sl_re).astype(float)
# deal type of the CLOSING deal: SELL(1) closes a long; BUY(0) closes a short.
exits["pos_side"] = np.where(exits.type == 1, "long", "short")
# adverse slippage in points (positive = filled worse than the SL level)
exits["slip_pts"] = np.where(exits.pos_side == "long",
                             (exits.sl_level - exits.price) / POINT,
                             (exits.price - exits.sl_level) / POINT)

res: dict = {"n_sl_exits": int(len(exits))}
s = exits.slip_pts
res["live_sl_slippage_pts"] = {
    "mean": round(float(s.mean()), 2), "p50": round(float(s.quantile(.5)), 1),
    "p75": round(float(s.quantile(.75)), 1), "p90": round(float(s.quantile(.9)), 1),
    "p95": round(float(s.quantile(.95)), 1), "p99": round(float(s.quantile(.99)), 1),
    "max": round(float(s.max()), 1), "min": round(float(s.min()), 1),
    "favorable_pct": round(float((s < 0).mean() * 100), 1),
    "zero_pct": round(float((s == 0).mean() * 100), 1),
}

# ---- B: reachability in served history ----
MONTH_FILES = {m: f"ticks_XAUUSD_2026{m:02d}.parquet" for m in range(2, 9)}
rows = []
for m, fname in MONTH_FILES.items():
    sub = exits[(exits.ts.dt.month == m) & (exits.ts.dt.year == 2026)]
    if not len(sub):
        continue
    ticks = pd.read_parquet(CACHE / fname)
    ticks["ts"] = ticks["ts"].astype("datetime64[ms, UTC]")
    sc = None
    if m == 5:
        sc = pd.read_parquet(CACHE / "ticks_XAUUSD.sc_202605.parquet")
        sc["ts"] = sc["ts"].astype("datetime64[ms, UTC]")
    for _, e in sub.iterrows():
        use_exact = sc is not None and e.ts <= sc.ts.max()
        t = sc if use_exact else ticks
        w = t[(t.ts >= e.ts - pd.Timedelta("60s")) & (t.ts <= e.ts + pd.Timedelta("60s"))]
        if not len(w):
            rows.append({"ts": str(e.ts), "sl": e.sl_level, "side": e.pos_side,
                         "feed": "exact" if use_exact else "proxy",
                         "verdict": "NO_TICKS", "margin_pts": np.nan})
            continue
        if e.pos_side == "long":     # long SL triggers on bid <= level
            trig = w.bid if use_exact else w.bid + MARKUP_PTS * POINT
            margin = (trig.min() - e.sl_level) / POINT       # <=0 => reached
        else:                        # short SL triggers on ask >= level
            trig = w.ask if use_exact else w.ask - MARKUP_PTS * POINT
            margin = (e.sl_level - trig.max()) / POINT       # <=0 => reached
        rows.append({"ts": str(e.ts), "sl": e.sl_level, "side": e.pos_side,
                     "feed": "exact" if use_exact else "proxy",
                     "verdict": "REACHED" if margin <= 0 else "NOT_REACHED",
                     "margin_pts": round(float(margin), 1)})
    print(f"month {m}: {len(sub)} SL exits checked")

reach = pd.DataFrame(rows)
reach.to_csv(OUT / "spread_history_vs_live.csv", index=False)
for feed in ["exact", "proxy"]:
    sub = reach[reach.feed == feed]
    if not len(sub):
        continue
    nr = sub[sub.verdict == "NOT_REACHED"]
    res[f"reachability_{feed}"] = {
        "n": int(len(sub)),
        "reached_pct": round(float((sub.verdict == "REACHED").mean() * 100), 2),
        "not_reached_n": int(len(nr)),
        "not_reached_margin_pts": {
            "p50": round(float(nr.margin_pts.quantile(.5)), 1) if len(nr) else None,
            "max": round(float(nr.margin_pts.max()), 1) if len(nr) else None},
    }

# ---- C: 2026-05-29 08:57 case study ----
ev = exits[(exits.ts >= pd.Timestamp("2026-05-29 08:56", tz="UTC")) &
           (exits.ts <= pd.Timestamp("2026-05-29 08:58", tz="UTC"))]
t5 = pd.read_parquet(CACHE / "ticks_XAUUSD_202605.parquet")
t5["ts"] = t5["ts"].astype("datetime64[ms, UTC]")
w = t5[(t5.ts >= pd.Timestamp("2026-05-29 08:55", tz="UTC")) &
       (t5.ts <= pd.Timestamp("2026-05-29 09:00", tz="UTC"))]
res["case_20260529"] = {
    "live_sl_exits_0856_0858": int(len(ev)),
    "sides": ev.pos_side.value_counts().to_dict(),
    "sl_levels": sorted(ev.sl_level.unique().tolist()),
    "fill_prices": sorted(ev.price.unique().tolist()),
    "served_proxy_window_0855_0900": {
        "n_ticks": int(len(w)),
        "bid_min": float(w.bid.min()), "bid_max": float(w.bid.max()),
        "ask_min": float(w.ask.min()), "ask_max": float(w.ask.max()),
        "spread_max_pts": round(float(((w.ask - w.bid) / POINT).max()), 1),
    },
}

# ---- D: served spread by month (from audit) ----
audit = json.load(open(OUT / "data_audit.json"))
res["served_spread_by_month"] = {
    mm["file"][-14:-8] + ("_sc" if ".sc" in mm["file"] else ""):
        mm["spread_pts"] for mm in audit["months"]}

(OUT / "spread_history_vs_live.json").write_text(json.dumps(res, indent=1))
print(json.dumps(res, indent=1))
