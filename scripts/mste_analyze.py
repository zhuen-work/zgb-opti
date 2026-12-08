"""MSTE_v1 backtest analysis — per-partition metrics from the EA's own trade journal.

Input : output/mste/<tag>/MSTE_trades_*.csv (one row per closed position, written by the EA)
        output/mste/<tag>/report.htm (MT5 tester report; equity drawdown is read from it)
Output: JSON to stdout or --out; nothing is modified.

Partitions (by position OPEN time, server clock) — docs/mste/BACKTEST-PLAN.md §3:
  EXT   < 2024-10-16   (1-minute-OHLC / generated ticks — lower fidelity)
  TRAIN 2024-10-21 .. 2025-09-30
  VAL   2025-10-01 .. 2026-03-31
  TEST  2026-04-01 .. 2026-08-28   (sealed holdout starts 2026-09-01; nothing later may exist)

Usage:
  python scripts/mste_analyze.py --tag A_full --reveal TRAIN            # decide on TRAIN only
  python scripts/mste_analyze.py --tag A_full --reveal TRAIN,VAL,TEST --extra-cost 0.20
"""
from __future__ import annotations

import argparse
import csv
import glob
import json
import math
import os
import re
import sys
from datetime import datetime

import numpy as np

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SEAL = datetime(2026, 9, 1)
PARTS = {
    "EXT": (datetime(2000, 1, 1), datetime(2024, 10, 16)),
    "TRAIN": (datetime(2024, 10, 21), datetime(2025, 10, 1)),
    "VAL": (datetime(2025, 10, 1), datetime(2026, 4, 1)),
    "TEST": (datetime(2026, 4, 1), datetime(2026, 8, 29)),
}
MC_SEED = 20261101
MC_PATHS = 10000


def load_trades(tag: str) -> list[dict]:
    files = glob.glob(os.path.join(ROOT, "output", "mste", tag, "MSTE_trades_*.csv"))
    rows: list[dict] = []
    for f in files:
        with open(f, newline="", encoding="ascii", errors="replace") as fh:
            lines = [ln for ln in fh if not ln.startswith("#")]
        for r in csv.DictReader(lines):
            r["open_dt"] = datetime.strptime(r["open_time"], "%Y.%m.%d %H:%M:%S")
            r["close_dt"] = datetime.strptime(r["close_time"], "%Y.%m.%d %H:%M:%S")
            if r["open_dt"] >= SEAL or r["close_dt"] >= SEAL:
                raise SystemExit(f"HOLDOUT VIOLATION: trade {r['pos_id']} at/after 2026-09-01 in {f}")
            for k in ("open_price", "close_price", "lots", "init_sl", "risk_money", "profit", "swap",
                      "commission", "net", "r_multiple"):
                r[k] = float(r[k])
            r["d"] = abs(r["open_price"] - r["init_sl"])
            rows.append(r)
    rows.sort(key=lambda r: r["close_dt"])
    return rows


def report_equity_dd(tag: str) -> dict:
    p = os.path.join(ROOT, "output", "mste", tag, "report.htm")
    if not os.path.exists(p):
        return {}
    raw = open(p, "rb").read()
    txt = raw.decode("utf-16", errors="replace") if raw[:2] in (b"\xff\xfe", b"\xfe\xff") else raw.decode("utf-8", "replace")
    txt = re.sub(r"<[^>]+>", " ", txt)
    txt = re.sub(r"\s+", " ", txt)
    out = {}
    for key, pat in {
        "equity_dd_max": r"Equity Drawdown Maximal:\s*([\d\s.,]+)\(([\d.,]+)%\)",
        "balance_dd_max": r"Balance Drawdown Maximal:\s*([\d\s.,]+)\(([\d.,]+)%\)",
    }.items():
        m = re.search(pat, txt)
        if m:
            out[key] = float(m.group(1).replace(" ", "").replace(",", ""))
            out[key + "_pct"] = float(m.group(2).replace(",", ""))
    m = re.search(r"History Quality:\s*([\d.]+)%", txt)
    if m:
        out["history_quality_pct"] = float(m.group(1))
    return out


def wilson(k: int, n: int, z: float = 1.96) -> tuple[float, float]:
    if n == 0:
        return (float("nan"), float("nan"))
    p = k / n
    den = 1 + z * z / n
    c = (p + z * z / (2 * n)) / den
    h = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / den
    return (c - h, c + h)


def max_dd(path: np.ndarray) -> float:
    """max drawdown of a cumulative path (same units), as a positive number"""
    if len(path) == 0:
        return 0.0
    peak = np.maximum.accumulate(np.concatenate([[0.0], path]))
    return float(np.max(peak - np.concatenate([[0.0], path])))


def longest_losing(r: np.ndarray) -> int:
    best = cur = 0
    for x in r:
        cur = cur + 1 if x < 0 else 0
        best = max(best, cur)
    return best


def metrics(rows: list[dict], extra_cost: float, risk_pct: float) -> dict:
    n = len(rows)
    if n == 0:
        return {"trades": 0}
    r = np.array([t["r_multiple"] for t in rows])
    if extra_cost > 0:  # cost stress in price units, converted to R per trade
        r = r - np.array([extra_cost / t["d"] if t["d"] > 0 else 0 for t in rows])
    net = np.array([t["net"] for t in rows])
    wins, losses = r[r > 0], r[r <= 0]
    gp, gl = wins.sum(), -losses.sum()
    days = max(1.0, (rows[-1]["close_dt"] - rows[0]["open_dt"]).days)
    per_year = n / days * 365.25
    sd = r.std(ddof=1) if n > 1 else float("nan")
    # bootstrap CI of expectancy (R)
    rng = np.random.default_rng(MC_SEED)
    boots = rng.choice(r, size=(5000, n), replace=True).mean(axis=1)
    # Monte Carlo of trade order + resampling at fixed % risk (compounding ignored: R * risk_pct)
    paths = rng.choice(r, size=(MC_PATHS, n), replace=True) * risk_pct
    cum = np.cumsum(paths, axis=1)
    peaks = np.maximum.accumulate(np.concatenate([np.zeros((MC_PATHS, 1)), cum], axis=1), axis=1)[:, 1:]
    mdd = np.max(peaks - cum, axis=1)
    k = int((r > 0).sum())
    cum_r = np.cumsum(r)
    return {
        "trades": n,
        "first_open": rows[0]["open_dt"].isoformat(),
        "last_close": rows[-1]["close_dt"].isoformat(),
        "trades_per_year": round(per_year, 1),
        "net_usd": round(float(net.sum()), 2),
        "net_R": round(float(r.sum()), 2),
        "expectancy_R": round(float(r.mean()), 4),
        "expectancy_R_ci95": [round(float(np.percentile(boots, 2.5)), 4), round(float(np.percentile(boots, 97.5)), 4)],
        "win_rate": round(k / n, 4),
        "win_rate_ci95": [round(x, 4) for x in wilson(k, n)],
        "profit_factor": round(float(gp / gl), 3) if gl > 0 else None,
        "avg_win_R": round(float(wins.mean()), 3) if len(wins) else None,
        "avg_loss_R": round(float(losses.mean()), 3) if len(losses) else None,
        "max_dd_R": round(max_dd(cum_r), 2),
        "recovery_factor_R": round(float(r.sum() / max_dd(cum_r)), 2) if max_dd(cum_r) > 0 else None,
        "longest_losing_streak": longest_losing(r),
        "sharpe_per_trade_annualised": round(float(r.mean() / sd * math.sqrt(per_year)), 2) if sd and sd > 0 else None,
        "t_stat_expectancy": round(float(r.mean() / (sd / math.sqrt(n))), 2) if sd and sd > 0 else None,
        "mc_maxdd_pct_p50": round(float(np.percentile(mdd, 50)), 2),
        "mc_maxdd_pct_p95": round(float(np.percentile(mdd, 95)), 2),
        "mc_prob_loss_pct": round(float((cum[:, -1] < 0).mean() * 100), 1),
        "worst_trade_R": round(float(r.min()), 2),
        "largest_month_share_of_net_R": _month_share(rows, r),
        "exit_reasons": {k2: sum(1 for t in rows if t["exit_reason"] == k2) for k2 in sorted({t["exit_reason"] for t in rows})},
    }


def _month_share(rows: list[dict], r: np.ndarray):
    """rule 6 concentration: largest single close-month's share of net R (None if net <= 0)"""
    mon: dict[str, float] = {}
    for t, x in zip(rows, r):
        k = t["close_dt"].strftime("%Y-%m")
        mon[k] = mon.get(k, 0.0) + float(x)
    tot = sum(mon.values())
    if tot <= 0:
        return None
    k, v = max(mon.items(), key=lambda kv: kv[1])
    return {"month": k, "share": round(v / tot, 3)}


def by_regime(rows: list[dict]) -> dict:
    out = {}
    for key in sorted({t["regime_at_entry"] for t in rows}):
        rr = np.array([t["r_multiple"] for t in rows if t["regime_at_entry"] == key])
        out[key] = {"trades": int(len(rr)), "expectancy_R": round(float(rr.mean()), 3), "net_R": round(float(rr.sum()), 2)}
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--tag", required=True, nargs="+")
    ap.add_argument("--reveal", default="TRAIN", help="comma list of partitions to compute")
    ap.add_argument("--extra-cost", type=float, default=0.0, help="extra round-trip cost, price units")
    ap.add_argument("--risk-pct", type=float, default=0.25)
    ap.add_argument("--module", default="", help="filter, e.g. A_GRB")
    ap.add_argument("--out", default="")
    a = ap.parse_args()
    reveal = [p.strip().upper() for p in a.reveal.split(",") if p.strip()]
    rows = []
    for tg in a.tag:
        rows += load_trades(tg)
    if a.module:
        rows = [t for t in rows if t["module"] == a.module]
    res = {"tags": a.tag, "extra_cost": a.extra_cost, "risk_pct": a.risk_pct, "mc_seed": MC_SEED,
           "partitions": {}}
    # the tester report covers the whole run window; show it only once TEST is revealed so that
    # TEST-inclusive figures cannot inform TRAIN/VAL decisions (verifier finding P2-b)
    res["report"] = {tg: report_equity_dd(tg) for tg in a.tag} if "TEST" in reveal else "withheld until TEST is revealed"
    for p in reveal:
        lo, hi = PARTS[p]
        sub = [t for t in rows if lo <= t["open_dt"] < hi]
        res["partitions"][p] = metrics(sub, a.extra_cost, a.risk_pct)
        res["partitions"][p]["by_regime"] = by_regime(sub) if sub else {}
    js = json.dumps(res, indent=1, default=str)
    if a.out:
        os.makedirs(os.path.dirname(a.out), exist_ok=True)
        open(a.out, "w").write(js)
    print(js)


if __name__ == "__main__":
    sys.exit(main())
