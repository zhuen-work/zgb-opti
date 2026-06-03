"""Backfill the jun06 reopt setfile over the past ~14 weeks, comparing the TWO
sessions the ORB EA actually trades, with and WITHOUT the v8 global daily-loss cap:

  CURRENT      = both sessions on (EA LDN @ real 04:00 + EA NY @ real 10:00)
  DISABLE LDN  = NY-only  (range start real 10:00 UTC / sim tick-hour 13)
  DISABLE NY   = LDN-only (range start real 04:00 UTC / sim tick-hour 7)

For each config we report UNCAPPED and CAP-ON (v8 global realized daily-loss cap
-4.5% of day-start balance, parent-entry-blocking; open positions ride). The cap is
applied portfolio-wide across the 6 streams per broker day, mirroring
scripts/model_cap_parent_blocking.py. Sim tick `ts` is broker-time, so broker day
= ts.date() directly.

Parent-only, 9% total risk (1.5%/stream), 30pt spread, $10k deposit. Reads XAUUSD
ticks/bars from the parquet cache (no MT5). Window feb14 -> may25 (cache-covered).
"""
from __future__ import annotations

import re
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from zgb_sim.tick_loader import symbol_meta, load_bars, kill_mt5_terminal
from zgb_sim.scalper_v1 import SymbolMeta
from zgb_sim.orb import ORBConfig
from zgb_sim.orb_fast import simulate_fast as orb_simulate

SYMBOL = "XAUUSD"
DEPOSIT = 10_000.0
SPREAD = 30
TOTAL_RISK = 9.0
PER_STREAM = TOTAL_RISK / 6
CAP_LOSS_PCT = 4.5  # v8 global realized daily-loss cap (% of day-start balance)
SETFILE = ROOT / "configs/sets/dt818_pro_v8_9pct_jun06_may30_hybrid.set"
WIN_START = datetime(2026, 2, 14, 0, 0, tzinfo=timezone.utc)
WIN_END = datetime(2026, 5, 25, 23, 50, tzinfo=timezone.utc)
XAU_POINT = 0.01

# (label, ldn_enabled, ldn_hour, ny_enabled, ny_hour)  [hours = sim tick-hour]
VARIANTS = [
    ("CURRENT  (LDN + NY, both on)                 ", True, 7, True, 13),
    ("DISABLE LDN  (NY-only, start 10:00 UTC real)  ", False, 7, True, 13),
    ("DISABLE NY   (LDN-only, start 04:00 UTC real) ", True, 7, False, 13),
]


def parse_setfile(path: Path):
    text = path.read_text(encoding="utf-8")

    def g(key, default):
        m = re.search(rf"_ORB_{key}=([^|\n;]+)", text)
        return m.group(1).strip() if m else default

    fractal_confirm = str(g("FractalConfirm", "true")).lower() == "true"
    fractal_width = int(float(g("FractalWidth", 5)))
    sma_cross = str(g("SMA_CrossExit", "true")).lower() == "true"
    sma_fast = int(float(g("SMA_FastPeriod", 8)))
    sma_slow = int(float(g("SMA_SlowPeriod", 21)))
    rows = []
    for i in range(1, 7):
        def gs(key, default=None):
            m = re.search(rf"_ORB_S{i}_{key}=([^|]+)\|\|", text)
            if not m:
                if default is not None:
                    return default
                raise RuntimeError(f"S{i} {key} not in setfile")
            return m.group(1).strip()
        rows.append({
            "label": f"S{i}",
            "range_minutes": int(gs("RangeMinutes")),
            "fixed_sl_pts": int(gs("FixedSL_Pts")),
            "rr_ratio": float(gs("RR_Ratio")),
            "half_tp_ratio": round(float(gs("HalfTP_Ratio")), 2),
            "pending_expire_minutes": int(gs("PendingExpireMinutes", 240)),
            "fractal_confirm": fractal_confirm, "fractal_width": fractal_width,
            "sma_cross_exit": sma_cross, "sma_fast": sma_fast, "sma_slow": sma_slow,
        })
    return rows


def make_cfg(row, ldn_en, ldn_h, ny_en, ny_h) -> ORBConfig:
    return ORBConfig(
        risk_pct=PER_STREAM,
        range_minutes=row["range_minutes"], buffer_pts=0,
        min_range_pts=0, max_range_pts=999_999,
        fixed_sl_pts=row["fixed_sl_pts"], rr_ratio=row["rr_ratio"],
        half_tp_ratio=row["half_tp_ratio"],
        pending_expire_minutes=row["pending_expire_minutes"],
        daily_target_pct=999.0, daily_loss_pct=999.0,
        ldn_enabled=ldn_en, ldn_start_hour=ldn_h,
        ny_enabled=ny_en, ny_start_hour=ny_h,
        fractal_confirm=row["fractal_confirm"], fractal_width=row["fractal_width"],
        sma_cross_exit=row["sma_cross_exit"],
        sma_cross_fast=row["sma_fast"], sma_cross_slow=row["sma_slow"],
        comment=row["label"],
    )


def _load_cached_ticks(start, end, spread_pts):
    import glob
    parts = [pd.read_parquet(p) for p in
             sorted(glob.glob(str(ROOT / "output/sim_cache/ticks_XAUUSD_2026*.parquet")))]
    t = pd.concat(parts, ignore_index=True)
    t = t[(t["ts"] >= start) & (t["ts"] <= end)].sort_values("ts").reset_index(drop=True)
    t = t[["ts", "bid", "ask"]].copy()
    if spread_pts > 0:
        mid = (t["bid"] + t["ask"]) / 2.0
        half = spread_pts * XAU_POINT / 2.0
        t["bid"] = mid - half
        t["ask"] = mid + half
    return t


def pair_trades(deals):
    """Pair entry->exit deals FIFO-by-direction (HTP partials draw down entry lots).
    Returns list of {entry_ts, exit_ts, pnl} (one per exit deal)."""
    open_by_dir = defaultdict(list)  # direction -> [[entry_ts, remaining_lots], ...]
    out = []
    for d in deals:
        dirn = int(d.direction)
        if d.kind == "entry":
            open_by_dir[dirn].append([d.ts, float(d.lots)])
        else:
            q = open_by_dir[dirn]
            entry_ts = q[0][0] if q else d.ts
            if q:
                q[0][1] -= float(d.lots)
                if q[0][1] <= 1e-9:
                    q.pop(0)
            out.append({"entry_ts": entry_ts, "exit_ts": d.ts, "pnl": float(d.pnl)})
    return out


def apply_global_cap(trades, start_bal, loss_pct=CAP_LOSS_PCT):
    """v8 realized cap: per broker day, once cumulative realized P&L (exits in time
    order) crosses -loss_pct% of day-start balance, BLOCK trades whose entry is after
    that moment; trades already open ride. Day-start bal tracked on the cap-ON curve.
    Returns (kept_trades, n_blocked, n_cap_days)."""
    by_day = defaultdict(list)
    for t in trades:
        by_day[t["exit_ts"].date()].append(t)  # sim ts already broker-time
    run_bal = start_bal
    kept, n_blocked, cap_days = [], 0, 0
    for bd in sorted(by_day):
        positions = by_day[bd]
        day_start = run_bal
        cum = 0.0
        t_cap = None
        for p in sorted(positions, key=lambda x: x["exit_ts"]):
            cum += p["pnl"]
            if cum <= -loss_pct / 100.0 * day_start:
                t_cap = p["exit_ts"]
                break
        if t_cap is None:
            day_kept = positions
        else:
            day_kept = [p for p in positions if p["entry_ts"] <= t_cap]
            n_blocked += len(positions) - len(day_kept)
            cap_days += 1
        run_bal += sum(p["pnl"] for p in day_kept)
        kept.extend(day_kept)
    return kept, n_blocked, cap_days


def portfolio_stats(trades):
    """trades: list of {exit_ts, pnl}. Equity curve in exit-time order."""
    deals = sorted(((t["exit_ts"], t["pnl"]) for t in trades), key=lambda x: x[0])
    bal = DEPOSIT; peak = DEPOSIT; dd = 0.0
    gains = losses = 0.0; wins = 0
    for _, p in deals:
        bal += p
        peak = max(peak, bal)
        dd = max(dd, peak - bal)
        if p >= 0:
            gains += p; wins += 1
        else:
            losses += -p
    np_ = gains - losses
    return {
        "np": np_, "dd_abs": dd, "dd_pct": (dd / peak * 100 if peak else 0),
        "ndd": (np_ / dd if dd > 0 else float("inf")),
        "pf": (gains / losses if losses > 0 else float("inf")),
        "wr": (wins / len(deals) * 100 if deals else 0), "trades": len(deals),
    }


def main():
    rows = parse_setfile(SETFILE)
    m = symbol_meta(SYMBOL)
    meta = SymbolMeta(point=m["point"], digits=m["digits"], tick_size=m["tick_size"],
                      tick_value=m["tick_value"], stops_level_pts=m["stops_level"],
                      volume_min=m["volume_min"], volume_max=m["volume_max"],
                      volume_step=m["volume_step"])
    ticks = _load_cached_ticks(WIN_START, WIN_END, SPREAD)
    m1 = load_bars(SYMBOL, "M1", WIN_START, WIN_END)
    m5 = load_bars(SYMBOL, "M5", WIN_START, WIN_END)
    kill_mt5_terminal()

    print("=" * 116)
    print(f"  SESSION x CAP BACKFILL  |  {SETFILE.name}")
    print(f"  Window {WIN_START.date()} -> {WIN_END.date()} (~14 weeks) | {TOTAL_RISK:.0f}% "
          f"({PER_STREAM}%/stream) | {SPREAD}pt | ${DEPOSIT:,.0f} | PARENT-ONLY | "
          f"global cap {CAP_LOSS_PCT}% realized")
    print(f"  Ticks {len(ticks):,}  ({ticks.ts.min()} -> {ticks.ts.max()})")
    print("=" * 116)

    results = {}
    for label, ldn_en, ldn_h, ny_en, ny_h in VARIANTS:
        trades = []
        per_stream = {}
        for row in rows:
            cfg = make_cfg(row, ldn_en, ldn_h, ny_en, ny_h)
            r = orb_simulate(ticks, m5, m1, cfg, meta, initial_balance=DEPOSIT)
            stl = pair_trades(r.deals)
            per_stream[row["label"]] = {"np": sum(t["pnl"] for t in stl), "trades": len(stl)}
            trades.extend(stl)
        uncapped = portfolio_stats(trades)
        kept, n_blk, cap_days = apply_global_cap(trades, DEPOSIT)
        capped = portfolio_stats(kept)
        results[label] = {"uncapped": uncapped, "capped": capped,
                          "n_blocked": n_blk, "cap_days": cap_days, "per_stream": per_stream}

        print(f"\n  >>> {label.strip()}")
        for tag, s in (("UNCAPPED", uncapped), ("CAP-ON ", capped)):
            print(f"      {tag}:  NP ${s['np']:>+9,.0f} (hc ${s['np']*0.94:>+9,.0f})  "
                  f"DD ${s['dd_abs']:>7,.0f} ({s['dd_pct']:>4.1f}%)  NP/DD$ {s['ndd']:>6.2f}  "
                  f"PF {s['pf']:>5.2f}  WR {s['wr']:>4.1f}%  trades {s['trades']}")
        print(f"      cap fired on {cap_days} broker day(s); blocked {n_blk} trade(s).")

    print("\n" + "=" * 116)
    print("  HEAD-TO-HEAD  (cap = v8 global realized -4.5%/day, parent-entry-blocking)")
    print(f"  {'Variant':<46} {'mode':<8} {'NP$':>10} {'DD$':>8} {'DD%':>5} "
          f"{'NP/DD$':>7} {'PF':>6} {'WR%':>6} {'Trd':>5}")
    for label, r in results.items():
        for tag, key in (("uncapped", "uncapped"), ("CAP-ON", "capped")):
            s = r[key]
            print(f"  {label.strip():<46} {tag:<8} ${s['np']:>+9,.0f} ${s['dd_abs']:>7,.0f} "
                  f"{s['dd_pct']:>4.1f}% {s['ndd']:>7.2f} {s['pf']:>6.2f} {s['wr']:>5.1f}% {s['trades']:>5}")
    print("=" * 116)
    print("  NOTE: absolute NP across configs is compounding-distorted (lots size off running")
    print("  balance; more trades -> faster compounding). Compare the RATIO cols (NP/DD$, PF, WR, DD%).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
