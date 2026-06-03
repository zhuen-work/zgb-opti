"""v8 FIXED vs v8 VPS — full execution-difference backfill on live data (3 wks).

Both share identical parents (same live entries) and the same cap trigger
(realized parent loss crosses -LOSS_PCT% of day-start). They differ ONLY in
what the cap does on fire at time T:

  v8 VPS  (currently live, buggy binary):
     - FORCE-CLOSE open parents at market price at T (the cap-trigger deal price)
     - SUPPRESS hedges for the rest of the day
     - block new parent entries after T
  v8 FIXED (recompiled, in D:\\v8, not yet reloaded):
     - open parents RIDE to their own SL/TP (no force-close)
     - hedges FIRE normally
     - block new parent entries after T

Per broker day:
  T, force_price = first parent exit (time-ordered) where cumulative realized
                   crosses -LOSS_PCT% * day_start_balance
  parent_fixed = sum(actual pnl | entry_ts <= T)               # entries after T blocked; open ride
  parent_vps   = sum(actual pnl | entry_ts<=T & exit_ts<=T)
               + sum(MTM@force_price | entry_ts<=T < exit_ts)   # force-close open at T
  hedge_fixed  = full-day STOP-ext hedge sim on parent SLs
  hedge_vps    = 0 if cap fired that day else hedge_fixed        # suppressed after early cap fire

Approximations: hedge sim uses v6+ SL params (approx for pre-05-24); hedge_vps=0
on any cap-fire day (cap fires early, hedges come after); SLs by '[sl' comment.

Run: python scripts/backfill_v8_fixed_vs_vps.py --since 2026-05-07
"""
from __future__ import annotations
import argparse, sys, statistics
from collections import defaultdict
from datetime import datetime, timezone, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "scripts"))

import MetaTrader5 as mt5
from zgb_sim.mt5_accounts import init_account
from zgb_sim.tick_loader import kill_mt5_terminal
from sim_orb_oos_today import fetch_window, fetch_meta
from sim_wfo_hedge_reverse import StopExtensionCfg, simulate_stop_extension_hedges
from sim_orb_oos_today_hedge_v6 import ts_arr_from_ticks

LOSS_PCT = 4.5
PARENT_MAGICS = {1111, 2222, 3333, 4444, 5555, 6666}
FIXED_SL = {1111: 550, 2222: 400, 3333: 400, 4444: 400, 5555: 400, 6666: 550}
CONTRACT = 100.0
HCFG = StopExtensionCfg(exp_min=240, f1_sec=1800, ext_pts=100, tp_mult=3.0, sl_mult=1.0)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--since", default="2026-05-07")
    args = ap.parse_args()
    since = datetime.fromisoformat(args.since).replace(tzinfo=timezone.utc)

    init_account("live")
    bal_now = mt5.account_info().balance
    deals = mt5.history_deals_get(since - timedelta(hours=6), datetime.now(timezone.utc) + timedelta(hours=6))
    ins = {}
    pos_by_day = defaultdict(list)
    sl_by_day_stream = defaultdict(lambda: defaultdict(list))
    total_parent = 0.0
    for d in deals or []:
        if int(d.magic) not in PARENT_MAGICS:
            continue
        ts = datetime.fromtimestamp(d.time, tz=timezone.utc)
        if ts < since:
            continue
        if int(d.entry) == mt5.DEAL_ENTRY_IN:
            ins[int(d.position_id)] = d
        elif int(d.entry) == mt5.DEAL_ENTRY_OUT:
            ind = ins.get(int(d.position_id))
            pnl = float(d.profit) + float(d.commission) + float(d.swap)
            total_parent += pnl
            ets = datetime.fromtimestamp(ind.time_msc/1000, tz=timezone.utc) if ind else ts
            dirsign = (1.0 if int(ind.type) == mt5.DEAL_TYPE_BUY else -1.0) if ind else 1.0
            day = ts.date()
            pos_by_day[day].append({
                "entry_ts": ets, "exit_ts": ts, "pnl": pnl, "exit_price": float(d.price),
                "entry_price": float(ind.price) if ind else 0.0, "dirsign": dirsign,
                "lots": float(ind.volume) if ind else float(d.volume), "magic": int(d.magic),
            })
            if str(d.comment).startswith("[sl") and ind is not None:
                pdir = 1 if int(ind.type) == mt5.DEAL_TYPE_BUY else 0
                sl_by_day_stream[day][int(d.magic)].append({
                    "ts_ns": int(d.time_msc*1e6), "entry_ts_ns": int(ind.time_msc*1e6),
                    "direction": pdir, "entry_price": float(ind.price), "lots": float(ind.volume),
                })
    kill_mt5_terminal()
    start_bal = bal_now - total_parent

    sym, _ = fetch_meta(None, account="live")
    sym, ticks, m1, m5 = fetch_window(sym, since, datetime.now(timezone.utc), 30, account="live")
    ticks_arr = ts_arr_from_ticks(ticks)

    days = sorted(pos_by_day.keys())
    print("=" * 100)
    print(f"  v8 FIXED vs v8 VPS — execution backfill  {since.date()} -> {days[-1]}  cap={LOSS_PCT}%/day")
    print("=" * 100)
    print(f"  {'Day':<11} {'pFixed$':>9} {'pVPS$':>9} {'hFixed$':>9} {'hVPS$':>9} | {'v8FIXED$':>9} {'v8VPS$':>9}")
    print("  " + "-" * 88)

    bf = bv = start_bal
    ser_f, ser_v = [], []
    tf = tv = 0.0
    for day in days:
        positions = pos_by_day[day]
        ds = bf  # day-start (use fixed trajectory as reference)
        exits = sorted(positions, key=lambda p: p["exit_ts"])
        cum = 0.0; T = None; force_px = None
        for p in exits:
            cum += p["pnl"]
            if cum <= -LOSS_PCT/100.0 * ds:
                T = p["exit_ts"]; force_px = p["exit_price"]; break
        # parents
        if T is None:
            pf = pv = sum(p["pnl"] for p in positions)
        else:
            pf = sum(p["pnl"] for p in positions if p["entry_ts"] <= T)
            pv = 0.0
            for p in positions:
                if p["entry_ts"] > T:      # blocked in both
                    continue
                if p["exit_ts"] <= T:      # closed before fire
                    pv += p["pnl"]
                else:                       # open at fire: VPS force-closes at market
                    pv += p["dirsign"] * (force_px - p["entry_price"]) * p["lots"] * CONTRACT
        # hedges
        hedge_full = 0.0
        for m, evs in sl_by_day_stream[day].items():
            sm = {"magic": m, "fixed_sl_pts": FIXED_SL[m], "risk_pct": 1.5, "rr_ratio": 0,
                  "half_tp_ratio": 0, "range_minutes": 90, "pending_expire_minutes": 240}
            hedge_full += sum(p for _, p in simulate_stop_extension_hedges(evs, ticks_arr, sm, HCFG))
        hf = hedge_full
        hv = 0.0 if T is not None else hedge_full
        day_f = pf + hf; day_v = pv + hv
        tf += day_f; tv += day_v
        bf += day_f; bv += day_v
        ser_f.append(day_f); ser_v.append(day_v)
        print(f"  {str(day):<11} ${pf:>+8,.0f} ${pv:>+8,.0f} ${hf:>+8,.0f} ${hv:>+8,.0f} | ${day_f:>+8,.0f} ${day_v:>+8,.0f}")

    print("  " + "-" * 88)
    print(f"  {'TOTAL':<11} {'':>9} {'':>9} {'':>9} {'':>9} | ${tf:>+8,.0f} ${tv:>+8,.0f}")
    print()
    def risk(s):
        bal = start_bal; peak = start_bal; mdd = 0.0
        for p in s:
            bal += p
            if bal > peak: peak = bal
            if (peak - bal) > mdd: mdd = peak - bal
        return min(s), mdd, (statistics.pstdev(s) if len(s) > 1 else 0)
    wf, mf, sf = risk(ser_f); wv, mv, sv = risk(ser_v)
    print(f"  {'Scenario':<10} {'startBal$':>11} {'endBal$':>11} {'total$':>10} {'worstDay$':>10} {'maxDD$':>10} {'dailyStd$':>10}")
    print(f"  {'v8 FIXED':<10} ${start_bal:>10,.0f} ${bf:>10,.0f} ${tf:>+9,.0f} ${wf:>+9,.0f} ${mf:>9,.0f} ${sf:>9,.0f}")
    print(f"  {'v8 VPS':<10} ${start_bal:>10,.0f} ${bv:>10,.0f} ${tv:>+9,.0f} ${wv:>+9,.0f} ${mv:>9,.0f} ${sv:>9,.0f}")
    print(f"  {'diff(F-V)':<10} {'':>11} ${bf-bv:>+10,.0f} ${tf-tv:>+9,.0f}")
    print("=" * 100)
    print("  Approx: hedge sim v6+ SL params (approx pre-05-24); hVPS=0 on cap days; SLs by '[sl'.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
