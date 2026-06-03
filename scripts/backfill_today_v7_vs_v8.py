"""Backfill TODAY (live) under v7 (hedges fire) vs v8-actual (hedges suppressed).

v7 and v8 have identical parents — today they executed identically (same SLs).
The ONLY difference is the hedge layer: on 2026-05-29 the v8 cap bug suppressed
the 8 STOP-ext hedges. This computes what those hedges WOULD have made on the
ACTUAL live parent SLs, so we can compare v8-actual vs v7/v8-fixed for the day.

Method: pull today's live parent IN/OUT deals, build sl_events from the real
fills, run simulate_stop_extension_hedges on today's live ticks (spread=30).

Run: python scripts/backfill_today_v7_vs_v8.py
"""
from __future__ import annotations
import sys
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

SPREAD = 30
PARENT_MAGICS = {1111, 2222, 3333, 4444, 5555, 6666}
# v8 setfile per-stream fixed SL pts (parents identical to v7 live).
FIXED_SL = {1111: 550, 2222: 400, 3333: 400, 4444: 400, 5555: 400, 6666: 550}
HCFG = StopExtensionCfg(exp_min=240, f1_sec=1800, ext_pts=100, tp_mult=3.0, sl_mult=1.0)
TODAY = datetime(2026, 5, 29).date()


def main():
    init_account("live")
    frm = datetime.combine(TODAY, datetime.min.time(), tzinfo=timezone.utc) - timedelta(hours=6)
    to = datetime.now(timezone.utc) + timedelta(hours=6)
    deals = mt5.history_deals_get(frm, to)

    # Build IN/OUT pairs per position_id for parent magics, on TODAY.
    ins, outs = {}, []
    parent_net = 0.0
    for d in deals or []:
        if int(d.magic) not in PARENT_MAGICS:
            continue
        ts = datetime.fromtimestamp(d.time, tz=timezone.utc)
        if ts.date() != TODAY:
            continue
        if int(d.entry) == mt5.DEAL_ENTRY_IN:
            ins[int(d.position_id)] = d
        elif int(d.entry) == mt5.DEAL_ENTRY_OUT:
            outs.append(d)
            parent_net += float(d.profit) + float(d.commission) + float(d.swap)

    # sl_events per stream from real fills (only SL exits — comment starts '[sl').
    sl_by_stream = {m: [] for m in PARENT_MAGICS}
    n_sl = 0
    for d in outs:
        if not str(d.comment).startswith("[sl"):
            continue
        ind = ins.get(int(d.position_id))
        if ind is None:
            continue
        # parent direction for hedge: IN type BUY(0)->dir 1 ; SELL(1)->dir 0
        pdir = 1 if int(ind.type) == mt5.DEAL_TYPE_BUY else 0
        sl_by_stream[int(d.magic)].append({
            "ts_ns": int(datetime.fromtimestamp(d.time_msc/1000, tz=timezone.utc).timestamp()*1e9),
            "entry_ts_ns": int(datetime.fromtimestamp(ind.time_msc/1000, tz=timezone.utc).timestamp()*1e9),
            "direction": pdir,
            "entry_price": float(ind.price),
            "lots": float(ind.volume),
        })
        n_sl += 1
    kill_mt5_terminal()

    # Today's live ticks.
    sym, _ = fetch_meta(None, account="live")
    start = datetime.combine(TODAY, datetime.min.time(), tzinfo=timezone.utc)
    end = datetime.now(timezone.utc)
    sym, ticks, m1, m5 = fetch_window(sym, start, end, SPREAD, account="live")
    ticks_arr = ts_arr_from_ticks(ticks)

    hedge_total = 0.0
    n_hedge = 0
    per_stream = {}
    for m in sorted(PARENT_MAGICS):
        evs = sl_by_stream[m]
        if not evs:
            continue
        sm = {"magic": m, "fixed_sl_pts": FIXED_SL[m], "risk_pct": 1.5,
              "rr_ratio": 0, "half_tp_ratio": 0, "range_minutes": 90,
              "pending_expire_minutes": 240}
        hpn = simulate_stop_extension_hedges(evs, ticks_arr, sm, HCFG)
        h = sum(p for _, p in hpn)
        hedge_total += h
        n_hedge += len(hpn)
        per_stream[m] = (len(evs), len(hpn), h)

    print("=" * 78)
    print(f"  TODAY {TODAY} — v7 (hedges fire) vs v8-ACTUAL (hedges suppressed)")
    print(f"  {n_sl} parent SLs; hedge sim on live ticks (spread={SPREAD}, F1={HCFG.f1_sec}s)")
    print("=" * 78)
    print(f"  {'Stream':<8} {'SLs':>4} {'hedges':>7} {'hedge P&L':>12}")
    for m in sorted(per_stream):
        n_e, n_h, h = per_stream[m]
        print(f"  ORB_S{ {1111:1,2222:2,3333:3,4444:4,5555:5,6666:6}[m] } ({m})  {n_e:>3} {n_h:>7} ${h:>+11,.0f}")
    print("  " + "-" * 50)
    print(f"\n  Parent net (actual, both):        ${parent_net:>+10,.0f}")
    print(f"  Hedge net — v8 ACTUAL (suppressed): ${0:>+10,.0f}")
    print(f"  Hedge net — v7 / v8-fixed (sim):    ${hedge_total:>+10,.0f}  ({n_hedge} hedges)")
    print("  " + "=" * 50)
    print(f"  v8 ACTUAL total:        ${parent_net:>+10,.0f}")
    print(f"  v7 / v8-fixed total:    ${parent_net + hedge_total:>+10,.0f}")
    print(f"  DELTA (hedge recovery): ${hedge_total:>+10,.0f}")
    print("=" * 78)
    print("  NOTE: hedge sim at 30pt synthetic spread on live ticks; actual live hedge")
    print("        fills would differ slightly. v7 and v8-fixed identical today (cap")
    print("        fired only after all parents had already SL'd).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
