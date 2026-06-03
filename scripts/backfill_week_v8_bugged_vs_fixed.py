"""Backfill the whole week (live) under BUGGED v8 vs FIXED v8.

Both v8 variants share identical parents (same live fills). The ONLY behavioral
difference is on a CAP-FIRE day (daily realized loss crosses -4.5% of day-start
balance):
  - BUGGED v8: cap locks -> hedges SUPPRESSED for the rest of that day.
  - FIXED  v8: cap locks new parent entries only -> hedges STILL FIRE.
(On no-cap days the two are identical.)

Model per broker day:
  parent_net  = actual live parent OUT P&L (same both versions)
  hedge_sim   = STOP-ext hedge P&L simulated on that day's parent SLs (live ticks)
  cap_fires   = parent_net <= -4.5% * day_start_balance   (parents trip it first)
  bugged_day  = parent_net + (0 if cap_fires else hedge_sim)
  fixed_day   = parent_net + hedge_sim

Approximations (screening, not tick-exact): parent net uses actual fills (ignores
the bugged force-close-runners difference — minor, parents mostly cluster-SL);
hedge is simulated STOP-ext at 30pt; cap-fire suppresses the WHOLE day's hedges in
bugged; SLs identified by '[sl' comment (S6 sometimes lacks it -> slight under-count,
applied equally to both versions).

Run: python scripts/backfill_week_v8_bugged_vs_fixed.py --since 2026-05-25
"""
from __future__ import annotations
import argparse, sys
from collections import defaultdict
from datetime import datetime, timezone, timedelta, date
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
LOSS_PCT = 4.5
PARENT_MAGICS = {1111, 2222, 3333, 4444, 5555, 6666}
FIXED_SL = {1111: 550, 2222: 400, 3333: 400, 4444: 400, 5555: 400, 6666: 550}
HCFG = StopExtensionCfg(exp_min=240, f1_sec=1800, ext_pts=100, tp_mult=3.0, sl_mult=1.0)
BROKER_OFFSET_H = 3  # Vantage UTC+3 -> broker day boundary


def broker_day(ts_utc: datetime) -> date:
    return (ts_utc + timedelta(hours=BROKER_OFFSET_H)).date()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--since", default="2026-05-25")
    args = ap.parse_args()
    since = datetime.fromisoformat(args.since).replace(tzinfo=timezone.utc)

    init_account("live")
    bal_now = mt5.account_info().balance
    frm = since - timedelta(hours=6)
    to = datetime.now(timezone.utc) + timedelta(hours=6)
    deals = mt5.history_deals_get(frm, to)

    ins = {}
    parent_net_by_day = defaultdict(float)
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
            bd = broker_day(ts)
            net = float(d.profit) + float(d.commission) + float(d.swap)
            parent_net_by_day[bd] += net
            total_parent += net
            if str(d.comment).startswith("[sl"):
                ind = ins.get(int(d.position_id))
                if ind is not None:
                    pdir = 1 if int(ind.type) == mt5.DEAL_TYPE_BUY else 0
                    sl_by_day_stream[bd][int(d.magic)].append({
                        "ts_ns": int(d.time_msc * 1e6),
                        "entry_ts_ns": int(ind.time_msc * 1e6),
                        "direction": pdir, "entry_price": float(ind.price),
                        "lots": float(ind.volume),
                    })
    kill_mt5_terminal()

    start_bal = bal_now - total_parent  # parent-only reconstruction of week-start
    # NOTE: actual week balance also moved with live hedges; this is a parent-anchored
    # approximation sufficient for the -4.5% day-start threshold.

    # Week ticks once for the hedge sim.
    sym, _ = fetch_meta(None, account="live")
    sym, ticks, m1, m5 = fetch_window(sym, since, datetime.now(timezone.utc), SPREAD, account="live")
    ticks_arr = ts_arr_from_ticks(ticks)

    days = sorted(set(list(parent_net_by_day.keys())))
    print("=" * 92)
    print(f"  WEEK BACKFILL — BUGGED v8 vs FIXED v8  ({since.date()} -> {broker_day(datetime.now(timezone.utc))})")
    print(f"  cap loss={LOSS_PCT}% of day-start bal; hedges simulated (STOP-ext, {SPREAD}pt)")
    print(f"  reconstructed week-start balance ~${start_bal:,.0f}")
    print("=" * 92)
    print(f"  {'BrokerDay':<11} {'dayStart$':>10} {'parent$':>10} {'hedgeSim$':>10} {'cap?':>5} "
          f"{'BUGGED$':>10} {'FIXED$':>10}")
    print("  " + "-" * 78)

    run_bal = start_bal
    tot_bug = tot_fix = tot_hedge_all = tot_hedge_capdays = 0.0
    for bd in days:
        pnet = parent_net_by_day[bd]
        # sim hedges for the day across all streams
        hedge = 0.0; nh = 0
        for m, evs in sl_by_day_stream[bd].items():
            sm = {"magic": m, "fixed_sl_pts": FIXED_SL[m], "risk_pct": 1.5,
                  "rr_ratio": 0, "half_tp_ratio": 0, "range_minutes": 90,
                  "pending_expire_minutes": 240}
            hpn = simulate_stop_extension_hedges(evs, ticks_arr, sm, HCFG)
            hedge += sum(p for _, p in hpn); nh += len(hpn)
        cap = pnet <= -LOSS_PCT / 100.0 * run_bal
        bugged_day = pnet + (0.0 if cap else hedge)
        fixed_day = pnet + hedge
        tot_bug += bugged_day; tot_fix += fixed_day
        tot_hedge_all += hedge
        if cap: tot_hedge_capdays += hedge
        print(f"  {str(bd):<11} ${run_bal:>9,.0f} ${pnet:>+9,.0f} ${hedge:>+9,.0f} {('YES' if cap else 'no'):>5} "
              f"${bugged_day:>+9,.0f} ${fixed_day:>+9,.0f}")
        run_bal += fixed_day  # advance on fixed-version trajectory

    print("  " + "-" * 78)
    print(f"  {'WEEK TOTAL':<11} {'':>10} ${total_parent:>+9,.0f} ${tot_hedge_all:>+9,.0f} {'':>5} "
          f"${tot_bug:>+9,.0f} ${tot_fix:>+9,.0f}")
    print()
    print(f"  BUGGED v8 week total: ${tot_bug:>+10,.0f}")
    print(f"  FIXED  v8 week total: ${tot_fix:>+10,.0f}")
    print(f"  Difference (fixed-bugged): ${tot_fix - tot_bug:>+10,.0f}  "
          f"(= hedge P&L on cap-fire days: ${tot_hedge_capdays:>+,.0f})")
    print("=" * 92)
    print("  Approximations: parent=actual fills; hedge=simulated STOP-ext @30pt; bugged")
    print("  suppresses the WHOLE cap-day's hedges; SLs by '[sl' comment (S6 sometimes blank).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
