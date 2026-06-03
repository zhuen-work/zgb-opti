"""Model the v8 cap's PARENT-ENTRY-BLOCKING benefit over the live drawdown weeks,
plus a sizing / stop-out-cluster breakdown that explains how a day reaches -27%.

The realized cap fires when cumulative realized parent P&L crosses
-LOSS_PCT% of day-start balance. From that moment it blocks NEW parent entries
for the rest of the day (open parents ride to their own SL/TP). The earlier
backfills used ACTUAL parent net (no blocking). This models the blocking:

  Per broker day:
    - build parent positions (entry_ts, exit_ts, pnl, lots, magic) from live fills
    - walk exits in time order, accumulate realized -> find T_cap (first exit time
      cumulative <= -LOSS_PCT% * day_start_bal)
    - CAP-ON parent P&L = sum pnl of positions whose ENTRY_ts <= T_cap (they ride);
      positions entering AFTER T_cap are BLOCKED (removed)
    - benefit = cap_on - actual
  Day-start balance tracked on the CAP-ON trajectory.

Sizing report per day:
    - n entry clusters (entries grouped within 5 min) = stop-out waves
    - max single-entry risk % (lots*SL_pts*$1 / day_start_bal)
    - total entries

Run: python scripts/model_cap_parent_blocking.py --since 2026-05-18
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

LOSS_PCT = 4.5
PARENT_MAGICS = {1111, 2222, 3333, 4444, 5555, 6666}
FIXED_SL = {1111: 550, 2222: 400, 3333: 400, 4444: 400, 5555: 400, 6666: 550}
PT_VALUE = 1.0
BROKER_OFFSET_H = 3


def broker_day(ts_utc: datetime) -> date:
    return (ts_utc + timedelta(hours=BROKER_OFFSET_H)).date()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--since", default="2026-05-18")
    args = ap.parse_args()
    since = datetime.fromisoformat(args.since).replace(tzinfo=timezone.utc)

    init_account("live")
    bal_now = mt5.account_info().balance
    deals = mt5.history_deals_get(since - timedelta(hours=6), datetime.now(timezone.utc) + timedelta(hours=6))

    ins = {}
    pos_by_day = defaultdict(list)   # bd -> [ {entry_ts, exit_ts, pnl, lots, magic} ]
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
            entry_ts = (datetime.fromtimestamp(ind.time_msc/1000, tz=timezone.utc) if ind else ts)
            pos_by_day[broker_day(ts)].append({
                "entry_ts": entry_ts, "exit_ts": ts, "pnl": pnl,
                "lots": float(ind.volume) if ind else float(d.volume), "magic": int(d.magic),
            })
    kill_mt5_terminal()

    start_bal = bal_now - total_parent  # parent-anchored reconstruction
    days = sorted(pos_by_day.keys())

    print("=" * 104)
    print(f"  CAP PARENT-ENTRY-BLOCKING MODEL  ({since.date()} -> {days[-1]})   cap={LOSS_PCT}% of day-start bal")
    print("=" * 104)
    print(f"  {'BrokerDay':<11} {'dayStart$':>10} {'actual$':>10} {'capON$':>10} {'benefit$':>9} "
          f"{'blkd':>4} {'clusters':>8} {'maxRisk%':>8} {'entries':>7}")
    print("  " + "-" * 92)

    run_bal_capon = start_bal
    tot_actual = tot_capon = 0.0
    for bd in days:
        positions = pos_by_day[bd]
        day_start = run_bal_capon
        # cap-fire time: walk exits in time order
        exits = sorted(positions, key=lambda p: p["exit_ts"])
        cum = 0.0; t_cap = None
        for p in exits:
            cum += p["pnl"]
            if cum <= -LOSS_PCT/100.0 * day_start:
                t_cap = p["exit_ts"]; break
        actual = sum(p["pnl"] for p in positions)
        if t_cap is None:
            capon = actual; blocked = 0
        else:
            capon = sum(p["pnl"] for p in positions if p["entry_ts"] <= t_cap)
            blocked = sum(1 for p in positions if p["entry_ts"] > t_cap)
        # sizing: entry clusters (group entries within 5 min)
        ent_times = sorted(p["entry_ts"] for p in positions)
        clusters = 0; last = None
        for et in ent_times:
            if last is None or (et - last).total_seconds() > 300:
                clusters += 1
            last = et
        max_risk = max((p["lots"] * FIXED_SL[p["magic"]] * PT_VALUE / day_start * 100)
                       for p in positions) if positions else 0.0
        benefit = capon - actual
        tot_actual += actual; tot_capon += capon
        run_bal_capon += capon
        print(f"  {str(bd):<11} ${day_start:>9,.0f} ${actual:>+9,.0f} ${capon:>+9,.0f} ${benefit:>+8,.0f} "
              f"{blocked:>4} {clusters:>8} {max_risk:>7.2f}% {len(positions):>7}")

    print("  " + "-" * 92)
    print(f"  {'TOTAL':<11} {'':>10} ${tot_actual:>+9,.0f} ${tot_capon:>+9,.0f} ${tot_capon-tot_actual:>+8,.0f}")
    print()
    print(f"  Actual parent (no cap):       ${tot_actual:>+10,.0f}")
    print(f"  Cap-ON parent (block late):   ${tot_capon:>+10,.0f}")
    print(f"  Cap parent-block benefit:     ${tot_capon-tot_actual:>+10,.0f}")
    print("=" * 104)
    print("  'clusters' = entry waves (entries >5min apart = new wave). Multiple waves/day is how")
    print("  a day compounds past -9%: each wave risks ~9% (6 streams x ~1.5%). The cap blocks waves")
    print("  that start AFTER cumulative realized crosses -4.5%. 'benefit' = P&L of blocked entries.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
