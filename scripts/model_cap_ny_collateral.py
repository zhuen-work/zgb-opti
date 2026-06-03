"""Does the v8 global daily cap (-4.5% realized) collaterally block the PROFITABLE
NY session when it trips during the LOSING LDN morning?

Measures on LIVE parent deals (the live record is ~uncapped over the drawdown weeks,
so the NY-after-bad-LDN trades a cap WOULD block actually exist in the record).

Per broker day:
  - build parent positions (entry_ts, exit_ts, pnl, magic, session)
  - session = LDN if entry hour < 13 else NY  (the two live entry clusters are
    cleanly separated by a gap at hour 13 in fromtimestamp(d.time,utc) terms;
    LDN morning ~08-12, NY afternoon ~14-16 -- so this split needs no TZ resolution)
  - walk exits in time order -> t_cap = first time cumulative realized <= -4.5% of
    day-start balance. Positions entering AFTER t_cap are BLOCKED.
  - tag blocked positions by session.

THE ANSWER: sum of P&L of NY positions the cap blocks.
  > 0  => cap forgoes NY profit  => removing the cap RECOVERS that money.
  < 0  => cap also blocks NY losses => cap is protective; keep it.

Run: python scripts/model_cap_ny_collateral.py --since 2026-05-07
"""
from __future__ import annotations
import argparse
import sys
from collections import defaultdict
from datetime import datetime, timezone, timedelta, date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

import MetaTrader5 as mt5
from zgb_sim.mt5_accounts import init_account
from zgb_sim.tick_loader import kill_mt5_terminal

LOSS_PCT = 4.5
PARENT_MAGICS = {1111, 2222, 3333, 4444, 5555, 6666}
SESSION_SPLIT_HOUR = 13  # fromtimestamp(d.time,utc) hour; clean gap between the 2 live clusters
BROKER_OFFSET_H = 3


def broker_day(ts_utc: datetime) -> date:
    return (ts_utc + timedelta(hours=BROKER_OFFSET_H)).date()


def session_of(entry_ts: datetime) -> str:
    return "LDN" if entry_ts.hour < SESSION_SPLIT_HOUR else "NY"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--since", default="2026-05-07")
    ap.add_argument("--loss-pct", type=float, default=LOSS_PCT)
    args = ap.parse_args()
    since = datetime.fromisoformat(args.since).replace(tzinfo=timezone.utc)
    loss_pct = args.loss_pct

    init_account("live")
    bal_now = mt5.account_info().balance
    deals = mt5.history_deals_get(since - timedelta(hours=6),
                                  datetime.now(timezone.utc) + timedelta(hours=6))
    ins = {}
    pos_by_day = defaultdict(list)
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
            entry_ts = datetime.fromtimestamp(ind.time_msc / 1000, tz=timezone.utc) if ind else ts
            pos_by_day[broker_day(ts)].append({
                "entry_ts": entry_ts, "exit_ts": ts, "pnl": pnl,
                "magic": int(d.magic), "session": session_of(entry_ts),
            })
    kill_mt5_terminal()

    start_bal = bal_now - total_parent
    days = sorted(pos_by_day.keys())

    print("=" * 112)
    print(f"  CAP -> NY COLLATERAL-BLOCK MODEL  ({since.date()} -> {days[-1]})  cap={loss_pct}% of day-start bal")
    print(f"  session split: entry hour < {SESSION_SPLIT_HOUR} = LDN, else NY   start_bal(reconstructed)=${start_bal:,.0f}")
    print("=" * 112)
    print(f"  {'BrokerDay':<11} {'capFired':>8} {'t_cap@':>7} {'LDN$(act)':>10} {'NY$(act)':>10} "
          f"{'NYblk$':>9} {'NYblk#':>6} {'LDNblk$':>9} {'LDNblk#':>7}")
    print("  " + "-" * 100)

    run_bal = start_bal
    tot = dict(actual=0.0, capon=0.0, ny_blk=0.0, ldn_blk=0.0, ny_blk_n=0, ldn_blk_n=0,
               ny_act=0.0, ldn_act=0.0, cap_days=0, cap_in_ldn=0)
    for bd in days:
        positions = pos_by_day[bd]
        day_start = run_bal
        exits = sorted(positions, key=lambda p: p["exit_ts"])
        cum = 0.0
        t_cap = None
        for p in exits:
            cum += p["pnl"]
            if cum <= -loss_pct / 100.0 * day_start:
                t_cap = p["exit_ts"]
                break
        ldn_act = sum(p["pnl"] for p in positions if p["session"] == "LDN")
        ny_act = sum(p["pnl"] for p in positions if p["session"] == "NY")
        tot["ldn_act"] += ldn_act
        tot["ny_act"] += ny_act
        if t_cap is None:
            capon = sum(p["pnl"] for p in positions)
            blocked = []
        else:
            kept = [p for p in positions if p["entry_ts"] <= t_cap]
            blocked = [p for p in positions if p["entry_ts"] > t_cap]
            capon = sum(p["pnl"] for p in kept)
            tot["cap_days"] += 1
        ny_blk = sum(p["pnl"] for p in blocked if p["session"] == "NY")
        ldn_blk = sum(p["pnl"] for p in blocked if p["session"] == "LDN")
        ny_blk_n = sum(1 for p in blocked if p["session"] == "NY")
        ldn_blk_n = sum(1 for p in blocked if p["session"] == "LDN")
        cap_hr = t_cap.hour if t_cap is not None else None
        cap_in_ldn = t_cap is not None and t_cap.hour < SESSION_SPLIT_HOUR
        if cap_in_ldn:
            tot["cap_in_ldn"] += 1
        tot["actual"] += sum(p["pnl"] for p in positions)
        tot["capon"] += capon
        tot["ny_blk"] += ny_blk
        tot["ldn_blk"] += ldn_blk
        tot["ny_blk_n"] += ny_blk_n
        tot["ldn_blk_n"] += ldn_blk_n
        run_bal += capon
        if t_cap is not None:
            print(f"  {str(bd):<11} {'YES':>8} {str(cap_hr)+':xx':>7} ${ldn_act:>+9,.0f} ${ny_act:>+9,.0f} "
                  f"${ny_blk:>+8,.0f} {ny_blk_n:>6} ${ldn_blk:>+8,.0f} {ldn_blk_n:>7}")

    print("  " + "-" * 100)
    print(f"\n  Window total parent P&L (actual, ~uncapped):  ${tot['actual']:>+12,.0f}")
    print(f"    of which LDN session:                       ${tot['ldn_act']:>+12,.0f}")
    print(f"    of which NY session:                        ${tot['ny_act']:>+12,.0f}")
    print(f"  Cap fired on {tot['cap_days']} day(s); of those, fired DURING LDN (hr<{SESSION_SPLIT_HOUR}) on {tot['cap_in_ldn']} day(s).")
    print()
    print(f"  >>> NY P&L the cap BLOCKS:   ${tot['ny_blk']:>+12,.0f}  ({tot['ny_blk_n']} NY trades)")
    print(f"  >>> LDN P&L the cap blocks:  ${tot['ldn_blk']:>+12,.0f}  ({tot['ldn_blk_n']} LDN trades)")
    print(f"  Cap-ON total parent: ${tot['capon']:>+12,.0f}   vs actual ${tot['actual']:>+12,.0f}   "
          f"=> cap effect ${tot['capon']-tot['actual']:>+12,.0f}")
    print("=" * 112)
    verdict_ny = tot["ny_blk"]
    if verdict_ny > 0:
        print(f"  READ: the cap FORGOES ${verdict_ny:+,.0f} of NY profit. Removing the cap recovers it")
        print(f"        (but you also re-expose the ${-tot['ldn_blk']:+,.0f} of blocked-LDN losses if any).")
    else:
        print(f"  READ: the cap also blocks ${verdict_ny:+,.0f} of NY P&L (net loss-blocking) -> protective on NY.")
    print(f"  NET cap effect on total parent = ${tot['capon']-tot['actual']:+,.0f} "
          f"(>0 cap helps, <0 cap hurts).")
    print("=" * 112)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
