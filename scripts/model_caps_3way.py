"""3-way daily-cap comparison on live data: ACTUAL vs REALIZED-cap vs MTM-cap.

Parents only (the cap acts on parents; hedge interaction settled ~neutral).
For each broker day, all three share the same actual parent fills; they differ
in how/when the cap intervenes:

  ACTUAL      : no cap. Every parent rides to its real exit.
  REALIZED cap: when cumulative REALIZED (closed) parent P&L crosses -LOSS_PCT%
                of day-start balance at time T, BLOCK parents that ENTER after T
                (open ones ride to their real exit). [matches v8 EA fixed]
  MTM cap     : when aggregate UNREALIZED (floating, worst-case via M1 high/low)
                P&L of open parents crosses -LOSS_PCT% at bar T, CLOSE all open
                parents at that bar's adverse extreme AND block later entries.

MTM uses M1 bar adverse extremes (short -> bar high, long -> bar low) for both
trigger detection and the close fill — a conservative (pessimistic) MTM result,
so it understates the MTM benefit / overstates its whipsaw cost. Honest lower bound.

Run: python scripts/model_caps_3way.py --since 2026-05-18
"""
from __future__ import annotations
import argparse, sys
from collections import defaultdict
from datetime import datetime, timezone, timedelta, date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "scripts"))

import pandas as pd
import MetaTrader5 as mt5
from zgb_sim.mt5_accounts import init_account
from zgb_sim.tick_loader import kill_mt5_terminal
from sim_orb_oos_today import fetch_window, fetch_meta

LOSS_PCT = 4.5
PARENT_MAGICS = {1111, 2222, 3333, 4444, 5555, 6666}
CONTRACT = 100.0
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
            entry_ts = datetime.fromtimestamp(ind.time_msc/1000, tz=timezone.utc) if ind else ts
            dirsign = (1.0 if int(ind.type) == mt5.DEAL_TYPE_BUY else -1.0) if ind else -1.0
            pos_by_day[broker_day(ts)].append({
                "entry_ts": entry_ts, "exit_ts": ts, "pnl": pnl,
                "entry_price": float(ind.price) if ind else 0.0,
                "dirsign": dirsign, "lots": float(ind.volume) if ind else float(d.volume),
            })
    kill_mt5_terminal()
    start_bal = bal_now - total_parent

    # M1 bars for the whole window (live).
    sym, _ = fetch_meta(None, account="live")
    sym, ticks, m1, m5 = fetch_window(sym, since, datetime.now(timezone.utc), 0, account="live")
    m1 = m1.sort_values("ts").reset_index(drop=True)
    m1_ts = m1["ts"].dt.tz_convert("UTC")

    days = sorted(pos_by_day.keys())
    print("=" * 96)
    print(f"  3-WAY CAP MODEL (parents)  {since.date()} -> {days[-1]}   cap={LOSS_PCT}% day-start")
    print("=" * 96)
    print(f"  {'BrokerDay':<11} {'actual$':>10} {'realized$':>10} {'MTM$':>10}  {'MTM note':<24}")
    print("  " + "-" * 80)

    bal_a = bal_r = bal_m = start_bal
    tot_a = tot_r = tot_m = 0.0
    for bd in days:
        positions = pos_by_day[bd]
        actual = sum(p["pnl"] for p in positions)

        # ---- REALIZED cap (own balance) ----
        ds_r = bal_r
        exits = sorted(positions, key=lambda p: p["exit_ts"])
        cum = 0.0; t_real = None
        for p in exits:
            cum += p["pnl"]
            if cum <= -LOSS_PCT/100.0 * ds_r:
                t_real = p["exit_ts"]; break
        realized = actual if t_real is None else sum(p["pnl"] for p in positions if p["entry_ts"] <= t_real)

        # ---- MTM cap (own balance) ----
        ds_m = bal_m
        # day bars
        day_lo = datetime.combine(bd - timedelta(days=0), datetime.min.time(), tzinfo=timezone.utc) - timedelta(hours=BROKER_OFFSET_H)
        day_hi = day_lo + timedelta(days=1)
        mask = (m1_ts >= day_lo) & (m1_ts < day_hi)
        bars = m1[mask.values]
        t_mtm = None; mtm_note = "no fire"
        for _, b in bars.iterrows():
            bt = b["ts"].tz_convert("UTC") if hasattr(b["ts"], "tz_convert") else pd.Timestamp(b["ts"], tz="UTC")
            agg = 0.0
            for p in positions:
                if p["entry_ts"] <= bt < p["exit_ts"]:
                    adv = b["high"] if p["dirsign"] < 0 else b["low"]
                    agg += p["dirsign"] * (adv - p["entry_price"]) * p["lots"] * CONTRACT
            if agg <= -LOSS_PCT/100.0 * ds_m:
                t_mtm = bt
                break
        if t_mtm is None:
            mtm = actual
        else:
            brow = bars[(bars["ts"].dt.tz_convert("UTC") == t_mtm)].iloc[0]
            mtm = 0.0
            for p in positions:
                if p["exit_ts"] <= t_mtm:
                    mtm += p["pnl"]                       # closed before fire: actual
                elif p["entry_ts"] <= t_mtm < p["exit_ts"]:
                    adv = brow["high"] if p["dirsign"] < 0 else brow["low"]
                    mtm += p["dirsign"] * (adv - p["entry_price"]) * p["lots"] * CONTRACT  # closed at fire
                # entered after fire: blocked (0)
            mtm_note = f"fire {t_mtm.strftime('%H:%M')} UTC"

        tot_a += actual; tot_r += realized; tot_m += mtm
        bal_a += actual; bal_r += realized; bal_m += mtm
        print(f"  {str(bd):<11} ${actual:>+9,.0f} ${realized:>+9,.0f} ${mtm:>+9,.0f}  {mtm_note:<24}")

    print("  " + "-" * 80)
    print(f"  {'TOTAL':<11} ${tot_a:>+9,.0f} ${tot_r:>+9,.0f} ${tot_m:>+9,.0f}")
    print()
    print(f"  ACTUAL (no cap):        ${tot_a:>+10,.0f}")
    print(f"  REALIZED cap (block):   ${tot_r:>+10,.0f}   (vs actual {tot_r-tot_a:+,.0f})")
    print(f"  MTM cap (close@floating):${tot_m:>+10,.0f}   (vs actual {tot_m-tot_a:+,.0f}; vs realized {tot_m-tot_r:+,.0f})")
    print("=" * 96)
    print("  MTM uses M1 adverse extremes (conservative fill) -> understates MTM benefit. Parents only.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
