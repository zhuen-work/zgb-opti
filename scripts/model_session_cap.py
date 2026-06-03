"""SESSION loss cap vs DAILY loss cap vs ACTUAL (parents, live, 2 weeks).

The EA trades 2 sessions. Empirical entry clustering (live, broker-labeled hour):
  LDN ~08:00-12:00, NY ~14:00-16:00, clean gap at 13:00 -> session split hour = 13.

SESSION cap (4.5% per session): LDN and NY each independently halt new parent
entries when that session's cumulative REALIZED parent loss crosses
-LOSS_PCT% of its SESSION-start balance. A capped LDN does NOT block NY — NY
starts fresh. Open positions ride to their real exit (realized-only, like the
daily cap fix). NY session-start balance = day-start + LDN session result.

DAILY cap (4.5%/day) shown for reference: one cap, blocks rest of day after fire.

Parents only (hedge interaction settled ~neutral).

Run: python scripts/model_session_cap.py --since 2026-05-18
"""
from __future__ import annotations
import argparse, sys
from collections import defaultdict
from datetime import datetime, timezone, timedelta, date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

import MetaTrader5 as mt5
from zgb_sim.mt5_accounts import init_account
from zgb_sim.tick_loader import kill_mt5_terminal

DAILY_PCT = 4.5             # daily cap threshold (held fixed for comparison)
SESSION_SPLIT_HOUR = 13      # < 13 -> LDN ; >= 13 -> NY  (broker-labeled deal hour)
PARENT_MAGICS = {1111, 2222, 3333, 4444, 5555, 6666}


def cap_block(positions, start_bal, pct):
    """Realized-cap on a set of positions: block entries after cumulative realized
    crosses -pct% of start_bal. Returns (capped_pnl, fired_bool, n_blocked)."""
    actual = sum(p["pnl"] for p in positions)
    exits = sorted(positions, key=lambda p: p["exit_ts"])
    cum = 0.0; t_fire = None
    for p in exits:
        cum += p["pnl"]
        if cum <= -pct / 100.0 * start_bal:
            t_fire = p["exit_ts"]; break
    if t_fire is None:
        return actual, False, 0
    capped = sum(p["pnl"] for p in positions if p["entry_ts"] <= t_fire)
    blocked = sum(1 for p in positions if p["entry_ts"] > t_fire)
    return capped, True, blocked


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--since", default="2026-05-18")
    ap.add_argument("--session-pct", type=float, default=4.5)
    args = ap.parse_args()
    SESSION_PCT = args.session_pct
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
            ets = datetime.fromtimestamp(ind.time_msc/1000, tz=timezone.utc) if ind else ts
            pos_by_day[ts.date()].append({
                "entry_ts": ets, "exit_ts": ts, "pnl": pnl, "entry_hour": ets.hour,
            })
    kill_mt5_terminal()
    start_bal = bal_now - total_parent
    days = sorted(pos_by_day.keys())

    print("=" * 100)
    print(f"  SESSION cap ({SESSION_PCT}%/session) vs DAILY cap ({DAILY_PCT}%/day) vs ACTUAL  "
          f"{since.date()} -> {days[-1]}")
    print(f"  session split = entry hour {SESSION_SPLIT_HOUR} (LDN<{SESSION_SPLIT_HOUR}, NY>={SESSION_SPLIT_HOUR})")
    print("=" * 100)
    print(f"  {'Day':<11} {'actual$':>9} {'daily$':>9} {'session$':>9} | {'LDN$':>8} {'ldnCap':>6} {'NY$':>8} {'nyCap':>6}")
    print("  " + "-" * 86)

    ba = bd = bs = start_bal
    ta = td = ts_ = 0.0
    series_a, series_d, series_s = [], [], []
    for day in days:
        positions = pos_by_day[day]
        actual = sum(p["pnl"] for p in positions)
        # daily cap (own balance)
        daily, _, _ = cap_block(positions, bd, DAILY_PCT)
        # session cap (own balance)
        ldn = [p for p in positions if p["entry_hour"] < SESSION_SPLIT_HOUR]
        ny  = [p for p in positions if p["entry_hour"] >= SESSION_SPLIT_HOUR]
        ldn_cap, ldn_fired, _ = cap_block(ldn, bs, SESSION_PCT)
        ny_start = bs + ldn_cap
        ny_cap, ny_fired, _ = cap_block(ny, ny_start, SESSION_PCT)
        session = ldn_cap + ny_cap

        ta += actual; td += daily; ts_ += session
        ba += actual; bd += daily; bs += session
        series_a.append(actual); series_d.append(daily); series_s.append(session)
        print(f"  {str(day):<11} ${actual:>+8,.0f} ${daily:>+8,.0f} ${session:>+8,.0f} | "
              f"${ldn_cap:>+7,.0f} {('Y' if ldn_fired else '-'):>6} ${ny_cap:>+7,.0f} {('Y' if ny_fired else '-'):>6}")

    print("  " + "-" * 86)
    print(f"  {'TOTAL':<11} ${ta:>+8,.0f} ${td:>+8,.0f} ${ts_:>+8,.0f}")
    print()
    print(f"  ACTUAL (no cap):        ${ta:>+10,.0f}")
    print(f"  DAILY cap ({DAILY_PCT}%/day):    ${td:>+10,.0f}   (vs actual {td-ta:+,.0f})")
    print(f"  SESSION cap ({SESSION_PCT}%/sess): ${ts_:>+10,.0f}   (vs actual {ts_-ta:+,.0f}; vs daily {ts_-td:+,.0f})")
    print("=" * 100)

    # ---- (b) RISK METRICS per scenario ----
    def risk(series):
        import statistics
        worst = min(series)
        # max peak-to-trough drawdown on cumulative equity (starting at start_bal)
        bal = start_bal; peak = start_bal; mdd = 0.0
        for p in series:
            bal += p
            if bal > peak: peak = bal
            if (peak - bal) > mdd: mdd = peak - bal
        std = statistics.pstdev(series) if len(series) > 1 else 0.0
        return worst, mdd, std
    print()
    print("  (b) RISK METRICS (parents, daily P&L series):")
    print(f"  {'Scenario':<16} {'total$':>10} {'worstDay$':>10} {'maxDD$':>10} {'dailyStd$':>10}")
    print("  " + "-" * 60)
    for name, ser, tot in [("ACTUAL", series_a, ta), ("DAILY cap", series_d, td),
                            ("SESSION cap", series_s, ts_)]:
        w, mdd, std = risk(ser)
        print(f"  {name:<16} ${tot:>+9,.0f} ${w:>+9,.0f} ${mdd:>9,.0f} ${std:>9,.0f}")
    print()
    print("  worstDay = single worst day; maxDD = peak-to-trough on cumulative parent equity;")
    print("  dailyStd = volatility of daily P&L. Lower maxDD/worstDay/std = smoother (less tail risk).")
    print("  Realized-only blocking (open positions ride). Parents only. MTM rejected (see model_caps_3way).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
