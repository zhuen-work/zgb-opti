"""Cap-threshold WFO on LIVE parent deals: find the best HYBRID per-session cap.

Hybrid cap = each session (LDN, NY) has its own -session_pct% realized cap that
resets at session start, PLUS a whole-day -day_pct% outer backstop. We sweep
(session_pct x day_pct) and rank by NP/maxDD (risk-adjusted), with sub-window
robustness so we don't overfit the ~13 cap-fire days.

WHY live deals (not the sim): the sim rides through the spike stop-outs the cap
exists to catch, so the cap barely fires in it. Only the real parent deals carry
the events the cap acts on.

Per broker day we EVENT-DRIVE the cap (entries decided against current locks;
exits update realized P&L + trip locks) so the session<->day cap interaction is
exact (blocked trades don't contribute realized, so don't trip later caps).

A trade is KEPT iff, at its ENTRY time, neither its session nor the day is locked.
Open positions ride (realized-only); this models parent-entry-blocking, matching
the live EA. Session of a trade = LDN if entry hour < SPLIT else NY (the two live
entry clusters are cleanly separated by a gap at hour 13).

Run: python scripts/model_session_cap_wfo.py --since 2026-04-15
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

PARENT_MAGICS = {1111, 2222, 3333, 4444, 5555, 6666}
SPLIT_HOUR = 13          # entry hour < 13 => LDN session, else NY
BROKER_OFFSET_H = 3
BIG = 999.0              # "cap off" sentinel

SESSION_GRID = [3.0, 3.5, 4.0, 4.5, 5.0, 5.5, 6.0]
DAY_GRID = [5.0, 6.0, 7.0, 8.0, 9.0]


def broker_day(ts):
    return (ts + timedelta(hours=BROKER_OFFSET_H)).date()


def pull_positions(since):
    init_account("live")
    bal_now = mt5.account_info().balance
    deals = list(mt5.history_deals_get(since - timedelta(hours=6),
                                       datetime.now(timezone.utc) + timedelta(hours=6)) or [])
    kill_mt5_terminal()

    # REAL balance trajectory from ALL deals (parents + hedges + balance ops):
    #   balance at time T = bal_now - sum(effects of deals with time > T).
    # day_start_bal[bd] = real account balance at the start of broker day bd.
    all_effects = []  # (ts, effect)
    for d in deals:
        ts = datetime.fromtimestamp(d.time, tz=timezone.utc)
        if ts < since:
            continue
        all_effects.append((ts, float(d.profit) + float(d.commission) + float(d.swap)))
    all_effects.sort(key=lambda x: x[0])
    total_window = sum(e for _, e in all_effects)
    window_start_bal = bal_now - total_window
    # cumulative-from-start gives balance just BEFORE each deal; snapshot per broker day
    day_start_bal = {}
    run = window_start_bal
    for ts, eff in all_effects:
        bd = broker_day(ts)
        if bd not in day_start_bal:
            day_start_bal[bd] = run  # balance entering this broker day
        run += eff

    # PARENT positions for the cap model
    ins = {}
    by_day = defaultdict(list)
    for d in deals:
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
            ets = datetime.fromtimestamp(ind.time_msc / 1000, tz=timezone.utc) if ind else ts
            by_day[broker_day(ts)].append({
                "entry_ts": ets, "exit_ts": ts, "pnl": pnl,
                "session": "LDN" if ets.hour < SPLIT_HOUR else "NY",
            })
    return by_day, day_start_bal, window_start_bal


def simulate_day(positions, day_start_bal, ldn_pct, ny_pct, day_pct):
    """Event-driven cap for one broker day with PER-SESSION thresholds (ldn_pct,
    ny_pct) + a whole-day outer (day_pct). Returns list of kept {exit_ts,pnl}."""
    events = []
    for i, p in enumerate(positions):
        events.append((p["entry_ts"], 0, i))  # entry
        events.append((p["exit_ts"], 1, i))   # exit
    events.sort(key=lambda e: (e[0], e[1]))
    ldn_real = ny_real = day_real = 0.0
    ldn_lock = ny_lock = day_lock = False
    ny_start_bal = None
    kept = [False] * len(positions)
    for ts, etype, i in events:
        p = positions[i]
        sess = p["session"]
        if etype == 0:  # entry decision
            if sess == "NY" and ny_start_bal is None:
                ny_start_bal = day_start_bal + day_real
            sess_lock = ldn_lock if sess == "LDN" else ny_lock
            kept[i] = not (sess_lock or day_lock)
        else:  # exit -> realized + lock updates (kept trades only)
            if not kept[i]:
                continue
            day_real += p["pnl"]
            if sess == "LDN":
                ldn_real += p["pnl"]
                if not ldn_lock and ldn_real <= -ldn_pct / 100.0 * day_start_bal:
                    ldn_lock = True
            else:
                ny_real += p["pnl"]
                nysb = ny_start_bal if ny_start_bal is not None else day_start_bal
                if not ny_lock and ny_real <= -ny_pct / 100.0 * nysb:
                    ny_lock = True
            if not day_lock and day_real <= -day_pct / 100.0 * day_start_bal:
                day_lock = True
    return [{"exit_ts": positions[i]["exit_ts"], "pnl": positions[i]["pnl"]}
            for i in range(len(positions)) if kept[i]]


def run_config(days, pos_by_day, day_start_bal, window_start_bal, ldn_pct, ny_pct, day_pct):
    # Threshold uses REAL day-start balance (from all deals); equity curve for maxDD
    # is the counterfactual cap-ON balance anchored at the window-start real balance.
    run_bal = window_start_bal
    eq = []
    np_ = 0.0
    worst_day = 0.0
    for bd in days:
        dsb = day_start_bal.get(bd, run_bal)
        kept = simulate_day(pos_by_day[bd], dsb, ldn_pct, ny_pct, day_pct)
        day_np = sum(k["pnl"] for k in kept)
        worst_day = min(worst_day, day_np)
        for k in sorted(kept, key=lambda x: x["exit_ts"]):
            run_bal += k["pnl"]
            np_ += k["pnl"]
            eq.append(run_bal)
    peak = window_start_bal
    maxdd = 0.0
    for b in eq:
        peak = max(peak, b)
        maxdd = max(maxdd, peak - b)
    ndd = np_ / maxdd if maxdd > 0 else float("inf")
    return {"np": np_, "maxdd": maxdd, "ndd": ndd, "worst_day": worst_day}


def fmt(r):
    return (f"NP ${r['np']:>+9,.0f}  maxDD ${r['maxdd']:>8,.0f}  NP/maxDD {r['ndd']:>6.2f}  "
            f"worstDay ${r['worst_day']:>+9,.0f}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--since", default="2026-04-15")
    args = ap.parse_args()
    since = datetime.fromisoformat(args.since).replace(tzinfo=timezone.utc)
    pos_by_day, day_start_bal, window_start_bal = pull_positions(since)
    days = sorted(pos_by_day)
    if not days:
        print("No parent deals found in window."); return 1
    ntr = sum(len(v) for v in pos_by_day.values())

    def cfg(wdays, ldn, ny, day):
        return run_config(wdays, pos_by_day, day_start_bal, window_start_bal, ldn, ny, day)

    half = len(days) // 2
    windows = {"FULL": days, "W1(early)": days[:half], "W2(late)": days[half:]}

    print("=" * 104)
    print(f"  CAP-THRESHOLD WFO (live parent deals)  {days[0]} -> {days[-1]}  "
          f"({len(days)} trading days, {ntr} trades)")
    print(f"  window_start_bal=${window_start_bal:,.0f}  day-start bal range "
          f"${min(day_start_bal.values()):,.0f}..${max(day_start_bal.values()):,.0f} (REAL, from all deals)")
    print(f"  objective: NP/maxDD (risk-adjusted)   session split: entry hour < {SPLIT_HOUR}")
    print("=" * 104)

    # (ldn_pct, ny_pct, day_pct)
    print("\n  CONFIGS (full window) — symmetric + ASYMMETRIC (LDN-targeted):")
    base = {
        "no cap":                       cfg(days, BIG, BIG, BIG),
        "daily-only 4.5% (current)":    cfg(days, BIG, BIG, 4.5),
        "sym hybrid 4.5 / day7":        cfg(days, 4.5, 4.5, 7.0),
        "sym hybrid 4.5 / day9":        cfg(days, 4.5, 4.5, 9.0),
        "ASYM: LDN-only 4.5 (NY free)": cfg(days, 4.5, BIG, BIG),
        "ASYM: LDN-only 3.0 (NY free)": cfg(days, 3.0, BIG, BIG),
        "ASYM: LDN3 / NY free / day9":  cfg(days, 3.0, BIG, 9.0),
        "ASYM: LDN3 / NY6 / day9":      cfg(days, 3.0, 6.0, 9.0),
    }
    for k, r in base.items():
        print(f"    {k:<30} {fmt(r)}")

    print(f"\n  SYM HYBRID GRID (full window) — session_pct x day_pct, day>session, ranked by NP/maxDD:")
    rows = []
    for s in SESSION_GRID:
        for d in DAY_GRID:
            if d <= s:
                continue
            rows.append((s, d, cfg(days, s, s, d)))
    rows.sort(key=lambda x: x[2]["ndd"], reverse=True)
    print(f"    {'sess%':>6} {'day%':>5}   {'NP$':>10} {'maxDD$':>9} {'NP/maxDD':>9} {'worstDay$':>11}")
    for s, d, r in rows[:12]:
        print(f"    {s:>6.1f} {d:>5.1f}   ${r['np']:>+9,.0f} ${r['maxdd']:>8,.0f} "
              f"{r['ndd']:>9.2f} ${r['worst_day']:>+10,.0f}")

    print(f"\n  ROBUSTNESS — NP/maxDD across sub-windows (W1 early / W2 late):")
    print(f"    {'config':<28} {'FULL':>8} {'W1':>8} {'W2':>8}")
    robust = [
        ("daily-only 4.5%", BIG, BIG, 4.5),
        ("sym 4.5/day9", 4.5, 4.5, 9.0),
        ("ASYM LDN4.5 NYfree", 4.5, BIG, BIG),
        ("ASYM LDN3 NYfree day9", 3.0, BIG, 9.0),
        ("ASYM LDN3 NY6 day9", 3.0, 6.0, 9.0),
    ]
    for name, ldn, ny, day in robust:
        vals = {wn: cfg(wd, ldn, ny, day)["ndd"] for wn, wd in windows.items()}
        print(f"    {name:<28} {vals['FULL']:>8.2f} {vals['W1(early)']:>8.2f} {vals['W2(late)']:>8.2f}")
    print("=" * 104)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
