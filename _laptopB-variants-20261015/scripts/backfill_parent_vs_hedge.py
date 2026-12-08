"""Decisive parent-only vs parent+hedge comparison on REAL live deals (no sim).

Pulls live-account closing deals over a window, partitions into parent (magics
1111-6666) and hedge (reverse, 8xxx / older v7 scheme), then builds two realized
equity curves over the SAME timeline:
  - PARENT ONLY  = cumulative parent P&L (what the account would have done with no hedges)
  - PARENT+HEDGE = cumulative all-EA P&L (what actually happened)

Reports NP, max drawdown ($ and %), PF, win rate, and per-ISO-week breakdown, then a
verdict. Decisive metric = NP/maxDD$ (risk-adjusted), with per-week robustness so the
call isn't driven by one outlier day. Realized-deal DD (the same basis the cap uses).

Run: python scripts/backfill_parent_vs_hedge.py --days 21
"""
from __future__ import annotations
import argparse
import sys
from collections import defaultdict
from datetime import datetime, timezone, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

import MetaTrader5 as mt5
from zgb_sim.mt5_accounts import init_account
from zgb_sim.tick_loader import kill_mt5_terminal

PARENT_MAGICS = {1111, 2222, 3333, 4444, 5555, 6666}
# STOP-ext hedge (v6+, since 2026-05-24) uses 8111-8666; older v7 reverse used
# 8111/9222/10333/11444/12555/13666. Include both so nothing is dropped.
HEDGE_MAGICS = {8111, 8222, 8333, 8444, 8555, 8666,
                9222, 10333, 11444, 12555, 13666}


def _pnl(d):
    return d.profit + d.commission + d.swap


def _maxdd(equity):
    """Max peak-to-trough on an equity list. Returns (dd_abs, dd_pct_of_peak)."""
    peak = equity[0]
    dd_abs = 0.0
    dd_pct = 0.0
    for e in equity:
        if e > peak:
            peak = e
        drop = peak - e
        if drop > dd_abs:
            dd_abs = drop
        if peak > 0 and drop / peak > dd_pct:
            dd_pct = drop / peak
    return dd_abs, dd_pct * 100.0


def _curve_metrics(deals, start_bal):
    """deals: time-ordered list of (ts, pnl). Returns metrics dict + equity curve."""
    eq = [start_bal]
    running = start_bal
    gross_win = gross_loss = 0.0
    wins = losses = 0
    for _, p in deals:
        running += p
        eq.append(running)
        if p > 0:
            gross_win += p; wins += 1
        elif p < 0:
            gross_loss += -p; losses += 1
    np_ = running - start_bal
    dd_abs, dd_pct = _maxdd(eq)
    pf = gross_win / gross_loss if gross_loss > 0 else float("inf")
    return {
        "np": np_, "dd_abs": dd_abs, "dd_pct": dd_pct,
        "pf": pf, "wins": wins, "losses": losses, "n": wins + losses,
        "np_dd": np_ / dd_abs if dd_abs > 0 else float("inf"),
    }, eq


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=21)
    ap.add_argument("--start", default=None, help="Fixed ISO start date (UTC); overrides --days.")
    args = ap.parse_args()

    init_account("live")
    ai = mt5.account_info()
    cur_bal = ai.balance
    now = datetime.now(timezone.utc)
    frm = (datetime.fromisoformat(args.start).replace(tzinfo=timezone.utc)
           if args.start else now - timedelta(days=args.days))
    deals = mt5.history_deals_get(frm, now + timedelta(hours=1))
    kill_mt5_terminal()
    if deals is None:
        print("No deals returned"); return 1

    # classify; only closing deals carry P&L but we sum profit+comm+swap over ALL deals
    parent, hedge, other_mag = [], [], defaultdict(float)
    bal_ops = 0.0
    for d in deals:
        p = _pnl(d)
        if d.magic in PARENT_MAGICS:
            parent.append((d.time, p))
        elif d.magic in HEDGE_MAGICS:
            hedge.append((d.time, p))
        elif d.type == mt5.DEAL_TYPE_BALANCE:
            bal_ops += p
        elif d.magic != 0 or p != 0:
            other_mag[d.magic] += p

    if other_mag:
        print("!! UNCLASSIFIED magics (NOT counted) — investigate before trusting:")
        for m, v in sorted(other_mag.items()):
            print(f"     magic={m}  pnl=${v:+,.2f}")

    parent.sort(); hedge.sort()
    alld = sorted(parent + hedge)

    np_parent = sum(p for _, p in parent)
    np_hedge = sum(p for _, p in hedge)
    np_all = np_parent + np_hedge
    other_total = sum(other_mag.values())
    # TRUE window-start balance must subtract ALL account P&L (incl. other strategies
    # the account ran in parallel), else the equity anchor (and maxDD%) is wrong.
    start_bal = cur_bal - np_all - other_total - bal_ops

    recon = start_bal + np_all + other_total + bal_ops
    gap = cur_bal - recon
    if abs(other_total) > 1:
        print(f"  NOTE: ${other_total:+,.0f} of NON-DT818 P&L in window (other strategies, "
              f"excluded from the parent/hedge curves; included in the balance anchor).")

    pm, eq_p = _curve_metrics(parent, start_bal)
    phm, eq_ph = _curve_metrics(alld, start_bal)

    days_span = (now - frm).days
    line = "=" * 78
    print(line)
    print(f"  PARENT-ONLY vs PARENT+HEDGE  |  live acct {ai.login}  |  {days_span}d "
          f"({frm.date()} -> {now.date()})")
    print(line)
    print(f"  Window-start balance: ${start_bal:,.2f}   Current: ${cur_bal:,.2f}   "
          f"balance-ops: ${bal_ops:+,.2f}")
    print(f"  Reconcile gap (must be ~$0): ${gap:+,.2f}  "
          f"{'OK' if abs(gap) < 1 else '!! MISMATCH — HALT'}")
    print(f"  Parent deals: {len(parent)}   Hedge deals: {len(hedge)}")
    print()
    hdr = f"  {'Variant':<16}{'NP$':>12}{'maxDD$':>12}{'maxDD%':>9}{'NP/DD$':>9}{'PF':>7}{'W/L':>10}"
    print(hdr); print("  " + "-" * (len(hdr) - 2))
    for name, m in (("PARENT ONLY", pm), ("PARENT+HEDGE", phm)):
        pf = f"{m['pf']:.2f}" if m['pf'] != float('inf') else "inf"
        nd = f"{m['np_dd']:.2f}" if m['np_dd'] != float('inf') else "inf"
        wl = f"{m['wins']}/{m['losses']}"
        print(f"  {name:<16}{m['np']:>+12,.0f}{m['dd_abs']:>12,.0f}{m['dd_pct']:>8.1f}%"
              f"{nd:>9}{pf:>7}{wl:>10}")
    print()
    print(f"  Hedge marginal: NP ${np_hedge:+,.0f}  "
          f"({np_hedge/abs(np_parent)*100:+.0f}% of |parent NP|)  "
          f"DD$ {phm['dd_abs']-pm['dd_abs']:+,.0f}  DD% {phm['dd_pct']-pm['dd_pct']:+.1f}pp")
    print()

    # ---- per-ISO-week robustness ----
    print("  PER-WEEK (ISO):  parent-only NP  |  with-hedge NP  |  hedge delta  | winner")
    wk_p = defaultdict(float); wk_h = defaultdict(float)
    for ts, p in parent:
        wk_p[datetime.fromtimestamp(ts, tz=timezone.utc).isocalendar()[:2]] += p
    for ts, p in hedge:
        wk_h[datetime.fromtimestamp(ts, tz=timezone.utc).isocalendar()[:2]] += p
    weeks = sorted(set(wk_p) | set(wk_h))
    p_wins = ph_wins = 0
    for wk in weeks:
        ponly = wk_p[wk]
        phedge = wk_p[wk] + wk_h[wk]
        delta = wk_h[wk]
        winner = "HEDGE" if phedge > ponly else ("PARENT" if ponly > phedge else "tie")
        if phedge > ponly: ph_wins += 1
        elif ponly > phedge: p_wins += 1
        print(f"    {wk[0]}-W{wk[1]:<2}  parent ${ponly:>+9,.0f}  |  +hedge ${phedge:>+9,.0f}  "
              f"|  d ${delta:>+8,.0f}  | {winner}")
    print(f"    -> weeks won: PARENT-only {p_wins}  /  WITH-HEDGE {ph_wins}  (of {len(weeks)})")
    print(line)

    # ---- decisive verdict ----
    print("  VERDICT:")
    p_dominates = pm['np'] >= phm['np'] and pm['dd_abs'] <= phm['dd_abs']
    ph_dominates = phm['np'] >= pm['np'] and phm['dd_abs'] <= pm['dd_abs']
    if p_dominates and not ph_dominates:
        print("    PARENT-ONLY dominates (>= NP AND <= DD). Hedge is net-negative this window.")
    elif ph_dominates and not p_dominates:
        print("    PARENT+HEDGE dominates (>= NP AND <= DD). Keep the hedge.")
    else:
        better = "PARENT-ONLY" if pm['np_dd'] > phm['np_dd'] else "PARENT+HEDGE"
        print(f"    No strict dominance. Higher risk-adjusted (NP/DD$): {better} "
              f"({pm['np_dd']:.2f} vs {phm['np_dd']:.2f}).")
        print(f"    Per-week tilt: parent {p_wins} / hedge {ph_wins}.")
    print(line)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
