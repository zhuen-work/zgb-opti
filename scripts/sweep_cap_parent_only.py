"""Does the daily cap still help PARENT-ONLY (hedge off)? Sweep cap configs on the
parent-only realized stream over the live backfill and tabulate NP / maxDD / NP-DD,
plus per-week effect vs no-cap, so the keep-vs-drop call is data-driven not guessed.

Reuses backfill_with_cap.pull/run_both/curve_metrics (validated: caps-off == reality).

Run: python scripts/sweep_cap_parent_only.py --days 21
"""
from __future__ import annotations
import argparse
import sys
from collections import defaultdict
from datetime import datetime, timezone, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
from backfill_with_cap import pull, run_both, curve_metrics, BIG

CONFIGS = [
    ("OFF (no cap)",        BIG, BIG, BIG),
    ("DAY 9% only",         BIG, BIG, 9.0),
    ("DAY 4.5% only",       BIG, BIG, 4.5),
    ("SESS 6 + DAY 9",      6.0, 6.0, 9.0),
    ("SESS 4.5 + DAY 9",    4.5, 4.5, 9.0),
    ("SESS 4.5 + DAY 4.5",  4.5, 4.5, 4.5),
]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=21)
    ap.add_argument("--start", default=None, help="Fixed ISO start date (UTC); overrides --days.")
    args = ap.parse_args()
    since = (datetime.fromisoformat(args.start).replace(tzinfo=timezone.utc)
             if args.start else datetime.now(timezone.utc) - timedelta(days=args.days))
    parents, hedges, dsb, wsb, bal_now, login = pull(since)

    line = "=" * 86
    print(line)
    print(f"  DAILY-CAP SWEEP on PARENT-ONLY (hedge off)  |  acct {login}  |  {args.days}d "
          f"({since.date()} -> {datetime.now(timezone.utc).date()})")
    print(f"  window-start ${wsb:,.0f}  current ${bal_now:,.0f}")
    print(line)
    hdr = f"  {'Cap config':<20}{'NP$':>12}{'maxDD$':>12}{'maxDD%':>9}{'NP/DD$':>9}{'PF':>7}  {'vs OFF NP':>11}"
    print(hdr); print("  " + "-" * (len(hdr) - 2))

    perweek = {}
    off_np = None
    for name, l, n, d in CONFIGS:
        kp, _ = run_both(parents, hedges, dsb, wsb, l, n, d)
        m, _ = curve_metrics(kp, wsb)
        if off_np is None:
            off_np = m["np"]
        pf = f"{m['pf']:.2f}" if m['pf'] != float('inf') else "inf"
        nd = f"{m['ndd']:.2f}" if m['ndd'] != float('inf') else "inf"
        delta = m["np"] - off_np
        print(f"  {name:<20}{m['np']:>+12,.0f}{m['dd']:>12,.0f}{m['ddp']:>8.1f}%{nd:>9}{pf:>7}  "
              f"{delta:>+11,.0f}")
        wk = defaultdict(float)
        for r in kp:
            wk[r["exit_ts"].isocalendar()[:2]] += r["pnl"]
        perweek[name] = wk
    print(line)

    # per-week effect of the production cap (SESS 4.5 + DAY 9) vs OFF
    off_wk = perweek["OFF (no cap)"]
    cap_wk = perweek["SESS 4.5 + DAY 9"]
    print("  PER-WEEK: parent-only OFF vs SESS4.5+DAY9 (the production cap)")
    print(f"    {'week':<10}{'OFF NP':>12}{'capped NP':>12}{'cap effect':>12}")
    for wk in sorted(set(off_wk) | set(cap_wk)):
        a, b = off_wk[wk], cap_wk[wk]
        print(f"    {wk[0]}-W{wk[1]:<5}{a:>+12,.0f}{b:>+12,.0f}{b-a:>+12,.0f}")
    print(line)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
