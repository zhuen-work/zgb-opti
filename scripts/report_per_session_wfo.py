"""Per-session WFO report: tabulate LDN-only vs NY-only vs joint(both) top params
from the parametric WFO's oos_rank.csv outputs, and answer the decision question
"does each session have robust standalone +EV params?".

Reads (does not run) the WFO outputs. Run the three WFOs first, e.g.:
    ZGB_SPREAD_PTS_OVERRIDE=30 python scripts/sim_wfo_orb_v2_fractal_parametric.py --window-key jun06 --session both
    ZGB_SPREAD_PTS_OVERRIDE=30 python scripts/sim_wfo_orb_v2_fractal_parametric.py --window-key jun06 --session ldn
    ZGB_SPREAD_PTS_OVERRIDE=30 python scripts/sim_wfo_orb_v2_fractal_parametric.py --window-key jun06 --session ny
then:
    python scripts/report_per_session_wfo.py --window-key jun06 --spread 30

Verdict bar (per session): rank#1 must be profitable in ALL windows (prof_count == n_windows)
AND have OOS NP/DD$ > 0. Caveat printed: the sim is most optimistic on LDN (rides through
the morning spike stop-outs that hit live), so LDN's result is a best case.
"""
from __future__ import annotations
import argparse
import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from zgb_sim.wfo_helpers import (WINDOWS_MAY2, WINDOWS_MAY9, WINDOWS_MAY16,  # noqa: F401
                                 WINDOWS_MAY23, WINDOWS_MAY30, WINDOWS_JUN06)

WINDOWS_BY_KEY = {
    "may2": WINDOWS_MAY2, "may9": WINDOWS_MAY9, "may16": WINDOWS_MAY16,
    "may23": WINDOWS_MAY23, "may30": WINDOWS_MAY30, "jun06": WINDOWS_JUN06,
}
SESSIONS = ["both", "ldn", "ny"]


def _rank_path(key: str, spread: int, session: str) -> Path:
    sfx = "" if session == "both" else f"_{session}"
    return ROOT / "output" / f"wfo_orb_v2_{key}_spread{spread}{sfx}" / "oos_rank.csv"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--window-key", default="jun06", choices=list(WINDOWS_BY_KEY))
    ap.add_argument("--spread", type=int, default=30)
    ap.add_argument("--topn", type=int, default=5)
    args = ap.parse_args()
    n_windows = len(WINDOWS_BY_KEY[args.window_key])

    print("=" * 92)
    print(f"  PER-SESSION WFO REPORT  |  {args.window_key}  spread={args.spread}pt  "
          f"({n_windows} windows)")
    print("=" * 92)

    tops = {}
    for session in SESSIONS:
        p = _rank_path(args.window_key, args.spread, session)
        if not p.exists():
            print(f"\n  [{session.upper():<4}] MISSING: {p.relative_to(ROOT)}")
            print(f"         run: ZGB_SPREAD_PTS_OVERRIDE={args.spread} python "
                  f"scripts/sim_wfo_orb_v2_fractal_parametric.py "
                  f"--window-key {args.window_key} --session {session}")
            continue
        df = pd.read_csv(p).head(args.topn)
        tops[session] = df
        print(f"\n  [{session.upper():<4}]  top-{args.topn} (OOS-ranked by NP/DD$)")
        print(f"    {'rk':>2} {'R':>3} {'SL':>4} {'RR':>4} {'HTP':>4} {'prof':>5} "
              f"{'NP/DD$':>8} {'NP$':>10}")
        for _, r in df.iterrows():
            print(f"    {int(r['rank']):>2} {int(r['range_minutes']):>3} "
                  f"{int(r['fixed_sl_pts']):>4} {r['rr_ratio']:>4} {r['half_tp_ratio']:>4} "
                  f"{int(r['prof_count'])}/{n_windows:<3} {r['np_dd_ratio']:>8.0f} "
                  f"${r['total_np']:>+9,.0f}")
        r1 = df.iloc[0]
        viable = (int(r1["prof_count"]) == n_windows) and (r1["np_dd_ratio"] > 0)
        print(f"    -> rank#1 robust +EV: {'YES' if viable else 'NO'} "
              f"(prof {int(r1['prof_count'])}/{n_windows}, NP/DD$ {r1['np_dd_ratio']:.0f})")

    # session param-shape diff (the actionable signal)
    if "ldn" in tops and "ny" in tops:
        l1, n1 = tops["ldn"].iloc[0], tops["ny"].iloc[0]
        print("\n  " + "-" * 88)
        print("  SESSION PREFERENCE (rank#1):")
        for fld, lbl in (("range_minutes", "Range"), ("fixed_sl_pts", "SL"),
                         ("rr_ratio", "RR"), ("half_tp_ratio", "HTP")):
            diff = "  <-- differs" if l1[fld] != n1[fld] else ""
            print(f"    {lbl:<6} LDN={l1[fld]:<6} NY={n1[fld]:<6}{diff}")
        print("\n  CAVEAT: sim is most optimistic on LDN (rides through the morning spike")
        print("  stop-outs that hit live) — treat LDN's result as a best case / param-shape")
        print("  signal, not a live-magnitude promise. NY result is more trustworthy.")
    print("=" * 92)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
