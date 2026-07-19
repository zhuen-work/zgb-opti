"""WFO-workflow gap audit: why doesn't live match the research?

Backtests the WORKFLOW, not the strategy: for every book we ACTUALLY deployed,
sim it over ONLY its own deployment window and compare three numbers:
  claim  = the book's full-2026-to-selection sim (what made it look good)
  wfOOS  = the book's sim on its deployment window (true out-of-sample for
           the selection process; execution-free)
  live   = actual FB-magic P&L in that window (from account deals)

Gap decomposition:
  claim vs wfOOS  -> SELECTION bias + REGIME shift (process problem)
  wfOOS vs live   -> EXECUTION gap (realizability problem)

Also: every book's sim over the whole LIVE ERA (06-08 -> now) to test the
regime hypothesis, and rotation-policy counterfactuals (hold-first vs actual).

Run: python scripts/audit_wfo_gap.py
"""
from __future__ import annotations
import re, subprocess, sys
from datetime import datetime, timezone
from pathlib import Path
import numpy as np, pandas as pd, MetaTrader5 as mt5

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from zgb_sim.fractal_breakout import sig_fb, fb_sim_bracket

SYM, COST, DEP = "XAUUSD.sc", 30, 10000.0
FB = set(range(41001, 41007))
S = ROOT / "configs/sets"

# The jul04-pure book that CRASHED was overwritten on 07-07 by the HTP regen;
# reconstructed from project_fb_v1 memory (4/6 streams no-HTP).
JUL04_PURE = [(10, 5.0, 2.0, 0.0), (12, 5.0, 4.0, 0.3), (12, 4.0, 1.5, 0.0),
              (12, 6.0, 4.0, 0.4), (8, 5.0, 2.0, 0.0), (10, 6.0, 1.5, 0.0)]

# (label, setfile|params, live_start, live_end, selection_date)
TIMELINE = [
    ("jun06",        S / "fb_v1_htp_jun06.set",        "2026-06-08", "2026-06-16", "2026-06-08"),
    ("jun13-hybrid", S / "fb_v1_htp_jun13_hybrid.set", "2026-06-16", "2026-06-22", "2026-06-13"),
    ("jun20-hybrid", S / "fb_v1_htp_jun20_hybrid.set", "2026-06-22", "2026-07-05", "2026-06-21"),
    ("jul04-PURE*",  JUL04_PURE,                       "2026-07-05", "2026-07-08", "2026-07-04"),
    ("jul04-hybrid", S / "fb_v1_htp_jul04_hybrid.set", "2026-07-08", "2026-07-13", "2026-07-07"),
    ("jul11-hybrid", S / "fb_v1_htp_jul11_hybrid_9pct.set", "2026-07-13", "2026-07-19", "2026-07-12"),
]
LIVE_ERA = ("2026-06-08", "2026-07-19")


def parse_streams(p):
    if isinstance(p, list):
        return [(N, sl, rr, htp, 1.5) for (N, sl, rr, htp) in p]
    t = Path(p).read_text(); out = []
    for i in range(1, 7):
        def f(k, cast=float):
            m = re.search(rf"_S{i}_{k}=([^\n;|]+)", t)
            return cast(m.group(1).strip())
        out.append((f("SwingN", int), f("SLATR"), f("RR"), f("HTPratio"), f("Risk")))
    return out


def sim_np(b, sigs, streams, a, z):
    """Deal-merged book NP on fixed $10k over [a, z). Returns (np, trades)."""
    mask = ((b.ts >= pd.Timestamp(a, tz="UTC")) & (b.ts < pd.Timestamp(z, tz="UTC"))).values
    if mask.sum() < 20:
        return 0.0, 0
    sub = b[mask].reset_index(drop=True)
    tot, n = 0.0, 0
    for (N, sl, rr, htp, risk) in streams:
        r = fb_sim_bracket(sub, sigs[N][mask], sl, rr, htp, risk, DEP, cost_pts=COST)
        tot += r["np"]; n += r["n"]
    return tot, n


def main():
    mt5.initialize(); mt5.symbol_select(SYM, True)
    raw = mt5.copy_rates_range(SYM, mt5.TIMEFRAME_M15, datetime(2025, 10, 1, tzinfo=timezone.utc),
                               datetime(2026, 7, 20, tzinfo=timezone.utc))
    deals = mt5.history_deals_get(datetime(2026, 6, 1, tzinfo=timezone.utc),
                                  datetime(2026, 7, 20, tzinfo=timezone.utc))
    mt5.shutdown()
    try: subprocess.run(["taskkill", "/F", "/IM", "terminal64.exe"], capture_output=True)
    except Exception: pass
    b = pd.DataFrame(raw); b["ts"] = pd.to_datetime(b["time"], unit="s", utc=True)
    b = b.sort_values("ts").reset_index(drop=True)
    ld = [(datetime.fromtimestamp(d.time, tz=timezone.utc), d.profit + d.commission + d.swap)
          for d in deals if d.magic in FB and d.entry == 1]
    books = {nm: parse_streams(p) for nm, p, *_ in TIMELINE}
    Ns = {N for st in books.values() for (N, *_r) in st}
    sigs = {N: sig_fb(b.high.values, b.low.values, b.close.values, N) for N in Ns}
    print(f"[BOOT] bars={len(b)} -> {b.ts.max()}  live FB deals={len(ld)}", flush=True)

    def live_np(a, z):
        a, z = pd.Timestamp(a, tz="UTC"), pd.Timestamp(z, tz="UTC")
        sub = [p for t, p in ld if a <= pd.Timestamp(t) < z]
        return sum(sub), len(sub)

    print("\n===== PER-DEPLOYMENT: claim vs workflow-OOS vs live  (all % on $10k / window-start bal) =====")
    print(f"  {'book':<14}{'window':<22}{'claim%':>8}{'wfOOS%':>8}{'live%':>8}{'wfOOS$10k':>10}{'live$':>10}{'trd s/l':>9}")
    tot_oos = tot_live_pct = 0.0
    bal = None
    # live balance path: start from first known balance anchor
    BAL0 = 34741.0   # approx 06-08 live balance (reconciled path anchor; % uses per-window start)
    bal_path = {}
    cur = BAL0
    for nm, p, a, z, seld in TIMELINE:
        ln, _ = live_np(a, z)
        bal_path[nm] = cur
        cur += ln
    for nm, p, a, z, seld in TIMELINE:
        st = books[nm]
        claim, _ = sim_np(b, sigs, st, "2026-01-01", seld)
        oos, n_s = sim_np(b, sigs, st, a, z)
        ln, n_l = live_np(a, z)
        lpct = ln / bal_path[nm] * 100
        print(f"  {nm:<14}{a[5:]}->{z[5:]:<12}{claim/DEP*100:>+7.0f}%{oos/DEP*100:>+7.1f}%{lpct:>+7.1f}%"
              f"{oos:>+10.0f}{ln:>+10.0f}{n_s:>5}/{n_l:<3}")
        tot_oos += oos / DEP * 100; tot_live_pct += lpct
    print(f"  {'TOTAL (sum of window %)':<36}{'':>8}{tot_oos:>+7.1f}%{tot_live_pct:>+7.1f}%")
    print(f"  live balance path: ${BAL0:,.0f} -> ${cur:,.0f}  ({(cur/BAL0-1)*100:+.1f}%)")

    print("\n===== REGIME TEST: every book simmed over the WHOLE live era "
          f"({LIVE_ERA[0]} -> {LIVE_ERA[1]}) vs Jan-May =====")
    print(f"  {'book':<14}{'JanMay%':>9}{'liveEra%':>9}")
    for nm, *_ in TIMELINE:
        st = books[nm]
        jm, _ = sim_np(b, sigs, st, "2026-01-01", "2026-06-01")
        le, _ = sim_np(b, sigs, st, *LIVE_ERA)
        print(f"  {nm:<14}{jm/DEP*100:>+8.0f}%{le/DEP*100:>+8.1f}%")

    print("\n===== ROTATION-POLICY COUNTERFACTUALS (sim, sum of window NP% on $10k) =====")
    policies = {
        "ACTUAL sequence": [(nm, nm) for nm, *_ in TIMELINE],
        "hold jun06 book": [("jun06", nm) for nm, *_ in TIMELINE],
        "hold jun13-hybrid": [("jun13-hybrid", nm) for nm, *_ in TIMELINE],
        "hold jun20-hybrid": [("jun20-hybrid", nm) for nm, *_ in TIMELINE],
        "hold jul11-hybrid": [("jul11-hybrid", nm) for nm, *_ in TIMELINE],
    }
    win = {nm: (a, z) for nm, _p, a, z, _s in TIMELINE}
    for pol, seq in policies.items():
        tot = 0.0
        for use_book, w in seq:
            a, z = win[w]
            o, _ = sim_np(b, sigs, books[use_book], a, z)
            tot += o / DEP * 100
        print(f"  {pol:<20}{tot:>+8.1f}%")
    return 0


if __name__ == "__main__":
    sys.exit(main())
