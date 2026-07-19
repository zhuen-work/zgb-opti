"""Compare two FB setfile books (deal-merged portfolio) over the same windows.

Used at each weekly reopt to decide jun13 (candidate) vs jun06 (deployed). Parses
each setfile's 6 streams, runs fb_sim_bracket per stream at its _Risk, deal-merges
into one equity curve, and reports NP / DD% / DD$ / PF / trades + the live haircut
(NP x 0.94). M15 XAUUSD.sc bars pulled straight from MT5 (no cache).

Run: python scripts/sim_fb_reopt_compare.py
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
HAIRCUT = 0.94
BOOKS = {
    "jul04 hybrid (deployed)": ROOT / "configs/sets/fb_v1_htp_jul04_hybrid.set",
    "jul11 hybrid": ROOT / "configs/sets/fb_v1_htp_jul11_hybrid_9pct.set",
    "jul11 pure": ROOT / "configs/sets/fb_v1_htp_jul11.set",
}
WINDOWS = [
    ("full-2026",  "2026-01-01", "2026-07-11"),
    ("apr-jul11 (tester window)", "2026-04-01", "2026-07-11"),
    ("last-4wk",   "2026-06-13", "2026-07-11"),
    ("live-wk (crash+recovery)", "2026-07-04", "2026-07-11"),
]


def parse_streams(p: Path):
    t = p.read_text()
    out = []
    for i in range(1, 7):
        def f(k, cast=float):
            m = re.search(rf"_S{i}_{k}=([^\n;|]+)", t)
            return cast(m.group(1).strip())
        out.append((f("SwingN", int), f("SLATR"), f("RR"), f("HTPratio"), f("Risk")))
    return out


def run_book(b, sigs, streams, a, z):
    mask = ((b.ts >= pd.Timestamp(a, tz="UTC")) & (b.ts < pd.Timestamp(z, tz="UTC"))).values
    sub = b[mask].reset_index(drop=True)
    if len(sub) < 20:
        return None
    curves, deals = [], []
    for (N, SL, RR, HTP, risk) in streams:
        r = fb_sim_bracket(sub, sigs[N][mask], SL, RR, HTP, risk, DEP, cost_pts=COST)
        eq = pd.Series(np.array(r["equity"]) - DEP, index=pd.to_datetime(r["equity_ts"], utc=True))
        curves.append(eq)
        deals += list(r.get("deals", []))
    idx = sorted(set().union(*[c.index for c in curves]))
    port = sum(c.reindex(idx).ffill().fillna(0.0) for c in curves) + DEP
    npv = float(port.iloc[-1] - DEP)
    pk = port.cummax(); dd_pct = float(((pk - port) / pk).max() * 100)
    dd_abs = float((pk - port).max())
    g = sum(p for _, p in deals if p > 0); ls = -sum(p for _, p in deals if p < 0)
    pf = g / ls if ls > 0 else float("inf")
    return dict(np=npv, dd_pct=dd_pct, dd_abs=dd_abs,
                ndd=npv / dd_abs if dd_abs > 0 else 0.0, pf=pf, trades=len(deals))


def main():
    mt5.initialize(); mt5.symbol_select(SYM, True)
    raw = mt5.copy_rates_range(SYM, mt5.TIMEFRAME_M15, datetime(2025, 10, 1, tzinfo=timezone.utc),
                               datetime(2026, 7, 12, tzinfo=timezone.utc))
    mt5.shutdown()
    try: subprocess.run(['taskkill', '/F', '/IM', 'terminal64.exe'], capture_output=True)
    except Exception: pass
    b = pd.DataFrame(raw); b["ts"] = pd.to_datetime(b["time"], unit="s", utc=True)
    b = b.sort_values("ts").reset_index(drop=True)
    books = {nm: parse_streams(p) for nm, p in BOOKS.items()}
    needed = {s[0] for streams in books.values() for s in streams}
    sigs = {N: sig_fb(b.high.values, b.low.values, b.close.values, N) for N in needed}
    print(f"[BOOT] reopt compare  bars={len(b)}  books={list(books)}\n")

    results = {}
    for wnm, a, z in WINDOWS:
        print(f"===== {wnm}  ({a} -> {z}) @ 9% (1.5%/stream) =====")
        print(f"  {'book':<20}{'NP$':>9}{'NP%':>7}{'DD%':>7}{'DD$':>9}{'NDD':>6}{'PF':>6}{'trd':>6}{'NP_hc':>9}")
        for nm, streams in books.items():
            r = run_book(b, sigs, streams, a, z)
            if r is None:
                print(f"  {nm:<20}  (insufficient bars in window)")
                continue
            results[(wnm, nm)] = r
            print(f"  {nm:<20}{r['np']:>+9.0f}{r['np']/DEP*100:>+6.0f}%{r['dd_pct']:>6.1f}%"
                  f"{r['dd_abs']:>9.0f}{r['ndd']:>6.2f}{r['pf']:>6.2f}{r['trades']:>6}"
                  f"{r['np']*HAIRCUT:>+9.0f}")
        print()

    # ---- ROTATION GATE (policy 2026-07-19, from the WFO gap audit) ----
    # The gap audit (scripts/audit_wfo_gap.py) showed the ACTUAL weekly-rotation
    # sequence lost -4.5% wfOOS while HOLDING any deployed book made +17..+30%:
    # week-scale rank mean-reverts, so calendar rotation churns value away.
    # New default = HOLD. Rotate ONLY if ALL THREE gates pass:
    #   G1 the live weekly red trigger was breached (regime/book genuinely off), and
    #   G2 the candidate beats the DEPLOYED book on the HELD-OUT week — a week
    #      EXCLUDED from the candidate's WFO selection windows (roll the WFO's
    #      last OOS window back one week so the final week stays untouched), and
    #   G3 the candidate wins the MT5 tester (existing standard).
    gate_w = [w for w in WINDOWS if "GATE" in w[0].upper() or "live-wk" in w[0]]
    if gate_w:
        wnm = gate_w[0][0]
        dep = next((nm for nm in books if "deploy" in nm), list(books)[0])
        print(f"===== ROTATION GATE (held-out week = '{wnm}'; deployed = '{dep}') =====")
        print("  Default = HOLD (audit 2026-07-19: calendar rotation churned -21..-35pp vs holding).")
        rd = results.get((wnm, dep))
        for nm in books:
            if nm == dep: continue
            rc = results.get((wnm, nm))
            if rd is None or rc is None: continue
            beats = rc["np"] > rd["np"]
            print(f"  G2 {nm:<20} held-out NP {rc['np']:>+8.0f} vs deployed {rd['np']:>+8.0f}"
                  f"  -> {'PASS' if beats else 'FAIL (HOLD)'}")
        print("  G1 (weekly red trigger breached?) + G3 (tester win) checked manually in the workflow.")
        print("  ROTATE only on G1 AND G2 AND G3; else KEEP the deployed book.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
