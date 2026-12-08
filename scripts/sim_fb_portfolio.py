"""FB top-6 portfolio sim — deal-merge the WFO winners over full 2026, report
combined NP/DD ($ and %) at 9% and 6% total risk, plus the live haircut
(NP x 0.94). Streams share one account (per-bar P&L summed). M15 XAUUSD.
"""
from __future__ import annotations
import sys
from datetime import datetime, timezone
from pathlib import Path
import numpy as np, pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src")); sys.path.insert(0, str(ROOT / "scripts"))
import sim_orb_oos_today as S
from zgb_sim.tick_loader import load_bars, kill_mt5_terminal
from zgb_sim.fractal_breakout import sig_fb, fb_sim_bracket

SYM, TF, COST = "XAUUSD", "M15", 30
# CONVERGED no-HTP top-6 from the full WFO: (SwingN, SLATR, RR, HTP_ratio)
TOP6 = [(10, 2.0, 4.0, 0.0), (10, 5.0, 1.5, 0.0), (5, 4.0, 2.0, 0.0),
        (12, 5.0, 1.5, 0.0), (10, 6.0, 1.0, 0.0), (12, 6.0, 1.0, 0.0)]
WINDOWS = [("full-2026", "2026-01-01", "2026-06-07"),
           ("tester Apr-Jun", "2026-04-01", "2026-06-06")]


def main():
    S.fetch_meta(SYM, account="sim")
    b = load_bars(SYM, TF, datetime(2025, 10, 1, tzinfo=timezone.utc),
                  datetime(2026, 6, 7, tzinfo=timezone.utc)).copy()
    b["ts"] = pd.to_datetime(b["ts"], utc=True); b = b.sort_values("ts").reset_index(drop=True)
    kill_mt5_terminal()
    sigs = {N: sig_fb(b.high.values, b.low.values, b.close.values, N) for N in set(t[0] for t in TOP6)}

    for wnm, a, z in WINDOWS:
        mask = ((b.ts >= pd.Timestamp(a, tz="UTC")) & (b.ts < pd.Timestamp(z, tz="UTC"))).values
        sub = b[mask].reset_index(drop=True)
        for risk in (1.5, 1.0):
            curves = []; per = []
            for (N, SL, RR, HTP) in TOP6:
                r = fb_sim_bracket(sub, sigs[N][mask], SL, RR, HTP, risk, 10000.0, cost_pts=COST)
                eq = pd.Series(np.array(r["equity"]) - 10000.0,
                               index=pd.to_datetime(r["equity_ts"], utc=True))
                curves.append(eq)
                d = r.get("deals", []); g = sum(p for _, p in d if p > 0); ls = -sum(p for _, p in d if p < 0)
                per.append((N, SL, RR, HTP, eq.iloc[-1], g / ls if ls > 0 else 0.0, len(d)))
            idx = sorted(set().union(*[c.index for c in curves]))
            port = sum(c.reindex(idx).ffill().fillna(0.0) for c in curves) + 10000.0
            npv = port.iloc[-1] - 10000.0; pk = port.cummax(); dd = ((pk - port) / pk).max() * 100
            tot = sum(p[6] for p in per)
            print(f"\n===== ORB-HTP BRACKET TOP-6 (distinct N/SL) — {wnm} @ {risk:.1f}%/stream ({6*risk:.0f}% total) =====")
            print(f"  {'stream':>8} {'N':>4} {'SL':>5} {'RR':>4} {'HTP':>5} {'NP$':>9} {'PF':>6} {'trades':>7}")
            for i, (N, SL, RR, HTP, nps, pf, nt) in enumerate(per, 1):
                print(f"  {'S'+str(i):>8} {N:>4} {SL:>5.1f} {RR:>4.1f} {HTP:>5.1f} {nps:>+9.0f} {pf:>6.2f} {nt:>7}")
            print(f"  COMBINED: NP=${npv:+,.0f} ({npv/10000*100:+.0f}%)  maxDD={dd:.1f}%  trades={tot}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
