"""TSMOM-H4 durability check: yearly P&L 2018-2026 for the WFO-picked configs.

The H4 WFO (output/wfo_tsmom_h4) only covered 2025-2026 — i.e. the gold bull.
This answers "does the H4 momentum edge survive earlier regimes (2018-2024
range/chop years)?" — the same multi-era test that killed ORB.

Run: python scripts/sim_tsmom_h4_durability.py
"""
from __future__ import annotations
import subprocess, sys
from datetime import datetime, timezone
from pathlib import Path
import pandas as pd, MetaTrader5 as mt5

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from zgb_sim.trend import simulate_trend, sig_tsmom, per_year

SYM, COST, DEP = "XAUUSD.sc", 30, 10000.0
CFGS = [("H4_N10_sl4", 10, 4.0), ("H4_N10_sl35", 10, 3.5),
        ("H4_N30_sl4", 30, 4.0), ("H4_N27_sl4", 27, 4.0),
        ("W1_N12_sl4 (ref)", None, None)]


def main():
    mt5.initialize(); mt5.symbol_select(SYM, True)
    h4 = mt5.copy_rates_range(SYM, mt5.TIMEFRAME_H4, datetime(2017, 6, 1, tzinfo=timezone.utc),
                              datetime(2026, 7, 9, tzinfo=timezone.utc))
    w1 = mt5.copy_rates_range(SYM, mt5.TIMEFRAME_W1, datetime(2016, 1, 1, tzinfo=timezone.utc),
                              datetime(2026, 7, 9, tzinfo=timezone.utc))
    mt5.shutdown()
    try: subprocess.run(['taskkill', '/F', '/IM', 'terminal64.exe'], capture_output=True)
    except Exception: pass
    for nm, raw in (("H4", h4), ("W1", w1)):
        pass
    bh = pd.DataFrame(h4); bh["ts"] = pd.to_datetime(bh["time"], unit="s", utc=True)
    bh = bh.sort_values("ts").reset_index(drop=True)
    bw = pd.DataFrame(w1); bw["ts"] = pd.to_datetime(bw["time"], unit="s", utc=True)
    bw = bw.sort_values("ts").reset_index(drop=True)
    print(f"[BOOT] H4 bars={len(bh)} {bh.ts.min().date()}->{bh.ts.max().date()}  "
          f"W1 bars={len(bw)} {bw.ts.min().date()}->{bw.ts.max().date()}\n")

    years = list(range(2018, 2027))
    rows = {}
    for (nm, N, sl) in CFGS:
        if N is None:
            r = simulate_trend(bw, sig_tsmom(bw.close.values, 12), 4.0, risk_pct=2.0,
                               bal0=DEP, cost_pts=COST)
        else:
            r = simulate_trend(bh, sig_tsmom(bh.close.values, N), sl, risk_pct=2.0,
                               bal0=DEP, cost_pts=COST)
        by = per_year(r["deals"])
        rows[nm] = dict(by=by, pf=r["pf"], dd=r["dd_pct"], np=r["np"], n=r["n"])

    hdr = "  {:<18}".format("config") + "".join(f"{y:>8}" for y in years) + f"{'totNP':>9}{'PF':>6}{'DD%':>7}{'trd':>5}"
    print(hdr)
    for nm, d in rows.items():
        line = f"  {nm:<18}" + "".join(f"{d['by'].get(y, 0.0):>+8.0f}" for y in years)
        line += f"{d['np']:>+9.0f}{d['pf']:>6.2f}{d['dd']:>6.1f}%{d['n']:>5}"
        print(line)
    for nm, d in rows.items():
        pos = sum(1 for y in years if d["by"].get(y, 0.0) > 0)
        print(f"  {nm}: positive years {pos}/{len([y for y in years if y in d['by']])}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
