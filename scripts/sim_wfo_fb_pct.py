"""FB FIXED-% SL walk-forward — PROPER out-of-sample WFO (WINDOWS_JUN06 +
rank_with_p0 plateau + boundary). Replaces ATR SL with fixed-% of price. Bars
from live mt5 (XAUUSD.sc) since the sim account is stranded. Top-6 -> setfile.
Run: python scripts/sim_wfo_fb_pct.py
"""
from __future__ import annotations
import sys
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
import numpy as np, pandas as pd, MetaTrader5 as mt5

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from zgb_sim.fractal_breakout import sig_fb, fb_sim_bracket
from zgb_sim.wfo_helpers import WINDOWS_JUN06, rank_with_p0, to_utc

SYM, COST, DEP = "XAUUSD.sc", 30, 10000.0
GRID_N   = [3, 5, 8, 10, 12, 15]
GRID_PCT = [0.5, 0.7, 1.0, 1.3, 1.5, 1.8, 2.0, 2.5]
GRID_RR  = [1.0, 1.5, 2.0, 3.0, 4.0]


@dataclass(frozen=True)
class Cfg:
    swing_n: int
    sl_pct: float
    rr: float


CFGS = [Cfg(N, P, R) for N in GRID_N for P in GRID_PCT for R in GRID_RR]
EDGES = {"swing_n": (min(GRID_N), max(GRID_N)), "sl_pct": (min(GRID_PCT), max(GRID_PCT)),
         "rr": (min(GRID_RR), max(GRID_RR))}
def edges(c): return [f for f, (lo, hi) in EDGES.items() if getattr(c, f) in (lo, hi)]


def runcfg(b, sigN, cfg, s, e):
    m = ((b.ts >= s) & (b.ts < e)).values; sub = b[m].reset_index(drop=True)
    if len(sub) < 30: return 0.0, 50.0
    r = fb_sim_bracket(sub, sigN[m], 0.0, cfg.rr, 0.0, 1.0, DEP, cost_pts=COST, sl_pct=cfg.sl_pct)
    eq = np.array(r["equity"])
    if len(eq) < 2: return 0.0, 50.0
    npv = eq[-1] - eq[0]; dd = ((np.maximum.accumulate(eq) - eq) / np.maximum.accumulate(eq)).max() * 100
    return float(npv), float(max(dd, 0.01))


def main():
    mt5.initialize(); mt5.symbol_select(SYM, True)
    raw = mt5.copy_rates_range(SYM, mt5.TIMEFRAME_M15, datetime(2025, 11, 1, tzinfo=timezone.utc),
                               datetime(2026, 6, 9, tzinfo=timezone.utc))
    mt5.shutdown()
    b = pd.DataFrame(raw); b["ts"] = pd.to_datetime(b["time"], unit="s", utc=True); b = b.sort_values("ts").reset_index(drop=True)
    print(f"[BOOT] FB FIXED-% WFO {SYM} jun06  bars={len(b)}  grid={len(CFGS)} cfgs x {len(WINDOWS_JUN06)} windows", flush=True)
    sigs = {N: sig_fb(b.high.values, b.low.values, b.close.values, N) for N in GRID_N}
    is_per, oos_per = {}, {}
    for (label, is_s, is_e, oos_s, oos_e) in WINDOWS_JUN06:
        ir, orr = [], []
        for c in CFGS:
            ir.append(runcfg(b, sigs[c.swing_n], c, to_utc(is_s), to_utc(is_e)))
            orr.append(runcfg(b, sigs[c.swing_n], c, to_utc(oos_s), to_utc(oos_e)))
        is_per[label] = pd.DataFrame(ir, columns=["net_profit", "drawdown_pct"])
        oos_per[label] = pd.DataFrame(orr, columns=["net_profit", "drawdown_pct"])
        print(f"  {label}: OOS prof {int((oos_per[label]['net_profit']>0).sum())}/{len(CFGS)}", flush=True)
    ranked = rank_with_p0(CFGS, oos_per, WINDOWS_JUN06, grid_configs=CFGS, is_per_window=is_per)

    print("\n=== PHASE D: FB FIXED-% jun06 — P0 + plateau (top 20) ===")
    print(f"  {'Rk':>3}{'N':>4}{'SL%':>6}{'RR':>5}{'P0':>3}{'Prof':>5}{'totNP':>8}{'avgDD':>7}{'NP/DD':>7}{'Plat$':>7}{'slope':>7}  edge")
    for rk, row in enumerate(ranked[:20], 1):
        c = row["cfg"]; pl = row.get("plateau_score"); pls = f"{pl:.0f}" if pl is not None else "n/a"
        print(f"  {rk:>3}{c.swing_n:>4}{c.sl_pct:>6.1f}{c.rr:>5.1f}{('Y' if row['p0_pass'] else 'n'):>3}{row['prof_count']:>5}"
              f"{row['total_np']:>8.0f}{row['avg_dd']:>7.1f}{row['np_dd_ratio']:>7.1f}{pls:>7}{row['slope']:>+7.2f}  {','.join(edges(c)) or '-'}")

    seen = set(); dist = []
    for row in ranked:
        c = row["cfg"]; k = (c.swing_n, c.sl_pct)
        if k in seen: continue
        seen.add(k); dist.append(row)
        if len(dist) == 6: break
    print("\n=== TOP-6 distinct (N, SL%) ===")
    ne = 0
    for i, row in enumerate(dist, 1):
        c = row["cfg"]; eg = ','.join(edges(c)); ne += bool(eg)
        print(f"  S{i}: N={c.swing_n} SL%={c.sl_pct} RR={c.rr}  prof={row['prof_count']}/4 NP/DD={row['np_dd_ratio']:.1f}{('  EDGE:'+eg) if eg else ''}")
    print(f"  {ne}/6 on boundary")
    write_setfile(dist, ROOT / "configs" / "sets" / "fb_v1_pct_jun06.set", 1.5)
    return 0


def write_setfile(rows, path, risk):
    L = ["_CapitalProtectionAmount=0.0", "_LotMode=1", "LotStep=0.01", "_MaxSpreadPts=100",
         "_SignalTF=15", "_ATRPeriod=14", "_SwingScan=500", "_HTPfrac=0.5"]
    for i in range(6):
        n = i + 1; mag = 41000 + n
        if i < len(rows):
            c = rows[i]["cfg"]; en = "true"; cm = f"FB_S{n}_N{c.swing_n}_pct{c.sl_pct}"; N, P, R = c.swing_n, c.sl_pct, c.rr
        else:
            N, P, R, en, cm = 10, 1.0, 4.0, "false", f"FB_S{n}"
        L += [f"_S{n}_Enabled={en}", f"_S{n}_Magic={mag}", f"_S{n}_Comment={cm}", f"_S{n}_SwingN={N}",
              f"_S{n}_BufferPts=0", f"_S{n}_SLATR=5.0", f"_S{n}_SLpct={P}", f"_S{n}_RR={R}",
              f"_S{n}_HTPratio=0.0", f"_S{n}_Risk={risk:.2f}"]
    path.write_text("\n".join(L) + "\n", encoding="ascii")
    print(f"  wrote {path.name}")


if __name__ == "__main__":
    sys.exit(main())
