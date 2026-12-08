"""FB walk-forward optimization — FULL v8-grade workflow (WINDOWS_JUN06,
rank_with_p0 WITH plateau scoring + boundary flags). ORB-style RR+HTP bracket,
M15 fractal breakout on XAUUSD, 2026 only. Top-6 (distinct N/SL) -> FB_v1 setfile.

Run: python scripts/sim_wfo_fb.py
"""
from __future__ import annotations
import sys
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
import numpy as np, pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src")); sys.path.insert(0, str(ROOT / "scripts"))
import sim_orb_oos_today as S
from zgb_sim.tick_loader import load_bars, kill_mt5_terminal
from zgb_sim.fractal_breakout import sig_fb, fb_sim_bracket
from zgb_sim.wfo_helpers import WINDOWS_JUN06, rank_with_p0, to_utc

SYM, TF, COST, DEPOSIT = "XAUUSD", "M15", 30, 10000.0
GRID_N   = [3, 5, 8, 10, 12]
GRID_SL  = [1.0, 1.5, 2.0, 3.0, 4.0, 5.0, 6.0]
GRID_RR  = [0.75, 1.0, 1.5, 2.0, 3.0, 4.0]
GRID_HTP = [0.0, 0.4, 0.5]


@dataclass(frozen=True)
class FBCfg:
    swing_n: int
    sl: float
    rr: float
    htp: float


CFGS = [FBCfg(N, SL, RR, H) for N in GRID_N for SL in GRID_SL for RR in GRID_RR for H in GRID_HTP]
EDGES = {"swing_n": (min(GRID_N), max(GRID_N)), "sl": (min(GRID_SL), max(GRID_SL)),
         "rr": (min(GRID_RR), max(GRID_RR))}


def boundary_flags(cfg):
    return [f for f, (lo, hi) in EDGES.items() if getattr(cfg, f) in (lo, hi)]


def runcfg(b, sigN, cfg, s, e):
    mask = ((b.ts >= s) & (b.ts < e)).values
    sub = b[mask].reset_index(drop=True)
    if len(sub) < 30:
        return 0.0, 50.0
    r = fb_sim_bracket(sub, sigN[mask], cfg.sl, cfg.rr, cfg.htp, 1.0, DEPOSIT, cost_pts=COST)
    eq = np.array(r["equity"])
    if len(eq) < 2:
        return 0.0, 50.0
    npv = eq[-1] - eq[0]
    pk = np.maximum.accumulate(eq); dd = ((pk - eq) / pk).max() * 100
    return float(npv), float(max(dd, 0.01))


def main():
    S.fetch_meta(SYM, account="sim")
    b = load_bars(SYM, TF, datetime(2025, 10, 1, tzinfo=timezone.utc),
                  datetime(2026, 6, 7, tzinfo=timezone.utc)).copy()
    b["ts"] = pd.to_datetime(b["ts"], utc=True); b = b.sort_values("ts").reset_index(drop=True)
    kill_mt5_terminal()
    print(f"[BOOT] FB FULL WFO {SYM} {TF} jun06  bars={len(b)}  grid={len(CFGS)} cfgs x {len(WINDOWS_JUN06)} windows", flush=True)

    sigs = {N: sig_fb(b.high.values, b.low.values, b.close.values, N) for N in GRID_N}
    is_per, oos_per = {}, {}
    for (label, is_s, is_e, oos_s, oos_e) in WINDOWS_JUN06:
        is_rows, oos_rows = [], []
        for cfg in CFGS:
            is_rows.append(runcfg(b, sigs[cfg.swing_n], cfg, to_utc(is_s), to_utc(is_e)))
            oos_rows.append(runcfg(b, sigs[cfg.swing_n], cfg, to_utc(oos_s), to_utc(oos_e)))
        is_per[label]  = pd.DataFrame(is_rows,  columns=["net_profit", "drawdown_pct"])
        oos_per[label] = pd.DataFrame(oos_rows, columns=["net_profit", "drawdown_pct"])
        print(f"  {label}: OOS profitable cfgs={int((oos_per[label]['net_profit']>0).sum())}/{len(CFGS)}", flush=True)

    ranked = rank_with_p0(CFGS, oos_per, WINDOWS_JUN06, grid_configs=CFGS, is_per_window=is_per)

    print("\n=== PHASE D: FB M15 jun06 (ORB RR+HTP) — P0 + PLATEAU ranking (top 25) ===")
    print(f"  {'Rk':>3} {'N':>4} {'SL':>4} {'RR':>4} {'HTP':>4} {'P0':>3} {'Prof':>5} {'totNP':>8} {'avgDD':>6} {'NP/DD':>7} {'Plat$':>7} {'slope':>6}  edge")
    for rk, row in enumerate(ranked[:25], 1):
        c = row["cfg"]; pl = row.get("plateau_score"); pls = f"{pl:>7.0f}" if pl is not None else "    n/a"
        eg = ",".join(boundary_flags(c)) or "-"
        print(f"  {rk:>3} {c.swing_n:>4} {c.sl:>4.1f} {c.rr:>4.1f} {c.htp:>4.1f} {('Y' if row['p0_pass'] else 'n'):>3} "
              f"{row['prof_count']:>5} {row['total_np']:>8.0f} {row['avg_dd']:>6.1f} {row['np_dd_ratio']:>7.1f} {pls} {row['slope']:>+6.2f}  {eg}")

    # top-6 with DISTINCT (N,SL) — avoid concentration; report boundary flags
    seen = set(); distinct = []
    for row in ranked:
        c = row["cfg"]; key = (c.swing_n, c.sl)
        if key in seen: continue
        seen.add(key); distinct.append(row)
        if len(distinct) == 6: break
    print("\n=== TOP-6 distinct (N,SL) -> FB_v1 setfile ===")
    nedge = 0
    for i, row in enumerate(distinct, 1):
        c = row["cfg"]; eg = ",".join(boundary_flags(c)); nedge += bool(eg)
        print(f"  S{i}: N={c.swing_n} SL={c.sl} RR={c.rr} HTP={c.htp}  "
              f"prof={row['prof_count']}/4 NP/DD={row['np_dd_ratio']:.1f} plat={row.get('plateau_score'):.0f}"
              f"{('  EDGE:'+eg) if eg else ''}")
    print(f"\n  {nedge}/6 picks sit on a grid boundary.")
    write_setfile(distinct, ROOT / "configs" / "sets" / "fb_v1_jun06.set", 1.5)
    write_setfile(distinct, ROOT / "configs" / "sets" / "fb_v1_jun06_6pct.set", 1.0)
    return 0


def write_setfile(rows, path, risk_each):
    L = ["_CapitalProtectionAmount=0.0", "_LotMode=1", "LotStep=0.01", "_MaxSpreadPts=100",
         "_SignalTF=15", "_ATRPeriod=14", "_SwingScan=500", "_HTPfrac=0.5"]
    for i in range(6):
        n = i + 1; mag = 41000 + n
        if i < len(rows):
            c = rows[i]["cfg"]; en = "true"; cm = f"FB_S{n}_N{c.swing_n}_jun06"
            N, SL, RR, H = c.swing_n, c.sl, c.rr, c.htp
        else:
            N, SL, RR, H, en, cm = 10, 4.0, 3.0, 0.4, "false", f"FB_S{n}"
        L += [f"_S{n}_Enabled={en}", f"_S{n}_Magic={mag}", f"_S{n}_Comment={cm}",
              f"_S{n}_SwingN={N}", f"_S{n}_BufferPts=0", f"_S{n}_SLATR={SL}",
              f"_S{n}_RR={RR}", f"_S{n}_HTPratio={H}", f"_S{n}_Risk={risk_each:.2f}"]
    path.write_text("\n".join(L) + "\n", encoding="ascii")
    print(f"  wrote {path.name} ({6*risk_each:.0f}% total)")


if __name__ == "__main__":
    sys.exit(main())
