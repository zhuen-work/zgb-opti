"""FB HTP-inclusive WFO (ATR SL + HTP grid) — proper OOS (WINDOWS_JUL04 +
rank_with_p0 plateau). Re-evaluates HTP. Bars from live mt5 (XAUUSD.sc). Top-6
-> setfile, to be tester-verified on the FIXED (v1.20) EA.
Run: python scripts/sim_wfo_fb_htp.py
"""
from __future__ import annotations
import sys, subprocess
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
import numpy as np, pandas as pd, MetaTrader5 as mt5

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from zgb_sim.fractal_breakout import sig_fb, fb_sim_bracket
from zgb_sim.wfo_helpers import WINDOWS_JUL11, rank_with_p0, to_utc

SYM, COST, DEP = "XAUUSD.sc", 30, 10000.0
GRID_N   = [5, 8, 10, 12]
GRID_SL  = [4.0, 5.0, 6.0]
GRID_RR  = [1.5, 2.0, 3.0, 4.0]
# HTP>0 REQUIRED (2026-07-07): no-HTP books look great in the bar-sim (wins on
# TP-wicks) but blow up live in chop (jul04-pure lost -$11k/-26%, 0 TPs in 30
# trades, live 20x worse than sim). HTP half-off banks partial profit and is the
# realizability lever. Dropped HTP=0.0 from the grid. See project_fb_v1.
GRID_HTP = [0.3, 0.4, 0.5]


@dataclass(frozen=True)
class Cfg:
    swing_n: int
    sl_atr: float
    rr: float
    htp: float


CFGS = [Cfg(N, S, R, H) for N in GRID_N for S in GRID_SL for R in GRID_RR for H in GRID_HTP]


def runcfg(b, sigN, cfg, s, e):
    m = ((b.ts >= s) & (b.ts < e)).values; sub = b[m].reset_index(drop=True)
    if len(sub) < 30: return 0.0, 50.0
    r = fb_sim_bracket(sub, sigN[m], cfg.sl_atr, cfg.rr, cfg.htp, 1.0, DEP, cost_pts=COST)
    eq = np.array(r["equity"])
    if len(eq) < 2: return 0.0, 50.0
    npv = eq[-1] - eq[0]; dd = ((np.maximum.accumulate(eq) - eq) / np.maximum.accumulate(eq)).max() * 100
    return float(npv), float(max(dd, 0.01))


def main():
    mt5.initialize(); mt5.symbol_select(SYM, True)
    raw = mt5.copy_rates_range(SYM, mt5.TIMEFRAME_M15, datetime(2025, 11, 1, tzinfo=timezone.utc),
                               datetime(2026, 7, 12, tzinfo=timezone.utc))
    mt5.shutdown()
    try: subprocess.run(['taskkill', '/F', '/IM', 'terminal64.exe'], capture_output=True)
    except Exception: pass
    b = pd.DataFrame(raw); b["ts"] = pd.to_datetime(b["time"], unit="s", utc=True); b = b.sort_values("ts").reset_index(drop=True)
    print(f"[BOOT] FB HTP WFO {SYM} jul11  bars={len(b)}  grid={len(CFGS)}", flush=True)
    sigs = {N: sig_fb(b.high.values, b.low.values, b.close.values, N) for N in GRID_N}
    is_per, oos_per = {}, {}
    for (label, is_s, is_e, oos_s, oos_e) in WINDOWS_JUL11:
        ir, orr = [], []
        for c in CFGS:
            ir.append(runcfg(b, sigs[c.swing_n], c, to_utc(is_s), to_utc(is_e)))
            orr.append(runcfg(b, sigs[c.swing_n], c, to_utc(oos_s), to_utc(oos_e)))
        is_per[label] = pd.DataFrame(ir, columns=["net_profit", "drawdown_pct"])
        oos_per[label] = pd.DataFrame(orr, columns=["net_profit", "drawdown_pct"])
        print(f"  {label}: OOS prof {int((oos_per[label]['net_profit']>0).sum())}/{len(CFGS)}", flush=True)
    ranked = rank_with_p0(CFGS, oos_per, WINDOWS_JUL11, grid_configs=CFGS, is_per_window=is_per)

    print("\n=== PHASE D: FB HTP WFO jul11 (top 18) ===")
    print(f"  {'Rk':>3}{'N':>4}{'SL':>5}{'RR':>5}{'HTP':>5}{'Prof':>5}{'totNP':>8}{'NP/DD':>7}{'Plat$':>7}")
    for rk, row in enumerate(ranked[:18], 1):
        c = row["cfg"]; pl = row.get("plateau_score"); pls = f"{pl:.0f}" if pl is not None else "n/a"
        print(f"  {rk:>3}{c.swing_n:>4}{c.sl_atr:>5.1f}{c.rr:>5.1f}{c.htp:>5.2f}{row['prof_count']:>5}{row['total_np']:>8.0f}{row['np_dd_ratio']:>7.1f}{pls:>7}")
    htp_top = sum(1 for row in ranked[:18] if row["cfg"].htp > 0)
    print(f"  -> {htp_top}/18 of the top configs use HTP>0")

    seen = set(); dist = []
    for row in ranked:
        c = row["cfg"]; k = (c.swing_n, c.sl_atr)
        if k in seen: continue
        seen.add(k); dist.append(row);
        if len(dist) == 6: break
    print("\n=== TOP-6 distinct (N,SL) ===")
    for i, row in enumerate(dist, 1):
        c = row["cfg"]
        print(f"  S{i}: N={c.swing_n} SL={c.sl_atr} RR={c.rr} HTP={c.htp}  prof={row['prof_count']}/4 NP/DD={row['np_dd_ratio']:.1f}")
    write_setfile(dist, ROOT / "configs" / "sets" / "fb_v1_htp_jul11.set", 1.5)
    return 0


def write_setfile(rows, path, risk):
    L = ["_CapitalProtectionAmount=0.0", "_LotMode=1", "LotStep=0.01", "_MaxSpreadPts=100",
         "_SignalTF=15", "_ATRPeriod=14", "_SwingScan=500", "_HTPfrac=0.5"]
    for i in range(6):
        n = i + 1; mag = 41000 + n
        if i < len(rows):
            c = rows[i]["cfg"]; en = "true"; cm = f"FB_S{n}_N{c.swing_n}_H{c.htp:g}"; N, S, R, H = c.swing_n, c.sl_atr, c.rr, c.htp
        else:
            N, S, R, H, en, cm = 10, 5.0, 4.0, 0.0, "false", f"FB_S{n}"
        L += [f"_S{n}_Enabled={en}", f"_S{n}_Magic={mag}", f"_S{n}_Comment={cm}", f"_S{n}_SwingN={N}",
              f"_S{n}_BufferPts=0", f"_S{n}_SLATR={S}", f"_S{n}_SLpct=0.0", f"_S{n}_RR={R}",
              f"_S{n}_HTPratio={H}", f"_S{n}_Risk={risk:.2f}"]
    path.write_text("\n".join(L) + "\n", encoding="ascii")
    print(f"  wrote {path.name}")


if __name__ == "__main__":
    sys.exit(main())
