"""Combined gold book: FB_v1 (M15 breakout) + GoldTrend W1 TSMOM12 + TSMOM H4.

The multi-edge book memory (project_monthly_consistency_ceiling) says stacking
uncorrelated edges is what lifts consistency — this sims the three validated
gold legs on ONE $10k account and reports per-window NP/DD, weekly P&L
correlations between legs, and the 2026 monthly table (FB-alone vs combined).

Trend legs run from 2025-01-01 for warmup; their 2026 P&L is rescaled to a
$10k start-of-2026 base so all legs are on the same footing.

Run: python scripts/sim_gold_combined_book.py
"""
from __future__ import annotations
import re, subprocess, sys
from datetime import datetime, timezone
from pathlib import Path
import numpy as np, pandas as pd, MetaTrader5 as mt5

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from zgb_sim.fractal_breakout import sig_fb, fb_sim_bracket
from zgb_sim.trend import simulate_trend, sig_tsmom

SYM, COST, DEP = "XAUUSD.sc", 30, 10000.0
FB_SET = ROOT / "configs/sets/fb_v1_htp_jul04_hybrid.set"

# Trend legs: (name, TF, N, SL_ATR, risk_pct) — W1 from project_goldtrend_v1,
# H4 from output/wfo_tsmom_h4/ts_picks.csv (all 5/5 OOS windows positive).
TREND_LEGS = [
    ("GT_W1_TSMOM12", "W1", 12, 4.0, 2.0),
    # slow-tilted risks (durability: N27/N30 profitable through 2022-23 range
    # years, N10 fast legs bull-dependent — see sim_tsmom_h4_durability.py)
    ("TS_H4_N10_sl4", "H4", 10, 4.0, 0.5),
    ("TS_H4_N10_sl35", "H4", 10, 3.5, 0.5),
    ("TS_H4_N30_sl4", "H4", 30, 4.0, 1.0),
    ("TS_H4_N27_sl4", "H4", 27, 4.0, 1.0),
]
WINDOWS = [
    ("full-2026", "2026-01-01", "2026-07-08"),
    ("H1 trend regime (Jan-Mar)", "2026-01-01", "2026-04-01"),
    ("H2 chop regime (Apr-Jul)", "2026-04-01", "2026-07-08"),
    ("last-4wk", "2026-06-10", "2026-07-08"),
    ("CRASH-wk (07-06/07)", "2026-07-04", "2026-07-08"),
]
Y0 = pd.Timestamp("2026-01-01", tz="UTC")


def parse_fb_streams(p: Path):
    t = p.read_text()
    out = []
    for i in range(1, 7):
        def f(k, cast=float):
            m = re.search(rf"_S{i}_{k}=([^\n;|]+)", t)
            return cast(m.group(1).strip())
        out.append((f("SwingN", int), f("SLATR"), f("RR"), f("HTPratio"), f("Risk")))
    return out


def pnl_curve_from(eq_ts, eq_val):
    s = pd.Series(np.asarray(eq_val, dtype=float),
                  index=pd.to_datetime(eq_ts, utc=True)).sort_index()
    return s[~s.index.duplicated(keep="last")]


def main():
    mt5.initialize(); mt5.symbol_select(SYM, True)
    m15 = mt5.copy_rates_range(SYM, mt5.TIMEFRAME_M15, datetime(2025, 10, 1, tzinfo=timezone.utc),
                               datetime(2026, 7, 9, tzinfo=timezone.utc))
    h4 = mt5.copy_rates_range(SYM, mt5.TIMEFRAME_H4, datetime(2024, 11, 1, tzinfo=timezone.utc),
                              datetime(2026, 7, 9, tzinfo=timezone.utc))
    w1 = mt5.copy_rates_range(SYM, mt5.TIMEFRAME_W1, datetime(2023, 1, 1, tzinfo=timezone.utc),
                              datetime(2026, 7, 9, tzinfo=timezone.utc))
    mt5.shutdown()
    try: subprocess.run(['taskkill', '/F', '/IM', 'terminal64.exe'], capture_output=True)
    except Exception: pass
    frames = {}
    for nm, raw in (("M15", m15), ("H4", h4), ("W1", w1)):
        b = pd.DataFrame(raw); b["ts"] = pd.to_datetime(b["time"], unit="s", utc=True)
        frames[nm] = b.sort_values("ts").reset_index(drop=True)
    print(f"[BOOT] bars M15={len(frames['M15'])} H4={len(frames['H4'])} W1={len(frames['W1'])}"
          f"  M15 max={frames['M15'].ts.max()}  H4 max={frames['H4'].ts.max()}", flush=True)

    # ---- FB book (deal-merged, from 2026-01-01) ----
    b15 = frames["M15"]
    streams = parse_fb_streams(FB_SET)
    mask = (b15.ts >= Y0).values
    sub = b15[mask].reset_index(drop=True)
    sigs = {N: sig_fb(b15.high.values, b15.low.values, b15.close.values, N)
            for N in {s[0] for s in streams}}
    fb_curves, fb_deals = [], []
    for (N, SL, RR, HTP, risk) in streams:
        r = fb_sim_bracket(sub, sigs[N][mask], SL, RR, HTP, risk, DEP, cost_pts=COST)
        fb_curves.append(pnl_curve_from(r["equity_ts"], np.array(r["equity"]) - DEP))
        fb_deals += [(pd.Timestamp(t, tz="UTC") if pd.Timestamp(t).tzinfo is None
                      else pd.Timestamp(t), p) for t, p in r.get("deals", [])]
    idx = sorted(set().union(*[c.index for c in fb_curves]))
    fb_pnl = sum(c.reindex(idx).ffill().fillna(0.0) for c in fb_curves)  # $ P&L vs 10k

    # ---- trend legs (run from 2025, rescale 2026 P&L to $10k base) ----
    legs = {"FB_book": (fb_pnl, fb_deals)}
    for (name, tf, N, sl, risk) in TREND_LEGS:
        b = frames[tf]
        r = simulate_trend(b, sig_tsmom(b.close.values, N), sl, risk_pct=risk,
                           bal0=DEP, cost_pts=COST)
        eq = pnl_curve_from(r["equity_ts"], r["equity"])
        pre = eq[eq.index < Y0]
        base = float(pre.iloc[-1]) if len(pre) else DEP
        scale = DEP / base
        pnl26 = (eq[eq.index >= Y0] - base) * scale
        deals26 = [(pd.Timestamp(t, tz="UTC") if pd.Timestamp(t).tzinfo is None
                    else pd.Timestamp(t), p * scale) for t, p in r["deals"]
                   if pd.Timestamp(t, tz="UTC") >= Y0]
        legs[name] = (pnl26, deals26)
        print(f"  [leg] {name}: 2026 NP=${pnl26.iloc[-1]:+,.0f}  deals={len(deals26)}"
              f"  (2025 warmup base=${base:,.0f})", flush=True)

    # ---- combined curve ----
    union = sorted(set().union(*[p.index for p, _ in legs.values()]))
    aligned = {nm: p.reindex(union).ffill().fillna(0.0) for nm, (p, _) in legs.items()}
    combined = sum(aligned.values())
    trend_only = sum(v for k, v in aligned.items() if k != "FB_book")

    def stats(curve, deals, a, z):
        w = curve[(curve.index >= pd.Timestamp(a, tz="UTC")) & (curve.index < pd.Timestamp(z, tz="UTC"))]
        if len(w) < 2: return None
        pnl = w - w.iloc[0]
        port = DEP + pnl
        pk = port.cummax()
        d = [(t, p) for t, p in deals if pd.Timestamp(a, tz="UTC") <= t < pd.Timestamp(z, tz="UTC")]
        g = sum(p for _, p in d if p > 0); ls = -sum(p for _, p in d if p < 0)
        return dict(np=float(pnl.iloc[-1]), dd_pct=float(((pk - port) / pk).max() * 100),
                    dd_abs=float((pk - port).max()),
                    pf=(g / ls if ls > 0 else float("inf")), trades=len(d))

    all_deals = [d for _, (_, ds) in legs.items() for d in ds]
    fb_only_deals = legs["FB_book"][1]
    trend_deals = [d for k, (_, ds) in legs.items() if k != "FB_book" for d in ds]

    for wnm, a, z in WINDOWS:
        print(f"\n===== {wnm} ({a} -> {z}) on ONE $10k account =====")
        print(f"  {'book':<22}{'NP$':>9}{'NP%':>7}{'DD%':>7}{'DD$':>9}{'PF':>7}{'trd':>5}")
        for nm, curve, deals in (("FB alone (9%)", aligned["FB_book"], fb_only_deals),
                                 ("Trend legs only (5%)", trend_only, trend_deals),
                                 ("COMBINED (14%)", combined, all_deals)):
            r = stats(curve, deals, a, z)
            if r is None:
                print(f"  {nm:<22}  (no data)"); continue
            pf = f"{r['pf']:.2f}" if np.isfinite(r["pf"]) else "inf"
            print(f"  {nm:<22}{r['np']:>+9.0f}{r['np']/DEP*100:>+6.0f}%{r['dd_pct']:>6.1f}%"
                  f"{r['dd_abs']:>9.0f}{pf:>7}{r['trades']:>5}")

    # ---- weekly P&L correlations ----
    wk = pd.DataFrame({nm: p.reindex(union).ffill().fillna(0.0).resample("W").last().diff()
                       for nm, (p, _) in legs.items()}).dropna(how="all")
    h4sum = wk[[c for c in wk.columns if c.startswith("TS_H4")]].sum(axis=1)
    cw = pd.DataFrame({"FB": wk["FB_book"], "W1": wk["GT_W1_TSMOM12"], "H4": h4sum})
    print("\n===== weekly P&L correlation (2026) =====")
    print(cw.corr().round(2).to_string())

    # ---- monthly table ----
    print("\n===== 2026 monthly MTM P&L ($ on 10k) =====")
    mo = pd.DataFrame({"FB alone": aligned["FB_book"], "Trend legs": trend_only,
                       "COMBINED": combined}).resample("ME").last()
    mo_pnl = mo.diff(); mo_pnl.iloc[0] = mo.iloc[0]
    mo_pnl.index = mo_pnl.index.strftime("%Y-%m")
    print(mo_pnl.round(0).to_string())
    up = (mo_pnl > 0).sum()
    print(f"\n  up-months: FB {up['FB alone']}/{len(mo_pnl)}  trend {up['Trend legs']}/{len(mo_pnl)}"
          f"  combined {up['COMBINED']}/{len(mo_pnl)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
