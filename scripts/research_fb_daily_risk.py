"""FB daily RISK-TARGETING research: can live data (regime + news calendar)
decide EACH DAY's book heat better than constant heat?

Per-trade direction ML failed (research_fb_ml_adaptive: leak-free AUC~0.4).
This tests the tractable formulation: DAY-level risk allocation.
  - unit = trading day; day outcome = sum of bracket P&L by ENTRY date (1x heat)
  - decision at 00:00 UTC from PRIOR data only (labels train with availability
    lag: a day's label is usable only after its last bracket EXITED)
  - policies (all heat-normalized to avg mult = 1.0 for honest comparison):
      A constant 1x (baseline)
      B inverse-vol targeting (risk ~ 1/prev-ATR)  [no ML]
      C news-day rule (CPI/FOMC/NFP days scaled)   [calendar only]
      D online ridge ML on regime+news features -> mult tiers
  - metrics: mean day ROI, daily Sharpe, maxDD, best/worst, days>=+5%

Run: python scripts/research_fb_daily_risk.py
"""
from __future__ import annotations
import re, subprocess, sys
from datetime import datetime, timezone
from pathlib import Path
import numpy as np, pandas as pd, MetaTrader5 as mt5

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from zgb_sim.fractal_breakout import sig_fb
from zgb_sim.trend import atr, PVAL

SYM, DEP = "XAUUSD.sc", 10000.0
SET = ROOT / "configs/sets/fb_v1_htp_jul11_hybrid_9pct.set"
FOMC = {"2026-01-28", "2026-03-18", "2026-04-29", "2026-06-17",
        "2026-07-29", "2026-09-16", "2026-10-28", "2026-12-09"}


def parse_streams(p: Path):
    t = p.read_text(); out = []
    for i in range(1, 7):
        def f(k, cast=float):
            m = re.search(rf"_S{i}_{k}=([^\n;|]+)", t)
            return cast(m.group(1).strip())
        out.append(dict(N=f("SwingN", int), sl=f("SLATR"), rr=f("RR"),
                        htp=f("HTPratio"), risk=f("Risk")))
    return out


def main():
    # reuse the instrumented bracket sim from the per-trade study
    sys.path.insert(0, str(ROOT / "scripts"))
    from research_fb_ml_adaptive import bracket_sim_instrumented

    mt5.initialize(); mt5.symbol_select(SYM, True)
    raw = mt5.copy_rates_range(SYM, mt5.TIMEFRAME_M15, datetime(2025, 10, 1, tzinfo=timezone.utc),
                               datetime(2026, 7, 15, tzinfo=timezone.utc))
    d1 = mt5.copy_rates_range(SYM, mt5.TIMEFRAME_D1, datetime(2025, 6, 1, tzinfo=timezone.utc),
                              datetime(2026, 7, 15, tzinfo=timezone.utc))
    mt5.shutdown()
    try: subprocess.run(["taskkill", "/F", "/IM", "terminal64.exe"], capture_output=True)
    except Exception: pass
    b = pd.DataFrame(raw); b["ts"] = pd.to_datetime(b["time"], unit="s", utc=True)
    b = b.sort_values("ts").reset_index(drop=True)
    D = pd.DataFrame(d1); D["ts"] = pd.to_datetime(D["time"], unit="s", utc=True)
    D = D.sort_values("ts").reset_index(drop=True)
    D["date"] = D.ts.dt.date
    D["atr14"] = atr(D.high.values, D.low.values, D.close.values, 14)
    D["rng"] = D.high - D.low
    D["ret1"] = D.close.pct_change()
    streams = parse_streams(SET)
    sigs = {s["N"]: sig_fb(b.high.values, b.low.values, b.close.values, s["N"]) for s in streams}

    rows = []
    for s in streams:
        for r in bracket_sim_instrumented(b, sigs[s["N"]], s["sl"], s["rr"], s["htp"], s["risk"]):
            t = pd.Timestamp(r["entry_ts"], tz="UTC") if pd.Timestamp(r["entry_ts"]).tzinfo is None else pd.Timestamp(r["entry_ts"])
            e = pd.Timestamp(r["exit_ts"], tz="UTC") if pd.Timestamp(r["exit_ts"]).tzinfo is None else pd.Timestamp(r["exit_ts"])
            if t >= pd.Timestamp("2026-01-01", tz="UTC"):
                rows.append(dict(entry_date=t.date(), exit_ts=e, pnl=r["pnl"]))
    tr = pd.DataFrame(rows)
    day = tr.groupby("entry_date").agg(pnl=("pnl", "sum"),
                                       last_exit=("exit_ts", "max"),
                                       n=("pnl", "size")).reset_index()
    day = day.sort_values("entry_date").reset_index(drop=True)
    print(f"[BOOT] {len(day)} entry-days  NP@1x ${day.pnl.sum():+,.0f}  "
          f"mean/day ${day.pnl.mean():+,.0f} ({day.pnl.mean()/DEP*100:+.2f}%)", flush=True)

    # ---- ex-ante daily features (decided at 00:00 UTC of entry_date) ----
    Dix = {d: i for i, d in enumerate(D.date.values)}
    feats, ok = [], []
    for dt in day.entry_date:
        i = Dix.get(dt)
        # prior COMPLETED day = i-1 (D row for dt is the day itself)
        if i is None or i < 20:
            ok.append(False); feats.append([0] * 7); continue
        p1, p2 = D.iloc[i - 1], D.iloc[i - 2]
        a = p1.atr14
        news = 1.0 if (dt.weekday() in (1, 2, 3, 4) and 8 <= dt.day <= 16) else 0.0  # CPI/PPI slot approx
        fomc = 1.0 if str(dt) in FOMC else 0.0
        nfp = 1.0 if (dt.weekday() == 4 and dt.day <= 7) else 0.0
        feats.append([
            (p1.rng / a - 1.0) if a > 0 else 0.0,            # prev-day range vs ATR
            (p1.atr14 / p2.atr14 - 1.0) if p2.atr14 > 0 else 0.0,  # vol trend
            np.sign(p1.ret1) * min(abs(p1.ret1) / 0.01, 2),  # prev-day return (capped)
            dt.weekday() / 4.0 - 0.5,
            news, fomc, nfp,
        ]); ok.append(True)
    F = np.array(feats); day["ok"] = ok
    ev = day[day.ok].reset_index(drop=True); Fe = F[day.ok.values]
    y = ev.pnl.values / DEP                                   # day ROI at 1x

    # ---- policies ----
    def norm(m):
        m = np.asarray(m, dtype=float); return m / m.mean() if m.mean() > 0 else m

    pol = {"A constant 1x": np.ones(len(ev))}
    # B: inverse-vol (prev ATR z vs its trailing median)
    atr_prev = np.array([D.iloc[Dix[d] - 1].atr14 for d in ev.entry_date])
    med = pd.Series(atr_prev).rolling(20, min_periods=5).median().bfill().values
    pol["B inverse-vol"] = norm(np.clip(med / atr_prev, 0.5, 2.0))
    # C: news-day damp (0.5x on CPI-slot/FOMC/NFP days) and news-day BOOST (1.5x)
    newsday = (Fe[:, 4] + Fe[:, 5] + Fe[:, 6]) > 0
    pol["C news-day 0.5x"] = norm(np.where(newsday, 0.5, 1.0))
    pol["C news-day 1.5x"] = norm(np.where(newsday, 1.5, 1.0))
    # D: online ridge on daily ROI, label available only after last_exit
    w = np.zeros(Fe.shape[1] + 1); lr, l2 = 0.05, 1e-3
    pending, mult_ml, trained = [], [], 0
    for i in range(len(ev)):
        t0 = pd.Timestamp(ev.entry_date.iloc[i], tz="UTC")
        pending.sort(key=lambda q: q[0])
        while pending and pending[0][0] <= t0:
            _, xq, yq = pending.pop(0)
            pred = xq @ w
            w -= lr * ((pred - yq) * xq + l2 * w); trained += 1
        x = np.append(Fe[i], 1.0)
        pred = x @ w
        if trained < 30:
            mult_ml.append(1.0)
        else:
            mult_ml.append(0.5 if pred < -0.005 else (1.6 if pred > 0.01 else 1.0))
        pending.append((ev.last_exit.iloc[i], x, y[i]))
    pol["D online-ML tiers"] = norm(mult_ml)

    print(f"\n  policy               meanROI  medROI  Sharpe  maxDD%  worst   best  d>=+5%")
    for nm, m in pol.items():
        r = y * m
        eq = np.cumprod(1 + r); pk = np.maximum.accumulate(eq)
        mdd = ((pk - eq) / pk).max() * 100
        sh = r.mean() / r.std() * np.sqrt(252) if r.std() > 0 else 0
        print(f"  {nm:<20} {r.mean()*100:+6.2f}% {np.median(r)*100:+6.2f}% {sh:6.2f}"
              f"  {mdd:5.1f}% {r.min()*100:+6.1f}% {r.max()*100:+5.1f}%  {(r>=0.05).mean()*100:4.0f}%")
    # ML sanity: correlation of ML mult with realized day ROI (pre-normalization tiers)
    mm = np.array(mult_ml)
    if mm.std() > 0:
        print(f"\n  [D sanity] corr(ML mult, day ROI) = {np.corrcoef(mm, y)[0,1]:+.3f}"
              f"   tier counts: 0.5x={np.sum(mm==0.5)} 1x={np.sum(mm==1.0)} 1.6x={np.sum(mm==1.6)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
