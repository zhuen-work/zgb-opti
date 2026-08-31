"""Capital / ROI / drawdown reporting layer for frozen UEP_v1 (and any
compatible trade CSV). REPORTING ONLY — no strategy logic, parameters,
protocol, or holdout discipline is touched; the frozen engine module is
imported read-only to recompute per-trade stop distances (4xATR14-prior, the
frozen convention) and bar-close mark-to-market equity.

Symbol economics: MEASURED project values (Phase 0 deal-math validated):
USD 1.00 per point per 1.0 lot; volume min/step 0.01, max 100; margin =
contract 100 oz x price / leverage (default 1:500, the tester setting).

All outputs are labeled HISTORICAL / SIMULATED. Nothing here is a forecast;
per the RFG tournament, return magnitude is not decision-grade.

CLI:
  python scripts/fresh_capital_report.py --capital 10000
  python scripts/fresh_capital_report.py --capital 10000 --lot 0.10
  python scripts/fresh_capital_report.py --capital 10000 --risk-pct 0.5
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "output" / "fresh_research" / "capital"
OUT.mkdir(parents=True, exist_ok=True)

USD_PER_PT_PER_LOT = 1.0          # measured (deal-math, Phase 0)
VOL_MIN, VOL_MAX, VOL_STEP = 0.01, 100.0, 0.01
CONTRACT_OZ = 100.0
SEED = 20260831
MONTHS_HIST = None                # computed from data


# ---------------------------------------------------------------- sizing
def normalize_volume(v: float) -> float:
    """Exactly as MT5 floors to step, clamped to [min, max]; below min -> 0."""
    nv = np.floor(v / VOL_STEP + 1e-9) * VOL_STEP
    nv = min(nv, VOL_MAX)
    return round(nv, 2) if nv >= VOL_MIN else 0.0


def size_trades(tr: pd.DataFrame, capital: float, lot: float | None,
                risk_pct: float | None) -> pd.DataFrame:
    """Adds lots_raw, lots, usd columns; risk sizing compounds on equity."""
    t = tr.copy()
    if lot is not None:
        t["lots_raw"] = lot
        t["lots"] = normalize_volume(lot)
        t["usd"] = t.pnl_pts * t.lots * USD_PER_PT_PER_LOT
        return t
    eq = capital
    raws, lots, usds = [], [], []
    for _, r in t.iterrows():
        risk_usd = eq * risk_pct / 100.0
        raw = risk_usd / (r.stop_dist_pts * USD_PER_PT_PER_LOT)
        v = normalize_volume(raw)
        usd = r.pnl_pts * v * USD_PER_PT_PER_LOT
        raws.append(raw); lots.append(v); usds.append(usd)
        eq += usd
    t["lots_raw"] = raws; t["lots"] = lots; t["usd"] = usds
    return t


# ---------------------------------------------------------------- metrics
def drawdown_episodes(curve: pd.Series) -> pd.DataFrame:
    peak = curve.cummax()
    dd = peak - curve
    rows = []
    in_dd = False
    for ts, v in dd.items():
        if v > 1e-9 and not in_dd:
            in_dd = True
            start = ts; trough = ts; depth = v
        elif in_dd:
            if v > depth:
                depth = v; trough = ts
            if v <= 1e-9:
                rows.append(dict(start=start, trough=trough, recovery=ts,
                                 dd_usd=depth,
                                 dd_pct=depth / peak.loc[start] * 100,
                                 days=(ts - start).days))
                in_dd = False
    if in_dd:
        rows.append(dict(start=start, trough=trough, recovery=pd.NaT,
                         dd_usd=depth, dd_pct=depth / peak.loc[start] * 100,
                         days=(curve.index[-1] - start).days))
    if not rows:
        return pd.DataFrame(columns=["start", "trough", "recovery", "dd_usd",
                                     "dd_pct", "days"])
    return pd.DataFrame(rows).sort_values("dd_usd", ascending=False)


def full_metrics(t: pd.DataFrame, capital: float, m2m: pd.Series | None) -> dict:
    n_skipped = int((t.lots <= 0).sum())
    t = t[t.lots > 0].reset_index(drop=True)  # below-VOL_MIN trades never execute
    if not len(t):
        return (dict(starting_capital=capital, ending_equity=capital,
                     net_profit_usd=0.0, roi_pct=0.0, trade_count=0,
                     trades_skipped_below_min_lot=n_skipped,
                     note="no executable trades at this sizing"),
                pd.Series(dtype=float), drawdown_episodes(pd.Series(dtype=float)),
                pd.Series(dtype=float))
    usd = t.usd.to_numpy()
    bal = pd.Series(capital + np.cumsum(usd),
                    index=pd.to_datetime(t.exit_ts))
    months = (bal.index[-1] - pd.to_datetime(t.entry_ts).iloc[0]).days / 30.44
    peak = bal.cummax()
    dd_usd = float((peak - bal).max())
    dd_pct = float(((peak - bal) / peak).max() * 100)
    eps = drawdown_episodes(bal)
    top = eps.iloc[0] if len(eps) else None
    wins = usd[usd > 0]; losses = usd[usd < 0]
    streaks = np.sign(usd)
    maxw = maxl = cw = cl = 0
    for s in streaks:
        cw = cw + 1 if s > 0 else 0
        cl = cl + 1 if s < 0 else 0
        maxw = max(maxw, cw); maxl = max(maxl, cl)
    mret = bal.resample("MS").last()
    mstart = mret.shift(1).fillna(capital)
    mpct = ((mret - mstart) / mstart * 100).dropna()
    end_eq = float(bal.iloc[-1])
    roi = (end_eq / capital - 1) * 100
    years = months / 12
    out = dict(
        period_start=str(pd.to_datetime(t.entry_ts).iloc[0].date()),
        period_end=str(bal.index[-1].date()),
        total_days=int((bal.index[-1] - pd.to_datetime(t.entry_ts).iloc[0]).days),
        total_months=round(months, 1),
        starting_capital=capital, ending_equity=round(end_eq, 2),
        net_profit_usd=round(end_eq - capital, 2), roi_pct=round(roi, 2),
        cagr_pct=round(((end_eq / capital) ** (1 / years) - 1) * 100, 2)
        if end_eq > 0 else np.nan,
        max_dd_usd_balance=round(dd_usd, 2), max_dd_pct_balance=round(dd_pct, 2),
        max_dd_usd_equity_m2m=round(float((m2m.cummax() - m2m).max()), 2)
        if m2m is not None else None,
        max_dd_pct_equity_m2m=round(float(((m2m.cummax() - m2m) / m2m.cummax()).max() * 100), 2)
        if m2m is not None else None,
        dd_peak_date=str(top.start.date()) if top is not None else None,
        dd_trough_date=str(top.trough.date()) if top is not None else None,
        dd_recovery_date=str(top.recovery.date()) if top is not None and
        pd.notna(top.recovery) else "NOT RECOVERED",
        dd_duration_days=int(top.days) if top is not None else None,
        return_over_dd=round((end_eq - capital) / max(dd_usd, 1e-9), 2),
        recovery_factor=round((end_eq - capital) / max(dd_usd, 1e-9), 2),
        profit_factor=round(float(wins.sum() / -losses.sum()), 3) if len(losses) else np.inf,
        expectancy_usd=round(float(usd.mean()), 2),
        expectancy_pct=round(float(usd.mean() / capital * 100), 4),
        avg_win_usd=round(float(wins.mean()), 2) if len(wins) else 0,
        avg_loss_usd=round(float(losses.mean()), 2) if len(losses) else 0,
        win_rate=round(float((usd > 0).mean()), 3),
        payoff_ratio=round(float(wins.mean() / -losses.mean()), 2)
        if len(wins) and len(losses) else np.nan,
        largest_win=round(float(usd.max()), 2), largest_loss=round(float(usd.min()), 2),
        max_consec_wins=maxw, max_consec_losses=maxl,
        trade_count=len(t), trades_skipped_below_min_lot=n_skipped,
        trades_per_month=round(len(t) / months, 1),
        best_month_pct=round(float(mpct.max()), 2),
        worst_month_pct=round(float(mpct.min()), 2),
        median_month_pct=round(float(mpct.median()), 2),
        positive_month_share=round(float((mpct > 0).mean()), 3),
    )
    return out, bal, eps, mpct


def monte_carlo(t: pd.DataFrame, capital: float, lot: float | None,
                risk_pct: float | None, n_paths=10000) -> dict:
    rng = np.random.default_rng(SEED)
    pts = t.pnl_pts.to_numpy(); stops = t.stop_dist_pts.to_numpy()
    stop_mask = (t.exit_reason == "STOP").to_numpy()
    n = len(pts)
    finals, maxdds, min_eqs = [], [], []
    slip_lv = np.array([0, 17, 38, 74, 117]); slip_p = [0.18, 0.37, 0.25, 0.13, 0.07]
    for _ in range(n_paths):
        keep = rng.random(n) > 0.05
        p = pts[keep] - stop_mask[keep] * rng.choice(slip_lv, keep.sum(), p=slip_p)
        s = stops[keep]
        order = rng.permutation(len(p))
        p, s = p[order], s[order]
        eq = capital; peak = capital; mdd = 0.0; mn = capital
        for i in range(len(p)):
            v = normalize_volume(lot) if lot is not None else \
                normalize_volume(eq * risk_pct / 100.0 / s[i])
            if v <= 0:
                continue
            eq += p[i] * v
            peak = max(peak, eq); mdd = max(mdd, peak - eq); mn = min(mn, eq)
        finals.append(eq); maxdds.append(mdd / capital * 100 if lot is not None
                                         else mdd / peak * 100)
        # DD% base: fixed-lot vs start (non-compounding USD), risk vs peak
        min_eqs.append(mn)
    f = np.array(finals); d = np.array(maxdds); m = np.array(min_eqs)
    roi = (f / capital - 1) * 100
    return dict(
        end_eq={p_: round(float(np.percentile(f, p_)), 0) for p_ in (5, 25, 50, 75, 95)},
        roi={p_: round(float(np.percentile(roi, p_)), 1) for p_ in (5, 25, 50, 75, 95)},
        maxdd_pct={p_: round(float(np.percentile(d, p_)), 1) for p_ in (50, 75, 90, 95, 99)},
        p_end_below_start=round(float((f < capital).mean()), 4),
        p_dd_gt={x: round(float((d > x).mean()), 4) for x in (10, 20, 30, 40, 50)},
        p_equity_le={x: round(float((m <= capital * x / 100).mean()), 4)
                     for x in (90, 80, 70, 50)},
        paths=n_paths, seed=SEED,
        note="HISTORICAL/SIMULATED resampling of the frozen 2023-2026 trade set "
             "with empirical stop-slippage and 5% omission; NOT a forecast.")


def build_trades_with_stops() -> tuple[pd.DataFrame, pd.Series]:
    """Frozen trade set + recomputed stop distances + M2M closes (read-only)."""
    sys.path.insert(0, str(ROOT / "scripts"))
    import fresh_ea_engine as eng
    tr = pd.read_csv(ROOT / "research" / "eas" / "UEP_v1" / "python" /
                     "trades_selected.csv", parse_dates=["entry_ts", "exit_ts"])
    ts_index = pd.Index(eng.M15.ts)
    ei = ts_index.get_indexer(tr.entry_ts)
    assert (ei >= 0).all(), "entry bars must exist in frozen bar data"
    tr["stop_dist_pts"] = 4.0 * eng.ATR14_PRIOR[ei] / 0.01
    closes = eng.M15.set_index("ts").close
    return tr, closes


def m2m_curve(t: pd.DataFrame, closes: pd.Series, capital: float) -> pd.Series:
    """Bar-close mark-to-market equity (genuine, from bars; long-only)."""
    bal = capital
    rows = []
    for _, r in t.iterrows():
        if r.lots <= 0:
            continue
        seg = closes.loc[r.entry_ts:r.exit_ts]
        eq = bal + (seg - r.entry_px) / 0.01 * r.lots * USD_PER_PT_PER_LOT
        rows.append(eq.iloc[:-1])
        bal += r.usd
        rows.append(pd.Series([bal], index=[r.exit_ts]))
    return pd.concat(rows)


def run_model(name, tr, closes, capital, lot=None, risk_pct=None,
              leverage=500.0, mc=True):
    t = size_trades(tr, capital, lot, risk_pct)
    m2m = m2m_curve(t, closes, capital)
    met, bal, eps, mpct = full_metrics(t, capital, m2m)
    met["sizing_model"] = name
    met["max_lots_used"] = float(t.lots.max())
    px = float(tr.entry_px.max())
    met["peak_margin_usd"] = round(t.lots.max() * CONTRACT_OZ * px / leverage, 0)
    met["min_free_margin_usd"] = round(float(m2m.min()) - met["peak_margin_usd"], 0)
    met["margin_flag"] = "OK" if met["min_free_margin_usd"] > 0 else "MARGIN RISK"
    met["vol_raw_vs_norm_max_diff"] = round(float((t.lots_raw - t.lots).abs().max()), 4)
    mc_res = monte_carlo(t, capital, lot, risk_pct) if mc else {}
    return met, bal, eps, mpct, mc_res, t


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--capital", type=float, default=10000.0)
    ap.add_argument("--lot", type=float, default=None)
    ap.add_argument("--risk-pct", type=float, default=None)
    ap.add_argument("--leverage", type=float, default=500.0)
    ap.add_argument("--trades", default=None, help="alternate trade CSV")
    a = ap.parse_args()

    tr, closes = build_trades_with_stops()
    if a.trades:
        tr = pd.read_csv(a.trades, parse_dates=["entry_ts", "exit_ts"])

    if a.lot is not None or a.risk_pct is not None:
        name = f"lot_{a.lot}" if a.lot else f"risk_{a.risk_pct}pct"
        met, bal, eps, mpct, mc_res, _ = run_model(
            name, tr, closes, a.capital, a.lot, a.risk_pct, a.leverage)
        print(json.dumps({**met, "monte_carlo": mc_res}, indent=1, default=str))
        return

    models = [("fixed_0.01", 0.01, None), ("fixed_0.05", 0.05, None),
              ("fixed_0.10", 0.10, None), ("risk_0.25pct", None, 0.25),
              ("risk_0.50pct", None, 0.50), ("risk_1.00pct", None, 1.00)]
    summary, sizing_cmp, mc_rows = [], [], []
    for name, lot, rp in models:
        met, bal, eps, mpct, mc_res, t = run_model(name, tr, closes, a.capital,
                                                   lot, rp, a.leverage)
        summary.append(met)
        sizing_cmp.append(dict(
            sizing_model=name, starting_capital=a.capital,
            ending_capital=met["ending_equity"], roi_pct=met["roi_pct"],
            max_dd_usd=met["max_dd_usd_balance"], max_dd_pct=met["max_dd_pct_balance"],
            return_dd=met["return_over_dd"], worst_month=met["worst_month_pct"],
            best_month=met["best_month_pct"],
            p_dd_gt20=mc_res["p_dd_gt"][20], p_end_below_start=mc_res["p_end_below_start"],
            p_equity_le80=mc_res["p_equity_le"][80], margin_flag=met["margin_flag"]))
        mc_rows.append(dict(sizing_model=name, **{f"end_p{k}": v for k, v in mc_res["end_eq"].items()},
                            **{f"roi_p{k}": v for k, v in mc_res["roi"].items()},
                            **{f"dd_p{k}": v for k, v in mc_res["maxdd_pct"].items()},
                            **{f"p_dd_gt{k}": v for k, v in mc_res["p_dd_gt"].items()},
                            **{f"p_eq_le{k}": v for k, v in mc_res["p_equity_le"].items()}))
        if name == "fixed_0.10":     # canonical detail outputs at the default model
            eps.head(5).to_csv(OUT / "drawdowns.csv", index=False)
            mret = bal.resample("MS").agg(["last"])
            mm = []
            start_eq = a.capital
            for per, g in pd.DataFrame({"usd": t.usd.to_numpy()},
                                        index=pd.to_datetime(t.exit_ts)).groupby(pd.Grouper(freq="MS")):
                if not len(g):
                    continue
                end_eq = start_eq + g.usd.sum()
                w = int((g.usd > 0).sum())
                mm.append(dict(period=str(per.date())[:7], starting_equity=round(start_eq, 2),
                               ending_equity=round(end_eq, 2),
                               net_profit=round(g.usd.sum(), 2),
                               return_pct=round(g.usd.sum() / start_eq * 100, 2),
                               trade_count=len(g), wins=w, losses=len(g) - w))
                start_eq = end_eq
            pd.DataFrame(mm).to_csv(OUT / "monthly_returns.csv", index=False)
            q = pd.DataFrame(mm)
            q["quarter"] = pd.PeriodIndex(q.period, freq="Q").astype(str)
            qq = q.groupby("quarter").agg(starting_equity=("starting_equity", "first"),
                                          ending_equity=("ending_equity", "last"),
                                          net_profit=("net_profit", "sum"),
                                          trade_count=("trade_count", "sum"),
                                          wins=("wins", "sum"), losses=("losses", "sum"))
            qq["return_pct"] = (qq.ending_equity / qq.starting_equity - 1) * 100
            qq.round(2).to_csv(OUT / "quarterly_returns.csv")

    pd.DataFrame(summary).to_csv(OUT / "capital_summary.csv", index=False)
    pd.DataFrame(sizing_cmp).to_csv(OUT / "sizing_comparison.csv", index=False)
    pd.DataFrame(mc_rows).to_csv(OUT / "monte_carlo_capital.csv", index=False)

    # capital required for DD targets (fixed-lot: DD USD is size-linear)
    cap_rows = []
    for name, lot, _ in models[:3]:
        dd_usd = [m for m in summary if m["sizing_model"] == name][0]["max_dd_usd_balance"]
        for tgt in (5, 10, 15, 20, 25, 30):
            cap_rows.append(dict(sizing_model=name, historical_max_dd_usd=dd_usd,
                                 dd_target_pct=tgt,
                                 capital_required=round(dd_usd / (tgt / 100), 0)))
    pd.DataFrame(cap_rows).to_csv(OUT / "capital_required_by_dd_target.csv", index=False)

    cols = ["sizing_model", "net_profit_usd", "roi_pct", "ending_equity",
            "max_dd_usd_balance", "max_dd_pct_balance", "max_dd_pct_equity_m2m",
            "return_over_dd", "win_rate", "profit_factor",
            "worst_month_pct", "best_month_pct", "margin_flag"]
    print("\n=== USD {:.0f} — HISTORICAL/SIMULATED (2023-01..2026-06, frozen UEP_v1) ===".format(a.capital))
    print(pd.DataFrame(summary)[cols].to_string(index=False))
    print("\n=== sizing comparison (incl. seeded 10k-path MC risk) ===")
    print(pd.DataFrame(sizing_cmp).to_string(index=False))


if __name__ == "__main__":
    main()
