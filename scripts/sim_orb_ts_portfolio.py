"""ORB_TS combined portfolio sim — the 4 ORB (M15) + 4 TS (H4) streams of the
clean-v1 setfile, deal-merged onto ONE continuous $10k base over Feb->Jun 2026.

Validates the combined book AND cross-checks the Strategy-Tester run on the same
window. Risk matches the setfile: ORB 2.25%/stream (9%), TS 0.75%/stream (3%).
ORB models a 30pt spread (live-calibration); TS models no transaction cost.

Output: prints ORB-only / TS-only / COMBINED metrics + weekly-PnL correlation.
"""
from __future__ import annotations

import sys
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "scripts"))

import sim_orb_oos_today as S
from zgb_sim.tick_loader import load_ticks, load_bars, kill_mt5_terminal
from zgb_sim.scalper_v1 import SymbolMeta
from zgb_sim.orb_fast import simulate_fast
from zgb_sim.tsmom import simulate_tsmom

SYMBOL = "XAUUSD"
DEP = 10_000.0
SPREAD = 30
WIN0 = datetime(2026, 2, 1, tzinfo=timezone.utc)
WIN1 = datetime(2026, 6, 6, tzinfo=timezone.utc)
ORB_RISK = 2.25
TS_RISK = 0.75

# ORB_TS streams (must match configs/sets/orb_ts_v1.set)
def _orb_row(rng, sl, rr, htp, fw):
    return dict(range_minutes=rng, fixed_sl_pts=sl, rr_ratio=rr, half_tp_ratio=htp,
                pending_expire_minutes=240, fractal_confirm=True, fractal_width=fw,
                sma_cross_exit=True, sma_cross_fast=8, sma_cross_slow=21,
                daily_target_pct=999.0, daily_loss_pct=999.0)

ORB_STREAMS = [
    _orb_row(90, 400, 4.0, 0.0, 5),   # S1
    _orb_row(60, 550, 4.0, 0.0, 5),   # S2
    _orb_row(90, 550, 4.0, 0.0, 5),   # S3
    _orb_row(90, 400, 3.5, 0.4, 3),   # S4
]
TS_STREAMS = [
    dict(n=10, slx=4.0),   # T1
    dict(n=10, slx=3.5),   # T2
    dict(n=30, slx=4.0),   # T3
    dict(n=27, slx=4.0),   # T4
]


def _utc(t):
    ts = pd.Timestamp(t)
    return ts.tz_localize("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")


def in_win(deals):
    out = []
    for t, p in deals:
        u = _utc(t)
        if WIN0 <= u <= WIN1:
            out.append((u, p))
    return out


def stats(deals):
    ds = sorted(deals, key=lambda x: x[0])
    bal = DEP; pk = DEP; dd_abs = 0.0
    for _, p in ds:
        bal += p; pk = max(pk, bal); dd_abs = max(dd_abs, pk - bal)
    npv = bal - DEP
    g = sum(p for _, p in ds if p > 0)
    ls = -sum(p for _, p in ds if p < 0)
    return dict(np=npv, dd_abs=dd_abs, dd_pct=(dd_abs / pk * 100 if pk > 0 else 0),
                pf=(g / ls if ls > 0 else float("inf")),
                ndd=(npv / dd_abs if dd_abs > 0 else 0), n=len(ds), final=bal)


def weekly_corr(da, db):
    def wk(deals):
        if not deals:
            return pd.Series(dtype=float)
        s = pd.Series([p for _, p in deals], index=[t for t, _ in deals])
        return s.resample("W").sum()
    a, b = wk(da), wk(db)
    idx = a.index.union(b.index)
    a = a.reindex(idx, fill_value=0.0); b = b.reindex(idx, fill_value=0.0)
    if len(a) < 3:
        return float("nan"), len(a)
    return float(np.corrcoef(a.values, b.values)[0, 1]), len(a)


def main():
    print("Loading meta + data (Feb->Jun 2026)...", flush=True)
    _sym, m = S.fetch_meta(SYMBOL, account="sim")
    meta = SymbolMeta(point=m["point"], digits=m["digits"], tick_size=m["tick_size"],
                      tick_value=m["tick_value"], stops_level_pts=m["stops_level"],
                      volume_min=m["volume_min"], volume_max=m["volume_max"],
                      volume_step=m["volume_step"])
    ticks = load_ticks(SYMBOL, WIN0, WIN1)
    mid = (ticks["bid"] + ticks["ask"]) / 2.0; half = SPREAD * 0.01 / 2.0
    ticks = ticks.assign(bid=mid - half, ask=mid + half)
    m1 = load_bars(SYMBOL, "M1", WIN0, WIN1).copy()
    m15 = load_bars(SYMBOL, "M15", WIN0, WIN1).copy()
    for d in (m1, m15):
        d["ts"] = pd.to_datetime(d["ts"], utc=True).astype("datetime64[ns, UTC]")
    h4 = load_bars(SYMBOL, "H4", datetime(2026, 1, 1, tzinfo=timezone.utc), WIN1).copy()
    kill_mt5_terminal()
    h4["ts"] = pd.to_datetime(h4["ts"], utc=True)
    h4 = h4.sort_values("ts").reset_index(drop=True)
    print(f"  ticks={len(ticks):,} M1={len(m1):,} M15={len(m15):,} H4={len(h4):,}", flush=True)

    # ORB streams @ 2.25%
    orb_deals = []
    for r in ORB_STREAMS:
        cfg = S.row_to_cfg(r, "ORB", ORB_RISK)
        res = simulate_fast(ticks, m15, m1, cfg, meta, DEP)
        orb_deals += [(d.ts, d.pnl) for d in res.deals if d.kind != "entry"]
    orb_deals = in_win(orb_deals)

    # TS streams @ 0.75%
    ts_deals = []
    for c in TS_STREAMS:
        run = simulate_tsmom(h4, c["n"], c["slx"], risk_pct=TS_RISK, bal0=DEP)
        ts_deals += run["deals"]
    ts_deals = in_win(ts_deals)

    so, st, sc = stats(orb_deals), stats(ts_deals), stats(orb_deals + ts_deals)
    r, nwk = weekly_corr(orb_deals, ts_deals)

    print("\n" + "=" * 86)
    print(f"  ORB_TS PORTFOLIO  |  {WIN0.date()} -> {WIN1.date()}  |  $10k base, deal-merged")
    print(f"  ORB 4x{ORB_RISK}% (9%) + TS 4x{TS_RISK}% (3%) = 12% gross   [ORB spread={SPREAD}pt; TS no-cost]")
    print("=" * 86)
    hdr = f"  {'Leg':<22}{'NP':>12}{'DD$':>11}{'DD%':>8}{'PF':>7}{'NP/DD$':>8}{'Trades':>8}"
    print(hdr); print("  " + "-" * 84)
    def line(name, s):
        print(f"  {name:<22}{s['np']:>+12,.0f}{s['dd_abs']:>11,.0f}{s['dd_pct']:>7.1f}%"
              f"{s['pf']:>7.2f}{s['ndd']:>8.2f}{s['n']:>8}")
    line("ORB only (M15, 9%)", so)
    line("TS only (H4, 3%)", st)
    line("COMBINED ORB_TS", sc)
    print(f"\n  Weekly-PnL correlation ORB vs TS: r = {r:+.2f} (n={nwk} weeks)")
    print(f"  DD% combined vs ORB-only: {sc['dd_pct']:.1f}% vs {so['dd_pct']:.1f}%  "
          f"(diversification {'helps' if sc['dd_pct'] < so['dd_pct'] else 'no help'})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
