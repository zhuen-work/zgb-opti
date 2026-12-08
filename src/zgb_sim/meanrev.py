"""Daily mean-reversion engine — the high-frequency complement to trend, and the
candidate for MONTHLY consistency (many small frequent wins -> most months green).

Fade z-score extremes back to the mean: when (close-SMA)/rollingStd >= z_entry,
short (or long if <=-z_entry); TARGET = the SMA (revert to mean), STOP = a further
z_stop extension. High win-rate by design; the risk is the occasional trend
breakout that hits the stop. Symbol-agnostic R-sizing (PVAL cancels). Measures
win rate + monthly consistency + TAIL (mean-reversion's worst months matter most).
"""
from __future__ import annotations
import numpy as np, pandas as pd

PVAL = 100.0


def simulate_meanrev(bars, ma_period=20, z_entry=2.0, z_stop=3.5,
                     risk_pct=1.0, bal0=10_000.0, cost_frac=0.05, max_hold=20):
    c = bars["close"].values; h = bars["high"].values; l = bars["low"].values
    ts = bars["ts"].values
    sma = pd.Series(c).rolling(ma_period).mean().values
    std = pd.Series(c).rolling(ma_period).std().values

    bal = bal0; pos = 0; entry = tgt = stop = lots = 0.0; held = 0
    deals = []; eqpk = bal0; dd = 0.0; wins = 0; eq_ts = []; eq_val = []

    def close_at(px, t):
        nonlocal bal, pos, deals, eqpk, dd, wins
        pnl = pos * (px - entry) * lots * PVAL - cost_frac * abs(entry - stop) * lots * PVAL
        bal += pnl; deals.append((t, pnl))
        if pnl > 0: wins += 1
        eqpk = max(eqpk, bal); dd = max(dd, (eqpk - bal) / eqpk * 100 if eqpk > 0 else 0.0)
        pos = 0

    for i in range(ma_period + 2, len(c)):
        if pos != 0:
            held += 1
            hit_stop = (pos == 1 and l[i] <= stop) or (pos == -1 and h[i] >= stop)
            hit_tgt  = (pos == 1 and h[i] >= tgt)  or (pos == -1 and l[i] <= tgt)
            if hit_stop:   close_at(stop, ts[i])     # conservative: stop first if both
            elif hit_tgt:  close_at(tgt, ts[i])
            elif held >= max_hold: close_at(c[i], ts[i])   # time stop
        if pos == 0 and not np.isnan(std[i]) and std[i] > 0:
            z = (c[i] - sma[i]) / std[i]
            if abs(z) >= z_entry:
                pos = -1 if z > 0 else 1                  # fade the extreme
                entry = c[i]; tgt = sma[i]
                stop = sma[i] + np.sign(z) * z_stop * std[i]
                sl_dist = abs(entry - stop)
                lots = risk_pct / 100.0 * bal / (sl_dist * PVAL) if sl_dist > 0 else 0.0
                held = 0
        floating = pos * (c[i] - entry) * lots * PVAL if pos != 0 else 0.0
        eq_ts.append(ts[i]); eq_val.append(bal + floating)
    if pos != 0: close_at(c[-1], ts[-1])

    npv = bal - bal0
    g = sum(p for _, p in deals if p > 0); ls = -sum(p for _, p in deals if p < 0)
    return dict(np=npv, dd_pct=dd, pf=(g / ls if ls > 0 else float("inf")), n=len(deals),
                winrate=(wins / len(deals) if deals else 0.0), deals=deals,
                equity_ts=np.array(eq_ts), equity=np.array(eq_val))
