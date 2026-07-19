"""Generalized gold trend/momentum backtest engine + signal library.

One position at a time, long/short, ATR-stop, flip on signal change. A signal is
a +1/-1/0 array aligned so signal[i] is actionable at bar i's CLOSE (0 = hold
the current position). Round-trip transaction cost (spread) charged per fill.

Fill-robust: multi-day horizon, bar-close entries -> slippage is a tiny fraction
of the move (no intraday fill artifact). Mirrors src/zgb_sim/tsmom.py sizing so
it ports to an EA the same way. Keep EA logic in lock-step with simulate_trend().
"""
from __future__ import annotations

import numpy as np
import pandas as pd

PVAL, VMIN, VSTEP = 100.0, 0.01, 0.01   # XAUUSD: $100 PnL per $1 move per lot


def atr(high, low, close, n=14):
    tr = np.maximum(high - low, np.maximum(np.abs(high - np.roll(close, 1)),
                                           np.abs(low - np.roll(close, 1))))
    tr[0] = high[0] - low[0]
    return pd.Series(tr).rolling(n).mean().values


def simulate_trend(bars, signal, sl_atr, risk_pct=2.0, bal0=10_000.0,
                   atr_period=14, cost_pts=30.0, vol_target=False,
                   continuous=False, cost_frac=0.0):
    """Run a long/short trend sim. cost_pts = round-trip spread in POINTS charged
    on each fill (30pt = $0.30). continuous=True drops the lot floor/round so
    P&L = R-multiple x risk x balance (PVAL cancels) — SYMBOL-AGNOSTIC, for
    multi-market portfolio analysis. cost_frac = round-trip cost as a FRACTION of
    the ATR-stop distance (symbol-agnostic cost; e.g. 0.02 = 2% of stop)."""
    c = bars["close"].values; h = bars["high"].values; l = bars["low"].values
    ts = bars["ts"].values
    a = atr(h, l, c, atr_period)
    cost_px = cost_pts * 0.01

    bal = bal0; direction = 0; entry = 0.0; sl = 0.0; lots = 0.0
    deals = []; eqpk = bal0; dd = 0.0

    cur_sl_dist = [1.0]   # latest stop distance (for symbol-agnostic frac cost)

    def close_pos(px, t):
        nonlocal bal, direction, deals, eqpk, dd
        pnl = direction * (px - entry) * lots * PVAL
        pnl -= cost_px * lots * PVAL                                  # spread cost (points)
        pnl -= cost_frac * cur_sl_dist[0] * lots * PVAL               # frac-of-stop cost
        bal += pnl; deals.append((t, pnl))
        eqpk = max(eqpk, bal); dd = max(dd, (eqpk - bal) / eqpk * 100 if eqpk > 0 else 0.0)

    eq_ts = []; eq_val = []   # mark-to-market equity per bar (balance + floating)
    start = max(atr_period + 1, 1)
    for i in range(start, len(c)):
        if direction != 0:
            if direction == 1 and l[i] <= sl: close_pos(sl, ts[i]); direction = 0
            elif direction == -1 and h[i] >= sl: close_pos(sl, ts[i]); direction = 0
        tgt = int(signal[i]) if not np.isnan(signal[i]) else 0
        if tgt != 0 and tgt != direction and not np.isnan(a[i]) and a[i] > 0:
            if direction != 0: close_pos(c[i], ts[i])
            entry = c[i]; sl = entry - tgt * sl_atr * a[i]; sl_dist = abs(entry - sl)
            raw = risk_pct / 100.0 * bal / (sl_dist * PVAL)
            lots = raw if continuous else max(VMIN, round(raw / VSTEP) * VSTEP)
            cur_sl_dist[0] = sl_dist
            direction = tgt
        floating = direction * (c[i] - entry) * lots * PVAL if direction != 0 else 0.0
        eq_ts.append(ts[i]); eq_val.append(bal + floating)
    if direction != 0:
        close_pos(c[-1], ts[-1])

    npv = bal - bal0
    g = sum(p for _, p in deals if p > 0); ls = -sum(p for _, p in deals if p < 0)
    return dict(np=npv, dd_pct=dd, pf=(g / ls if ls > 0 else float("inf")),
                ndd=(npv / (dd / 100 * eqpk) if dd > 0 else 0.0),
                n=len(deals), deals=deals, final=bal,
                equity_ts=np.array(eq_ts), equity=np.array(eq_val))


def simulate_trend_open(bars, signal, sl_atr, risk_pct=2.0, bal0=10_000.0,
                        atr_period=14, cost_pts=30.0):
    """EA-REALITY variant of simulate_trend: the signal fires at bar i's CLOSE
    but the ENTRY fills at bar i+1's OPEN — which is what an EA actually gets
    (incl. W1 weekend gaps and H4 boundary gaps). The close-entry engine
    overstates gold TSMOM NP by ~30-50% (GoldBook pre-live audit 2026-07-19:
    W1 leg +26% close-entry vs +9% open-entry vs +7.5% realistic tester).
    USE THIS for any go-live validation; keep simulate_trend for ranking only
    (ordering is similar, levels are not)."""
    c = bars["close"].values; h = bars["high"].values; l = bars["low"].values
    o = bars["open"].values; ts = bars["ts"].values
    a = atr(h, l, c, atr_period)
    cost_px = cost_pts * 0.01
    bal = bal0; d = 0; entry = sl = lots = 0.0
    pend = 0; pend_sl = 0.0
    deals = []; eq_ts = []; eq_val = []
    for i in range(max(atr_period + 1, 1), len(c)):
        if pend != 0:                                     # fill at THIS bar's open
            if d != 0:
                pnl = d * (o[i] - entry) * lots * PVAL - cost_px * lots * PVAL
                bal += pnl; deals.append((ts[i], pnl))
            entry = o[i]; sl = entry - pend * pend_sl
            lots = risk_pct / 100.0 * bal / (pend_sl * PVAL)
            d = pend; pend = 0
        if d != 0 and ((d == 1 and l[i] <= sl) or (d == -1 and h[i] >= sl)):
            pnl = d * (sl - entry) * lots * PVAL - cost_px * lots * PVAL
            bal += pnl; deals.append((ts[i], pnl)); d = 0
        tgt = int(signal[i]) if not np.isnan(signal[i]) else 0
        if tgt != 0 and tgt != d and not np.isnan(a[i]) and a[i] > 0:
            pend = tgt; pend_sl = sl_atr * a[i]
        eq_ts.append(ts[i])
        eq_val.append(bal + (d * (c[i] - entry) * lots * PVAL if d != 0 else 0.0))
    if d != 0:
        pnl = d * (c[-1] - entry) * lots * PVAL
        bal += pnl; deals.append((ts[-1], pnl))
    npv = bal - bal0
    g = sum(p for _, p in deals if p > 0); ls = -sum(p for _, p in deals if p < 0)
    return dict(np=npv, pf=(g / ls if ls > 0 else float("inf")), n=len(deals),
                deals=deals, final=bal,
                equity_ts=np.array(eq_ts), equity=np.array(eq_val))


# ---------- signal library (return +1/-1/0 array aligned to bar i close) ----------
def sig_tsmom(close, N):
    """Time-series momentum: sign(close[i] - close[i-N])."""
    s = np.zeros(len(close))
    s[N:] = np.sign(close[N:] - close[:-N])
    return s


def sig_macross(close, fast, slow):
    """MA crossover: sign(SMA_fast - SMA_slow). Continuous long/short state."""
    sf = pd.Series(close).rolling(fast).mean().values
    ss = pd.Series(close).rolling(slow).mean().values
    s = np.sign(sf - ss)
    s[np.isnan(sf) | np.isnan(ss)] = 0.0
    return s


def sig_ema_cross(close, fast, slow):
    sf = pd.Series(close).ewm(span=fast, adjust=False).mean().values
    ss = pd.Series(close).ewm(span=slow, adjust=False).mean().values
    s = np.sign(sf - ss)
    return s


def sig_meanrev(close, N):
    """Mean-reversion: fade the deviation from SMA(N). Short above the mean, long
    below — flips (exits) when price crosses back through the MA. The structural
    OPPOSITE of trend; works on range-bound markets (FX majors) where trend fails."""
    sm = pd.Series(close).rolling(N).mean().values
    s = -np.sign(close - sm)
    s[np.isnan(sm)] = 0.0
    return s


def sig_donchian(high, low, close, N):
    """Donchian breakout channel: +1 once close > prior-N-bar high (stay long until
    close < prior-N-bar low), mirrored short. 0 = hold current position."""
    n = len(close)
    s = np.zeros(n)
    hh = pd.Series(high).rolling(N).max().shift(1).values   # prior N-bar high
    ll = pd.Series(low).rolling(N).min().shift(1).values
    for i in range(n):
        if np.isnan(hh[i]) or np.isnan(ll[i]):
            s[i] = 0.0
        elif close[i] >= hh[i]:
            s[i] = 1.0
        elif close[i] <= ll[i]:
            s[i] = -1.0
        else:
            s[i] = 0.0   # inside channel -> hold
    return s


def per_year(deals):
    by = {}
    for t, p in deals:
        y = pd.Timestamp(t).year
        by[y] = by.get(y, 0.0) + p
    return by
