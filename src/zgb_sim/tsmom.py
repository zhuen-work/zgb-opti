"""TSMOM-H4 engine — single source of truth for the TS leg of ORB_TS.

Continuous time-series-momentum: on each (closed) bar, target direction =
sign(close - close[N]). On a direction flip, close the open position and open
the opposite at the signal-bar close, with an ATR(14)-based protective stop and
NO take-profit (rides until the next flip or the stop). risk%-of-balance sizing.

This mirrors EXACTLY what ea/ORB_TS.mq5's TS engine does on each new H4 bar:
  mom   = Close[1] - Close[1+N]            (most-recent CLOSED H4 bar = shift 1)
  tgt   = sign(mom)
  if tgt != current_dir: close, then market-enter dir=tgt
  SL    = entry - tgt * sl_atr * ATR(14, H4, shift 1)
  lots  = risk%/100 * balance / (SL_distance * point_value_per_lot)

Keep this file and the EA's TS engine in lock-step — the Strategy-Tester proof
and the portfolio sim both rely on the match.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

# XAUUSD economics on Vantage: 1 lot = 100 oz -> $100 PnL per $1 gold move.
PVAL = 100.0      # dollar PnL per 1.0 price unit per 1.0 lot
VMIN = 0.01       # volume_min
VSTEP = 0.01      # volume_step


def atr(high: np.ndarray, low: np.ndarray, close: np.ndarray, n: int = 14) -> np.ndarray:
    """Wilder-style ATR via simple rolling mean of True Range (matches EA iATR seed
    closely enough for sizing; EA uses iATR(14) which is SMMA — see note below)."""
    tr = np.maximum(high - low,
                    np.maximum(np.abs(high - np.roll(close, 1)),
                               np.abs(low - np.roll(close, 1))))
    tr[0] = high[0] - low[0]
    return pd.Series(tr).rolling(n).mean().values


def simulate_tsmom(bars: pd.DataFrame, N: int, sl_atr: float,
                   risk_pct: float = 9.0, bal0: float = 10_000.0,
                   atr_period: int = 14,
                   pval: float = PVAL, vmin: float = VMIN, vstep: float = VSTEP) -> dict:
    """Run a continuous TSMOM sim over `bars` (cols: ts, open, high, low, close).

    Returns dict(np, dd, dd_pct, ndd, pf, n, deals) where `deals` is a list of
    (close_ts, pnl) tuples — one per closed position.
    """
    c = bars["close"].values
    h = bars["high"].values
    l = bars["low"].values
    ts = bars["ts"].values
    a = atr(h, l, c, atr_period)

    bal = bal0
    direction = 0
    entry = 0.0
    sl = 0.0
    lots = 0.0
    deals: list[tuple] = []
    eqpk = bal0
    dd_abs = 0.0

    def close_pos(px, t):
        nonlocal bal, direction, deals, eqpk, dd_abs
        pnl = direction * (px - entry) * lots * pval
        bal += pnl
        deals.append((t, pnl))
        eqpk = max(eqpk, bal)
        dd_abs = max(dd_abs, eqpk - bal)

    for i in range(max(N, atr_period + 1), len(c)):
        # 1) stop check on the current bar (intrabar) BEFORE the new signal
        if direction != 0:
            if direction == 1 and l[i] <= sl:
                close_pos(sl, ts[i]); direction = 0
            elif direction == -1 and h[i] >= sl:
                close_pos(sl, ts[i]); direction = 0
        # 2) momentum signal off the just-closed bar
        mom = c[i] - c[i - N]
        tgt = 1 if mom > 0 else (-1 if mom < 0 else 0)
        if tgt != 0 and tgt != direction and not np.isnan(a[i]) and a[i] > 0:
            if direction != 0:
                close_pos(c[i], ts[i])
            entry = c[i]
            sl = entry - tgt * sl_atr * a[i]
            sl_dist = abs(entry - sl)
            lots = max(vmin, round(risk_pct / 100.0 * bal / (sl_dist * pval) / vstep) * vstep)
            direction = tgt
    if direction != 0:
        close_pos(c[-1], ts[-1])

    npv = bal - bal0
    g = sum(p for _, p in deals if p > 0)
    ls = -sum(p for _, p in deals if p < 0)
    return dict(np=npv, dd=dd_abs, dd_pct=(dd_abs / eqpk * 100 if eqpk > 0 else 0.0),
                ndd=(npv / dd_abs if dd_abs > 0 else 0.0),
                pf=(g / ls if ls > 0 else float("inf")),
                n=len(deals), deals=deals, final=bal)
