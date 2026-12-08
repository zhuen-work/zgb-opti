"""Fractal Breakout (FB) — source of truth for sig + HTP scale-out sim.

Signal: break of the most recent CONFIRMED N-bar swing high/low (stop-and-reverse).
Sim: entry at bar close on flip, ATR(atr_period) stop, ride to the opposite break.
HTP scale-out: at htp_mult x R profit, close htp_frac of the position and move the
stop to BREAKEVEN; the runner rides until the opposite break or the BE stop.
Accounting mirrors trend.simulate_trend EXACTLY; htp_mult<=0 reduces to it.
Mirrored in ea/FB_v1.mq5 — keep in lock-step.
"""
from __future__ import annotations
import numpy as np
from .trend import atr, PVAL


def sig_fb(high, low, close, N):
    """Per-bar breakout direction from confirmed N-bar swings (stop-and-reverse)."""
    n = len(close); sig = np.zeros(n); last_sh = np.nan; last_sl = np.nan; cur = 0
    for i in range(n):
        j = i - N
        if j - N >= 0:
            wh = high[j-N:j+N+1]; wl = low[j-N:j+N+1]
            if high[j] >= wh.max(): last_sh = high[j]
            if low[j]  <= wl.min(): last_sl = low[j]
        if not np.isnan(last_sh) and close[i] > last_sh: cur = +1
        elif not np.isnan(last_sl) and close[i] < last_sl: cur = -1
        sig[i] = cur
    return sig


def fb_sim_htp(bars, sig, sl_atr, htp_mult=0.0, risk_pct=1.0, bal0=10_000.0,
               atr_period=14, cost_pts=30.0, htp_frac=0.5):
    c = bars["close"].values; h = bars["high"].values; l = bars["low"].values
    ts = bars["ts"].values
    a = atr(h, l, c, atr_period)
    cost_px = cost_pts * 0.01

    bal = bal0; direction = 0; entry = 0.0; sl = 0.0; lots = 0.0; r_dist = 1.0
    partial = False
    deals = []; eqpk = bal0; dd = 0.0; eq_ts = []; eq_val = []

    def close_qty(px, t, qty):
        nonlocal bal, deals, eqpk, dd
        pnl = direction * (px - entry) * qty * PVAL - cost_px * qty * PVAL
        bal += pnl; deals.append((t, pnl))
        eqpk = max(eqpk, bal); dd = max(dd, (eqpk - bal) / eqpk * 100 if eqpk > 0 else 0.0)

    start = max(atr_period + 1, 1)
    for i in range(start, len(c)):
        # 1) protective stop (conservative: checked before the partial)
        if direction != 0:
            if direction == 1 and l[i] <= sl:
                close_qty(sl, ts[i], lots); direction = 0; partial = False
            elif direction == -1 and h[i] >= sl:
                close_qty(sl, ts[i], lots); direction = 0; partial = False
        # 2) HTP scale-out -> half off + stop to breakeven
        if direction != 0 and htp_mult > 0 and not partial:
            htp_level = entry + direction * htp_mult * r_dist
            if (direction == 1 and h[i] >= htp_level) or (direction == -1 and l[i] <= htp_level):
                half = lots * htp_frac
                close_qty(htp_level, ts[i], half)
                lots -= half
                sl = entry                      # move runner stop to breakeven
                partial = True
        # 3) flip on opposite breakout (entry at bar close)
        tgt = int(sig[i]) if not np.isnan(sig[i]) else 0
        if tgt != 0 and tgt != direction and not np.isnan(a[i]) and a[i] > 0:
            if direction != 0:
                close_qty(c[i], ts[i], lots)
            entry = c[i]; sl = entry - tgt * sl_atr * a[i]; r_dist = abs(entry - sl)
            lots = risk_pct / 100.0 * bal / (r_dist * PVAL)
            direction = tgt; partial = False
        floating = direction * (c[i] - entry) * lots * PVAL if direction != 0 else 0.0
        eq_ts.append(ts[i]); eq_val.append(bal + floating)
    if direction != 0:
        close_qty(c[-1], ts[-1], lots)

    npv = bal - bal0
    g = sum(p for _, p in deals if p > 0); ls = -sum(p for _, p in deals if p < 0)
    return dict(np=npv, dd_pct=dd, pf=(g / ls if ls > 0 else float("inf")), n=len(deals),
                deals=deals, equity_ts=np.array(eq_ts), equity=np.array(eq_val))


def fb_sim_bracket(bars, sig, sl_atr, rr, htp_ratio=0.0, risk_pct=1.0, bal0=10_000.0,
                   atr_period=14, cost_pts=30.0, htp_frac=0.5, min_stop_pts=0.0,
                   sl_pct=0.0):
    """ORB-style HTP: each NEW breakout opens a bracket. STOP MODE:
      sl_pct>0  -> FIXED % of entry price (sl_dist = sl_pct% x entry) — STABLE,
                   regime-robust, no ATR variance. (recommended)
      else      -> sl_dist = max(sl_atr x ATR, min_stop_pts).
    full TP = rr x SL_dist; (htp_ratio>0) half off at htp_ratio x full-TP (COMMON
    SL). Exit at TP / SL / opposite-breakout flip. One bracket per breakout."""
    c = bars["close"].values; h = bars["high"].values; l = bars["low"].values
    ts = bars["ts"].values
    a = atr(h, l, c, atr_period)
    cost_px = cost_pts * 0.01

    bal = bal0; direction = 0; entry = 0.0; sl = 0.0; tp = 0.0; tp_half = 0.0
    lots = 0.0; half_done = False; prev_sig = 0
    deals = []; eqpk = bal0; dd = 0.0; eq_ts = []; eq_val = []

    def close_qty(px, t, qty):
        nonlocal bal, deals, eqpk, dd
        pnl = direction * (px - entry) * qty * PVAL - cost_px * qty * PVAL
        bal += pnl; deals.append((t, pnl))
        eqpk = max(eqpk, bal); dd = max(dd, (eqpk - bal) / eqpk * 100 if eqpk > 0 else 0.0)

    start = max(atr_period + 1, 1)
    for i in range(start, len(c)):
        cur = int(sig[i]) if not np.isnan(sig[i]) else 0
        if direction != 0:
            if (direction == 1 and l[i] <= sl) or (direction == -1 and h[i] >= sl):
                close_qty(sl, ts[i], lots); direction = 0          # stop (conservative first)
            else:
                if htp_ratio > 0 and not half_done and \
                   ((direction == 1 and h[i] >= tp_half) or (direction == -1 and l[i] <= tp_half)):
                    half = lots * htp_frac; close_qty(tp_half, ts[i], half); lots -= half; half_done = True
                if direction != 0 and ((direction == 1 and h[i] >= tp) or (direction == -1 and l[i] <= tp)):
                    close_qty(tp, ts[i], lots); direction = 0       # full TP
        is_trans = (cur != prev_sig and cur != 0)                  # fresh breakout event
        if is_trans and cur != direction and not np.isnan(a[i]) and a[i] > 0:
            if direction != 0:
                close_qty(c[i], ts[i], lots)                       # opposite-breakout flip
            entry = c[i]
            sl_dist = (sl_pct / 100.0 * entry) if sl_pct > 0 else max(sl_atr * a[i], min_stop_pts * 0.01)
            sl = entry - cur * sl_dist
            tp = entry + cur * rr * sl_dist; tp_half = entry + cur * htp_ratio * rr * sl_dist
            lots = risk_pct / 100.0 * bal / (sl_dist * PVAL); direction = cur; half_done = False
        floating = direction * (c[i] - entry) * lots * PVAL if direction != 0 else 0.0
        eq_ts.append(ts[i]); eq_val.append(bal + floating); prev_sig = cur
    if direction != 0:
        close_qty(c[-1], ts[-1], lots)

    npv = bal - bal0
    g = sum(p for _, p in deals if p > 0); ls = -sum(p for _, p in deals if p < 0)
    return dict(np=npv, dd_pct=dd, pf=(g / ls if ls > 0 else float("inf")), n=len(deals),
                deals=deals, equity_ts=np.array(eq_ts), equity=np.array(eq_val))
