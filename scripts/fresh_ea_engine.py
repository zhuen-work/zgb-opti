"""SPEC -> Python implementation of UEP_v1 / DLR_v1 / PDC_v1.

Implements specs/EA_COMMON_EXECUTION_SPEC.md + per-EA specs, independently of
any legacy engine and of the MQL5 code (parity target is the SPEC).
Bar-basis conventions: signal at close of bar t -> entry at open of bar t+1;
protective stop active from the entry bar (server-side semantics); time exit
at open of bar entry+holdBars; Friday cutoff at first open >= 23:30 Fri;
entry gates per common spec. Track-A cost 38 pt charged at exit.

Importable: build_trades(ea, params) -> DataFrame.
"""
from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from zgb_sim.holdout_guard import enforce_frame  # noqa: E402

PT = 0.01
COST = 38.0

_df = pd.read_parquet(ROOT / "output" / "sim_cache" / "bars_XAUUSD_M15.parquet")
_df = enforce_frame(_df, source="ea_engine").sort_values("ts").reset_index(drop=True)
M15 = _df[_df.ts >= "2023-01-01"].reset_index(drop=True)
C = M15.close.to_numpy(); O = M15.open.to_numpy()
H = M15.high.to_numpy(); L = M15.low.to_numpy()
TS = M15.ts
HR = M15.ts.dt.hour.to_numpy(); MIN = M15.ts.dt.minute.to_numpy()
DOW = M15.ts.dt.dayofweek.to_numpy()
DATE = M15.ts.dt.date.to_numpy()
N = len(M15)
TR = np.maximum(H - L, np.maximum(abs(H - np.roll(C, 1)), abs(L - np.roll(C, 1))))
TR[0] = H[0] - L[0]
# causal ATR14 for a decision at bar i: mean TR of bars i-14..i-1
ATR14_PRIOR = pd.Series(TR).rolling(14).mean().shift(1).to_numpy()
_pdl = M15.assign(dd=DATE).groupby("dd").low.min().shift(1)
_pdh = M15.assign(dd=DATE).groupby("dd").high.max().shift(1)
PDL_M = dict(_pdl.items()); PDH_M = dict(_pdh.items())


def _entry_allowed(i: int) -> bool:
    """Common-spec entry gates evaluated at the ENTRY bar i."""
    t_min = HR[i] * 60 + MIN[i]
    if t_min >= 23 * 60 + 45 or t_min <= 1 * 60 + 15:
        return False
    if DOW[i] == 4 and t_min >= 20 * 60:
        return False
    return True


def _signals_uep(p):
    zlen = p["zLen"]
    m = pd.Series(C).rolling(zlen).mean().to_numpy()
    s = pd.Series(C).rolling(zlen).std().to_numpy()
    z = (C - m) / s
    ev = (z > p["zThr"]) & (np.roll(z, 1) <= p["zThr"])
    ev[:zlen + 1] = False
    return ev


def _signals_dlr(p):
    ev = (O - C) > p["kATR"] * ATR14_PRIOR
    ev &= ~np.isnan(ATR14_PRIOR)
    if p.get("usePDL", True):
        seen = set()
        for i in range(1, N):
            d = DATE[i]
            pl = PDL_M.get(d)
            if pl is None or np.isnan(pl) or d in seen:
                continue
            if C[i] < pl and C[i - 1] >= pl:
                seen.add(d)
                ev[i] = True
    return ev


def _signals_pdc(p):
    ev = np.zeros(N, bool)
    seen = set()
    buf = p.get("bufATR", 0.0)
    for i in range(1, N):
        d = DATE[i]
        ph = PDH_M.get(d)
        if ph is None or np.isnan(ph) or d in seen:
            continue
        b = buf * (ATR14_PRIOR[i] if not np.isnan(ATR14_PRIOR[i]) else 0.0)
        if C[i] > ph + b and C[i - 1] <= ph + b:
            seen.add(d)
            ev[i] = True
    return ev


SIGNALS = {"UEP_v1": _signals_uep, "DLR_v1": _signals_dlr, "PDC_v1": _signals_pdc}


def build_trades(ea: str, p: dict) -> pd.DataFrame:
    ev = SIGNALS[ea](p)
    hold = int(p["holdBars"]); satr = float(p["stopATR"])
    trades = []
    i = 0
    in_pos = False
    e_i = 0; e_px = 0.0; stop = np.nan
    while i < N - 1:
        if not in_pos:
            if ev[i] and _entry_allowed(i + 1) and not np.isnan(ATR14_PRIOR[i + 1]):
                e_i = i + 1
                e_px = O[e_i]
                stop = e_px - satr * ATR14_PRIOR[e_i]
                in_pos = True
                # stop can fire on the entry bar itself (server-side attach)
                if L[e_i] <= stop:
                    trades.append((TS.iloc[e_i], TS.iloc[e_i], e_px, stop,
                                   (stop - e_px) / PT - COST, "STOP", 0))
                    in_pos = False
                i = e_i
        else:
            i += 1
            if i >= N:
                break
            t_min = HR[i] * 60 + MIN[i]
            if DOW[i] == 4 and t_min >= 23 * 60 + 30:
                trades.append((TS.iloc[e_i], TS.iloc[i], e_px, O[i],
                               (O[i] - e_px) / PT - COST, "FRIDAY", i - e_i))
                in_pos = False
            elif i - e_i >= hold:
                trades.append((TS.iloc[e_i], TS.iloc[i], e_px, O[i],
                               (O[i] - e_px) / PT - COST, "TIME", i - e_i))
                in_pos = False
            elif L[i] <= stop:
                px = min(O[i], stop)
                trades.append((TS.iloc[e_i], TS.iloc[i], e_px, px,
                               (px - e_px) / PT - COST, "STOP", i - e_i))
                in_pos = False
            continue
        i += 1
    return pd.DataFrame(trades, columns=["entry_ts", "exit_ts", "entry_px",
                                         "exit_px", "pnl_pts", "exit_reason",
                                         "bars_held"])


GRIDS = {
    "UEP_v1": [dict(zLen=a, zThr=b, holdBars=c, stopATR=d)
               for a in (64, 96, 128) for b in (2.0, 2.5, 3.0)
               for c in (8, 16, 32) for d in (3.0, 4.0, 5.0)],
    "DLR_v1": [dict(kATR=a, usePDL=u, holdBars=c, stopATR=d)
               for a in (2.0, 2.5, 3.0) for u in (True, False)
               for c in (8, 16, 32) for d in (3.0, 4.0, 5.0)],
    "PDC_v1": [dict(bufATR=a, holdBars=c, stopATR=d)
               for a in (0.0, 0.1) for c in (8, 16, 32) for d in (3.0, 4.0, 5.0)],
}

NUMERIC_DIMS = {
    "UEP_v1": ["zLen", "zThr", "holdBars", "stopATR"],
    "DLR_v1": ["kATR", "holdBars", "stopATR"],
    "PDC_v1": ["bufATR", "holdBars", "stopATR"],
}
