"""MVP step 6 — lightweight RFG-compatible check on shortlisted concepts.

For each shortlisted concept: build the minimal deterministic trade stream
(event -> enter next bar close-basis, exit at horizon; Track-A 38pt cost),
then apply the FROZEN RFG gate on the last 18m of pre-holdout data:
5 sequential folds, 5-day embargo, median fold expectancy > 0.
Also run the gate on 2 neighboring definitions (plateau existence) and report
fold-by-fold values. This is a shortlist screen, not the full validation.

Run: python scripts/fresh_shortlist_rfg_check.py
Out: output/fresh_research/shortlist_rfg_check.csv
"""
from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from zgb_sim.holdout_guard import enforce_frame  # noqa: E402

OUT = ROOT / "output" / "fresh_research"
PT = 0.01
COST = 38.0
EMBARGO = pd.Timedelta(days=5)

df = pd.read_parquet(ROOT / "output" / "sim_cache" / "bars_XAUUSD_M15.parquet")
df = enforce_frame(df, source="rfg_check").sort_values("ts").reset_index(drop=True)
m15 = df[df.ts >= "2023-01-01"].reset_index(drop=True)
C = m15.close.to_numpy(); O = m15.open.to_numpy()
H = m15.high.to_numpy(); L = m15.low.to_numpy()
HR = m15.ts.dt.hour.to_numpy(); MIN = m15.ts.dt.minute.to_numpy()
DATE = m15.ts.dt.date.to_numpy(); N = len(m15)
TS = m15.ts
TR = np.maximum(H - L, np.maximum(abs(H - np.roll(C, 1)), abs(L - np.roll(C, 1))))
ATR14 = pd.Series(TR).rolling(14).mean().to_numpy()
SMA96 = pd.Series(C).rolling(96).mean().to_numpy()
SD96 = pd.Series(C).rolling(96).std().to_numpy()
Z = (C - SMA96) / SD96
dgrp = m15.assign(dd=DATE).groupby("dd")
PDH_M = dict(dgrp.high.max().shift(1).items())
PDL_M = dict(dgrp.low.min().shift(1).items())

DATA_END = m15.ts.max()
GATE_START = DATA_END - pd.DateOffset(months=18)


def day_break(level_map, up=True):
    idx, seen = [], set()
    for i in range(1, N):
        d = DATE[i]
        lv = level_map.get(d)
        if lv is None or np.isnan(lv) or d in seen:
            continue
        if (up and C[i] > lv and C[i - 1] <= lv) or \
           (not up and C[i] < lv and C[i - 1] >= lv):
            seen.add(d); idx.append(i)
    return np.array(idx)


def trades_from(idx, horizon, dirn):
    out = []
    for i in idx:
        if i + horizon >= N:
            continue
        pnl = dirn * (C[i + horizon] - C[i]) / PT - COST
        out.append((TS.iloc[i], TS.iloc[i + horizon], pnl))
    return pd.DataFrame(out, columns=["entry_ts", "exit_ts", "pnl"])


def rfg_gate(tr: pd.DataFrame):
    """FROZEN gate: last 18m, 5 sequential folds, 5-day embargo,
    median fold expectancy > 0."""
    tr = tr[(tr.entry_ts >= GATE_START)]
    edges = pd.date_range(GATE_START, DATA_END, periods=6)
    folds = []
    for a, b in zip(edges[:-1], edges[1:]):
        f = tr[(tr.entry_ts >= a) & (tr.exit_ts < b - EMBARGO)]
        folds.append(round(float(f.pnl.mean()), 1) if len(f) >= 3 else np.nan)
    med = float(np.nanmedian(folds)) if any(f == f for f in folds) else np.nan
    return med, folds, int(len(tr))


CONCEPTS = {
    # concept -> {variant_name: (event_indices, horizon, dirn)}
    "C1_upside_extension (H02)": {
        "z2.5_h16": (np.where((Z > 2.5) & (np.roll(Z, 1) <= 2.5))[0], 16, +1),
        "z2.0_h16": (np.where((Z > 2.0) & (np.roll(Z, 1) <= 2.0))[0], 16, +1),
        "z2.5_h32": (np.where((Z > 2.5) & (np.roll(Z, 1) <= 2.5))[0], 32, +1),
    },
    "C2_downside_reversion (H01+H04)": {
        "spike2.5_h16": (np.where((O - C > 2.5 * ATR14))[0], 16, +1),
        "spike2.0_h16": (np.where((O - C > 2.0 * ATR14))[0], 16, +1),
        "pdl_break_h16": (day_break(PDL_M, up=False), 16, +1),
    },
    "C3_pdh_continuation (H03)": {
        "pdh_h16": (day_break(PDH_M, up=True), 16, +1),
        "pdh_h32": (day_break(PDH_M, up=True), 32, +1),
        "pdh_h8": (day_break(PDH_M, up=True), 8, +1),
    },
    "C4_weekend_discount (H05)": {
        "fri_short": ("FRI", 9, -1),
    },
    "C5_overlap_short (H12)": {
        "ovlp_h12": (np.where((HR == 15) & (MIN == 0))[0], 12, -1),
        "ovlp_h8": (np.where((HR == 15) & (MIN == 0))[0], 8, -1),
    },
}
fri_idx = []
for d, g in m15.assign(dd=DATE).groupby("dd"):
    if pd.Timestamp(d).dayofweek == 4:
        fri_idx.append(g.index[-1])
rows = []
for cname, variants in CONCEPTS.items():
    for vname, (idx, hz, dirn) in variants.items():
        if isinstance(idx, str):
            idx = np.array(fri_idx)
        tr = trades_from(idx, hz, dirn)
        med, folds, n18 = rfg_gate(tr)
        rows.append(dict(concept=cname, variant=vname, n_18m=n18,
                         fold_expectancies=str(folds),
                         median_fold=med,
                         GATE="PASS" if med == med and med > 0 else "FAIL"))
res = pd.DataFrame(rows)
res.to_csv(OUT / "shortlist_rfg_check.csv", index=False)
pd.set_option("display.width", 220)
print(res.to_string(index=False))
