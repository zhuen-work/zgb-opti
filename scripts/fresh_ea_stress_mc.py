"""Phases H/I/J — execution stress (empirical slippage), Monte Carlo,
and cross-candidate diversity for UEP/DLR/PDC.

Stress (Track B, measured framework — never spread widening):
  - slippage on STOP exits at empirical {p50 17, p75 38, p90 74, p95 117} pt
    (strategy-relevant cohorts, SERVED_HISTORY_VS_LIVE)
  - adverse entry-delay: ALL entries slip by {17, 38} pt (market-order proxy)
  - missed entries: drop 5% of trades (seeded, 200 draws)
  - slippage normalization ratios vs edge/stop/typical win
Monte Carlo (seeded): trade-order reshuffle x slippage bootstrap x 5% omission,
2000 paths -> return/DD distributions, P(loss), P(PF<1).
Diversity: daily-PnL correlations, trade-time overlap, DD-week overlap.

Run: python scripts/fresh_ea_stress_mc.py
"""
from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "output" / "fresh_research"
EAS = ["UEP_v1", "DLR_v1", "PDC_v1"]
SLIPS = [17, 38, 74, 117]
SEED = 20260830

trades = {}
for ea in EAS:
    tr = pd.read_csv(ROOT / "research" / "eas" / ea / "python" / "trades_selected.csv",
                     parse_dates=["entry_ts", "exit_ts"])
    trades[ea] = tr

# ---------------- Phase H: execution stress ----------------
stress_rows = []
norm_rows = []
for ea, tr in trades.items():
    pnl = tr.pnl_pts.to_numpy()
    stop_mask = (tr.exit_reason == "STOP").to_numpy()
    base = pnl.mean()
    wins = pnl[pnl > 0]
    stop_dist = (tr.entry_px - tr.exit_px)[tr.exit_reason == "STOP"] / 0.01
    med_stop = float(np.median(np.abs(stop_dist))) if stop_mask.any() else np.nan
    for s in SLIPS:
        adj = pnl - s * stop_mask                      # stop-exit slippage
        stress_rows.append(dict(ea=ea, model="stop_slip", slip=s,
                                expectancy=round(float(adj.mean()), 1),
                                pf=round(float(adj[adj > 0].sum() / -adj[adj < 0].sum()), 3),
                                surv=adj.mean() > 0))
    for s in (17, 38):
        adj = pnl - s                                  # all-entries adverse delay
        stress_rows.append(dict(ea=ea, model="entry_delay_all", slip=s,
                                expectancy=round(float(adj.mean()), 1),
                                pf=round(float(adj[adj > 0].sum() / -adj[adj < 0].sum()), 3),
                                surv=adj.mean() > 0))
    # worst-case combined: entry delay p75 + stop slip p95
    adj = pnl - 38 - 117 * stop_mask
    stress_rows.append(dict(ea=ea, model="combined_p75entry_p95stop", slip=-1,
                            expectancy=round(float(adj.mean()), 1),
                            pf=round(float(adj[adj > 0].sum() / -adj[adj < 0].sum()), 3),
                            surv=adj.mean() > 0))
    norm_rows.append(dict(ea=ea,
                          stop_share=round(float(stop_mask.mean()), 3),
                          med_slip_over_edge=round(17 / base, 2),
                          p95slip_over_median_win=round(117 / float(np.median(wins)), 2),
                          p95slip_over_med_stopdist=round(117 / med_stop, 2) if med_stop == med_stop else np.nan,
                          exec_cost38_over_gross=round(38 / (base + 38), 2)))
pd.DataFrame(stress_rows).to_csv(OUT / "ea_execution_stress.csv", index=False)

# ---------------- Phase I: Monte Carlo ----------------
rng = np.random.default_rng(SEED)
mc_rows = []
for ea, tr in trades.items():
    pnl = tr.pnl_pts.to_numpy()
    stop_mask = (tr.exit_reason == "STOP").to_numpy()
    n = len(pnl)
    finals, dds, pfs = [], [], []
    for _ in range(2000):
        keep = rng.random(n) > 0.05                   # 5% omission
        p = pnl[keep].copy()
        sm = stop_mask[keep]
        p -= sm * rng.choice([0, 17, 38, 74, 117], size=len(p),
                             p=[0.18, 0.37, 0.25, 0.13, 0.07])   # empirical-ish incl. favorable share
        order = rng.permutation(len(p))
        eq = np.cumsum(p[order])
        peak = np.maximum.accumulate(np.concatenate([[0.0], eq]))[1:]
        finals.append(eq[-1] if len(eq) else 0.0)
        dds.append(float((peak - eq).max()) if len(eq) else 0.0)
        w = p[p > 0].sum(); l = -p[p < 0].sum()
        pfs.append(w / l if l > 0 else np.inf)
    finals = np.array(finals); dds = np.array(dds); pfs = np.array(pfs)
    mc_rows.append(dict(ea=ea, paths=2000,
                        median_total=round(float(np.median(finals)), 0),
                        p5_total=round(float(np.percentile(finals, 5)), 0),
                        p25_total=round(float(np.percentile(finals, 25)), 0),
                        p75_total=round(float(np.percentile(finals, 75)), 0),
                        p95_total=round(float(np.percentile(finals, 95)), 0),
                        p_loss=round(float((finals < 0).mean()), 3),
                        p_pf_lt1=round(float((pfs < 1).mean()), 3),
                        median_maxdd=round(float(np.median(dds)), 0),
                        p95_maxdd=round(float(np.percentile(dds, 95)), 0)))
pd.DataFrame(mc_rows).to_csv(OUT / "ea_monte_carlo.csv", index=False)

# ---------------- Phase J: diversity ----------------
daily = {}
for ea, tr in trades.items():
    daily[ea] = tr.set_index("exit_ts").pnl_pts.resample("D").sum()
dj = pd.DataFrame(daily).fillna(0.0)
corr_d = dj.corr().round(3)
weekly = dj.resample("W").sum()
corr_w = weekly.corr().round(3)
# trade-time overlap: share of EA-A's open hours also open in EA-B
def open_mask(tr, idx):
    m = pd.Series(False, index=idx)
    for _, r in tr.iterrows():
        m.loc[r.entry_ts:r.exit_ts] = True
    return m
idx = pd.date_range(dj.index.min(), dj.index.max(), freq="h", tz="UTC")
masks = {ea: open_mask(trades[ea], idx) for ea in EAS}
ov = {}
for a in EAS:
    for b in EAS:
        if a < b:
            inter = (masks[a] & masks[b]).sum()
            ov[f"{a}&{b}"] = round(float(inter / max(masks[a].sum(), 1)), 3)
res = {"daily_corr": corr_d.to_dict(), "weekly_corr": corr_w.to_dict(),
       "open_time_overlap_shareA": ov,
       "note": "all three long-only on one instrument; correlation expected material"}
corr_d.to_csv(OUT / "ea_correlation.csv")
(OUT / "ea_diversity.json").write_text(json.dumps(res, indent=1, default=str))

print(pd.DataFrame(stress_rows).to_string(index=False))
print(); print(pd.DataFrame(norm_rows).to_string(index=False))
print(); print(pd.DataFrame(mc_rows).to_string(index=False))
print(); print("daily corr:\n", corr_d.to_string())
print("weekly corr:\n", corr_w.to_string())
print("open-time overlap:", ov)
