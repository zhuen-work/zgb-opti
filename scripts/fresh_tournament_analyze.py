"""Tournament analysis — calibration, rankings, stability, execution stress.

Consumes steps_*.csv from the harness. DEV = steps < 2025-07-01 (method
comparison); CONFIRM = steps >= 2025-07-01 (frozen evaluation, reported
separately, never used to pick the winner). Emits the required CSVs under
output/fresh_research/ and prints the transparent component tables.

Run: python scripts/fresh_tournament_analyze.py
"""
from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
TOUR = ROOT / "output" / "fresh_research" / "tournament"
OUT = ROOT / "output" / "fresh_research"
DEV_END = "2025-07-01"
SLIPS = [17, 38, 74, 117]
PF_CAP = 5.0

COMPLEXITY = {"V0": 1, "V1": 3, "V2": 3, "V5": 4, "V3": 5, "V4": 6}
RULE_ADD = {"-": 0, "R1": 0, "R2": 1, "R3": 1, "R4": 1, "R5": 1}


def cell_key(df):
    return df.method + "|" + df.horizon + "|" + df.rule + "|" + df.objective


def agg_metrics(g: pd.DataFrame) -> pd.Series:
    v = g.dropna(subset=["real_expectancy"])
    pf_p = v.pred_pf.clip(upper=PF_CAP)
    pf_r = v.real_pf.clip(upper=PF_CAP)
    posp = v[v.pred_expectancy > 0]
    dd_ok = v[(v.pred_dd > 0) & (v.real_dd > 0)]
    return pd.Series({
        "steps": len(g), "evaluated": len(v),
        "no_sel_rate": float((g.sel_config == "NO_SELECTION").mean()),
        "exp_mae": float((v.pred_expectancy - v.real_expectancy).abs().mean()),
        "exp_bias": float((v.pred_expectancy - v.real_expectancy).mean()),
        "pf_mae": float((pf_p - pf_r).abs().mean()),
        "pf_bias": float((pf_p - pf_r).mean()),
        "tpm_mape": float(((v.pred_tpm - v.real_tpm).abs() /
                           v.pred_tpm.clip(lower=0.5)).mean()),
        "wr_mae": float((v.pred_wr - v.real_wr).abs().mean()),
        "dd_log_err": float(np.abs(np.log(dd_ok.real_dd / dd_ok.pred_dd)).mean())
                      if len(dd_ok) else np.nan,
        "dir_hit": float((posp.real_expectancy > 0).mean()) if len(posp) else np.nan,
        "n_pos_pred": int(len(posp)),
        "rank_rho": float(v.rank_rho.mean()),
        "regret_mean": float(v.regret.mean()),
        "real_exp_mean": float(v.real_expectancy.mean()),
        "stop_share": float(v.oos_stop_share.mean()),
    })


def rank_table(cells: pd.DataFrame, extra: dict | None = None) -> pd.DataFrame:
    comp_cols = {"exp_mae": 1, "pf_mae": 1, "tpm_mape": 1, "wr_mae": 1,
                 "dd_log_err": 1, "dir_hit": -1, "rank_rho": -1}
    t = cells.copy()
    ranks = {}
    for c, sgn in comp_cols.items():
        ranks[f"rk_{c}"] = t[c].rank(ascending=(sgn > 0))
    t = t.assign(**ranks)
    t["complexity"] = [COMPLEXITY[m] + RULE_ADD[r]
                       for m, r in zip(t.method, t.rule)]
    t["rk_complexity"] = t.complexity.rank()
    if extra:
        for name, series in extra.items():
            t[name] = series
            t[f"rk_{name}"] = t[name].rank()
    rk_cols = [c for c in t.columns if c.startswith("rk_")]
    t["composite"] = t[rk_cols].mean(axis=1)
    return t.sort_values("composite")


def main() -> None:
    df = pd.read_csv(TOUR / "steps_main.csv")
    df["cell"] = cell_key(df)
    dev = df[df.step < DEV_END]
    conf = df[df.step >= DEV_END]

    # required raw views
    pred_cols = ["cell", "method", "horizon", "rule", "objective", "family",
                 "step", "sel_config", "pred_expectancy", "pred_pf", "pred_tpm",
                 "pred_wr", "pred_dd", "n_train"]
    real_cols = ["cell", "family", "step", "sel_config", "real_expectancy",
                 "real_pf", "real_tpm", "real_wr", "real_dd", "n_oos",
                 "real_total", "oos_stop_share"]
    df[pred_cols].to_csv(OUT / "methodology_predictions.csv", index=False)
    df[real_cols].to_csv(OUT / "methodology_realized.csv", index=False)

    # per-cell aggregates (across families), DEV and CONFIRM
    cells_dev = dev.groupby(["cell", "method", "horizon", "rule", "objective"],
                            as_index=False).apply(agg_metrics, include_groups=False)
    cells_conf = conf.groupby(["cell", "method", "horizon", "rule", "objective"],
                              as_index=False).apply(agg_metrics, include_groups=False)

    # execution stress: adjusted realized expectancy = real - slip*stop_share
    stress_rows = []
    for s in SLIPS:
        d2 = dev.dropna(subset=["real_expectancy"]).copy()
        d2["real_adj"] = d2.real_expectancy - s * d2.oos_stop_share
        g = d2.groupby("cell").agg(
            adj_exp_mae=("real_adj", lambda x: np.nan),  # placeholder replaced below
        )
        by = d2.groupby("cell")
        for cell, gg in by:
            flips = float(((gg.real_expectancy > 0) & (gg.real_adj <= 0)).mean())
            stress_rows.append(dict(cell=cell, slip_pts=s,
                                    exp_mae_adj=float((gg.pred_expectancy - gg.real_adj).abs().mean()),
                                    mean_real_adj=float(gg.real_adj.mean()),
                                    pos_to_neg_fliprate=flips))
    stress = pd.DataFrame(stress_rows)
    stress.to_csv(OUT / "methodology_execution_stress.csv", index=False)
    # method re-ranking under stress (uses exp_mae_adj at p75)
    s75 = stress[stress.slip_pts == 38].set_index("cell")["exp_mae_adj"]

    # rank stability view
    dev.groupby(["cell", "family"], as_index=False)["rank_rho"].mean() \
        .to_csv(OUT / "methodology_rank_stability.csv", index=False)

    # calibration buckets (DEV+CONFIRM separately)
    cal_rows = []
    for tag, dd_ in [("DEV", dev), ("CONFIRM", conf)]:
        v = dd_.dropna(subset=["real_expectancy"]).copy()
        v["pf_bucket"] = pd.cut(v.pred_pf.clip(upper=PF_CAP),
                                [0, 1.0, 1.2, 1.4, np.inf],
                                labels=["<1.0", "1.0-1.2", "1.2-1.4", ">1.4"])
        for (cell, b), g in v.groupby(["cell", "pf_bucket"], observed=True):
            cal_rows.append(dict(period=tag, cell=cell, pred_pf_bucket=str(b),
                                 n=len(g),
                                 realized_pf_median=float(g.real_pf.clip(upper=PF_CAP).median()),
                                 realized_exp_median=float(g.real_expectancy.median()),
                                 share_realized_pf_gt1=float((g.real_pf > 1).mean())))
    pd.DataFrame(cal_rows).to_csv(OUT / "methodology_calibration.csv", index=False)

    # main tournament table (DEV ranking + CONFIRM columns joined)
    tbl = rank_table(cells_dev, extra={"exec_stress_mae": cells_dev.cell.map(s75)})
    conf_small = cells_conf.set_index("cell")[["exp_mae", "pf_mae", "dir_hit",
                                               "rank_rho", "real_exp_mean"]]
    conf_small.columns = ["CONF_" + c for c in conf_small.columns]
    tbl = tbl.join(conf_small, on="cell")
    tbl.to_csv(OUT / "wfo_tournament.csv", index=False)

    # weight sensitivity: drop-one-component + 200 random-weight draws
    rk_cols = [c for c in tbl.columns if c.startswith("rk_")]
    base_top3 = set(tbl.nsmallest(3, "composite").cell)
    sens = {"drop_one_top3_overlap": [], "random_w_top1_share": None}
    for c in rk_cols:
        alt = tbl[rk_cols].drop(columns=c).mean(axis=1)
        top3 = set(tbl.assign(alt=alt).nsmallest(3, "alt").cell)
        sens["drop_one_top3_overlap"].append(
            {"dropped": c, "overlap": len(top3 & base_top3)})
    rng = np.random.default_rng(7)
    top1 = []
    for _ in range(200):
        w = rng.dirichlet(np.ones(len(rk_cols)))
        alt = (tbl[rk_cols] * w).sum(axis=1)
        top1.append(tbl.assign(alt=alt).nsmallest(1, "alt").cell.iloc[0])
    sens["random_w_top1_share"] = pd.Series(top1).value_counts(normalize=True) \
        .head(5).round(3).to_dict()

    # multiple-testing bootstrap: DEV winner margin vs best-of-N null
    # resample DEV steps with replacement; how often does the observed winner
    # stay top-3 (stability) and how big is best-of-N luck on exp_mae?
    piv = dev.dropna(subset=["real_expectancy"]).copy()
    piv["err"] = (piv.pred_expectancy - piv.real_expectancy).abs()
    mat = piv.pivot_table(index="step", columns="cell", values="err", aggfunc="mean")
    boot_winner = []
    for _ in range(500):
        smp = mat.sample(len(mat), replace=True, random_state=None)
        boot_winner.append(smp.mean().idxmin())
    winner_stab = pd.Series(boot_winner).value_counts(normalize=True).head(5)

    summary = {
        "n_method_cells": int(tbl.shape[0]),
        "dev_steps_range": [str(dev.step.min()), str(dev.step.max())],
        "confirm_steps_range": [str(conf.step.min()), str(conf.step.max())],
        "dev_top10": tbl.head(10)[["cell", "composite", "exp_mae", "pf_mae",
                                   "dir_hit", "rank_rho", "CONF_exp_mae",
                                   "CONF_dir_hit"]].to_dict("records"),
        "baseline_V0": tbl[tbl.method == "V0"][["cell", "composite", "exp_mae",
                                                "dir_hit", "CONF_exp_mae"]].to_dict("records"),
        "weight_sensitivity": sens,
        "bootstrap_exp_mae_winner_share": winner_stab.round(3).to_dict(),
    }
    (TOUR / "analysis_summary.json").write_text(json.dumps(summary, indent=1, default=str))
    print(json.dumps(summary, indent=1, default=str))


if __name__ == "__main__":
    main()
