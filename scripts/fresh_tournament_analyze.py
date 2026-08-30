"""Tournament analysis v2 — gauntlet-remediated.

v2: OOS-horizon-STRATIFIED rankings (no cross-horizon MAE comparison);
naive-persistence (VN) deltas as the null to beat; balanced directional
accuracy vs the correct 0.5 null; de-correlated 7-component composite
(rank_rho & exec-stress duplicates removed; family-dispersion reported as a
column); seeded 3-step block bootstrap; frozen-confirm discipline — CONFIRM
metrics are computed ONLY for the mechanically frozen set (top-3 of the 3m
stratum by DEV composite + benchmarks) and written to a separate file; all
other cells' CONFIRM stats are not emitted. Execution stress uses the harsher
all-exit model. PF-bucket calibration counts UNIQUE (family,step,config)
events. Deterministic (seeded); staged writes.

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
DEV_END = "2025-07-01"                      # pre-registered (spec §2)
PF_CAP = 5.0
SLIPS = [17, 38, 74, 117]
COMPLEXITY = {"V0": 1, "VN": 1, "V1": 3, "V2": 3, "V5": 4, "V3": 5, "V4": 6}
RULE_ADD = {"R1": 0, "R2": 1, "R4": 1, "R5": 1, "-": 0}
SEED = 20260830


def cellcol(df):
    return df.method + "|" + df.horizon + "|" + df.rule + "|" + df.objective


def metrics(g: pd.DataFrame) -> pd.Series:
    v = g.dropna(subset=["real_expectancy"])
    pf_p = v.pred_pf.clip(upper=PF_CAP); pf_r = v.real_pf.clip(upper=PF_CAP)
    pos = v[v.pred_expectancy > 0]; neg = v[v.pred_expectancy <= 0]
    hit_p = (pos.real_expectancy > 0).mean() if len(pos) else np.nan
    hit_n = (neg.real_expectancy <= 0).mean() if len(neg) else np.nan
    dd_ok = v[(v.pred_dd > 0) & (v.real_dd > 0)]
    return pd.Series({
        "steps": len(g), "evaluated": len(v),
        "skip_rate": float((~g.sel_config.str.startswith(("NO_", "WINDOW")) == False).mean())
        if len(g) else 0.0,
        "exp_mae": float((v.pred_expectancy - v.real_expectancy).abs().mean()),
        "exp_nmae": float((v.pred_expectancy - v.real_expectancy).abs().mean()
                          / max(v.real_expectancy.abs().mean(), 1e-9)),
        "pf_mae": float((pf_p - pf_r).abs().mean()),
        "tpm_mape": float(((v.pred_tpm - v.real_tpm).abs() /
                           v.pred_tpm.clip(lower=0.5)).mean()),
        "wr_mae": float((v.pred_wr - v.real_wr).abs().mean()),
        "dd_log_err": float(np.abs(np.log(dd_ok.real_dd.clip(lower=1) /
                                          dd_ok.pred_dd.clip(lower=1))).mean())
        if len(dd_ok) else np.nan,
        "balanced_dir": float(np.nanmean([hit_p, hit_n])),
        "n_pos_pred": int(len(pos)),
        "rank_rho": float(v.rank_rho.mean()),
        "real_exp_mean": float(v.real_expectancy.mean()),
        "real_total_sum": float(v.real_total.sum()),
    })


def per_cell(df: pd.DataFrame) -> pd.DataFrame:
    return df.groupby(["cell", "method", "horizon", "rule", "objective", "oos_h"],
                      as_index=False).apply(metrics, include_groups=False)


def composite(cells: pd.DataFrame) -> pd.DataFrame:
    comp = {"exp_mae": 1, "pf_mae": 1, "tpm_mape": 1, "wr_mae": 1,
            "dd_log_err": 1, "balanced_dir": -1}
    t = cells.copy()
    t["complexity"] = [COMPLEXITY[m] + RULE_ADD[r] for m, r in zip(t.method, t.rule)]
    for c, sgn in comp.items():
        t[f"rk_{c}"] = t[c].rank(ascending=(sgn > 0))
    t["rk_complexity"] = t.complexity.rank()
    rk = [c for c in t.columns if c.startswith("rk_")]
    t["composite"] = t[rk].mean(axis=1)
    return t.sort_values("composite")


def block_boot(dev: pd.DataFrame, cells: list, metric_fn, B=1000, block=3):
    """Seeded circular block bootstrap over step-dates; returns per-cell arrays."""
    rng = np.random.default_rng(SEED)
    dates = sorted(dev.step.unique())
    n = len(dates)
    out = {c: [] for c in cells}
    grp = {(c): dev[dev.cell == c] for c in cells}
    for _ in range(B):
        picks = []
        while len(picks) < n:
            s = rng.integers(0, n)
            picks += [dates[(s + k) % n] for k in range(block)]
        picks = picks[:n]
        for c in cells:
            g = grp[c][grp[c].step.isin(set(picks))]
            out[c].append(metric_fn(g))
    return {c: np.array(v) for c, v in out.items()}


def main() -> None:
    df = pd.read_csv(TOUR / "steps_main2.csv")
    df["cell"] = cellcol(df)
    df["oos_h"] = df.horizon.str.split("/").str[1]
    dev = df[df.step < DEV_END]
    conf = df[df.step >= DEV_END]

    cells = per_cell(dev)
    tables = []
    for h, sub in cells.groupby("oos_h"):
        t = composite(sub)
        t["stratum"] = h
        # naive deltas vs the matched-horizon VN persistence cell
        vn_cell = f"VN|12m/{h}|R1|PERS"
        if (sub.cell == vn_cell).any():
            vn = sub[sub.cell == vn_cell].iloc[0]
            for m in ["exp_mae", "wr_mae", "tpm_mape", "dd_log_err"]:
                t[f"vs_naive_{m}"] = t[m] - float(vn[m])
            t["vs_naive_balanced_dir"] = t["balanced_dir"] - float(vn["balanced_dir"])
        tables.append(t)
    tbl = pd.concat(tables)

    # family generalization: dispersion of per-family exp_mae rank
    fam_rows = []
    for (cell, fam), g in dev.groupby(["cell", "family"]):
        m = metrics(g)
        fam_rows.append(dict(cell=cell, family=fam, exp_mae=m["exp_mae"],
                             balanced_dir=m["balanced_dir"]))
    fam = pd.DataFrame(fam_rows)
    fam["rk"] = fam.groupby("family").exp_mae.rank()
    disp = fam.groupby("cell").rk.std().rename("family_rank_std")
    tbl = tbl.join(disp, on="cell")

    # ---- frozen-confirm discipline ----
    frozen = list(tbl[(tbl.stratum == "3m")].nsmallest(3, "composite").cell)
    bench = ["V0|fixed/3m|R1|S1", "VN|12m/3m|R1|PERS", "VN|fixed/3m|R1|PERS",
             "V3|18m/3m|R1|CV"]           # V3 pre-registered directional candidate
    frozen_set = list(dict.fromkeys(frozen + bench))
    conf_cells = per_cell(conf[conf.cell.isin(frozen_set)])
    conf_cells.insert(0, "frozen_reason",
                      ["DEV_top3" if c in frozen else "benchmark/pre-registered"
                       for c in conf_cells.cell])

    # ---- block bootstrap: key deltas (3m stratum) ----
    def bal(g):
        v = g.dropna(subset=["real_expectancy"])
        pos = v[v.pred_expectancy > 0]; neg = v[v.pred_expectancy <= 0]
        return np.nanmean([(pos.real_expectancy > 0).mean() if len(pos) else np.nan,
                           (neg.real_expectancy <= 0).mean() if len(neg) else np.nan])

    def emae(g):
        v = g.dropna(subset=["real_expectancy"])
        return (v.pred_expectancy - v.real_expectancy).abs().mean()

    key = list(dict.fromkeys(frozen + ["V3|18m/3m|R1|CV", "VN|12m/3m|R1|PERS",
                                       "V0|fixed/3m|R1|S1"]))
    key = [c for c in key if (dev.cell == c).any()]
    bb_e = block_boot(dev, key, emae)
    bb_b = block_boot(dev, key, bal)
    boots = {}
    w = frozen[0] if frozen else key[0]
    for label, other in [("winner_vs_naive_exp_mae", "VN|12m/3m|R1|PERS"),
                         ("winner_vs_V0_exp_mae", "V0|fixed/3m|R1|S1")]:
        if other in bb_e:
            d = bb_e[w] - bb_e[other]
            boots[label] = {"mean": round(float(np.nanmean(d)), 1),
                            "ci90": [round(float(np.nanquantile(d, q)), 1)
                                     for q in (0.05, 0.95)],
                            "p_worse_than_null": round(float((d >= 0).mean()), 3)}
    if "V3|18m/3m|R1|CV" in bb_b and "VN|12m/3m|R1|PERS" in bb_b:
        d = bb_b["V3|18m/3m|R1|CV"] - bb_b["VN|12m/3m|R1|PERS"]
        boots["V3_vs_naive_balanced_dir"] = {
            "mean": round(float(np.nanmean(d)), 3),
            "ci90": [round(float(np.nanquantile(d, q)), 3) for q in (0.05, 0.95)],
            "p_V3_not_better": round(float((d <= 0).mean()), 3)}

    # ---- calibration with unique-event accounting ----
    cal = []
    v = dev.dropna(subset=["real_expectancy"]).copy()
    v["b"] = pd.cut(v.pred_pf.clip(upper=PF_CAP), [0, 1.0, 1.2, 1.4, np.inf],
                    labels=["<1.0", "1.0-1.2", "1.2-1.4", ">1.4"])
    for b, g in v.groupby("b", observed=True):
        uniq = g.drop_duplicates(["family", "step", "sel_config"])
        cal.append(dict(period="DEV", bucket=str(b), rows=len(g),
                        unique_events=len(uniq),
                        share_real_pf_gt1_unique=round(float((uniq.real_pf > 1).mean()), 3),
                        med_real_exp_unique=round(float(uniq.real_expectancy.median()), 1)))
    pd.DataFrame(cal).to_csv(OUT / "methodology_calibration.csv", index=False)

    # ---- execution stress: harsher all-exit model ----
    st_rows = []
    for s in SLIPS:
        d2 = dev.dropna(subset=["real_expectancy"]).copy()
        d2["adj"] = d2.real_expectancy - s          # ALL trades slip (worst case)
        for cell, g in d2.groupby("cell"):
            st_rows.append(dict(cell=cell, slip_pts=s, model="all_exits",
                                mean_real_adj=float(g.adj.mean()),
                                pos_to_neg_fliprate=float(((g.real_expectancy > 0) &
                                                           (g.adj <= 0)).mean())))
    pd.DataFrame(st_rows).to_csv(OUT / "methodology_execution_stress.csv", index=False)

    # views + outputs (staged)
    df.to_csv(OUT / "methodology_predictions.csv", index=False,
              columns=["cell", "family", "step", "sel_config", "pred_expectancy",
                       "pred_pf", "pred_tpm", "pred_wr", "pred_dd", "n_train"])
    df.to_csv(OUT / "methodology_realized.csv", index=False,
              columns=["cell", "family", "step", "sel_config", "real_expectancy",
                       "real_pf", "real_tpm", "real_wr", "real_dd", "n_oos",
                       "real_total"])
    dev.groupby(["cell", "family"], as_index=False)["rank_rho"].mean() \
        .to_csv(OUT / "methodology_rank_stability.csv", index=False)
    tbl.to_csv(OUT / "wfo_tournament.csv", index=False)
    conf_cells.to_csv(OUT / "methodology_confirm_frozen.csv", index=False)

    summary = {
        "n_cells": int(tbl.shape[0]), "dev_end": DEV_END, "seed": SEED,
        "frozen_for_confirm": frozen_set,
        "dev_top5_3m": tbl[tbl.stratum == "3m"].head(5)[
            ["cell", "composite", "exp_mae", "exp_nmae", "balanced_dir",
             "vs_naive_exp_mae", "vs_naive_balanced_dir", "family_rank_std",
             "real_exp_mean"]].round(3).to_dict("records"),
        "dev_top5_1m": tbl[tbl.stratum == "1m"].head(5)[
            ["cell", "composite", "exp_mae", "balanced_dir",
             "vs_naive_exp_mae"]].round(3).to_dict("records"),
        "benchmarks_3m": tbl[tbl.cell.isin(bench)][
            ["cell", "composite", "exp_mae", "exp_nmae", "balanced_dir",
             "real_exp_mean"]].round(3).to_dict("records"),
        "block_bootstrap": boots,
        "confirm_frozen": conf_cells.round(3).to_dict("records"),
    }
    (TOUR / "analysis_summary2.json").write_text(json.dumps(summary, indent=1,
                                                            default=str))
    print(json.dumps(summary, indent=1, default=str))


if __name__ == "__main__":
    main()
