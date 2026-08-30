"""Window-alignment + start-date robustness (spec §8).

For each variant run (anchor offset +7/+14 days; first step 2024-04/2024-07),
recompute the DEV component metrics per cell and compare the top-10 ordering
against the main run. Emits output/fresh_research/methodology_window_sensitivity.csv.

Run: python scripts/fresh_tournament_sensitivity.py
"""
from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
TOUR = ROOT / "output" / "fresh_research" / "tournament"
OUT = ROOT / "output" / "fresh_research"
DEV_END = "2025-07-01"


def cell_metrics(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df["cell"] = df.method + "|" + df.horizon + "|" + df.rule + "|" + df.objective
    dev = df[(df.step < DEV_END)].dropna(subset=["real_expectancy"])
    rows = []
    for cell, g in dev.groupby("cell"):
        posp = g[g.pred_expectancy > 0]
        negp = g[g.pred_expectancy <= 0]
        bal = np.nanmean([
            (posp.real_expectancy > 0).mean() if len(posp) else np.nan,
            (negp.real_expectancy <= 0).mean() if len(negp) else np.nan])
        rows.append(dict(cell=cell,
                         exp_mae=float((g.pred_expectancy - g.real_expectancy).abs().mean()),
                         wr_mae=float((g.pred_wr - g.real_wr).abs().mean()),
                         tpm_mape=float(((g.pred_tpm - g.real_tpm).abs() /
                                         g.pred_tpm.clip(lower=0.5)).mean()),
                         balanced_dir=float(bal), n=len(g)))
    return pd.DataFrame(rows)


def main() -> None:
    main_m = cell_metrics(pd.read_csv(TOUR / "steps_main2.csv"))
    base_rank = main_m.set_index("cell").exp_mae.rank()
    base_top10 = set(main_m.nsmallest(10, "exp_mae").cell)
    base_dir_top5 = set(main_m.nlargest(5, "balanced_dir").cell)

    rows = []
    for tag in ["off7b", "off14b", "start2b", "start3b"]:
        p = TOUR / f"steps_{tag}.csv"
        if not p.exists():
            rows.append(dict(variant=tag, status="MISSING"))
            continue
        m = cell_metrics(pd.read_csv(p))
        j = m.set_index("cell")
        rho = float(base_rank.corr(j.exp_mae.rank(), method="spearman"))
        top10 = set(m.nsmallest(10, "exp_mae").cell)
        dir5 = set(m.nlargest(5, "balanced_dir").cell)
        rows.append(dict(variant=tag, status="OK",
                         exp_mae_rank_spearman_vs_main=round(rho, 3),
                         top10_overlap_expmae=len(top10 & base_top10),
                         top5_overlap_balanced_dir=len(dir5 & base_dir_top5),
                         v3_balanced_dir=round(float(j.loc["V3|18m/3m|R1|CV", "balanced_dir"]), 3)
                         if "V3|18m/3m|R1|CV" in j.index else np.nan,
                         v1_18_3_r2_expmae_rank=int(j.exp_mae.rank().loc["V1|18m/3m|R2|S1"])
                         if "V1|18m/3m|R2|S1" in j.index else -1))
    out = pd.DataFrame(rows)
    out.to_csv(OUT / "methodology_window_sensitivity.csv", index=False)
    print(out.to_string(index=False))
    print("\nmain V3 balanced_dir:",
          round(float(main_m.set_index('cell').loc['V3|18m/3m|R1|CV','balanced_dir']),3))


if __name__ == "__main__":
    main()
