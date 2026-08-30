"""Phase E — coarse parameter surfaces + FROZEN RFG plateau selection (once)
+ RFG sign gate + Phase F evaluation for UEP/DLR/PDC.

Per EA: simulate the coarse grid over full pre-holdout data; plateau score =
mean net expectancy of config + 1-step numeric-grid neighbors (n>=80 trades
required); SELECT the max-plateau config ONCE (never re-optimized). Then the
frozen gate (last 18m, 5 folds, 5-day embargo, median fold expectancy > 0)
and the Phase-F evaluation: 3m-block edge signs, yearly table, concentration,
exit-reason mix. Writes per-EA artifacts under research/eas/<EA>/.

Run: python scripts/fresh_ea_surface.py
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
from fresh_ea_engine import GRIDS, NUMERIC_DIMS, M15, build_trades  # noqa: E402

EMBARGO = pd.Timedelta(days=5)
DATA_END = M15.ts.max()
GATE_START = DATA_END - pd.DateOffset(months=18)
MIN_TRADES = 80


def neighbors(grid, i, dims):
    """1-step neighbors along numeric dims (grid values sorted per dim)."""
    base = grid[i]
    out = []
    for j, g in enumerate(grid):
        if j == i:
            continue
        diff = [d for d in dims if g[d] != base[d]]
        others_equal = all(g[k] == base[k] for k in base if k not in dims)
        if len(diff) == 1 and others_equal:
            d = diff[0]
            vals = sorted({gg[d] for gg in grid})
            if abs(vals.index(g[d]) - vals.index(base[d])) == 1:
                out.append(j)
    return out


def rfg_gate(tr):
    tr18 = tr[tr.entry_ts >= GATE_START]
    edges = pd.date_range(GATE_START, DATA_END, periods=6)
    folds = []
    for a, b in zip(edges[:-1], edges[1:]):
        f = tr18[(tr18.entry_ts >= a) & (tr18.exit_ts < b - EMBARGO)]
        folds.append(round(float(f.pnl_pts.mean()), 1) if len(f) >= 3 else np.nan)
    med = float(np.nanmedian(folds))
    return med, folds, int(len(tr18))


def phase_f(tr):
    q = tr.set_index("entry_ts").pnl_pts
    blocks = q.resample("3MS").agg(["sum", "count", "mean"])
    blocks = blocks[blocks["count"] >= 5]
    yearly = q.resample("YS").agg(["sum", "count", "mean"]).round(1)
    pnl = tr.pnl_pts.to_numpy()
    pos_sum = pnl[pnl > 0].sum()
    top = np.sort(pnl)[::-1]
    conc = {f"top{k}_share_of_wins": round(float(top[:k].sum() / pos_sum), 3)
            for k in (1, 5, 10)}
    dd = tr.sort_values("exit_ts").pnl_pts.cumsum()
    peak = dd.cummax(); maxdd = float((peak - dd).max())
    wins = pnl[pnl > 0].sum(); losses = -pnl[pnl < 0].sum()
    return {
        "n_trades": int(len(tr)),
        "expectancy_pts": round(float(pnl.mean()), 1),
        "pf": round(float(wins / losses), 3) if losses else np.inf,
        "win_rate": round(float((pnl > 0).mean()), 3),
        "total_pts": round(float(pnl.sum()), 0),
        "max_dd_pts": round(maxdd, 0),
        "blocks_3m_n": int(len(blocks)),
        "blocks_3m_positive": int((blocks["sum"] > 0).sum()),
        "block_signs": [int(np.sign(x)) for x in blocks["sum"]],
        "yearly": {str(k.year): dict(sum=float(v["sum"]), n=int(v["count"]),
                                     mean=float(v["mean"]))
                   for k, v in yearly.iterrows()},
        "concentration": conc,
        "exit_mix": tr.exit_reason.value_counts(normalize=True).round(3).to_dict(),
        "median_bars_held": float(tr.bars_held.median()),
        "trades_per_month": round(len(tr) / ((DATA_END - tr.entry_ts.min()).days / 30.44), 1),
    }


def main() -> None:
    summary = {}
    for ea, grid in GRIDS.items():
        print(f"=== {ea}: {len(grid)} configs ===", flush=True)
        rows = []
        cache = {}
        for i, p in enumerate(grid):
            tr = build_trades(ea, p)
            cache[i] = tr
            exp = float(tr.pnl_pts.mean()) if len(tr) >= MIN_TRADES else np.nan
            rows.append({**p, "n": len(tr), "expectancy": exp})
        surf = pd.DataFrame(rows)
        dims = NUMERIC_DIMS[ea]
        plateau = []
        for i in range(len(grid)):
            own = surf.expectancy.iloc[i]
            if np.isnan(own):
                plateau.append(np.nan); continue
            nb = [surf.expectancy.iloc[j] for j in neighbors(grid, i, dims)]
            nb = [x for x in nb if not np.isnan(x)]
            plateau.append(float(np.mean([own] + nb)))
        surf["plateau_score"] = plateau
        sel_i = int(surf.plateau_score.idxmax())
        sel = grid[sel_i]
        tr = cache[sel_i]
        med, folds, n18 = rfg_gate(tr)
        ev = phase_f(tr)
        d = ROOT / "research" / "eas" / ea
        surf.round(2).to_csv(d / "parameter_surface" / "surface.csv", index=False)
        tr.to_csv(d / "python" / "trades_selected.csv", index=False)
        (d / "rfg_validation" / "gate.json").write_text(json.dumps(
            dict(selected_params=sel, gate_median_fold=med, folds=folds,
                 n_trades_18m=n18,
                 GATE="PASS" if med > 0 else "FAIL"), indent=1))
        (d / "rfg_validation" / "evaluation.json").write_text(
            json.dumps(ev, indent=1, default=str))
        summary[ea] = dict(selected=sel, plateau_score=round(surf.plateau_score.iloc[sel_i], 1),
                           gate_median=med, gate="PASS" if med > 0 else "FAIL",
                           folds=folds, **{k: ev[k] for k in
                           ("n_trades", "expectancy_pts", "pf", "win_rate",
                            "blocks_3m_positive", "blocks_3m_n",
                            "max_dd_pts", "trades_per_month")},
                           concentration=ev["concentration"],
                           yearly_mean={y: v["mean"] for y, v in ev["yearly"].items()})
        print(json.dumps(summary[ea], indent=1, default=str), flush=True)
    (ROOT / "output" / "fresh_research" / "ea_selection_summary.json").write_text(
        json.dumps(summary, indent=1, default=str))


if __name__ == "__main__":
    main()
