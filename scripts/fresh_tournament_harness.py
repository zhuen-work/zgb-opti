"""Pseudo-live methodology harness (WFO_METHOD_TOURNAMENT_SPEC.md §5-7).

At each decision date T (server clock, monthly anchor + optional offset):
train on trades fully closed inside [T-train, T), select a config per
(method, rule, objective), FREEZE, predict, realize on trades entered in
[T, T+oos). Later data can never reach earlier selection: selection sees only
trades with exit < T by construction (assert-guarded).

Run: python scripts/fresh_tournament_harness.py [--anchor-offset-days 0]
     [--first-step 2024-01-01] [--out-tag main]
Out: output/fresh_research/tournament/steps_<tag>.csv
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
TOUR = ROOT / "output" / "fresh_research" / "tournament"
POINT = 0.01
MIN_TRAIN_TRADES = 10
EMBARGO = pd.Timedelta(days=5)

CFG = json.loads((TOUR / "configs.json").read_text())
GRID = {(c["family"], c["config"]): c for c in CFG}
FAMILIES = sorted({c["family"] for c in CFG if c["family"] != "X_canary"})


def stats(tr: pd.DataFrame, months: float) -> dict:
    if not len(tr):
        return dict(n=0, expectancy=np.nan, pf=np.nan, tpm=0.0, wr=np.nan,
                    dd=np.nan, total=0.0)
    pnl = tr.pnl_pts.to_numpy()
    wins = pnl[pnl > 0].sum(); losses = -pnl[pnl < 0].sum()
    eq = np.cumsum(pnl)
    peak = np.maximum.accumulate(np.concatenate([[0.0], eq]))[1:]
    dd = float((peak - eq).max()) if len(eq) else np.nan
    return dict(n=int(len(tr)), expectancy=float(pnl.mean()),
                pf=float(wins / losses) if losses > 0 else np.inf,
                tpm=float(len(tr) / months), wr=float((pnl > 0).mean()),
                dd=dd, total=float(pnl.sum()))


def window_trades(df, t0, t1, fully_closed=True):
    """fully_closed: entry>=t0 AND exit<t1 (implicit purge). Else entry in [t0,t1)."""
    if fully_closed:
        return df[(df.entry_ts >= t0) & (df.exit_ts < t1)]
    return df[(df.entry_ts >= t0) & (df.entry_ts < t1)]


def objective(st: dict, obj: str) -> float:
    if st["n"] < MIN_TRAIN_TRADES:
        return -np.inf
    if obj == "S1":
        return st["expectancy"]
    if obj == "S2":
        return min(st["pf"], 10.0)
    return st["total"] / max(st["dd"], 1.0)          # S3 ret/DD


def neighbors(fam: str, cfg: str) -> list[str]:
    gp = GRID[(fam, cfg)]["grid_pos"]
    out = []
    for (f2, c2), g in GRID.items():
        if f2 != fam or c2 == cfg or g["grid_pos"] is None:
            continue
        diff = [abs(a - b) for a, b in zip(gp, g["grid_pos"])]
        if sum(diff) == 1:
            out.append(c2)
    return out


def cv_scores(df_fam, cfgs, t0, t1, k=5, cpcv=False) -> dict:
    """Median (CV) / mean-of-pairs (CPCV-lite) fold expectancy per config,
    5-day embargo at internal boundaries."""
    edges = pd.date_range(t0, t1, periods=(7 if cpcv else k + 1))
    segs = list(zip(edges[:-1], edges[1:]))
    per = {}
    for cfg in cfgs:
        d = df_fam[df_fam.config == cfg]
        fold_ex = []
        if cpcv:
            n = len(segs)
            for i in range(n):
                for j in range(i + 1, n):
                    parts = []
                    for (a, b) in (segs[i], segs[j]):
                        parts.append(d[(d.entry_ts >= a) & (d.exit_ts < b - EMBARGO)])
                    tt = pd.concat(parts)
                    if len(tt) >= 3:
                        fold_ex.append(tt.pnl_pts.mean())
            per[cfg] = float(np.mean(fold_ex)) if len(fold_ex) >= 8 else -np.inf
        else:
            for (a, b) in segs:
                tt = d[(d.entry_ts >= a) & (d.exit_ts < b - EMBARGO)]
                if len(tt) >= 3:
                    fold_ex.append(tt.pnl_pts.mean())
            per[cfg] = float(np.median(fold_ex)) if len(fold_ex) >= 3 else -np.inf
    return per


def select(df_fam, fam, t0, t1, method, rule, obj) -> tuple[str | None, dict]:
    cfgs = sorted(df_fam.config.unique())
    months = (t1 - t0).days / 30.44
    st_map = {c: stats(window_trades(df_fam[df_fam.config == c], t0, t1), months)
              for c in cfgs}
    if method == "V3":
        sc = cv_scores(df_fam, cfgs, t0, t1)
    elif method == "V4":
        sc = cv_scores(df_fam, cfgs, t0, t1, cpcv=True)
    elif method == "V5":
        split = t0 + (t1 - t0) * 0.7
        sc = {c: objective(stats(window_trades(df_fam[df_fam.config == c],
                                               split, t1), months * 0.3), obj)
              for c in cfgs}
    else:
        sc = {c: objective(st_map[c], obj) for c in cfgs}

    if rule == "R2":         # plateau: own + one-step neighbors mean
        sc = {c: (np.mean([sc[c]] + [sc[nb] for nb in neighbors(fam, c)
                                     if sc.get(nb, -np.inf) > -np.inf])
                  if sc[c] > -np.inf else -np.inf) for c in cfgs}
    elif rule == "R3":       # centroid of top quartile
        valid = [c for c in cfgs if sc[c] > -np.inf]
        if not valid:
            return None, st_map
        top = sorted(valid, key=lambda c: -sc[c])[:max(1, len(valid) // 4 + 1)]
        gp = np.array([GRID[(fam, c)]["grid_pos"] for c in top], dtype=float)
        med = np.median(gp, axis=0)
        pick = top[int(np.argmin(((gp - med) ** 2).sum(axis=1)))]
        return pick, st_map
    elif rule == "R4":       # edge-penalized
        sc = {c: (sc[c] * (0.8 if GRID[(fam, c)]["edge"] else 1.0)
                  if sc[c] > -np.inf else -np.inf) for c in cfgs}
    elif rule == "R5":       # execution-fragility penalized
        adj = {}
        for c in cfgs:
            if sc[c] <= -np.inf:
                adj[c] = -np.inf; continue
            w = window_trades(df_fam[df_fam.config == c], t0, t1)
            wpos = w[w.pnl_pts > 0].pnl_pts
            mw = float(wpos.median()) if len(wpos) else 1.0
            adj[c] = sc[c] / (1.0 + 2 * 38.0 / max(mw, 1.0))
        sc = adj

    best = max(sc, key=lambda c: sc[c])
    if sc[best] == -np.inf:
        return None, st_map
    return best, st_map


METHOD_CELLS = []
for tr_m, oos_m in [(12, 1), (12, 3), (18, 1), (18, 3), (24, 3)]:
    for rule in ["R1", "R2", "R3", "R4", "R5"]:
        METHOD_CELLS.append(("V1", f"{tr_m}m/{oos_m}m", rule, "S1"))
    METHOD_CELLS.append(("V1", f"{tr_m}m/{oos_m}m", "R1", "S2"))
    METHOD_CELLS.append(("V1", f"{tr_m}m/{oos_m}m", "R1", "S3"))
for oos_m in [1, 3]:
    for rule in ["R1", "R2", "R3", "R4", "R5"]:
        METHOD_CELLS.append(("V2", f"anchor/{oos_m}m", rule, "S1"))
    METHOD_CELLS.append(("V2", f"anchor/{oos_m}m", "R1", "S2"))
    METHOD_CELLS.append(("V2", f"anchor/{oos_m}m", "R1", "S3"))
METHOD_CELLS += [("V3", "18m/3m", "R1", "CV"), ("V4", "18m/3m", "R1", "CPCV"),
                 ("V5", "18m/3m", "R1", "VAL"), ("V0", "fixed/1m", "-", "S1")]
ANCHOR0 = pd.Timestamp("2023-01-01", tz="UTC")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--anchor-offset-days", type=int, default=0)
    ap.add_argument("--first-step", default="2024-01-01")
    ap.add_argument("--out-tag", default="main")
    a = ap.parse_args()
    off = pd.Timedelta(days=a.anchor_offset_days)

    df = pd.read_parquet(TOUR / "trades.parquet")
    end_data = df.exit_ts.max()
    steps = [pd.Timestamp(x, tz="UTC") + off for x in
             pd.date_range(a.first_step, "2026-05-01", freq="MS")]

    # V0 fixed baseline: chosen ONCE on pre-DEV 2023 data, per family (R1/S1)
    fixed_pick = {}
    for fam in FAMILIES:
        dfam = df[df.family == fam]
        pick, _ = select(dfam, fam, ANCHOR0 + off,
                         pd.Timestamp("2024-01-01", tz="UTC") + off, "V1", "R1", "S1")
        fixed_pick[fam] = pick

    rows = []
    for (method, horizon, rule, obj) in METHOD_CELLS:
        tr_m = 12 if method == "V0" else (
            int(horizon.split("m")[0]) if method in ("V1",) else 18)
        oos_m = int(horizon.split("/")[1].rstrip("m"))
        for fam in FAMILIES:
            dfam = df[df.family == fam]
            for T in steps:
                t_oos_end = T + pd.DateOffset(months=oos_m)
                if t_oos_end > end_data:
                    continue
                t0 = (ANCHOR0 + off) if method == "V2" else T - pd.DateOffset(months=tr_m)
                if method == "V0":
                    pick = fixed_pick[fam]
                    _, st_map = select(dfam, fam, T - pd.DateOffset(months=12), T,
                                       "V1", "R1", "S1")
                else:
                    pick, st_map = select(dfam, fam, t0, T, method, rule, obj)
                if pick is None:
                    rows.append(dict(method=method, horizon=horizon, rule=rule,
                                     objective=obj, family=fam, step=str(T.date()),
                                     sel_config="NO_SELECTION"))
                    continue
                # temporal-leakage assertion: training slice never sees exit >= T
                tw = window_trades(dfam[dfam.config == pick], t0, T)
                assert (tw.exit_ts < T).all(), "LEAKAGE: train trade exits >= T"
                pred = stats(tw, (T - t0).days / 30.44)
                oos = window_trades(dfam[dfam.config == pick], T, t_oos_end,
                                    fully_closed=False)
                real = stats(oos, oos_m)
                # rank stability across the family's configs (train score vs OOS pnl)
                tr_sc, oo_sc = [], []
                for c, stc in st_map.items():
                    if stc["n"] >= MIN_TRAIN_TRADES:
                        tr_sc.append(stc["expectancy"])
                        oo = window_trades(dfam[dfam.config == c], T, t_oos_end,
                                           fully_closed=False)
                        oo_sc.append(oo.pnl_pts.sum() if len(oo) else 0.0)
                rank_rho = (pd.Series(tr_sc).corr(pd.Series(oo_sc), method="spearman")
                            if len(tr_sc) >= 3 else np.nan)
                # regret (diagnostic)
                oos_tot = {c: window_trades(dfam[dfam.config == c], T, t_oos_end,
                                            fully_closed=False).pnl_pts.sum()
                           for c in dfam.config.unique()}
                regret = max(oos_tot.values()) - oos_tot[pick]
                # stop-exit share for execution stress later
                stop_share = float((oos.exit_reason == "STOP").mean()) if len(oos) else 0.0
                rows.append(dict(method=method, horizon=horizon, rule=rule,
                                 objective=obj, family=fam, step=str(T.date()),
                                 sel_config=pick,
                                 pred_expectancy=pred["expectancy"], pred_pf=pred["pf"],
                                 pred_tpm=pred["tpm"], pred_wr=pred["wr"],
                                 pred_dd=pred["dd"], n_train=pred["n"],
                                 real_expectancy=real["expectancy"], real_pf=real["pf"],
                                 real_tpm=real["tpm"], real_wr=real["wr"],
                                 real_dd=real["dd"], n_oos=real["n"],
                                 real_total=real["total"], rank_rho=rank_rho,
                                 regret=regret, oos_stop_share=stop_share))
        print(f"cell done: {method} {horizon} {rule} {obj}", flush=True)

    out = pd.DataFrame(rows)
    out.to_csv(TOUR / f"steps_{a.out_tag}.csv", index=False)
    print(f"\n{len(out)} step-rows, {len(METHOD_CELLS)} method-cells "
          f"x {len(FAMILIES)} families -> steps_{a.out_tag}.csv")

    # canary positive-control check
    can = df[df.family == "X_canary"]
    oos_can = can[(can.entry_ts >= steps[0])]
    print(f"CANARY check: OOS-era mean pnl {oos_can.pnl_pts.mean():+.0f}pt over "
          f"{len(oos_can)} trades (must be hugely positive)")


if __name__ == "__main__":
    main()
