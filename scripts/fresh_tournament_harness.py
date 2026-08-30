"""Pseudo-live methodology harness v2 — gauntlet-remediated.

v2 changes (all from the 8-critic gauntlet, see METHODOLOGY_GAUNTLET_REPORT):
  - R3 dropped (verified 100% no-op at these grid sizes); R4/R5 penalties made
    sign-correct (score - k*|score|), penalizing negative scores too.
  - V0 fixed baseline fielded at BOTH 1m and 3m OOS, with R1-pick and R2-pick
    variants (kills the horizon-confound P0 and the single-rule asymmetry).
  - NAIVE persistence benchmark cells (VN): same selection as V1-12m-R1-S1 but
    predictions = the config's realized stats over the trailing oos window —
    the null any methodology's prediction machinery must beat.
  - Effective-window accounting: steps whose nominal train window is >5%
    truncated by family data start are SKIPPED (WINDOW_SHORT); month divisors
    use effective months.
  - pred_tpm from entry-based train counts (purge asymmetry fix).
  - pred_dd = median of train calendar-month max-DDs; real_dd = max
    calendar-month DD in OOS (horizon-matched, spec-compliant).
  - rank_rho computed from the cell's OWN selection scores.
  - Tautological assert replaced by a real future-truncation invariance
    self-check on a deterministic 2% sample of selections.
  - V0 pick-window guard: refuses first steps before 2024-01-01.

Run: python scripts/fresh_tournament_harness.py [--out-tag main2]
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
TOUR = ROOT / "output" / "fresh_research" / "tournament"
MIN_TRAIN_TRADES = 10
EMBARGO = pd.Timedelta(days=5)
ANCHOR0 = pd.Timestamp("2023-01-01", tz="UTC")
V0_PICK_END = pd.Timestamp("2024-01-01", tz="UTC")

CFG = json.loads((TOUR / "configs.json").read_text())
GRID = {(c["family"], c["config"]): c for c in CFG}
FAMILIES = sorted({c["family"] for c in CFG if c["family"] != "X_canary"})


def monthly_dds(tr: pd.DataFrame) -> list[float]:
    out = []
    for _, g in tr.groupby(tr.exit_ts.dt.to_period("M")):
        eq = np.cumsum(g.sort_values("exit_ts").pnl_pts.to_numpy())
        peak = np.maximum.accumulate(np.concatenate([[0.0], eq]))[1:]
        out.append(float((peak - eq).max()))
    return out


def stats(tr: pd.DataFrame, months: float, tpm_n: int | None = None) -> dict:
    if not len(tr):
        return dict(n=0, expectancy=np.nan, pf=np.nan, tpm=0.0, wr=np.nan,
                    dd=np.nan, total=0.0)
    pnl = tr.pnl_pts.to_numpy()
    wins = pnl[pnl > 0].sum(); losses = -pnl[pnl < 0].sum()
    mdds = monthly_dds(tr)
    return dict(n=int(len(tr)), expectancy=float(pnl.mean()),
                pf=float(wins / losses) if losses > 0 else np.inf,
                tpm=float((tpm_n if tpm_n is not None else len(tr)) / months),
                wr=float((pnl > 0).mean()),
                dd=float(np.median(mdds)) if mdds else np.nan,
                dd_max_month=float(np.max(mdds)) if mdds else np.nan,
                total=float(pnl.sum()))


def closed_in(df, t0, t1):
    return df[(df.entry_ts >= t0) & (df.exit_ts < t1)]


def entered_in(df, t0, t1):
    return df[(df.entry_ts >= t0) & (df.entry_ts < t1)]


def objective(st: dict, obj: str) -> float:
    if st["n"] < MIN_TRAIN_TRADES:
        return -np.inf
    if obj == "S1":
        return st["expectancy"]
    if obj == "S2":
        return min(st["pf"], 10.0)
    return st["total"] / max(st.get("dd_max_month", 1.0) or 1.0, 1.0)


def neighbors(fam, cfg):
    gp = GRID[(fam, cfg)]["grid_pos"]
    return [c2 for (f2, c2), g in GRID.items()
            if f2 == fam and c2 != cfg and g["grid_pos"] is not None
            and sum(abs(a - b) for a, b in zip(gp, g["grid_pos"])) == 1]


def cv_scores(df_fam, cfgs, t0, t1, cpcv=False):
    edges = pd.date_range(t0, t1, periods=(7 if cpcv else 6))
    segs = list(zip(edges[:-1], edges[1:]))
    per = {}
    for cfg in cfgs:
        d = df_fam[df_fam.config == cfg]
        ex = []
        if cpcv:
            n = len(segs)
            for i in range(n):
                for j in range(i + 1, n):
                    tt = pd.concat([d[(d.entry_ts >= a) & (d.exit_ts < b - EMBARGO)]
                                    for a, b in (segs[i], segs[j])])
                    if len(tt) >= 3:
                        ex.append(tt.pnl_pts.mean())
            per[cfg] = float(np.mean(ex)) if len(ex) >= 8 else -np.inf
        else:
            for a, b in segs:
                tt = d[(d.entry_ts >= a) & (d.exit_ts < b - EMBARGO)]
                if len(tt) >= 3:
                    ex.append(tt.pnl_pts.mean())
            per[cfg] = float(np.median(ex)) if len(ex) >= 3 else -np.inf
    return per


def select(df_fam, fam, t0, t1, method, rule, obj):
    """Returns (pick, score_map, stats_map)."""
    cfgs = sorted(df_fam.config.unique())
    months = max((t1 - t0).days / 30.44, 0.1)
    st_map = {c: stats(closed_in(df_fam[df_fam.config == c], t0, t1), months)
              for c in cfgs}
    if method == "V3":
        sc = cv_scores(df_fam, cfgs, t0, t1)
    elif method == "V4":
        sc = cv_scores(df_fam, cfgs, t0, t1, cpcv=True)
    elif method == "V5":
        split = t0 + (t1 - t0) * 0.7
        sc = {c: objective(stats(closed_in(df_fam[df_fam.config == c], split, t1),
                                 months * 0.3), obj) for c in cfgs}
    else:
        sc = {c: objective(st_map[c], obj) for c in cfgs}

    if rule == "R2":
        sc = {c: (np.mean([sc[c]] + [sc[nb] for nb in neighbors(fam, c)
                                     if sc.get(nb, -np.inf) > -np.inf])
                  if sc[c] > -np.inf else -np.inf) for c in cfgs}
    elif rule == "R4":   # sign-correct edge penalty: subtract 20% of magnitude
        sc = {c: (sc[c] - 0.2 * abs(sc[c]) if GRID[(fam, c)]["edge"] else sc[c])
              if sc[c] > -np.inf else -np.inf for c in cfgs}
    elif rule == "R5":   # sign-correct execution-fragility penalty
        adj = {}
        for c in cfgs:
            if sc[c] <= -np.inf:
                adj[c] = -np.inf; continue
            w = closed_in(df_fam[df_fam.config == c], t0, t1)
            wpos = w[w.pnl_pts > 0].pnl_pts
            mw = float(wpos.median()) if len(wpos) else 1.0
            frag = 2 * 38.0 / max(mw, 1.0)
            adj[c] = sc[c] - frag / (1 + frag) * abs(sc[c])
        sc = adj

    best = max(sc, key=lambda c: sc[c])
    return (None if sc[best] == -np.inf else best), sc, st_map


RULES = ["R1", "R2", "R4", "R5"]
METHOD_CELLS = []
for tr_m, oos_m in [(12, 1), (12, 3), (18, 1), (18, 3), (24, 3)]:
    for rule in RULES:
        METHOD_CELLS.append(("V1", f"{tr_m}m/{oos_m}m", rule, "S1"))
    METHOD_CELLS += [("V1", f"{tr_m}m/{oos_m}m", "R1", "S2"),
                     ("V1", f"{tr_m}m/{oos_m}m", "R1", "S3")]
for oos_m in [1, 3]:
    for rule in RULES:
        METHOD_CELLS.append(("V2", f"anchor/{oos_m}m", rule, "S1"))
    METHOD_CELLS += [("V2", f"anchor/{oos_m}m", "R1", "S2"),
                     ("V2", f"anchor/{oos_m}m", "R1", "S3")]
METHOD_CELLS += [("V3", "18m/3m", "R1", "CV"), ("V4", "18m/3m", "R1", "CPCV"),
                 ("V5", "18m/3m", "R1", "VAL")]
METHOD_CELLS += [("V0", f"fixed/{o}m", r, "S1") for o in (1, 3) for r in ("R1", "R2")]
METHOD_CELLS += [("VN", "12m/1m", "R1", "PERS"), ("VN", "12m/3m", "R1", "PERS"),
                 ("VN", "fixed/3m", "R1", "PERS")]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--anchor-offset-days", type=int, default=0)
    ap.add_argument("--first-step", default="2024-01-01")
    ap.add_argument("--out-tag", default="main2")
    a = ap.parse_args()
    off = pd.Timedelta(days=a.anchor_offset_days)
    df = pd.read_parquet(TOUR / "trades.parquet")
    end_data = df.exit_ts.max()
    steps = [pd.Timestamp(x, tz="UTC") + off for x in
             pd.date_range(a.first_step, "2026-05-01", freq="MS")]
    if min(steps) < V0_PICK_END + off:
        raise SystemExit("V0 guard: first step must be >= 2024-01-01 (+offset)")

    fam_start = {f: df[df.family == f].entry_ts.min() for f in FAMILIES}

    # V0 fixed picks (once, pre-DEV 2023 data)
    fixed_pick = {}
    for fam in FAMILIES:
        dfam = df[df.family == fam]
        for r in ("R1", "R2"):
            pick, _, _ = select(dfam, fam, ANCHOR0 + off, V0_PICK_END + off,
                                "V1", r, "S1")
            fixed_pick[(fam, r)] = pick

    rng = np.random.default_rng(11)
    rows = []
    n_selfchecks = 0
    for (method, horizon, rule, obj) in METHOD_CELLS:
        oos_m = int(horizon.split("/")[1].rstrip("m"))
        tr_m = int(horizon.split("m")[0]) if method in ("V1", "VN") and "fixed" not in horizon \
            else (18 if method in ("V3", "V4", "V5") else 12)
        for fam in FAMILIES:
            dfam = df[df.family == fam]
            for T in steps:
                t_end = T + pd.DateOffset(months=oos_m)
                if t_end > end_data:
                    continue
                t0 = (ANCHOR0 + off) if method == "V2" else T - pd.DateOffset(months=tr_m)
                # effective-window gate (gauntlet P1): skip >5%-truncated windows
                t0_eff = max(t0, fam_start[fam])
                nominal_d = (T - t0).days
                if method != "V2" and (T - t0_eff).days < 0.95 * nominal_d:
                    rows.append(dict(method=method, horizon=horizon, rule=rule,
                                     objective=obj, family=fam, step=str(T.date()),
                                     sel_config="WINDOW_SHORT"))
                    continue
                eff_months = max((T - t0_eff).days / 30.44, 0.1)

                if method == "V0" or horizon == "fixed/3m":
                    pick = fixed_pick[(fam, rule if method == "V0" else "R1")]
                    _, sc, st_map = select(dfam, fam, T - pd.DateOffset(months=12),
                                           T, "V1", "R1", "S1")
                else:
                    pick, sc, st_map = select(dfam, fam, t0_eff, T, method, rule, obj)
                if pick is None:
                    rows.append(dict(method=method, horizon=horizon, rule=rule,
                                     objective=obj, family=fam, step=str(T.date()),
                                     sel_config="NO_SELECTION"))
                    continue

                # real self-check (2% deterministic sample): selection invariant
                # to physically deleting all data with exit >= T
                if method not in ("V0",) and horizon != "fixed/3m" and rng.random() < 0.02:
                    trunc = dfam[dfam.exit_ts < T]
                    p2, _, _ = select(trunc, fam, t0_eff, T, method, rule, obj)
                    assert p2 == pick, f"FUTURE-TRUNCATION VARIANCE {method}{horizon}{rule} {fam} {T}"
                    n_selfchecks += 1

                dsel = dfam[dfam.config == pick]
                if method == "VN":     # persistence predictions: trailing oos-window realized
                    ptr = entered_in(dsel, T - pd.DateOffset(months=oos_m), T)
                    pred = stats(ptr, oos_m)
                else:
                    tw = closed_in(dsel, t0_eff, T)
                    n_entry = len(entered_in(dsel, t0_eff, T))
                    pred = stats(tw, eff_months, tpm_n=n_entry)
                oos = entered_in(dsel, T, t_end)
                real = stats(oos, oos_m)
                real_dd = real.get("dd_max_month", np.nan)   # max monthly OOS DD

                # rank stability from the CELL'S OWN scorer
                valid = [(c, sc[c]) for c in sc if sc[c] > -np.inf]
                rank_rho = np.nan
                if len(valid) >= 3:
                    tr_sc = [v for _, v in valid]
                    oo_sc = [entered_in(dfam[dfam.config == c], T, t_end).pnl_pts.sum()
                             for c, _ in valid]
                    rank_rho = pd.Series(tr_sc).corr(pd.Series(oo_sc), method="spearman")
                oos_tot = {c: entered_in(dfam[dfam.config == c], T, t_end).pnl_pts.sum()
                           for c in dfam.config.unique()}
                rows.append(dict(
                    method=method, horizon=horizon, rule=rule, objective=obj,
                    family=fam, step=str(T.date()), sel_config=pick,
                    pred_expectancy=pred["expectancy"], pred_pf=pred["pf"],
                    pred_tpm=pred["tpm"], pred_wr=pred["wr"], pred_dd=pred["dd"],
                    n_train=pred["n"],
                    real_expectancy=real["expectancy"], real_pf=real["pf"],
                    real_tpm=real["tpm"], real_wr=real["wr"], real_dd=real_dd,
                    n_oos=real["n"], real_total=real["total"],
                    rank_rho=rank_rho,
                    regret=max(oos_tot.values()) - oos_tot[pick],
                    oos_stop_share=float((oos.exit_reason == "STOP").mean()) if len(oos) else 0.0))
        print(f"cell done: {method} {horizon} {rule} {obj}", flush=True)

    out = pd.DataFrame(rows)
    tmp = TOUR / f".steps_{a.out_tag}.tmp"
    out.to_csv(tmp, index=False)
    tmp.replace(TOUR / f"steps_{a.out_tag}.csv")     # staged write (race fix)
    print(f"\n{len(out)} rows, {len(METHOD_CELLS)} cells x {len(FAMILIES)} fams; "
          f"self-checks passed: {n_selfchecks}")
    can = df[df.family == "X_canary"]
    print(f"CANARY: OOS-era mean {can[can.entry_ts >= steps[0]].pnl_pts.mean():+.0f}pt")


if __name__ == "__main__":
    main()
