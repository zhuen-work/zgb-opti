"""Parametric v2-fractal WFO — accepts --window-key {may2,may9,may16,may23}.
Spread is set via ZGB_SPREAD_PTS_OVERRIDE env var.

Use this to run the SAME v2_fractal grid across multiple WFO eras at varying
spreads, so cross-era forward comparisons are apples-to-apples.

Output: output/wfo_orb_v2_<KEY>_spread<N>/
"""
from __future__ import annotations

import argparse
import os
import sys
import time
from datetime import date, datetime, timezone
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from zgb_sim.tick_loader import symbol_meta, kill_mt5_terminal
from zgb_sim.scalper_v1 import SymbolMeta
from zgb_sim.orb import ORBConfig
from zgb_sim.sweep_orb import run_sweep
from zgb_sim.wfo_helpers import (WINDOWS_MAY2, WINDOWS_MAY9,
                                  WINDOWS_MAY16, WINDOWS_MAY23, WINDOWS_MAY30,
                                  WINDOWS_JUN06, rank_with_p0)

WINDOWS_BY_KEY = {
    "may2":  WINDOWS_MAY2,
    "may9":  WINDOWS_MAY9,
    "may16": WINDOWS_MAY16,
    "may23": WINDOWS_MAY23,
    "may30": WINDOWS_MAY30,
    "jun06": WINDOWS_JUN06,
}

SYMBOL = "XAUUSD"
RISK_PCT = 9.0   # WFO default = 9% (per feedback_hybrid_wfo_workflow); was stale 6.0
DEPOSIT = 10_000.0
N_WORKERS = 6
SIGNAL_TF = "M5"
# Fill model for V2 (fractal) pendings. 0=optimistic (legacy, UNREALIZABLE range_high
# fill), 1=chase (realistic = live EA), 2=pullback-limit. Plain (non-fractal) configs
# are realizable at any setting. Set ZGB_FILL_MODE=1 for a realistic-execution WFO.
# See project_orb_fill_model_artifact. Default 0 keeps legacy outputs reproducible.
FILL_MODE = int(os.environ.get("ZGB_FILL_MODE", "0"))


def _to_utc(d):
    return datetime(d.year, d.month, d.day, tzinfo=timezone.utc)


def build_grid(session: str = "both") -> list[ORBConfig]:
    ldn_on = session in ("both", "ldn")
    ny_on = session in ("both", "ny")
    grid = []
    fractal_opts = [(False, 5), (True, 3), (True, 5)]
    for range_min in (60, 90):
        for fixed_sl in (400, 550, 700):
            for rr in (2.5, 3.0, 3.5, 4.0):
                for htp in (0.0, 0.4):
                    for expire_min in (240,):
                        for (fc, fw) in fractal_opts:
                            grid.append(ORBConfig(
                                risk_pct=RISK_PCT,
                                range_minutes=range_min,
                                buffer_pts=0,
                                min_range_pts=0,
                                max_range_pts=999_999,
                                fixed_sl_pts=fixed_sl,
                                rr_ratio=rr,
                                half_tp_ratio=htp,
                                pending_expire_minutes=expire_min,
                                daily_target_pct=0.0,
                                daily_loss_pct=0.0,
                                ldn_enabled=ldn_on, ldn_start_hour=7,
                                ny_enabled=ny_on, ny_start_hour=13,
                                fractal_confirm=fc, fractal_width=fw,
                                # SMA(8,21) cross-exit is a FIXED deployment feature (locked
                                # V5 winner 2026-05-26, always ON live) — rank WITH it so the
                                # WFO models the real post-HTP runner behavior. (2026-06-05)
                                sma_cross_exit=True, sma_cross_fast=8, sma_cross_slow=21,
                                fill_mode=FILL_MODE,
                                comment="ORB",
                            ))
    return grid


def _param_key(row):
    return (
        int(row["range_minutes"]),
        int(row["fixed_sl_pts"]),
        round(float(row["rr_ratio"]), 2),
        round(float(row["half_tp_ratio"]), 2),
        int(row["pending_expire_minutes"]),
        bool(row.get("fractal_confirm", False)),
        int(row.get("fractal_width", 5)),
    )


def select_robust(per_window, top_n=30, max_candidates=20):
    counts = {}
    for label, df in per_window.items():
        prof = df[(df["net_profit"] > 0) & (df["trades"] >= 5) & df["error"].isna()]
        top = prof.sort_values("recovery_factor", ascending=False).head(top_n)
        for _, row in top.iterrows():
            k = _param_key(row)
            c = counts.setdefault(k, {"count": 0, "windows": [], "total_rf": 0.0,
                                      "total_np": 0.0, "sample_row": row})
            c["count"] += 1
            c["windows"].append(label)
            c["total_rf"] += float(row["recovery_factor"])
            c["total_np"] += float(row["net_profit"])
    robust = [(k, info) for k, info in counts.items() if info["count"] >= 2]
    if not robust:
        combined = list(counts.items())
        combined.sort(key=lambda x: -x[1]["total_rf"])
        robust = combined[: max_candidates * 2]
    robust.sort(key=lambda x: -x[1]["total_rf"])
    seen = set(); unique = []
    for k, info in robust:
        if k in seen: continue
        seen.add(k); unique.append((k, info))
        if len(unique) >= max_candidates: break

    cands = []
    for _, info in unique:
        r = info["sample_row"]
        cands.append(ORBConfig(
            risk_pct=RISK_PCT,
            range_minutes=int(r["range_minutes"]),
            buffer_pts=0, min_range_pts=0, max_range_pts=999_999,
            fixed_sl_pts=int(r["fixed_sl_pts"]),
            rr_ratio=float(r["rr_ratio"]),
            half_tp_ratio=round(float(r["half_tp_ratio"]), 2),
            pending_expire_minutes=int(r["pending_expire_minutes"]),
            daily_target_pct=0.0, daily_loss_pct=0.0,
            ldn_enabled=True, ldn_start_hour=7,
            ny_enabled=True, ny_start_hour=13,
            fractal_confirm=bool(r.get("fractal_confirm", False)),
            fractal_width=int(r.get("fractal_width", 5)),
            fill_mode=FILL_MODE,
            comment="ORB",
        ))
    return cands


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--window-key", required=True, choices=list(WINDOWS_BY_KEY))
    ap.add_argument("--session", choices=["both", "ldn", "ny"], default="both",
                    help="Session isolation: both (default), ldn-only, or ny-only.")
    ap.add_argument("--signal-tf", default="M5", choices=["M5", "M15", "M30", "H1"],
                    help="Signal timeframe for range/fractal/SMA (default M5).")
    args = ap.parse_args()
    signal_tf = args.signal_tf
    WINDOWS = WINDOWS_BY_KEY[args.window_key]
    spread_env = os.environ.get("ZGB_SPREAD_PTS_OVERRIDE", "60")
    _sfx = "" if args.session == "both" else f"_{args.session}"
    _tfx = "" if signal_tf == "M5" else f"_{signal_tf.lower()}"
    _fmx = "" if FILL_MODE == 0 else f"_fm{FILL_MODE}"
    out_name = f"wfo_orb_v2_{args.window_key}_spread{spread_env}{_sfx}{_tfx}{_fmx}"
    OUT_DIR = ROOT / "output" / out_name
    OUT_DIR.mkdir(parents=True, exist_ok=True)

    print(f"[BOOT] V2-fractal {args.window_key} SPREAD={spread_env}pt SESSION={args.session} on "
          f"{WINDOWS[0][0]}..{WINDOWS[-1][0]}", flush=True)
    m = symbol_meta(SYMBOL)
    meta = SymbolMeta(point=m["point"], digits=m["digits"], tick_size=m["tick_size"],
                      tick_value=m["tick_value"], stops_level_pts=m["stops_level"],
                      volume_min=m["volume_min"], volume_max=m["volume_max"],
                      volume_step=m["volume_step"])

    configs = build_grid(args.session)
    print(f"[GRID] {len(configs)} configs per window ({len(WINDOWS)} windows)", flush=True)

    is_per = {}
    for label, is_s, is_e, _, _ in WINDOWS:
        cache = OUT_DIR / f"p1_is_{label}.parquet"
        t0 = time.time()
        df = run_sweep(configs, SYMBOL, _to_utc(is_s), _to_utc(is_e),
                       meta, initial_balance=DEPOSIT, n_workers=N_WORKERS,
                       cache_path=cache, window_label=f"IS-{label}", signal_tf=signal_tf)
        is_per[label] = df
        print(f"[WIN] IS-{label} done in {time.time()-t0:.0f}s ({len(df)} rows)", flush=True)

    cands = select_robust(is_per, top_n=30, max_candidates=20)
    print(f"[RANK] {len(cands)} robust candidates selected", flush=True)

    oos_per = {}
    for label, _, _, oos_s, oos_e in WINDOWS:
        cache = OUT_DIR / f"p1_oos_{label}.parquet"
        t0 = time.time()
        df = run_sweep(cands, SYMBOL, _to_utc(oos_s), _to_utc(oos_e),
                       meta, initial_balance=DEPOSIT,
                       n_workers=min(N_WORKERS, len(cands)),
                       cache_path=cache, window_label=f"OOS-{label}", signal_tf=signal_tf)
        oos_per[label] = df
        print(f"[OOS] OOS-{label} done in {time.time()-t0:.0f}s", flush=True)

    ranked = rank_with_p0(cands, oos_per, WINDOWS, decay_threshold=-0.25,
                           grid_configs=configs, is_per_window=is_per)
    print(f"[RANK] Final OOS rank top-10:", flush=True)
    for i, info in enumerate(ranked[:10]):
        c = info["cfg"]; np_dd = info.get("np_dd_ratio", 0); prof = info.get("prof_count", 0)
        total_np = info.get("total_np", 0)
        print(f"  rank#{i+1} prof={prof}/4 total_np=${total_np:>+8,.0f} "
              f"NP/DD$={np_dd:>5.2f}  Range={c.range_minutes:>3} SL={c.fixed_sl_pts:>4} "
              f"RR={c.rr_ratio:<3} HTP={c.half_tp_ratio:<3} Exp={c.pending_expire_minutes:>3} "
              f"V2_w{c.fractal_width if c.fractal_confirm else '0'}", flush=True)

    rows = []
    for i, info in enumerate(ranked):
        c = info["cfg"]
        rows.append({
            "rank": i + 1,
            "prof_count": info.get("prof_count", 0),
            "total_np": info.get("total_np", 0),
            "np_dd_ratio": info.get("np_dd_ratio", 0),
            "range_minutes": c.range_minutes,
            "fixed_sl_pts": c.fixed_sl_pts,
            "rr_ratio": c.rr_ratio,
            "half_tp_ratio": c.half_tp_ratio,
            "pending_expire_minutes": c.pending_expire_minutes,
            "fractal_confirm": c.fractal_confirm,
            "fractal_width": c.fractal_width,
        })
    pd.DataFrame(rows).to_csv(OUT_DIR / "oos_rank.csv", index=False)
    print(f"[DONE] Wrote {OUT_DIR / 'oos_rank.csv'}", flush=True)
    kill_mt5_terminal()
    return 0


if __name__ == "__main__":
    sys.exit(main())
