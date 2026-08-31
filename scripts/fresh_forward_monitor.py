"""UEP forward monitoring — Track A expectations + regime monitor + ledgers.

PRE-REGISTERED protocol implementation (docs/UEP_FORWARD_PROTOCOL.md).
Sanctioned holdout access: this script is part of the explicitly defined
forward-confirmation protocol; run with FRESH_HOLDOUT_RELEASE=1 (every access
is auto-logged). It NEVER changes strategy logic or thresholds — it computes
the frozen UEP_v1 Track-A signal stream on forward bars, the frozen regime
buckets, and the frozen quarterly gate, appending to the forward ledgers.

Usage:
  set FRESH_HOLDOUT_RELEASE=1
  python scripts/fresh_forward_monitor.py [--gate]   (--gate only at quarterly checkpoints)

Data prerequisite: refresh bars_XAUUSD_M15.parquet via the standard loader
first (load_bars pulls through MT5; guard logs the overridden access).
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
FWD = ROOT / "output" / "fresh_research" / "forward"
FWD.mkdir(parents=True, exist_ok=True)
FREEZE = json.loads((FWD / "UEP_FREEZE.json").read_text())
FORWARD_START = pd.Timestamp("2026-09-01", tz="UTC")

# frozen regime thresholds (protocol §5)
VOL_LO, VOL_HI = 0.781, 1.099
R20_LO, R20_HI = -0.05, 3.79
MELTUP_R60 = 14.49


def verify_freeze() -> None:
    """P0 check: candidate artifacts must match frozen hashes before any run."""
    checks = {"spec": "specs/EA_UEP_v1_SPEC.md",
              "python_engine": "scripts/fresh_ea_engine.py",
              "mq5": "ea/UEP_v1.mq5", "ex5": "ea/UEP_v1.ex5"}
    for k, p in checks.items():
        h = hashlib.sha256((ROOT / p).read_bytes()).hexdigest()
        if h != FREEZE["hashes"][k]:
            raise SystemExit(f"P0 FREEZE VIOLATION: {p} hash {h[:12]} != frozen "
                             f"{FREEZE['hashes'][k][:12]} — forward run refused")
    print("freeze verified: all candidate hashes match")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--gate", action="store_true",
                    help="quarterly gate evaluation (checkpoint only)")
    a = ap.parse_args()
    verify_freeze()

    # frozen engine import AFTER freeze verification
    sys.path.insert(0, str(ROOT / "scripts"))
    import fresh_ea_engine as eng   # noqa: E402  (guard logs holdout access)

    p = FREEZE["params"]
    tr = eng.build_trades("UEP_v1", dict(zLen=p["zLen"], zThr=p["zThr"],
                                         holdBars=p["holdBars"],
                                         stopATR=p["stopATR"]))
    fwd = tr[tr.entry_ts >= FORWARD_START].copy()
    data_end = eng.M15.ts.max()
    print(f"data through {data_end}; forward Track-A trades: {len(fwd)}")

    # ---- events ledger (Track A rows; shadow/live columns joined later) ----
    ev = fwd.assign(event_id=[f"UEPF{i:04d}" for i in range(len(fwd))],
                    track="A_python", gate_state="see rfg_gate_history",
                    net_pnl=fwd.pnl_pts)
    ev.to_csv(FWD / "uep_forward_events.csv", index=False)

    # ---- regime monitor (frozen buckets) ----
    d = eng.M15.set_index("ts").close.resample("D").last().dropna()
    r20 = d.pct_change(20) * 100
    r60 = d.pct_change(60) * 100
    vol20 = d.pct_change().rolling(20).std() * 100
    reg = pd.DataFrame({"close": d, "r20": r20, "r60": r60, "vol20": vol20})
    reg = reg[reg.index >= FORWARD_START - pd.Timedelta(days=1)]
    reg["vol_bucket"] = np.select([reg.vol20 < VOL_LO, reg.vol20 > VOL_HI],
                                  ["LOW", "HIGH"], "MID")
    reg["trend_bucket"] = np.select([reg.r20 < R20_LO, reg.r20 > R20_HI],
                                    ["DOWN", "UP"], "FLAT")
    reg["meltup"] = reg.r60 > MELTUP_R60
    reg.round(3).to_csv(FWD / "regime_monitor.csv")

    # ---- monthly monitoring block (descriptive only) ----
    if len(fwd):
        pnl = fwd.pnl_pts.to_numpy()
        eq = np.cumsum(fwd.sort_values("exit_ts").pnl_pts.to_numpy())
        peak = np.maximum.accumulate(np.concatenate([[0.0], eq]))[1:]
        print(json.dumps(dict(
            n=len(fwd), wr=round(float((pnl > 0).mean()), 3),
            total_pts=round(float(pnl.sum()), 0),
            maxdd_pts=round(float((peak - eq).max()), 0),
            sign=int(np.sign(pnl.sum())),
            band_check=dict(
                n_in_band=bool(21 <= len(fwd) * (90 / max((data_end - FORWARD_START).days, 1)) <= 33)
                if (data_end - FORWARD_START).days >= 85 else "pro-rata until 3m",
            )), indent=1))

    # ---- quarterly gate (checkpoint only) ----
    if a.gate:
        gate_end = data_end
        gate_start = gate_end - pd.DateOffset(months=18)
        edges = pd.date_range(gate_start, gate_end, periods=6)
        folds = []
        for x, y in zip(edges[:-1], edges[1:]):
            f = tr[(tr.entry_ts >= x) & (tr.exit_ts < y - pd.Timedelta(days=5))]
            folds.append(round(float(f.pnl_pts.mean()), 1) if len(f) >= 3 else np.nan)
        med = float(np.nanmedian(folds))
        state = "GATE_POSITIVE" if med > 0 else "GATE_NEGATIVE"
        row = pd.DataFrame([dict(evaluated_at=str(datetime.now(timezone.utc).date()),
                                 window=f"{gate_start.date()}..{gate_end.date()}",
                                 folds=str(folds), median_fold=med, state=state)])
        hist = FWD / "rfg_gate_history.csv"
        row.to_csv(hist, mode="a", header=not hist.exists(), index=False)
        print(f"GATE: {state} (median {med}) — appended to history")


if __name__ == "__main__":
    main()
