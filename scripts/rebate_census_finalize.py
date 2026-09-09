"""REB_v1 census finalizer — waits past tonight's discount window (server
23:59 = 20:59 UTC), analyzes the live census CSV, writes the report, then
SHUTS DOWN the laptop (owner-requested, 2026-09-08).

Detached run: python scripts/rebate_census_finalize.py
"""
from __future__ import annotations

import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
REB = ROOT / "output" / "fresh_research" / "rebate"
DEADLINE_UTC = datetime(2026, 9, 8, 21, 15, tzinfo=timezone.utc)


def log(m):
    with open(REB / "census_log.txt", "a", encoding="utf-8") as f:
        f.write(f"{datetime.now(timezone.utc).isoformat()} FINALIZER {m}\n")


def main():
    log(f"armed; waiting until {DEADLINE_UTC.isoformat()}")
    while datetime.now(timezone.utc) < DEADLINE_UTC:
        time.sleep(60)

    df = pd.read_csv(REB / "spread_census.csv")
    df["ts"] = pd.to_datetime(df.server_msc, unit="ms", utc=True)  # server clock
    df["hr"] = df.ts.dt.hour
    sp = df.spread_pts

    hourly = df.groupby("hr").spread_pts.agg(
        n="size", p10=lambda x: x.quantile(.1), p50="median",
        p90=lambda x: x.quantile(.9), mn="min",
        le18=lambda x: (x <= 18).mean(), le21=lambda x: (x < 21).mean()).round(3)

    win = df[df.hr.between(19, 23)]
    wsp = win.spread_pts
    cheap = (wsp <= 18)
    # farmable minutes: minutes whose median spread <=18
    wm = win.set_index("ts").spread_pts.resample("1min").median().dropna()
    farm_min = int((wm <= 18).sum())
    verdict = ("WINDOW PRESENT — REB_v1 viable, proceed to pilot design"
               if farm_min >= 30 else
               "WINDOW WEAK/ABSENT tonight — do not build the naive farmer; "
               "re-census another night before deciding")

    rep = [
        "# REB_v1 SPREAD CENSUS REPORT — live night of 2026-09-08 (server clock)",
        "",
        f"Samples: {len(df):,} ({df.ts.min()} -> {df.ts.max()})",
        f"Overall: p50={sp.median():.0f}pt  min={sp.min():.0f}  share<21pt={(sp<21).mean():.3f}",
        "",
        "## Hourly (server hours)",
        hourly.to_string(),
        "",
        "## Discount window (server 19:00-23:59)",
        f"samples={len(win):,}  p50={wsp.median():.0f}pt  min={wsp.min():.0f}pt",
        f"share<=18pt={cheap.mean():.3f}  share<21pt={(wsp<21).mean():.3f}",
        f"farmable minutes (1-min median <=18pt): {farm_min}",
        "",
        "Economics reminder: net/lot = $21 rebate - spread_pt at entry.",
        f"At tonight's window median ({wsp.median():.0f}pt): "
        f"{21 - wsp.median():+.0f}pt = ${21 - wsp.median():+.0f}/lot per round trip.",
        "",
        f"## VERDICT: {verdict}",
        "",
        "August reference (cached ticks): window ran server 19-23h on Aug 10-13,",
        "one ~2-3.8h episode/day, spreads 3-18pt. July regime: no window (p50 24).",
        "Next: broker ToS answers (min hold / clawback) remain the gating item.",
    ]
    (REB / "CENSUS_REPORT.md").write_text("\n".join(rep), encoding="utf-8")
    log(f"report written; farm_min={farm_min}; shutting down in 120s")

    subprocess.run(["shutdown", "/s", "/t", "120",
                    "/c", "REB census done - report saved. Shutting down (requested)."])


if __name__ == "__main__":
    main()
