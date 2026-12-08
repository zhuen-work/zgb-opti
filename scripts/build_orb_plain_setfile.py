"""Generate the ORB_plain_v1 PRODUCTION setfile (ea/ORB_plain_v1.ex5).

Plain opening-range breakout (fractal OFF = the REALIZABLE edge, per
project_orb_fill_model_artifact), 4 streams on M15, from the realistic-fill WFO
(output/wfo_orb_v2_jun06_spread30_m15_fm1) plain winners. Risk 1.125%/stream
(4.5% total) + portfolio caps session 4.5% / day-outer 9.0% (the cap/risk-study
sweet spot: PF ~1.30 / ~35% DD on real ticks). No TS, no hedges.

Variants:
  --live (default): real-UTC session hours LDN=4 NY=10 (EA TimeGMT()=real UTC).
  --tester        : BROKER hours LDN=7 NY=13 (Strategy Tester TimeGMT()==server,
                    offset 0). Tester PnL proofs ONLY; never deploy live.

setfile rules: bools BARE (no inline ';'); numerics use ||...||N.
"""
from __future__ import annotations

import argparse
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PERIOD_M15 = 15

ORB = {  # (magic, comment, range, sl, rr, htp) - plain winners, fractal OFF
    1: dict(magic=1111, comment="ORB_S1", rng=90, sl=700, rr=4.0, htp=0.4),
    2: dict(magic=2222, comment="ORB_S2", rng=90, sl=700, rr=3.0, htp=0.0),
    3: dict(magic=3333, comment="ORB_S3", rng=90, sl=700, rr=2.5, htp=0.0),
    4: dict(magic=4444, comment="ORB_S4", rng=90, sl=400, rr=3.5, htp=0.4),
}
ORB_RISK = 1.125
SESSION_CAP = 4.5
DAY_CAP = 9.0


def num(n, v): return f"{n}={v}||{v}||1||{v}||{v}||N"
def boolean(n, v): return f"{n}={'true' if v else 'false'}"
def text(n, v): return f"{n}={v}"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--tester", action="store_true")
    args = ap.parse_args()
    ldn_h, ny_h = (7, 13) if args.tester else (4, 10)
    out = ROOT / "configs" / "sets" / f"orb_plain_v1{'_tester' if args.tester else ''}.set"
    where = "BROKER hrs (tester only)" if args.tester else "real-UTC hrs (LIVE)"

    L = [
        f"; ORB_plain_v1 PRODUCTION - 4 plain-breakout ORB streams (M15, fractal OFF). {where}.",
        "; Resting stop @ range_high = realizable fill (keeps the edge; fractal-confirm is a",
        ";   live-fill LIABILITY - see project_orb_fill_model_artifact). Realistic-WFO plain",
        ";   winners R90/SL700/RR4.0-2.5 (+S4 SL400). Risk 1.125%/stream (4.5%).",
        "; Caps: session 4.5% + day-outer 9.0% (realized-only). No TS, no hedges. ea/ORB_plain_v1.ex5.",
        "",
        "; ===== Account / sizing / caps =====",
        num("_CapitalProtectionAmount", "0.0"),
        num("_LotMode", 1), num("TierBase", 2000), num("LotStep", "0.01"), num("_MaxSpreadPts", 60),
        num("_GlobalDailyLossPct", DAY_CAP), num("_SessionCapLossPct", SESSION_CAP),
        "",
        "; ===== ORB engine globals =====",
        num("_ORB_RiskPct", ORB_RISK), text("_ORB_EntryTF", PERIOD_M15),
        num("_ORB_MinRangePts", 0), num("_ORB_MaxRangePts", 999999),
        boolean("_ORB_LDN_Enabled", True), num("_ORB_LDN_StartHour", ldn_h),
        boolean("_ORB_NY_Enabled", True), num("_ORB_NY_StartHour", ny_h),
        boolean("_ORB_SMA_CrossExit", True), num("_ORB_SMA_FastPeriod", 8), num("_ORB_SMA_SlowPeriod", 21),
        "",
    ]
    for i in range(1, 5):
        c = ORB[i]
        L += [
            f"; ----- ORB S{i} ({c['comment']}) plain breakout -----",
            boolean(f"_ORB_S{i}_Enabled", True), num(f"_ORB_S{i}_Magic", c["magic"]),
            text(f"_ORB_S{i}_Comment", c["comment"]),
            num(f"_ORB_S{i}_RangeMinutes", c["rng"]), num(f"_ORB_S{i}_FixedSL_Pts", c["sl"]),
            num(f"_ORB_S{i}_RR_Ratio", c["rr"]), num(f"_ORB_S{i}_HalfTP_Ratio", c["htp"]),
            num(f"_ORB_S{i}_PendingExpireMinutes", 240),
            boolean(f"_ORB_S{i}_FractalConfirm", False), num(f"_ORB_S{i}_FractalWidth", 5),
            "",
        ]
    out.write_text("\n".join(L) + "\n", encoding="ascii")
    bad = [ln for ln in L if ("=true" in ln or "=false" in ln)
           and not (ln.endswith("=true") or ln.endswith("=false"))]
    print(f"[OK] wrote {out.name}  ({len(L)} lines, {where})  bare-bool violations: {len(bad)}")


if __name__ == "__main__":
    main()
