"""Generate the ORB_TS PRODUCTION setfile — plain-breakout ORB + TS + caps.

ORB streams (M15, fractal OFF = PLAIN breakout, the realizable edge per
project_orb_fill_model_artifact): from the realistic-fill WFO
(output/wfo_orb_v2_jun06_spread30_m15_fm1) plain winners. Resting stop at
range_high fills realizably; the V2 fractal-confirm is a LIABILITY under live
fills and is OFF. Risk 1.125%/stream (4.5% ORB) + caps session 4.5% / day 9%.

TS streams (H4, 2 N-families x top-2): 0.75%/stream (3% TS). Total gross 7.5%.

Two variants:
  --live   (default): session hours real-UTC LDN=4 NY=10 (EA TimeGMT()=real UTC).
  --tester           : session hours BROKER LDN=7 NY=13 (Strategy Tester
                       TimeGMT()==server time, broker offset 0). Use ONLY for
                       tester PnL proofs; NEVER deploy the tester variant live.

setfile rules: bools BARE (no inline ';'); numerics use ||...||N.
"""
from __future__ import annotations

import argparse
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

PERIOD_M15 = 15
PERIOD_H4 = 16388

# Plain-breakout ORB winners (realistic-fill WFO, spread30 M15, fractal OFF).
# (magic, comment, range, sl, rr, htp)
ORB = {
    1: dict(magic=1111, comment="ORB_S1", rng=90, sl=700, rr=4.0, htp=0.4),  # rank1 (4/4 OOS)
    2: dict(magic=2222, comment="ORB_S2", rng=90, sl=700, rr=3.0, htp=0.0),  # rank2
    3: dict(magic=3333, comment="ORB_S3", rng=90, sl=700, rr=2.5, htp=0.0),  # rank6
    4: dict(magic=4444, comment="ORB_S4", rng=90, sl=400, rr=3.5, htp=0.4),  # rank8 (distinct SL)
}
TS = {
    1: dict(magic=7111, comment="TS_S1", n=10, slx=4.0),
    2: dict(magic=7222, comment="TS_S2", n=10, slx=3.5),
    3: dict(magic=7333, comment="TS_S3", n=30, slx=4.0),
    4: dict(magic=7444, comment="TS_S4", n=27, slx=4.0),
}
ORB_RISK = 1.125     # 4.5% across 4 streams (cap/risk study sweet spot)
TS_RISK = 0.75       # 3% across 4 streams
SESSION_CAP = 4.5    # v8 live
DAY_CAP = 9.0        # v8 live


def num(name, val):
    return f"{name}={val}||{val}||1||{val}||{val}||N"
def boolean(name, val):
    return f"{name}={'true' if val else 'false'}"
def text(name, val):
    return f"{name}={val}"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--tester", action="store_true",
                    help="Broker session hours (LDN=7/NY=13) for Strategy-Tester PnL proofs.")
    args = ap.parse_args()
    ldn_h, ny_h = (7, 13) if args.tester else (4, 10)
    suffix = "_tester" if args.tester else ""
    out = ROOT / "configs" / "sets" / f"orb_ts_v1_plain{suffix}.set"
    where = "BROKER hrs (tester only)" if args.tester else "real-UTC hrs (LIVE)"

    L = [
        f"; ORB_TS PRODUCTION (plain breakout) - 4 ORB (M15, fractal OFF) + 4 TS (H4). {where}.",
        "; ORB = PLAIN breakout (resting stop @ range_high = realizable). Fractal-confirm is a",
        ";   live-fill LIABILITY and is OFF (see project_orb_fill_model_artifact). Realistic-WFO",
        ";   plain winners R90/SL700/RR4.0-2.5 (+ S4 SL400). ORB risk 1.125%/stream (4.5%).",
        "; Caps: session 4.5% + day-outer 9.0% (realized-only, value-additive on plain breakout).",
        "; TS = H4 momentum - DISABLED in v1 (dragged in the Feb-Jun validation window; re-enable",
        ";   the _TS_S{i}_Enabled flags for the regime-diversification bet). Use with ea/ORB_TS.ex5.",
        "",
        "; ===== Account / sizing =====",
        num("_CapitalProtectionAmount", "0.0"),
        num("_LotMode", 1), num("TierBase", 2000), num("LotStep", "0.01"), num("_MaxSpreadPts", 60),
        num("_GlobalDailyLossPct", DAY_CAP),
        num("_SessionCapLossPct", SESSION_CAP),
        "",
        "; ===== ORB engine globals =====",
        num("_ORB_RiskPct", ORB_RISK),
        text("_ORB_EntryTF", PERIOD_M15),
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
    L += ["; ===== TS engine globals =====",
          num("_TS_RiskPct", TS_RISK), text("_TS_SignalTF", PERIOD_H4), num("_TS_ATRPeriod", 14), ""]
    for i in range(1, 5):
        c = TS[i]
        L += [
            f"; ----- TS S{i} ({c['comment']}) -----",
            boolean(f"_TS_S{i}_Enabled", False), num(f"_TS_S{i}_Magic", c["magic"]),
            text(f"_TS_S{i}_Comment", c["comment"]),
            num(f"_TS_S{i}_N", c["n"]), num(f"_TS_S{i}_SLATRMult", c["slx"]),
            "",
        ]

    out.write_text("\n".join(L) + "\n", encoding="ascii")
    bad = [ln for ln in L if ("=true" in ln or "=false" in ln)
           and not (ln.endswith("=true") or ln.endswith("=false"))]
    print(f"[OK] wrote {out.name}  ({len(L)} lines, {where})  bare-bool violations: {len(bad)}")


if __name__ == "__main__":
    main()
