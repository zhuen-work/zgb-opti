"""Generate v8 HYBRID setfile from may30 WFOs (run AFTER the may30 WFO completes):
  S1-S3 = top-3 from spread=30pt WFO  (output/wfo_orb_v2_may30_spread30/oos_rank.csv)
  S4-S6 = top-3 from spread=60pt WFO  (output/wfo_orb_v2_may30_spread60/oos_rank.csv)
Parent-only ranking (oos_rank.csv) per feedback_hybrid_wfo_workflow — hedge
rescoring is diagnostic only, NOT used for picks.

v8 vs v7 builder: uses the v8 template so the GLOBAL daily-loss cap carries over
(set per risk level: 9pct=4.5%, 6pct=3.0%, target=0 locked off), hedge magics
8111-8666, and the DT818_pro_v8 EA reference. Cohort tags: ORB_S{N}_v8sp30_may30
(S1-3) / ORB_S{N}_v8sp60_may30 (S4-6) for live A/B attribution.

Writes:
  configs/sets/dt818_pro_v8_9pct_jun06_may30_hybrid.set
  configs/sets/dt818_pro_v8_6pct_jun06_may30_hybrid.set

Then mirror to D:\\v8\\ and verify per feedback_setfile_mirror_d_drive + _always_show_setfile_settings.
"""
from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
TEMPLATE_V8 = ROOT / "configs/sets/dt818_pro_v8_9pct_may30_may23.set"  # has cap + 8xxx magics + v8 globals
DIR_SP30 = ROOT / "output/wfo_orb_v2_may30_spread30"
DIR_SP60 = ROOT / "output/wfo_orb_v2_may30_spread60"
WFO = "may30"
DEPLOY = "jun06"
# (risk_per_stream, total_pct, session_cap_pct, day_outer_pct) — v8.11 hybrid cap.
# 9pct: session 4.5 / day-outer 9.0.  6pct: session 3.0 / day-outer 6.0 (both = 9pct/1.5).
JOBS = [(1.5, 9, 4.5, 9.0), (1.0, 6, 3.0, 6.0)]


def _pick_rank_csv(d: Path, use_hedged: bool) -> Path:
    if use_hedged:
        hedged = d / "oos_rank_hedged.csv"
        if hedged.exists():
            return hedged
        print(f"[WARN] --use-hedged set but no oos_rank_hedged.csv in {d.name}; using parent rank")
    return d / "oos_rank.csv"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--wfo", default=WFO, help="WFO window-key; reads output/wfo_orb_v2_<wfo>_spread{30,60}/.")
    ap.add_argument("--deploy", default=DEPLOY, help="Deploy-week tag used in the output filename.")
    ap.add_argument("--no-hedge", action="store_true",
                     help="Parent-only: disable all 6 hedge streams (_HEDGE_S{i}_Enabled=false); "
                          "output filename gets a _parentonly tag.")
    ap.add_argument("--diverse", action="store_true",
                     help="Enforce 6 param-DISTINCT streams (R,SL,RR,HTP): sp30 picks top-3 distinct, "
                          "sp60 picks top-3 distinct from each other AND the sp30 picks — fixes the "
                          "'4 unique configs' correlation (sp30/sp60 otherwise pick identical winners).")
    ap.add_argument("--use-hedged", action="store_true",
                     help="Use parent+hedge composite rank instead of parent-only (diagnostic; "
                          "collapses cohort distinction — see may23 finding).")
    args = ap.parse_args()
    wfo, deploy = args.wfo, args.deploy
    dir_sp30 = ROOT / f"output/wfo_orb_v2_{wfo}_spread30"
    dir_sp60 = ROOT / f"output/wfo_orb_v2_{wfo}_spread60"

    if not TEMPLATE_V8.exists():
        print(f"missing v8 template: {TEMPLATE_V8}"); return 1
    for d in (dir_sp30, dir_sp60):
        if not (d / "oos_rank.csv").exists():
            print(f"missing WFO output: {d}/oos_rank.csv — run the {wfo} WFO first."); return 1
    template = TEMPLATE_V8.read_text(encoding="utf-8")

    rank_sp30 = _pick_rank_csv(dir_sp30, args.use_hedged)
    rank_sp60 = _pick_rank_csv(dir_sp60, args.use_hedged)
    print(f"[SOURCE] sp30 <- {rank_sp30.relative_to(ROOT)}")
    print(f"[SOURCE] sp60 <- {rank_sp60.relative_to(ROOT)}")
    def _key(r):
        return (int(r["range_minutes"]), int(r["fixed_sl_pts"]),
                round(float(r["rr_ratio"]), 2), round(float(r["half_tp_ratio"]), 2))

    def _pick_distinct(df, n, exclude):
        rows = []
        for _, r in df.iterrows():
            k = _key(r)
            if k in exclude:
                continue
            rows.append(r); exclude.add(k)
            if len(rows) == n:
                break
        return pd.DataFrame(rows)

    if args.diverse:
        full30 = pd.read_csv(rank_sp30)
        full60 = pd.read_csv(rank_sp60)
        seen = set()
        sp30 = _pick_distinct(full30, 3, seen)        # 3 distinct from sp30
        sp60 = _pick_distinct(full60, 3, seen)        # 3 distinct from sp60 AND sp30
        print(f"[DIVERSE] enforcing 6 param-distinct streams")
    else:
        sp30 = pd.read_csv(rank_sp30).head(3)
        sp60 = pd.read_csv(rank_sp60).head(3)
    for lbl, df in (("spread30 (S1-3)", sp30), ("spread60 (S4-6)", df := sp60)):
        print(f"{lbl}:")
        for _, r in df.iterrows():
            print(f"  rank#{int(r['rank'])} R{int(r['range_minutes'])} SL{int(r['fixed_sl_pts'])} "
                  f"RR{r['rr_ratio']} HTP{r['half_tp_ratio']} Exp{int(r['pending_expire_minutes'])}  "
                  f"NP/DD${float(r['np_dd_ratio']):.0f} prof={int(r['prof_count'])}/4")

    hybrid = pd.concat([sp30.iloc[:3].assign(_cohort="sp30"),
                         sp60.iloc[:3].assign(_cohort="sp60")], ignore_index=True)

    for risk_per_stream, total_pct, session_cap, day_outer in JOBS:
        tag = "_parentonly" if args.no_hedge else "_hybrid"
        out_name = f"dt818_pro_v8_{total_pct}pct_{deploy}_{wfo}{tag}.set"
        out_path = ROOT / "configs/sets" / out_name
        text = template
        kind = "PARENT-ONLY" if args.no_hedge else "HYBRID"
        hedge_line = ("Hedges: DISABLED (parent-only)."
                      if args.no_hedge else
                      "Hedges: STOP-ext ExtPts=100 TPMult=3.0 SLMult=1.0 (magics 8111-8666).")

        new_header = f"""; DT818_pro_v8 {kind} - 6-stream ORB rank portfolio + SMA(8,21) cross-exit
; + GLOBAL realized-only daily-loss cap. Generated from {wfo} WFOs (parent-only rank):
;   S1-S3 = top-3 spread=30pt  (output/wfo_orb_v2_{wfo}_spread30/oos_rank.csv)
;   S4-S6 = top-3 spread=60pt  (output/wfo_orb_v2_{wfo}_spread60/oos_rank.csv)
; Cohort tags: ORB_S{{N}}_v8sp30_{wfo} (S1-3) / ORB_S{{N}}_v8sp60_{wfo} (S4-6) for live A/B.
;
; PARENT total risk: {total_pct}.0% ({risk_per_stream}% x 6 streams).
; CAP (realized-only, target off): per-session {session_cap}% (LDN+NY) + whole-day outer {day_outer}%.
; {hedge_line} Use with ea/DT818_pro_v8.mq5.
;
; Spread guard: _MaxSpreadPts=60
"""
        text = re.sub(r"^;.*?Spread guard.*?\n", new_header, text, count=1, flags=re.DOTALL)

        text = re.sub(r"^_RiskPct=[^\n]+",
                      f"_RiskPct={risk_per_stream}||{risk_per_stream}||1||{risk_per_stream}||{risk_per_stream}||N",
                      text, count=1, flags=re.M)
        # v8 cap per risk level (target locked off)
        text = re.sub(r"^_GlobalDailyTargetPct=[^\n]+", "_GlobalDailyTargetPct=0.0||0.0||1||0.0||0.0||N",
                      text, count=1, flags=re.M)
        # v8.11 hybrid cap: day-outer (_GlobalDailyLossPct) + per-session (_SessionCapLossPct).
        text = re.sub(r"^_GlobalDailyLossPct=[^\n]+",
                      f"_GlobalDailyLossPct={day_outer}||{day_outer}||1||{day_outer}||{day_outer}||N",
                      text, count=1, flags=re.M)
        if re.search(r"^_SessionCapLossPct=", text, flags=re.M):
            text = re.sub(r"^_SessionCapLossPct=[^\n]+",
                          f"_SessionCapLossPct={session_cap}||{session_cap}||1||{session_cap}||{session_cap}||N",
                          text, count=1, flags=re.M)
        else:  # template missing the line — insert it right after the day-outer
            text = re.sub(r"^(_GlobalDailyLossPct=[^\n]+)$",
                          rf"\1\n_SessionCapLossPct={session_cap}||{session_cap}||1||{session_cap}||{session_cap}||N",
                          text, count=1, flags=re.M)

        for i, (_, r) in enumerate(hybrid.iterrows(), start=1):
            range_m = int(r['range_minutes']); sl = int(r['fixed_sl_pts'])
            rr = float(r['rr_ratio']); htp = round(float(r['half_tp_ratio']), 2)
            exp = int(r['pending_expire_minutes']); nd = float(r['np_dd_ratio'])
            prof = int(r['prof_count']); cohort = r['_cohort']; orig_rank = int(r['rank'])
            text = re.sub(rf"; ===== ORB_S{i} -- [^\n]+",
                          f"; ===== ORB_S{i} -- {cohort} rank#{orig_rank} {prof}/4 NP/DD$={nd:.0f} (magic {i*1111}) =====",
                          text, count=1)
            text = re.sub(rf"_ORB_S{i}_Comment=[^\n]+",
                          f"_ORB_S{i}_Comment=ORB_S{i}_v8{cohort}_{wfo}", text, count=1)
            text = re.sub(rf"_ORB_S{i}_RangeMinutes=[^\n]+",
                          f"_ORB_S{i}_RangeMinutes={range_m}||{range_m}||1||{range_m}||{range_m}||N", text, count=1)
            text = re.sub(rf"_ORB_S{i}_FixedSL_Pts=[^\n]+",
                          f"_ORB_S{i}_FixedSL_Pts={sl}||{sl}||1||{sl}||{sl}||N", text, count=1)
            text = re.sub(rf"_ORB_S{i}_RR_Ratio=[^\n]+",
                          f"_ORB_S{i}_RR_Ratio={rr}||{rr}||1||{rr}||{rr}||N", text, count=1)
            text = re.sub(rf"_ORB_S{i}_HalfTP_Ratio=[^\n]+",
                          f"_ORB_S{i}_HalfTP_Ratio={htp}||{htp}||1||{htp}||{htp}||N", text, count=1)
            text = re.sub(rf"_ORB_S{i}_PendingExpireMinutes=[^\n]+",
                          f"_ORB_S{i}_PendingExpireMinutes={exp}||{exp}||1||{exp}||{exp}||N", text, count=1)

        for i in range(1, 7):
            cohort = "sp30" if i <= 3 else "sp60"
            text = re.sub(rf"_HEDGE_S{i}_Comment=[^\n]+",
                          f"_HEDGE_S{i}_Comment=ORB_S{i}r_v8{cohort}_{wfo}", text, count=1)
            hmagic = 8000 + i * 111
            text = re.sub(rf"_HEDGE_S{i}_Magic=[^\n]+",
                          f"_HEDGE_S{i}_Magic={hmagic}||{hmagic}||1||{hmagic}||{hmagic}||N", text, count=1)
            # parent-only: turn the hedge stream OFF (bare bool, no inline comment)
            if args.no_hedge:
                text = re.sub(rf"^_HEDGE_S{i}_Enabled=[^\n]+", f"_HEDGE_S{i}_Enabled=false",
                              text, count=1, flags=re.M)

        # MT5 cannot parse an inline ; comment on a BARE-BOOL value line
        # (`_ORB_FractalConfirm=true   ; ...`) -> the input silently falls back to the
        # EA default (false). Templates carry such comments; normalise them to a clean
        # `_Key=true/false` with the comment moved to its own ; line above. (2026-06-05)
        text = re.sub(r"^(_\w+=(?:true|false))[ \t]+;[ \t]*([^\n]*)$", r"; \2\n\1",
                      text, flags=re.M)
        out_path.write_text(text, encoding="utf-8")
        print(f"wrote {out_path}  (risk {total_pct}%, session {session_cap}% / day {day_outer}%, "
              f"hedge {'OFF' if args.no_hedge else 'ON'})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
