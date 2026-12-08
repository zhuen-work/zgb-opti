"""Apply the v8.11/12 per-session cap (Session% + Day-outer%) to the deal-merged
6-stream SIM portfolio, to get the REAL deployed DD (the plain portfolio sim is
uncapped). Reconstructs positions from the ORB sim via FIFO-by-lots, merges the 6
streams, then runs the tested simulate_day cap per broker day.

Validation gate: caps OFF must reproduce the uncapped merged NP within tolerance.
Run: python scripts/cap_portfolio_sim.py --setfile <set> --start .. --end .. --spread 30
"""
import argparse, re, sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path("c:/Users/Zhu-En/zgb-opti")
sys.path.insert(0, str(ROOT / "src")); sys.path.insert(0, str(ROOT / "scripts"))
import sim_orb_oos_today as S
from zgb_sim.scalper_v1 import SymbolMeta
from model_session_cap_wfo import simulate_day, broker_day, SPLIT_HOUR

DEP = 10_000.0


def fifo_positions(deals):
    """Pair entry->exit by FIFO lots within a stream; returns list of
    {entry_ts, exit_ts, pnl, session}. HTP splits attribute pnl proportionally."""
    openp = []  # [entry_ts, lots_left, pnl_accum]
    out = []
    for d in sorted(deals, key=lambda x: x.ts):
        if d.kind == "entry":
            openp.append([d.ts, d.lots, 0.0])
        else:
            rem, pnl, lots0 = d.lots, d.pnl, d.lots
            while rem > 1e-9 and openp:
                pos = openp[0]
                take = min(pos[1], rem)
                pos[2] += pnl * (take / lots0 if lots0 > 0 else 1.0)
                pos[1] -= take; rem -= take
                if pos[1] <= 1e-9:
                    sess = "LDN" if pos[0].hour < SPLIT_HOUR else "NY"
                    out.append({"entry_ts": pos[0], "exit_ts": d.ts, "pnl": pos[2], "session": sess})
                    openp.pop(0)
    return out


def metrics(positions, start_bal):
    eq = [start_bal]; run = start_bal; gw = gl = 0.0; w = l = 0
    for p in sorted(positions, key=lambda x: x["exit_ts"]):
        run += p["pnl"]; eq.append(run)
        if p["pnl"] > 0: gw += p["pnl"]; w += 1
        elif p["pnl"] < 0: gl += -p["pnl"]; l += 1
    np_ = run - start_bal; peak = eq[0]; dd = ddp = 0.0
    for e in eq:
        peak = max(peak, e)
        dd = max(dd, peak - e)
        if peak > 0: ddp = max(ddp, (peak - e) / peak)
    return dict(np=np_, dd=dd, ddp=ddp * 100, pf=gw / gl if gl else float("inf"),
                ndd=np_ / dd if dd else float("inf"), w=w, l=l)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--setfile", required=True)
    ap.add_argument("--start", default="2026-04-18")
    ap.add_argument("--end", default="2026-06-06")
    ap.add_argument("--spread", type=int, default=30)
    ap.add_argument("--risk", type=float, default=1.5)
    ap.add_argument("--ldn", type=float, default=4.5)
    ap.add_argument("--ny", type=float, default=4.5)
    ap.add_argument("--day", type=float, default=9.0)
    args = ap.parse_args()
    S.SPREAD_LIVE = args.spread

    text = (ROOT / args.setfile).read_text()
    def g(i, k, d=None):
        m = re.search(rf"_ORB_S{i}_{k}=([^|]+)\|\|", text); return m.group(1).strip() if m else d
    def gl(k, d):
        m = re.search(rf"_ORB_{k}=([^|\n;]+)", text); return m.group(1).strip() if m else d
    fc = str(gl("FractalConfirm", "true")).lower() == "true"; fw = int(float(gl("FractalWidth", 5)))
    sx = str(gl("SMA_CrossExit", "true")).lower() == "true"
    sf = int(float(gl("SMA_FastPeriod", 8))); ss = int(float(gl("SMA_SlowPeriod", 21)))
    rows = [dict(range_minutes=int(g(i, "RangeMinutes")), fixed_sl_pts=int(g(i, "FixedSL_Pts")),
                 rr_ratio=float(g(i, "RR_Ratio")), half_tp_ratio=float(g(i, "HalfTP_Ratio")),
                 pending_expire_minutes=int(g(i, "PendingExpireMinutes", 240)),
                 fractal_confirm=fc, fractal_width=fw, sma_cross_exit=sx,
                 sma_cross_fast=sf, sma_cross_slow=ss, daily_target_pct=999.0, daily_loss_pct=999.0)
            for i in range(1, 7)]

    start = datetime.strptime(args.start, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    end = datetime.strptime(args.end, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    sym, m = S.fetch_meta(None, account="sim")
    meta = SymbolMeta(point=m["point"], digits=m["digits"], tick_size=m["tick_size"], tick_value=m["tick_value"],
                      stops_level_pts=m["stops_level"], volume_min=m["volume_min"], volume_max=m["volume_max"], volume_step=m["volume_step"])
    sym, ticks, m1, m5 = S.fetch_window(None, start, end, args.spread, account="sim")

    allpos = []
    for i in range(6):
        cfg = S.row_to_cfg(rows[i], f"S{i+1}", args.risk)
        r = S.orb_simulate(ticks, m5, m1, cfg, meta, initial_balance=DEP)
        allpos += fifo_positions(r.deals)
    S.kill_mt5_terminal()

    # group by broker day + running day-start balance
    by_day = defaultdict(list)
    for p in allpos:
        by_day[broker_day(p["exit_ts"])].append(p)
    days = sorted(by_day)

    def run_capped(ldn, ny, day):
        run = DEP; kept = []
        for bd in days:
            dsb = run
            k = simulate_day(by_day[bd], dsb, ldn, ny, day)
            kept += k
            run += sum(x["pnl"] for x in k)
        return kept

    BIG = 1e9
    off = metrics(run_capped(BIG, BIG, BIG), DEP)
    uncapped_all = metrics(allpos, DEP)
    gate = abs(off["np"] - uncapped_all["np"]) < 1.0
    capped = metrics(run_capped(args.ldn, args.ny, args.day), DEP)

    print("=" * 78)
    print(f"  CAPPED PORTFOLIO  |  {Path(args.setfile).name}")
    print(f"  {args.start}->{args.end}  spread={args.spread}  risk={args.risk}%/stream  "
          f"cap LDN{args.ldn}/NY{args.ny}/day{args.day}")
    print("=" * 78)
    print(f"  [gate] caps-off NP=${off['np']:+,.0f} vs uncapped NP=${uncapped_all['np']:+,.0f}  "
          f"{'PASS' if gate else 'FAIL'}")
    print(f"  {'variant':<14}{'NP$':>11}{'maxDD$':>11}{'maxDD%':>9}{'NP/DD$':>8}{'PF':>7}{'W/L':>10}")
    for name, mx in (("UNCAPPED", uncapped_all), ("CAPPED", capped)):
        pf = f"{mx['pf']:.2f}" if mx['pf'] != float('inf') else "inf"
        nd = f"{mx['ndd']:.2f}" if mx['ndd'] != float('inf') else "inf"
        print(f"  {name:<14}{mx['np']:>+11,.0f}{mx['dd']:>11,.0f}{mx['ddp']:>8.1f}%{nd:>8}{pf:>7}{f'{mx[chr(119)]}/{mx[chr(108)]}':>10}")
    print(f"\n  cap effect: NP ${capped['np']-uncapped_all['np']:+,.0f}   "
          f"DD% {capped['ddp']-uncapped_all['ddp']:+.1f}pp ({uncapped_all['ddp']:.0f}%->{capped['ddp']:.0f}%)")
    print("=" * 78)


if __name__ == "__main__":
    main()
