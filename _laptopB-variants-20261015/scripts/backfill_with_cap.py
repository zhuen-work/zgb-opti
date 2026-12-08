"""Parent-only vs parent+hedge on live deals, WITH the per-session cap APPLIED
(the fixed v8.11 logic via simulate_day's per-day session machinery).

Both arms get the SAME cap (per-session LDN/NY + whole-day outer), driven by each
arm's own realized stream:
  - PARENT-ONLY capped  : cap sees parent realized; blocks parent entries (simulate_day).
  - PARENT+HEDGE capped : cap sees parent+hedge realized; blocks parent entries; a hedge
                          is kept iff its triggering parent survived (hedges never blocked
                          by the cap directly — they fire off whatever parents enter).

Hedge<->parent link: a STOP-ext hedge (magic 8xxx) of stream s fires off stream s's
parent SL, so each hedge links to the same-stream parent with the latest exit at/just
before the hedge's entry. Thresholds use the REAL day-start balance (same reference for
both arms); equity curve for maxDD is each arm's counterfactual cap-ON balance.

Validation gate: with caps OFF (BIG) this MUST reproduce the uncapped backfill
(parent -47,792 / parent+hedge -78,569 over 21d) or it aborts.

Run: python scripts/backfill_with_cap.py --days 21 --ldn 4.5 --ny 4.5 --day 9.0
"""
from __future__ import annotations
import argparse
import sys
from collections import defaultdict
from datetime import datetime, timezone, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "scripts"))

import MetaTrader5 as mt5
from zgb_sim.mt5_accounts import init_account
from zgb_sim.tick_loader import kill_mt5_terminal
from model_session_cap_wfo import (simulate_day, broker_day, SPLIT_HOUR,
                                    PARENT_MAGICS, BROKER_OFFSET_H)

HEDGE_MAGICS = {8111, 8222, 8333, 8444, 8555, 8666,
                9222, 10333, 11444, 12555, 13666}
STREAM_OF = {1111: 1, 2222: 2, 3333: 3, 4444: 4, 5555: 5, 6666: 6,
             8111: 1, 8222: 2, 8333: 3, 8444: 4, 8555: 5, 8666: 6,
             9222: 2, 10333: 3, 11444: 4, 12555: 5, 13666: 6}
BIG = 1e9


def pull(since):
    init_account("live")
    bal_now = mt5.account_info().balance
    login = mt5.account_info().login
    deals = list(mt5.history_deals_get(since - timedelta(hours=6),
                                        datetime.now(timezone.utc) + timedelta(hours=6)) or [])
    kill_mt5_terminal()

    effects = []
    for d in deals:
        ts = datetime.fromtimestamp(d.time, tz=timezone.utc)
        if ts < since:
            continue
        effects.append((ts, float(d.profit) + float(d.commission) + float(d.swap)))
    effects.sort(key=lambda x: x[0])
    window_start_bal = bal_now - sum(e for _, e in effects)
    day_start_bal, run = {}, window_start_bal
    for ts, eff in effects:
        bd = broker_day(ts)
        day_start_bal.setdefault(bd, run)
        run += eff

    ins = {}
    parents, hedges = defaultdict(list), defaultdict(list)
    for d in deals:
        mg = int(d.magic)
        if mg not in PARENT_MAGICS and mg not in HEDGE_MAGICS:
            continue
        ts = datetime.fromtimestamp(d.time, tz=timezone.utc)
        if int(d.entry) == mt5.DEAL_ENTRY_IN:
            ins[int(d.position_id)] = d
        elif int(d.entry) == mt5.DEAL_ENTRY_OUT:
            if ts < since:
                continue
            ind = ins.get(int(d.position_id))
            pnl = float(d.profit) + float(d.commission) + float(d.swap)
            ets = datetime.fromtimestamp(ind.time_msc / 1000, tz=timezone.utc) if ind else ts
            rec = {"entry_ts": ets, "exit_ts": ts, "pnl": pnl,
                   "session": "LDN" if ets.hour < SPLIT_HOUR else "NY",
                   "stream": STREAM_OF.get(mg, 0)}
            (parents if mg in PARENT_MAGICS else hedges)[broker_day(ts)].append(rec)
    return parents, hedges, day_start_bal, window_start_bal, bal_now, login


def link_hedges(parents_day, hedges_day):
    """For each hedge, set parent_local = index into parents_day of its trigger parent
    (same stream, latest exit <= hedge.entry). None if unlinkable."""
    for h in hedges_day:
        best, best_ts = None, None
        for j, p in enumerate(parents_day):
            if p["stream"] != h["stream"]:
                continue
            if p["exit_ts"] <= h["entry_ts"] and (best_ts is None or p["exit_ts"] > best_ts):
                best, best_ts = j, p["exit_ts"]
        h["parent_local"] = best


def simulate_day_combined(parents, hedges, day_start_bal, ldn_pct, ny_pct, day_pct):
    """Returns (kept_parent_recs, kept_hedge_recs). Parents gated by cap; hedges kept iff
    their linked parent kept; both contribute to realized that drives the locks."""
    link_hedges(parents, hedges)
    pos = [{**p, "kind": "P"} for p in parents] + [{**h, "kind": "H"} for h in hedges]
    np_p = len(parents)  # hedge.parent_local indexes into `parents`, == same index in pos
    events = []
    for i, p in enumerate(pos):
        events.append((p["entry_ts"], 0, i))
        events.append((p["exit_ts"], 1, i))
    events.sort(key=lambda e: (e[0], e[1]))
    ldn_real = ny_real = day_real = 0.0
    ldn_lock = ny_lock = day_lock = False
    ny_start_bal = None
    kept = [False] * len(pos)
    for ts, etype, i in events:
        p = pos[i]; sess = p["session"]
        if etype == 0:
            if sess == "NY" and ny_start_bal is None:
                ny_start_bal = day_start_bal + day_real
            if p["kind"] == "P":
                sess_lock = ldn_lock if sess == "LDN" else ny_lock
                kept[i] = not (sess_lock or day_lock)
            else:  # hedge: kept iff its parent kept (cap never blocks hedges)
                pl = p["parent_local"]
                kept[i] = kept[pl] if pl is not None else True
        else:
            if not kept[i]:
                continue
            day_real += p["pnl"]
            if sess == "LDN":
                ldn_real += p["pnl"]
                if not ldn_lock and ldn_real <= -ldn_pct / 100.0 * day_start_bal:
                    ldn_lock = True
            else:
                ny_real += p["pnl"]
                nysb = ny_start_bal if ny_start_bal is not None else day_start_bal
                if not ny_lock and ny_real <= -ny_pct / 100.0 * nysb:
                    ny_lock = True
            if not day_lock and day_real <= -day_pct / 100.0 * day_start_bal:
                day_lock = True
    kp = [pos[i] for i in range(np_p) if kept[i]]
    kh = [pos[i] for i in range(np_p, len(pos)) if kept[i]]
    return kp, kh


def curve_metrics(recs, start_bal):
    recs = sorted(recs, key=lambda r: r["exit_ts"])
    eq = [start_bal]; run = start_bal
    gw = gl = 0.0; w = l = 0
    for r in recs:
        run += r["pnl"]; eq.append(run)
        if r["pnl"] > 0: gw += r["pnl"]; w += 1
        elif r["pnl"] < 0: gl += -r["pnl"]; l += 1
    np_ = run - start_bal
    peak = eq[0]; dd = 0.0; ddp = 0.0
    for e in eq:
        peak = max(peak, e)
        if peak - e > dd: dd = peak - e
        if peak > 0 and (peak - e) / peak > ddp: ddp = (peak - e) / peak
    return {"np": np_, "dd": dd, "ddp": ddp * 100, "pf": gw / gl if gl > 0 else float("inf"),
            "w": w, "l": l, "ndd": np_ / dd if dd > 0 else float("inf")}, recs


def run_both(parents, hedges, day_start_bal, window_start_bal, ldn, ny, day):
    days = sorted(set(parents) | set(hedges))
    run_p = run_ph = window_start_bal
    kept_p_all, kept_ph_all = [], []
    for bd in days:
        dsb = day_start_bal.get(bd, run_p)
        # parent-only arm (tested simulate_day on parents)
        kp = simulate_day(parents.get(bd, []), dsb, ldn, ny, day)
        kept_p_all += kp
        run_p += sum(k["pnl"] for k in kp)
        # parent+hedge arm
        kpc, khc = simulate_day_combined(parents.get(bd, []), hedges.get(bd, []), dsb, ldn, ny, day)
        kept_ph_all += kpc + khc
    return kept_p_all, kept_ph_all


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=21)
    ap.add_argument("--start", default=None, help="Fixed ISO start date (UTC), e.g. 2026-05-14. "
                    "Overrides --days; anchors the window so window-start balance is reproducible.")
    ap.add_argument("--ldn", type=float, default=4.5)
    ap.add_argument("--ny", type=float, default=4.5)
    ap.add_argument("--day", type=float, default=9.0)
    args = ap.parse_args()

    since = (datetime.fromisoformat(args.start).replace(tzinfo=timezone.utc)
             if args.start else datetime.now(timezone.utc) - timedelta(days=args.days))
    parents, hedges, dsb, wsb, bal_now, login = pull(since)

    # ---- validation gate: caps OFF must reproduce uncapped ----
    kp0, kph0 = run_both(parents, hedges, dsb, wsb, BIG, BIG, BIG)
    np_p0 = sum(k["pnl"] for k in kp0)
    np_ph0 = sum(k["pnl"] for k in kph0)
    uncapped_ph = bal_now - wsb
    gate_ok = abs(np_ph0 - uncapped_ph) < 1.0
    print(f"[VALIDATION] caps-OFF parent-only NP=${np_p0:+,.0f}  parent+hedge NP=${np_ph0:+,.0f}")
    print(f"[VALIDATION] uncapped account move=${uncapped_ph:+,.0f}  "
          f"gate={'PASS' if gate_ok else 'FAIL — ABORT'}")
    if not gate_ok:
        print("Aborting: capped model does not reduce to uncapped reality with caps off.")
        return 1

    # ---- capped run ----
    kp, kph = run_both(parents, hedges, dsb, wsb, args.ldn, args.ny, args.day)
    pm, _ = curve_metrics(kp, wsb)
    phm, _ = curve_metrics(kph, wsb)

    line = "=" * 80
    print("\n" + line)
    print(f"  PARENT-ONLY vs PARENT+HEDGE — WITH CAP (LDN {args.ldn}% / NY {args.ny}% / DAY {args.day}%)")
    print(f"  live acct {login}  |  {args.days}d ({since.date()} -> {datetime.now(timezone.utc).date()})")
    print(f"  window-start ${wsb:,.0f}  current ${bal_now:,.0f}")
    print(line)
    hdr = f"  {'Variant (capped)':<20}{'NP$':>12}{'maxDD$':>12}{'maxDD%':>9}{'NP/DD$':>9}{'PF':>7}{'W/L':>10}"
    print(hdr); print("  " + "-" * (len(hdr) - 2))
    for name, m in (("PARENT ONLY", pm), ("PARENT+HEDGE", phm)):
        pf = f"{m['pf']:.2f}" if m['pf'] != float('inf') else "inf"
        nd = f"{m['ndd']:.2f}" if m['ndd'] != float('inf') else "inf"
        wl = f"{m['w']}/{m['l']}"
        print(f"  {name:<20}{m['np']:>+12,.0f}{m['dd']:>12,.0f}{m['ddp']:>8.1f}%{nd:>9}{pf:>7}{wl:>10}")
    print(f"\n  Hedge marginal (capped): NP ${phm['np']-pm['np']:+,.0f}   "
          f"DD$ {phm['dd']-pm['dd']:+,.0f}   DD% {phm['ddp']-pm['ddp']:+.1f}pp")

    # per-week
    print("\n  PER-WEEK (ISO, capped):  parent NP | +hedge NP | hedge delta | winner")
    wp = defaultdict(float); wph = defaultdict(float)
    for r in kp:
        wp[r["exit_ts"].isocalendar()[:2]] += r["pnl"]
    for r in kph:
        wph[r["exit_ts"].isocalendar()[:2]] += r["pnl"]
    pw = phw = 0
    for wk in sorted(set(wp) | set(wph)):
        a, b = wp[wk], wph[wk]
        win = "PARENT" if a > b else ("HEDGE" if b > a else "tie")
        if a > b: pw += 1
        elif b > a: phw += 1
        print(f"    {wk[0]}-W{wk[1]:<2}  parent ${a:>+9,.0f} | +hedge ${b:>+9,.0f} | d ${b-a:>+8,.0f} | {win}")
    print(f"    -> weeks won: PARENT {pw} / HEDGE {phw}")
    print(line)
    print("  VERDICT (capped):")
    if pm['np'] >= phm['np'] and pm['dd'] <= phm['dd']:
        print("    PARENT-ONLY dominates even WITH the cap (>= NP AND <= DD).")
    elif phm['np'] >= pm['np'] and phm['dd'] <= pm['dd']:
        print("    PARENT+HEDGE dominates WITH the cap (>= NP AND <= DD).")
    else:
        better = "PARENT-ONLY" if pm['ndd'] > phm['ndd'] else "PARENT+HEDGE"
        print(f"    No strict dominance; higher risk-adjusted NP/DD$: {better}.")
    print(line)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
