"""Recompute + republish APPARENT friction for specific historical dates.

Clears pre-guard-fix artifacts (e.g. 05-22 = +505.3%, 05-21 = -40.1%) that were
published when the sim tick cache hadn't covered the day yet (sim_np~0 -> the
$100 denom floor produced live_np/$100 garbage). This re-runs the v8 parent sim
on that day's live ticks, pulls the day's live parent NP, and republishes the
correct apparent friction through publish_friction (which now guards thin/
incomparable legs).

Apparent friction = (sim_scaled - live) / |sim_scaled| * 100, sim scaled to the
projection baseline balance (same anchor the dashboard uses).

Run: python scripts/recompute_friction_dates.py 2026-05-21 2026-05-22
"""
from __future__ import annotations

import sys
from datetime import datetime, timezone, timedelta, date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "scripts"))

from zgb_sim.scalper_v1 import SymbolMeta
from zgb_sim.orb_fast import simulate_fast
from zgb_sim.tick_loader import kill_mt5_terminal
from sim_orb_oos_today import fetch_window, fetch_meta, row_to_cfg
from compare_v6_v7_portfolio import parse_setfile, build_cfg_for_stream, get_float

DEPOSIT = 10_000.0
SPREAD = 30
SETFILE = ROOT / "configs/sets/dt818_pro_v8_9pct_may30_may23.set"
PARENT_MAGICS = {1111, 2222, 3333, 4444, 5555, 6666}


def live_parent_np(target: date) -> float:
    import MetaTrader5 as mt5
    frm = datetime.combine(target, datetime.min.time(), tzinfo=timezone.utc) - timedelta(hours=6)
    to = datetime.combine(target, datetime.min.time(), tzinfo=timezone.utc) + timedelta(hours=30)
    deals = mt5.history_deals_get(frm, to)
    tot = 0.0
    for d in (deals or []):
        if int(d.magic) not in PARENT_MAGICS: continue
        if int(d.entry) != mt5.DEAL_ENTRY_OUT: continue
        ts = datetime.fromtimestamp(d.time, tz=timezone.utc)
        if ts.date() != target: continue
        tot += float(d.profit) + float(d.commission) + float(d.swap)
    return tot


def get_balance_anchor() -> float:
    """Projection baseline balance from the console (same anchor the App card uses)."""
    import json, os, urllib.request as u
    from zgb_sim.cf_publish import _load_dotenv
    _load_dotenv()
    api = os.environ.get("CONSOLE_API_BASE", "")
    tok = os.environ.get("CONSOLE_READ_TOKEN", "") or os.environ.get("CONSOLE_INGEST_TOKEN", "")
    if api and tok:
        req = u.Request(api.rstrip("/") + "/api/today",
                        headers={"Authorization": f"Bearer {tok}", "User-Agent": "recompute/1.0"})
        b = json.loads(u.urlopen(req, timeout=15).read().decode())
        proj = b.get("projection") or {}
        bal = float(proj.get("baseline_balance") or 0.0)
        if bal > 0:
            return bal
    return 71539.0  # last-known projection baseline fallback


def main():
    dates = [date.fromisoformat(a) for a in sys.argv[1:]]
    if not dates:
        print("usage: recompute_friction_dates.py YYYY-MM-DD [YYYY-MM-DD ...]")
        return 1

    anchor = get_balance_anchor()
    print(f"balance anchor = ${anchor:,.0f}")
    d = parse_setfile(SETFILE)
    risk = get_float(d, "_RiskPct", 1.5)
    cfgs = [build_cfg_for_stream(d, sn, risk) for sn in range(1, 7)]

    sym, m = fetch_meta(None, account="live")
    meta = SymbolMeta(point=m["point"], digits=m["digits"], tick_size=m["tick_size"],
                      tick_value=m["tick_value"], stops_level_pts=m["stops_level"],
                      volume_min=m["volume_min"], volume_max=m["volume_max"],
                      volume_step=m["volume_step"])

    from zgb_sim.cf_publish import publish_friction
    import MetaTrader5 as mt5
    from zgb_sim.mt5_accounts import init_account

    results = []
    for td in dates:
        start = datetime.combine(td, datetime.min.time(), tzinfo=timezone.utc)
        end = start + timedelta(days=1)
        sym2, ticks, m1, m5 = fetch_window(sym, start, end, SPREAD, account="live")
        sim_raw = 0.0
        for cfg in cfgs:
            r = simulate_fast(ticks, m5, m1, cfg, meta, initial_balance=DEPOSIT)
            sim_raw += sum(d2.pnl for d2 in r.deals if d2.kind != "entry")
        # live parent NP for the day (needs a fresh MT5 session post-fetch shutdown)
        init_account("live")
        lp = live_parent_np(td)
        sim_scaled = sim_raw * (anchor / DEPOSIT)
        print(f"\n{td}: sim_raw=${sim_raw:+,.0f} -> sim_scaled=${sim_scaled:+,.0f}  live_parent=${lp:+,.0f}")
        ok = publish_friction(date=td.isoformat(), sim_np=float(sim_scaled), live_np=float(lp),
                              spread_pts=SPREAD, total_risk=9.0,
                              notes=f"recompute (v8 parents) — clears pre-guard artifact")
        print(f"  publish_friction -> {'OK' if ok else 'SKIPPED (guard)'}")
        results.append((td, sim_scaled, lp, ok))
    kill_mt5_terminal()

    print("\nSummary:")
    for td, ss, lp, ok in results:
        fr = (ss - lp) / max(abs(ss), 1) * 100
        print(f"  {td}: friction={fr:+.1f}%  published={ok}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
