"""Per-day CUMULATIVE sim-vs-live divergence over a trailing window, for the
dashboard "Sim vs Live" trend (repoints the old, near-dead SL-slippage card —
FB rarely hits SLs, so slippage was sparse; sim-vs-live has data every day).

For each date D in the window:
  sim_cum_$10k[D]  = deployed setfile's 6 streams, deal-merged on $10k, equity at D-end
  live_cum[D]      = cumulative live FB-parent closed NP through D (real $)
  sim_scaled[D]    = sim_cum_$10k[D] x (anchor / 10000)   anchor = window-start balance
  friction_pct[D]  = (sim_scaled - live_cum) / |sim_scaled| x 100  (>0 = sim optimistic)
Published via publish_friction (lands in daily_friction.friction_pct). Cumulative
(not per-day) so multi-day positions + the 3h broker-tz edge wash out.

Run: python scripts/sim_vs_live_divergence.py [--days 14] [--publish]
"""
from __future__ import annotations
import argparse, sys
from datetime import datetime, timezone, timedelta
from pathlib import Path
import numpy as np, pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src")); sys.path.insert(0, str(ROOT / "scripts"))
from zgb_sim.fractal_breakout import sig_fb, fb_sim_bracket

SYM, COST, DEP = "XAUUSD.sc", 30, 10000.0
PARENT = {41001, 41002, 41003, 41004, 41005, 41006}


def parse_streams(text):
    import re
    out = []
    for i in range(1, 7):
        def f(k, cast=float):
            m = re.search(rf"_S{i}_{k}=([^\n;|]+)", text)
            return cast(m.group(1).strip()) if m else None
        N, sl, rr, htp, risk = f("SwingN", int), f("SLATR"), f("RR"), f("HTPratio"), f("Risk")
        if None not in (N, sl, rr, risk):
            out.append({"N": N, "sl": sl, "rr": rr, "htp": htp or 0.0, "risk": risk})
    return out


def compute(mt5, setfile_path, days, broker_offset, current_balance):
    """Returns list of {date, sim_scaled, live_cum, friction_pct} per window date."""
    end = datetime.now(timezone.utc)
    start = (end - timedelta(days=days)).replace(hour=0, minute=0, second=0, microsecond=0)
    # --- live: closed FB-parent deals, bucketed by REAL-UTC date ---
    raw = mt5.history_deals_get(start + broker_offset, end + broker_offset) or ()
    off_s = int(broker_offset.total_seconds())
    live_by_date = {}
    for d in raw:
        if d.symbol != SYM or d.entry != 1 or int(d.magic) not in PARENT:
            continue
        dt = datetime.fromtimestamp(d.time - off_s, tz=timezone.utc).date()  # broker->real UTC
        live_by_date[dt] = live_by_date.get(dt, 0.0) + d.profit
    total_live = sum(live_by_date.values())
    anchor = current_balance - total_live  # window-start balance
    # --- sim: deal-merge deployed streams over [start,end] on $10k -> equity curve ---
    streams = parse_streams(setfile_path.read_text())
    bars = mt5.copy_rates_range(SYM, mt5.TIMEFRAME_M15,
                                start - timedelta(days=30), end)
    b = pd.DataFrame(bars); b["ts"] = pd.to_datetime(b["time"], unit="s", utc=True)
    b = b.sort_values("ts").reset_index(drop=True)
    mask = ((b.ts >= pd.Timestamp(start)) & (b.ts < pd.Timestamp(end))).values
    sub = b[mask].reset_index(drop=True)
    sigs = {}
    for s in streams:
        sigs.setdefault(s["N"], sig_fb(b.high.values, b.low.values, b.close.values, s["N"]))
    curves = []
    for s in streams:
        r = fb_sim_bracket(sub, sigs[s["N"]][mask], s["sl"], s["rr"], s["htp"], s["risk"], DEP, cost_pts=COST)
        curves.append(pd.Series(np.array(r["equity"]) - DEP, index=pd.to_datetime(r["equity_ts"], utc=True)))
    idx = sorted(set().union(*[c.index for c in curves])) if curves else []
    port = sum(c.reindex(idx).ffill().fillna(0.0) for c in curves) if curves else pd.Series(dtype=float)
    # --- per-date cumulative rows (start at first LIVE date; earlier dates have
    # sim but no live = spurious 100% friction since FB wasn't live yet) ---
    first_live = min(live_by_date) if live_by_date else None
    dates = sorted(set(live_by_date) | {ts.date() for ts in idx})
    if first_live is not None:
        dates = [D for D in dates if D >= first_live]
    rows, live_cum = [], 0.0
    for D in dates:
        live_cum += live_by_date.get(D, 0.0)
        day_end = pd.Timestamp(datetime.combine(D, datetime.max.time()), tz="UTC")
        sim_cum_10k = float(port[port.index <= day_end].iloc[-1]) if len(port[port.index <= day_end]) else 0.0
        sim_scaled = sim_cum_10k * (anchor / DEP)
        rows.append({"date": D.isoformat(), "sim_cum_10k": sim_cum_10k,
                     "sim_scaled": sim_scaled, "live_cum": live_cum,
                     "friction_pct": (sim_scaled - live_cum) / abs(sim_scaled) * 100 if abs(sim_scaled) > 1 else 0.0})
    return rows, anchor


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=14)
    ap.add_argument("--publish", action="store_true")
    args = ap.parse_args()
    import MetaTrader5 as mt5
    from zgb_sim.mt5_accounts import init_account, get_broker_offset
    from zgb_sim.tick_loader import kill_mt5_terminal
    spec = init_account("live")
    try:
        ai = mt5.account_info()
        bo = get_broker_offset(spec.symbol)
        sf = sorted((ROOT / "configs/sets").glob("fb_v1_htp_*.set"))
        import json
        try:
            name = json.loads((ROOT / "output/forward_projection.json").read_text()).get("setfile")
            sfp = ROOT / "configs/sets" / name if name else sf[-1]
        except Exception:
            sfp = sf[-1]
        rows, anchor = compute(mt5, sfp, args.days, bo, float(ai.balance))
        print(f"setfile={sfp.name}  anchor(win-start)=${anchor:,.0f}  balance=${ai.balance:,.0f}")
        print(f"  {'date':<12}{'sim_cum$10k':>12}{'sim_scaled':>12}{'live_cum':>12}{'friction%':>11}")
        for r in rows:
            print(f"  {r['date']:<12}{r['sim_cum_10k']:>+12.0f}{r['sim_scaled']:>+12.0f}"
                  f"{r['live_cum']:>+12.0f}{r['friction_pct']:>+10.1f}%")
        if args.publish:
            from zgb_sim.cf_publish import publish_friction
            n = 0
            for r in rows:
                if publish_friction(date=r["date"], sim_np=r["sim_scaled"], live_np=r["live_cum"],
                                    notes="sim_vs_live cumulative divergence"):
                    n += 1
            print(f"\n  published {n}/{len(rows)} date rows (publish_friction guards skip thin/extreme).")
    finally:
        mt5.shutdown(); kill_mt5_terminal()
    return 0


if __name__ == "__main__":
    sys.exit(main())
