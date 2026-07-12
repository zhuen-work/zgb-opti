"""Snapshot the View C decay-adjusted forward projection for the FB_v1 book.

FB-specific analogue of save_forward_projection.py (which is hardwired to the
ORB/v8 stack: sim_portfolio_6stream + hedge magics). This one:
  1. parses the deployed FB setfile (per-stream SwingN/SLATR/RR/HTPratio/Risk),
  2. deal-merges the 6 streams over the sanity window via fb_sim_bracket
     (EXACT sim path of sim_fb_portfolio.py — M15 bars, no ticks, no hedge),
  3. derives the decay factor from the within-window weekly-NP trend
     ((last_third - first_third)/|first_third|, the same shape the ORB WFO uses),
  4. applies the live haircut (0.94) x decay, scales to live balance,
  5. writes output/forward_projection.json in the schema live_check.py reads.

There is no saved FB WFO slope parquet (unlike ORB), so the decay is computed
from the realized weekly sequence rather than IS->OOS window decay. Method tag
= "view_c_fb_within_window_slope" so it is never confused with the ORB method.

Usage:
  python scripts/save_fb_forward_projection.py \
      --setfile configs/sets/fb_v1_htp_jun06.set --balance 38111.29
  # --balance auto-detects via MT5 if omitted.
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from zgb_sim.tick_loader import load_bars, kill_mt5_terminal
from zgb_sim.fractal_breakout import sig_fb, fb_sim_bracket

SYMBOL = "XAUUSD"
TF = "M15"
DEPOSIT = 10_000.0
HAIRCUT_NP = 0.94
PROJECTION_PATH = ROOT / "output" / "forward_projection.json"


def slope_to_decay(avg_slope_pct: float) -> float:
    """Map avg OOS/forward slope to decay factor (same tiers as ORB View C)."""
    if avg_slope_pct >= -10:
        return 0.90
    if avg_slope_pct >= -30:
        return 0.80
    if avg_slope_pct >= -50:
        return 0.75
    return 0.65


def parse_fb_streams(setpath: Path) -> tuple[list[dict], float]:
    """Parse FB setfile -> ([{label,N,sl,rr,htp,risk,comment}...], total_risk_pct)."""
    text = setpath.read_text(encoding="utf-8")

    def field(pat: str, cast, default=None):
        m = re.search(pat, text)
        if not m:
            return default
        return cast(m.group(1).strip())

    streams = []
    total_risk = 0.0
    for i in range(1, 7):
        N = field(rf"_S{i}_SwingN=([^\n;|]+)", int)
        sl = field(rf"_S{i}_SLATR=([^\n;|]+)", float)
        rr = field(rf"_S{i}_RR=([^\n;|]+)", float)
        htp = field(rf"_S{i}_HTPratio=([^\n;|]+)", float, 0.0)
        risk = field(rf"_S{i}_Risk=([^\n;|]+)", float)
        cmt = field(rf"_S{i}_Comment=([^\n;|]+)", str, f"FB_S{i}")
        if None in (N, sl, rr, risk):
            raise SystemExit(f"[error] setfile missing required _S{i}_* fields")
        streams.append({"label": f"FB_S{i}", "N": N, "sl": sl, "rr": rr,
                        "htp": htp, "risk": risk, "comment": cmt})
        total_risk += risk
    return streams, total_risk


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--setfile", default="configs/sets/fb_v1_htp_jun06.set",
                    help="Deployed FB setfile (default = 9pct htp book).")
    ap.add_argument("--start", default="2026-01-01",
                    help="Sanity-window start for the weekly distribution.")
    ap.add_argument("--end", default="2026-06-07",
                    help="Sanity-window end (pre-live; avoids overlap w/ live days).")
    ap.add_argument("--warmup-start", default="2025-10-01",
                    help="Bar-load start for swing/ATR warmup before --start.")
    ap.add_argument("--spread", type=int, default=30,
                    help="Sim cost in points (default 30, conservative vs ~22 live).")
    ap.add_argument("--balance", type=float, default=None,
                    help="Live balance for scaling. Default = auto-detect via MT5.")
    ap.add_argument("--decay", type=float, default=0.65,
                    help="Forward-decay factor (default 0.65, conservative). FB has "
                         "only 1 OOS window of proof, and the deployed params were "
                         "WFO'd on the recent gold-trend regime, so we do NOT relax "
                         "the discount on the basis of the (in-sample) positive "
                         "weekly trend. Override once a proper FB OOS WFO exists.")
    args = ap.parse_args()

    setpath = ROOT / args.setfile
    streams, total_risk = parse_fb_streams(setpath)

    start = pd.Timestamp(args.start, tz="UTC")
    end = pd.Timestamp(args.end, tz="UTC")

    # Detect live balance if not provided
    balance = args.balance
    if balance is None:
        try:
            import MetaTrader5 as mt5
            if mt5.initialize():
                ai = mt5.account_info()
                if ai is not None:
                    balance = float(ai.balance)
                mt5.shutdown()
        except Exception:
            pass
    if balance is None:
        print("[warn] Could not auto-detect balance; defaulting to $10k baseline.")
        balance = DEPOSIT
    mult = balance / DEPOSIT

    print("=" * 100)
    print("  SAVE FB FORWARD PROJECTION (View C)")
    print(f"  Setfile: {setpath.name}   Streams: {len(streams)}   Total risk: {total_risk:.1f}%"
          f" ({total_risk / 6:.2f}%/stream)")
    print(f"  Live balance: ${balance:,.2f}   Multiplier vs ${DEPOSIT:,.0f} sim: {mult:.2f}x")
    print(f"  Sanity window: {args.start} -> {args.end}   spread {args.spread}pt")
    print("=" * 100)

    try:
        # Init the SIM account so load_bars can pull/refresh the M15 cache.
        # (Do NOT init live here — that strands the sim cache; see
        # feedback_init_account_live_breaks_sim. Balance is passed via --balance.)
        # FALLBACK (2026-07-12): if the terminal has lost the sim login, pull
        # XAUUSD.sc directly from whatever account comes up (the live terminal)
        # WITHOUT touching the sim parquet cache. The FB book trades .sc, so
        # .sc bars are an acceptable (arguably better) source for the sim.
        ws = datetime.fromisoformat(args.warmup_start).replace(tzinfo=timezone.utc)
        we = datetime.fromisoformat(args.end).replace(tzinfo=timezone.utc)
        try:
            from zgb_sim.mt5_accounts import init_account
            init_account("sim")
            b = load_bars(SYMBOL, TF, ws, we).copy()
        except RuntimeError as e:
            print(f"  [warn] sim account unavailable ({e}); falling back to "
                  f"direct XAUUSD.sc pull from the default (live) terminal.")
            import MetaTrader5 as mt5
            if not mt5.initialize():
                raise RuntimeError(f"MT5 init failed: {mt5.last_error()}")
            mt5.symbol_select("XAUUSD.sc", True)
            raw = mt5.copy_rates_range("XAUUSD.sc", mt5.TIMEFRAME_M15, ws, we)
            mt5.shutdown()
            b = pd.DataFrame(raw)
            b["ts"] = pd.to_datetime(b["time"], unit="s", utc=True)
        b["ts"] = pd.to_datetime(b["ts"], utc=True)
        b = b.sort_values("ts").reset_index(drop=True)
        kill_mt5_terminal()

        # Signals computed on FULL history (proper swing confirmation), then masked.
        sigs = {N: sig_fb(b.high.values, b.low.values, b.close.values, N)
                for N in {s["N"] for s in streams}}
        mask = ((b.ts >= start) & (b.ts < end)).values
        sub = b[mask].reset_index(drop=True)

        deals = []          # (ts, label, pnl) across all streams
        curves = []         # per-stream equity (relative to bal0) for portfolio DD
        per_stream = []
        for s in streams:
            r = fb_sim_bracket(sub, sigs[s["N"]][mask], s["sl"], s["rr"], s["htp"],
                               s["risk"], DEPOSIT, cost_pts=args.spread)
            for t, p in r["deals"]:
                deals.append((pd.Timestamp(t, tz="UTC"), s["label"], p))
            eq = pd.Series(np.array(r["equity"]) - DEPOSIT,
                           index=pd.to_datetime(r["equity_ts"], utc=True))
            curves.append(eq)
            d = r.get("deals", [])
            g = sum(p for _, p in d if p > 0)
            ls = -sum(p for _, p in d if p < 0)
            per_stream.append({**{k: s[k] for k in ("label", "N", "sl", "rr", "htp", "risk", "comment")},
                               "np": float(eq.iloc[-1]) if len(eq) else 0.0,
                               "pf": (g / ls if ls > 0 else float("inf")),
                               "trades": len(d)})

        # Portfolio merge (shared account, summed per-bar)
        idx = sorted(set().union(*[c.index for c in curves]))
        port = sum(c.reindex(idx).ffill().fillna(0.0) for c in curves) + DEPOSIT
        port_np = float(port.iloc[-1] - DEPOSIT)
        pk = port.cummax()
        dd_pct = float(((pk - port) / pk).max() * 100)
        dd_abs = float((pk - port).max())
        ndd = port_np / dd_abs if dd_abs > 0 else 0.0
        g_all = sum(p for _, _, p in deals if p > 0)
        l_all = -sum(p for _, _, p in deals if p < 0)
        pf_all = g_all / l_all if l_all > 0 else float("inf")
        wr = 100.0 * sum(1 for _, _, p in deals if p > 0) / len(deals) if deals else 0.0

        # Weekly distribution
        weekly = defaultdict(float)
        for ts, _lbl, p in deals:
            wk = ts.isocalendar()
            weekly[(wk[0], wk[1])] += p
        weeks_chrono = [weekly[k] for k in sorted(weekly)]
        week_pnls = sorted(weeks_chrono)
        n_weeks = len(week_pnls)
        weeks_green = sum(1 for p in week_pnls if p > 0)
        wk_mean = sum(week_pnls) / n_weeks if n_weeks else 0.0
        wk_med = week_pnls[n_weeks // 2] if n_weeks else 0.0
        wk_p10 = week_pnls[max(0, int(n_weeks * 0.10))] if n_weeks else 0.0
        wk_p90 = week_pnls[min(n_weeks - 1, int(n_weeks * 0.90))] if n_weeks else 0.0
        wk_best = week_pnls[-1] if n_weeks else 0.0
        wk_worst = week_pnls[0] if n_weeks else 0.0
        wk_std = ((sum((p - wk_mean) ** 2 for p in week_pnls) / n_weeks) ** 0.5) if n_weeks else 0.0

        # In-sample weekly trend (INFORMATIONAL ONLY): (last_third-first_third)/|first_third|.
        # A POSITIVE trend here means the deployed params fit the recent gold-trend
        # regime -> that is overfit risk, NOT forward robustness, so we deliberately
        # do NOT feed it to slope_to_decay to relax the discount. Decay is a
        # conservative fixed input (--decay, default 0.65) until a real FB OOS WFO
        # exists. We surface what slope_to_decay WOULD have said for transparency.
        if n_weeks >= 3:
            k = max(1, n_weeks // 3)
            first = sum(weeks_chrono[:k]) / k
            last = sum(weeks_chrono[-k:]) / k
            insample_trend_pct = ((last - first) / abs(first) * 100) if first != 0 else 0.0
        else:
            insample_trend_pct = 0.0
        decay = args.decay
        combined = HAIRCUT_NP * decay
        # live_check renders avg_oos_slope_pct as "avg slope" (implying OOS decay).
        # We have NO measured OOS slope for FB, and the in-sample trend is a
        # different quantity (and overfit-prone), so report a neutral 0.0 there to
        # avoid a misleading positive slope next to the conservative decay. The
        # real in-sample trend lives in its own field below.
        avg_slope_pct = 0.0

        def scale(x):
            return x * combined * mult

        print(f"  Portfolio sim (sanity window, ${DEPOSIT:,.0f} base, {total_risk:.0f}% risk):")
        print(f"    {'stream':>8} {'N':>3} {'SL':>4} {'RR':>4} {'HTP':>4} {'NP$':>9} {'PF':>6} {'trades':>7}  comment")
        for ps in per_stream:
            print(f"    {ps['label']:>8} {ps['N']:>3} {ps['sl']:>4.1f} {ps['rr']:>4.1f} {ps['htp']:>4.1f}"
                  f" {ps['np']:>+9.0f} {ps['pf']:>6.2f} {ps['trades']:>7}  {ps['comment']}")
        print(f"    COMBINED NP=${port_np:+,.0f} ({port_np / DEPOSIT * 100:+.0f}%)  "
              f"DD={dd_pct:.1f}% (${dd_abs:,.0f})  NDD={ndd:.2f}  PF={pf_all:.2f}  "
              f"trades={len(deals)}  WR={wr:.1f}%")
        print(f"  In-sample weekly trend: {insample_trend_pct:+.1f}% "
              f"(slope_to_decay would say {slope_to_decay(insample_trend_pct):.2f}; "
              f"NOT used -- overfit risk).")
        print(f"  Decay (conservative fixed): {decay:.2f}  "
              f"x live_haircut {HAIRCUT_NP:.2f} = combined {combined:.3f}")
        print(f"  Green-week prob: {weeks_green}/{n_weeks} = {weeks_green / n_weeks * 100 if n_weeks else 0:.0f}%")

        proj = {
            "saved_at": datetime.now(timezone.utc).isoformat(),
            "setfile": setpath.name,
            "ea": "FB_v1.mq5",
            "ea_version": "FB_v1 fractal-breakout ORB-style bracket, no hedge",
            "method": "view_c_fb_conservative_decay",
            "deposit_sim": DEPOSIT,
            "baseline_balance": balance,
            "balance_multiplier": mult,
            "spread_pts": args.spread,
            "total_risk_pct": total_risk,
            "decay_factor": decay,
            "decay_note": "conservative fixed 0.65 (1 OOS window; in-sample trend NOT used)",
            "live_haircut_np": HAIRCUT_NP,
            "combined_haircut": combined,
            "avg_oos_slope_pct": avg_slope_pct,
            "in_sample_weekly_trend_pct": insample_trend_pct,
            "sanity_window": {"start": args.start, "end": args.end, "iso_weeks": n_weeks},
            "raw_sim": {
                "portfolio_np": port_np, "dd_pct": dd_pct, "dd_abs": dd_abs,
                "ndd": ndd, "pf": pf_all, "trades": len(deals), "wr": wr,
            },
            "per_stream": per_stream,
            "weekly_live": {
                "mean_np": scale(wk_mean), "median_np": scale(wk_med),
                "p10_np": scale(wk_p10), "p90_np": scale(wk_p90),
                "worst_np": scale(wk_worst), "best_np": scale(wk_best),
                "std_np": wk_std * combined * mult,
                "green_week_prob": weeks_green / n_weeks if n_weeks else 0.0,
                "expected_roi_pct": (scale(wk_mean) / balance * 100) if balance > 0 else 0.0,
                "n_sample_weeks": n_weeks,
            },
            "daily_live": {
                "mean_np": scale(wk_mean) / 5.0,
                "p10_np": scale(wk_p10) / 5.0,
                "p90_np": scale(wk_p90) / 5.0,
                "expected_roi_pct": (scale(wk_mean) / 5.0 / balance * 100) if balance > 0 else 0.0,
            },
            "tolerance": {
                # live_check reads daily_outlier_red_usd + single_week_red_usd
                "daily_outlier_red_usd": scale(wk_worst) / 5.0 * 1.5,
                "single_week_red_usd": scale(wk_worst) * 1.5,
                "consecutive_red_weeks": 2,
            },
        }

        PROJECTION_PATH.parent.mkdir(parents=True, exist_ok=True)
        PROJECTION_PATH.write_text(json.dumps(proj, indent=2))
        print(f"\n  Saved projection -> {PROJECTION_PATH}")

        # Push to console (fails-open if unconfigured).
        try:
            from zgb_sim.cf_publish import publish_projection
            if publish_projection(proj):
                print("  Published to console.")
        except Exception as e:
            print(f"  [cf_publish] skipped: {type(e).__name__}: {e}")

        print(f"\n  Weekly LIVE expectation: mean ${proj['weekly_live']['mean_np']:+,.0f}"
              f"  (range ${proj['weekly_live']['p10_np']:+,.0f}"
              f"  ..  ${proj['weekly_live']['p90_np']:+,.0f})")
        print(f"  Daily  LIVE expectation: mean ${proj['daily_live']['mean_np']:+,.0f}"
              f"  ROI {proj['daily_live']['expected_roi_pct']:+.2f}%")
        print(f"  Weekly investigation trigger: worse than ${proj['tolerance']['single_week_red_usd']:+,.0f}")
        print(f"  Daily  investigation trigger: worse than ${proj['tolerance']['daily_outlier_red_usd']:+,.0f}")
    finally:
        kill_mt5_terminal()
    return 0


if __name__ == "__main__":
    sys.exit(main())
