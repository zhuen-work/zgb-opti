"""Daily live-account pulse for the trading account.

Workflow:
  1. Init Vantage MT5 (launches terminal64 if not running)
  2. Read last check timestamp; default to 24h ago
  3. Pull closed deals since last check (filtered to symbol + relevant magics)
  4. Aggregate per-magic stream: trades, wins, losses, P&L
  5. Read current account balance/equity
  6. Append events to journal file; update last_check timestamp
  7. Print summary; close MT5 cleanly

Usage:
  python scripts/live_check.py [--since YYYY-MM-DD] [--symbol XAUUSD.sc]

Triggered by the user typing "/live-check" in chat.
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))


def print_projection_vs_actual(today_np: float, wtd_np: float, current_balance: float) -> None:
    """Read output/forward_projection.json and print actual vs View C expectation."""
    if not PROJECTION_PATH.exists():
        return
    try:
        proj = json.loads(PROJECTION_PATH.read_text())
    except Exception:
        return

    # Scale projection from its baseline_balance to today's balance.
    base_bal = float(proj.get("baseline_balance", current_balance))
    scale = current_balance / base_bal if base_bal > 0 else 1.0
    wk = proj.get("weekly_live", {})
    dly = proj.get("daily_live", {})
    tol = proj.get("tolerance", {})

    daily_mean = dly.get("mean_np", 0.0) * scale
    daily_p10 = dly.get("p10_np", 0.0) * scale
    daily_p90 = dly.get("p90_np", 0.0) * scale
    daily_red_trip = tol.get("daily_outlier_red_usd", -25_000.0) * scale
    weekly_mean = wk.get("mean_np", 0.0) * scale
    weekly_p10 = wk.get("p10_np", 0.0) * scale
    weekly_p90 = wk.get("p90_np", 0.0) * scale
    week_red_trip = tol.get("single_week_red_usd", -50_000.0) * scale

    def status(actual, p10, p90, mean):
        if actual >= p90:
            return f"ABOVE p90 (best 10%)"
        if actual >= mean:
            return f"above mean"
        if actual >= p10:
            return f"in expected range"
        return f"BELOW p10 (worst 10%)"

    def trip(actual, trip_threshold):
        if trip_threshold < 0 and actual <= trip_threshold:
            return "  !! TRIGGER: investigation threshold breached"
        return ""

    print("\n" + "=" * 78)
    print(f"  PROJECTION vs ACTUAL  (View C, setfile: {proj.get('setfile', '?')})")
    print(f"  Decay {proj.get('decay_factor', 0):.2f} x live_haircut {proj.get('live_haircut_np', 0):.2f}"
          f" = combined {proj.get('combined_haircut', 0):.3f}    "
          f"avg slope {proj.get('avg_oos_slope_pct', 0):+.1f}%")
    if abs(scale - 1.0) > 0.01:
        print(f"  Balance-scaled to current ${current_balance:,.0f} (proj baseline ${base_bal:,.0f}, x{scale:.2f})")
    print("-" * 78)
    print(f"  {'Metric':<22} {'Actual':>12} {'Expected mean':>15} {'p10':>12} {'p90':>12}  Status")
    print(f"  {'TODAY (daily window)':<22} ${today_np:>+10,.0f}  ${daily_mean:>+13,.0f}"
          f"  ${daily_p10:>+10,.0f}  ${daily_p90:>+10,.0f}  {status(today_np, daily_p10, daily_p90, daily_mean)}")
    print(f"  {'WEEK-to-date (7d)':<22} ${wtd_np:>+10,.0f}  ${weekly_mean:>+13,.0f}"
          f"  ${weekly_p10:>+10,.0f}  ${weekly_p90:>+10,.0f}  {status(wtd_np, weekly_p10, weekly_p90, weekly_mean)}")
    print()
    if today_np <= daily_red_trip:
        print(f"  !! DAILY outlier: ${today_np:+,.0f} <= trigger ${daily_red_trip:+,.0f} -- investigate today's fills.")
        try:
            from zgb_sim.cf_publish import publish_alert
            publish_alert("critical", "daily_red",
                f"Daily P&L ${today_np:+,.0f} breached trigger ${daily_red_trip:+,.0f}",
                context={"today_np": today_np, "trigger": daily_red_trip,
                         "balance": current_balance, "setfile": proj.get("setfile")})
        except Exception:
            pass
    if wtd_np <= week_red_trip:
        print(f"  !! WEEKLY outlier: ${wtd_np:+,.0f} <= trigger ${week_red_trip:+,.0f} -- pause + re-eval setfile.")
        try:
            from zgb_sim.cf_publish import publish_alert
            publish_alert("critical", "weekly_red",
                f"7d P&L ${wtd_np:+,.0f} breached trigger ${week_red_trip:+,.0f}",
                context={"wtd_np": wtd_np, "trigger": week_red_trip,
                         "balance": current_balance, "setfile": proj.get("setfile")})
        except Exception:
            pass
    print("=" * 78)

# MT5 Files dir (sandbox accessible to read EAs but useful for our journal too)
MT5_FILES_DIR = Path("C:/Users/Zhu-En/AppData/Roaming/MetaQuotes/Terminal/AE2CC2E013FDE1E3CDF010AA51C60400/MQL5/Files")
JOURNAL = MT5_FILES_DIR / "dt818_pro_journal.jsonl"
LAST_CHECK = MT5_FILES_DIR / "last_check.txt"

DEFAULT_SYMBOL = "XAUUSD"
PROJECTION_PATH = ROOT / "output" / "forward_projection.json"
# FB_v1 (Fractal Breakout) production streams — magics 41001..41006, NO hedge.
# Replaced the v8/ORB parent (1111..6666) + reverse-hedge (8111..8666) mapping
# when the live account switched to FB_v1 (2026-06-08). Legacy v8 deals fall
# through to "m<magic>" labelling.
STREAM_NAMES = {41001: "FB_S1", 41002: "FB_S2", 41003: "FB_S3",
                41004: "FB_S4", 41005: "FB_S5", 41006: "FB_S6"}
# Parent magics vs hedge magics — FB_v1 has NO hedge, so HEDGE_MAGICS is empty
# (the parent-vs-hedge split collapses to all-parent, which is correct).
PARENT_MAGICS = {41001, 41002, 41003, 41004, 41005, 41006}
HEDGE_MAGICS  = set()  # FB_v1 has no hedge layer
# FALLBACK-ONLY stream-source mapping. The live mapping is parsed from the
# DEPLOYED setfile at runtime via resolve_live_setfile()/load_stream_source().
# Kept only for the rare case where the setfile can't be resolved.
STREAM_SOURCE = {41001: "FB_v1 S1 (fractal breakout)",
                 41002: "FB_v1 S2", 41003: "FB_v1 S3",
                 41004: "FB_v1 S4", 41005: "FB_v1 S5", 41006: "FB_v1 S6"}
# XAUUSD.sc reports trade_contract_size=1.0 in symbol_info but realized P&L
# reconciles only with 100 oz/lot. Verified via order history 2026-05-03.
CONTRACT_SIZE = 100


def load_stream_source(setfile_text: str) -> tuple[dict, dict]:
    """Parse an FB_v1 setfile into {magic: human-readable source desc} maps.

    Returns (parent_map, hedge_map): parents = magics 41001..41006 from _S{i}_*
    (SwingN/SLATR/RR/HTPratio); hedges = {} (FB_v1 has no hedge). Reflects the
    actually-deployed setfile so the console's stream-source labels stay in sync.
    """
    import re

    def _field(pat: str) -> str:
        m = re.search(pat, setfile_text)
        return m.group(1).strip() if m else "?"

    parents, hedges = {}, {}
    for i in range(1, 7):
        cmt = _field(rf"_S{i}_Comment=([^|\n;]+)")
        n = _field(rf"_S{i}_SwingN=([^|\n;]+)")
        sl = _field(rf"_S{i}_SLATR=([^|\n;]+)")
        rr = _field(rf"_S{i}_RR=([^|\n;]+)")
        htp = _field(rf"_S{i}_HTPratio=([^|\n;]+)")
        parents[41000 + i] = f"{cmt}  N={n} SL={sl}xATR RR={rr} HTP={htp}"
    return parents, hedges  # hedges empty — FB_v1 has no hedge layer


def resolve_live_setfile() -> Path | None:
    """Path of the currently-deployed setfile, per forward_projection.json['setfile'];
    falls back to the newest fb_v1_*.set. Returns Path or None."""
    import os
    name = None
    try:
        name = json.loads(PROJECTION_PATH.read_text()).get("setfile")
    except Exception:
        name = None
    if name and name.startswith("fb_v1"):
        p = ROOT / "configs" / "sets" / name
        if p.exists():
            return p
    cands = sorted((ROOT / "configs" / "sets").glob("fb_v1_*.set"),
                   key=os.path.getmtime)
    return cands[-1] if cands else None


def read_last_check() -> tuple[datetime, float | None]:
    """Returns (ts, prior_balance). prior_balance is None for legacy text-only markers."""
    if LAST_CHECK.exists():
        raw = LAST_CHECK.read_text().strip()
        # Try JSON first (new format with balance)
        try:
            import json
            obj = json.loads(raw)
            ts = datetime.fromisoformat(obj["ts"]).astimezone(timezone.utc)
            return ts, float(obj.get("balance")) if obj.get("balance") is not None else None
        except Exception:
            pass
        # Legacy text-only marker
        try:
            return datetime.fromisoformat(raw).astimezone(timezone.utc), None
        except Exception:
            pass
    return datetime.now(timezone.utc) - timedelta(hours=24), None


def write_last_check(ts: datetime, balance: float | None = None) -> None:
    """Write marker with timestamp + (optional) balance for reconciliation on next run."""
    import json
    MT5_FILES_DIR.mkdir(parents=True, exist_ok=True)
    payload = {"ts": ts.isoformat(), "balance": balance}
    LAST_CHECK.write_text(json.dumps(payload))


def reconcile_balance(prior_balance: float | None, current_balance: float,
                        deals, symbol: str) -> dict:
    """Compute balance reconciliation.

    Returns dict with:
      prior, current, delta_actual, delta_expected, gap, reconciled, deal_breakdown
    """
    # Sum all balance-affecting items from the deal window. Include EVERY symbol
    # and EVERY magic — this is account-level reconciliation, not strategy-level.
    type_names = {0: "BUY", 1: "SELL", 2: "BALANCE", 3: "CREDIT", 4: "CHARGE",
                   5: "CORRECTION", 6: "BONUS", 7: "COMMISSION",
                   8: "COMMISSION_DAILY", 9: "COMMISSION_MONTHLY",
                   10: "AGENT_DAILY", 11: "AGENT_MONTHLY", 12: "INTEREST",
                   13: "BUY_CANCELED", 14: "SELL_CANCELED", 15: "DIVIDEND",
                   16: "DIVIDEND_FRANKED", 17: "TAX"}
    breakdown = {}
    sum_profit = 0.0; sum_comm = 0.0; sum_swap = 0.0; sum_balance_ops = 0.0
    for d in deals:
        tn = type_names.get(d.type, f"UNK_{d.type}")
        breakdown.setdefault(tn, {"n": 0, "profit": 0.0, "commission": 0.0, "swap": 0.0})
        breakdown[tn]["n"] += 1
        breakdown[tn]["profit"] += d.profit
        breakdown[tn]["commission"] += d.commission
        breakdown[tn]["swap"] += d.swap
        sum_comm += d.commission
        sum_swap += d.swap
        if d.type in (2, 3, 4, 6):  # BALANCE, CREDIT, CHARGE, BONUS
            sum_balance_ops += d.profit
        else:
            sum_profit += d.profit
    delta_expected = sum_profit + sum_comm + sum_swap + sum_balance_ops
    delta_actual = current_balance - prior_balance if prior_balance is not None else None
    gap = (delta_actual - delta_expected) if delta_actual is not None else None
    return {
        "prior": prior_balance,
        "current": current_balance,
        "delta_actual": delta_actual,
        "delta_expected": delta_expected,
        "sum_profit": sum_profit, "sum_commission": sum_comm,
        "sum_swap": sum_swap, "sum_balance_ops": sum_balance_ops,
        "gap": gap,
        "reconciled": (gap is not None and abs(gap) < 1.0),
        "breakdown": breakdown,
    }


def fetch_deals_with_sync_retry(fetch_fn, reconcile_fn, prior_balance,
                                 max_retries: int = 6, sleep_s: float = 1.5,
                                 sleep_fn=None, log_fn=None):
    """Fetch deals, retrying while the balance moved but the deals don't explain it.

    Root cause guarded (found 2026-06-01): init_account() kills + re-initializes the
    MT5 terminal, and history_deals_get can return 0 (or partial) deals before the
    terminal finishes downloading deal history asynchronously. Symptom: balance changed
    vs the marker yet "No deals in window" + a false UNRECONCILED gap. We detect that
    state via the reconciliation invariant (balance moved, deals don't account for it)
    and retry until it reconciles or retries run out.

    fetch_fn() -> list[deal]; reconcile_fn(deals) -> reconcile_balance(...) dict.
    Returns (deals, rec, attempts_used).
    """
    import time as _time
    sleep_fn = sleep_fn or _time.sleep
    deals, rec = [], None
    for attempt in range(1, max_retries + 1):
        deals = fetch_fn()
        rec = reconcile_fn(deals)
        delta = rec.get("delta_actual")
        # Accept when: reconciled, OR no prior marker to reconcile against, OR the
        # balance did not actually move (nothing for deals to explain).
        if rec.get("reconciled") or prior_balance is None or delta is None or abs(delta) <= 1.0:
            return deals, rec, attempt
        if attempt < max_retries:
            if log_fn:
                log_fn(f"  [sync] balance moved ${delta:+,.2f} but deal-sum leaves gap "
                       f"${rec.get('gap'):+,.2f} -- MT5 history not synced yet; "
                       f"retrying {attempt}/{max_retries - 1}...")
            sleep_fn(sleep_s)
    return deals, rec, max_retries


def print_reconciliation(rec: dict) -> None:
    """Print reconciliation gate at top of output. ALWAYS runs before any trade summary."""
    print()
    print("=" * 78)
    print("  BALANCE RECONCILIATION  (must reconcile before trusting downstream P&L)")
    print("=" * 78)
    if rec["prior"] is None:
        print("  [!] No prior balance in marker file (legacy text marker or first run).")
        print("      Cannot reconcile this run — will store balance for next run.")
        print(f"      Current balance: ${rec['current']:,.2f}")
        return
    print(f"  Prior balance:    ${rec['prior']:,.2f}")
    print(f"  Current balance:  ${rec['current']:,.2f}")
    print(f"  Actual delta:     ${rec['delta_actual']:>+12,.2f}")
    print(f"  Sum from deals (profit + comm + swap + balance ops):")
    print(f"    profit only:    ${rec['sum_profit']:>+12,.2f}")
    print(f"    commission:     ${rec['sum_commission']:>+12,.2f}")
    print(f"    swap:           ${rec['sum_swap']:>+12,.2f}")
    print(f"    balance ops:    ${rec['sum_balance_ops']:>+12,.2f}  "
          f"(deposits/withdrawals/credits/bonuses)")
    print(f"  Expected delta:   ${rec['delta_expected']:>+12,.2f}")
    print(f"  GAP (actual - expected): ${rec['gap']:>+12,.2f}")
    if rec["reconciled"]:
        print(f"  >>> RECONCILED  (gap within $1 tolerance)")
    else:
        print(f"  *** UNRECONCILED — GAP = ${rec['gap']:+,.2f} ***")
        print(f"  *** Cause unknown. Possible: deposit/withdrawal not surfaced as deal,")
        print(f"  *** broker correction, or marker-balance staleness. INVESTIGATE before")
        print(f"  *** trusting any P&L claim downstream.")
        print(f"  Per-deal-type breakdown for diagnosis:")
        for t, v in sorted(rec["breakdown"].items()):
            print(f"    {t:<22} n={v['n']:>3}  profit={v['profit']:>+10,.2f}  "
                  f"comm={v['commission']:>+8,.2f}  swap={v['swap']:>+7,.2f}")
    print("=" * 78)


def append_journal(events: list[dict]) -> None:
    if not events:
        return
    MT5_FILES_DIR.mkdir(parents=True, exist_ok=True)
    with JOURNAL.open("a", encoding="utf-8") as f:
        for e in events:
            f.write(json.dumps(e, default=str) + "\n")


def print_sim_vs_live_today(mt5, symbol, start, end, setfile_path, live_by_magic,
                            current_balance, prod_magics) -> None:
    """SIM vs LIVE for the daily window, both normalized to a $10k deposit.

    STANDING user requirement (feedback_show_sim_vs_live_today, 2026-06-08): every
    live_check shows today's sim result next to actual live, per stream. Baked in
    here (not a manual step) so it can never be skipped.

    Sim = fb_sim_bracket over the window at the DEPLOYED setfile's per-stream Risk
    (the 9pct book) on bal0=$10k. Live = closed-deal NP x 10000/day_start_balance,
    where day_start_balance = current_balance - daily_live_np (robust vs the marker;
    works under --since too). Fails OPEN so it can never break the rest of the check.
    """
    try:
        import re
        import pandas as pd
        from zgb_sim.fractal_breakout import sig_fb, fb_sim_bracket
        if setfile_path is None:
            print("\n  [SIM vs LIVE] skipped: live setfile unresolved.")
            return
        day_np = sum(a.get("net", 0.0) for m, a in live_by_magic.items() if m in prod_magics)
        day_start = current_balance - day_np
        if day_start <= 0:
            print("\n  [SIM vs LIVE] skipped: non-positive day-start balance.")
            return
        text = setfile_path.read_text(encoding="utf-8")

        def fld(i, k, cast=float):
            m = re.search(rf"_S{i}_{k}=([^\n;|]+)", text)
            return cast(m.group(1).strip()) if m else None

        streams = []
        for i in range(1, 7):
            N, sl, rr, htp, risk = (fld(i, "SwingN", int), fld(i, "SLATR"), fld(i, "RR"),
                                    fld(i, "HTPratio"), fld(i, "Risk"))
            if None in (N, sl, rr, risk):
                continue
            streams.append({"slot": i, "magic": 41000 + i, "N": N, "sl": sl, "rr": rr,
                            "htp": htp or 0.0, "risk": risk})
        if not streams:
            print("\n  [SIM vs LIVE] skipped: could not parse setfile streams.")
            return
        warm = start - timedelta(days=30)
        raw = mt5.copy_rates_range(symbol, mt5.TIMEFRAME_M15, warm, end)
        if raw is None or len(raw) == 0:
            print(f"\n  [SIM vs LIVE] skipped: no M15 bars ({mt5.last_error()}).")
            return
        b = pd.DataFrame(raw)
        b["ts"] = pd.to_datetime(b["time"], unit="s", utc=True)
        b = b.sort_values("ts").reset_index(drop=True)
        mask = ((b["ts"] >= pd.Timestamp(start)) & (b["ts"] < pd.Timestamp(end))).values
        if int(mask.sum()) < 5:
            print("\n  [SIM vs LIVE] skipped: <5 M15 bars in window.")
            return
        sub = b[mask].reset_index(drop=True)
        sigs = {}
        for s in streams:
            sigs.setdefault(s["N"], sig_fb(b["high"].values, b["low"].values,
                                           b["close"].values, s["N"]))
        scale = 10000.0 / day_start
        COST = 30
        print("\n" + "=" * 78)
        print("  SIM vs LIVE  (daily window, both normalized to $10k deposit)")
        print(f"  Sim: fb_sim_bracket @ setfile Risk (9pct) on $10k, spread {COST}pt")
        print(f"  Live: closed NP x {scale:.4f}  (day-start ${day_start:,.0f})   "
              f"setfile {setfile_path.name}")
        print("-" * 78)
        print(f"  {'Stream':<8} {'Sim $10k':>12} {'Live $10k':>12} {'Diff(L-S)':>12}")
        sim_tot = live_tot = 0.0
        for s in streams:
            r = fb_sim_bracket(sub, sigs[s["N"]][mask], s["sl"], s["rr"], s["htp"],
                               s["risk"], 10000.0, cost_pts=COST)
            sim_np = float(r["np"])
            live_np = live_by_magic.get(s["magic"], {}).get("net", 0.0) * scale
            sim_tot += sim_np
            live_tot += live_np
            print(f"  FB_S{s['slot']:<4} {sim_np:>+12.0f} {live_np:>+12.0f} {live_np - sim_np:>+12.0f}")
        print("-" * 78)
        print(f"  {'TOTAL':<8} {sim_tot:>+12.0f} {live_tot:>+12.0f} {live_tot - sim_tot:>+12.0f}")
        print("  (approx at window edges: positions opened before / still open at window-end")
        print("   differ between sim and live closed-NP.)")
        print("=" * 78)
    except Exception as e:
        print(f"\n  [SIM vs LIVE] skipped: {type(e).__name__}: {e}")


def print_exit_composition_and_slippage(mt5, symbol, start, end, broker_offset, parent_magics):
    """Window exit-type breakdown (TP / SL / flip) + slippage friction for any SL-exit
    dates, PUBLISHED to the dashboard slippage trend. Baked in so it runs every check.

    Explains the (usually sparse) slippage trend: slippage friction is defined ONLY on
    hard-SL fills, and FB exits mostly via TP or opposite-breakout flips (blank comment),
    rarely a hard SL — so most days add no point. Auto-publishes the days that DO have
    SL exits so the trend stays current without manual compute_slippage_friction runs.
    Fails OPEN.
    """
    try:
        import io
        import contextlib
        ws_b = start + broker_offset
        we_b = max(end, datetime.now(timezone.utc)) + broker_offset
        raw = mt5.history_deals_get(ws_b, we_b) or ()
        outs = [d for d in raw if d.symbol == symbol and d.entry == 1
                and int(d.magic) in parent_magics]
        n_tp = sum(1 for d in outs if str(d.comment or "").startswith("[tp"))
        n_sl = sum(1 for d in outs if str(d.comment or "").startswith("[sl"))
        n_flip = len(outs) - n_tp - n_sl
        print("\n" + "=" * 78)
        print("  EXIT COMPOSITION + SLIPPAGE  (parent streams, daily window)")
        print("-" * 78)
        print(f"  Exits: {len(outs)} total  ->  {n_tp} TP  /  {n_sl} SL  /  {n_flip} flip-or-other")
        print("  (slippage friction is defined ONLY on hard-SL fills; TP/flip exits don't count)")
        # Per-date slippage for any SL-exit dates -> publish to dashboard.
        from compute_slippage_friction import compute_for_date
        from zgb_sim.cf_publish import publish_slippage
        ndays = (end.date() - start.date()).days
        dates = [start.date() + timedelta(days=i) for i in range(max(ndays, 0) + 1)]
        pub = []
        for d in dates:
            with contextlib.redirect_stdout(io.StringIO()):
                r = compute_for_date(d)
            if r:
                ok = publish_slippage(date=r["date"], slippage_pct=r["slippage_pct"],
                                      sl_trades=r["trades"], expected_loss_usd=r["expected"],
                                      actual_loss_usd=r["actual"],
                                      notes=f"live_check {r['trades']} SLs")
                pub.append((r["date"], r["slippage_pct"], r["trades"], ok))
        if pub:
            print("  SL-exit days published to dashboard slippage trend:")
            for dt, slp, n, ok in pub:
                print(f"    {dt}  slippage {slp:+.2f}%  ({n} SL exits)  "
                      f"{'published' if ok else 'PUBLISH FAILED'}")
        else:
            print("  No hard-SL exits in window -> nothing new for the slippage trend.")
            print("  (THIS is why the trend is sparse: FB exits via TP / opposite-breakout")
            print("   flips, not hard stops. The trend only gains points on real SL-hit days.)")
        print("=" * 78)
    except Exception as e:
        print(f"\n  [exit/slippage] skipped: {type(e).__name__}: {e}")


def publish_sim_vs_live_divergence(mt5, setfile_path, broker_offset, current_balance, days=14):
    """Compute + publish the cumulative sim-vs-live divergence (apparent friction)
    over the trailing window, feeding the dashboard 'Sim vs Live' trend card.
    >0 = sim optimistic (live captured less than sim projected). Baked in so the
    card stays fed every run. Fails OPEN."""
    try:
        if setfile_path is None:
            print("\n  [sim-vs-live divergence] skipped: live setfile unresolved.")
            return
        from sim_vs_live_divergence import compute
        from zgb_sim.cf_publish import publish_friction
        rows, anchor = compute(mt5, setfile_path, days, broker_offset, current_balance)
        n = sum(1 for r in rows
                if publish_friction(date=r["date"], sim_np=r["sim_scaled"], live_np=r["live_cum"],
                                    notes="live_check sim-vs-live divergence"))
        latest = rows[-1]["friction_pct"] if rows else None
        msg = f"\n  [sim-vs-live divergence] published {n}/{len(rows)} dates -> dashboard trend"
        if latest is not None:
            msg += f"; latest apparent friction {latest:+.0f}% (>0 = sim optimistic)"
        print(msg)
    except Exception as e:
        print(f"\n  [sim-vs-live divergence] skipped: {type(e).__name__}: {e}")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--since", default=None,
                    help="ISO datetime; default = last_check.txt or 24h ago")
    ap.add_argument("--symbol", default=DEFAULT_SYMBOL)
    ap.add_argument("--no-update-marker", action="store_true",
                    help="Do not advance last_check.txt (for ad-hoc queries)")
    ap.add_argument("--history-days", type=int, default=7,
                    help="Also show per-stream summary over the last N days (default 7); 0 to disable")
    args = ap.parse_args()

    prior_balance: float | None = None
    if args.since:
        start = datetime.fromisoformat(args.since).astimezone(timezone.utc)
    else:
        start, prior_balance = read_last_check()
    end = datetime.now(timezone.utc)

    import MetaTrader5 as mt5
    from zgb_sim.tick_loader import kill_mt5_terminal
    from zgb_sim.mt5_accounts import init_account

    try:
        spec = init_account("live")
    except Exception as e:
        print(f"MT5 init failed: {e}")
        return 1
    # Live-check always pulls from the live trading account's symbol
    args.symbol = spec.symbol
    try:
        ti = mt5.terminal_info()
        ai = mt5.account_info()
        if ai is None:
            print(f"No account info (last_error={mt5.last_error()})")
            return 1

        print("=" * 78)
        print(f"  LIVE CHECK — {ai.company} acct {ai.login}  ({ti.name} build {ti.build})")
        print(f"  Window: {start.isoformat()}  ->  {end.isoformat()}")
        print("=" * 78)
        print(f"  Balance: ${ai.balance:,.2f}   Equity: ${ai.equity:,.2f}   "
              f"Margin: ${ai.margin:,.2f}   Free: ${ai.margin_free:,.2f}")

        # ===== RECONCILIATION GATE =====
        # Pulls all deals (every magic, every type) for the window and confirms
        # that balance change == sum of deal-level effects. If not, halt downstream
        # claims. Saved per feedback_no_unverified_account_claims.md (2026-05-15).
        #
        # CRITICAL: history_deals_get treats datetime args as BROKER TIME, not
        # real UTC. Vantage broker = UTC+3. We must convert real-UTC bounds to
        # broker-labeled datetimes before passing in, otherwise we cut off
        # ~3h of recent trades. (Bug discovered 2026-05-15: API silently returned
        # 0 May 15 deals because window_end was 07:24 UTC = 04:24 broker, before
        # the May 15 trades at 08:30+ broker.)
        from zgb_sim.mt5_accounts import get_broker_offset
        broker_offset = get_broker_offset(spec.symbol)  # auto-detect (DST-safe)
        # Pass start/end shifted forward by broker_offset, AND extend end to
        # NOW + broker_offset to catch all just-completed deals.
        recon_start = start + broker_offset
        recon_end_real = max(end, datetime.now(timezone.utc))
        recon_end = recon_end_real + broker_offset
        # d.time is broker-time-as-epoch; keep only deals inside the requested window.
        start_broker_epoch = int((start + broker_offset).timestamp())
        end_broker_epoch = int(recon_end.timestamp())

        def _fetch_recon_deals():
            raw = mt5.history_deals_get(recon_start, recon_end) or ()
            return [d for d in raw if start_broker_epoch <= d.time <= end_broker_epoch]

        # Retry while the balance moved but the deals don't reconcile -- guards the
        # async MT5 history-sync lag right after init_account() that produced a false
        # "0 deals / UNRECONCILED" on 2026-06-01 (deals existed; terminal hadn't synced).
        recon_deals, rec, _sync_tries = fetch_deals_with_sync_retry(
            _fetch_recon_deals,
            lambda deals: reconcile_balance(prior_balance, ai.balance, deals, args.symbol),
            prior_balance, log_fn=print)
        if _sync_tries > 1:
            print(f"  [sync] history reconciled after {_sync_tries} fetch attempt(s) "
                  f"(MT5 post-init sync lag).")
        print_reconciliation(rec)
        # Stream-source mapping from the ACTUAL deployed setfile (not the old static
        # v6 table, which had drifted stale). Resolved via forward_projection.json.
        _sf_path = resolve_live_setfile()
        if _sf_path is not None:
            _parents, _hedges = load_stream_source(_sf_path.read_text(encoding="utf-8"))
            _srcmap = {**_parents, **_hedges}
            print(f"  Stream-source mapping (live setfile: {_sf_path.name}):")
        else:
            _srcmap = STREAM_SOURCE
            print(f"  [!] could not resolve live setfile -- showing static fallback mapping:")
        # Iterate the magics the resolved setfile actually defines (FB: 41001-6;
        # legacy v8 fallback: whatever STREAM_SOURCE holds). Previously hardcoded
        # the v8 parent+hedge magics (1111-6666/8111-8666), which printed
        # "m1111 -> ?" once the account switched to FB_v1 (2026-06-08).
        for mag in sorted(_srcmap):
            name = STREAM_NAMES.get(mag, f"m{mag}")
            print(f"    {name:<8} ({mag}) -> {_srcmap.get(mag, '?')}")
        print("=" * 78)

        def aggregate(window_start, window_end, collect_events: bool):
            # BROKER-TZ FIX: history_deals_get treats datetimes as broker time
            # (Vantage UTC+3). Shift bounds forward by broker_offset and filter
            # returned deals against broker-shifted bounds. Without this fix the
            # window cut off the most recent ~3h of trades. See
            # feedback_no_unverified_account_claims.md (2026-05-15 incident).
            broker_off = broker_offset  # auto-detected at recon gate above
            ws_b = window_start + broker_off
            we_b = max(window_end, datetime.now(timezone.utc)) + broker_off
            ws_b_epoch = int(ws_b.timestamp())
            we_b_epoch = int(we_b.timestamp())
            raw_deals = mt5.history_deals_get(ws_b, we_b) or ()
            # Filter strictly to the requested window (in broker-time-as-epoch)
            deals = [d for d in raw_deals if ws_b_epoch <= d.time <= we_b_epoch]
            by_magic: dict[int, dict] = {}
            events: list[dict] = []
            for d in deals:
                if d.symbol != args.symbol:
                    continue
                mag = int(d.magic)
                if collect_events:
                    stream_name = STREAM_NAMES.get(mag, f"magic_{mag}")
                    entry = "in" if d.entry == 0 else ("out" if d.entry == 1 else f"e{d.entry}")
                    events.append({
                        "ts": datetime.fromtimestamp(d.time_msc / 1000, tz=timezone.utc).isoformat(),
                        "stream": stream_name, "magic": mag, "deal": int(d.ticket),
                        "kind": entry, "side": "buy" if d.type == 0 else ("sell" if d.type == 1 else f"t{d.type}"),
                        "price": d.price, "volume": d.volume, "profit": d.profit,
                        "comment": d.comment,
                    })
                agg = by_magic.setdefault(mag, {"trades": 0, "wins": 0, "losses": 0,
                                                  "gross_profit": 0.0, "gross_loss": 0.0, "net": 0.0})
                if d.entry == 1:
                    agg["trades"] += 1
                    if d.profit > 0:
                        agg["wins"] += 1
                        agg["gross_profit"] += d.profit
                    elif d.profit < 0:
                        agg["losses"] += 1
                        agg["gross_loss"] += d.profit
                    agg["net"] += d.profit
            return by_magic, events

        def print_summary(by_magic: dict, label: str):
            total_trades = sum(a["trades"] for a in by_magic.values())
            print(f"\n  {label}: {total_trades} closed trades on {args.symbol}")
            if not by_magic:
                print(f"  No deals in window.")
                return 0.0, 0.0

            def fmt_row(mag, a):
                stream = STREAM_NAMES.get(mag, f"m{mag}")
                wl = f"{a['wins']}/{a['losses']}"
                pf = a["gross_profit"] / abs(a["gross_loss"]) if a["gross_loss"] < 0 else float("inf")
                return (f"  {stream:<8} {mag:>5} {a['trades']:>6} {wl:>6} "
                        f"${a['gross_profit']:>+8,.0f} ${a['gross_loss']:>+8,.0f} "
                        f"${a['net']:>+8,.0f}  PF={pf:.2f}")

            parent_mags = sorted(m for m in by_magic if m in PARENT_MAGICS)
            hedge_mags  = sorted(m for m in by_magic if m in HEDGE_MAGICS)
            other_mags  = sorted(m for m in by_magic if m not in PARENT_MAGICS and m not in HEDGE_MAGICS)

            hdr = f"  {'Stream':<8} {'Magic':>5} {'Trades':>6} {'W/L':>6} {'Gross+':>10} {'Gross-':>10} {'Net':>10}"
            parent_net = sum(by_magic[m]["net"] for m in parent_mags)
            hedge_net  = sum(by_magic[m]["net"] for m in hedge_mags)
            other_net  = sum(by_magic[m]["net"] for m in other_mags)

            if parent_mags:
                print(f"  [PARENT streams]")
                print(hdr)
                for m in parent_mags:
                    print(fmt_row(m, by_magic[m]))
                print(f"  PARENT subtotal: ${parent_net:+,.2f}  ({sum(by_magic[m]['trades'] for m in parent_mags)} trades)")
            if hedge_mags:
                print(f"\n  [HEDGE streams (reverse, below parent)]")
                print(hdr)
                for m in hedge_mags:
                    print(fmt_row(m, by_magic[m]))
                print(f"  HEDGE subtotal:  ${hedge_net:+,.2f}  ({sum(by_magic[m]['trades'] for m in hedge_mags)} trades)")
                if parent_net != 0:
                    contrib = hedge_net / abs(parent_net) * 100
                    print(f"  HEDGE contribution: {contrib:+.1f}% of |parent_net|")
            if other_mags:
                print(f"\n  [OTHER magics (legacy / non-stream)]")
                print(hdr)
                for m in other_mags:
                    print(fmt_row(m, by_magic[m]))
                print(f"  OTHER subtotal:  ${other_net:+,.2f}")

            grand_net = parent_net + hedge_net + other_net
            print(f"\n  TOTAL net P&L: ${grand_net:+,.2f}  "
                  f"(parent ${parent_net:+,.0f} + hedge ${hedge_net:+,.0f}"
                  f"{f' + other ${other_net:+,.0f}' if other_net else ''})")
            return parent_net, hedge_net

        def hedge_era_for_date(d: date) -> str:
            # EA progression timeline:
            #   v3 single-tp  : 2026-05-18 .. 2026-05-20
            #   v4 smart-tp   : 2026-05-21 .. 2026-05-23
            #   v5 hedge-OFF  : 2026-05-24 (parents only, no hedge)
            #   v6 STOP-ext   : 2026-05-25+ (parents + STOP-on-extension hedge)
            # See project_orb_live_trade_log_v6_stopext.md for v6 details.
            if d >= date(2026, 5, 25): return "v6 STOP-ext"
            if d == date(2026, 5, 24): return "v5 parents-only"
            if d >= date(2026, 5, 21): return "v4 smart-tp"
            return "v3 single-tp"

        by_magic, events_to_journal = aggregate(start, end, collect_events=True)
        day_parent, day_hedge = print_summary(by_magic, "Daily window (since last check)")

        # ===== SIM vs LIVE (mandatory every run, feedback_show_sim_vs_live_today) =====
        # Baked into the flow so it is never skipped. Sims the DEPLOYED setfile over
        # the same window and shows it next to live, both normalized to $10k.
        print_sim_vs_live_today(mt5, args.symbol, start, end, _sf_path, by_magic,
                                ai.balance, PARENT_MAGICS | HEDGE_MAGICS)

        # ===== EXIT COMPOSITION + SLIPPAGE (mandatory every run) =====
        # Shows TP/SL/flip mix + auto-publishes slippage for SL-exit days so the
        # dashboard trend stays fed (no manual compute_slippage_friction runs).
        print_exit_composition_and_slippage(mt5, args.symbol, start, end,
                                            broker_offset, PARENT_MAGICS)
        publish_sim_vs_live_divergence(mt5, _sf_path, broker_offset, ai.balance)

        hist_parent = hist_hedge = None
        if args.history_days > 0:
            hist_start = end - timedelta(days=args.history_days)
            hist_by_magic, _ = aggregate(hist_start, end, collect_events=False)
            print(f"\n  --- History: last {args.history_days} days "
                  f"({hist_start.date()} -> {end.date()}) ---")
            hist_parent, hist_hedge = print_summary(hist_by_magic, f"Last {args.history_days}d")

        # ===== PARENT-ONLY vs WITH-HEDGE counterfactual =====
        # MANDATORY per feedback_live_check_format.md (added 2026-05-21).
        # Shows whether the hedge layer is contributing positively to portfolio P&L.
        print("\n" + "=" * 78)
        print("  PARENT-ONLY vs WITH-HEDGE counterfactual")
        print("=" * 78)
        today_era = hedge_era_for_date(end.date())
        hist_era_start = hedge_era_for_date((end - timedelta(days=args.history_days)).date())
        hist_era_end = today_era
        hist_era = (today_era if hist_era_start == hist_era_end
                    else f"mixed ({hist_era_start} -> {hist_era_end})")

        day_total = day_parent + day_hedge
        d_dpct = (day_hedge / abs(day_parent) * 100) if day_parent else 0.0
        print(f"  {'Scenario':<28} {'TODAY':>14}    {f'Last {args.history_days}d':>14}    Era")
        print(f"  {'Parent only':<28} ${day_parent:>+12,.0f}    "
              f"{('$' + format(hist_parent, '+,.0f')) if hist_parent is not None else 'n/a':>14}    (no hedge)")
        print(f"  {'With hedge':<28} ${day_total:>+12,.0f}    "
              f"{('$' + format((hist_parent or 0) + (hist_hedge or 0), '+,.0f')) if hist_parent is not None else 'n/a':>14}    {today_era}")
        print(f"  {'Hedge d$':<28} ${day_hedge:>+12,.0f}    "
              f"{('$' + format(hist_hedge, '+,.0f')) if hist_hedge is not None else 'n/a':>14}")
        if hist_parent:
            h_dpct = hist_hedge / abs(hist_parent) * 100
            print(f"  {'Hedge d% of |parent|':<28} {d_dpct:>+12.1f}%    {h_dpct:>+13.1f}%    "
                  f"(7d era: {hist_era})")
        else:
            print(f"  {'Hedge d% of |parent|':<28} {d_dpct:>+12.1f}%    {'n/a':>14}")
        print("=" * 78)

        # Open positions snapshot — full table with SL/TP in $, magic, comments
        mt5.symbol_select(args.symbol, True)
        tick = mt5.symbol_info_tick(args.symbol)
        positions = mt5.positions_get(symbol=args.symbol) or ()
        if positions:
            print(f"\n  [OPEN POSITIONS]  {len(positions)} on {args.symbol}  "
                  f"(bid={tick.bid:.2f} ask={tick.ask:.2f})")
            print(f"  {'Ticket':>10} {'Magic':>5} {'Stream':<7} {'Side':<4} {'Vol':>5} "
                  f"{'Open':>9} {'SL':>9} {'SL$':>8} {'TP':>9} {'TP$':>8} {'Unr$':>8} {'Comment':<28}")
            tot_unr = tot_sl = tot_tp = 0.0
            for p in sorted(positions, key=lambda x: x.time):
                sn = STREAM_NAMES.get(int(p.magic), f"m{p.magic}")
                side = "BUY" if p.type == 0 else "SELL"
                sign = 1 if p.type == 0 else -1
                sl_usd = sign * (p.sl - p.price_open) * CONTRACT_SIZE * p.volume if p.sl > 0 else 0.0
                tp_usd = sign * (p.tp - p.price_open) * CONTRACT_SIZE * p.volume if p.tp > 0 else 0.0
                print(f"  {p.ticket:>10} {p.magic:>5} {sn:<7} {side:<4} {p.volume:>5.2f} "
                      f"{p.price_open:>9.2f} {p.sl:>9.2f} ${sl_usd:>+6,.0f} "
                      f"{p.tp:>9.2f} ${tp_usd:>+6,.0f} ${p.profit:>+6,.0f} "
                      f"{(p.comment or '')[:28]:<28}")
                tot_unr += p.profit; tot_sl += sl_usd; tot_tp += tp_usd
            eq = ai.equity if ai.equity else 1
            print(f"\n  TOTALS  unrealized=${tot_unr:+,.2f}  "
                  f"if-all-SL=${tot_sl:+,.2f} ({tot_sl/eq*100:+.2f}% eq)  "
                  f"if-all-TP=${tot_tp:+,.2f} ({tot_tp/eq*100:+.2f}% eq)")

            # Entry-side comments for the open positions (broker-tz fix applied)
            open_pids = {p.identifier for p in positions}
            ent_lookback = end - timedelta(days=max(args.history_days, 30))
            broker_off = broker_offset  # auto-detected at recon gate above
            ent_deals = mt5.history_deals_get(ent_lookback + broker_off,
                                                end + broker_off) or ()
            ent = [d for d in ent_deals
                   if d.symbol == args.symbol and d.entry == 0 and d.position_id in open_pids]
            if ent:
                print(f"\n  [ENTRY-SIDE COMMENTS for open positions]")
                print(f"  {'PosID':>10} {'Magic':>5} {'Stream':<7} {'Side':<4} "
                      f"{'EntryPx':>9} {'EntryComment':<32}")
                for d in sorted(ent, key=lambda x: x.time_msc):
                    sn = STREAM_NAMES.get(int(d.magic), f"m{d.magic}")
                    side = "BUY" if d.type == 0 else "SELL"
                    print(f"  {d.position_id:>10} {d.magic:>5} {sn:<7} {side:<4} "
                          f"{d.price:>9.2f} {(d.comment or '')[:32]:<32}")

        # Closed-trade detail rows for the daily window (broker-tz fix applied)
        broker_off = broker_offset  # auto-detected at recon gate above
        win_start_b = start + broker_off
        win_end_b = max(end, datetime.now(timezone.utc)) + broker_off
        win_start_epoch = int(win_start_b.timestamp())
        win_end_epoch = int(win_end_b.timestamp())
        win_deals_raw = mt5.history_deals_get(win_start_b, win_end_b) or ()
        win_deals = [d for d in win_deals_raw
                       if win_start_epoch <= d.time <= win_end_epoch]
        win_closed = [d for d in win_deals if d.symbol == args.symbol and d.entry == 1]
        if win_closed:
            print(f"\n  [CLOSED TRADES detail]  daily window -- {len(win_closed)}")
            print(f"  {'Closed (UTC)':<17} {'PosID':>10} {'Magic':>5} {'Stream':<7} "
                  f"{'Side':<4} {'Vol':>5} {'Exit':>9} {'P&L$':>10} {'ExitComment':<28}")
            for d in sorted(win_closed, key=lambda x: x.time_msc):
                sn = STREAM_NAMES.get(int(d.magic), f"m{d.magic}")
                side = "BUY" if d.type == 0 else "SELL"
                t = datetime.fromtimestamp(d.time_msc / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M")
                print(f"  {t:<17} {d.position_id:>10} {d.magic:>5} {sn:<7} "
                      f"{side:<4} {d.volume:>5.2f} {d.price:>9.2f} ${d.profit:>+8,.2f} "
                      f"{(d.comment or '')[:28]:<28}")

        # Projection comparison (View C — read output/forward_projection.json)
        # Include BOTH parent (1xxx-6xxx) and hedge (8xxx) magics to compare
        # total portfolio P&L vs sim projection (parent + hedge combined for v6).
        prod_magics = PARENT_MAGICS | HEDGE_MAGICS
        today_np = sum(a["net"] for m, a in by_magic.items() if m in prod_magics)
        wtd_start = end - timedelta(days=7)
        wtd_by_magic, _ = aggregate(wtd_start, end, collect_events=False)
        wtd_np = sum(a["net"] for m, a in wtd_by_magic.items() if m in prod_magics)

        # Push to dt818-console (fails-open if .env unconfigured).
        try:
            from zgb_sim.cf_publish import publish_deals, publish_positions
            now_iso = datetime.now(timezone.utc).isoformat()
            account_snap = {
                "ts": now_iso, "balance": float(ai.balance), "equity": float(ai.equity),
                "margin": float(ai.margin), "margin_free": float(ai.margin_free),
                "open_positions": len(positions), "unrealized": sum(float(p.profit) for p in positions),
            }
            deal_payloads = [{
                "deal_id": int(d.ticket),
                "ts": datetime.fromtimestamp(d.time_msc / 1000, tz=timezone.utc).isoformat(),
                "magic": int(d.magic), "stream": STREAM_NAMES.get(int(d.magic), f"m{d.magic}"),
                "symbol": d.symbol, "side": "buy" if d.type == 0 else "sell",
                "volume": float(d.volume), "price": float(d.price),
                "sl": None, "tp": None, "profit": float(d.profit),
                "comment": d.comment or None, "position_id": int(d.position_id),
                "balance_after": float(ai.balance),
            } for d in win_closed] if win_closed else []
            if deal_payloads:
                publish_deals(deal_payloads, account=account_snap)
            # Open positions snapshot
            position_payloads = [{
                "ticket": int(p.ticket), "magic": int(p.magic),
                "stream": STREAM_NAMES.get(int(p.magic), f"m{p.magic}"),
                "symbol": args.symbol, "side": "buy" if p.type == 0 else "sell",
                "volume": float(p.volume), "price_open": float(p.price_open),
                "sl": float(p.sl) if p.sl > 0 else None,
                "tp": float(p.tp) if p.tp > 0 else None,
                "unrealized": float(p.profit),
                "sl_usd": (1 if p.type == 0 else -1) * (float(p.sl) - float(p.price_open)) * CONTRACT_SIZE * float(p.volume) if p.sl > 0 else None,
                "tp_usd": (1 if p.type == 0 else -1) * (float(p.tp) - float(p.price_open)) * CONTRACT_SIZE * float(p.volume) if p.tp > 0 else None,
                "comment": (p.comment or None),
                "ts_open": datetime.fromtimestamp(p.time, tz=timezone.utc).isoformat(),
            } for p in positions]
            publish_positions(position_payloads, account=account_snap)
        except Exception as e:
            print(f"  [cf_publish] skipped: {type(e).__name__}: {e}")

        # ============================================================
        # HEDGE-FIRE-SANITY CHECK (mandatory section, refined 2026-05-19; v6 update 2026-05-24)
        # ============================================================
        # For each parent SL today, computes whether the v6 STOP-on-extension hedge would
        # have fired in sim per EA logic (F1 filter + parent order type).
        # Always printed — even on days with 0 SLs — so user never has to ask
        # "should hedge have fired?" separately.
        #
        # Alert fires only when SLs WITHIN F1 window are silent (real failure).
        # Slow SLs (Δt > F1) are correctly filtered by EA; counting them as
        # "silent" would be a false positive (see 2026-05-19 case).
        try:
            HEDGE_F1_SEC = 1800  # v6 setfile _HEDGE_S*_MaxSecondsAfterEntry (30min)
            today_start = datetime(end.year, end.month, end.day, tzinfo=timezone.utc)
            today_start_b = today_start + broker_off
            today_end_b   = end + broker_off
            today_deals_raw = mt5.history_deals_get(today_start_b, today_end_b) or ()
            parent_sls_today = sorted(
                [d for d in today_deals_raw
                 if d.symbol == args.symbol and d.entry == 1
                 and int(d.magic) in PARENT_MAGICS
                 and str(d.comment or "").startswith("[sl")],
                key=lambda d: d.time_msc,
            )
            in_by_pos = {d.position_id: d for d in today_deals_raw
                          if d.entry == 0 and int(d.magic) in PARENT_MAGICS}
            # Count UNIQUE hedge positions via entry deals — not history_orders_get,
            # which returns 2 rows per filled LIMIT (placement + activation) and
            # double-counts. Fixed 2026-05-20 after misreport of "200% fire-rate".
            hedge_entry_pos_ids = {d.position_id for d in today_deals_raw
                                   if d.entry == 0 and int(d.magic) in HEDGE_MAGICS}

            print(f"\n  [HEDGE-FIRE SANITY CHECK]  v6 STOP-on-extension sim vs actual")
            print(f"  F1 cutoff = {HEDGE_F1_SEC}s ({HEDGE_F1_SEC // 60}min) "
                  f"-- skip hedge if parent SL hit too late after entry.")
            print(f"  v6 mechanism: on parent SL, place STOP at parent_SL +/- 100pt "
                  f"(continuation direction); TP at 300pt; risk-equalized lots.")

            if not parent_sls_today:
                print(f"  -> 0 parent SLs today; nothing to evaluate. "
                      f"Hedge positions placed: {len(hedge_entry_pos_ids)}.")
            else:
                print(f"  {'SL time (UTC)':<19} {'Stream':<7} {'Magic':>5} {'dt(s)':>6} "
                      f"{'<=F1?':<6} {'Should hedge?'}")
                n_within = n_outside = 0
                for sl in parent_sls_today:
                    in_d = in_by_pos.get(sl.position_id)
                    sn = STREAM_NAMES.get(int(sl.magic), f"m{sl.magic}")
                    sl_time = datetime.fromtimestamp(sl.time_msc / 1000, tz=timezone.utc)
                    if in_d is None:
                        dt_s = -1
                        within = True   # unknown — conservative
                        verdict = "?(no IN)"
                    else:
                        dt_s = int(sl.time - in_d.time)
                        within = dt_s <= HEDGE_F1_SEC
                        verdict = "YES" if within else "no (F1)"
                    if within: n_within += 1
                    else:      n_outside += 1
                    print(f"  {sl_time.strftime('%Y-%m-%d %H:%M:%S'):<19} {sn:<7} "
                          f"{sl.magic:>5} {dt_s:>6} {str(within):<6} {verdict}")
                n_hedge = len(hedge_entry_pos_ids)
                print(f"  -> SIM SAYS: {n_within} hedge STOPs SHOULD fire "
                      f"(within F1). {n_outside} slow SLs correctly skipped by F1.")
                print(f"  -> LIVE ACTUAL: {n_hedge} hedge positions placed (magics 8xxx).")
                if n_within >= 1 and n_hedge == 0:
                    if n_within >= 3:
                        print(f"  !! HEDGE SILENT FAILURE: expected {n_within} hedge "
                              f"STOP orders, got 0. EA hedge path broken or disabled.")
                        try:
                            from zgb_sim.cf_publish import publish_alert
                            publish_alert("warn", "hedge_silent",
                                f"{n_within} fast-whipsaw parent SLs today (within F1 {HEDGE_F1_SEC}s), "
                                f"0 hedge STOP orders placed. EA hedge path broken or disabled.",
                                context={"parent_sls_within_f1": n_within,
                                          "parent_sls_outside_f1": n_outside,
                                          "hedge_orders": 0,
                                          "f1_seconds": HEDGE_F1_SEC,
                                          "date": end.date().isoformat()})
                        except Exception:
                            pass
                    else:
                        print(f"  (only {n_within} within-F1 SLs today — under alert "
                              f"threshold 3; logged but no alert fired)")
                elif n_outside > 0 and n_within == 0:
                    print(f"  -> NORMAL: F1 filter correctly skipped all SLs today (slow trend reversals).")
                elif n_hedge > 0 and n_within > 0:
                    print(f"  -> HEDGE WORKING: {n_hedge} hedges placed vs {n_within} expected "
                          f"({100 * n_hedge // max(n_within, 1)}% fire-rate).")
        except Exception as e:
            print(f"  [hedge-silent check] skipped: {type(e).__name__}: {e}")

        print_projection_vs_actual(today_np, wtd_np, ai.balance)

        # Persist
        append_journal(events_to_journal)
        # Don't advance the marker on an unresolved reconciliation gap: that would
        # swallow the missing deals (consumes the window without recording them).
        # Let the next run re-query the same window instead. (2026-06-01 fix.)
        marker_safe = bool(rec.get("reconciled") or rec.get("prior") is None)
        if args.no_update_marker:
            print(f"\n  (last-check marker unchanged; ad-hoc query)")
        elif not marker_safe:
            print(f"\n  [!] marker NOT advanced -- reconciliation gap "
                  f"${rec.get('gap'):+,.2f} unresolved after sync retries. Next run will "
                  f"re-query this window so the deals aren't lost. Investigate first.")
        else:
            write_last_check(end, ai.balance)
            print(f"\n  Last-check marker advanced to {end.isoformat()} "
                  f"(balance ${ai.balance:,.2f} stored for next-run reconciliation)")
        print(f"  Journal: {JOURNAL}")
    finally:
        mt5.shutdown()
        kill_mt5_terminal()
    return 0


if __name__ == "__main__":
    sys.exit(main())
