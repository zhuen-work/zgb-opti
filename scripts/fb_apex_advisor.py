"""FB Apex Advisor — the daily risk/money-management decision layer.

Uses LIVE data to set today's book heat for FB_v1 (EA v1.30 reads the plan
file every M15 bar from COMMON\\Files\\fb_risk_plan.csv):

  1. TARGET PROFILE (user-chosen return target -> base multiplier):
       steady  1.0x  ~ +1.4%/day mean   P(halve acct in 60td) ~  4%
       growth  2.0x  ~ +2.8%/day mean   P(halve) ~ 26%,  P(wipe) ~ 0%
       apex    3.6x  ~ +5.0%/day mean   P(halve) ~ 63%,  P(wipe) ~ 22%
     (odds from bootstrap of the live book's 136 actual 2026 trading days —
      scripts/research_fb_ml_adaptive.py part D. The apex profile TARGETS the
      5-10%/day band; the odds are the price of that target.)
  2. EXPECTATION GUARD (live account vs the projection distribution — the
     automated version of the weekly "pause + re-eval" rule that caught
     jul04-pure): 7d live NP <= weekly red trigger -> mult=0 (no NEW entries,
     exits/HTP unaffected) until re-eval; <= p10 -> halve the multiplier.
     Disable with --no-guard.
  3. NEWS AWARENESS (ForexFactory feed): prints today's high-impact USD
     events. Research says FB should NOT skip news (post-release breakouts
     are baseline-good), so news only modifies risk if you pass --news-damp.

The plan EXPIRES end-of-day (UTC): if the advisor doesn't run tomorrow, the
EA reverts to 1.0x automatically (stale-safe, tester-proven).

Run daily (or per session):  python scripts/fb_apex_advisor.py --profile steady
                             python scripts/fb_apex_advisor.py --profile apex
                             python scripts/fb_apex_advisor.py --mult 1.5
Options: --no-guard  --news-damp  --dry (print only, no file write)
"""
from __future__ import annotations
import argparse, json, os, subprocess, sys
from datetime import datetime, timezone, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

PROFILES = {"steady": 1.0, "growth": 2.0, "apex": 3.6}
ODDS = {"steady": "P(halve/60td)~4%", "growth": "P(halve)~26%",
        "apex": "P(halve)~63% P(wipe)~22% — survival-hostile, eyes open"}
FB_MAGICS = set(range(41001, 41007))
COMMON = Path(os.environ["APPDATA"]) / "MetaQuotes" / "Terminal" / "Common" / "Files"
PLAN = COMMON / "fb_risk_plan.csv"


def live_state():
    """Balance + 7d FB NP + D1 trend-efficiency. None if MT5 unreachable."""
    try:
        import MetaTrader5 as mt5
    except Exception:
        return None
    if not mt5.initialize():
        return None
    try:
        ai = mt5.account_info()
        now = datetime.now(timezone.utc)
        deals = mt5.history_deals_get(now - timedelta(days=7), now + timedelta(days=1))
        mt5.symbol_select("XAUUSD.sc", True)
        d1 = mt5.copy_rates_from_pos("XAUUSD.sc", mt5.TIMEFRAME_D1, 1, 21)
    finally:
        mt5.shutdown()
        subprocess.run(["taskkill", "/F", "/IM", "terminal64.exe"], capture_output=True)
    if ai is None:
        return None
    np7 = sum(d.profit + d.commission + d.swap for d in (deals or [])
              if d.magic in FB_MAGICS and d.entry == 1)
    eff = None
    if d1 is not None and len(d1) >= 21:
        c = [x["close"] for x in d1]
        chop = sum(abs(c[i + 1] - c[i]) for i in range(len(c) - 1))
        eff = abs(c[-1] - c[0]) / chop if chop > 0 else 0.0
    return dict(balance=float(ai.balance), np7=np7, trend_eff=eff)


def projection_bands(balance):
    pj = json.loads((ROOT / "output" / "forward_projection.json").read_text())
    scl = balance / pj["baseline_balance"] if pj.get("baseline_balance") else 1.0
    wl = pj["weekly_live"]
    trig = pj.get("tolerance", {}).get("single_week_red_usd")
    return dict(setfile=pj["setfile"], p10=wl["p10_np"] * scl, mean=wl["mean_np"] * scl,
                trigger=(trig * scl) if trig is not None else wl["p10_np"] * 2.1 * scl)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--profile", choices=list(PROFILES), default="steady")
    ap.add_argument("--mult", type=float, default=None, help="explicit base multiplier (overrides profile)")
    ap.add_argument("--no-guard", action="store_true")
    ap.add_argument("--news-damp", action="store_true", help="0.75x on high-impact days (research: default OFF)")
    ap.add_argument("--regime-heat", action="store_true",
                    help="0.67x when 20d trend-efficiency < 0.30 (chop; FB edge is trend-regime — WFO gap audit 2026-07-19)")
    ap.add_argument("--dry", action="store_true")
    a = ap.parse_args()
    now = datetime.now(timezone.utc)
    base = a.mult if a.mult is not None else PROFILES[a.profile]
    lab = f"--mult {a.mult}" if a.mult is not None else f"{a.profile} ({ODDS[a.profile]})"
    print(f"FB APEX ADVISOR  {now:%Y-%m-%d %H:%M} UTC")
    print(f"  profile: {lab}  -> base mult {base:.2f}x "
          f"({base*9:.0f}% book heat, {base*1.5:.2f}%/stream)")

    # live state + expectation guard
    guard = 1.0; regime_mult = 1.0
    st = live_state()
    if st is None:
        print("  [warn] MT5 unreachable -> guard skipped, using base mult")
    else:
        if st.get("trend_eff") is not None:
            eff = st["trend_eff"]
            regime = "TREND" if eff >= 0.30 else "CHOP"
            print(f"  regime: {regime} (20d trend-efficiency {eff:.2f}; FB edge lives in trend)")
            if a.regime_heat and eff < 0.30:
                regime_mult = 0.67
                print("  regime-heat ON -> 0.67x (chop)")
        bands = projection_bands(st["balance"])
        print(f"  live: balance ${st['balance']:,.0f}  7d FB NP ${st['np7']:+,.0f}"
              f"   bands(mean {bands['mean']:+,.0f} / p10 {bands['p10']:+,.0f}"
              f" / red-trigger {bands['trigger']:+,.0f})  [{bands['setfile']}]")
        if not a.no_guard:
            if st["np7"] <= bands["trigger"]:
                guard = 0.0
                print("  GUARD: 7d <= RED TRIGGER -> mult=0 (no new entries; run reopt / re-eval)")
            elif st["np7"] <= bands["p10"]:
                guard = 0.5
                print("  GUARD: 7d below p10 -> halving multiplier")
            else:
                print("  guard: in range (1.0x)")

    # news radar
    news_mult = 1.0
    try:
        from fb_news_advisor import get_radar
        radar = get_radar(hours_back=0, hours_ahead=24, now=now)
        highs = [e for e in radar if e["impact"] == "High"]
        if highs:
            print(f"  news: HIGH-IMPACT DAY — {len(highs)} events next 24h:")
            for e in highs[:5]:
                print(f"        {e['ts_utc']:%H:%M} UTC  {e['title']}  ({e['when']})")
            if a.news_damp:
                news_mult = 0.75
                print("  news-damp ON -> 0.75x")
        else:
            print("  news: no high-impact USD events in next 24h")
    except Exception as ex:
        print(f"  [warn] news feed unavailable ({ex})")

    final = round(base * guard * news_mult * regime_mult, 2)
    body = f"mult={final}\nexpires={now:%Y-%m-%d}\n"
    print(f"\n  PLAN: mult={final}  (expires end of {now:%Y-%m-%d} UTC — EA reverts to 1.0x if not refreshed)")
    if a.dry:
        print("  [dry] not written")
    else:
        COMMON.mkdir(parents=True, exist_ok=True)
        PLAN.write_text(body, encoding="ascii")
        print(f"  wrote {PLAN}")
        print("  NOTE: the LIVE EA reads the VPS's Common\\Files — run this advisor ON the VPS"
              "\n        (or copy the file there) for the plan to affect live trading.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
