"""ForexFactory news radar for the FB_v1 gold book.

Pulls the faireconomy weekly calendar feeds (the FF site itself is CF-403;
these JSON mirrors are the standard machine route), filters events that move
XAUUSD (USD High impact + a curated medium set), and produces:
  - a console printout (run standalone before a session), and
  - get_radar(): structured rows for the dashboard "News radar" card.

Research note (research_fb_ml_adaptive.py, 2026-07-14): FB does NOT need a
news blackout — its post-release breakout trades perform at baseline (the
breakout often IS the news move). The radar's value is anticipation: know the
spike windows before they hit, judge open-position heat into FOMC/CPI/NFP.

Run: python scripts/fb_news_advisor.py
"""
from __future__ import annotations
import json, sys, urllib.request
from datetime import datetime, timezone, timedelta

FEEDS = ["https://nfs.faireconomy.media/ff_calendar_thisweek.json",
         "https://nfs.faireconomy.media/ff_calendar_nextweek.json"]
UA = {"user-agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) fb-news-radar"}
MYT = timezone(timedelta(hours=8))
# Medium-impact USD events that still move gold reliably.
MEDIUM_KEEP = ("FOMC", "Fed", "Treasury", "Consumer Confidence", "ISM",
               "Unemployment Claims", "Retail Sales", "GDP")


def fetch_ff_events():
    """All events from this+next week feeds -> [{ts_utc, title, country, impact,
    forecast, previous}] sorted by time. Raises on total failure; partial ok."""
    rows, got = [], 0
    for url in FEEDS:
        try:
            req = urllib.request.Request(url, headers=UA)
            with urllib.request.urlopen(req, timeout=20) as r:
                data = json.loads(r.read().decode())
            got += 1
        except Exception as e:
            print(f"  [warn] feed failed: {url.split('/')[-1]}: {e}", file=sys.stderr)
            continue
        for ev in data:
            try:
                ts = datetime.fromisoformat(ev["date"]).astimezone(timezone.utc)
            except Exception:
                continue
            rows.append(dict(ts_utc=ts, title=ev.get("title", ""), country=ev.get("country", ""),
                             impact=ev.get("impact", ""), forecast=ev.get("forecast", ""),
                             previous=ev.get("previous", "")))
    if not got:
        raise RuntimeError("all FF calendar feeds failed")
    rows.sort(key=lambda r: r["ts_utc"])
    return rows


def gold_relevant(ev):
    if ev["country"] != "USD":
        return False
    if ev["impact"] == "High":
        return True
    return ev["impact"] == "Medium" and any(k in ev["title"] for k in MEDIUM_KEEP)


def get_radar(hours_back=2, hours_ahead=72, now=None):
    """Gold-relevant events from `hours_back` ago to `hours_ahead` out."""
    now = now or datetime.now(timezone.utc)
    evs = [e for e in fetch_ff_events() if gold_relevant(e)
           and now - timedelta(hours=hours_back) <= e["ts_utc"] <= now + timedelta(hours=hours_ahead)]
    for e in evs:
        dt_min = (e["ts_utc"] - now).total_seconds() / 60
        e["mins"] = round(dt_min)
        e["when"] = ("in %dh%02dm" % divmod(e["mins"], 60) if e["mins"] >= 0
                     else "%dm ago" % -e["mins"])
    return evs


def main():
    now = datetime.now(timezone.utc)
    evs = get_radar()
    print(f"NEWS RADAR (XAUUSD-relevant, USD)  now={now:%Y-%m-%d %H:%M} UTC / {now.astimezone(MYT):%H:%M} MYT")
    if not evs:
        print("  no high-impact USD events in the next 72h")
        return 0
    today = [e for e in evs if e["ts_utc"].date() == now.date()]
    print(f"  today: {'HIGH-IMPACT DAY (' + str(len(today)) + ' events)' if today else 'clear'}")
    for e in evs:
        print(f"  {e['ts_utc']:%a %m-%d %H:%M} UTC ({e['ts_utc'].astimezone(MYT):%H:%M} MYT)"
              f"  [{e['impact'][:4]:<4}] {e['title']:<38} {e['when']:>10}"
              f"   f={e['forecast'] or '—'} p={e['previous'] or '—'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
