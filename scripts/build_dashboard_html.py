"""Build a self-contained dashboard.html snapshot (no localhost needed).

Fetches /api/today from the dt818-console-api Worker (server-side, so the
Worker's pages.dev-pinned CORS doesn't matter), and writes a single static
HTML file with the data EMBEDDED — account header, period tiles, projection
("This week plan"), per-stream WTD table, open positions, equity curve, and
the sim-vs-live divergence trend. Double-click dashboard.html to view; re-run
this script (or refresh_dashboard.bat) to refresh the snapshot.

Run: python scripts/build_dashboard_html.py
"""
from __future__ import annotations
import json, sys, urllib.request
from datetime import datetime, timezone, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "dashboard.html"
API = "https://dt818-console-api.zhuen-work.workers.dev/api/today"
TOKEN = "61052a85f3ed97c6d6029b0ead8a65ab9494a888f6aea347801c6bb00cabc020"
MYT = timezone(timedelta(hours=8))


def fetch():
    req = urllib.request.Request(API, headers={
        "authorization": f"Bearer {TOKEN}",
        # CF bot-fight 403s the default Python-urllib UA; present as a browser.
        "user-agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) dashboard-snapshot"})
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.loads(r.read().decode())


def usd(x, sign=True):
    if x is None: return "—"
    s = f"{abs(x):,.0f}"
    return (("+" if x >= 0 else "−") if sign else ("−" if x < 0 else "")) + "$" + s


def cls(x):
    return "pos" if (x or 0) >= 0 else "neg"


def stream_table(deals):
    agg = {}
    for d in deals:
        s = agg.setdefault(d["stream"], {"magic": d["magic"], "n": 0, "w": 0, "np": 0.0})
        s["n"] += 1; s["np"] += d["profit"]; s["w"] += 1 if d["profit"] > 0 else 0
    rows = ""
    for name in sorted(agg):
        s = agg[name]
        rows += (f"<tr><td>{name}</td><td class='mut'>{s['magic']}</td><td>{s['n']}</td>"
                 f"<td>{s['w']}/{s['n'] - s['w']}</td>"
                 f"<td class='num {cls(s['np'])}'>{usd(s['np'])}</td></tr>")
    tot = sum(s["np"] for s in agg.values())
    rows += (f"<tr class='tot'><td>TOTAL</td><td></td><td>{sum(s['n'] for s in agg.values())}</td>"
             f"<td></td><td class='num {cls(tot)}'>{usd(tot)}</td></tr>")
    return rows, tot


def equity_svg(series, w=860, h=210):
    if len(series) < 2:
        return "<p class='mut'>no equity history</p>"
    xs = [datetime.fromisoformat(p["ts"].replace("Z", "+00:00")).timestamp() for p in series]
    ys = [p["balance"] for p in series]
    x0, x1, y0, y1 = min(xs), max(xs), min(ys), max(ys)
    pad = (y1 - y0) * 0.08 or 1
    y0, y1 = y0 - pad, y1 + pad
    L, B, T = 64, 24, 8

    def X(x): return L + (x - x0) / (x1 - x0) * (w - L - 8)
    def Y(y): return T + (1 - (y - y0) / (y1 - y0)) * (h - T - B)
    pts = " ".join(f"{X(x):.1f},{Y(y):.1f}" for x, y in zip(xs, ys))
    grid, labels = "", ""
    for i in range(4):
        gy = y0 + (y1 - y0) * i / 3
        grid += f"<line x1='{L}' y1='{Y(gy):.1f}' x2='{w-8}' y2='{Y(gy):.1f}' class='grid'/>"
        labels += f"<text x='{L-6}' y='{Y(gy)+4:.1f}' class='ax' text-anchor='end'>${gy:,.0f}</text>"
    for frac in (0, 0.5, 1):
        tx = x0 + (x1 - x0) * frac
        d = datetime.fromtimestamp(tx, tz=timezone.utc).strftime("%b %d")
        anchor = "start" if frac == 0 else ("end" if frac == 1 else "middle")
        labels += f"<text x='{X(tx):.1f}' y='{h-6}' class='ax' text-anchor='{anchor}'>{d}</text>"
    last = f"<circle cx='{X(xs[-1]):.1f}' cy='{Y(ys[-1]):.1f}' r='4' class='dotend'/>"
    dots = "".join(
        f"<circle cx='{X(x):.1f}' cy='{Y(y):.1f}' r='7' fill='transparent'>"
        f"<title>{datetime.fromtimestamp(x, tz=timezone.utc).strftime('%Y-%m-%d %H:%M')} UTC — ${y:,.0f}</title></circle>"
        for x, y in zip(xs, ys))
    return (f"<svg viewBox='0 0 {w} {h}' role='img' aria-label='balance curve'>{grid}{labels}"
            f"<polyline points='{pts}' class='line'/>{last}{dots}</svg>")


def divergence_svg(hist, w=860, h=190):
    rows = [r for r in hist if r.get("friction_pct") is not None][-14:]
    if not rows:
        return "<p class='mut'>no divergence rows yet</p>"
    vals = [r["friction_pct"] for r in rows]
    lim = max(60, max(abs(v) for v in vals) * 1.15)
    L, B, T = 64, 26, 8
    bw = (w - L - 16) / len(rows)

    def Y(v): return T + (1 - (v + lim) / (2 * lim)) * (h - T - B)
    mid = Y(0)
    out = f"<line x1='{L}' y1='{mid:.1f}' x2='{w-8}' y2='{mid:.1f}' class='base'/>"
    for lab, v in (("+" + str(int(lim)) + "%", lim), ("0", 0.0), ("−" + str(int(lim)) + "%", -lim)):
        out += f"<text x='{L-6}' y='{Y(v)+4:.1f}' class='ax' text-anchor='end'>{lab}</text>"
    for i, r in enumerate(rows):
        v = r["friction_pct"]; x = L + i * bw + bw * 0.18
        y, hh = (Y(v), mid - Y(v)) if v >= 0 else (mid, Y(v) - mid)
        klass = "bpos" if v >= 0 else "bneg"
        out += (f"<rect x='{x:.1f}' y='{y:.1f}' width='{bw*0.64:.1f}' height='{max(hh,1):.1f}' rx='3' class='{klass}'>"
                f"<title>{r['date']} — apparent friction {v:+.0f}% (&gt;0 = sim optimistic)</title></rect>")
        if i % 2 == 0 or len(rows) <= 8:
            out += f"<text x='{x + bw*0.32:.1f}' y='{h-6}' class='ax' text-anchor='middle'>{r['date'][5:]}</text>"
    return f"<svg viewBox='0 0 {w} {h}' role='img' aria-label='sim vs live divergence'>{out}</svg>"


def main():
    d = fetch()
    acc, proj, pos = d.get("account") or {}, d.get("projection"), d.get("positions") or []
    ps = (d.get("period_summary") or {})
    now = datetime.now(MYT).strftime("%Y-%m-%d %H:%M MYT")
    data_ts = (acc.get("ts") or "")[:16].replace("T", " ") + " UTC"

    tiles = ""
    for key, lab in (("today", "Today"), ("wtd", "Week-to-date"), ("mtd", "Month-to-date"), ("ytd", "Year-to-date")):
        p = ps.get(key) or {}
        np_, n, wn = p.get("np", 0.0), p.get("trades", 0), p.get("wins", 0)
        wr = f"{wn/n*100:.0f}%" if n else "—"
        tiles += (f"<div class='tile'><div class='tlab'>{lab}</div>"
                  f"<div class='tval {cls(np_)}'>{usd(np_)}</div>"
                  f"<div class='mut'>{n} trades · WR {wr}</div></div>")

    wtd_rows, wtd_np = stream_table(d.get("wtd_deals") or [])

    proj_html = "<p class='mut'>no projection</p>"
    if proj:
        wk_status = ("BELOW p10" if wtd_np < proj["weekly_p10_np"]
                     else "ABOVE p90" if wtd_np > proj["weekly_p90_np"] else "in range")
        badge = "bad" if wtd_np <= proj["single_week_red_trigger"] else ("warn" if wk_status == "BELOW p10" else "ok")
        proj_html = f"""
        <div class='projgrid'>
          <div style='grid-column:1/-1'><div class='tlab'>Setfile</div><div class='pv' style='word-break:break-all'>{proj['setfile']}</div></div>
          <div><div class='tlab'>Weekly mean</div><div class='pv'>{usd(proj['weekly_mean_np'])}</div></div>
          <div><div class='tlab'>p10 / p90</div><div class='pv'>{usd(proj['weekly_p10_np'])} / {usd(proj['weekly_p90_np'])}</div></div>
          <div><div class='tlab'>Daily mean</div><div class='pv'>{usd(proj['daily_mean_np'])}</div></div>
          <div><div class='tlab'>Red trigger (wk)</div><div class='pv'>{usd(proj['single_week_red_trigger'])}</div></div>
          <div><div class='tlab'>WTD actual</div><div class='pv {cls(wtd_np)}'>{usd(wtd_np)} <span class='badge {badge}'>{wk_status}</span></div></div>
        </div>"""

    pos_rows = "".join(
        f"<tr><td>{p['stream']}</td><td class='mut'>{p['magic']}</td><td>{p['side']}</td>"
        f"<td>{p['volume']:.2f}</td><td class='num'>{p['price_open']:.2f}</td>"
        f"<td class='num'>{(p['sl'] or 0):.2f}</td><td class='num neg'>{usd(p['sl_usd'])}</td>"
        f"<td class='num'>{(p['tp'] or 0):.2f}</td><td class='num pos'>{usd(p['tp_usd'])}</td>"
        f"<td class='num {cls(p['unrealized'])}'>{usd(p['unrealized'])}</td>"
        f"<td class='mut'>{p['comment'] or ''}</td></tr>"
        for p in pos) or "<tr><td colspan='11' class='mut'>flat — no open positions</td></tr>"
    unr = sum(p["unrealized"] for p in pos)

    html = f"""<!doctype html><html><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>FB_v1 Monitor — {now}</title>
<style>
:root {{ --s1:#fcfcfb; --plane:#f9f9f7; --ink:#0b0b0b; --ink2:#52514e; --mut:#898781;
  --grid:#e1e0d9; --base:#c3c2b7; --line:#2a78d6; --up:#006300; --dn:#d03b3b;
  --bpos:#e34948; --bneg:#2a78d6; --border:rgba(11,11,11,.10);
  --ok:#0ca30c; --warn:#fab219; --bad:#d03b3b; }}
@media (prefers-color-scheme: dark) {{
  :root {{ --s1:#1a1a19; --plane:#0d0d0d; --ink:#fff; --ink2:#c3c2b7; --mut:#898781;
    --grid:#2c2c2a; --base:#383835; --line:#3987e5; --up:#0ca30c; --dn:#e66767;
    --bpos:#e66767; --bneg:#3987e5; --border:rgba(255,255,255,.10); }} }}
* {{ box-sizing:border-box }}
body {{ margin:0; background:var(--plane); color:var(--ink);
  font:14px/1.45 system-ui,-apple-system,"Segoe UI",sans-serif; padding:20px; }}
h1 {{ font-size:17px; margin:0 }} h2 {{ font-size:13px; color:var(--ink2); margin:0 0 10px;
  text-transform:uppercase; letter-spacing:.06em }}
.card {{ background:var(--s1); border:1px solid var(--border); border-radius:10px;
  padding:16px 18px; margin:0 0 14px; max-width:920px; }}
.hdr {{ display:flex; flex-wrap:wrap; gap:18px 32px; align-items:baseline }}
.hnum {{ font-size:26px; font-weight:650 }}
.mut {{ color:var(--mut); font-size:12px }}
.tiles {{ display:grid; grid-template-columns:repeat(auto-fit,minmax(150px,1fr)); gap:12px }}
.tile {{ border:1px solid var(--border); border-radius:8px; padding:10px 12px }}
.tlab {{ font-size:11px; color:var(--mut); text-transform:uppercase; letter-spacing:.05em }}
.tval {{ font-size:20px; font-weight:650 }}
.pos {{ color:var(--up) }} .neg {{ color:var(--dn) }}
table {{ border-collapse:collapse; width:100%; font-variant-numeric:tabular-nums }}
th {{ text-align:left; font-size:11px; color:var(--mut); text-transform:uppercase;
  letter-spacing:.05em; padding:4px 10px 6px 0; border-bottom:1px solid var(--grid) }}
td {{ padding:5px 10px 5px 0; border-bottom:1px solid var(--grid) }}
tr.tot td {{ font-weight:650; border-bottom:none }}
.num {{ text-align:right }} th.num {{ text-align:right }}
.projgrid {{ display:grid; grid-template-columns:repeat(auto-fit,minmax(160px,1fr)); gap:12px }}
.pv {{ font-size:15px; font-weight:600 }}
.badge {{ font-size:10px; padding:2px 7px; border-radius:99px; color:#fff; vertical-align:2px }}
.badge.ok {{ background:var(--ok) }} .badge.warn {{ background:var(--warn); color:#0b0b0b }}
.badge.bad {{ background:var(--bad) }}
svg {{ width:100%; height:auto; display:block }}
.grid {{ stroke:var(--grid); stroke-width:1 }} .base {{ stroke:var(--base); stroke-width:1.5 }}
.ax {{ fill:var(--mut); font-size:10.5px }}
.line {{ fill:none; stroke:var(--line); stroke-width:2; stroke-linejoin:round }}
.dotend {{ fill:var(--line) }}
.bpos {{ fill:var(--bpos) }} .bneg {{ fill:var(--bneg) }}
.foot {{ color:var(--mut); font-size:12px; max-width:920px }}
</style></head><body>
<div class="card hdr">
  <h1>FB_v1 · acct 21478621 · XAUUSD.sc</h1>
  <div><span class="hnum">${acc.get('balance', 0):,.0f}</span> <span class="mut">balance</span></div>
  <div><span class="hnum">${acc.get('equity', 0):,.0f}</span> <span class="mut">equity</span></div>
  <div><span class="{cls(acc.get('unrealized', 0))}" style="font-size:18px;font-weight:600">{usd(acc.get('unrealized'))}</span> <span class="mut">unrealized · {acc.get('open_positions', 0)} open</span></div>
  <div class="mut">data {data_ts} · snapshot {now}</div>
</div>
<div class="card"><h2>Period P&amp;L</h2><div class="tiles">{tiles}</div></div>
<div class="card"><h2>This week plan vs actual</h2>{proj_html}</div>
<div class="card"><h2>Balance — published history</h2>{equity_svg(d.get('equity_series') or [])}</div>
<div class="card"><h2>Week-to-date by stream</h2>
<table><tr><th>Stream</th><th>Magic</th><th>Trades</th><th>W/L</th><th class="num">Net</th></tr>{wtd_rows}</table></div>
<div class="card"><h2>Open positions <span class="mut">(unrealized {usd(unr)})</span></h2>
<div style="overflow-x:auto"><table><tr><th>Stream</th><th>Magic</th><th>Side</th><th>Vol</th>
<th class="num">Open</th><th class="num">SL</th><th class="num">SL$</th><th class="num">TP</th>
<th class="num">TP$</th><th class="num">Unr$</th><th>Comment</th></tr>{pos_rows}</table></div></div>
<div class="card"><h2>Sim vs live divergence — apparent friction, last 14 days
<span class="mut">(red above 0 = sim optimistic)</span></h2>{divergence_svg(d.get('friction_history') or [])}</div>
<p class="foot">Static snapshot — data is embedded at generation time (the Worker's CORS is pinned to
pages.dev, so a local file can't fetch live). Refresh: run <b>refresh_dashboard.bat</b> or
<code>python scripts/build_dashboard_html.py</code>, then reload this page.</p>
</body></html>"""
    OUT.write_text(html, encoding="utf-8")
    print(f"wrote {OUT}  (balance ${acc.get('balance', 0):,.2f}, {len(pos)} open, snapshot {now})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
