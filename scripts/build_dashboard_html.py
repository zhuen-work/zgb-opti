"""Build a self-contained dashboard.html — a faithful static replica of the
zee-trading-agent console (Today page).

Fetches /api/today + /api/alerts from the dt818-console-api Worker server-side
(the Worker's CORS is pinned to pages.dev, so a local file cannot fetch live)
and writes ONE static HTML file that reproduces the console's exact layout,
design tokens (globals.css oklch vars), and sections: Shell sidebar/topbar,
equity hero + status strip, system-status cards, alert feed, performance
overview (period matrix + hot/cold, working window selector), performance
report (per-stream, sessions, best/worst), projection (tracking + this-week
plan), equity + sim-vs-live charts, modules grid, footer.

Data is EMBEDDED at generation time. Refresh = re-run this script
(refresh_dashboard.bat) and reload the page.

Run: python scripts/build_dashboard_html.py
"""
from __future__ import annotations
import json, sys, urllib.request
from datetime import datetime, timezone, timedelta
from pathlib import Path
from string import Template

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
OUT = ROOT / "dashboard.html"
BASE = "https://dt818-console-api.zhuen-work.workers.dev"
TOKEN = "61052a85f3ed97c6d6029b0ead8a65ab9494a888f6aea347801c6bb00cabc020"
MYT = timezone(timedelta(hours=8))


FB_MAGICS = set(range(41001, 41007))


def fetch(path):
    req = urllib.request.Request(BASE + path, headers={
        "authorization": f"Bearer {TOKEN}",
        "user-agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) dashboard-snapshot"})
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.loads(r.read().decode())


def query_fb_deals():
    """Pull ALL FB parent exit deals YTD straight from the live account so every
    period window (today / WTD / MTD / YTD / 7d / 30d) is REAL — the console's
    /api/today only returns today+WTD deals and its period_summary is stale
    (filters the retired v8 magics), so MTD/YTD there are wrong. Returns a list
    of {ts, magic, profit, side} or None if MT5 is unreachable (fallback to API).
    side = the POSITION side: closing SELL => was long (buy), closing BUY => short.
    """
    try:
        import MetaTrader5 as mt5
    except Exception:
        return None
    if not mt5.initialize():
        return None
    try:
        start = datetime(2026, 1, 1, tzinfo=timezone.utc)
        end = datetime.now(timezone.utc) + timedelta(days=1)
        raw = mt5.history_deals_get(start, end)
    finally:
        mt5.shutdown()
        try:
            from zgb_sim.tick_loader import kill_mt5_terminal
            kill_mt5_terminal()
        except Exception:
            import subprocess
            subprocess.run(["taskkill", "/F", "/IM", "terminal64.exe"], capture_output=True)
    if raw is None:
        return None
    out = []
    for dl in raw:
        if dl.magic not in FB_MAGICS or dl.entry != 1:  # DEAL_ENTRY_OUT == realized
            continue
        out.append({
            "ts": datetime.fromtimestamp(dl.time, tz=timezone.utc).isoformat(),
            "magic": dl.magic,
            "profit": dl.profit + dl.commission + dl.swap,
            "side": "buy" if dl.type == 1 else "sell",   # exit SELL(1) closed a long
        })
    out.sort(key=lambda x: x["ts"])
    return out


# ────────────────────────────────────────────────────────────────────────────
# The page template. CSS = translated tailwind classes with the console's
# exact oklch tokens; JS = ported stats/render logic from the console's
# PerformanceOverview / PerformanceReport / lib/stats.ts.
# ────────────────────────────────────────────────────────────────────────────
PAGE = Template(r"""<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Today · Zee AI Trader</title>
<style>
:root{
  --bg-base:oklch(0.170 0.012 250);--bg-elev-1:oklch(0.195 0.012 250);
  --bg-elev-2:oklch(0.218 0.012 250);--bg-elev-3:oklch(0.252 0.012 250);
  --border-subtle:oklch(0.270 0.012 250);--border-emphasis:oklch(0.335 0.012 250);
  --text-primary:oklch(0.940 0.004 250);--text-secondary:oklch(0.780 0.006 250);
  --text-tertiary:oklch(0.580 0.008 250);--text-muted:oklch(0.430 0.008 250);
  --pnl-up:oklch(0.740 0.130 152);--pnl-up-soft:oklch(0.740 0.130 152 / 0.10);
  --pnl-up-border:oklch(0.740 0.130 152 / 0.32);
  --pnl-down:oklch(0.700 0.155 022);--pnl-down-soft:oklch(0.700 0.155 022 / 0.10);
  --pnl-down-border:oklch(0.700 0.155 022 / 0.32);
  --accent:oklch(0.800 0.150 075);--accent-soft:oklch(0.800 0.150 075 / 0.12);
  --accent-border:oklch(0.800 0.150 075 / 0.35);
  --mono:ui-monospace,"Cascadia Mono","Segoe UI Mono",Consolas,monospace;
  --sans:ui-sans-serif,system-ui,"Segoe UI",sans-serif;
}
*{box-sizing:border-box;margin:0;padding:0}
html,body{background:var(--bg-base);color:var(--text-primary);font-family:var(--sans);
  font-size:16px;line-height:1.55;-webkit-font-smoothing:antialiased}
body{background-image:linear-gradient(180deg,color-mix(in oklch,var(--bg-elev-1) 25%,var(--bg-base)) 0%,var(--bg-base) 600px)}
.mono{font-family:var(--mono);font-variant-numeric:tabular-nums;letter-spacing:-0.005em}
.up{color:var(--pnl-up)}.down{color:var(--pnl-down)}.acc{color:var(--accent)}
.t1{color:var(--text-primary)}.t2{color:var(--text-secondary)}.t3{color:var(--text-tertiary)}.tm{color:var(--text-muted)}
a{color:inherit;text-decoration:none}
.layout{display:flex;min-height:100vh}
/* sidebar */
.side{display:none;width:232px;flex-shrink:0;border-right:1px solid var(--border-subtle);
  background:var(--bg-elev-1);flex-direction:column}
@media(min-width:768px){.side{display:flex}}
.side-logo{display:flex;align-items:center;gap:12px;padding:20px;border-bottom:1px solid var(--border-subtle)}
.side-z{display:flex;height:32px;width:32px;align-items:center;justify-content:center;
  border:1px solid var(--border-emphasis);font-family:var(--mono);font-size:16px;font-weight:500;border-radius:2px}
.nav{flex:1;padding:12px 8px}
.nav-item{display:flex;align-items:center;gap:10px;padding:8px 12px;font-size:16px;border-radius:3px;margin-bottom:2px}
.nav-item svg{flex-shrink:0}
.nav-item.active{background:var(--bg-elev-3);color:var(--text-primary)}
.nav-item.idle{color:var(--text-muted)}
.nav-item .lbl{flex:1}
.kbd{display:inline-flex;align-items:center;justify-content:center;min-width:18px;height:18px;
  padding:0 5px;font-family:var(--mono);font-size:11px;color:var(--text-tertiary);
  border:1px solid var(--border-subtle);border-radius:3px}
.pill{display:inline-flex;align-items:center;gap:6px;border-radius:999px;padding:3px 8px;
  font-family:var(--mono);font-size:10px;text-transform:uppercase;letter-spacing:0.08em;
  border:1px solid var(--border-subtle);background:color-mix(in oklch,var(--bg-elev-2) 60%,transparent);color:var(--text-tertiary)}
.dot{display:inline-block;width:6px;height:6px;border-radius:999px}
.dot-live{background:var(--pnl-up)}.dot-stale{background:var(--text-muted)}
.dot-warn{background:var(--accent)}.dot-down{background:var(--pnl-down)}
.side-foot{border-top:1px solid var(--border-subtle);padding:16px 20px}
.eyebrow{font-family:var(--mono);font-size:11px;text-transform:uppercase;letter-spacing:0.12em;color:var(--text-tertiary)}
.eyebrow-mut{font-family:var(--mono);font-size:10px;text-transform:uppercase;letter-spacing:0.1em;color:var(--text-muted)}
/* main + topbar */
.main{flex:1;display:flex;flex-direction:column;min-width:0}
.topbar{position:sticky;top:0;z-index:10;display:flex;height:64px;align-items:center;
  justify-content:space-between;border-bottom:1px solid var(--border-subtle);background:var(--bg-base);padding:0 32px}
.topbar h1{font-size:18px;font-weight:500;letter-spacing:-0.01em}
.topbar .sub{font-size:14px;font-family:var(--mono);color:var(--text-tertiary);margin-left:20px;
  white-space:nowrap;overflow:hidden;text-overflow:ellipsis;max-width:420px}
.topbar-right{display:flex;align-items:center;gap:20px;font-family:var(--mono);font-size:12px;
  text-transform:uppercase;letter-spacing:0.1em;color:var(--text-tertiary)}
.content{flex:1;padding:40px 32px}
.wrap{max-width:1240px;margin:0 auto}
/* sections */
.section{width:100%;padding:0 4px;border-bottom:1px solid var(--border-subtle);
  padding-bottom:32px;margin-bottom:32px;
  background-image:linear-gradient(180deg,var(--bg-elev-1) 0%,color-mix(in oklch,var(--bg-elev-1) 40%,transparent) 80px,transparent 200px)}
.section.last{border-bottom:0;padding-bottom:0;margin-bottom:0}
.sh{display:flex;align-items:baseline;justify-content:space-between;margin-bottom:16px;flex-wrap:wrap;gap:6px}
.sh h2{font-size:18px;font-weight:500;letter-spacing:-0.005em}
.sh h3,.h3{font-size:14px;font-weight:500;text-transform:uppercase;letter-spacing:0.12em;color:var(--text-tertiary)}
.sh .meta{font-size:14px;font-family:var(--mono);color:var(--text-tertiary)}
/* hero */
.hero{background-image:radial-gradient(ellipse 900px 320px at 50% 0%,color-mix(in oklch,var(--bg-elev-2) 70%,transparent) 0%,transparent 70%),
  linear-gradient(180deg,var(--bg-elev-1) 0%,transparent 240px);
  padding:32px 24px 24px;border-bottom:1px solid var(--border-subtle);margin-bottom:40px}
.hero-title{font-size:20px;font-weight:500;margin-bottom:4px}
.hero-title .tag{margin-left:8px;font-size:14px;font-family:var(--mono);text-transform:uppercase;letter-spacing:0.1em;color:var(--accent)}
.hero-eyebrow{font-size:12px;font-family:var(--mono);text-transform:uppercase;letter-spacing:0.16em;color:var(--text-tertiary);margin-bottom:20px}
.hero-num{font-family:var(--mono);font-variant-numeric:tabular-nums;font-weight:500;
  letter-spacing:-0.025em;line-height:0.95;font-size:64px}
.hero-line{margin:20px 0 32px;display:flex;flex-wrap:wrap;align-items:baseline;gap:8px 32px}
.hero-day{font-family:var(--mono);font-variant-numeric:tabular-nums;font-size:24px}
.hero-day .pct{margin-left:10px;font-size:16px;color:var(--text-tertiary)}
.hero-unr{font-family:var(--mono);font-size:16px;color:var(--text-tertiary)}
/* status strip */
.strip{display:grid;grid-template-columns:repeat(2,1fr);border-top:1px solid var(--border-subtle);border-bottom:1px solid var(--border-subtle)}
@media(min-width:640px){.strip{grid-template-columns:repeat(3,1fr)}}
.cell{padding:16px 20px;border-color:var(--border-subtle)}
.cell:nth-child(even){border-left:1px solid var(--border-subtle)}
.cell:nth-child(n+3){border-top:1px solid var(--border-subtle)}
@media(min-width:640px){
  .cell:nth-child(even){border-left:0}
  .cell:nth-child(3n+2),.cell:nth-child(3n){border-left:1px solid var(--border-subtle)}
  .cell:nth-child(n+3){border-top:0}
  .cell:nth-child(n+4){border-top:1px solid var(--border-subtle)}}
.cell .lab{font-size:12px;font-family:var(--mono);text-transform:uppercase;letter-spacing:0.12em;color:var(--text-tertiary)}
.cell .val{margin-top:8px;font-family:var(--mono);font-variant-numeric:tabular-nums;font-size:18px}
.cell .sub2{font-size:11px;color:var(--text-tertiary);margin-top:2px}
/* status cards */
.cards{display:grid;gap:12px;grid-template-columns:1fr}
@media(min-width:640px){.cards{grid-template-columns:repeat(2,1fr)}}
@media(min-width:1024px){.cards{grid-template-columns:repeat(4,1fr)}}
.scard{display:flex;flex-direction:column;gap:12px;padding:16px 20px;border:1px solid var(--border-subtle);
  border-radius:4px;background:var(--bg-elev-1)}
.scard-top{display:flex;align-items:center;justify-content:space-between;gap:12px}
.scard-lab{display:flex;align-items:center;gap:10px;font-family:var(--mono);font-size:11px;
  text-transform:uppercase;letter-spacing:0.12em;color:var(--text-tertiary)}
.scard-val{font-size:18px;font-weight:500;line-height:1;letter-spacing:-0.01em}
.scard-sub{font-size:12px;line-height:1.4;color:var(--text-tertiary)}
.badge{display:inline-flex;align-items:center;gap:6px;border-radius:999px;border:1px solid;
  font-family:var(--mono);text-transform:uppercase;letter-spacing:0.1em;padding:3px 8px;font-size:10px}
.badge .dot{width:6px;height:6px}
.badge-live{background:var(--pnl-up-soft);border-color:var(--pnl-up-border);color:var(--pnl-up)}
.badge-warn{background:var(--accent-soft);border-color:var(--accent-border);color:var(--accent)}
.badge-down{background:var(--pnl-down-soft);border-color:var(--pnl-down-border);color:var(--pnl-down)}
.badge-neutral{background:var(--bg-elev-2);border-color:var(--border-subtle);color:var(--text-tertiary)}
/* alert clear box */
.clearbox{display:flex;align-items:center;gap:12px;padding:16px 20px;border-radius:4px;
  border:1px solid var(--pnl-up-border);background:var(--pnl-up-soft)}
.alertlist{font-family:var(--mono);font-size:16px;line-height:1.65;list-style:none}
.alertlist li{padding:12px 0;border-bottom:1px solid var(--border-subtle)}
.alertlist li:last-child{border-bottom:0}
/* perf overview */
.winbtns{display:flex;gap:4px;font-family:var(--mono);font-size:12px}
.winbtn{padding:4px 10px;text-transform:uppercase;letter-spacing:0.1em;border:1px solid var(--border-subtle);
  color:var(--text-tertiary);background:transparent;cursor:pointer;font-family:var(--mono)}
.winbtn.sel{border-color:var(--accent-border);background:var(--accent-soft);color:var(--accent)}
table{width:100%;border-collapse:collapse}
.mx{font-family:var(--mono)}
.mx th{padding:8px 16px 8px 0;font-size:10px;font-weight:500;text-transform:uppercase;
  letter-spacing:0.14em;color:var(--text-muted);border-bottom:1px solid var(--border-subtle);text-align:right}
.mx th:first-child{text-align:left}
.mx td{padding:14px 16px 14px 0;border-bottom:1px solid var(--border-subtle);text-align:right;
  font-variant-numeric:tabular-nums;vertical-align:top}
.mx td:first-child{text-align:left}
.mx tr:last-child td{border-bottom:0}
.mx tr.mtdsep td{border-top:2px solid color-mix(in oklch,var(--text-muted) 30%,transparent)}
.mx tr.sel{background:var(--accent-soft)}
.vbadge{font-size:10px;text-transform:uppercase;letter-spacing:0.1em;padding:2px 6px;border:1px solid;margin-left:10px}
.vb-good{color:var(--pnl-up);border-color:var(--pnl-up-border);background:var(--pnl-up-soft)}
.vb-bad{color:var(--pnl-down);border-color:var(--pnl-down-border);background:var(--pnl-down-soft)}
.vb-watch{color:var(--accent);border-color:var(--accent-border);background:var(--accent-soft)}
.bw{font-size:10px;color:var(--text-muted);margin-top:4px;font-variant-numeric:tabular-nums}
.hotcold{display:grid;grid-template-columns:1fr;gap:12px 28px}
@media(min-width:768px){.hotcold{grid-template-columns:1fr 1fr}}
.hc-row{display:flex;align-items:baseline;justify-content:space-between;font-family:var(--mono);
  font-variant-numeric:tabular-nums;font-size:15px;margin-bottom:4px}
/* report */
.rpt{font-family:var(--mono);font-size:15px}
.rpt th{padding:8px 16px 8px 0;font-size:11px;font-weight:500;text-transform:uppercase;
  letter-spacing:0.12em;color:var(--text-tertiary);border-bottom:1px solid var(--border-subtle);text-align:right}
.rpt th:first-child{text-align:left}
.rpt td{padding:10px 16px 10px 0;border-bottom:1px solid var(--border-subtle);text-align:right;font-variant-numeric:tabular-nums}
.rpt td:first-child{text-align:left}
.rpt tr.grp td{background:var(--bg-elev-2);padding:6px 16px 6px 0;font-size:10px;
  text-transform:uppercase;letter-spacing:0.12em;color:var(--text-muted);text-align:left}
.sess{font-family:var(--mono);font-size:14px;margin-bottom:16px}
.sess-top{display:flex;align-items:baseline;justify-content:space-between;gap:12px;margin-bottom:6px}
.bar{position:relative;height:6px;background:var(--bg-elev-2)}
.bar>div{height:100%}
.trrow{display:flex;align-items:baseline;justify-content:space-between;gap:12px;
  font-family:var(--mono);font-size:14px;margin-bottom:6px}
/* projection */
.prow .big{font-family:var(--mono);font-variant-numeric:tabular-nums;font-size:36px;line-height:1}
.prange{position:relative;height:6px;background:var(--bg-elev-2);margin-top:14px}
.prange .meanline{position:absolute;top:0;bottom:0;width:1px;background:var(--text-muted)}
.prange .marker{position:absolute;top:50%;height:10px;width:10px;transform:translate(-50%,-50%)}
.obadge{display:inline-flex;align-items:center;border:1px solid;border-radius:2px;
  padding:0 8px;height:20px;font-family:var(--mono);font-size:11px;text-transform:uppercase;letter-spacing:0.08em}
.plangrid{display:grid;grid-template-columns:repeat(2,1fr);gap:12px 28px;
  border-top:1px solid var(--border-subtle);border-bottom:1px solid var(--border-subtle);padding:16px 0}
@media(min-width:640px){.plangrid{grid-template-columns:repeat(4,1fr)}}
.cs-lab{font-family:var(--mono);font-size:11px;text-transform:uppercase;letter-spacing:0.1em;color:var(--text-tertiary)}
.cs-val{margin-top:6px;font-family:var(--mono);font-variant-numeric:tabular-nums;font-size:18px;line-height:1}
.cs-sub{margin-top:4px;font-family:var(--mono);font-size:11px;color:var(--text-muted)}
.anchor{margin-top:20px;border-left:2px solid var(--accent);padding:4px 0 4px 16px}
.tripbox{margin-top:24px;border-left:2px solid var(--pnl-down);padding:6px 0 6px 16px}
/* charts */
.charts{display:grid;grid-template-columns:1fr;gap:40px 32px}
@media(min-width:1024px){.charts{grid-template-columns:1fr 1fr}}
svg text{font-family:var(--mono)}
/* modules */
.mods{display:grid;gap:12px;grid-template-columns:1fr;margin-top:8px}
@media(min-width:640px){.mods{grid-template-columns:repeat(2,1fr)}}
@media(min-width:1024px){.mods{grid-template-columns:repeat(3,1fr)}}
.mod{display:flex;flex-direction:column;gap:12px;padding:16px 20px;border:1px solid var(--border-subtle);
  border-radius:4px;background:var(--bg-elev-1)}
.mod-top{display:flex;align-items:flex-start;justify-content:space-between;gap:12px}
.mod-t{display:flex;align-items:center;gap:10px;font-size:15px;font-weight:500}
.mod p{font-size:13px;line-height:1.4;color:var(--text-tertiary)}
.mod-cta{display:flex;align-items:center;justify-content:space-between;font-family:var(--mono);
  font-size:11px;text-transform:uppercase;letter-spacing:0.1em;color:var(--text-muted);margin-top:4px}
footer{margin-top:48px;padding-top:24px;border-top:1px solid var(--border-subtle);
  display:flex;flex-direction:column;gap:8px;font-family:var(--mono);font-size:11px;
  text-transform:uppercase;letter-spacing:0.12em;color:var(--text-muted)}
@media(min-width:640px){footer{flex-direction:row;align-items:center;justify-content:space-between}}
</style></head><body>
<div class="layout">
  <aside class="side">
    <div class="side-logo"><div class="side-z">Z</div>
      <div style="line-height:1.25"><div style="font-size:16px;font-weight:500">Zee AI Trader</div>
      <div class="eyebrow" style="margin-top:2px;font-size:12px">Console</div></div></div>
    <nav class="nav">
      <div class="nav-item active">$ic_dash<span class="lbl">Today</span><span class="kbd">1</span></div>
      <div class="nav-item idle">$ic_act<span class="lbl">Streams</span><span class="pill"><span class="dot dot-stale"></span>Soon</span></div>
      <div class="nav-item idle">$ic_git<span class="lbl">WFO history</span><span class="pill"><span class="dot dot-stale"></span>Soon</span></div>
      <div class="nav-item idle">$ic_beak<span class="lbl">Calibration</span><span class="pill"><span class="dot dot-warn"></span>WIP</span></div>
      <div class="nav-item idle">$ic_comp<span class="lbl">Explorer</span><span class="pill"><span class="dot dot-stale"></span>Soon</span></div>
      <div class="nav-item" style="color:var(--text-secondary)">$ic_bell<span class="lbl">Alerts</span><span class="kbd">6</span></div>
    </nav>
    <div class="side-foot">
      <div style="display:flex;align-items:center;justify-content:space-between">
        <span class="eyebrow">Console online</span><span class="dot dot-live"></span></div>
      <div class="eyebrow-mut" style="margin-top:8px">v0.1 · 2026-05-16</div>
    </div>
  </aside>
  <div class="main">
    <header class="topbar">
      <div style="display:flex;align-items:baseline;min-width:0"><h1>Today</h1><span class="sub">$subtitle</span></div>
      <div class="topbar-right"><span id="topdot"></span><span id="topage">$data_time</span></div>
    </header>
    <main class="content"><div class="wrap">

      <!-- HERO -->
      <div class="hero">
        <div class="hero-title">Zee's Live Account<span class="tag">Aggressive</span></div>
        <div class="hero-eyebrow">Equity · USD</div>
        <div class="hero-num">$equity</div>
        <div class="hero-line">
          <span class="hero-day $today_cls">$today_np<span class="pct">$today_pct today</span></span>
          $unrl_html
        </div>
        <div class="strip">$strip_cells</div>
      </div>

      <!-- ALERTS -->
      <section class="section" id="alerts">
        <div class="sh"><h3>Alert feed</h3><span class="meta">$alerts_meta</span></div>
        $alerts_html
      </section>

      <!-- NEWS RADAR -->
      <section class="section" id="news">
        <div class="sh"><h3>News radar · XAUUSD movers (USD)</h3><span class="meta">$news_meta</span></div>
        $news_html
      </section>

      <!-- PERFORMANCE OVERVIEW -->
      <section class="section">
        <div class="sh"><h2>Performance overview</h2>
          <div class="winbtns" id="winbtns">
            <button class="winbtn" data-w="today">Today</button>
            <button class="winbtn sel" data-w="wtd">WTD</button>
            <button class="winbtn" data-w="7d">7-day</button>
            <button class="winbtn" data-w="30d">30-day</button>
          </div></div>
        <div style="overflow-x:auto;margin:0 -4px"><table class="mx" id="matrix"></table></div>
        <div id="hotcold" style="margin-top:36px"></div>
      </section>

      <!-- PERFORMANCE REPORT -->
      <section class="section">
        <div class="sh"><h2>Performance report</h2><span class="meta" id="rpt-win">wtd</span></div>
        <div id="report"></div>
      </section>

      <!-- PROJECTION -->
      <section class="section">
        <div class="sh"><h2>Projection</h2><span class="meta">$proj_meta</span></div>
        $projection_html
      </section>

      <!-- CHARTS -->
      <section class="section last">
        <div class="charts">
          <div style="min-width:0">
            <div class="sh"><h2>Equity · 14 days</h2><span class="meta">$eq_meta</span></div>
            <div style="height:220px">$equity_svg</div>
          </div>
          <div style="min-width:0">
            <div class="sh"><h2>Sim vs Live · last 14 days</h2><span class="meta mono" style="font-size:13px;color:$svl_color">$svl_meta</span></div>
            <div style="height:220px">$svl_svg</div>
          </div>
        </div>
      </section>

      <footer>
        <span style="display:inline-flex;align-items:center;gap:8px">
          <span class="badge badge-warn"><span class="dot dot-warn"></span>Static snapshot</span>
          regenerate via refresh_dashboard.bat · generated $gen_myt</span>
        <span>v0.1 · 2026-05-16 · Decay-adjusted projection (View C)</span>
      </footer>
    </div></main>
  </div>
</div>
<script>
const D = $data_json;
const PARENT = [41001,41002,41003,41004,41005,41006];
const LBL = {41001:"S1",41002:"S2",41003:"S3",41004:"S4",41005:"S5",41006:"S6"};
const fmt = (n,sign)=>{ if(n==null||isNaN(n))return "—";
  const a=Math.abs(n); const f=a>=10000?"$$"+(a/1000).toFixed(1)+"k":"$$"+Math.round(a).toLocaleString("en-US");
  return (sign&&n>0?"+":"")+(n<0?"-":"")+f; };
const pct=(n,d=2)=>(n>=0?"+":"")+n.toFixed(d)+"%";
const cls=n=>n>0?"up":n<0?"down":"t2";

// topbar freshness (recomputed live from embedded data ts)
(function(){ const ts=D.account&&D.account.ts?new Date(D.account.ts):null;
  const el=document.getElementById("topage"), dt=document.getElementById("topdot");
  if(!ts){dt.innerHTML='<span class="dot dot-down"></span> <span class="down">No data</span>';return;}
  const s=Math.floor((Date.now()-ts.getTime())/1000);
  const age=s<60?s+"s ago":s<3600?Math.floor(s/60)+"m ago":Math.floor(s/3600)+"h ago";
  const fresh=s<300;
  dt.innerHTML='<span class="dot '+(fresh?'dot-live':'dot-stale')+'"></span> <span class="'+(fresh?'up':'t2')+'" style="margin-left:6px">'+(fresh?'Live':'Stale')+'</span>';
  el.textContent=ts.toLocaleTimeString("en-GB",{hour:"2-digit",minute:"2-digit"})+" · "+age;
})();

function summarize(deals){ let np=0,w=0,l=0,lt=0,lw=0,st=0,sw=0,best=null,worst=null;
  for(const d of deals){ np+=d.profit; if(d.profit>0)w++; else if(d.profit<0)l++;
    const side=(d.side||"").toLowerCase();
    if(side==="buy"){lt++;if(d.profit>0)lw++;} else if(side==="sell"){st++;if(d.profit>0)sw++;}
    if(!best||d.profit>best.profit)best={profit:d.profit,ts:d.ts||""};
    if(!worst||d.profit<worst.profit)worst={profit:d.profit,ts:d.ts||""};}
  return {trades:deals.length,np,wins:w,losses:l,lt,lw,st,sw,best,worst}; }
function streamStats(deals,m){ let w=0,l=0,gw=0,gl=0;
  for(const d of deals){ if(d.magic!==m)continue;
    if(d.profit>0){w++;gw+=d.profit;} else if(d.profit<0){l++;gl+=d.profit;}}
  const t=w+l,np=gw+gl;
  return {trades:t,wins:w,losses:l,np,pf:gl!==0?gw/Math.abs(gl):(gw>0?Infinity:0),exp:t>0?np/t:0}; }
function verdict(np,mean,p10,p90,has){ if(!has)return null;
  if(np>=p90)return{l:"TOP DECILE",c:"vb-good"}; if(np>=mean)return{l:"ABOVE MEAN",c:"vb-good"};
  if(np>=p10)return{l:"IN RANGE",c:"vb-watch"}; return{l:"BELOW p10",c:"vb-bad"}; }

const ALL=D.alldeals, B=D.bounds;
const since=iso=>ALL.filter(d=>d.ts>=iso);
const WIN={today:since(B.today),wtd:since(B.wtd),mtd:since(B.mtd),ytd:ALL.slice(),
           "7d":since(B.last7),"30d":since(B.last30)};
const sToday=summarize(WIN.today), sWtd=summarize(WIN.wtd),
      sMtd=D.mt5_ok?summarize(WIN.mtd):null, sYtd=D.mt5_ok?summarize(WIN.ytd):null;
const bal=D.account?D.account.balance:0;
const P=D.projection, scl=P?bal/P.baseline_balance:1;

function renderMatrix(sel){
  const rows=[["today","Today",sToday],["wtd","Week-to-date",sWtd],["mtd","Month-to-date",sMtd],["ytd","Year-to-date",sYtd]];
  let h='<thead><tr><th>Period</th><th>P&L</th><th>ROI</th><th>Win%</th><th>Trades</th><th>Long · Short</th></tr></thead><tbody>';
  for(const [k,lab,s] of rows){
    if(!s){ h+=`<tr class="${k==="mtd"?"mtdsep":""}"><td><span style="font-size:14px" class="t1">${lab}</span></td><td class="tm">n/a</td><td class="tm">—</td><td class="tm">—</td><td class="tm">—</td><td class="tm">—</td></tr>`; continue; }
    const has=s.trades>0;
    let v=null;
    if(P&&k==="today")v=verdict(s.np,P.daily_mean_np*scl,P.weekly_p10_np*scl/5,P.weekly_p90_np*scl/5,has);
    if(P&&k==="wtd")v=verdict(s.np,P.weekly_mean_np*scl,P.weekly_p10_np*scl,P.weekly_p90_np*scl,has);
    const base=bal-s.np, roi=has&&base>0?s.np/base*100:null;
    const wpct=has?Math.round(s.wins/s.trades*100)+"%":"—";
    const ls=(s.lt+s.st)>0?`<span class="t3">${s.lw}/${s.lt} ${s.lt?Math.round(s.lw/s.lt*100)+"%":""} <span class="tm">·</span> ${s.sw}/${s.st} ${s.st?Math.round(s.sw/s.st*100)+"%":""}</span>`:'<span class="tm">—</span>';
    h+=`<tr class="${k==="mtd"?"mtdsep":""} ${k===sel?"sel":""}">`;
    h+=`<td><span style="font-size:14px" class="${k===sel?"acc":"t1"}">${lab}</span>${v?`<span class="vbadge ${v.c}">${v.l}</span>`:""}`;
    h+=(has&&s.best&&s.worst)?`<div class="bw">best ${fmt(s.best.profit,1)} · worst ${fmt(s.worst.profit,1)}</div>`:"";
    h+=`</td><td class="${has?cls(s.np):"tm"}" style="font-size:20px;line-height:1">${has?fmt(s.np,1):"—"}</td>`;
    h+=`<td class="${has?cls(s.np):"tm"}" style="font-size:14px">${roi==null?"—":pct(roi)}</td>`;
    h+=`<td class="t2" style="font-size:14px">${wpct}</td>`;
    h+=`<td class="t2" style="font-size:14px">${has?s.trades:"—"}</td>`;
    h+=`<td style="font-size:12px">${has?ls:'<span class="tm">—</span>'}</td></tr>`;}
  document.getElementById("matrix").innerHTML=h+"</tbody>";
}
function renderHotCold(deals){
  const rows=PARENT.map(m=>({m,lab:LBL[m],...streamStats(deals,m)})).filter(r=>r.trades>0);
  const hot=[...rows].sort((a,b)=>b.np-a.np).slice(0,3);
  const cold=[...rows].sort((a,b)=>a.np-b.np).slice(0,3);
  const co=(lab,rs)=>`<div><div class="eyebrow" style="margin-bottom:8px">${lab}</div>`+
    (rs.length===0?'<div class="mono tm" style="font-size:14px">—</div>':
    rs.map(r=>`<div class="hc-row"><span class="t2">${r.lab}</span><span class="${cls(r.np)}">${fmt(r.np,1)}<span class="t3" style="margin-left:8px;font-size:12px">${r.trades}t</span></span></div>`).join(""))+"</div>";
  document.getElementById("hotcold").innerHTML=
    `<div class="eyebrow-mut" style="letter-spacing:0.14em;margin-bottom:10px">Parent · hot / cold</div>
     <div class="hotcold">${co("Hot",hot)}${co("Cold",cold)}</div>`;
}
function renderReport(deals,winLab){
  document.getElementById("rpt-win").textContent=winLab;
  const el=document.getElementById("report");
  if(deals.length===0){el.innerHTML='<p class="mono t3" style="font-size:16px">— no trades in this window yet</p>';return;}
  const rows=PARENT.map(m=>({m,...streamStats(deals,m)}));
  const pnp=rows.reduce((s,r)=>s+r.np,0);
  let t=`<div class="h3" style="font-family:var(--mono);margin-bottom:12px">Per-stream breakdown</div>
  <div style="overflow-x:auto"><table class="rpt"><thead><tr><th>Stream</th><th>Trades</th><th>W/L</th><th>NP $$</th><th>PF</th><th>Expectancy</th><th>% of NP</th></tr></thead><tbody>`;
  t+=`<tr class="grp"><td colspan="7">Parent · ${fmt(pnp,1)}</td></tr>`;
  for(const r of rows){ const z=r.trades===0;
    t+=`<tr><td class="t1">${LBL[r.m]}</td><td class="${z?"tm":"t2"}">${z?"—":r.trades}</td>
    <td class="${z?"tm":"t2"}">${z?"—":r.wins+"/"+r.losses}</td>
    <td class="${z?"tm":cls(r.np)}">${z?"—":fmt(r.np,1)}</td>
    <td class="${z?"tm":"t2"}">${z?"—":(r.pf===Infinity?"∞":r.pf.toFixed(2))}</td>
    <td class="${z?"tm":cls(r.exp)}">${z?"—":fmt(r.exp,1)}</td>
    <td class="t3">${z||pnp===0?"—":(r.np/pnp*100>=0?"+":"")+Math.round(r.np/pnp*100)+"%"}</td></tr>`;}
  t+="</tbody></table></div>";
  // session split
  // Mutually-exclusive + exhaustive 24h bands (UTC) so every trade is counted
  // and the split reconciles to the window NP. FB trades round-the-clock, so the
  // overnight/Asia band matters (the Jul-6 crash fired ~01:37 UTC).
  const bands=[["Asia / off-session","19-07 UTC · overnight",h=>h<7||h>=19],
               ["LDN morning","07-09 UTC · breakout cluster",h=>h>=7&&h<9],
               ["LDN reversal","09-12 UTC · whipsaw window",h=>h>=9&&h<12],
               ["NY","12-19 UTC · NY range + post-open",h=>h>=12&&h<19]];
  const acc=bands.map(()=>({np:0,n:0}));
  for(const d of deals){ if(!d.ts)continue; const h=new Date(d.ts).getUTCHours();
    for(let i=0;i<bands.length;i++){ if(bands[i][2](h)){acc[i].np+=d.profit;acc[i].n++;break;} } }
  const mx=Math.max(1,...acc.map(a=>Math.abs(a.np)));
  const ssum=acc.reduce((s,a)=>s+a.np,0);
  t+=`<div class="sh" style="margin:32px 0 12px"><h3 style="font-family:var(--mono)">Session split (UTC)</h3><span class="meta mono" style="font-size:12px">Σ ${fmt(ssum,1)} · ${deals.length}t</span></div>`;
  bands.forEach((b,i)=>{const a=acc[i],z=a.n===0;
    t+=`<div class="sess"><div class="sess-top"><div><span class="t2">${b[0]}</span>
    <span class="tm" style="font-size:11px;text-transform:uppercase;letter-spacing:0.08em;margin-left:8px">${b[1]}</span></div>
    <div><span class="${z?"tm":cls(a.np)}">${z?"—":fmt(a.np,1)}</span>
    <span class="t3" style="font-size:12px;margin-left:12px">${z?"—":a.n+"t"}</span></div></div>
    <div class="bar">${z?"":`<div style="width:${Math.abs(a.np)/mx*100}%;background:var(--pnl-${a.np>=0?"up":"down"})"></div>`}</div></div>`;});
  // best/worst
  const wt=deals.filter(d=>d.ts);
  const best=[...wt].sort((a,b)=>b.profit-a.profit).slice(0,5).filter(d=>d.profit>0);
  const worst=[...wt].sort((a,b)=>a.profit-b.profit).slice(0,5).filter(d=>d.profit<0);
  const fdt=ts=>new Date(ts).toLocaleString("en-GB",{month:"short",day:"2-digit",hour:"2-digit",minute:"2-digit"});
  const rt=d=>`<div class="trrow"><span style="display:flex;gap:12px;min-width:0">
    <span class="t3" style="font-size:12px">${fdt(d.ts)}</span><span class="t2">${LBL[d.magic]||"m"+d.magic}</span></span>
    <span class="${cls(d.profit)}">${fmt(d.profit,1)}</span></div>`;
  if(best.length||worst.length){
    t+=`<div class="eyebrow-mut" style="letter-spacing:0.12em;margin:32px 0 8px">Parent</div>
    <div class="hotcold"><div><div class="h3" style="font-family:var(--mono);margin-bottom:12px">Best trades</div>
    ${best.length?best.map(rt).join(""):'<p class="mono tm" style="font-size:14px">— no winning trades</p>'}</div>
    <div><div class="h3" style="font-family:var(--mono);margin-bottom:12px">Worst trades</div>
    ${worst.length?worst.map(rt).join(""):'<p class="mono tm" style="font-size:14px">— no losing trades</p>'}</div></div>`;}
  el.innerHTML=t;
}
function setWindow(w){
  document.querySelectorAll(".winbtn").forEach(b=>b.classList.toggle("sel",b.dataset.w===w));
  const deals=WIN[w]||WIN.wtd;
  renderMatrix(w==="7d"||w==="30d"?"wtd":w);
  renderHotCold(deals); renderReport(deals,w);
}
document.querySelectorAll(".winbtn").forEach(b=>b.addEventListener("click",()=>setWindow(b.dataset.w)));
setWindow("wtd");
</script>
</body></html>""")


# ── lucide-style inline icons (14-16px, stroke currentColor) ────────────────
def icon(paths, size=15):
    return (f"<svg width='{size}' height='{size}' viewBox='0 0 24 24' fill='none' "
            f"stroke='currentColor' stroke-width='1.75' stroke-linecap='round' "
            f"stroke-linejoin='round'>{paths}</svg>")


IC = {
    "dash": icon("<rect x='3' y='3' width='7' height='9' rx='1'/><rect x='14' y='3' width='7' height='5' rx='1'/><rect x='14' y='12' width='7' height='9' rx='1'/><rect x='3' y='16' width='7' height='5' rx='1'/>"),
    "act": icon("<path d='M22 12h-4l-3 9L9 3l-3 9H2'/>"),
    "git": icon("<line x1='6' y1='3' x2='6' y2='15'/><circle cx='18' cy='6' r='3'/><circle cx='6' cy='18' r='3'/><path d='M18 9a9 9 0 0 1-9 9'/>"),
    "beak": icon("<path d='M10 2v7.5L4.5 19a2 2 0 0 0 1.8 3h11.4a2 2 0 0 0 1.8-3L14 9.5V2'/><line x1='8' y1='2' x2='16' y2='2'/><line x1='7' y1='16' x2='17' y2='16'/>"),
    "comp": icon("<circle cx='12' cy='12' r='10'/><polygon points='16.24 7.76 14.12 14.12 7.76 16.24 9.88 9.88 16.24 7.76'/>"),
    "bell": icon("<path d='M18 8A6 6 0 0 0 6 8c0 7-3 9-3 9h18s-3-2-3-9'/><path d='M13.73 21a2 2 0 0 1-3.46 0'/>"),
    "wifi": icon("<path d='M5 13a10 10 0 0 1 14 0'/><path d='M8.5 16.5a5 5 0 0 1 7 0'/><path d='M2 8.82a15 15 0 0 1 20 0'/><line x1='12' y1='20' x2='12.01' y2='20'/>", 14),
    "user": icon("<path d='M19 21v-2a4 4 0 0 0-4-4H9a4 4 0 0 0-4 4v2'/><circle cx='12' cy='7' r='4'/>", 14),
    "db": icon("<ellipse cx='12' cy='5' rx='9' ry='3'/><path d='M3 5v14a9 3 0 0 0 18 0V5'/><path d='M3 12a9 3 0 0 0 18 0'/>", 14),
    "shield": icon("<path d='M20 13c0 5-3.5 7.5-7.66 8.95a1 1 0 0 1-.67-.01C7.5 20.5 4 18 4 13V6a1 1 0 0 1 1-1c2 0 4.5-1.2 6.24-2.72a1.17 1.17 0 0 1 1.52 0C14.51 3.81 17 5 19 5a1 1 0 0 1 1 1z'/><path d='m9 12 2 2 4-4'/>", 14),
    "arrow": icon("<line x1='7' y1='17' x2='17' y2='7'/><polyline points='7 7 17 7 17 17'/>", 13),
}


def fmt_usd(n, sign=False, exact=False):
    if n is None: return "—"
    a = abs(n)
    if not exact and a >= 10_000:
        f = f"${a/1000:.1f}k"
    else:
        f = f"${a:,.0f}"
    if sign and n > 0: return "+" + f
    if n < 0: return "−" + f
    return f


def fmt_pct(n, d=2):
    return ("+" if n >= 0 else "") + f"{n:.{d}f}%"


def status_card(ic, label, value, sub, tone, badge):
    return (f"<div class='scard'><div class='scard-top'><div class='scard-lab'>{ic}{label}</div>"
            f"<span class='badge badge-{tone}'><span class='dot dot-{ {'live':'live','warn':'warn','down':'down','neutral':'stale'}[tone] }'></span>{badge}</span></div>"
            f"<div class='scard-val'>{value}</div><div class='scard-sub'>{sub}</div></div>")


def strip_cell(label, value_html):
    return f"<div class='cell'><div class='lab'>{label}</div><div class='val'>{value_html}</div></div>"


def period_row(label, actual, mean, p10, p90, has):
    if not has:
        st, var = "Awaiting", "neutral"
    elif actual >= p90: st, var = "Top decile", "positive"
    elif actual >= mean: st, var = "Above mean", "positive"
    elif actual >= p10: st, var = "In range", "warn"
    else: st, var = "Below p10", "negative"
    vc = "t2" if not has else ("up" if actual > 0 else "down" if actual < 0 else "t2")
    bmap = {"positive": "color:var(--pnl-up);border-color:var(--pnl-up-border)",
            "negative": "color:var(--pnl-down);border-color:var(--pnl-down-border)",
            "warn": "color:var(--accent);border-color:var(--accent-border)",
            "neutral": "color:var(--text-tertiary);border-color:var(--border-subtle)"}
    rng = p90 - p10
    ref = actual if has else mean
    pos = max(0.0, min(1.0, (ref - p10) / rng)) if rng > 0 else 0.5
    mpos = max(0.0, min(1.0, (mean - p10) / rng)) if rng > 0 else 0.5
    mcol = "var(--text-muted)" if not has else ("var(--pnl-up)" if actual > 0 else "var(--pnl-down)" if actual < 0 else "var(--text-muted)")
    vs = f"vs mean {fmt_usd(mean, True)}" if has else f"expected mean {fmt_usd(mean, True)}"
    return f"""<div class='prow'>
      <div style='display:flex;align-items:baseline;justify-content:space-between;margin-bottom:14px'>
        <span class='eyebrow' style='font-size:14px'>{label}</span>
        <span class='obadge' style='{bmap[var]}'>{st}</span></div>
      <div style='display:flex;align-items:baseline;gap:20px;flex-wrap:wrap'>
        <span class='big {vc}'>{fmt_usd(actual, True) if has else "—"}</span>
        <span class='mono t3' style='font-size:14px'>{vs}</span></div>
      <div class='prange'><div class='meanline' style='left:{mpos*100:.1f}%'></div>
        <div class='marker' style='left:{pos*100:.1f}%;background:{mcol};{"opacity:.5" if not has else ""}'></div></div>
      <div style='display:flex;justify-content:space-between;margin-top:8px' class='mono t3'>
        <span style='font-size:12px'>p10 {fmt_usd(p10, True)}</span><span style='font-size:12px'>p90 {fmt_usd(p90, True)}</span></div>
    </div>"""


def compact_stat(label, value, sub, tone):
    tc = {"up": "up", "down": "down", "accent": "acc", "neutral": "t1"}[tone]
    s = f"<div class='cs-sub'>{sub}</div>" if sub else ""
    return f"<div><div class='cs-lab'>{label}</div><div class='cs-val {tc}'>{value}</div>{s}</div>"


def nice_ticks(lo, hi):
    import math
    span = max(hi - lo, 1)
    raw = span / 4
    mag = 10 ** math.floor(math.log10(max(raw, 1)))
    step = max(1000, math.ceil(raw / mag) * mag)
    t0 = math.floor(lo / step) * step
    t1 = math.ceil(hi / step) * step
    ticks = []
    t = t0
    while t <= t1:
        ticks.append(t); t += step
    return t0, t1, ticks


def equity_svg(series, w=560, h=220):
    if len(series) < 2:
        return "<div class='mono t3' style='font-size:16px'>— waiting on first equity snapshot from live_check.py</div>", ""
    xs = [datetime.fromisoformat(p["ts"].replace("Z", "+00:00")).timestamp() for p in series]
    ys = [p["balance"] for p in series]
    delta = ys[-1] - ys[0]
    pcv = delta / ys[0] * 100 if ys[0] > 0 else 0
    col = "var(--pnl-up)" if delta >= 0 else "var(--pnl-down)"
    lo, hi, ticks = nice_ticks(min(ys), max(ys))
    L, B, T, R = 56, 22, 6, 6
    def X(x): return L + (x - xs[0]) / (xs[-1] - xs[0]) * (w - L - R)
    def Y(y): return T + (1 - (y - lo) / (hi - lo)) * (h - T - B)
    g = ""
    for t in ticks:
        g += f"<text x='{L-8}' y='{Y(t)+4:.1f}' font-size='12' fill='var(--text-tertiary)' text-anchor='end'>${t/1000:g}k</text>"
    for fr in (0, .33, .66, 1):
        tx = xs[0] + (xs[-1] - xs[0]) * fr
        lbl = datetime.fromtimestamp(tx, tz=timezone.utc).strftime("%m-%d %H:%M")
        anch = "start" if fr == 0 else ("end" if fr == 1 else "middle")
        g += f"<text x='{X(tx):.1f}' y='{h-4}' font-size='12' fill='var(--text-tertiary)' text-anchor='{anch}'>{lbl}</text>"
    g += f"<line x1='{L}' y1='{Y(ys[0]):.1f}' x2='{w-R}' y2='{Y(ys[0]):.1f}' stroke='var(--border-subtle)' stroke-dasharray='2 4'/>"
    pts = " ".join(f"{X(x):.1f},{Y(y):.1f}" for x, y in zip(xs, ys))
    g += f"<polyline points='{pts}' fill='none' stroke='{col}' stroke-width='1.5' stroke-linejoin='round'/>"
    for x, y in zip(xs, ys):
        d = datetime.fromtimestamp(x, tz=timezone.utc).strftime("%m-%d %H:%M")
        g += (f"<circle cx='{X(x):.1f}' cy='{Y(y):.1f}' r='8' fill='transparent'>"
              f"<title>{d} UTC — ${y:,.0f}</title></circle>")
    meta = (f"<span class='mono' style='color:{col}'>{'+' if delta >= 0 else ''}{pcv:.2f}%</span>"
            f"<span class='mono t3' style='margin-left:12px'>{'+' if delta >= 0 else '−'}${abs(delta):,.0f}</span>")
    return f"<svg viewBox='0 0 {w} {h}' width='100%' height='100%' preserveAspectRatio='none'>{g}</svg>", meta


def svl_svg(hist, w=560, h=220):
    rows = sorted([r for r in hist if r.get("friction_pct") is not None], key=lambda r: r["date"])
    if not rows:
        return "<div class='mono t3' style='font-size:16px'>— no sim-vs-live data yet</div>", "no data yet", "var(--text-tertiary)"
    vals = [r["friction_pct"] for r in rows]
    lo = min(0, min(vals)); hi = max(0, max(vals))
    pad = max(5, (hi - lo) * .1)
    y0 = (lo - pad) // 10 * 10; y1 = -((-(hi + pad)) // 10 * 10)
    L, B, T, R = 44, 22, 6, 6
    def X(i): return L + (i / max(len(rows) - 1, 1)) * (w - L - R)
    def Y(v): return T + (1 - (v - y0) / (y1 - y0)) * (h - T - B)
    g = ""
    tick_step = 25.0
    while (y1 - y0) / tick_step > 6:   # keep <=7 labels (recharts thins the same way)
        tick_step *= 2
    t = y0
    while t <= y1:
        g += f"<text x='{L-8}' y='{Y(t)+4:.1f}' font-size='12' fill='var(--text-tertiary)' text-anchor='end'>{t:g}%</text>"
        t += tick_step
    g += (f"<line x1='{L}' y1='{Y(0):.1f}' x2='{w-R}' y2='{Y(0):.1f}' stroke='var(--border-emphasis)' stroke-dasharray='2 4'/>"
          f"<text x='{w-R-4}' y='{Y(0)-6:.1f}' font-size='10' fill='var(--text-muted)' text-anchor='end'>sim = live</text>")
    step = max(1, len(rows) // 6)
    for i, r in enumerate(rows):
        if i % step == 0:
            g += f"<text x='{X(i):.1f}' y='{h-4}' font-size='12' fill='var(--text-tertiary)' text-anchor='middle'>{r['date'][5:]}</text>"
    pts = " ".join(f"{X(i):.1f},{Y(v):.1f}" for i, v in enumerate(vals))
    g += f"<polyline points='{pts}' fill='none' stroke='var(--accent)' stroke-width='1.5'/>"
    for i, v in enumerate(vals):
        c = "var(--accent)" if v > 25 else ("var(--pnl-up)" if v < -5 else "var(--text-secondary)")
        g += (f"<circle cx='{X(i):.1f}' cy='{Y(v):.1f}' r='2.5' fill='{c}'/>"
              f"<circle cx='{X(i):.1f}' cy='{Y(v):.1f}' r='9' fill='transparent'>"
              f"<title>{rows[i]['date']} — {'+' if v >= 0 else ''}{v:.0f}% (sim − live, apparent)</title></circle>")
    latest = vals[-1]
    m5 = sum(vals[-5:]) / 5 if len(vals) >= 5 else None
    interp = "sim optimistic" if latest > 5 else "live ahead" if latest < -5 else "tracking"
    mcol = ("var(--accent)" if latest > 25 else "var(--pnl-up)" if latest < -5 else "var(--text-secondary)")
    meta = f"latest {'+' if latest >= 0 else ''}{latest:.0f}% · 5d {('+' if m5 >= 0 else '') + f'{m5:.0f}%' if m5 is not None else '—'} · {interp}"
    return f"<svg viewBox='0 0 {w} {h}' width='100%' height='100%' preserveAspectRatio='none'>{g}</svg>", meta, mcol


def main():
    d = fetch("/api/today")
    try:
        alerts = (fetch("/api/alerts") or {}).get("alerts", [])
    except Exception:
        alerts = []
    acc = d.get("account") or {}
    proj = d.get("projection")
    now = datetime.now(MYT)
    gen_myt = now.strftime("%Y-%m-%d %H:%M MYT")

    PARENT = {41001, 41002, 41003, 41004, 41005, 41006}
    # Prefer REAL deals from the live account (all periods correct). Fall back to
    # the API's today+WTD deals if MT5 is unreachable (MTD/YTD then show "—").
    all_deals = query_fb_deals()
    nu = datetime.now(timezone.utc)
    mon = (nu - timedelta(days=nu.weekday())).replace(hour=0, minute=0, second=0, microsecond=0)
    bounds = {
        "today": nu.replace(hour=0, minute=0, second=0, microsecond=0).isoformat(),
        "wtd": mon.isoformat(),
        "mtd": nu.replace(day=1, hour=0, minute=0, second=0, microsecond=0).isoformat(),
        "ytd": datetime(nu.year, 1, 1, tzinfo=timezone.utc).isoformat(),
        "last7": (nu - timedelta(days=7)).isoformat(),
        "last30": (nu - timedelta(days=30)).isoformat(),
    }
    mt5_ok = all_deals is not None
    if not mt5_ok:
        # Fallback: API deals only cover today + WTD.
        api_today = [x for x in (d.get("today_deals") or []) if x["magic"] in PARENT]
        api_wtd = [x for x in (d.get("wtd_deals") or []) if x["magic"] in PARENT]
        all_deals = [{"ts": x.get("ts") or bounds["wtd"], "magic": x["magic"],
                      "profit": x["profit"], "side": x.get("side", "")} for x in api_wtd]

    def bucket(since):
        return [x for x in all_deals if x["ts"] >= since]
    today_bucket = bucket(bounds["today"])
    wtd_bucket = bucket(bounds["wtd"])
    today_np = sum(x["profit"] for x in today_bucket)
    wtd_np = sum(x["profit"] for x in wtd_bucket)
    today_deals, wtd_deals = today_bucket, wtd_bucket  # for projection hasData checks
    balance, equity = acc.get("balance", 0), acc.get("equity", 0)
    unreal = acc.get("unrealized", 0)
    day_pct = today_np / (balance - today_np) * 100 if balance > 0 else 0
    wtd_pct = wtd_np / (balance - wtd_np) * 100 if balance > 0 else 0

    # week start balance (last snapshot before Monday 00:00 UTC)
    series = d.get("equity_series") or []
    nu = datetime.now(timezone.utc)
    mon = (nu - timedelta(days=(nu.weekday()))).replace(hour=0, minute=0, second=0, microsecond=0)
    week_start = None
    for p in reversed(series):
        if datetime.fromisoformat(p["ts"].replace("Z", "+00:00")) < mon:
            week_start = p["balance"]; break
    if week_start is None:
        week_start = balance - wtd_np

    peak = d.get("peak_balance") or None
    fr = d.get("friction")

    # hero strip cells
    dd_html = "—"
    if peak and peak.get("balance") and balance:
        ddp = (balance - peak["balance"]) / peak["balance"] * 100
        ddc = "var(--pnl-down)" if ddp <= -10 else ("var(--accent)" if ddp <= -5 else "var(--text-primary)")
        dddate = datetime.fromisoformat(peak["ts"].replace("Z", "+00:00")).strftime("%d %b") if peak.get("ts") else ""
        dd_html = (f"<div style='display:flex;flex-direction:column;gap:2px;line-height:1.2'>"
                   f"<span style='font-size:18px;color:{ddc}'>{ddp:.1f}%</span>"
                   f"<span class='sub2 mono'>peak {fmt_usd(peak['balance'], exact=True)} · {dddate}</span></div>")
    fr_html = "—"
    if fr:
        ap = fr["friction_pct"]
        apc = "var(--text-primary)" if abs(ap) <= 8 else ("var(--accent)" if abs(ap) <= 20 else "var(--pnl-down)")
        sl = fr.get("slippage_pct")
        if sl is not None:
            slc = "var(--text-tertiary)" if abs(sl) <= 8 else ("var(--accent)" if sl <= 10 else "var(--pnl-down)")
            sl_html = f"<span style='color:{slc}'>{'+' if sl >= 0 else ''}{sl:.1f}%</span>"
        else:
            sl_html = "—"
        fr_html = (f"<div style='display:flex;flex-direction:column;gap:2px;font-size:15px;line-height:1.2'>"
                   f"<span><span class='t3' style='font-size:10px;text-transform:uppercase;letter-spacing:0.08em;margin-right:6px'>App</span>"
                   f"<span style='color:{apc}'>{'+' if ap >= 0 else ''}{ap:.1f}%</span></span>"
                   f"<span class='t3' style='font-size:14px'><span style='font-size:10px;text-transform:uppercase;letter-spacing:0.08em;margin-right:6px'>Slip</span>{sl_html}</span></div>")
    wtd_html = (f"<div style='display:flex;flex-direction:column;gap:2px;line-height:1.2'>"
                f"<span class='{'up' if wtd_np > 0 else 'down' if wtd_np < 0 else 't2'}'>{fmt_usd(wtd_np, True, exact=True)}</span>"
                f"<span class='sub2 mono'>{fmt_pct(wtd_pct)}</span></div>")
    strip = "".join([
        strip_cell("Week start", fmt_usd(week_start, exact=True)),
        strip_cell("Balance", fmt_usd(balance, exact=True)),
        strip_cell("Open", str(acc.get("open_positions", "—"))),
        strip_cell("WTD P&amp;L", wtd_html),
        strip_cell("DD from peak", dd_html),
        strip_cell("Friction", fr_html),
    ])

    ts_str = (acc.get("ts") or "")[:16].replace("T", " ")   # topbar "as of" label
    open_alerts = [a for a in alerts if not a.get("ack_at")]
    if not open_alerts:
        alerts_meta = "<span class='up mono' style='display:inline-flex;align-items:center;gap:6px'><span class='dot dot-live'></span>All systems clear</span>"
        alerts_html = ("<div class='clearbox'><span class='dot dot-live' style='width:8px;height:8px'></span>"
                       "<div><div style='font-size:15px;font-weight:500;color:var(--pnl-up)'>All systems clear</div>"
                       "<div style='font-size:13px;color:var(--text-tertiary);margin-top:2px'>No active triggers from the ingest worker.</div></div></div>")
    else:
        alerts_meta = f"<span class='down mono'>{len(open_alerts)} active</span>"
        items = ""
        glyph = {"info": "[I]", "warn": "[W]", "critical": "[!]"}
        gcol = {"info": "acc", "warn": "acc", "critical": "down"}
        for a in open_alerts:
            t = datetime.fromisoformat(a["ts"].replace("Z", "+00:00")).strftime("%b %d, %H:%M")
            items += (f"<li><div style='display:flex;flex-wrap:wrap;align-items:baseline;gap:4px 16px'>"
                      f"<span class='t3' style='font-size:14px'>{t}</span>"
                      f"<span class='{gcol.get(a['severity'], 'acc')}' style='font-weight:500'>{glyph.get(a['severity'], '[W]')}</span>"
                      f"<span class='t2'>{a['kind']}</span></div>"
                      f"<div style='margin-top:6px;white-space:pre-wrap;word-break:break-word'>{a['message']}</div></li>")
        alerts_html = f"<ul class='alertlist'>{items}</ul>"

    # news radar (ForexFactory feed via fb_news_advisor; degrade gracefully offline)
    try:
        from fb_news_advisor import get_radar
        nowu = datetime.now(timezone.utc)
        radar = get_radar(hours_back=3, hours_ahead=72, now=nowu)
        today_evs = [e for e in radar if e["ts_utc"].date() == nowu.date()]
        if today_evs:
            news_meta = (f"<span class='mono' style='color:var(--accent)'>HIGH-IMPACT DAY · "
                         f"{len(today_evs)} events today</span>")
        else:
            news_meta = "<span class='mono t3'>next 72h · no USD movers today</span>"
        if radar:
            rows = ""
            for e in radar[:10]:
                past = e["mins"] < 0
                imp = e["impact"][:1].upper()
                badge = ("<span class='badge badge-down'>HIGH</span>" if imp == "H"
                         else "<span class='badge badge-warn'>MED</span>")
                fc = f"f={e['forecast'] or '—'} · p={e['previous'] or '—'}"
                rows += (f"<li style='{'opacity:.45;' if past else ''}display:flex;flex-wrap:wrap;"
                         f"align-items:baseline;gap:4px 14px;padding:7px 0;"
                         f"border-bottom:1px solid var(--border-subtle)'>"
                         f"<span class='mono t3' style='font-size:13px;min-width:150px'>"
                         f"{e['ts_utc']:%a %m-%d %H:%M} UTC · {e['ts_utc'].astimezone(MYT):%H:%M} MYT</span>"
                         f"{badge}<span class='t1' style='font-size:14px'>{e['title']}</span>"
                         f"<span class='mono t3' style='font-size:12px'>{fc}</span>"
                         f"<span class='mono {'t3' if past else 'acc'}' style='font-size:12px;"
                         f"margin-left:auto'>{e['when']}</span></li>")
            news_html = f"<ul style='list-style:none;margin:0;padding:0'>{rows}</ul>"
        else:
            news_html = "<p class='mono t3' style='font-size:14px'>— no gold-relevant USD events in the next 72h</p>"
    except Exception as ex:
        news_meta = "<span class='mono t3'>feed unavailable</span>"
        news_html = f"<p class='mono t3' style='font-size:13px'>— ForexFactory feed failed at generation ({ex})</p>"

    # projection section
    if proj:
        scl = balance / proj["baseline_balance"] if proj["baseline_balance"] else 1
        dm, dp10, dp90 = proj["daily_mean_np"] * scl, proj["weekly_p10_np"] * scl / 5, proj["weekly_p90_np"] * scl / 5
        wm, wp10, wp90 = proj["weekly_mean_np"] * scl, proj["weekly_p10_np"] * scl, proj["weekly_p90_np"] * scl
        trip = proj["single_week_red_trigger"] * scl
        anchor_lo, anchor_hi = wm * .40, wm * .65
        green_pct = green_n = red_weeks = None
        try:
            full = json.loads(proj.get("full_json") or "{}")
            wl = full.get("weekly_live") or {}
            if isinstance(wl.get("view_c_planning_range_low"), (int, float)): anchor_lo = wl["view_c_planning_range_low"] * scl
            if isinstance(wl.get("view_c_planning_range_high"), (int, float)): anchor_hi = wl["view_c_planning_range_high"] * scl
            if isinstance(wl.get("green_week_prob"), (int, float)): green_pct = wl["green_week_prob"] * 100
            if isinstance(wl.get("n_sample_weeks"), (int, float)): green_n = wl["n_sample_weeks"]
            tol = full.get("tolerance") or {}
            if isinstance(tol.get("consecutive_red_weeks"), (int, float)): red_weeks = tol["consecutive_red_weeks"]
        except Exception:
            pass
        sclf = week_start / proj["baseline_balance"] if proj["baseline_balance"] else 1
        wmF, wp10F, wp90F = proj["weekly_mean_np"] * sclf, proj["weekly_p10_np"] * sclf, proj["weekly_p90_np"] * sclf
        tgt_mean, tgt_floor, tgt_stretch = week_start + wmF, week_start + wp10F, week_start + wp90F
        trip_breach = wtd_np <= trip and len(wtd_deals) > 0
        tripbox = ""
        if trip_breach:
            tripbox = (f"<div class='tripbox'><div class='mono down' style='font-size:14px;text-transform:uppercase;letter-spacing:0.12em'>"
                       f"Weekly investigation trigger breached</div>"
                       f"<div class='mono t2' style='font-size:16px;margin-top:6px'>WTD {fmt_usd(wtd_np, True)} ≤ trigger {fmt_usd(trip, True)}</div></div>")
        plan = "".join([
            compact_stat("Week start", fmt_usd(week_start), "Mon open", "neutral"),
            compact_stat("Mean balance", fmt_usd(tgt_mean), f"{fmt_pct(wmF/week_start*100 if week_start else 0, 1)} · target", "up"),
            compact_stat("Floor", fmt_usd(wp10, True), "p10 NP", "accent"),
            compact_stat("Floor balance", fmt_usd(tgt_floor), f"{fmt_pct(wp10F/week_start*100 if week_start else 0, 1)} · p10", "accent"),
            compact_stat("Stretch", fmt_usd(wp90, True), "p90 NP", "up"),
            compact_stat("Stretch balance", fmt_usd(tgt_stretch), f"{fmt_pct(wp90F/week_start*100 if week_start else 0, 1)} · p90", "up"),
            compact_stat("Green-week", f"{round(green_pct)}%" if green_pct is not None else "—",
                         f"{round(green_pct/100*green_n)}/{round(green_n)}" if green_pct is not None and green_n else None, "up"),
            compact_stat("Red trigger", f"{red_weeks:g}w" if red_weeks is not None else "2w", "re-WFO", "accent"),
        ])
        projection_html = f"""
        <div>
          <div class='eyebrow-mut' style='letter-spacing:0.14em;margin-bottom:16px'>How we're tracking</div>
          <div class='hotcold' style='gap:28px 32px'>
            {period_row("Today", today_np, dm, dp10, dp90, len(today_deals) > 0)}
            {period_row("Week-to-date", wtd_np, wm, wp10, wp90, len(wtd_deals) > 0)}
          </div>{tripbox}
        </div>
        <div style='margin-top:40px'>
          <div class='eyebrow-mut' style='letter-spacing:0.14em;margin-bottom:16px'>This week plan</div>
          <div style='display:flex;align-items:baseline;gap:20px;flex-wrap:wrap;margin-bottom:20px'>
            <span class='mono up' style='font-size:36px;line-height:1'>{fmt_usd(wm, True)}</span>
            <span class='mono t3' style='font-size:14px'>target mean · {fmt_pct(wm/balance*100 if balance else 0, 1)} on ${balance/1000:.0f}k</span>
          </div>
          <div class='plangrid'>{plan}</div>
          <div class='anchor'>
            <div class='mono t3' style='font-size:12px;text-transform:uppercase;letter-spacing:0.1em;margin-bottom:4px'>Plan anchor</div>
            <div class='mono t2' style='font-size:14px'>aim <span class='up'>{fmt_usd(anchor_lo, True)}–{fmt_usd(anchor_hi, True)}</span> · pause at <span class='down'>{fmt_usd(trip, True)}</span></div>
          </div>
        </div>"""
        proj_meta = f"decay {proj['decay_factor']:.2f} · slope {fmt_pct(proj['avg_oos_slope_pct'], 1)}"
        subtitle = "FB_v1 · fractal breakout (M15)"
        try:
            full = json.loads(proj.get("full_json") or "{}")
            ea = (full.get("ea") or "").replace(".mq5", "").replace("_", " ")
            ver = (full.get("ea_version") or "").split("(")[0].strip().rstrip(",")
            if ea and ver: subtitle = f"{ea} · {ver}"
            elif ea: subtitle = f"{ea} · 6 streams (fractal breakout)"
        except Exception:
            pass
    else:
        projection_html = "<p class='mono t3' style='font-size:16px'>— no projection saved</p>"
        proj_meta = ""
        subtitle = "FB_v1 · fractal breakout (M15)"

    eq_svg, eq_meta = equity_svg(series)
    sv, svl_meta, svl_color = svl_svg(d.get("friction_history") or [])

    payload = {
        "account": acc, "projection": proj,
        "alldeals": all_deals, "bounds": bounds, "mt5_ok": mt5_ok,
    }

    # safe_substitute: the embedded JS uses `${...}` template literals which are
    # not our placeholders — they must survive substitution untouched.
    html = PAGE.safe_substitute(
        subtitle=subtitle, data_time=ts_str,
        equity=fmt_usd(equity, exact=True) if equity else "—",
        today_np=fmt_usd(today_np, True, exact=True), today_pct=fmt_pct(day_pct),
        today_cls="up" if today_np > 0 else "down" if today_np < 0 else "t2",
        unrl_html=(f"<span class='hero-unr'>{fmt_usd(unreal, True, exact=True)} unrealized</span>" if unreal else ""),
        strip_cells=strip, gen_myt=gen_myt,
        alerts_meta=alerts_meta, alerts_html=alerts_html,
        news_meta=news_meta, news_html=news_html,
        projection_html=projection_html, proj_meta=proj_meta,
        equity_svg=eq_svg, eq_meta=eq_meta, svl_svg=sv, svl_meta=svl_meta, svl_color=svl_color,
        data_json=json.dumps(payload).replace("</", "<\\/"),
        ic_dash=IC["dash"], ic_act=IC["act"], ic_git=IC["git"], ic_beak=IC["beak"],
        ic_comp=IC["comp"], ic_bell=IC["bell"],
    )
    OUT.write_text(html, encoding="utf-8")
    print(f"wrote {OUT}  (balance ${balance:,.2f}, equity ${equity:,.2f}, snapshot {gen_myt})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
