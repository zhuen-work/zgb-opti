# Per-asset win-rate monitor for TODAY (MYT). Reads logs/prev-candle-log.jsonl, groups by asset, and flags any
# asset whose BASE-ENTRY win-rate is abnormally low with enough sample. Prints a compact one-liner for the TG.
# Usage: python tools/asset-winrate-today.py   (env: MIN_N=4 threshold sample, BAD_WR=40 flag below this %)
import json, datetime, os, sys, re
try: sys.stdout.reconfigure(encoding='utf-8')  # TG handles utf-8; avoid cp1252 console crash on emoji/·
except Exception: pass
MIN_N = int(os.environ.get('MIN_N', 4))      # need >= this many base entries to judge an asset
BAD_WR = float(os.environ.get('BAD_WR', 40)) # flag assets with base-entry winrate <= this %
# Only report assets CURRENTLY in the live ASSETS map — so removed assets (OpenAI, GER, etc.) drop off automatically.
CURRENT = None
try:
    _src = open('src/autotrader.js', encoding='utf-8').read()
    _m = re.search(r"const ASSETS = \{([^}]*)\}", _src)
    if _m: CURRENT = set(re.findall(r":'([^']+)'", _m.group(1)))
except Exception: pass
def t(s): return datetime.datetime.fromisoformat(s.replace('Z', '+00:00'))
now = datetime.datetime.now(datetime.timezone.utc)
myt_mid = (now + datetime.timedelta(hours=8)).replace(hour=0, minute=0, second=0, microsecond=0)
today_start = myt_mid - datetime.timedelta(hours=8)
agg = {}  # asset -> [wins, n]  (base entries only)
allagg = {}  # asset -> [wins, n] (all trades incl recovery)
try:
    for ln in open('logs/prev-candle-log.jsonl', encoding='utf-8'):
        ln = ln.strip()
        if not ln: continue
        try: d = json.loads(ln)
        except: continue
        ts = d.get('ts', '')
        if not ts: continue
        if t(ts) < today_start: continue
        a = d.get('asset', '?'); res = d.get('result', '')
        if CURRENT is not None and a not in CURRENT: continue  # skip assets no longer in the live set
        win = 1 if res == 'WIN' else 0
        allagg.setdefault(a, [0, 0]); allagg[a][0] += win; allagg[a][1] += 1
        if d.get('entry'):  # base entry (streak 0)
            agg.setdefault(a, [0, 0]); agg[a][0] += win; agg[a][1] += 1
except FileNotFoundError:
    print("no trade log"); raise SystemExit(0)
# flag weak assets by base-entry winrate
weak = []
for a, (w, n) in sorted(agg.items(), key=lambda kv: (kv[1][0]/kv[1][1] if kv[1][1] else 1)):
    if n >= MIN_N:
        wr = 100*w/n
        if wr <= BAD_WR: weak.append(f"{a} {w}/{n} ({wr:.0f}%)")
if weak:
    print("⚠️ weak today (base WR): " + " · ".join(weak))
else:
    # show all assets' base WR compactly when nothing flagged, so user still sees the picture
    line = " · ".join(f"{a} {w}/{n}" for a, (w, n) in sorted(agg.items(), key=lambda kv: -kv[1][1]) if n >= MIN_N)
    print("assets nominal" + (f" · {line}" if line else ""))
