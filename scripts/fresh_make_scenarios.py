"""Generate the execution-lab scenario file (deterministic, reproducible).

Times are MT5 SERVER clock. Offsets in points (0.01). Windows:
  W1 2026-02-20..23 (weekend hold, small gap)   W2 2026-03-06..09 (DST flip + 556pt up-gap)
  W3 2026-05-28..29 (open-spread, fast cascade) W4 2026-06-16..17(+18) (baseline)
Run: python scripts/fresh_make_scenarios.py
"""
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "output" / "fresh_research" / "execution_lab"
OUT.mkdir(parents=True, exist_ok=True)

HDR = "id;case;action;trigger;offset_pts;volume;sl_pts;tp_pts;trail_pts;be_pts;close_time;note"
R = [
 # id case action              trigger                 off   vol    sl   tp  trail be  close                  note
 ("E01","01","market_buy",  "2026.06.16 10:00:00",   0, 0.10, 300, 300, 0, 0, "2026.06.16 20:00:00","baseline market buy"),
 ("E02","02","market_sell", "2026.06.16 10:00:30",   0, 0.10, 300, 300, 0, 0, "2026.06.16 20:00:00","baseline market sell"),
 ("E03","03","buy_stop",    "2026.06.16 10:05:00", 150, 0.10, 250, 250, 0, 0, "2026.06.16 20:00:00","pending stop above"),
 ("E04","04","sell_stop",   "2026.06.16 10:05:30", 150, 0.10, 250, 250, 0, 0, "2026.06.16 20:00:00","pending stop below"),
 ("E05","05","buy_limit",   "2026.06.16 10:06:00", 150, 0.10, 250, 250, 0, 0, "2026.06.16 20:00:00","pending limit below"),
 ("E06","06","sell_limit",  "2026.06.16 10:06:30", 150, 0.10, 250, 250, 0, 0, "2026.06.16 20:00:00","pending limit above"),
 ("E07","07","market_buy",  "2026.06.16 12:00:00",   0, 0.10, 200,   0, 0, 0, "2026.06.16 20:00:00","SL only"),
 ("E08","08","market_buy",  "2026.06.16 12:01:00",   0, 0.10,   0, 150, 0, 0, "2026.06.16 20:00:00","TP only"),
 ("E09","09","market_buy",  "2026.06.16 12:02:00",   0, 0.10,  60,  60, 0, 0, "2026.06.16 20:00:00","tight bracket both sides"),
 ("E10","14","market_buy",  "2026.06.16 14:00:00",   0, 0.10, 300, 300, 0, 0, "2026.06.16 20:00:00","simultaneous #1"),
 ("E11","14","market_buy",  "2026.06.16 14:00:00",   0, 0.10, 300, 300, 0, 0, "2026.06.16 20:00:00","simultaneous #2"),
 ("E12","14","market_buy",  "2026.06.16 14:00:00",   0, 0.10, 300, 300, 0, 0, "2026.06.16 20:00:00","simultaneous #3"),
 ("E13","15","buy_limit",   "2026.06.16 10:07:00", 133.7, 0.10, 250, 250, 0, 0, "2026.06.16 20:00:00","sub-tick price rounding"),
 ("E14","16","market_buy",  "2026.06.16 10:08:00",   0, 0.014,300, 300, 0, 0, "2026.06.16 20:00:00","invalid lot step; scripted floor-retry"),
 ("E15","20","market_buy",  "2026.06.16 15:30:01",   0, 0.10,  60,  60, 0, 0, "2026.06.16 16:30:00","news-minute fast resolve"),
 ("E16","12","market_buy",  "2026.06.17 08:00:00",   0, 0.10, 300,   0, 150, 0,"2026.06.17 20:00:00","trailing 150pt step10"),
 ("E17","13","market_buy",  "2026.06.17 08:01:00",   0, 0.10, 300,   0, 0, 200,"2026.06.17 20:00:00","break-even at +200"),
 ("E18","17","buy_stop",    "2026.06.17 22:30:00",  50, 0.10, 200, 200, 0, 0, "2026.06.17 23:50:00","pre-close thin session"),
 ("E19","18","market_buy",  "2026.06.17 23:30:00",   0, 0.10,   0,   0, 0, 0, "2026.06.18 02:30:00","rollover hold; swap measure"),
 ("E20","11","market_buy",  "2026.05.28 01:00:02",   0, 0.10, 300, 300, 0, 0, "2026.05.28 12:00:00","session-open spread entry"),
 ("E21","11","buy_stop",    "2026.05.28 01:00:03", 100, 0.10, 300, 300, 0, 0, "2026.05.28 12:00:00","pending across open spread"),
 ("E22","10","market_buy",  "2026.05.29 08:50:00",   0, 0.10, 150, 600, 0, 0, "2026.05.29 12:00:00","fast-cascade SL (documented day)"),
 ("E23","10","market_sell", "2026.05.29 08:53:00",   0, 0.10, 250, 400, 0, 0, "2026.05.29 12:00:00","short SL on ask-side spike"),
 ("E24","19","market_buy",  "2026.02.20 20:00:00",   0, 0.10,4000,4000, 0, 0, "2026.02.23 02:00:00","weekend hold small gap +3day swap"),
 ("E25","19","market_sell", "2026.03.06 22:00:00",   0, 0.10,1800,5000, 0, 0, "2026.03.09 02:00:00","weekend gap through short SL (Mon open +2070pt vs fill)"),
 ("E26","12","market_buy",  "2026.03.06 08:00:00",   0, 0.10, 400,   0, 200, 0,"2026.03.09 02:00:00","trailing across weekend + DST flip"),
]
lines = [HDR] + [";".join(str(x) for x in r) for r in R]
(OUT / "scenarios.csv").write_text("\n".join(lines) + "\n")
print(f"wrote {OUT/'scenarios.csv'} ({len(R)} experiments)")
