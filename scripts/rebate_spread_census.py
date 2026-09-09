"""REB_v1 R1 — live spread census on XAUUSD (Payment account 18912087).

Read-only: attaches to the RUNNING terminal (never kills it), samples
bid/ask every 0.5 s for --hours (default 30), appends to
output/fresh_research/rebate/spread_census.csv, prints an hourly digest.
Purpose: verify whether the August evening discount window (server
19:00-23:00, spread 3-18 pt) still exists in the current regime.

Run detached:  pythonw scripts/rebate_spread_census.py
"""
from __future__ import annotations

import argparse
import csv
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "output" / "fresh_research" / "rebate"
OUT.mkdir(parents=True, exist_ok=True)
CSV = OUT / "spread_census.csv"
LOG = OUT / "census_log.txt"


def log(msg: str) -> None:
    with open(LOG, "a", encoding="utf-8") as f:
        f.write(f"{datetime.now(timezone.utc).isoformat()} {msg}\n")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--hours", type=float, default=30.0)
    ap.add_argument("--symbol", default="XAUUSD")
    a = ap.parse_args()

    import MetaTrader5 as mt5
    if not mt5.initialize():                      # attach only
        log(f"attach FAILED {mt5.last_error()}"); return
    ai = mt5.account_info()
    log(f"census start account={ai.login} symbol={a.symbol} hours={a.hours}")
    mt5.symbol_select(a.symbol, True)

    new = not CSV.exists()
    f = open(CSV, "a", newline="", encoding="utf-8")
    w = csv.writer(f)
    if new:
        w.writerow(["utc_time", "server_msc", "bid", "ask", "spread_pts"])
    t_end = time.time() + a.hours * 3600
    n = 0
    last_msc = 0
    last_flush = time.time()
    while time.time() < t_end:
        try:
            tk = mt5.symbol_info_tick(a.symbol)
            if tk and tk.ask > 0 and tk.time_msc != last_msc:
                last_msc = tk.time_msc
                w.writerow([datetime.now(timezone.utc).isoformat(timespec="seconds"),
                            tk.time_msc, tk.bid, tk.ask,
                            round((tk.ask - tk.bid) / 0.01, 1)])
                n += 1
            if time.time() - last_flush > 30:
                f.flush(); last_flush = time.time()
        except Exception as e:                     # terminal restart etc.
            log(f"sample error: {e}; reattaching in 30s")
            time.sleep(30)
            mt5.initialize()
        time.sleep(0.5)
    f.close()
    log(f"census done rows={n}")
    mt5.shutdown()                                 # detach; GUI stays


if __name__ == "__main__":
    main()
