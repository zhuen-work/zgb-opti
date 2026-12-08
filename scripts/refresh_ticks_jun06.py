"""Pull June 2026 XAUUSD ticks into the sim cache for the jun06 WFO (W4 OOS spans June).
Direct copy_ticks_range via init_account('sim') — same approach as refresh_ticks_may30.py.
"""
import sys
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from zgb_sim.mt5_accounts import init_account
from zgb_sim.tick_loader import kill_mt5_terminal, _ticks_cache_path
import MetaTrader5 as mt5

p = _ticks_cache_path("XAUUSD", 2026, 6)
print(f"target cache: {p}")

spec = init_account("sim")
print(f"connected: login={spec.login} symbol={spec.symbol}")
mt5.symbol_select("XAUUSD", True)

start = datetime(2026, 6, 1, tzinfo=timezone.utc)
end   = datetime(2026, 7, 1, tzinfo=timezone.utc)  # exclusive; returns jun01..latest available
arr = mt5.copy_ticks_range("XAUUSD", start, end, mt5.COPY_TICKS_ALL)
if arr is None or len(arr) == 0:
    kill_mt5_terminal()
    raise SystemExit(f"No ticks returned: {mt5.last_error()}")

df = pd.DataFrame(arr)
df["ts"] = pd.to_datetime(df["time_msc"], unit="ms", utc=True)
df = df[["ts", "bid", "ask"]].copy()
df["bid"] = df["bid"].astype(np.float64)
df["ask"] = df["ask"].astype(np.float64)
df = df.reset_index(drop=True)

df.to_parquet(p, index=False)
print(f"rows: {len(df):,}")
print(f"min ts: {df['ts'].min()}")
print(f"max ts: {df['ts'].max()}")
print(f"wrote: {p}  ({p.stat().st_size/1024/1024:.1f} MB)")
kill_mt5_terminal()
print("done")
