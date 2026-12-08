"""Refresh NAS100.r ticks for May (full) + June 2026 — the cache ends early May,
but the jun06 WFO windows need data through jun06. Same direct copy_ticks_range
approach as refresh_ticks_may30/jun06."""
import sys
from datetime import datetime, timezone
from pathlib import Path
import numpy as np, pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from zgb_sim.mt5_accounts import init_account
from zgb_sim.tick_loader import kill_mt5_terminal, _ticks_cache_path
import MetaTrader5 as mt5

SYM = "NAS100.r"
spec = init_account("sim")
print(f"connected: login={spec.login}")
mt5.symbol_select(SYM, True)

for yr, mo, nxt in [(2026, 5, (2026, 6)), (2026, 6, (2026, 7))]:
    p = _ticks_cache_path(SYM, yr, mo)
    start = datetime(yr, mo, 1, tzinfo=timezone.utc)
    end = datetime(nxt[0], nxt[1], 1, tzinfo=timezone.utc)
    arr = mt5.copy_ticks_range(SYM, start, end, mt5.COPY_TICKS_ALL)
    if arr is None or len(arr) == 0:
        print(f"  {yr}-{mo:02d}: NO ticks ({mt5.last_error()})"); continue
    df = pd.DataFrame(arr)
    df["ts"] = pd.to_datetime(df["time_msc"], unit="ms", utc=True)
    df = df[["ts", "bid", "ask"]].copy()
    df["bid"] = df["bid"].astype(np.float64); df["ask"] = df["ask"].astype(np.float64)
    df.reset_index(drop=True).to_parquet(p, index=False)
    print(f"  {yr}-{mo:02d}: {len(df):,} rows  {df.ts.min()} -> {df.ts.max()}  -> {p.name}")

kill_mt5_terminal()
print("done")
