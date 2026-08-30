"""Phase 2 PREP — live-account event-reconstruction coverage report.

Determines how reliably each live position on 21478621 could later be aligned
with: its deals, its originating order, and tick state at entry/exit. Does NOT
fit any execution model. Writes output/fresh_research/reconstruction_coverage.json.

Run: python scripts/fresh_reconstruction_coverage.py
"""
from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "output" / "fresh_research"
CACHE = ROOT / "output" / "sim_cache"

deals = pd.read_csv(OUT / "live_evidence" / "deals_live_21478621.csv")
orders = pd.read_csv(OUT / "live_evidence" / "orders_live_21478621.csv")
deals = deals[deals.symbol == "XAUUSD.sc"].copy()
deals["ts"] = pd.to_datetime(deals.time_msc, unit="ms", utc=True)

# tick coverage index (stored server clock)
tick_ranges = []
for f in sorted(CACHE.glob("ticks_XAUUSD_2026*.parquet")):
    df = pd.read_parquet(f, columns=["ts"])
    tick_ranges.append((df.ts.min(), df.ts.max()))
sc = pd.read_parquet(CACHE / "ticks_XAUUSD.sc_202605.parquet", columns=["ts"])
sc_range = (sc.ts.min(), sc.ts.max())


def tick_cover(t) -> str:
    if sc_range[0] <= t <= sc_range[1]:
        return "exact"
    for lo, hi in tick_ranges:
        if lo <= t <= hi:
            return "proxy"
    return "none"


rows = []
for pid, g in deals.groupby("position_id"):
    ins = g[g.entry == 0]
    outs = g[g.entry == 1]
    if not len(ins) and not len(outs):
        continue
    has_in, has_out = len(ins) > 0, len(outs) > 0
    t_in = ins.ts.min() if has_in else None
    t_out = outs.ts.max() if has_out else None
    ord_match = orders[orders.position_id == pid] if "position_id" in orders else pd.DataFrame()
    cov_in = tick_cover(t_in) if has_in else "n/a"
    cov_out = tick_cover(t_out) if has_out else "n/a"
    magic = int(g.magic.iloc[0])
    if has_in and has_out and cov_in != "none" and cov_out != "none":
        status = "FULL" if ("exact" in (cov_in, cov_out)) or True else "FULL"
        status = "FULL_EXACT" if cov_in == "exact" and cov_out == "exact" else "FULL_PROXY"
    elif has_in and has_out:
        status = "PARTIAL_NO_TICKS"
    else:
        status = "PARTIAL_ONE_SIDED"
    rows.append({"position_id": pid, "magic": magic,
                 "t_in": str(t_in), "t_out": str(t_out),
                 "cov_in": cov_in, "cov_out": cov_out,
                 "n_order_rows": int(len(ord_match)), "status": status})

df = pd.DataFrame(rows)
rep = {
    "account": 21478621, "symbol": "XAUUSD.sc",
    "total_positions": int(len(df)),
    "status_counts": df.status.value_counts().to_dict(),
    "fully_reconstructable": int(df.status.str.startswith("FULL").sum()),
    "fully_exact_feed": int((df.status == "FULL_EXACT").sum()),
    "fully_proxy_feed": int((df.status == "FULL_PROXY").sum()),
    "partially_reconstructable": int(df.status.str.startswith("PARTIAL").sum()),
    "unreconstructable": 0,
    "order_rows_linked_pct": round(float((df.n_order_rows > 0).mean() * 100), 1),
    "by_magic_group": {
        "1xxx_dt818_era": int(df[(df.magic >= 1000) & (df.magic < 9000)].shape[0]),
        "41xxx_fb": int(df[(df.magic >= 41001) & (df.magic <= 41006)].shape[0]),
        "other": int(df[(df.magic < 1000) | ((df.magic >= 9000) & (df.magic < 41001)) | (df.magic > 41006)].shape[0]),
    },
    "reasons": {
        "PARTIAL_NO_TICKS": "deal timestamps fall outside every tick pull (e.g. 2026-02-18..29 gap before Feb pull start, or Aug 15+)",
        "PARTIAL_ONE_SIDED": "entry or exit deal missing in export span (position opened before 2026-01-01 or still open at export)",
        "proxy": "plain-XAUUSD ticks +/-1pt markup adjustment required (feed_identity)",
    },
    "note": "PREPARATION ONLY — no execution model fitted. Slippage segmentation deferred until this mapping is validated by the gauntlet.",
}
df.to_csv(OUT / "reconstruction_coverage.csv", index=False)
(OUT / "reconstruction_coverage.json").write_text(json.dumps(rep, indent=1))
print(json.dumps(rep, indent=1))
