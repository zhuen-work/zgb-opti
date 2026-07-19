"""TSMOM-H4 ranking WFO for the TS leg of ORB_TS.

Splits the lookback grid into TWO N-families (fast vs slow) and picks the top-2
configs in EACH family by walk-forward OOS robustness -> 4 TS streams:
  TS_S1 = fast rank1, TS_S2 = fast rank2, TS_S3 = slow rank1, TS_S4 = slow rank2.

Each config is scored by running the continuous TSMOM engine over (IS_start ->
OOS_end) for each window and stitching the OOS-window deals onto one $10k base
-> aggregate OOS NP, maxDD%, PF, prof_count (windows positive), decay slope.
Ranking is at a fixed neutral risk (sizing is ~proportional, so order is
risk-invariant); deployment risk (0.75%/stream) is set later in the setfile.

Output: output/wfo_tsmom_h4/oos_rank.csv  (+ printed top picks)
"""
from __future__ import annotations

import sys
from datetime import date, datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from zgb_sim.tick_loader import load_bars, kill_mt5_terminal
from zgb_sim.tsmom import simulate_tsmom

# .sc = the traded symbol (2026-07-19: pulled direct from the live terminal —
# the sim-account login is gone from the terminal and the plain-XAUUSD cache is
# stale; validating on the traded symbol is more correct anyway).
SYMBOL = "XAUUSD.sc"
RANK_RISK = 2.0          # neutral risk for ranking (order is ~risk-invariant)
DEP = 10_000.0

# Two N-families (H4 bars). Gap between 12 and 18 keeps the families distinct.
FAST_N = [6, 8, 10, 12]
SLOW_N = [18, 21, 24, 27, 30]
SL_GRID = [2.0, 2.5, 3.0, 3.5, 4.0]

# Walk-forward windows: (IS_start, OOS_start, OOS_end). Same as the research WFO.
# W6 added 2026-07-19: covers the Jun-Jul chop era that broke the M15 books —
# the stability test for the GoldBook picks.
WIN = [
    (date(2025, 1, 1), date(2025, 8, 1),  date(2025, 10, 1)),
    (date(2025, 3, 1), date(2025, 10, 1), date(2025, 12, 1)),
    (date(2025, 5, 1), date(2025, 12, 1), date(2026, 2, 1)),
    (date(2025, 7, 1), date(2026, 2, 1),  date(2026, 4, 1)),
    (date(2025, 9, 1), date(2026, 4, 1),  date(2026, 6, 6)),
    (date(2025, 11, 1), date(2026, 6, 6), date(2026, 7, 18)),
]

# H4 history needed: a little before the earliest IS start for warmup.
HIST_START = datetime(2024, 11, 1, tzinfo=timezone.utc)
HIST_END = datetime(2026, 7, 18, tzinfo=timezone.utc)


def _sub(b, s, e):
    return b[(b.ts >= pd.Timestamp(s, tz="UTC")) & (b.ts < pd.Timestamp(e, tz="UTC"))].reset_index(drop=True)


def score_config(B, N, sl):
    """Walk-forward: per window run over (IS_start..OOS_end), keep OOS-window deals,
    stitch onto one $10k base -> aggregate metrics."""
    oos_nps = []
    oos_deals = []
    for (is0, oos0, oos1) in WIN:
        run = simulate_tsmom(_sub(B, is0, oos1), N, sl, risk_pct=RANK_RISK, bal0=DEP)
        # deal ts are naive datetime64 (UTC); compare against naive bounds
        od = [(t, p) for t, p in run["deals"]
              if pd.Timestamp(oos0) <= pd.Timestamp(t) < pd.Timestamp(oos1)]
        oos_nps.append(sum(p for _, p in od))
        oos_deals += od
    oos_deals.sort(key=lambda x: pd.Timestamp(x[0]))
    bal = DEP; pk = DEP; dd = 0.0
    for _, p in oos_deals:
        bal += p; pk = max(pk, bal); dd = max(dd, (pk - bal) / pk * 100 if pk > 0 else 0)
    g = sum(p for _, p in oos_deals if p > 0)
    ls = -sum(p for _, p in oos_deals if p < 0)
    total_np = sum(oos_nps)
    dd_abs_np_ratio = total_np / (dd / 100 * pk) if dd > 0 else 0.0
    slope = (np.polyfit(range(len(oos_nps)), oos_nps, 1)[0] / (abs(np.mean(oos_nps)) or 1)
             if len(oos_nps) > 1 else 0.0)
    return dict(N=N, sl_atr=sl, total_np=total_np, dd_pct=dd,
                pf=(g / ls if ls > 0 else float("inf")),
                ndd=dd_abs_np_ratio, n=len(oos_deals),
                prof=sum(1 for x in oos_nps if x > 0), slope=slope,
                per_window=[round(x, 0) for x in oos_nps])


def rank_family(rows, label):
    """Robust pick: require prof>=4 (of 6) and total_np>0; rank by ndd. Relax if empty."""
    elig = [r for r in rows if r["prof"] >= 4 and r["total_np"] > 0 and r["slope"] > -0.5]
    pool = elig if elig else rows
    pool = sorted(pool, key=lambda r: (-r["prof"], -r["ndd"]))
    print(f"\n  [{label}] eligible={len(elig)}/{len(rows)} (prof>=3, np>0, slope>-0.5). Top 5:")
    for r in pool[:5]:
        print(f"    N={r['N']:>2} sl={r['sl_atr']:.1f}xATR  prof={r['prof']}/5  "
              f"NP=${r['total_np']:>+9,.0f}  DD={r['dd_pct']:>4.1f}%  PF={r['pf']:.2f}  "
              f"NP/DD$={r['ndd']:>5.2f}  slope={r['slope']:+.2f}  win={r['per_window']}")
    return pool[:2]


def main():
    print(f"[BOOT] TSMOM-H4 ranking WFO  fastN={FAST_N} slowN={SLOW_N} sl={SL_GRID}", flush=True)
    import MetaTrader5 as mt5
    if not mt5.initialize():
        raise RuntimeError(f"MT5 init failed: {mt5.last_error()}")
    mt5.symbol_select(SYMBOL, True)
    raw = mt5.copy_rates_range(SYMBOL, mt5.TIMEFRAME_H4, HIST_START, HIST_END)
    mt5.shutdown()
    B = pd.DataFrame(raw)
    B["ts"] = pd.to_datetime(B["time"], unit="s", utc=True)
    kill_mt5_terminal()
    B["ts"] = pd.to_datetime(B["ts"], utc=True)
    B = B.sort_values("ts").reset_index(drop=True)
    print(f"[DATA] H4 bars={len(B)}  {B.ts.min().date()} -> {B.ts.max().date()}", flush=True)

    fast_rows, slow_rows, all_rows = [], [], []
    for fam_name, Ns, bucket in (("FAST", FAST_N, fast_rows), ("SLOW", SLOW_N, slow_rows)):
        for N in Ns:
            for sl in SL_GRID:
                r = score_config(B, N, sl)
                r["family"] = fam_name
                bucket.append(r); all_rows.append(r)
        print(f"[GRID] {fam_name} scored ({len(bucket)} configs)", flush=True)

    fast_top = rank_family(fast_rows, "FAST")
    slow_top = rank_family(slow_rows, "SLOW")
    picks = [("TS_S1", fast_top[0]), ("TS_S2", fast_top[1]),
             ("TS_S3", slow_top[0]), ("TS_S4", slow_top[1])]

    print("\n" + "=" * 88)
    print("  TS STREAM PICKS (2 N-families x top-2):")
    print("=" * 88)
    for name, r in picks:
        print(f"  {name}: N={r['N']:>2}  sl={r['sl_atr']:.1f}xATR  [{r['family']}]  "
              f"prof={r['prof']}/5  NP=${r['total_np']:>+9,.0f}  DD={r['dd_pct']:.1f}%  "
              f"PF={r['pf']:.2f}  NP/DD$={r['ndd']:.2f}")

    OUT = ROOT / "output" / "wfo_tsmom_h4"
    OUT.mkdir(parents=True, exist_ok=True)
    df = pd.DataFrame(all_rows).sort_values(["family", "prof", "ndd"], ascending=[True, False, False])
    df.to_csv(OUT / "oos_rank.csv", index=False)
    pd.DataFrame([dict(stream=n, **{k: r[k] for k in ("N", "sl_atr", "family", "prof",
                 "total_np", "dd_pct", "pf", "ndd")}) for n, r in picks]).to_csv(
        OUT / "ts_picks.csv", index=False)
    print(f"\n[DONE] wrote {OUT/'oos_rank.csv'} + {OUT/'ts_picks.csv'}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
