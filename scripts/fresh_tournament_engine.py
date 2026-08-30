"""Methodology-tournament engine — simulate all archetype configs ONCE over
full pre-holdout history; emit the trade-record cache every methodology
variant slices temporally (WFO_METHOD_TOURNAMENT_SPEC.md §3-5).

Causality: every signal at bar t uses bars <= t only (canary X excepted, by
design). Execution: position changes fill at NEXT bar open; ATR stops intrabar
(gap-through fills at open, worse); round-trip cost 38pt (tester-real) charged
on exit; no entries during the 01:00 server minute. PnL in points.

Run: python scripts/fresh_tournament_engine.py
Out: output/fresh_research/tournament/trades.parquet + configs.json
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from zgb_sim.holdout_guard import enforce_frame  # noqa: E402

OUT = ROOT / "output" / "fresh_research" / "tournament"
OUT.mkdir(parents=True, exist_ok=True)
POINT = 0.01
COST_PTS = 38.0          # tester-real round trip (API 24 + 2x7 markup)


def load(tf: str) -> pd.DataFrame:
    df = pd.read_parquet(ROOT / "output" / "sim_cache" / f"bars_XAUUSD_{tf}.parquet")
    df = enforce_frame(df, source=f"tournament:{tf}").sort_values("ts").reset_index(drop=True)
    return df


def atr14(h, l, c):
    tr = np.maximum(h[1:] - l[1:], np.maximum(abs(h[1:] - np.roll(c, 1)[1:]),
                                              abs(l[1:] - np.roll(c, 1)[1:])))
    a = np.full(len(c), np.nan)
    if len(tr) >= 14:
        a[14] = tr[:14].mean()
        for i in range(15, len(c)):
            a[i] = (a[i - 1] * 13 + tr[i - 1]) / 14
    return a


# ---------------- signal builders: target position -1/0/+1 known at close of bar t
def sig_tsmom(c, n):
    s = np.sign(c - np.roll(c, n)); s[:n] = 0; return s

def sig_smacross(c, f, s_):
    fa = pd.Series(c).rolling(f).mean().to_numpy()
    sl = pd.Series(c).rolling(s_).mean().to_numpy()
    out = np.sign(fa - sl); out[np.isnan(fa) | np.isnan(sl)] = 0; return out

def sig_donchian(c, h, l, n):
    hh = pd.Series(h).shift(1).rolling(n).max().to_numpy()
    ll = pd.Series(l).shift(1).rolling(n).min().to_numpy()
    out = np.zeros(len(c))
    pos = 0
    for i in range(len(c)):
        if not np.isnan(hh[i]):
            if c[i] > hh[i]: pos = 1
            elif c[i] < ll[i]: pos = -1
        out[i] = pos
    return out

def sig_meanrev(c, L, zt):
    s = pd.Series(c)
    m = s.rolling(L).mean(); sd = s.rolling(L).std()
    z = ((s - m) / sd).to_numpy()
    out = np.zeros(len(c)); pos = 0
    for i in range(len(c)):
        zz = z[i]
        if np.isnan(zz): out[i] = 0; continue
        if pos == 0:
            if zz < -zt: pos = 1
            elif zz > zt: pos = -1
        elif (pos == 1 and zz >= 0) or (pos == -1 and zz <= 0):
            pos = 0
        out[i] = pos
    return out

def sig_volexp(o, h, l, c, atr, k, hold):
    out = np.zeros(len(c)); left = 0; pos = 0
    for i in range(len(c)):
        if left > 0:
            left -= 1
            if left == 0: pos = 0
        if pos == 0 and not np.isnan(atr[i]) and (h[i] - l[i]) > k * atr[i]:
            d = np.sign(c[i] - o[i])
            if d != 0: pos = int(d); left = hold
        out[i] = pos
    return out

def sig_session(ts_hour, c, h_ent, hold):
    mom = np.sign(c - np.roll(c, 96)); mom[:96] = 0
    out = np.zeros(len(c)); left = 0; pos = 0
    for i in range(len(c)):
        if left > 0:
            left -= 1
            if left == 0: pos = 0
        if pos == 0 and ts_hour[i] == h_ent and mom[i] != 0:
            pos = int(mom[i]); left = hold
        out[i] = pos
    return out

def sig_canary(c):
    s = np.sign(np.roll(c, -1) - c); s[-1] = 0; return s   # DELIBERATE LOOKAHEAD


def simulate(bars: pd.DataFrame, target: np.ndarray, stop_atr: float,
             fam: str, cfg: str) -> list[dict]:
    """Next-bar-open execution of a target-position series; optional ATR stop."""
    o = bars.open.to_numpy(); h = bars.high.to_numpy()
    l = bars.low.to_numpy(); c = bars.close.to_numpy()
    ts = bars.ts.to_numpy()
    hour = bars.ts.dt.hour.to_numpy(); minute = bars.ts.dt.minute.to_numpy()
    atr = atr14(h, l, c)
    trades = []
    pos = 0; e_px = e_i = 0; stop = np.nan
    n = len(bars)
    for i in range(1, n):                     # act at bar i open on target[i-1]
        # stop check first (intrabar, on the open-to-close path of bar i)
        if pos != 0 and not np.isnan(stop):
            hit = (l[i] <= stop) if pos == 1 else (h[i] >= stop)
            if hit:
                px = min(o[i], stop) if pos == 1 else max(o[i], stop)
                pnl = (px - e_px) / POINT * pos - COST_PTS
                trades.append(dict(family=fam, config=cfg, dir=pos,
                                   entry_ts=ts[e_i], exit_ts=ts[i],
                                   entry_px=e_px, exit_px=px, pnl_pts=pnl,
                                   exit_reason="STOP", bars=i - e_i))
                pos = 0; stop = np.nan
        tgt = int(target[i - 1])
        if tgt != pos:
            if pos != 0:                      # close at open
                pnl = (o[i] - e_px) / POINT * pos - COST_PTS
                trades.append(dict(family=fam, config=cfg, dir=pos,
                                   entry_ts=ts[e_i], exit_ts=ts[i],
                                   entry_px=e_px, exit_px=o[i], pnl_pts=pnl,
                                   exit_reason="FLIP", bars=i - e_i))
                pos = 0; stop = np.nan
            if tgt != 0:
                if hour[i] == 1 and minute[i] == 0:
                    continue                  # session gate: no entry 01:00 minute
                pos = tgt; e_px = o[i]; e_i = i
                # gauntlet fix: ATR ref = bar i-1 (entry bar must not widen its own stop)
                a_ref = atr[i - 1]
                stop = (e_px - stop_atr * a_ref) if (stop_atr and pos == 1 and not np.isnan(a_ref)) else ((e_px + stop_atr * a_ref) if (stop_atr and not np.isnan(a_ref)) else np.nan)
    return trades


def main() -> None:
    m15 = load("M15"); h4 = load("H4")
    c15 = m15.close.to_numpy(); o15 = m15.open.to_numpy()
    h15 = m15.high.to_numpy(); l15 = m15.low.to_numpy()
    hr15 = m15.ts.dt.hour.to_numpy()
    a15 = atr14(h15, l15, c15)
    cH = h4.close.to_numpy()

    configs = []
    all_trades: list[dict] = []

    def run(fam, cfg, bars, target, stop=0.0, grid_pos=None, edge=False):
        configs.append(dict(family=fam, config=cfg, grid_pos=grid_pos, edge=edge))
        all_trades.extend(simulate(bars, target, stop, fam, cfg))
        print(f"  {fam}/{cfg}: trades so far {len(all_trades)}", flush=True)

    print("[A] slow trend H4")
    Ns = [30, 60, 120]; stops = [3.0, 5.0]
    for ni, n in enumerate(Ns):
        for si, st in enumerate(stops):
            run("A_trend", f"N{n}_s{st}", h4, sig_tsmom(cH, n), st,
                grid_pos=[ni, si], edge=ni in (0, len(Ns)-1) or si in (0, len(stops)-1))
    print("[B] momentum M15")
    Fs = [20, 50]; Ss = [100, 200]
    for fi, f in enumerate(Fs):
        for si, s_ in enumerate(Ss):
            run("B_mom", f"f{f}_s{s_}", m15, sig_smacross(c15, f, s_), 0.0,
                grid_pos=[fi, si], edge=True)   # 2x2: all edge
    print("[C] breakout M15")
    Ds = [24, 48, 96, 192]
    for di, d in enumerate(Ds):
        run("C_break", f"D{d}", m15, sig_donchian(c15, h15, l15, d), 3.0,
            grid_pos=[di], edge=di in (0, len(Ds)-1))
    print("[D] meanrev M15")
    Ls = [48, 96]; Zs = [1.5, 2.5]
    for li, L in enumerate(Ls):
        for zi, zt in enumerate(Zs):
            run("D_mrev", f"L{L}_z{zt}", m15, sig_meanrev(c15, L, zt), 0.0,
                grid_pos=[li, zi], edge=True)
    print("[E] volexp M15")
    Ks = [1.5, 2.5]; Hs = [16, 48]
    for ki, k in enumerate(Ks):
        for hi, hh in enumerate(Hs):
            run("E_vexp", f"k{k}_H{hh}", m15,
                sig_volexp(o15, h15, l15, c15, a15, k, hh), 0.0,
                grid_pos=[ki, hi], edge=True)
    print("[F] session M15")
    Hrs = [8, 15]; Hld = [16, 32]
    for hi, hr in enumerate(Hrs):
        for di, hd in enumerate(Hld):
            run("F_sess", f"h{hr}_H{hd}", m15, sig_session(hr15, c15, hr, hd), 0.0,
                grid_pos=[hi, di], edge=True)
    print("[X] canary (lookahead positive-control)")
    run("X_canary", "lookahead1", m15, sig_canary(c15), 0.0, grid_pos=[0], edge=False)

    df = pd.DataFrame(all_trades)
    df["entry_ts"] = pd.to_datetime(df.entry_ts, utc=True)
    df["exit_ts"] = pd.to_datetime(df.exit_ts, utc=True)
    df.to_parquet(OUT / "trades.parquet", index=False)
    (OUT / "configs.json").write_text(json.dumps(configs, indent=1))
    print(f"\n{len(df)} trades, {len(configs)} configs -> {OUT}")
    per = df.groupby("family").agg(trades=("pnl_pts", "size"),
                                   mean_pnl=("pnl_pts", "mean"))
    print(per.round(1).to_string())


if __name__ == "__main__":
    main()
