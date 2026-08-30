"""Phase B/C — hypothesis registry + cheap falsification.

Each hypothesis = deterministic event definition + direction + natural horizon.
For each: n, gross mean, EXCESS over the unconditional same-horizon drift
(nets out the 2023-26 bull beta), net-of-cost (Track-A 38pt), p_pos, per-year
signed means (regime dependence), weekly-block bootstrap CI on excess,
neighbor-definition stability (event threshold +/-20%), top-5 profit share.
Verdicts follow the phase brief's rejection rules mechanically; no rescue.

Run: python scripts/fresh_hypothesis_falsify.py
Out: output/fresh_research/hypothesis_registry.csv,
     output/fresh_research/hypothesis_falsification.csv,
     output/fresh_research/multiple_testing_ledger.csv
"""
from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from zgb_sim.holdout_guard import enforce_frame  # noqa: E402

OUT = ROOT / "output" / "fresh_research"
PT = 0.01
COST = 38.0
SEED = 20260830


def load(tf):
    df = pd.read_parquet(ROOT / "output" / "sim_cache" / f"bars_XAUUSD_{tf}.parquet")
    return enforce_frame(df, source=f"falsify:{tf}").sort_values("ts").reset_index(drop=True)


m15 = load("M15"); m15 = m15[m15.ts >= "2023-01-01"].reset_index(drop=True)
h4 = load("H4"); h4 = h4[h4.ts >= "2018-01-01"].reset_index(drop=True)

C = m15.close.to_numpy(); O = m15.open.to_numpy()
H = m15.high.to_numpy(); L = m15.low.to_numpy()
HR = m15.ts.dt.hour.to_numpy(); DOW = m15.ts.dt.dayofweek.to_numpy()
YR = m15.ts.dt.year.to_numpy(); WK = m15.ts.dt.isocalendar().week.to_numpy()
DATE = m15.ts.dt.date.to_numpy()
N = len(m15)
TR = np.maximum(H - L, np.maximum(abs(H - np.roll(C, 1)), abs(L - np.roll(C, 1))))
ATR14 = pd.Series(TR).rolling(14).mean().to_numpy()
SMA96 = pd.Series(C).rolling(96).mean().to_numpy()
SD96 = pd.Series(C).rolling(96).std().to_numpy()
Z = (C - SMA96) / SD96
dgrp = m15.assign(dd=DATE).groupby("dd")
PDH = dgrp.high.max().shift(1); PDL = dgrp.low.min().shift(1)
PDH_M = dict(PDH.items()); PDL_M = dict(PDL.items())

C4 = h4.close.to_numpy(); O4 = h4.open.to_numpy()
H4_ = h4.high.to_numpy(); L4 = h4.low.to_numpy()
TR4 = np.maximum(H4_ - L4, np.maximum(abs(H4_ - np.roll(C4, 1)), abs(L4 - np.roll(C4, 1))))
ATR14_4 = pd.Series(TR4).rolling(14).mean().to_numpy()
YR4 = h4.ts.dt.year.to_numpy(); WK4 = h4.ts.dt.isocalendar().week.to_numpy()


def first_cross(mask_series_by_day):
    """helper implemented inline per event below"""


# ---------- event builders (threshold k is the perturbable parameter) ----------
def ev_big_dn_bar(k=2.5):
    return np.where((O - C > k * ATR14) & (np.arange(N) > 100))[0]

def ev_big_up_bar(k=2.5):
    return np.where((C - O > k * ATR14) & (np.arange(N) > 100))[0]

def ev_z_hi(k=2.5):
    return np.where((Z > k) & (np.roll(Z, 1) <= k))[0]

def ev_z_lo(k=2.5):
    return np.where((Z < -k) & (np.roll(Z, 1) >= -k))[0]

def _day_break(level_map, up=True):
    idx, seen = [], set()
    for i in range(1, N):
        d = DATE[i]
        lv = level_map.get(d)
        if lv is None or np.isnan(lv) or d in seen:
            continue
        if (up and C[i] > lv and C[i - 1] <= lv) or \
           (not up and C[i] < lv and C[i - 1] >= lv):
            seen.add(d); idx.append(i)
    return np.array(idx)

def ev_pdh_break(k=1.0):
    lm = {d: (v * k if k != 1.0 else v) for d, v in PDH_M.items()}
    if k != 1.0:      # perturb: require break beyond level by (k-1) fraction of ATR-day
        lm = {d: v + (k - 1.0) * 100 * PT * 10 for d, v in PDH_M.items() if not np.isnan(v)}
    return _day_break(lm, up=True)

def ev_pdl_break(k=1.0):
    lm = dict(PDL_M)
    if k != 1.0:
        lm = {d: v - (k - 1.0) * 100 * PT * 10 for d, v in PDL_M.items() if not np.isnan(v)}
    return _day_break(lm, up=False)

def ev_asia_up(k=1.0):
    """first bar of LDN (hour==10, minute 0) on days where Asia (01-09) net move > k*0 (up)."""
    idx = []
    asia_ret = {}
    for d, g in m15.assign(dd=DATE).groupby("dd"):
        a = g[g.ts.dt.hour.between(1, 8)]
        if len(a):
            asia_ret[d] = (a.close.iloc[-1] - a.open.iloc[0]) / PT
    thr = 0.0 + (k - 1.0) * 200          # perturb threshold in pts
    for i in range(N):
        if HR[i] == 10 and m15.ts.dt.minute.iloc[i] == 0 and asia_ret.get(DATE[i], 0) > thr:
            idx.append(i)
    return np.array(idx)

def ev_fri_close(k=1.0):
    """last bar of Friday (short over weekend, exit first Monday bar+1)."""
    idx = []
    for d, g in m15.assign(dd=DATE).groupby("dd"):
        if pd.Timestamp(d).dayofweek == 4:
            idx.append(g.index[-1])
    return np.array(idx)

def ev_nr_day_first_hour(k=0.6):
    """first bar after 02:00 next day following a compressed day; direction = first-hour sign."""
    drng = dgrp.apply(lambda g: (g.high.max() - g.low.min()) / PT, include_groups=False)
    med20 = drng.rolling(20).median()
    comp_days = set(drng.index[(drng < k * med20).fillna(False)])
    idx = []
    for d, g in m15.assign(dd=DATE).groupby("dd"):
        prev = pd.Timestamp(d) - pd.tseries.offsets.BDay(1)
        if prev.date() in comp_days:
            gg = g[g.ts.dt.hour >= 2]
            if len(gg) > 4:
                idx.append(gg.index[4])       # after first hour (4 x M15)
    return np.array(idx)

def ev_h4_big_dn(k=2.0):
    return np.where((O4 - C4 > k * ATR14_4) & (np.arange(len(h4)) > 50))[0]

def ev_tuesday_open(k=1.0):
    return np.where((DOW == 1) & (HR == 1) & (m15.ts.dt.minute == 15))[0]

def ev_ovlp_start(k=1.0):
    return np.where((HR == 15) & (m15.ts.dt.minute == 0))[0]

def ev_ldn_open(k=1.0):
    return np.where((HR == 10) & (m15.ts.dt.minute == 0))[0]


def dyn_dir_first_hour(i):
    """direction = sign of move over 4 bars before index i."""
    return int(np.sign(C[i] - C[i - 4])) if i >= 4 else 0


# ---------- registry ----------
HYP = [
 dict(id="H01", name="down_spike_reversion", bars=m15, dirn=+1, horizon=16,
      ev=ev_big_dn_bar, k=2.5, pert=(2.0, 3.0),
      behavior="After a single M15 bar falling >2.5x ATR14, price mean-reverts upward over ~4h",
      why="Forced liquidation / stop cascades overshoot; dip demand in secular gold accumulation absorbs them",
      exec_sens="MEDIUM (enters after fast move; fills at next bar open; phantom-print windows excluded by bar basis)",
      fail_mode="Regime: in a genuine bear leg dips keep falling (2023 was flat/negative)"),
 dict(id="H02", name="upside_extension_persistence", bars=m15, dirn=+1, horizon=16,
      ev=ev_z_hi, k=2.5, pert=(2.0, 3.0),
      behavior="When price first exceeds +2.5 sigma of its 24h mean, drift continues UP over ~4h (no fade)",
      why="Momentum herding in gold rallies; shorts covering extended moves; no natural upside anchor",
      exec_sens="LOW-MEDIUM (bar-close entry, 4h horizon)",
      fail_mode="Blow-off tops; works only while macro bid persists"),
 dict(id="H03", name="pdh_breakout_continuation", bars=m15, dirn=+1, horizon=16,
      ev=ev_pdh_break, k=1.0, pert=(1.02, 1.05),
      behavior="First close above prior-day high continues upward over ~4h",
      why="Participation expands above visible reference levels; stop-driven fuel",
      exec_sens="MEDIUM (level-crossing entry; chase risk measured in Phase 1)",
      fail_mode="2023-24 flat — may be regime (vol) dependent"),
 dict(id="H04", name="pdl_breakdown_fade", bars=m15, dirn=+1, horizon=16,
      ev=ev_pdl_break, k=1.0, pert=(1.02, 1.05),
      behavior="First close below prior-day low reverts upward (bear trap) over ~4h",
      why="Breakdowns trigger dip-buying programs in bull regime; downside liquidity thin",
      exec_sens="MEDIUM",
      fail_mode="Real bear regime turns traps into trends"),
 dict(id="H05", name="weekend_risk_discount", bars=m15, dirn=-1, horizon=9,
      ev=ev_fri_close, k=1.0, pert=None,
      behavior="Short at Friday close, cover ~2h after Monday open: Monday tends to open below Friday close",
      why="Friday safe-haven/hedge demand inflates close; unwound at Monday liquidity",
      exec_sens="HIGH (weekend gap risk both ways; two illiquid boundary fills; swap)",
      fail_mode="Crisis weekends gap violently UP against the short"),
 dict(id="H06", name="asia_direction_day_anchor", bars=m15, dirn=+1, horizon=32,
      ev=ev_asia_up, k=1.0, pert=(1.5, 2.0),
      behavior="After an up Asia session, remain long through LDN+NY (~8h)",
      why="Asian physical/official demand sets the day's tone; western sessions follow",
      exec_sens="LOW (one entry at LDN open, one exit)",
      fail_mode="Asymmetry may be bull-beta in disguise"),
 dict(id="H07", name="oversold_bounce", bars=m15, dirn=+1, horizon=16,
      ev=ev_z_lo, k=2.5, pert=(2.0, 3.0),
      behavior="First drop below -2.5 sigma of 24h mean bounces over ~4h",
      why="Same dip-demand as H01 at slower build-up",
      exec_sens="LOW-MEDIUM",
      fail_mode="2023-24 flat in study; may be H01's weaker shadow"),
 dict(id="H08", name="failed_pdh_fade", bars=m15, dirn=-1, horizon=16,
      ev=None, k=None, pert=None, precomputed="fail_pdh",
      behavior="PDH break that closes back inside within 2h fades downward",
      why="Trapped breakout longs unwind",
      exec_sens="MEDIUM",
      fail_mode="Study shows sign instability across years"),
 dict(id="H09", name="asia_range_break_ldn", bars=m15, dirn=+1, horizon=8,
      ev=None, k=None, pert=None, precomputed="asia_break",
      behavior="Break of Asia range during LDN continues",
      why="Classic session-range logic",
      exec_sens="MEDIUM",
      fail_mode="Study shows ~zero conditional effect"),
 dict(id="H10", name="compression_day_follow", bars=m15, dirn=0, horizon=24,
      ev=ev_nr_day_first_hour, k=0.6, pert=(0.5, 0.7),
      behavior="Day after a compressed day, follow the first hour's direction for ~6h",
      why="Compression resolves into initiative move whose early direction persists",
      exec_sens="LOW",
      fail_mode="Study: compression persists intraday rather than expanding"),
 dict(id="H11", name="tuesday_long", bars=m15, dirn=+1, horizon=88,
      ev=ev_tuesday_open, k=1.0, pert=None,
      behavior="Long Tuesday full day",
      why="No mechanism beyond flow folklore — expected reject; included to size the ledger honestly",
      exec_sens="LOW", fail_mode="Pure calendar mining"),
 dict(id="H12", name="overlap_short", bars=m15, dirn=-1, horizon=12,
      ev=ev_ovlp_start, k=1.0, pert=None,
      behavior="Short the LDN/NY overlap (15:00-18:00)",
      why="Study showed mildly negative overlap drift — likely noise; testing honestly",
      exec_sens="LOW", fail_mode="Noise"),
 dict(id="H13", name="intraday_long_carry", bars=m15, dirn=+1, horizon=52,
      ev=ev_ldn_open, k=1.0, pert=None,
      behavior="Long from LDN open to NY close daily (bull-beta harvest, intraday only)",
      why="Study: the entire 2023-26 uptrend accrued intraday (+279/day) not overnight (+3); western-session demand",
      exec_sens="LOW",
      fail_mode="Pure regime beta; dies with the bull — flagged as beta, not alpha"),
 dict(id="H14", name="h4_down_spike_reversion", bars=h4, dirn=+1, horizon=6,
      ev=ev_h4_big_dn, k=2.0, pert=(1.6, 2.4),
      behavior="After an H4 bar falling >2x ATR, price reverts upward over ~24h (2018+ history)",
      why="H01's mechanism at slower scale, testable across 8+ years incl. non-bull regimes",
      exec_sens="LOW",
      fail_mode="If only 2024+ works, it's the same regime bet as H01"),
]

# precomputed composite events
_pdh_idx = ev_pdh_break()
fail_idx = []
for i in _pdh_idx:
    ph = PDH_M.get(DATE[i])
    w = C[i + 1:i + 9]
    back = np.where(w < ph)[0]
    if len(back):
        fail_idx.append(i + 1 + back[0])
PRE = {"fail_pdh": np.array(fail_idx),
       "asia_break": None}   # asia_break re-tested via study result: formal quick def below
# asia break (up) during LDN
_aup = []
_arh = {}
for d, g in m15.assign(dd=DATE).groupby("dd"):
    a = g[g.ts.dt.hour.between(1, 8)]
    if len(a):
        _arh[d] = a.high.max()
_seen = set()
for i in range(1, N):
    if 10 <= HR[i] <= 14 and DATE[i] not in _seen:
        hh = _arh.get(DATE[i])
        if hh and not np.isnan(hh) and C[i] > hh and C[i - 1] <= hh:
            _seen.add(DATE[i]); _aup.append(i)
PRE["asia_break"] = np.array(_aup)


def fwd_signed(bars, idx, horizon, dirn, dyn=False):
    c = bars.close.to_numpy()
    n = len(bars)
    out, keep = [], []
    for i in idx:
        if i + horizon >= n:
            continue
        d = dyn_dir_first_hour(i) if dyn else dirn
        if d == 0:
            continue
        out.append(d * (c[i + horizon] - c[i]) / PT)
        keep.append(i)
    return np.array(out), np.array(keep)


def baseline(bars, horizon, dirn):
    c = bars.close.to_numpy()
    r = (c[horizon:] - c[:-horizon]) / PT
    return float(np.mean(r)) * (1 if dirn >= 0 else -1)


def week_boot(vals, weeks, B=2000):
    rng = np.random.default_rng(SEED)
    uw = np.unique(weeks)
    means = []
    for _ in range(B):
        pick = rng.choice(uw, len(uw), replace=True)
        sel = np.concatenate([vals[weeks == w] for w in pick]) if len(uw) else vals
        if len(sel):
            means.append(sel.mean())
    return (float(np.percentile(means, 5)), float(np.percentile(means, 95)))


rows, ledger = [], []
for hp in HYP:
    bars = hp["bars"]
    yrcol = YR if bars is m15 else YR4
    wkcol = (YR * 100 + WK) if bars is m15 else (YR4 * 100 + WK4)
    if hp.get("precomputed"):
        idx = PRE[hp["precomputed"]]
        n_var = 1
    else:
        idx = hp["ev"](hp["k"]) if hp["k"] is not None else hp["ev"]()
        n_var = 1 + (len(hp["pert"]) if hp["pert"] else 0)
    dyn = hp["dirn"] == 0
    vals, keep = fwd_signed(bars, idx, hp["horizon"], hp["dirn"], dyn=dyn)
    base = baseline(bars, hp["horizon"], hp["dirn"] if not dyn else 0)
    if dyn:
        base = 0.0          # direction-conditional: unconditional drift cancels
    excess = vals - base
    net = excess - COST
    yrs = yrcol[keep]
    ymeans = {int(y): round(float(excess[yrs == y].mean()), 1)
              for y in np.unique(yrs) if (yrs == y).sum() >= 8}
    ypos = sum(1 for v in ymeans.values() if v > 0)
    ci = week_boot(excess, wkcol[keep]) if len(vals) > 30 else (np.nan, np.nan)
    # neighbor stability: sign of mean excess under threshold perturbation
    stab = []
    if hp.get("pert") and not hp.get("precomputed"):
        for kk in hp["pert"]:
            i2 = hp["ev"](kk)
            v2, k2 = fwd_signed(bars, i2, hp["horizon"], hp["dirn"], dyn=dyn)
            stab.append(np.sign(v2.mean() - base) == np.sign(excess.mean())
                        if len(v2) > 20 else False)
    top5 = (np.sort(net)[-5:].sum() / max(net.sum(), 1e-9)) if net.sum() > 0 else np.nan
    rows.append(dict(
        id=hp["id"], name=hp["name"], n=len(vals),
        gross_mean=round(float(vals.mean()), 1) if len(vals) else np.nan,
        baseline=round(base, 1),
        excess_mean=round(float(excess.mean()), 1) if len(vals) else np.nan,
        net_after_cost=round(float(net.mean()), 1) if len(vals) else np.nan,
        p_pos=round(float((vals > 0).mean()), 3) if len(vals) else np.nan,
        ci5=round(ci[0], 1), ci95=round(ci[1], 1),
        years_tested=len(ymeans), years_positive=ypos,
        yearly=str(ymeans),
        neighbor_stable=all(stab) if stab else None,
        top5_share=round(float(top5), 2) if top5 == top5 else np.nan,
        exec_sens=hp["exec_sens"].split(" ")[0],
    ))
    ledger.append(dict(id=hp["id"], variants_tested=n_var,
                       thresholds=str([hp.get("k")] + list(hp.get("pert") or []))))

df = pd.DataFrame(rows)
df.to_csv(OUT / "hypothesis_falsification.csv", index=False)
reg = pd.DataFrame([{**{k: h[k] for k in ("id", "name", "behavior", "why",
                                          "exec_sens", "fail_mode")},
                     "horizon_bars": h["horizon"],
                     "timeframe": "M15" if h["bars"] is m15 else "H4",
                     "direction": {1: "LONG", -1: "SHORT", 0: "DYNAMIC"}[h["dirn"]]}
                    for h in HYP])
reg.to_csv(OUT / "hypothesis_registry.csv", index=False)
led = pd.DataFrame(ledger)
led.loc[len(led)] = dict(id="TOTAL", variants_tested=int(led.variants_tested.sum()),
                         thresholds=f"{len(HYP)} hypotheses; 1 instrument; 2 TFs; study blocks=43")
led.to_csv(OUT / "multiple_testing_ledger.csv", index=False)
pd.set_option("display.width", 250)
print(df.to_string(index=False))
