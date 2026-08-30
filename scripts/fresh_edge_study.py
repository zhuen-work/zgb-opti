"""Phase A — learn XAUUSD from scratch: conditional forward distributions.

No strategy rules; pure market behavior on pre-holdout data (M15 2023+, H4,
D1, ticks for spread-by-hour). Server clock throughout. Forward moves in
points; ATR-normalized where stated. Output: output/fresh_research/
edge_study.json (+ hourly CSV) — the evidence base for the hypothesis registry.

Run: python scripts/fresh_edge_study.py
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

OUT = ROOT / "output" / "fresh_research"
PT = 0.01


def load(tf):
    df = pd.read_parquet(ROOT / "output" / "sim_cache" / f"bars_XAUUSD_{tf}.parquet")
    return enforce_frame(df, source=f"edge_study:{tf}").sort_values("ts").reset_index(drop=True)


def q(x, ps=(5, 25, 50, 75, 95)):
    x = np.asarray(x, float)
    x = x[~np.isnan(x)]
    if len(x) == 0:
        return {}
    d = {f"p{p}": round(float(np.percentile(x, p)), 1) for p in ps}
    d["mean"] = round(float(x.mean()), 1)
    d["n"] = int(len(x))
    d["p_pos"] = round(float((x > 0).mean()), 3)
    return d


def fwd_stats(df, idx, horizons_bars, tag, res, norm=None):
    """Conditional forward distributions from event indices (M15 bars)."""
    c = df.close.to_numpy(); h = df.high.to_numpy(); l = df.low.to_numpy()
    n = len(df)
    out = {}
    for k in horizons_bars:
        moves, mfes, maes = [], [], []
        for i in idx:
            if i + k >= n:
                continue
            m = (c[i + k] - c[i]) / PT
            mfe = (h[i + 1:i + k + 1].max() - c[i]) / PT
            mae = (l[i + 1:i + k + 1].min() - c[i]) / PT
            if norm is not None and norm[i] > 0:
                m, mfe, mae = m / norm[i], mfe / norm[i], mae / norm[i]
            moves.append(m); mfes.append(mfe); maes.append(mae)
        out[f"{k}bars"] = {"move": q(moves), "mfe": q(mfes), "mae": q(maes)}
    res[tag] = out


def yearly_consistency(df, idx, k, sign=+1):
    """Per-year mean forward move (pts) for an event set — regime dependence check."""
    c = df.close.to_numpy(); n = len(df)
    ys = df.ts.dt.year.to_numpy()
    per = {}
    for i in idx:
        if i + k >= n:
            continue
        per.setdefault(int(ys[i]), []).append(sign * (c[i + k] - c[i]) / PT)
    return {y: {"mean": round(float(np.mean(v)), 1), "n": len(v),
                "p_pos": round(float(np.mean(np.array(v) > 0)), 3)}
            for y, v in sorted(per.items())}


def main() -> None:
    res: dict = {}
    m15 = load("M15")
    m15 = m15[m15.ts >= "2023-01-01"].reset_index(drop=True)
    d1 = load("D1"); h4 = load("H4")
    c = m15.close.to_numpy(); o = m15.open.to_numpy()
    h = m15.high.to_numpy(); l = m15.low.to_numpy()
    hr = m15.ts.dt.hour.to_numpy(); dow = m15.ts.dt.dayofweek.to_numpy()
    date = m15.ts.dt.date.to_numpy()
    n = len(m15)
    tr = np.maximum(h - l, np.maximum(abs(h - np.roll(c, 1)), abs(l - np.roll(c, 1))))
    atr96 = pd.Series(tr).rolling(96).mean().to_numpy() / PT      # ~24h ATR in pts

    # ---------- 1. TIME STRUCTURE ----------
    m15["ret"] = m15.close.diff() / PT
    hourly = m15.groupby(hr).agg(mean_ret=("ret", "mean"),
                                 abs_move=("ret", lambda x: x.abs().mean()),
                                 n=("ret", "size")).round(2)
    hourly.to_csv(OUT / "edge_hourly.csv")
    res["hourly_drift_and_vol"] = hourly.to_dict("index")
    # session blocks (server clock): Asia 01-09, LDN 10-15, OVLP 15-18, NY 18-23
    sess = pd.cut(hr, [0, 9, 15, 18, 24], labels=["ASIA", "LDN", "OVLP", "NYL"],
                  right=False)
    g = m15.assign(sess=sess, d=date).groupby(["d", "sess"], observed=True)
    srng = (g.high.max() - g.low.min()) / PT
    sret = (g.close.last() - g.open.first()) / PT
    sf = pd.DataFrame({"rng": srng, "ret": sret}).reset_index()
    res["session_range_pts"] = {s: q(sf[sf.sess == s].rng) for s in ["ASIA", "LDN", "OVLP", "NYL"]}
    res["session_drift_pts"] = {s: q(sf[sf.sess == s].ret) for s in ["ASIA", "LDN", "OVLP", "NYL"]}
    res["dow_return_pts"] = {int(d_): q(m15.assign(dw=dow, dd=date).groupby(["dd"])
                                        .apply(lambda g_: g_.ret.sum(), include_groups=False)
                                        [pd.Series([m15[m15.ts.dt.date == dd].iloc[0].ts.dayofweek
                                                    for dd in []])].tolist()) for d_ in []} or "see daily below"
    dstats = m15.assign(dd=date).groupby("dd").agg(ret=("ret", "sum"))
    ddow = pd.Series([pd.Timestamp(x).dayofweek for x in dstats.index])
    res["dow_daily_return_pts"] = {int(k): q(dstats.ret.to_numpy()[ddow.to_numpy() == k])
                                   for k in range(5)}

    # session-to-session persistence: sign(Asia) -> LDN move
    piv = sf.pivot(index="d", columns="sess", values="ret")
    for a, b in [("ASIA", "LDN"), ("LDN", "OVLP"), ("OVLP", "NYL"), ("ASIA", "NYL")]:
        both = piv[[a, b]].dropna()
        up = both[both[a] > 0][b]; dn = both[both[a] < 0][b]
        res[f"persistence_{a}_to_{b}"] = {
            f"after_{a}_up": q(up), f"after_{a}_down": q(dn),
            "cond_same_sign": round(float(((both[a] > 0) == (both[b] > 0)).mean()), 3)}

    # ---------- 2. VOLATILITY ----------
    drng = m15.assign(dd=date).groupby("dd").apply(
        lambda g_: (g_.high.max() - g_.low.min()) / PT, include_groups=False)
    res["daily_range_autocorr"] = {f"lag{k}": round(float(drng.autocorr(k)), 3)
                                   for k in (1, 2, 5)}
    med20 = drng.rolling(20).median()
    nr = drng < 0.6 * med20                       # compressed day
    wide = drng > 1.6 * med20
    nxt = drng.shift(-1)
    res["after_compressed_day"] = {"next_day_range": q(nxt[nr]),
                                   "next_day_range_all": q(nxt.dropna()),
                                   "expansion_ratio_med": round(float((nxt[nr] / drng[nr]).median()), 2)}
    res["after_wide_day"] = {"next_day_range": q(nxt[wide])}

    # Asia compression -> LDN+OVLP behavior
    asia = sf[sf.sess == "ASIA"].set_index("d")
    ldn = sf[sf.sess == "LDN"].set_index("d")
    ov = sf[sf.sess == "OVLP"].set_index("d")
    am = asia.rng.rolling(60, min_periods=20).median()
    comp = asia.rng < 0.6 * am
    j = pd.DataFrame({"comp": comp, "ldn_rng": ldn.rng, "ldn_abs": ldn.ret.abs(),
                      "ov_abs": ov.ret.abs()}).dropna()
    res["asia_compression_to_ldn"] = {
        "ldn_range_after_comp": q(j[j.comp].ldn_rng), "ldn_range_else": q(j[~j.comp].ldn_rng),
        "ldn_absmove_after_comp": q(j[j.comp].ldn_abs), "ldn_absmove_else": q(j[~j.comp].ldn_abs)}

    # ---------- 3. MOMENTUM / PERSISTENCE ----------
    for tfname, dfx, lag in [("H4", h4, 1), ("D1", d1, 1), ("D1", d1, 3), ("D1", d1, 5)]:
        cc = dfx.close.to_numpy()
        r1 = np.sign(np.diff(cc, lag))[:-lag] if lag < len(cc) else []
        r2 = np.sign(np.diff(cc, lag))[lag:]
        m = min(len(r1), len(r2))
        same = float((r1[:m] == r2[:m])[r1[:m] != 0].mean())
        res[f"persistence_{tfname}_lag{lag}"] = round(same, 3)
    # big M15 bar continuation (>2.5 x ATR14-bar)
    atr14b = pd.Series(tr).rolling(14).mean().to_numpy()
    big = np.where((np.abs(c - o) > 2.5 * atr14b) & (np.arange(n) > 100) &
                   (np.arange(n) < n - 40))[0]
    up = big[(c[big] - o[big]) > 0]; dn = big[(c[big] - o[big]) < 0]
    dirsgn = np.where(np.isin(np.arange(n), up), 1, -1)
    fwd_stats(m15, up, [4, 16, 32], "after_big_up_bar", res)
    fwd_stats(m15, dn, [4, 16, 32], "after_big_dn_bar", res)
    res["big_bar_yearly_up16"] = yearly_consistency(m15, up, 16, +1)
    res["big_bar_yearly_dn16"] = yearly_consistency(m15, dn, 16, -1)

    # ---------- 4. BREAKOUTS ----------
    # prior-day high/low break (first touch of day)
    dgrp = m15.assign(dd=date).groupby("dd")
    pdh = dgrp.high.max().shift(1); pdl = dgrp.low.min().shift(1)
    pdh_map = {d_: v for d_, v in pdh.items()}; pdl_map = {d_: v for d_, v in pdl.items()}
    ev_up, ev_dn = [], []
    seen = {}
    for i in range(1, n):
        d_ = date[i]
        ph = pdh_map.get(d_); pl = pdl_map.get(d_)
        if ph is None or np.isnan(ph):
            continue
        key = (d_,)
        s = seen.setdefault(key, set())
        if "up" not in s and c[i] > ph and c[i - 1] <= ph:
            s.add("up"); ev_up.append(i)
        if "dn" not in s and c[i] < pl and c[i - 1] >= pl:
            s.add("dn"); ev_dn.append(i)
    fwd_stats(m15, ev_up, [4, 8, 16, 32], "pdh_break_up", res)
    fwd_stats(m15, ev_dn, [4, 8, 16, 32], "pdl_break_dn", res)
    res["pdh_break_yearly16"] = yearly_consistency(m15, ev_up, 16, +1)
    res["pdl_break_yearly16"] = yearly_consistency(m15, ev_dn, 16, -1)
    # ATR-normalized versions
    fwd_stats(m15, ev_up, [16], "pdh_break_up_atrnorm", res, norm=atr96)

    # Asia-range break during LDN (10:00-15:00)
    arng_hi = dgrp.apply(lambda g_: g_[g_.ts.dt.hour.between(1, 8)].high.max(),
                         include_groups=False)
    arng_lo = dgrp.apply(lambda g_: g_[g_.ts.dt.hour.between(1, 8)].low.min(),
                         include_groups=False)
    ah = {d_: v for d_, v in arng_hi.items()}; al = {d_: v for d_, v in arng_lo.items()}
    aup, adn = [], []
    seen = {}
    for i in range(1, n):
        if not (10 <= hr[i] <= 14):
            continue
        d_ = date[i]; hh = ah.get(d_); ll = al.get(d_)
        if hh is None or np.isnan(hh):
            continue
        s = seen.setdefault(d_, set())
        if "u" not in s and c[i] > hh and c[i - 1] <= hh:
            s.add("u"); aup.append(i)
        if "d" not in s and c[i] < ll and c[i - 1] >= ll:
            s.add("d"); adn.append(i)
    fwd_stats(m15, aup, [4, 8, 16], "asia_break_up_in_ldn", res)
    fwd_stats(m15, adn, [4, 8, 16], "asia_break_dn_in_ldn", res)
    res["asia_break_yearly8_up"] = yearly_consistency(m15, aup, 8, +1)
    res["asia_break_yearly8_dn"] = yearly_consistency(m15, adn, 8, -1)

    # failed PDH break: broke up then closes back below within 8 bars -> fade fwd
    fail = []
    for i in ev_up:
        w = c[i + 1:i + 9]
        ph = pdh_map.get(date[i])
        back = np.where(w < ph)[0]
        if len(back):
            fail.append(i + 1 + back[0])
    fwd_stats(m15, fail, [8, 16, 32], "failed_pdh_break_fade", res)
    res["failed_break_rate"] = round(len(fail) / max(len(ev_up), 1), 3)
    res["failed_pdh_yearly16_short"] = yearly_consistency(m15, fail, 16, -1)

    # ---------- 5. MEAN REVERSION ----------
    sma96 = pd.Series(c).rolling(96).mean().to_numpy()
    sd96 = pd.Series(c).rolling(96).std().to_numpy()
    z = (c - sma96) / sd96
    zx_hi = np.where((z > 2.5) & (np.roll(z, 1) <= 2.5))[0]
    zx_lo = np.where((z < -2.5) & (np.roll(z, 1) >= -2.5))[0]
    fwd_stats(m15, zx_hi, [8, 16, 32], "zscore_gt2p5_fade", res)
    fwd_stats(m15, zx_lo, [8, 16, 32], "zscore_ltm2p5_bounce", res)
    res["z_hi_yearly16_short"] = yearly_consistency(m15, zx_hi, 16, -1)
    res["z_lo_yearly16_long"] = yearly_consistency(m15, zx_lo, 16, +1)

    # large-move day retracement: |day ret| > 1.5 ATR(20d) -> next-day move
    datr = drng.rolling(20).mean()
    dret = dstats.ret
    bigd = dret.abs() > 1.2 * datr
    nxt_ret = dret.shift(-1)
    same_dir = np.sign(dret[bigd]) * nxt_ret[bigd]
    res["after_big_day_next_day_same_dir_pts"] = q(same_dir.dropna())

    # ---------- 6. OVERNIGHT / GAPS / ROLLOVER ----------
    dopen = dgrp.open.first(); dclose = dgrp.close.last()
    overnight = (dopen.shift(-1) - dclose) / PT       # close -> next open
    intraday = (dclose - dopen) / PT
    res["overnight_gap_pts"] = q(overnight.dropna())
    res["intraday_vs_overnight"] = {"intraday": q(intraday), "overnight": q(overnight.dropna())}
    ddow2 = pd.Series([pd.Timestamp(x).dayofweek for x in dclose.index], index=dclose.index)
    res["fri_to_mon_gap_pts"] = q(overnight[ddow2 == 4].dropna())
    # gap continuation: sign(gap) * next intraday
    gcont = np.sign(overnight) * (intraday.shift(-1))
    res["gap_direction_continuation_pts"] = q(gcont.dropna())

    # ---------- 7. EXECUTION CONDITIONS (tick era) ----------
    spread_hr = {}
    for mo in ["202603", "202606"]:
        t = pd.read_parquet(ROOT / "output" / "sim_cache" / f"ticks_XAUUSD_{mo}.parquet")
        t = enforce_frame(t, source=f"edge_study:ticks{mo}")
        sp = (t.ask - t.bid) / PT
        hh = t.ts.dt.hour
        for k, v in sp.groupby(hh).median().items():
            spread_hr.setdefault(int(k), []).append(float(v))
    res["median_spread_by_hour"] = {k: round(float(np.mean(v)), 1)
                                    for k, v in sorted(spread_hr.items())}

    (OUT / "edge_study.json").write_text(json.dumps(res, indent=1, default=str))
    print(json.dumps({k: v for k, v in list(res.items())[:4]}, indent=1, default=str)[:800])
    print(f"\nwrote edge_study.json with {len(res)} study blocks")


if __name__ == "__main__":
    main()
