"""FB-ML research: can an online ML layer (regime + news-window features) improve
the live FB_v1 book via adaptive per-trade risk — and what would 5-10%/day take?

Parts:
  A. Instrumented bracket sim -> per-BRACKET rows (entry-time features, outcome).
     Features are strictly ex-ante (computed from bars <= entry bar; recent-
     outcome features use only PRIOR closed brackets).
  B. Online logistic model (numpy SGD), predict-then-train (no lookahead),
     warmup 60 brackets. Honest AUC + decile lift.
  C. Sizing policies: baseline 1x vs ML-tiered risk (same avg heat) vs
     news-blackout rule. NP/DD/PF on fixed $10k notional (no compounding).
  D. The 5-10%/day math: compounded daily ROI dist at 9% book, the multiplier
     needed for 5%/day mean, and bootstrap ruin odds at that multiplier.

Run: python scripts/research_fb_ml_adaptive.py
"""
from __future__ import annotations
import re, subprocess, sys
from datetime import datetime, timezone
from pathlib import Path
import numpy as np, pandas as pd, MetaTrader5 as mt5

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from zgb_sim.fractal_breakout import sig_fb
from zgb_sim.trend import atr, PVAL

SYM, COST, DEP = "XAUUSD.sc", 30, 10000.0
SET = ROOT / "configs/sets/fb_v1_htp_jul11_hybrid_9pct.set"
# 2026 FOMC decision days (Wed of each 2-day meeting, statement 18:00 UTC).
FOMC = ["2026-01-28", "2026-03-18", "2026-04-29", "2026-06-17",
        "2026-07-29", "2026-09-16", "2026-10-28", "2026-12-09"]


def parse_streams(p: Path):
    t = p.read_text(); out = []
    for i in range(1, 7):
        def f(k, cast=float):
            m = re.search(rf"_S{i}_{k}=([^\n;|]+)", t)
            return cast(m.group(1).strip())
        out.append(dict(stream=i, N=f("SwingN", int), sl=f("SLATR"), rr=f("RR"),
                        htp=f("HTPratio"), risk=f("Risk")))
    return out


def bracket_sim_instrumented(b, sig, sl_atr, rr, htp_ratio, risk_pct,
                             cost_pts=30.0, htp_frac=0.5):
    """fb_sim_bracket clone that returns one ROW PER BRACKET:
    (entry_i, entry_ts, dir, sl_dist, pnl_total, exit_ts). Fixed $10k base
    (risk sizing on bal0, NO compounding) so P&L scales linearly with risk."""
    c = b["close"].values; h = b["high"].values; l = b["low"].values; ts = b["ts"].values
    a = atr(h, l, c, 14); cost_px = cost_pts * 0.01
    direction = 0; entry = sl = tp = tp_half = 0.0; lots = 0.0
    half_done = False; prev_sig = 0
    rows = []; cur = None

    def close_qty(px, t, qty):
        nonlocal cur
        pnl = direction * (px - entry) * qty * PVAL - cost_px * qty * PVAL
        cur["pnl"] += pnl; cur["exit_ts"] = t

    for i in range(15, len(c)):
        s = int(sig[i]) if not np.isnan(sig[i]) else 0
        if direction != 0:
            if (direction == 1 and l[i] <= sl) or (direction == -1 and h[i] >= sl):
                close_qty(sl, ts[i], lots); rows.append(cur); cur = None; direction = 0
            else:
                if htp_ratio > 0 and not half_done and \
                   ((direction == 1 and h[i] >= tp_half) or (direction == -1 and l[i] <= tp_half)):
                    half = lots * htp_frac; close_qty(tp_half, ts[i], half); lots -= half; half_done = True
                if direction != 0 and ((direction == 1 and h[i] >= tp) or (direction == -1 and l[i] <= tp)):
                    close_qty(tp, ts[i], lots); rows.append(cur); cur = None; direction = 0
        is_trans = (s != prev_sig and s != 0)
        if is_trans and s != direction and not np.isnan(a[i]) and a[i] > 0:
            if direction != 0:
                close_qty(c[i], ts[i], lots); rows.append(cur); cur = None
            entry = c[i]; sl_dist = max(sl_atr * a[i], 1e-9)
            sl = entry - s * sl_dist; tp = entry + s * rr * sl_dist
            tp_half = entry + s * htp_ratio * rr * sl_dist
            lots = risk_pct / 100.0 * DEP / (sl_dist * PVAL)
            direction = s; half_done = False
            cur = dict(entry_i=i, entry_ts=ts[i], dir=s, sl_dist=sl_dist, pnl=0.0, exit_ts=ts[i])
        prev_sig = s
    if direction != 0:
        close_qty(c[-1], ts[-1], lots); rows.append(cur)
    return rows


def macro_flags(t: pd.Timestamp):
    """Ex-ante news-window flags (UTC). 12:30 US slot Tue-Fri, FOMC 18:00, NFP."""
    mins = t.hour * 60 + t.minute
    us_slot = abs(mins - 750) <= 45 and t.dayofweek in (1, 2, 3, 4)   # 12:30 +/-45m
    is_fomc = t.strftime("%Y-%m-%d") in FOMC and abs(mins - 1080) <= 75
    nfp = t.dayofweek == 4 and t.day <= 7 and abs(mins - 750) <= 45
    pre_slot = (690 <= mins < 750) and t.dayofweek in (1, 2, 3, 4)    # hour BEFORE the slot
    return float(us_slot), float(is_fomc), float(nfp), float(pre_slot)


def main():
    mt5.initialize(); mt5.symbol_select(SYM, True)
    raw = mt5.copy_rates_range(SYM, mt5.TIMEFRAME_M15, datetime(2025, 10, 1, tzinfo=timezone.utc),
                               datetime(2026, 7, 15, tzinfo=timezone.utc))
    mt5.shutdown()
    try: subprocess.run(["taskkill", "/F", "/IM", "terminal64.exe"], capture_output=True)
    except Exception: pass
    b = pd.DataFrame(raw); b["ts"] = pd.to_datetime(b["time"], unit="s", utc=True)
    b = b.sort_values("ts").reset_index(drop=True)
    c = b.close.values; h = b.high.values; l = b.low.values
    a14 = atr(h, l, c, 14); a96 = atr(h, l, c, 96)
    sma96 = pd.Series(c).rolling(96).mean().values
    rng4 = (pd.Series(h).rolling(4).max() - pd.Series(l).rolling(4).min()).values
    streams = parse_streams(SET)
    sigs = {s["N"]: sig_fb(h, l, c, s["N"]) for s in streams}
    print(f"[BOOT] bars={len(b)} -> {b.ts.max()}  streams={len(streams)}", flush=True)

    # ---- Part A: brackets + features ----
    Y0 = pd.Timestamp("2026-01-01", tz="UTC")
    all_rows = []
    for s in streams:
        rows = bracket_sim_instrumented(b, sigs[s["N"]], s["sl"], s["rr"], s["htp"], s["risk"])
        for r in rows:
            t = pd.Timestamp(r["entry_ts"], tz="UTC") if pd.Timestamp(r["entry_ts"]).tzinfo is None else pd.Timestamp(r["entry_ts"])
            if t < Y0: continue
            i = r["entry_i"]
            us, fomc, nfp, pre = macro_flags(t)
            agree = np.mean([np.sign(sigs[x["N"]][i]) == r["dir"] for x in streams])
            all_rows.append(dict(
                stream=s["stream"], ts=t, exit_ts=pd.Timestamp(r["exit_ts"], tz="UTC")
                if pd.Timestamp(r["exit_ts"]).tzinfo is None else pd.Timestamp(r["exit_ts"]),
                pnl=r["pnl"], dir=r["dir"],
                hour_sin=np.sin(2 * np.pi * (t.hour + t.minute / 60) / 24),
                hour_cos=np.cos(2 * np.pi * (t.hour + t.minute / 60) / 24),
                dow=t.dayofweek / 4.0 - 0.5,
                vol=(a14[i] / a96[i] - 1.0) if a96[i] > 0 else 0.0,
                trend=((c[i] - sma96[i]) / a14[i] / 5.0) if a14[i] > 0 and not np.isnan(sma96[i]) else 0.0,
                trend_w_dir=((c[i] - sma96[i]) / a14[i] / 5.0 * r["dir"]) if a14[i] > 0 and not np.isnan(sma96[i]) else 0.0,
                expans=(rng4[i] / a96[i] / 4.0 - 0.5) if a96[i] > 0 and not np.isnan(rng4[i]) else 0.0,
                agree=agree - 0.5, us_slot=us, fomc=fomc, nfp=nfp, pre_slot=pre,
                sl_rel=(r["sl_dist"] / a14[i] / 6.0 - 0.5) if a14[i] > 0 else 0.0,
            ))
    df = pd.DataFrame(all_rows).sort_values("ts").reset_index(drop=True)
    df["win"] = (df.pnl > 0).astype(float)
    print(f"[A] brackets 2026: {len(df)}  win-rate {df.win.mean()*100:.1f}%  "
          f"NP@1x ${df.pnl.sum():+,.0f}", flush=True)
    for k in ("us_slot", "fomc", "nfp", "pre_slot"):
        sub = df[df[k] > 0]
        print(f"    {k:8} n={len(sub):4}  NP ${sub.pnl.sum():+8,.0f}  avg ${sub.pnl.mean() if len(sub) else 0:+7.1f}"
              f"  WR {sub.win.mean()*100 if len(sub) else 0:.0f}%")

    # ---- Part B: online logistic — EXIT-TIME-AWARE (no overlapping-trade leak).
    # A bracket's outcome may only train the model / feed recent-perf features
    # once its exit_ts <= the entry_ts being predicted. Brackets overlap heavily
    # (6 streams fire on the same breakout), so entry-order training leaks
    # sibling outcomes and fakes a huge AUC — the classic online-ML trap.
    df["last3"] = 0.0; df["port10"] = 0.0        # filled per-row from CLOSED history
    FEATS = ["hour_sin", "hour_cos", "dow", "vol", "trend", "trend_w_dir", "expans",
             "agree", "us_slot", "fomc", "nfp", "pre_slot", "sl_rel", "last3", "port10"]
    for i in range(1, 7):
        df[f"s{i}"] = (df.stream == i).astype(float); FEATS.append(f"s{i}")
    li = FEATS.index("last3"); pi = FEATS.index("port10")

    def run_online(feat_idx):
        """Leak-free online logistic over the chosen feature subset. Returns preds."""
        w = np.zeros(len(feat_idx)); b0 = 0.0; lr, l2 = 0.08, 1e-4
        WARM = 60
        preds = np.full(len(df), np.nan)
        pending = []; trained = 0
        hist_by_stream = {s["stream"]: [] for s in streams}; hist_all = []
        Xb = df[FEATS].values.astype(float)
        for i in range(len(df)):
            t_entry = df.ts.iloc[i]
            pending.sort(key=lambda q: q[0])
            while pending and pending[0][0] <= t_entry:
                _, xq, yq, sq = pending.pop(0)
                z = xq @ w + b0; pq = 1 / (1 + np.exp(-z))
                g = (pq - yq)
                w -= lr * (g * xq + l2 * w); b0 -= lr * g
                hist_by_stream[sq].append(yq); hist_all.append(yq); trained += 1
            x = Xb[i].copy()
            hs = hist_by_stream[df.stream.iloc[i]]
            x[li] = (np.mean(hs[-3:]) - 0.5) if hs else 0.0
            x[pi] = (np.mean(hist_all[-10:]) - 0.5) if hist_all else 0.0
            xs = x[feat_idx]
            z = xs @ w + b0; p = 1 / (1 + np.exp(-z))
            if trained >= WARM: preds[i] = p
            pending.append((df.exit_ts.iloc[i], xs, df.win.iloc[i], df.stream.iloc[i]))
        return preds

    def auc_of(pr):
        e = df.assign(p=pr).dropna(subset=["p"])
        pos = e[e.win == 1].p.values; neg = e[e.win == 0].p.values
        rk = pd.Series(np.concatenate([pos, neg])).rank().values
        return (rk[:len(pos)].sum() - len(pos) * (len(pos) + 1) / 2) / (len(pos) * len(neg))

    ALLI = list(range(len(FEATS)))
    REGIME = [FEATS.index(k) for k in ("vol", "trend", "trend_w_dir", "expans", "agree",
                                       "us_slot", "fomc", "nfp", "pre_slot", "sl_rel")]
    RECENT = [li, pi]
    variants = {"full": ALLI, "regime+news only": REGIME, "recent-perf only": RECENT}
    print("\n[B] leak-free online-ML ablation (AUC, n~752, warmup 60):")
    pr_full = None
    for nm, idx in variants.items():
        pr = run_online(idx)
        if nm == "full": pr_full = pr
        print(f"    {nm:<18} AUC = {auc_of(pr):.3f}")
    df["p"] = pr_full
    ev = df.dropna(subset=["p"]).copy()
    ev["dec"] = pd.qcut(ev.p, 5, labels=False, duplicates="drop")
    print("    p-quintile ->  n   WR    avg$   totNP$")
    for dq, g in ev.groupby("dec"):
        print(f"      Q{int(dq)+1}        {len(g):4} {g.win.mean()*100:4.0f}% {g.pnl.mean():+7.1f} {g.pnl.sum():+9.0f}")

    # ---- Part C: sizing policies (fixed $10k notional) ----
    def stats(pnl):
        eq = pnl.cumsum(); pk = np.maximum.accumulate(np.concatenate([[0], eq]))[1:]
        dd = (pk - eq).max()
        g = pnl[pnl > 0].sum(); ls = -pnl[pnl < 0].sum()
        return pnl.sum(), dd, (g / ls if ls > 0 else np.inf)

    base_np, base_dd, base_pf = stats(ev.pnl.values)
    def tier(p):
        if p < 0.42: return 0.0
        if p < 0.50: return 0.6
        if p < 0.58: return 1.2
        return 1.8
    mult = ev.p.map(tier).values
    mult = mult / mult.mean() if mult.mean() > 0 else mult      # same avg heat
    ml_np, ml_dd, ml_pf = stats(ev.pnl.values * mult)
    bo = np.where((ev.pre_slot + ev.us_slot + ev.fomc + ev.nfp) > 0, 0.0, 1.0)
    bo_np, bo_dd, bo_pf = stats(ev.pnl.values * bo)
    pre = np.where(ev.pre_slot > 0, 0.0, 1.0)
    pre_np, pre_dd, pre_pf = stats(ev.pnl.values * pre)
    print(f"\n[C] policy compare (same trades, fixed $10k, eval window n={len(ev)}):")
    print(f"    {'policy':<28}{'NP$':>9}{'DD$':>8}{'PF':>6}")
    print(f"    {'baseline 1x':<28}{base_np:>+9.0f}{base_dd:>8.0f}{base_pf:>6.2f}")
    print(f"    {'ML-tiered (heat-matched)':<28}{ml_np:>+9.0f}{ml_dd:>8.0f}{ml_pf:>6.2f}")
    print(f"    {'blackout ALL news windows':<28}{bo_np:>+9.0f}{bo_dd:>8.0f}{bo_pf:>6.2f}")
    print(f"    {'blackout PRE-release only':<28}{pre_np:>+9.0f}{pre_dd:>8.0f}{pre_pf:>6.2f}")

    # ---- Part D: what 5-10%/day actually takes ----
    d2 = df.copy(); d2["date"] = d2.exit_ts.dt.date
    daily = d2.groupby("date").pnl.sum()
    idx = pd.date_range(daily.index.min(), daily.index.max(), freq="D")
    daily = daily.reindex(idx.date, fill_value=0.0)
    daily = daily[[dt.weekday() < 5 for dt in daily.index]]      # trading days
    r = daily.values / DEP                                        # daily ROI at 9% heat
    print(f"\n[D] the 5-10%/day math (live book @9% heat, {len(r)} trading days 2026):")
    print(f"    daily ROI: mean {r.mean()*100:+.2f}%  median {np.median(r)*100:+.2f}%"
          f"  p10 {np.percentile(r,10)*100:+.2f}%  p90 {np.percentile(r,90)*100:+.2f}%"
          f"  best {r.max()*100:+.1f}%  worst {r.min()*100:+.1f}%")
    print(f"    days >= +5%: {(r>=0.05).mean()*100:.0f}%   days >= +10%: {(r>=0.10).mean()*100:.0f}%")
    need = 0.05 / r.mean() if r.mean() > 0 else np.inf
    print(f"    multiplier for 5%/day MEAN = {need:.1f}x  -> book heat {9*need:.0f}% "
          f"(per-stream {1.5*need:.1f}%)")
    rng = np.random.default_rng(7)
    for m in (1.0, 2.0, need):
        wipes = halves = 0; N = 2000
        for _ in range(N):
            bal = 1.0; mn = 1.0
            for x in rng.choice(r, size=60, replace=True):
                bal *= (1 + m * x); mn = min(mn, bal)
                if bal <= 0.05: break
            wipes += bal <= 0.05; halves += mn <= 0.5
        print(f"    bootstrap 60 trading days @ {m:.1f}x: P(min<=50%)={halves/N*100:.0f}%  "
              f"P(wipe<=5%)={wipes/N*100:.0f}%")
    print("\n[NOTE] mult>1 multiplies BOTH tails; compounding a -20% day needs +25% to recover.")
    df.to_csv(ROOT / "output" / "fb_ml_brackets.csv", index=False)
    print("[OUT] wrote output/fb_ml_brackets.csv")
    return 0


if __name__ == "__main__":
    sys.exit(main())
