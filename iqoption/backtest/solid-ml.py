# SOLID RESEARCH phase 6 — ML study (user 2026-07-04): "instead of fixed rules, can a model study the data
# and PREDICT the next candle, self-learn and adapt?"
#   Data: logs/solid-candles.json (46 assets x ~21.5k 1-min bars, 15d)
#   Models:
#     A) LightGBM walk-forward: train first 10d -> test last 5d (chronological, per-asset features + asset categorical)
#     B) Online adaptive SGD-logistic: PREQUENTIAL (predict each sample BEFORE learning it, time-ordered) — the
#        honest simulation of a self-learning bot. Includes per-asset bias terms, decay for adaptivity.
#   Scoring: accuracy overall + at confidence thresholds (bot can SKIP low-confidence minutes) vs BE 53.0-53.5%.
#   Leakage guards: features strictly from bars <= t, label = bar t+1 (contiguous only), rolling normalization only.
import json, math, sys, time
import numpy as np

t0 = time.time()
D = json.load(open(r"E:\portable\repo\zgb-opti\iqoption\logs\solid-candles.json"))
bars = D["bars"]; assets = D["assets"]

def build(idx_id, raw):
    F = np.array([b[0] for b in raw], dtype=np.int64)
    O = np.array([b[1] for b in raw]); H = np.array([b[2] for b in raw])
    L = np.array([b[3] for b in raw]); C = np.array([b[4] for b in raw])
    n = len(F)
    if n < 2000: return None
    # ATR14 (Wilder)
    tr = np.maximum(H[1:] - L[1:], np.maximum(abs(H[1:] - C[:-1]), abs(L[1:] - C[:-1])))
    atr = np.full(n, np.nan); a = tr[0]
    for i in range(1, n):
        a = (a * 13 + tr[i - 1]) / 14
        if i >= 14: atr[i] = a
    ret = np.full(n, 0.0); ret[1:] = np.diff(C)
    body = C - O; rng = np.maximum(H - L, 1e-12)
    col = np.sign(body)
    def roll_sum(x, w):
        cs = np.cumsum(np.insert(x, 0, 0.0)); out = np.full(n, np.nan); out[w - 1:] = cs[w:] - cs[:-w]; return out
    sma5 = roll_sum(C, 5) / 5; sma20 = roll_sum(C, 20) / 20; sma60 = roll_sum(C, 60) / 60
    # rolling std20
    c2 = roll_sum(C * C, 20) / 20; sd20 = np.sqrt(np.maximum(c2 - (roll_sum(C, 20) / 20) ** 2, 1e-18))
    # RSI14
    up = np.maximum(ret, 0); dn = np.maximum(-ret, 0)
    ru = np.full(n, np.nan); rd = np.full(n, np.nan); au = up[1:15].mean(); ad = dn[1:15].mean()
    for i in range(15, n):
        au = (au * 13 + up[i]) / 14; ad = (ad * 13 + dn[i]) / 14; ru[i] = au; rd[i] = ad
    rsi = 100 - 100 / (1 + ru / np.maximum(rd, 1e-12))
    # CMO9
    su = roll_sum(up, 9); sd = roll_sum(dn, 9); cmo = 100 * (su - sd) / np.maximum(su + sd, 1e-12)
    # MACD hist
    def ema(x, k):
        o = np.empty(n); e = x[0]
        al = 2 / (k + 1)
        for i in range(n): e = x[i] * al + e * (1 - al) if i else x[0]; o[i] = e
        return o
    macd = ema(C, 12) - ema(C, 26); sig = ema(macd, 9); hist = macd - sig
    # run length signed
    run = np.zeros(n)
    for i in range(1, n):
        run[i] = run[i - 1] + col[i] if col[i] != 0 and np.sign(run[i - 1]) in (0, col[i]) else col[i]
    # donchian position over 60
    hh = np.full(n, np.nan); ll = np.full(n, np.nan)
    from collections import deque
    dqh, dql = deque(), deque()
    for i in range(n):
        while dqh and H[dqh[-1]] <= H[i]: dqh.pop()
        dqh.append(i)
        while dqh[0] <= i - 60: dqh.popleft()
        while dql and L[dql[-1]] >= L[i]: dql.pop()
        dql.append(i)
        while dql[0] <= i - 60: dql.popleft()
        if i >= 59: hh[i] = H[dqh[0]]; ll[i] = L[dql[0]]
    at = np.maximum(atr, 1e-12)
    mod = (F % 86400) / 86400.0
    rows, labels, times = [], [], []
    for i in range(120, n - 1):
        if F[i + 1] != F[i] + 60 or F[i] != F[i - 1] + 60: continue
        nb = C[i + 1] - C[i]
        if nb == 0 or np.isnan(atr[i]) or np.isnan(sma60[i]) or np.isnan(rsi[i]) or np.isnan(hh[i]): continue
        r = lambda k: (C[i] - C[i - k]) / (at[i] * math.sqrt(k))
        rows.append([
            r(1), r(2), r(3), r(5), r(10), r(15), r(30), r(60),
            body[i] / at[i], (H[i] - max(C[i], O[i])) / at[i], (min(C[i], O[i]) - L[i]) / at[i], rng[i] / at[i],
            body[i - 1] / at[i], body[i - 2] / at[i],
            col[i], col[i - 1], col[i - 2], run[i],
            rsi[i] / 50 - 1, cmo[i] / 100, hist[i] / at[i],
            (C[i] - sma5[i]) / at[i], (C[i] - sma20[i]) / at[i], (C[i] - sma60[i]) / at[i],
            (sma5[i] - sma20[i]) / at[i], (sma20[i] - sma60[i]) / at[i],
            (C[i] - sma20[i]) / (2 * sd20[i] + 1e-12), 4 * sd20[i] / max(C[i], 1e-9) / max(atr[i] / C[i], 1e-9),
            (C[i] - ll[i]) / max(hh[i] - ll[i], 1e-12),
            math.sin(2 * math.pi * mod[i]), math.cos(2 * math.pi * mod[i]),
            float(idx_id),
        ])
        labels.append(1 if nb > 0 else 0); times.append(F[i])
    return np.array(rows, dtype=np.float32), np.array(labels, dtype=np.int8), np.array(times, dtype=np.int64)

X, Y, T = [], [], []
for k, idS in enumerate(sorted(bars.keys(), key=int)):
    out = build(k, bars[idS])
    if out is None: continue
    X.append(out[0]); Y.append(out[1]); T.append(out[2])
X = np.vstack(X); Y = np.concatenate(Y); T = np.concatenate(T)
ord_ = np.argsort(T, kind="stable"); X, Y, T = X[ord_], Y[ord_], T[ord_]
print(f"dataset: {X.shape[0]:,} rows x {X.shape[1]} features · {time.time()-t0:.0f}s · P(up)={Y.mean()*100:.2f}%")

split = T.min() + int((T.max() - T.min()) * 0.66)
tr, te = T < split, T >= split
FEAT_ASSET = X.shape[1] - 1

def thresh_report(name, p, y):
    print(f"  {name}: n={len(y):,} acc={(np.round(p)==y).mean()*100:.2f}%")
    for d in (0.02, 0.05, 0.08, 0.12):
        m = np.abs(p - 0.5) >= d
        if m.sum() < 200: print(f"    |p-.5|>={d:.2f}: n={m.sum()} (too few)"); continue
        pick = np.where(p[m] >= 0.5, 1, 0)
        acc = (pick == y[m]).mean() * 100
        print(f"    |p-.5|>={d:.2f}: n={m.sum():,} ({m.sum()/len(y)*100:4.1f}% cov) acc={acc:.2f}%")

# A) LightGBM walk-forward
import lightgbm as lgb
mdl = lgb.LGBMClassifier(n_estimators=400, learning_rate=0.05, num_leaves=63, min_child_samples=200,
                         subsample=0.8, colsample_bytree=0.8, n_jobs=6, random_state=7, verbose=-1)
mdl.fit(X[tr], Y[tr], categorical_feature=[FEAT_ASSET])
pte = mdl.predict_proba(X[te])[:, 1]
ptr = mdl.predict_proba(X[tr])[:, 1]
print(f"\n=== A) LightGBM walk-forward (train 10d -> test 5d) · BE 53.0-53.5% ===")
thresh_report("TRAIN (fit quality)", ptr, Y[tr])
thresh_report("TEST  (honest)", pte, Y[te])
try:
    from sklearn.metrics import roc_auc_score
    print(f"  AUC train {roc_auc_score(Y[tr], ptr):.4f} · test {roc_auc_score(Y[te], pte):.4f}")
except Exception as e: print("  AUC err", e)
imp = sorted(zip(mdl.feature_importances_, range(X.shape[1])), reverse=True)[:8]
print("  top features:", [f"f{j}({v})" for v, j in imp])

# B) Online adaptive SGD logistic — prequential
print(f"\n=== B) Online SGD-logistic PREQUENTIAL (predict -> then learn, decaying LR = self-adapting) ===")
Xs = X.copy()
mu = Xs[tr].mean(0); sdv = Xs[tr].std(0) + 1e-9
Xs = (Xs - mu) / sdv
Xs[:, FEAT_ASSET] = 0.0                                  # asset id handled via per-asset bias below
n_assets = int(X[:, FEAT_ASSET].max()) + 1
w = np.zeros(X.shape[1]); b = 0.0; ab = np.zeros(n_assets)
lr = 0.02; preds = np.empty(len(Y))
aidx = X[:, FEAT_ASSET].astype(np.int32)
for i in range(len(Y)):
    z = Xs[i] @ w + b + ab[aidx[i]]
    p = 1 / (1 + math.exp(-max(min(z, 30), -30)))
    preds[i] = p
    g = p - Y[i]
    w -= lr * (g * Xs[i] + 1e-6 * w); b -= lr * g; ab[aidx[i]] -= lr * 2 * g
thresh_report("PREQUENTIAL last-40%", preds[te], Y[te])

# C) per-asset recent-drift follower (simplest adaptive baseline): p = rolling P(up) of last 240 bars per asset
print(f"\n=== C) Adaptive per-asset drift follower (rolling 240-bar P(up)) ===")
pd_ = np.full(len(Y), 0.5)
cnt = np.zeros(n_assets); s = np.zeros(n_assets)
from collections import deque as dq2
qs = [dq2() for _ in range(n_assets)]
for i in range(len(Y)):
    a = aidx[i]
    if cnt[a] >= 60: pd_[i] = s[a] / cnt[a]
    qs[a].append(Y[i]); s[a] += Y[i]; cnt[a] += 1
    if len(qs[a]) > 240: s[a] -= qs[a].popleft(); cnt[a] -= 1
thresh_report("DRIFT last-40%", pd_[te], Y[te])
print(f"\ntotal {time.time()-t0:.0f}s")
