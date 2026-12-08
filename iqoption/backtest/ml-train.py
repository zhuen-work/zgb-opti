# ML meta-labeler STEP 2 — train + validate (2026-07-05)
# Input: logs/ml-signals.json (from ml-features.js). Strict 60/40 TIME split.
# Models: LightGBM (ceiling check) + standardized logistic (deployable to JS + online-updatable).
# Deliverables: OOS AUC, WR by score decile, threshold sweep w/ trades/day + L7 kill@6 replay,
#               comparison vs hand-gate baseline (ADX+DIwiden), logs/ml-model.json export.
import json, sys, math
import numpy as np
from pathlib import Path

LOGS = Path(__file__).resolve().parent.parent / 'logs'
D = json.loads((LOGS / 'ml-signals.json').read_text())
sigs = D['sigs']; days = D['meta']['days']
PAY = 0.885
FEATS = ['dir','nf','adx','dirDI','oppDI','spread','spreadChg','adxChg','atrReg','bodyA',
         'breakMag','sigBody','wickMargin','bandDist','fadeSpan','fadeBodyAvg','run','cmo',
         'macdH','macdShrink','macdAlign','roc3','roc5','rangeB','hour','dow','otc',
         'gAdx','gDiw','aWR30','aN','gWR']
X = np.array([[float(s[f]) for f in FEATS] for s in sigs])
y = np.array([s['win'] for s in sigs], dtype=float)
t = np.array([s['t'] for s in sigs], dtype=float)
X = np.nan_to_num(np.clip(X, -1e6, 1e6))
split = t.min() + (t.max() - t.min()) * 0.6
tr, te = t < split, t >= split
print(f"n={len(y)}  train={tr.sum()} ({y[tr].mean()*100:.2f}%)  test={te.sum()} ({y[te].mean()*100:.2f}%)  BE=53.10% @88.5%")

def replay(idx_mask, scores=None, thr=None):
    """busy-window one-position L7 replay over the OOS period"""
    sel = [(t[i], y[i]) for i in np.where(idx_mask)[0]
           if scores is None or scores[i] >= thr]
    sel.sort()
    busy = 0; streak = 0; kills = 0; ntr = 0; bal = 1.0; bal0 = 1.0; rung = 0
    for tt, win in sel:
        if tt < busy: continue
        busy = tt + 120; ntr += 1
        st = min(bal, 0.005476 * bal0 * (2.155 ** rung))
        if win: bal += PAY * st; streak = 0; rung = 0; bal0 = bal
        else:
            bal -= st; streak += 1; rung += 1
            if streak >= 6: kills += 1; streak = 0; rung = 0; bal0 = bal
    return ntr, kills, bal

from sklearn.linear_model import LogisticRegression
from sklearn.metrics import roc_auc_score
mu, sd = X[tr].mean(0), X[tr].std(0); sd[sd == 0] = 1
Z = (X - mu) / sd
logit = LogisticRegression(C=0.1, max_iter=2000).fit(Z[tr], y[tr])
pL = logit.predict_proba(Z)[:, 1]

import lightgbm as lgb
gbm = lgb.LGBMClassifier(n_estimators=400, learning_rate=0.03, num_leaves=31,
                         min_child_samples=100, subsample=0.8, colsample_bytree=0.8,
                         reg_lambda=5.0, verbose=-1, random_state=7)
gbm.fit(X[tr], y[tr])
pG = gbm.predict_proba(X)[:, 1]

for name, p in [('logistic', pL), ('lightgbm', pG)]:
    print(f"\n== {name} ==  train AUC {roc_auc_score(y[tr], p[tr]):.4f} · TEST AUC {roc_auc_score(y[te], p[te]):.4f}")
    q = np.quantile(p[te], np.linspace(0, 1, 6))
    for k in range(5):
        m = te & (p >= q[k]) & (p <= q[k+1])
        print(f"   OOS quintile {k+1}: WR {y[m].mean()*100:5.2f}%  n={m.sum()}")

# threshold sweep on the better model (test-AUC): keep-rate vs WR vs kills, OOS only
best = pG if roc_auc_score(y[te], pG[te]) >= roc_auc_score(y[te], pL[te]) else pL
bname = 'lightgbm' if best is pG else 'logistic'
oos_days = days * 0.4
print(f"\n== OOS threshold sweep ({bname}) ==   (baseline & hand-gates below)")
ntr0, k0, b0 = replay(te)
print(f"   take-all       : WR {y[te].mean()*100:5.2f}%  n={te.sum()} ({te.sum()/oos_days:.0f}/d)  replay: {ntr0}tr {k0} kills bal x{b0:.2f}")
hg = te & (X[:, FEATS.index('gAdx')] > 0) & (X[:, FEATS.index('gDiw')] > 0)
ntrH, kH, bH = replay(hg)
print(f"   hand ADX+DIwid : WR {y[hg].mean()*100:5.2f}%  n={hg.sum()} ({hg.sum()/oos_days:.0f}/d)  replay: {ntrH}tr {kH} kills bal x{bH:.2f}")
for keep in [0.8, 0.6, 0.5, 0.4, 0.3, 0.2, 0.1, 0.05]:
    thr = np.quantile(best[tr], 1 - keep)   # threshold set on TRAIN scores (deployable)
    m = te & (best >= thr)
    if m.sum() < 30: continue
    ntr_, k_, b_ = replay(te, best, thr)
    print(f"   keep top {int(keep*100):3d}%  : WR {y[m].mean()*100:5.2f}%  n={m.sum()} ({m.sum()/oos_days:.0f}/d)  replay: {ntr_}tr {k_} kills bal x{b_:.2f}  thr={thr:.4f}")

# feature importances (lightgbm gain)
imp = sorted(zip(FEATS, gbm.booster_.feature_importance('gain')), key=lambda x: -x[1])
print("\n== top features (lgbm gain) ==")
for f, g in imp[:12]: print(f"   {f:12s} {g:10.0f}")

# export deployable logistic (JS scorer + online-SGD capable)
model = {'created': D['meta']['created'], 'feats': FEATS,
         'mu': mu.tolist(), 'sd': sd.tolist(),
         'w': logit.coef_[0].tolist(), 'b': float(logit.intercept_[0]),
         'test_auc_logistic': float(roc_auc_score(y[te], pL[te])),
         'test_auc_lgbm': float(roc_auc_score(y[te], pG[te])),
         'thr_keep40': float(np.quantile(pL[tr], 0.6)),
         'thr_keep30': float(np.quantile(pL[tr], 0.7)),
         'thr_keep20': float(np.quantile(pL[tr], 0.8))}
(LOGS / 'ml-model.json').write_text(json.dumps(model))
print(f"\nexported logs/ml-model.json (logistic, {len(FEATS)} feats)")
