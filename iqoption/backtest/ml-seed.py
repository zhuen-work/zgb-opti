# ML meta-labeler STEP 4 — export live seed state (2026-07-05)
# Re-runs the validated prequential config (online SGD, lr 0.02, l2 0.001 + per-asset WR40)
# over the full gated signal stream and dumps the FINAL learned state to logs/ml-state.json
# in the exact format src/ml-scorer.js loads. Live continues learning from this point.
import json
import numpy as np
from pathlib import Path

LOGS = Path(__file__).resolve().parent.parent / 'logs'
D = json.loads((LOGS / 'ml-signals.json').read_text())
FEATS = ['dir','nf','adx','dirDI','oppDI','spread','spreadChg','adxChg','atrReg','bodyA',
         'breakMag','sigBody','wickMargin','bandDist','fadeSpan','fadeBodyAvg','run','cmo',
         'macdH','macdShrink','macdAlign','roc3','roc5','rangeB','hour','dow']
M = json.loads((LOGS / 'ml-model.json').read_text())
mu = np.array([M['mu'][M['feats'].index(f)] for f in FEATS])
sd = np.array([M['sd'][M['feats'].index(f)] for f in FEATS])
sigs = [s for s in D['sigs'] if s['gAdx'] and s['gDiw']]
sigs.sort(key=lambda s: (s['t'], s['asset']))

w = np.zeros(len(FEATS)); b = 0.0; lr = 0.02; l2 = 0.001
scores = []; assets = {}; flip_hist = []
for s in sigs:
    z = (np.array([float(s[f]) for f in FEATS]) - mu) / sd
    p = 1.0 / (1.0 + np.exp(-(z @ w + b)))
    scores.append(float(p))
    if p < 0.42:                            # reversal shadow record (flip-band, FLIP_BAND in ml-scorer.js)
        flip_hist.append(0 if s['win'] else 1)
        if len(flip_hist) > 300: flip_hist.pop(0)
    g = p - s['win']
    w -= lr * (g * z + l2 * w); b -= lr * g
    h = assets.setdefault(str(s['asset']), []); h.append(int(s['win']))
    if len(h) > 40: h.pop(0)

state = {'v': 1, 'created': '2026-07-05', 'seed': 'prequential 15d/%d sigs (gated stream)' % len(sigs),
         'feats': FEATS, 'mu': mu.tolist(), 'sd': sd.tolist(),
         'w': w.tolist(), 'b': float(b), 'lr': lr, 'l2': l2,
         'scores': [round(x, 6) for x in scores[-2000:]],
         'assets': assets, 'seen': len(sigs), 'liveSeen': 0,
         'flipHist': flip_hist}
(LOGS / 'ml-state.json').write_text(json.dumps(state))
q40 = float(np.quantile(scores[-2000:], 0.6))
fwr = 100 * sum(flip_hist) / len(flip_hist) if flip_hist else 0
print(f"seeded: {len(sigs)} sigs · |w| max {np.abs(w).max():.3f} · b {b:.4f} · keep40 thr {q40:.4f} · {len(assets)} asset histories · flip shadow {fwr:.1f}%/{len(flip_hist)} ({'ARMED' if len(flip_hist)>=150 and fwr>53 else 'off'})")
