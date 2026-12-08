# ML meta-labeler STEP 3 — PREQUENTIAL (online-learning) evaluation (2026-07-05)
# Simulates exactly what a live self-learning scorer would do: process signals in time order,
# decide take/skip BEFORE seeing the outcome, then update. Applied ON TOP of the live hand
# gates (ADX + DI-widen) since those stay deployed.
# Variants: A) online SGD logistic  B) per-asset rolling-WR selector  C) combined.
import json
import numpy as np
from pathlib import Path

LOGS = Path(__file__).resolve().parent.parent / 'logs'
D = json.loads((LOGS / 'ml-signals.json').read_text())
PAY = 0.885
FEATS = ['dir','nf','adx','dirDI','oppDI','spread','spreadChg','adxChg','atrReg','bodyA',
         'breakMag','sigBody','wickMargin','bandDist','fadeSpan','fadeBodyAvg','run','cmo',
         'macdH','macdShrink','macdAlign','roc3','roc5','rangeB','hour','dow']
sigs = [s for s in D['sigs'] if s['gAdx'] and s['gDiw']]        # live-gated stream
sigs.sort(key=lambda s: (s['t'], s['asset']))
days = D['meta']['days']
t0, t1 = sigs[0]['t'], sigs[-1]['t']
late = t0 + (t1 - t0) * 0.6                                     # report "OOS-like" tail separately

M = json.loads((LOGS / 'ml-model.json').read_text())            # standardization from batch train
mu = {f: M['mu'][M['feats'].index(f)] for f in FEATS}
sd = {f: M['sd'][M['feats'].index(f)] for f in FEATS}

def replay(picks):
    picks.sort(key=lambda x: x[0])
    busy = 0; streak = 0; kills = 0; ntr = 0; bal = 1.0; bal0 = 1.0; rung = 0
    for tt, win in picks:
        if tt < busy: continue
        busy = tt + 120; ntr += 1
        st = min(bal, 0.005476 * bal0 * (2.155 ** rung))
        if win: bal += PAY * st; streak = 0; rung = 0; bal0 = bal
        else:
            bal -= st; streak += 1; rung += 1
            if streak >= 6: kills += 1; streak = 0; rung = 0; bal0 = bal
    return ntr, kills, bal

def run(name, decider, learner):
    taken, tail, all_picks = [], [], []
    for s in sigs:
        z = np.array([ (s[f]-mu[f])/sd[f] for f in FEATS ])
        take = decider(s, z)
        if take:
            taken.append(s['win'])
            if s['t'] >= late: tail.append(s['win'])
            all_picks.append((s['t'], s['win']))
        learner(s, z)                                            # always learn (score every signal live too)
    ntr, kills, bal = replay(all_picks)
    n, w = len(taken), sum(taken)
    nt, wt = len(tail), sum(tail)
    print(f"  {name:34s} WR {100*w/max(n,1):5.2f}% n={n} ({n/days:.0f}/d) · tail40 {100*wt/max(nt,1):5.2f}% (n={nt}) · replay {ntr}tr {kills} kills x{bal:.2f}")

print(f"prequential on live-gated stream: {len(sigs)} sigs, {days}d, BE 53.10%\n")
run('take-all (baseline)', lambda s, z: True, lambda s, z: None)

# A) online SGD logistic — warm 1500 sigs, then gate at adaptive score quantile
for keep in (0.6, 0.4):
    w = np.zeros(len(FEATS)); b = 0.0; lr = 0.02; seen = []; state = {'i': 0}
    scores_hist = []
    def deciderA(s, z, keep=keep):
        p = 1/(1+np.exp(-(z @ w + b)))
        scores_hist.append(p)
        if state['i'] < 1500: return True
        thr = np.quantile(scores_hist[-2000:], 1-keep)
        return p >= thr
    def learnerA(s, z):
        global b
        p = 1/(1+np.exp(-(z @ w + b))); g = p - s['win']
        w[:] -= lr * (g * z + 0.001 * w); b -= lr * g
        state['i'] += 1
    run(f'A online-SGD keep {int(keep*100)}%', deciderA, learnerA)

# B) per-asset rolling WR selector — skip assets whose recent signal WR is cold
for (minN, thr) in ((15, 0.45), (15, 0.50), (30, 0.50)):
    hist = {}
    def deciderB(s, z, minN=minN, thr=thr):
        h = hist.get(s['asset'], [])
        if len(h) < minN: return True
        return (sum(h)/len(h)) >= thr
    def learnerB(s, z):
        h = hist.setdefault(s['asset'], []); h.append(s['win'])
        if len(h) > 40: h.pop(0)
    run(f'B asset-WR40 n>={minN} thr {thr:.2f}', deciderB, learnerB)

# C) combined: SGD keep60 AND asset not cold
histC = {}; wC = np.zeros(len(FEATS)); bC = 0.0; stateC = {'i': 0}; shC = []
def deciderC(s, z):
    h = histC.get(s['asset'], [])
    if len(h) >= 15 and sum(h)/len(h) < 0.45: return False
    p = 1/(1+np.exp(-(z @ wC + bC))); shC.append(p)
    if stateC['i'] < 1500: return True
    return p >= np.quantile(shC[-2000:], 0.4)
def learnerC(s, z):
    global bC
    h = histC.setdefault(s['asset'], []); h.append(s['win'])
    if len(h) > 40: h.pop(0)
    p = 1/(1+np.exp(-(z @ wC + bC))); g = p - s['win']
    wC[:] -= 0.02 * (g * z + 0.001 * wC); bC -= 0.02 * g
    stateC['i'] += 1
run('C combined (SGD60 + asset>=45%)', deciderC, learnerC)

# D) DIRECTION-DECIDING variants (user goal ext 2026-07-05): follow rule dir if p>=0.5, REVERSE if p<0.5.
# Effective win = win if follow else (1-win). Conviction |p-0.5| gates frequency (keep top X by strength).
for keep in (1.0, 0.6, 0.4, 0.2):
    wD = np.zeros(len(FEATS)); bD = 0.0; stD = {'i': 0}; shD = []
    picksD = []; takenD = []; tailD = []
    for s in sigs:
        z = np.array([(s[f]-mu[f])/sd[f] for f in FEATS])
        p = 1/(1+np.exp(-(z @ wD + bD)))
        strength = max(p, 1-p); shD.append(strength)
        take = True
        if keep < 1.0 and stD['i'] >= 1500:
            take = strength >= np.quantile(shD[-2000:], 1-keep)
        if take:
            eff = s['win'] if p >= 0.5 else 1 - s['win']
            takenD.append(eff)
            if s['t'] >= late: tailD.append(eff)
            picksD.append((s['t'], eff))
        g = p - s['win']
        wD -= 0.02*(g*z + 0.001*wD); bD -= 0.02*g
        stD['i'] += 1
    ntr, kills, bal = replay(picksD)
    n, w = len(takenD), sum(takenD); nt, wt = len(tailD), sum(tailD)
    flips = sum(1 for _ in [1])  # count below
    print(f"  D follow/flip keep {int(keep*100):3d}%           WR {100*w/max(n,1):5.2f}% n={n} ({n/days:.0f}/d) · tail40 {100*wt/max(nt,1):5.2f}% (n={nt}) · replay {ntr}tr {kills} kills x{bal:.2f}")
