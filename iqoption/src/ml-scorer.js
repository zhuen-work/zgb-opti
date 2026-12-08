// ML meta-labeler — live online-learning take/skip layer for FCB wick-break (2026-07-05).
//
// WHAT IT IS: a logistic model over 26 market-condition features, scored on every gated signal.
// It decides take/skip via (a) an adaptive score threshold (keep top ML_KEEP of recent scores)
// and (b) a per-asset cold gate (skip assets whose recent labeled signal WR is cold). It LEARNS
// online: every signal — taken or skipped — is self-labeled from the feed one candle later and
// fed back as an SGD step, so it adapts continuously (~600+ labels/day, not just traded results).
//
// HONEST EXPECTATION (backtest/ml-train.py + ml-online.py, 21.4k sigs, strict time-split):
// no configuration predicts win/loss OOS (AUC ~0.50); the validated value is KILL-RATE reduction
// via selective frequency (prequential replay: 48 → 24 kills at keep 40%, WR unchanged). Treat it
// as a survival layer that also keeps learning in case regimes ever become predictable.
//
// State: logs/ml-state.json (seeded by backtest/ml-seed.py from 15d/13.8k-signal prequential run;
// live updates persisted, throttled). Model math must stay in lockstep with backtest/ml-online.py.
'use strict';
const fs = require('fs');
const path = require('path');

const SCORE_BUF_MAX = 2000;   // adaptive-threshold window (matches prequential eval)
const ASSET_HIST_MAX = 40;    // per-asset rolling outcome window
const ASSET_MIN_N = 15;       // cold gate needs this many labeled outcomes
const ASSET_COLD_WR = 0.45;   // skip asset while rolling WR < this (validated: mildest, non-harmful)
const PERSIST_MS = 60000;
// FOLLOW vs REVERSE (user goal ext 2026-07-05): the model scores the rule direction; p < FLIP_BAND means it
// expects the rule dir to LOSE → a reversal candidate. Backtest verdict: flipping loses at EVERY conviction
// band (48.2-49.3% vs following 50.3-50.8% — the rule's small edge is directional), so reversal is
// EVIDENCE-GATED: shadow-track the flip-side outcome of every flip-band signal (self-labeled); only take
// live reversals while the rolling shadow flip WR over the last FLIP_HIST_MAX clears breakeven (53%).
const FLIP_BAND = 0.42;       // p below this = reversal candidate (highest-conviction band)
const FLIP_HIST_MAX = 300;    // rolling shadow window of flip-band outcomes
const FLIP_MIN_N = 150;       // need this many before reversal can arm
const FLIP_ARM_WR = 0.53;     // shadow flip WR must exceed breakeven to arm live reversals

let S = null;                 // loaded state
let statePath = null;
let lastPersist = 0;
let keep = 0.4;               // ML_KEEP (flat fallback)
let keepRungs = null;         // RUNG-AWARE keep (2026-07-09, rf-ml-rung-policy-bt.js): [rung0, rung1, rung2, rung3+] score
                              // quantiles — the deeper the martingale rung (more $ at risk), the stricter the gate.
                              // Replay: .5/.25/.12/.06 = 8 ladder deaths vs 19 flat over the same 7d stream, WR 52.4 vs 51.4;
                              // the loose-at-depth control was WORSE (21) — real selection, not slower trading.
let shadow = false;
const RUNG_HIST_MAX = 200;    // per-rung rolling trade-outcome window (adaptation + visibility)
const RUNG_COLD_WR = 0.45;    // a rung performing below this over >=20 outcomes auto-HALVES its keep until it recovers
const RUNG_COLD_N = 20;

function init(logsDir, opts) {
  keep = Math.min(0.95, Math.max(0.05, Number((opts && opts.keep) || 0.4)));
  keepRungs = null;
  if (opts && opts.keepRungs) {
    const a = String(opts.keepRungs).split(',').map(Number).filter(x => x > 0 && x <= 1);
    if (a.length >= 2) keepRungs = a;
  }
  shadow = !!(opts && opts.shadow);
  const file = (opts && opts.file) || 'ml-state.json';   // per-strategy state (run-follow: ml-state-rf.json, 2026-07-08)
  statePath = path.join(logsDir, file);
  try { S = JSON.parse(fs.readFileSync(statePath, 'utf8')); }
  catch (e) { S = null; return { ok: false, err: file + ' missing/unreadable: ' + e.message }; }
  if (!S.w || !S.feats || !S.mu || !S.sd) { const err = file + ' malformed'; S = null; return { ok: false, err }; }
  S.scores = S.scores || []; S.assets = S.assets || {}; S.liveSeen = S.liveSeen || 0; S.flipHist = S.flipHist || [];
  S.rungWins = S.rungWins || {};   // {rung: [0/1,...]} — actual trade outcomes by ladder rung
  return { ok: true, feats: S.feats.length, seen: S.seen, liveSeen: S.liveSeen, keep, keepRungs, shadow };
}

const active = () => S != null;

// feats: object keyed by feature name (built in evalAssetFCBWick). Returns z-vector or null.
function zvec(feats) {
  const z = new Array(S.feats.length);
  for (let i = 0; i < S.feats.length; i++) {
    const v = feats[S.feats[i]];
    if (v == null || !isFinite(v)) return null;
    z[i] = (v - S.mu[i]) / S.sd[i];
  }
  return z;
}

function score(feats) {
  if (!S) return null;
  const z = zvec(feats); if (!z) return null;
  let a = S.b;
  for (let i = 0; i < z.length; i++) a += S.w[i] * z[i];
  return { p: 1 / (1 + Math.exp(-a)), z };
}

function threshold(keepQ) {
  if (!S || S.scores.length < 200) return null;      // not enough distribution → no score gate
  const q = keepQ != null ? keepQ : keep;
  const a = S.scores.slice(-SCORE_BUF_MAX).slice().sort((x, y) => x - y);
  return a[Math.min(a.length - 1, Math.floor(a.length * (1 - q)))];
}

// effective keep for a ladder rung: rung-aware array (last entry covers deeper rungs) + adaptive tighten —
// a rung whose rolling trade WR has gone cold gets HALF its keep until outcomes recover. Learns as it trades.
let keepScale = 1;   // stream-weakness multiplier (autotrader sets 0.5 while the label stream is in the soft band)
function setKeepScale(s) { keepScale = Math.min(1, Math.max(0.1, Number(s) || 1)); }
function keepFor(rung) {
  let q = keepRungs ? keepRungs[Math.min(rung || 0, keepRungs.length - 1)] : keep;
  const h = S && S.rungWins && S.rungWins[String(Math.min(rung || 0, 3))];
  if (h && h.length >= RUNG_COLD_N && h.reduce((a, b) => a + b, 0) / h.length < RUNG_COLD_WR) q = q / 2;
  return Math.max(0.03, q * keepScale);
}

// Is live reversal armed? Only when the shadow record of flip-band outcomes clears breakeven.
function flipArmed() {
  if (!S || S.flipHist.length < FLIP_MIN_N) return false;
  return S.flipHist.reduce((a, b) => a + b, 0) / S.flipHist.length > FLIP_ARM_WR;
}

// Decide take/skip + follow/reverse for a signal. Always records the score (threshold adapts on everything seen).
// action: 'follow' = trade the rule direction (continuation) · 'flip' = trade AGAINST it (reversal; evidence-armed only).
function decide(assetId, feats, rung) {
  if (!S) return { take: true, action: 'follow', reason: 'ml-off' };
  const sc = score(feats);
  if (!sc) return { take: true, action: 'follow', reason: 'feats-null' };  // can't judge → rule already passed hand gates
  S.scores.push(Number(sc.p.toFixed(6)));
  if (S.scores.length > SCORE_BUF_MAX * 2) S.scores = S.scores.slice(-SCORE_BUF_MAX);
  const h = S.assets[String(assetId)] || [];
  const wr = h.length ? h.reduce((a, b) => a + b, 0) / h.length : null;
  const cold = h.length >= ASSET_MIN_N && wr < ASSET_COLD_WR;
  const kEff = keepFor(rung);
  const thr = threshold(kEff);
  const low = thr != null && sc.p < thr;
  const flip = sc.p < FLIP_BAND && flipArmed();                 // reversal: confident-against + evidence bar met
  const take = shadow || flip || (!cold && !low);               // an armed reversal overrides the low-score skip
  const action = flip ? 'flip' : 'follow';
  const reason = flip ? `REVERSAL p${sc.p.toFixed(3)}<${FLIP_BAND} + shadow-armed` : cold ? `asset-cold wr${(wr * 100).toFixed(0)}%/${h.length}` : low ? `score ${sc.p.toFixed(3)}<thr ${thr.toFixed(3)}${rung>0?` (rung${rung} keep${Math.round(keepFor(rung)*100)}%)`:''}` : 'ok';
  return { take, action, p: sc.p, thr, wr, n: h.length, cold, low, shadow, reason };
}

// Record an ACTUAL trade outcome at a ladder rung (called from resolve()) — feeds the adaptive rung tightener.
function observeRung(rung, win) {
  if (!S) return;
  const k = String(Math.min(rung || 0, 3));
  const h = S.rungWins[k] || (S.rungWins[k] = []);
  h.push(win ? 1 : 0); if (h.length > RUNG_HIST_MAX) h.shift();
}

// Online SGD update from a self-labeled outcome (win: 0/1 in the RULE direction). decideP = score at
// decision time; flip-band signals also feed the reversal shadow record (flip outcome = 1 - win).
function observe(assetId, feats, win, decideP) {
  if (!S) return;
  const sc = score(feats); if (!sc) return;
  if (decideP != null && decideP < FLIP_BAND) {
    S.flipHist.push(win ? 0 : 1);
    if (S.flipHist.length > FLIP_HIST_MAX) S.flipHist.shift();
  }
  const g = sc.p - win;
  for (let i = 0; i < S.w.length; i++) S.w[i] -= S.lr * (g * sc.z[i] + S.l2 * S.w[i]);
  S.b -= S.lr * g;
  const k = String(assetId);
  const h = S.assets[k] || (S.assets[k] = []);
  h.push(win ? 1 : 0); if (h.length > ASSET_HIST_MAX) h.shift();
  S.seen++; S.liveSeen++;
  const now = Date.now();
  if (now - lastPersist > PERSIST_MS) { lastPersist = now; persist(); }
}

function persist() {
  if (!S || !statePath) return;
  try { fs.writeFileSync(statePath, JSON.stringify(S)); } catch (_) {}
}

function stats() {
  if (!S) return null;
  const thr = threshold();
  const coldAssets = Object.entries(S.assets)
    .filter(([, h]) => h.length >= ASSET_MIN_N && h.reduce((a, b) => a + b, 0) / h.length < ASSET_COLD_WR)
    .map(([k]) => k);
  const fn = S.flipHist.length;
  const fwr = fn ? S.flipHist.reduce((a, b) => a + b, 0) / fn : null;
  const rungs = {};
  for (const [k, h] of Object.entries(S.rungWins || {})) if (h.length) rungs[k] = { n: h.length, wr: h.reduce((a, b) => a + b, 0) / h.length, keep: keepFor(+k) };
  return { seen: S.seen, liveSeen: S.liveSeen, thr, keep, keepRungs, shadow, coldAssets, rungs,
           flip: { n: fn, wr: fwr, armed: flipArmed() } };
}

module.exports = { init, active, decide, observe, observeRung, setKeepScale, persist, stats };
