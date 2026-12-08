// Reports the delta of current cumulative stats vs a frozen baseline — used to track per-phase
// performance after a confluence-tightening upgrade. Reads:
//   logs/system-stats.json                                — current cumulative
//   logs/baselines/<name>.json                            — baseline snapshot
//   logs/asset-stats.json + logs/baselines/<name>-assets.json — per-asset cumulative + baseline
//
// Usage:
//   node tools/phase-delta.js                                  # auto-picks newest baseline pair
//   node tools/phase-delta.js pre-phase1-2026-06-02            # specific baseline name (without .json)
const fs = require('fs');
const path = require('path');

const BASELINE_DIR = path.join(__dirname, '..', 'logs', 'baselines');
const CUR_SYS = path.join(__dirname, '..', 'logs', 'system-stats.json');
const CUR_AST = path.join(__dirname, '..', 'logs', 'asset-stats.json');

function readJson(p, fallback) { try { return JSON.parse(fs.readFileSync(p, 'utf8')); } catch (_) { return fallback; } }

let name = process.argv[2];
if (!name) {
  const files = fs.readdirSync(BASELINE_DIR).filter(f => /^pre-phase\d+-\d{4}-\d{2}-\d{2}\.json$/.test(f)).sort();
  if (!files.length) { console.error('no baseline files found in', BASELINE_DIR); process.exit(1); }
  name = files[files.length - 1].replace(/\.json$/, '');
}

const baseSys = readJson(path.join(BASELINE_DIR, name + '.json'), null);
if (!baseSys) { console.error('missing baseline:', name); process.exit(1); }
const baseAst = readJson(path.join(BASELINE_DIR, name.replace('phase', 'phase').replace(/(-\d{4}-\d{2}-\d{2})$/, '-assets$1') + '.json'), {});
const curSys = readJson(CUR_SYS, null);
const curAst = readJson(CUR_AST, {});
if (!curSys) { console.error('missing current system-stats.json'); process.exit(1); }

const wr = (W, L) => { const n = W + L; return n ? (W / n * 100).toFixed(1) + '%' : 'n/a'; };

// System-level delta
const dW = curSys.W - baseSys.W;
const dL = curSys.L - baseSys.L;
const dT = (curSys.T || 0) - (baseSys.T || 0);
const dPnl = (curSys.pnl || 0) - (baseSys.pnl || 0);
const phaseN = dW + dL + dT;

console.log('================ PHASE DELTA REPORT ================');
console.log(`Baseline:      ${name}`);
console.log(`Baseline n:    ${baseSys.W + baseSys.L + (baseSys.T||0)}  (${baseSys.W}W/${baseSys.L}L · ${wr(baseSys.W, baseSys.L)} · pnl $${(baseSys.pnl||0).toFixed(2)})`);
console.log(`Current n:     ${curSys.W + curSys.L + (curSys.T||0)}  (${curSys.W}W/${curSys.L}L · ${wr(curSys.W, curSys.L)} · pnl $${(curSys.pnl||0).toFixed(2)})`);
console.log('');
console.log(`PHASE DELTA:   ${phaseN} trades  (${dW}W/${dL}L · ${wr(dW, dL)} · pnl ${dPnl >= 0 ? '+' : ''}$${dPnl.toFixed(2)})`);

const baseWR = baseSys.W + baseSys.L ? baseSys.W / (baseSys.W + baseSys.L) : 0;
if (dW + dL > 0) {
  const deltaWR = dW / (dW + dL);
  const swing = ((deltaWR - baseWR) * 100).toFixed(1);
  console.log(`WINRATE SWING: ${(baseWR*100).toFixed(1)}% → ${(deltaWR*100).toFixed(1)}%  (${swing >= 0 ? '+' : ''}${swing} pp)`);
} else {
  console.log(`WINRATE SWING: no phase trades yet (baseline ${(baseWR*100).toFixed(1)}%)`);
}

// Direction delta
const bd = baseSys.byDir || { HIGHER: { W:0,L:0,pnl:0 }, LOWER: { W:0,L:0,pnl:0 } };
const cd = curSys.byDir || { HIGHER: { W:0,L:0,pnl:0 }, LOWER: { W:0,L:0,pnl:0 } };
console.log('');
console.log('By direction (PHASE delta):');
['HIGHER','LOWER'].forEach(dir => {
  const dWd = (cd[dir].W||0) - (bd[dir].W||0);
  const dLd = (cd[dir].L||0) - (bd[dir].L||0);
  const dPd = ((cd[dir].pnl||0) - (bd[dir].pnl||0));
  console.log(`  ${dir.padEnd(7)} ${dWd}W/${dLd}L (${wr(dWd, dLd)}) pnl ${dPd >= 0 ? '+' : ''}$${dPd.toFixed(2)}`);
});

// Per-asset delta
console.log('');
console.log('Per-asset (PHASE delta, sorted by winrate desc):');
const assetRows = [];
const allAssets = new Set([...Object.keys(curAst), ...Object.keys(baseAst)]);
for (const a of allAssets) {
  const c = curAst[a] || { W:0, L:0, T:0, pnl:0 };
  const b = baseAst[a] || { W:0, L:0, T:0, pnl:0 };
  const dW = c.W - b.W, dL = c.L - b.L, dP = (c.pnl||0) - (b.pnl||0);
  if (dW + dL + (c.T - (b.T||0)) === 0) continue;
  const n = dW + dL;
  assetRows.push({ a, dW, dL, n, wr: n ? dW/n : 0, dP });
}
assetRows.sort((x,y) => y.wr - x.wr);
for (const r of assetRows) {
  console.log(`  ${r.a.padEnd(14)} ${r.dW}W/${r.dL}L (${wr(r.dW, r.dL).padStart(6)}) pnl ${r.dP >= 0 ? '+' : ''}$${r.dP.toFixed(2)}`);
}
console.log('====================================================');
