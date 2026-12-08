// One-shot DOM probe: find chart-cell-like wrappers in IQ Option traderoom.
// Logs sizeable non-canvas elements with class hints, deduped.
const { chromium } = require('playwright-core');
const fs = require('fs');
const OUT = 'C:\\Users\\Zhu-En\\zgb-opti\\iqoption\\logs\\probe-dom.out';
const writeOut = (s) => { try { fs.appendFileSync(OUT, s + '\n'); } catch (_) {} };
try { fs.writeFileSync(OUT, ''); } catch (_) {}
const origLog = console.log;
console.log = (...a) => { origLog(...a); writeOut(a.map(String).join(' ')); };
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 30000 });
  const page = b.contexts().flatMap(c => c.pages()).find(p => /traderoom/i.test(p.url()));
  if (!page) { console.log('no traderoom page'); process.exit(1); }

  const hits = await page.evaluate(() => {
    const all = document.querySelectorAll('*');
    const out = [];
    for (const el of all) {
      const r = el.getBoundingClientRect();
      if (r.width < 100 || r.width > 1200) continue;
      if (r.height < 80 || r.height > 700) continue;
      const cls = (el.className && el.className.toString ? el.className.toString() : '') || '';
      const id = el.id || '';
      const dataTest = el.getAttribute('data-test-id') || el.getAttribute('data-testid') || '';
      // bias toward chart-related markers
      const keyHint = (cls + ' ' + id + ' ' + dataTest).toLowerCase();
      const isInteresting = /chart|tab|trade|cell|tile|widget/.test(keyHint);
      out.push({
        tag: el.tagName.toLowerCase(),
        x: Math.round(r.left), y: Math.round(r.top),
        w: Math.round(r.width), h: Math.round(r.height),
        cls: cls.slice(0, 80), id: id.slice(0, 40), dataTest, interesting: isInteresting,
      });
    }
    // dedup by position
    const dedup = [];
    for (const s of out) {
      if (!dedup.find(d => Math.abs(d.x - s.x) < 10 && Math.abs(d.y - s.y) < 10 && Math.abs(d.w - s.w) < 10 && Math.abs(d.h - s.h) < 10)) dedup.push(s);
    }
    // sort by interesting then position
    dedup.sort((a, b) => (b.interesting - a.interesting) || (a.y - b.y) || (a.x - b.x));
    return dedup;
  });

  console.log(`viewport: ${await page.evaluate(() => `${innerWidth}x${innerHeight}`)}`);
  console.log(`${hits.length} candidate elements (sizeable divs/sections):`);
  for (const h of hits.slice(0, 50)) {
    const star = h.interesting ? '*' : ' ';
    console.log(`${star} <${h.tag}> ${String(h.w).padStart(4)}x${String(h.h).padStart(4)} @ (${String(h.x).padStart(4)},${String(h.y).padStart(4)})  cls="${h.cls}"  id="${h.id}"  dt="${h.dataTest}"`);
  }
})().catch(e => { console.log('ERR ' + e.message); process.exit(1); });
