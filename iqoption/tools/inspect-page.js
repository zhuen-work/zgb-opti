// One-off diagnostic: connect to the running debug Chrome (CDP 9222) and report the page state — URL, title,
// login-form presence, visible error banners, and whether an IQ session/auth cookie exists. Read-only.
const { chromium } = require('playwright-core');
(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 20000 });
  const ctx = b.contexts()[0];
  const page = ctx.pages()[0];
  console.log('URL  :', page.url());
  console.log('TITLE:', await page.title().catch(e => '(err ' + e.message + ')'));
  const info = await page.evaluate(() => {
    const r = {};
    r.hasPwd = !!document.querySelector('input[type=password]');
    r.hasEmail = !!document.querySelector('input[type=email], input[name=email], input[name=identifier]');
    r.btns = [...document.querySelectorAll('button')].map(x => x.innerText.trim()).filter(Boolean).slice(0, 6);
    r.bodyText = (document.body.innerText || '').slice(0, 500).replace(/\n+/g, ' | ');
    const errs = [...document.querySelectorAll('[class*=error], [class*=alert], [role=alert]')].map(e => e.innerText.trim()).filter(Boolean).slice(0, 5);
    r.errors = errs;
    return r;
  }).catch(e => ({ evalErr: e.message }));
  console.log('LOGIN FORM:', info.hasEmail ? 'EMAIL field present' : 'no email field', '·', info.hasPwd ? 'PASSWORD field present' : 'no password field');
  if (info.btns) console.log('BUTTONS  :', JSON.stringify(info.btns));
  console.log('PAGE TEXT:', info.bodyText);
  if (info.errors && info.errors.length) console.log('BANNERS  :', JSON.stringify(info.errors));
  if (info.evalErr) console.log('EVAL ERR :', info.evalErr);
  const cookies = await ctx.cookies('https://iqoption.com').catch(() => []);
  const names = cookies.map(c => c.name);
  console.log('COOKIES  :', names.length, 'total · session/auth:', names.filter(n => /ssid|token|auth|session/i.test(n)).join(',') || 'NONE FOUND');
  await b.close().catch(() => {});
})().catch(e => console.log('FATAL', e.message));
