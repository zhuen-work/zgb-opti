// Read-only helper: launch just the debug Chrome on traderoom (no autotrader) so backtests can fetch candle
// history. Detached so it survives the spawning shell. Use tools/launch-stack.js --kill to close it after.
const { spawn } = require('child_process');
const fs = require('fs');
const path = require('path');
const CHROME = 'C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe';
const PROFILE = 'D:\\portable\\data\\chrome-iq-debug-profile';
// Mark profile cleanly-exited (user 2026-06-23): no "Restore pages?" bubble AND no silent session-restore that duplicates the traderoom tab.
try { const pf = path.join(PROFILE, 'Default', 'Preferences'); if (fs.existsSync(pf)) { const j = JSON.parse(fs.readFileSync(pf,'utf8')); j.profile = j.profile||{}; j.profile.exit_type='Normal'; j.profile.exited_cleanly=true; fs.writeFileSync(pf, JSON.stringify(j)); } } catch (e) {}
spawn(CHROME, ['--remote-debugging-port=9222', `--user-data-dir=${PROFILE}`, '--no-first-run', '--no-default-browser-check', '--disable-background-timer-throttling', '--disable-session-crashed-bubble', 'https://iqoption.com/traderoom'], { detached: true, stdio: 'ignore' }).unref();
console.log('debug Chrome spawned (detached) → traderoom');
