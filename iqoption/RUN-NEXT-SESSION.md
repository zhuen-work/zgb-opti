# iqoption autotrader — run on another laptop (handoff 2026-06-25)

Everything to run the bot lives under `D:\portable`. This file = the **current launch command + config + prerequisites** so a fresh laptop can pick up future sessions.

## Current live state (as of 2026-06-25 ~15:21 MYT)
- **Balance: $1087.34** (live account, IQ Option) · streak 0 (flat)
- Last target hit: $1087. Bot + Chrome are torn down (nothing running).

## Prerequisites on the NEW laptop
1. **Node.js 18+** on PATH (this laptop ran v25.8.0). Launchers call `node` directly.
2. **Google Chrome** installed at `C:\Program Files\Google\Chrome\Application\chrome.exe`.
   - That path is HARD-CODED as `CHROME` in `tools/launch-stack.js` and `tools/launch-chrome-only.js`. If Chrome is elsewhere on the new machine, edit the `CHROME` const in both.
3. **`node_modules`** — already present on D: (~24M, mainly `playwright-core`). If it's missing/corrupt after the move, run `npm install` in `D:\portable\repo\zgb-opti\iqoption`.
4. **Telegram config** — `D:/portable/config/telegram.env` (already on D:). Optional; only for TG pings.
5. **Chrome debug profile** — `D:\portable\data\chrome-iq-debug-profile` (logged-in IQ session). Already on D:. If IQ login expired, log in once in the debug Chrome.

> If `D:` is a portable/external drive, just plug it into the new laptop and meet 1–2 above. If it's a fixed drive, copy the whole `D:\portable` tree over.

## CANONICAL LAUNCH COMMAND (current config — "loosen+recover combo", run in Git Bash)
```
cd /d/portable/repo/zgb-opti/iqoption && rm -f logs/autotrader.lock && \
ACCOUNT=live MART_MODE=L7 STRATEGY=combo LEAD=1 REFRESH_IDLE_MIN=3 \
STRAT_PREFER=BB BODY_PREFER=5,10 SIG_BR_MIN=0.5 PRIOR_BR_MAX=0.66 \
TARGET_BAL=<TARGET> SESSION_END_GUARD=0 BB_K=1.5 PAYOUT_SORT=0 RANDOM_TIEBREAK=1 \
BB_RUN_MIN=3 BB_RUN_MAX=3 SEQ0_NO_RETRY=1 SEQ0_RETRY_MAX=1 BB_EXPAND=0 BB_MIN_WIDTH=0 \
LS_PAUSE_AT=3 KILL_AT_LOSS=auto BB_K_EXHAUST=3 BODY_RATIO_MIN=2 BODY_RATIO_MAX=15 \
MIDBB_BODY_MIN=2 MIDBB_BODY_MAX=15 BODY_N=2 \
IQOPTION_TG_ENV=D:/portable/config/telegram.env node tools/launch-stack.js
```
- **FRESH launch** (new session, streak 0): use as-is.
- **RESUME** (continue a loss-ladder after a stop/pause): add `RESUME=1`.
- Run with the launcher in the background; it brings up debug Chrome → gates on login+WS+9/9 candle seed → spawns autotrader + recovery-watch, and exits with the autotrader's code.

## Config explained (what each knob does)
- `MART_MODE=L7` — 7-level martingale (UNIT 0.01369, MULT 2.155, all-in@6, wipe@7). `KILL_AT_LOSS=auto` → hard-stop at streak 6 (before all-in).
- `STRATEGY=combo` — BB+MidBB. Each fill tagged `[BB]`/`[MBB]`. `STRAT_PREFER=BB` prefers the BB leg on a tie (BB > MidBB in recent data).
- Entry: `BB_K=1.5` floor, `BB_K_EXHAUST=3` cap → breakout 1.5–3σ from SMA20. `run 3-3` (exactly 3 same-colour candles).
- Body gate `BODY_RATIO_MIN=2 BODY_RATIO_MAX=15` (BB) + `MIDBB_BODY_MIN/MAX=2/15` (MidBB) → signal body 2–15× the prior candle's body (BODY_N=2).
- `BODY_PREFER=5,10` — on a same-tick tie, prefer the FATTEST body (top selection key).
- **Candle-type gate** `SIG_BR_MIN=0.5 PRIOR_BR_MAX=0.66` — signal candle body/range >0.5 (solid, not wicked) AND prior candle body/range ≤0.66 (not full/indecisive).
- `LS_PAUSE_AT=3` — bot self-ends at a 3-loss streak (outer loop does a 15-min cooldown then RESUME). `LEAD=1` (evaluate/place 1s before candle close). `REFRESH_IDLE_MIN=3` (reload page after 3 min flat-idle, not after every trade).
- 9-asset roster is in `src/autotrader.js` `ASSETS` — keep all 9 panels OPEN in the traderoom (several feeds linger when their panel is closed).

## Driving the outer loop (rest/relaunch/teardown cadence)
Full spec: `D:\portable\repo\zgb-opti\_memory\reference_autoloop_to_target_workflow.md`. Key rules tuned this session:
- **Streak-0 soft end** (45-min cap / MAX_WINS) → 15-min REST → relaunch.
- **LS_PAUSE@3** → 15-min cooldown → RESUME (preserve ladder). Ride every recovery to flat or kill@6; never abandon the loop mid-recovery.
- **DANGER-RECOVERY** (a win clears streak ≥4) → 30-min cooldown + close Chrome → relaunch.
- **Maintenance window ~15:45–17:15 MYT** — market dry; pause + fully close (Chrome too); ladder persists via RESUME, pick up after. `--force` overrides launch-stack's refusal.
- **On TARGET hit** (bal ≥ TARGET) → full teardown INCLUDING close Chrome.
- Stop vs kill: "stop" = leave Chrome up; "end"/"kill" = close everything.

## Backtesting (read-only, while flat)
`node tools/launch-chrome-only.js` to bring up debug Chrome, then run any `backtest/*.js` (they hook the live WS to fetch candle history). Today's analysis scripts: `today-gate-sensitivity.js`, `today-candletype-bt.js`, `today-loosen-bt.js`, `otc88-rank.js`. Close Chrome after.

Created by Zee
