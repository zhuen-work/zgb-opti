const { chromium } = require('playwright-core');
const fs = require('fs');

// ---- config ----
// Martingale mode:
//   L5 — 5 levels, all-in 5th, base=2.56% of bal, MULT=2.15 (projected ladder sums to exact 100% bal; recovery breakeven at 87% payout)
//   L6 — 6 levels, all-in 6th, base=1.17% of bal, MULT=2.1525 (projected sum 99.96% ≈ exact 100%; per-step breakeven at 86.77%, more cushion than L5)
// L5: steps every $2.5 (TIER=2.5). L6: steps every $2.5 too as of 2026-06-02 (was $10) — finer granularity at in-between balances; identical to original L6 at $10 multiples.
const MART_MODE = (process.env.MART_MODE || 'L6').toUpperCase();
// Strategy: two PB Stack variants — 3-candle combo UNION (R-G-R/G-R-G + G-G-R/R-R-G) + MA10-touch only + MA-stack separation gate + LEAD=5 entry.
// They differ only in WHICH moving averages must be stacked (the trend filter):
//   '10x20'    (default) = PB Stack 10x20    — stack m10 vs m20 only (looser). Best over 75 sliding windows: 47.7% WR, 13% wipe-rate, $122 median.
//   '10x20x60'           = PB Stack 10x20x60 — stack m10<m20<m60 (adds a 3rd MA at 60, changed from 30 per user 2026-06-07). Kept as an option.
//   Legacy aliases: 'stack3','stack','10x20x30' → 10x20x60.
// bb-breakout made default 2026-06-15 per user (best entry WR ~50.5% + tuned recovery config; 10x20 was 47.7%). Set STRATEGY=10x20 for the old PB Stack.
// NOTE: still BELOW the ~53.2% breakeven — least-fragile, not a proven edge.
const STRATEGY_RAW = (process.env.STRATEGY || 'bb-breakout').toLowerCase();
const STRATEGY =
  (STRATEGY_RAW==='combo'||STRATEGY_RAW==='bb+midbb'||STRATEGY_RAW==='midbb+bb'||STRATEGY_RAW==='both') ? 'combo' :
  (STRATEGY_RAW==='midbb-breakout'||STRATEGY_RAW==='midbb'||STRATEGY_RAW==='mid-bb'||STRATEGY_RAW==='midbbbreakout') ? 'midbb-breakout' :
  (STRATEGY_RAW==='fcb-wick'||STRATEGY_RAW==='wick'||STRATEGY_RAW==='fcbwick'||STRATEGY_RAW==='wick-break') ? 'fcb-wick' :
  (STRATEGY_RAW==='ma-pullback'||STRATEGY_RAW==='ma1020'||STRATEGY_RAW==='mapb'||STRATEGY_RAW==='ma-pb') ? 'ma-pullback' :
  (STRATEGY_RAW==='run-follow'||STRATEGY_RAW==='runfollow'||STRATEGY_RAW==='rf'||STRATEGY_RAW==='run3') ? 'run-follow' :
  (STRATEGY_RAW==='ha-streak'||STRATEGY_RAW==='hastreak'||STRATEGY_RAW==='ha'||STRATEGY_RAW==='heiken') ? 'ha-streak' :
  (STRATEGY_RAW==='fcb'||STRATEGY_RAW==='fractal'||STRATEGY_RAW==='fcb-breakout'||STRATEGY_RAW==='fractal-chaos') ? 'fcb' :
  (STRATEGY_RAW==='bb-breakout'||STRATEGY_RAW==='bb'||STRATEGY_RAW==='bbb'||STRATEGY_RAW==='breakout') ? 'bb-breakout' :
  (STRATEGY_RAW==='trend-catcher'||STRATEGY_RAW==='trend'||STRATEGY_RAW==='trendcatcher') ? 'trend-catcher' :
  (STRATEGY_RAW==='stack3'||STRATEGY_RAW==='stack'||STRATEGY_RAW==='10x20x30'||STRATEGY_RAW==='10x20x60') ? '10x20x60' :
  '10x20';
const STRATEGY_LABEL = STRATEGY==='run-follow' ? 'Run-Follow' : STRATEGY==='ha-streak' ? `HA-Streak${process.env.HA_N||3}` : STRATEGY==='fcb-wick' ? 'FCB Wick' : STRATEGY==='ma-pullback' ? 'MA10x20 Pullback' : (STRATEGY==='fcb'||process.env.FCB_GATE==='1') ? 'FCB' : process.env.MA3_GATE==='1' ? 'MA3' : STRATEGY==='combo' ? 'BB+MidBB' : STRATEGY==='midbb-breakout' ? 'MidBB Breakout' : STRATEGY==='bb-breakout' ? 'BB Breakout' : STRATEGY==='trend-catcher' ? 'Trend Catcher' : STRATEGY==='10x20x60' ? 'PB Stack 10x20x60' : 'PB Stack 10x20';  // MA3 label when MA3_GATE=1 (user 2026-06-28)
// MA10x20 Pullback (user 2026-07-06): SMA10/SMA20 on 1-min closes. Uptrend (MA10>MA20): the instant live price
// pulls back and TOUCHES MA10, enter HIGHER (mirror LOWER). BLITZ anytime-entry (enter at the touchpoint, not the
// candle boundary), 1-min expiry. Env: MAPB_FAST/MAPB_SLOW (default 10/20). Fires once per pullback (re-arms when
// price returns to the trend side of MA10). Blitz OTC roster only.
const MAPB = STRATEGY === 'ma-pullback';
const MAPB_FAST = Number(process.env.MAPB_FAST || 10);
const MAPB_SLOW = Number(process.env.MAPB_SLOW || 20);
const MAPB_SLOPE_LB = Number(process.env.MAPB_SLOPE_LB || 3);   // MA10 slope lookback (candles): MA10 must slope WITH the trade — up for HIGHER, down for LOWER (user 2026-07-07)
const MAPB_FLAT_MAX = Number(process.env.MAPB_FLAT_MAX || 0);   // if >0 (user 2026-07-07): require MA10 NEAR-FLAT (|slope| ≤ this many bps/candle) INSTEAD of sloping-with-trade — target range/consolidation pullbacks. 0 = off (slope-with-trade).
const MAPB_PSAR = process.env.MAPB_PSAR === '1';               // PSAR trend-confirm filter (user 2026-07-07): HIGHER only if Parabolic SAR is BULLISH (SAR below price / uptrend), LOWER only if SAR bearish. Confirms the pullback is within an intact trend.
const MAPB_MAX_TOUCH = Number(process.env.MAPB_MAX_TOUCH || 0);  // if >0 (user 2026-07-07): skip the entry if MAfast has ALREADY been touched more than this many times in the recent window — a repeatedly-tested level is likely to break, don't fade it again. 0 = off.
const MAPB_TOUCH_WIN = Number(process.env.MAPB_TOUCH_WIN || 20); // lookback (candles) for counting prior touches of MAfast
const MAPB_SLOPE = process.env.MAPB_SLOPE !== '0';             // MA-slope gate (default ON): MAfast must slope WITH the trade. MAPB_SLOPE=0 REMOVES it (user 2026-07-07) — enter on any touch regardless of MA slope.
const MAPB_REVERSE = process.env.MAPB_REVERSE === '1';         // REVERSE entry (user 2026-07-07): fade the pullback instead of continuing — flip HIGHER<->LOWER at the touch.
const MAPB_SLOW2 = Number(process.env.MAPB_SLOW2 || 60);        // MA60 — the 3rd (slowest) MA for the full-stack trend gate
const MAPB_MA60 = process.env.MAPB_MA60 !== '0';               // MA60 stack gate (user 2026-07-07, default ON): HIGHER needs MA10>MA20>MA60, LOWER needs MA10<MA20<MA60. Set MAPB_MA60=0 to disable.
// RUN-FOLLOW (2026-07-08, strategy research session): after RF_N consecutive same-colour CLOSED 1-min candles,
// enter WITH the run at the candle boundary (the instant the Nth closes), blitz expiry. Rationale: the 07-08
// tournament (19 strategies × 2 expiries on 7d of 10s OTC data + 15d/46-asset holdout) found NO signal above
// ~50.3% out of regime — run3-follow was the best survivor (51.1% recent regime, never <50 in any slice).
// The REAL levers wired around it: candle-BOUNDARY entry (live anytime-touch entries ran 41% — adverse selection;
// boundary entry is neutral), payout-first asset ranking (PAYOUT_SORT on + raised PAYOUT_MIN: BE 53.5%@87 → 52.9%@89),
// and survival config (L6 kill@auto — sim: ≈same P(hit target) as no-kill but keeps ~40% tail instead of $0).
const RF = STRATEGY === 'run-follow';
const RF_N = Number(process.env.RF_N || 3);                    // run length (candles)
const RF_FADE = process.env.RF_FADE === '1';                   // 1 = bet AGAINST the run (reversion variant; default follow)
const RF_BODY_CAP = Number(process.env.RF_BODY_CAP || 0);      // if >0: quiet-run gate — every run candle |body| ≤ cap × avg|body|(30). Regime-specific in backtest; default off.
const RF_LATE_SEC = Number(process.env.RF_LATE_SEC || 10);     // entry window after the boundary (s): later than this ≠ "next candle open" — skip
// HA-STREAK (user 2026-07-13, challenger scan): N consecutive same-colour HEIKEN-ASHI candles → follow at the boundary.
// HA smoothing absorbs the doji/noise breaks that end raw colour-runs, so it fires ~2.3× as often as run3 at a
// statistically-equal WR (50.5±0.4 on n=57k, IS/OOS stable) — the "out-volume the volume champion" play. STRATEGY=ha-streak.
const HA_N = Number(process.env.HA_N || 3);
const RF_FRESH_ONLY = process.env.RF_FRESH_ONLY === '1';       // day-1 review 2026-07-08: enter only on EXACT RF_N-runs (candle before the run must be opposite/doji) — extending re-fires ran 50.68% vs 51.50% fresh on the 7d cache
// TOUCH-ENTRY (user 2026-07-09, chart-spec'd): after the run completes, do NOT enter at the boundary — ARM the OPEN
// of the run's 2nd candle as a retrace level. RED run → enter LOWER when live price climbs back to touch it; GREEN
// run → enter HIGHER when price dips to touch it. Better entry on the same signal. Armed level expires after
// RF_TOUCH_TTL_SEC (default 10 min) or is replaced by the next fresh run on that asset.
const RF_TOUCH = process.env.RF_TOUCH === '1';
const RF_TOUCH_TTL = Number(process.env.RF_TOUCH_TTL_SEC || 600);
// PSAR-OPPOSED breakout gate (user 2026-07-09, chart-spec'd on the LUNA rung-3 win): the entry direction must BREAK
// the PSAR trend, not ride it — HIGHER requires SAR dots ABOVE price (bearish, about to flip), LOWER requires SAR
// BELOW (bullish). Catches run-breakouts out of an exhausted PSAR trend. (Note: gates on the RUN direction.)
const RF_PSAR_OPP = process.env.RF_PSAR_OPP === '1';
// MA10 directional gate (user 2026-07-11): only enter HIGHER when live price is ABOVE the 10-period SMA, LOWER only
// when BELOW (mirror). A momentum-alignment filter on the FINAL entry direction — the bet must agree with price's
// position relative to its 10-candle mean. MA10 is computed over the 10 CLOSED candles (forming candle excluded).
const RF_MA10_GATE = process.env.RF_MA10_GATE === '1';
// FCB BREAKOUT gate (user 2026-07-12): replace the PSAR gate — the run's 3rd (last) candle must close BEYOND the latest
// Fractal Chaos Band: HIGHER (green run) needs 3rd-candle close ABOVE the upper fractal band, LOWER needs close BELOW
// the lower band (mirror). Confirms the run is an actual breakout past the recent swing high/low. Uses FCB_LOOKBACK.
const RF_FCB_GATE = process.env.RF_FCB_GATE === '1';
// MACD momentum gate (user 2026-07-12): the entry direction must agree with MACD(12,26,9) histogram momentum —
// HIGHER (green run) needs hist > 0 (MACD line above signal / bullish), LOWER needs hist < 0 (mirror). Pair with -NoPsar.
const RF_MACD_GATE = process.env.RF_MACD_GATE === '1';
// POST-WIN SKIP (user 2026-07-12, from winner-cfg loss analysis): the trade right after a win is the weakest bucket
// (post-win WR 44.6% vs post-loss 56.6% — outcome anti-correlation). Skip N qualifying entries after each win.
const RF_POSTWIN_SKIP = Number(process.env.RF_POSTWIN_SKIP || 0);
// RF_REGIME_INVERT (2026-07-09; DEFAULT OFF again per user 2026-07-10 "disable that" — the 30-label stream reacts
// too slowly to catch the fast kill-streaks that matter, and backtest showed NO EDGE anyway: bt/rf-regime-invert-bt.js,
// "after-weak" next-follow ~49-52% = the 51.5% baseline, lost 17/18 configs, IS +0.18pp → OOS −0.20pp). Superseded
// by RF_STREAK_FLIP_AT (streak-triggered flip) below. Set env '1' / launcher -RegimeInvert to re-enable.
const RF_REGIME_INVERT = process.env.RF_REGIME_INVERT === '1';
// RF_STREAK_FLIP_AT (2026-07-10, "3 follow 3 inverse"): once the LOSS STREAK reaches this rung, enter AGAINST the
// run (inverse) for the recovery bets; a win resets the streak → back to following. On an L6 no-kill ladder,
// RF_STREAK_FLIP_AT=3 means rungs 0-2 follow, rungs 3-5 inverse. 0 = off. Reacts to actual trade outcomes (unlike
// the slow 30-label regime stream). ⚠️ streaks are ~iid — flipping after a loss cluster bets into mean-reversion;
// this is a forward-test, not a validated edge.
const RF_STREAK_FLIP_AT = Number(process.env.RF_STREAK_FLIP_AT || 0);
// RF_FLIP_SEQ (2026-07-10): named per-rung direction pattern across the martingale ladder (rung = loss-streak level,
// 0=base). FLIP = enter AGAINST the run (inverse); a WIN resets streak→0 → back to following. On L6 (rungs 0-5):
//   seq2 = follow,follow, FLIP,FLIP, follow,follow   (flip rungs {2,3})
//   seq3 = follow,follow,follow, FLIP,FLIP,FLIP       (flip rungs {3,4,5})  — same as RF_STREAK_FLIP_AT=3
// Forward-test only (streaks ~iid). Add named patterns to the map below as needed.
const RF_FLIP_SEQ = (process.env.RF_FLIP_SEQ || '').trim();
const RF_FLIP_RUNGS = RF_FLIP_SEQ === 'seq1' ? new Set([1, 3, 5])   // follow,flip,follow,flip (base rung 0 ALWAYS follows; only recovery rungs flip+alternate — flip odd rungs)
                    : RF_FLIP_SEQ === 'seq2' ? new Set([2, 3])
                    : RF_FLIP_SEQ === 'seq3' ? new Set([3, 4, 5])
                    : new Set();   // seq0 / '' → no flip rungs = pure follow
// SAME-ASSET HOLD recovery family (2026-07-11): after a loss, lock the losing ASSET and re-enter it each candle
// (martingale) until a win recovers. Named variants via RF_FLIP_SEQ:
//   seq1-flw     → re-enter the SAME (locked) direction every rung
//   seq1-alt     → ALTERNATE direction each rung (flip on odd rungs, locked dir on even)
//   -nw suffix   → NO WAIT (re-enter next candle); without it, WAIT 1 candle between re-entries
const RF_SEQ1_HOLD = /^seq1-(flw|alt)/.test(RF_FLIP_SEQ);
const RF_HOLD_MODE = RF_FLIP_SEQ.includes('alt') ? 'alt' : 'follow';                                   // recovery direction mode
const RF_HOLD_WAIT = RF_FLIP_SEQ.endsWith('-nw') ? 0 : (process.env.RF_HOLD_WAIT != null ? Number(process.env.RF_HOLD_WAIT) : 1);  // -nw = immediate; else wait 1 candle. Recovery fires when (currentCandle - lastEntryCandle) ≥ WAIT+1.
// RF_LEAD_ENTRY (2026-07-10, user): enter LEAD sec BEFORE the run's last candle closes (e.g. at the 59th second of
// the 3rd candle) instead of at the boundary AFTER it closes. The run's Nth member is the FORMING candle, judged by
// its live colour — so we commit ~1s early, before it fully confirms. Run = (RF_N-1) closed same-colour + forming
// same-colour. Placement is immediate (ANYTIME_ENTRY), so the option opens mid-candle and settles ~LEAD before the
// next candle closes; PAPER settlement keys off the entry candle's `from`, so it correctly compares c[N]→c[N+1] close.
const RF_LEAD_ENTRY = process.env.RF_LEAD_ENTRY === '1';
const RF_BLOCK = new Set((process.env.RF_BLOCKLIST || '').split(',').map(x=>x.trim()).filter(Boolean));  // asset NAMES to exclude from follow (day-1 review: HYPE-OTC is the one diagnostically anti-momentum asset — 48.8% same-colour — and went 0/4 live)
// NO-REPEAT ASSET (user 2026-07-12, winner-cfg loss analysis): don't re-enter the same asset as the immediately-
// previous placed trade — a fresh run right after a just-resolved trade on the same asset runs 40% WR vs 50.5% (exhaustion, not continuation).
const RF_NO_REPEAT = process.env.RF_NO_REPEAT === '1';
// RF-ML meta-gate (2026-07-08, backtest/rf-ml-seed.js): online logistic over 15 market-condition features, seeded
// from 24.3k prequential signals (7d cache). Honest verdict identical to FCB's: AUC 0.499 (no per-signal prediction);
// validated value = SURVIVAL — keep0.5+cold-asset replay: WR 50.86→51.84%, streak≥4 −37%, streak≥5 −30%. It ADAPTS
// live: SGD on every self-labeled signal, adaptive keep-threshold, per-asset cold gate (auto-benches HYPE-like
// assets), and an evidence-gated reversal that self-arms only if shadow flip WR clears 53%. State: ml-state-rf.json.
const RF_ML = process.env.RF_ML != null ? process.env.RF_ML === '1' : RF;   // default ON for run-follow; RF_ML=0 disables, ML_SHADOW=1 scores+learns without skipping
// STREAM-HEALTH GUARD (2026-07-09, after a 9-loss run 15:36-16:19 UTC): the self-label stream (ALL signals, ~5×
// the trade rate) ran 25-29%W — the whole follow-regime had inverted, and no per-signal gate can win inside a
// 25% stream. Suspend ENTRIES while the rolling label WR over the last STREAM_GUARD_N labels is below
// STREAM_GUARD_MIN; resume at STREAM_GUARD_RESUME (hysteresis). Labeling continues while suspended — that's how
// recovery is detected. Cache says the inversion was NOT hour-of-day structure (15-17 UTC = 51.7-54.5% over 7d).
const STREAM_GUARD = RF_ML && process.env.STREAM_GUARD !== '0';
const STREAM_GUARD_N = Number(process.env.STREAM_GUARD_N || 30);
const STREAM_GUARD_MIN = Number(process.env.STREAM_GUARD_MIN || 0.40);
const STREAM_GUARD_RESUME = Number(process.env.STREAM_GUARD_RESUME || 0.48);
// Layered early response (2026-07-09, "detect earlier" ask): FAST trip-wire — a violent inversion shows up in the
// last 12 labels (≤20% = ≤2 wins; P(false|fair stream) ≈ 1.9%) long before the 30-label window turns; SOFT band —
// stream 46-48% isn't suspend-worthy but IS tighten-worthy: rung keeps are halved until the stream clears the band.
const STREAM_FAST_N = Number(process.env.STREAM_FAST_N || 12);
const STREAM_FAST_MIN = Number(process.env.STREAM_FAST_MIN || 0.20);
const STREAM_SOFT = Number(process.env.STREAM_SOFT || 0.46);
const ANYTIME_ENTRY = MAPB || RF;   // evaluate live price every tick (not just LEAD before candle close) + place immediately
const FCB_ON = STRATEGY==='fcb' || STRATEGY==='fcb-wick' || process.env.FCB_GATE==='1';  // Fractal Chaos Bands strategy (user 2026-06-29); fcb-wick = wick-break variant (user 2026-07-04)
const FCB_WICK_MAXF = Number(process.env.FCB_WICK_MAXF || 4);   // fcb-wick: max fade candles between breakout and the wick-break signal candle
const FCB_PB = process.env.FCB_PB === '1';                       // fcb-wick: ALSO take the pullback-continuation (PB) path (user 2026-07-04). DEFAULT OFF — backtest 49.7% WR AND ~16× the BO trade rate (2365/d vs 130/d) → far more kill@6 exposure. Opt-in only.
const FCB_BREAKMAG_MIN = Number(process.env.FCB_BREAKMAG_MIN || 0);  // fcb-wick BO gate (user 2026-07-05): signal close must break the fade-cluster wick by >= this × ATR(14). 0=off. Best config = FCB_BODYA_MIN=1.0 + FCB_BREAKMAG_MIN=0.2 (backtest 53.2% all / 52.4% OOS, 84/d, kills 35→9). See solid-bo-gates.js.
const FCB_DISPREAD_WIDEN = process.env.FCB_DISPREAD_WIDEN === '1';    // fcb-wick BO gate (user 2026-07-05): require the trade-direction DI-spread NOW >= its value FCB_DISPREAD_LOOKBACK bars ago — excludes the DI-convergence (exhausting-structure) slice that loses 44.6% OOS. Backtest BO+ADX+this: 50.6% all / 50.1% OOS, 401/d, kills 35→29. See solid-momentum-gates.js.
const FCB_DISPREAD_LOOKBACK = Number(process.env.FCB_DISPREAD_LOOKBACK || 3);
// ML meta-gate (user goal 2026-07-05): online-learning logistic scorer over 26 market-condition features,
// scored on every gated wick-break signal; skips (a) below-threshold scores (keep top ML_KEEP of recent
// score distribution) and (b) cold assets (rolling labeled WR < 45% over last 40). Self-labels EVERY signal
// (taken or skipped) from the feed one candle later → learns continuously (~600+ labels/day). Seeded from a
// 15d/13.8k-signal prequential run (backtest/ml-seed.py). HONEST NOTE: OOS AUC ~0.50 — validated value is
// kill-rate reduction via selective frequency (replay 48→24 kills at keep 40%, WR unchanged), not prediction.
// Default ON for fcb-wick; FCB_ML=0 to disable, ML_SHADOW=1 to score+learn without skipping.
const FCB_ML = process.env.FCB_ML != null ? process.env.FCB_ML === '1' : process.env.STRATEGY === 'fcb-wick';
const ML_KEEP = Number(process.env.ML_KEEP || 0.4);
const ML_SHADOW = process.env.ML_SHADOW === '1';
const mlScorer = require('./ml-scorer');
const FCB_LOOKBACK = Number(process.env.FCB_LOOKBACK || 120);   // bars back to search for the latest confirmed 2-2 fractal band
const FCB_MA5 = process.env.FCB_MA5 === '1';                     // MA5-side gate (user 2026-06-30): fade close must be on the trend side of the 5-period SMA (LOWER: close<MA5, HIGHER: close>MA5)
const FCB_ADX = process.env.FCB_ADX === '1';                     // ADX directional gate (user 2026-06-30): HIGHER valid only if +DI > ADX; LOWER valid only if -DI > ADX (replaces the MA gate)
const FCB_ADX_PERIOD = Number(process.env.FCB_ADX_PERIOD || 14);
const FCB_ADX_WARMUP = Number(process.env.FCB_ADX_WARMUP || 100);  // candles of history used to compute a stable ADX(14) at the signal candle
const FCB_ADX_MARGIN = Number(process.env.FCB_ADX_MARGIN || 0);     // require DI to exceed ADX by this margin (HIGHER: +DI > ADX+margin; LOWER: -DI > ADX+margin) — guards the DI≈ADX edge
const FCB_CMO = process.env.FCB_CMO === '1';                     // CMO(9) momentum-zone gate (user 2026-07-01): don't chase an exhausted breakout — HIGHER only if CMO NOT overbought (<=+OB); LOWER only if NOT oversold (>=-OB)
const FCB_CMO_PERIOD = Number(process.env.FCB_CMO_PERIOD || 9);
const FCB_CMO_OB = Number(process.env.FCB_CMO_OB || 50);           // overbought/oversold band (±); HIGHER requires CMO<=+OB, LOWER requires CMO>=-OB
const FCB_CMO_2FADE = process.env.FCB_CMO_2FADE === '1';           // 2-fade mode (user 2026-07-02): if CMO in OB/OS zone at the 1st fade, require a 2ND fade (also beyond band) before entry instead of rejecting; not-in-zone → 1 fade. Tags F1/F2.
const FCB_BODYA_MIN = Number(process.env.FCB_BODYA_MIN || 0);      // SOLID gate (2026-07-04): breakout candle A body must be >= this × ATR(14). 0 = off. Frequency-shaper: cuts signals ~3.5× (kills/day with it) without hurting WR — see backtest/solid-final.js.
const FCB_RUN_MAX = Number(process.env.FCB_RUN_MAX || 0);          // SOLID gate (2026-07-04): same-colour run ending at breakout candle A (incl. A) must be <= this. 0 = off. Skips exhausted multi-candle runs; frequency-shaper per solid-final.js.
// Wilder's ADX/+DI/-DI over highs/lows/closes (oldest→newest). Returns {adx, plusDI, minusDI} at the LAST bar, or null if too short.
function wilderADX(highs, lows, closes, period) {
  const L = highs.length; if (L < 2 * period + 1) return null;
  const TR = [], PDM = [], MDM = [];
  for (let i = 1; i < L; i++) {
    const up = highs[i] - highs[i-1], down = lows[i-1] - lows[i];
    PDM.push((up > down && up > 0) ? up : 0);
    MDM.push((down > up && down > 0) ? down : 0);
    TR.push(Math.max(highs[i] - lows[i], Math.abs(highs[i] - closes[i-1]), Math.abs(lows[i] - closes[i-1])));
  }
  if (TR.length < 2 * period) return null;
  let trS = 0, pdmS = 0, mdmS = 0;
  for (let i = 0; i < period; i++) { trS += TR[i]; pdmS += PDM[i]; mdmS += MDM[i]; }
  const calc = () => { const pDI = trS === 0 ? 0 : 100 * pdmS / trS, mDI = trS === 0 ? 0 : 100 * mdmS / trS, den = pDI + mDI; return { pDI, mDI, dx: den === 0 ? 0 : 100 * Math.abs(pDI - mDI) / den }; };
  const dxArr = []; let cur = calc(); dxArr.push(cur.dx);
  for (let i = period; i < TR.length; i++) {
    trS = trS - trS / period + TR[i]; pdmS = pdmS - pdmS / period + PDM[i]; mdmS = mdmS - mdmS / period + MDM[i];
    cur = calc(); dxArr.push(cur.dx);
  }
  if (dxArr.length < period) return null;
  let adx = 0; for (let i = 0; i < period; i++) adx += dxArr[i]; adx /= period;
  for (let i = period; i < dxArr.length; i++) adx = (adx * (period - 1) + dxArr[i]) / period;
  return { adx, plusDI: cur.pDI, minusDI: cur.mDI };
}
// MidBB Breakout (user 2026-06-22): bb-breakout + RUN_START_FAR gate (the oldest candle of the run must start on the OPPOSITE side of the SMA20 mid — true mid→band sweep), body gate dropped. Backtest 6.7d/9-asset: 52.6%→53.4% WR, keeps ~37% of signals.
// combo / 'BB+MidBB' (user 2026-06-22): run BOTH per asset — BB qualifies on the body gate, MidBB on the start-far gate; PREFER MidBB when both fire. Each fill tags [BB]/[MBB]. BB keeps its body gate, MidBB ignores body.
const COMBO = STRATEGY === 'combo';
const RUN_START_FAR = process.env.RUN_START_FAR === '1' || STRATEGY === 'midbb-breakout';  // require the OLDEST candle of the colour-run to open on the far side of the SMA20 mid (LOWER: open>mean; HIGHER: open<mean). 0/unset = off (plain bb-breakout).
const REJECT_START_FAR = process.env.REJECT_START_FAR === '1';  // OPPOSITE of RUN_START_FAR (user 2026-06-25): REJECT signals whose run started on the far side of the mid (the "MidBB" start-far set). 2-day data: non-start-far BB = 57.6% vs start-far MidBB = 48.5%, so trading ONLY non-start-far should be the higher-WR subset. 1=on.
// MidBB gets its OWN body gate, separate from BB's BODY_RATIO_MIN/MAX (combo C, user 2026-06-23: BB body(1,1.5] + MidBB body(1,2]). Backtest 6.7d: union 57.6% IS59.7/OOS54.4 — best combo, MidBB-only slice 65.9%). 0/unset = MidBB uses no body gate (start-far only).
const MIDBB_BODY_MIN = Number(process.env.MIDBB_BODY_MIN || 0);
const MIDBB_BODY_MAX = Number(process.env.MIDBB_BODY_MAX || 0);
// Candle-TYPE gate (user 2026-06-24): body/range ratio (BR) = |close-open|/(high-low). Today's data: best setup = SOLID signal candle AFTER a NON-FULL (wicky/indecisive) prior. SIG_BR_MIN = signal BR must EXCEED (solid, not wicked); PRIOR_BR_MAX = prior BR must be <= (not full). Backtest: lets you loosen K/body for volume and recover quality. 0 = off.
const SIG_BR_MIN = Number(process.env.SIG_BR_MIN || 0);
const PRIOR_BR_MAX = Number(process.env.PRIOR_BR_MAX || 0);
const BB_K = Number(process.env.BB_K || 1);  // Bollinger(20,K) band-width for STRATEGY=bb-breakout. K=1 (user 2026-06-19, was 2) — tighter 1σ bands, paired with the band-based run filter (all run candles must be outside the band). BB_K=2 to revert.
const BB_K_EXHAUST = Number(process.env.BB_K_EXHAUST || 3);  // EXHAUSTION gate (user 2026-06-19): skip the breakout if the entry candle's close is beyond this many σ from the mean (default 3σ) — extreme extension = high reversal/exhaustion risk. So entry close must be in [Kσ, K_EXHAUSTσ] of the breakout direction. BB_K_EXHAUST=0 disables the gate.
const BB_SIGMA_MIN = Number(process.env.BB_SIGMA_MIN || 0);  // σ-DISTANCE gate (user 2026-06-20): require the close to clear the Kσ band by >= this many σ before entering — filters marginal pokes that mean-revert. Entry window becomes [(K+BB_SIGMA_MIN)σ, K_EXHAUSTσ] from the mean. Backtest (5.4d): 0.5 → ~51.0% WR (OOS-consistent) vs ~50.4% at 0, keeps ~71% of signals; equivalent to BB_K=1.5. Still sub-breakeven. 0 = off.
// BODY-RATIO gate (user 2026-06-20): require breakout-candle body / prior-candle body to be in [BODY_RATIO_MIN, BODY_RATIO_MAX) — a strong-but-not-overextended breakout candle. Backtest hinted ~+1-2pp but UNSTABLE across windows (treat as a selectivity knob, not a proven edge). Both 0 = off.
const BODY_RATIO_MIN = Number(process.env.BODY_RATIO_MIN || 0);
const BODY_RATIO_MAX = Number(process.env.BODY_RATIO_MAX || 0);
const BODY_N = Math.max(2, Number(process.env.BODY_N || 2));  // body-ratio = signal-candle body ÷ MEAN body of the (BODY_N − 1) PRIOR candles. STANDARD (user 2026-06-21): n denotes TOTAL candles compared. 2 (default) = signal + 1 prior (original 2-candle ratio). 3 = signal + 2 priors (smoother, dilutes the doji-prior artifact). Applies to both the body gate and the logged body= value.
const OPP_K = Number(process.env.OPP_K || 0);      // OPP fade rule (user 2026-06-21): when a breakout's σ-distance D > OPP_K AND body ratio > OPP_BODY, enter the OPPOSITE direction (exhaustion reversal). Bypasses the exhaust/body/run momentum gates. 0 = off. UNPROVEN — validate the fade WR before trusting.
const REVERSE_ENTRY = process.env.REVERSE_ENTRY === '1';  // user 2026-07-06: flip EVERY entry to the opposite direction (base + recovery), applied once at the place() choke point so order side, stored position.dir, and settlement eval all stay consistent. Tags the trade ptype 'RV'. 1 = on.
const OPP_BODY = Number(process.env.OPP_BODY || 0);
const BB_K_PREFER = (process.env.BB_K_PREFER || '').split(',').map(s=>Number(s.trim())).filter(x=>x>0).sort((a,b)=>a-b);  // selection TIERS (user 2026-06-20): comma-list of σ-distance thresholds. A candidate's tier = how many thresholds its σ-distance clears; higher tier is preferred BEFORE payout. e.g. "1.25,1.5" → σ≥1.5 (tier2) beats [1.25,1.5) (tier1) beats <1.25 (tier0). Empty = pure payout sort (old behaviour).
const STRAT_PREFER = (process.env.STRAT_PREFER || 'MBB').toUpperCase();  // which strat tag wins a same-tick tie (after BODY_PREFER, before K/payout). 'MBB' (default) or 'BB' (user 2026-06-24: flipped to BB — BB outperformed MidBB today 59% vs 52%).
const BODY_PREFER = (process.env.BODY_PREFER || '').split(',').map(s=>Number(s.trim())).filter(x=>x>0).sort((a,b)=>a-b);  // BODY selection TIERS (user 2026-06-24): comma-list of body-ratio thresholds. When 2+ signals fire same tick, prefer the FATTEST body (today's data: fatter body = higher WR). tier = how many thresholds bodyRatio clears; ranked FIRST (before strat/K/payout). e.g. "5,10" → body>10 (tier2) beats (5,10] (tier1) beats (3,5] (tier0). Empty = off. Only the floor (BODY_RATIO_MIN) gates eligibility; this just breaks ties among the eligible.
const PAYOUT_SORT = process.env.PAYOUT_SORT !== '0';  // default ON (rank qualifiers by payout desc). PAYOUT_SORT=0 (user 2026-06-21): payout is JUST the >=PAYOUT_MIN gate, no ranking — with BB_K_PREFER also empty, cands stay in push order so the FIRST qualifier (asset-scan order) wins.
const RANDOM_TIEBREAK = process.env.RANDOM_TIEBREAK === '1';  // when set, break selection ties uniformly at random (Fisher-Yates shuffle + stable sort) instead of by asset-scan/ID order (user 2026-06-21 — removes the low-ID bias under PAYOUT_SORT=0; chose random over asset-priority to avoid overfitting backtest rankings).
const BB_MIN_WIDTH = Number(process.env.BB_MIN_WIDTH || 0.0003);  // min band half-width (K*sd/price) — skip near-flat pegged assets that would fire on every tick
const BB_EXPAND = process.env.BB_EXPAND !== '0';  // bb-breakout expanding-any filter: only enter when band width is rising vs 3 bars ago. Default ON (user removed it then re-enabled 2026-06-17). Set BB_EXPAND=0 to disable.
const BB_NO_DROP = process.env.BB_NO_DROP === '1';  // bb-breakout: don't enter if band width is dropping (contracting vs the previous candle). Default OFF (disabled 2026-06-15 per user). Set BB_NO_DROP=1 to re-enable.
const BB_RUN_MIN = Number(process.env.BB_RUN_MIN || 2);  // bb-breakout momentum-run filter: only enter when the run (consecutive same-colour candles, colour-based 2026-06-19) ending at the forming candle has length in [BB_RUN_MIN, BB_RUN_MAX]. Default 2-3 (user 2026-06-19): enter on a run of 2, 3 still ok; skip if run < 2 (too young) or > 3 (overextended). BB_RUN_MIN=0 disables the whole filter.
const BB_RUN_MAX = Number(process.env.BB_RUN_MAX || 3);
const COMBO_CANDLES = 3;                        // 3-candle combo (prevPrev + prev + sig)  [PB only]
const STACK_FULL = (STRATEGY === '10x20x60');   // true = m10<m20<m60 stack + gate both pairs; false = m10<m20 only + gate that pair (3rd MA changed 30→60 per user 2026-06-07)
const STACK_MIN_SEP_PCT = Number(process.env.STACK_MIN_SEP_PCT || 0.0003);  // PB Stack only — 3bp gap on m10-m20 (and m20-m60 for 10x20x60)
// ── Trend Catcher knobs (STRATEGY=trend-catcher) ─────────────────────────────────────────
// Inverse of the PB pullback logic: stays armed THROUGH a trend and enters on each
// trend-COLOUR continuation candle (RED for LOWER) instead of the single green-fade bar.
// Goal: participate across a multi-candle run (capture 2-3 reds) instead of one-and-done.
const TREND_SEP_PCT  = Number(process.env.TREND_SEP_PCT  || 0.0005); // MA separation on BOTH pairs (wider than PB's 3bp — demand a real trend, not drift)
const TREND_REQUIRE_BREAK = process.env.TREND_REQUIRE_BREAK !== '0'; // require close beyond prior close (new lower-low/higher-high = momentum). 1=on (default)
const TREND_MIN_BODY = Number(process.env.TREND_MIN_BODY || 0.40);   // min body/range ratio — skip dojis/indecision. 0 disables.
// Win-press ride: after a base-stake WIN, take ONE immediate continuation entry (same trend); cap at TC_WIN_CAP
// consecutive press-wins, then stand down until the trend signal lapses (a fresh setup). A LOSS ends the press and
// drops into the normal martingale recovery ladder ("recovery like usual"). Only active for STRATEGY=trend-catcher.
const TC_WIN_CAP = Number(process.env.TC_WIN_CAP || 1);  // 1 = no chain (default; backtest 2026-06-10: chaining adds wipe exposure for zero WR gain, both IS+OOS). Set 2 to chain.
// Same-asset martingale recovery (default off). After a loss, stop waiting for signals — re-enter the SAME asset
// every (other) candle until a win clears the streak. RECOVERY_SEQ=seq1 keeps the SAME direction as the first loss;
// RECOVERY_SEQ=seq2 ALTERNATES (HIGHER lost → LOWER → HIGHER …). Backtest 2026-06-10: both identical in aggregate to
// the default signal-based recovery (no edge); kept opt-in & reversible. (SEQ2_RECOVERY=1 = legacy alias for seq2.)
const RECOVERY_SEQ = (process.env.RECOVERY_SEQ || (process.env.SEQ2_RECOVERY === '1' ? 'seq2' : 'seq0')).toLowerCase();  // default seq0 = OFF (user 2026-06-19, switched from seq3): no directed recovery — the L6 martingale ladder still runs (stake grows, all-in@5, wipe@6) but recovery legs just ride the next fresh BB breakout (SEQ0_NO_RETRY skips the just-lost asset). seq1=N2-cont · seq2=N2-rev · seq3=N3-cont · seq4=N3-rev · seq0=off. Set RECOVERY_SEQ=seq3/seq1/seq4/seq2.
const RECOVERY_ON = RECOVERY_SEQ === 'seq1' || RECOVERY_SEQ === 'seq2' || RECOVERY_SEQ === 'seq3' || RECOVERY_SEQ === 'seq4';
const SEQ4_REANCHOR_MS = Number(process.env.SEQ4_REANCHOR_MS || 20 * 60 * 1000);  // seq4: if it waits this long for the opposite-candle signal, abandon the stuck asset and take the next fresh BB signal as the recovery. Default 20 min — the FULL-SYSTEM backtest optimum (user reverted 10→20 on 2026-06-17). FULL-SYSTEM backtest of 10/15/20/25/30 (backtest/full-system-reanchor-bt.js): wipes/1k 10m 14.3 · 15m 16.0 · 20m 11.4 · 25m 14.3 · 30m 14.4 — sharp min at 20m, lowest in both IS & OOS; win% flat ~50.5-51.2% across all so it's pure wipe-management. SEQ4_REANCHOR_MS=600000 for 10m (faster but ~2× re-anchors / higher wipe). SEQ4_REANCHOR_MS=999999999 to disable.
const SEQ4_CANDLES = Number(process.env.SEQ4_CANDLES || 3);  // seq4/seq04: consecutive opposite candles to wait for before the CONTINUATION bet (same/original direction). Default 3 (user 2026-06-18 set back to 3) = "lower lost → wait 3 green → bet lower again" pullback-continuation. SEQ4_CANDLES=2 for the shorter/faster wait.
const SEQ0_NO_RETRY = process.env.SEQ0_NO_RETRY !== '0';  // seq0 (recovery off): during a loss streak, do NOT re-pick ANY asset that has ALREADY lost during the current streak — take the next fresh BB signal on a still-untried asset; all streak-losers stay blocked until a WIN clears the streak (user 2026-06-19, widened from just-the-last-loser per the AUS200-retry-after-MYR-loss case). Default ON. Only affects RECOVERY_OFF (seq0). Set SEQ0_NO_RETRY=0 to allow same-asset re-entry.
const SEQ0_RETRY_MAX = Number(process.env.SEQ0_RETRY_MAX || 0);  // when SEQ0_NO_RETRY on: how many times a lost asset may be RE-tried during a streak before it's blocked. 0 (default) = block after the 1st loss (original behaviour). 1 = allow ONE retry, block after the 2nd loss this streak (user 2026-06-21, after gate-only selection stacked 4 losses on USD/VND in a wipe). Per-asset loss count, cleared on WIN.
const SAME_ASSET_ONCE = process.env.SAME_ASSET_ONCE !== '0';  // seq1-4: try the ORIGINAL losing asset only ONCE (the first recovery leg); after it loses (lossStreak>=2) re-anchor to a fresh BB signal each subsequent leg (user 2026-06-18). Default ON. NOTE: full-system backtest showed this wiped ~25% more (14.6 vs 11.7/1k) — user override. SAME_ASSET_ONCE=0 to keep retrying the same asset until the 20m stall.
const MIDLINE_GATE = process.env.MIDLINE_GATE !== '0';  // seq1-4: only place the same-asset recovery bet if price is still on the trend side of the BB mid (SMA20) — above mid for a HIGHER bet, below mid for a LOWER bet (user 2026-06-18). If price has crossed back over the mid (trend reversed), DON'T continue — re-anchor to a fresh BB signal instead. Default ON. MIDLINE_GATE=0 to disable.
// UNITs HALVED 2026-07-04 (paired with TIER 2.5→1.25) so the base stake % is UNCHANGED (L5≈0.64%, L6≈0.59%, L7≈0.55% of bal)
// but the base re-scales every $1.25 of balance instead of every $2.5 → finer small-balance granularity (user request).
const UNIT = MART_MODE === 'L5' ? 0.032 : MART_MODE === 'L7' ? 0.006845 : 0.0146875;  // L7 (7-level, all-in 7th, base≈0.55% of bal) wired 2026-06-22 per user — halves wipe odds vs L6, ~2× slower
const TIER = 1.25;  // was 2.5 — halved 2026-07-04 for smoother small-balance stake scaling (UNITs halved to hold the same base %)
const MIN_STAKE = Number(process.env.MIN_STAKE || 1);  // broker minimum stake ($1 for Blitz) — floor the base so low-balance placements aren't rejected (user 2026-07-07: $0.81 base at $149 → all placements failed)
const MULT = MART_MODE === 'L5' ? 2.15 : MART_MODE === 'L7' ? 2.155 : 2.1525;
const MAX_WINS = Number(process.env.MAX_WINS || 5), MAX_LOSS_STREAK = MART_MODE === 'L5' ? 5 : MART_MODE === 'L7' ? 7 : 6;  // MAX_WINS env-configurable (user 2026-06-26) — set high + SESSION_MIN=0 to run continuously to the balance TARGET instead of banking every 5 wins (speed lever ①: removes the per-5-win session end + its 15-min rest)
const PAYOUT_MIN = Number(process.env.PAYOUT_MIN || 0.87);  // placement gate: skip if feed payout < this. ENV-CONFIGURABLE (user 2026-06-30). Set a drift BUFFER above the desired fill floor — feed payout can settle ~1-2pp lower than read (e.g. 88% feed → 86% fill on GBPNZD), so PAYOUT_MIN=0.89 keeps realized fills ≥~87%.
const LEAD = Number(process.env.LEAD || 1);  // seconds before candle close to evaluate signal + place trade. env-configurable (user 2026-06-23). Default 1. (Was briefly 5s 2026-06-07 for the backtested entry-timing edge; reverted to 1.)
// Stale-quote guard (2026-06-12): refuse to place if the bot's last live price frame for an asset is older than this.
// Closes the stale-FILL hole the expiry proxy can't see (placing on a frozen quote → broker settles the real price → loss).
// Measured 2026-06-12: normal inbound cadence ~1/s, p99 1.35s, worst gap 2.18s, zero gaps >5s → 5000ms clears p99 ~3.7× with no false trips.
const HARD_STALE_MS = Number(process.env.HARD_STALE_MS || 5000);
// Session cap: 45 min default (changed 2026-06-04 per user). At cap, bot winds down — finishes on next flat WIN.
// Set SESSION_MIN=0 to disable (no cap, runs until TARGET / KILL-SWITCH / INSUFFICIENT / DD-STOP / DANGER-RECOVERY).
const SESSION_CAP_MS = Number(process.env.SESSION_MIN || 45) * 60 * 1000;
// Clock-based maintenance window (user 2026-06-27): IQ Option ~15:40-17:15 MYT (UTC+8). The bot self-ends the session inside it
// (when flat + no loss-streak) so the outer loop closes Chrome and resumes after. Needed because continuous mode (SESSION_MIN=0)
// never relaunches (so the launcher's clock-refusal never re-checks) and SELF_SUBSCRIBE keeps feeds alive (so the indirect
// asset-disable maintenance trigger may not fire). Set MAINT_CLOCK=0 to disable.
const inMaintenanceWindow = () => {
  if (process.env.MAINT_CLOCK === '0') return false;
  const myt = new Date(Date.now() + 8 * 3600 * 1000);
  const hm = myt.getUTCHours() * 60 + myt.getUTCMinutes();
  return hm >= 15 * 60 + 40 && hm <= 17 * 60 + 15;
};
const ACCOUNT = (process.env.ACCOUNT || 'demo').toLowerCase();  // 'demo' (practice 582558650) or 'live' (real 582558649)
const BALANCE_ID = ACCOUNT === 'live' ? 582558649 : 582558650;
const DRY = process.env.DRY_RUN === '1';
// Blitz product (user 2026-07-03): trade fixed-duration Blitz options (binary-options.open-option v2.0, option_type_id 12)
// instead of digital 1-min. Same FCB signal on 1m candles, but the trade holds a fixed BLITZ_EXPIRY (default 120s = 2 min)
// from placement, unaligned to candle close. Spot for the placement `value` comes from the live candle (advisory — server
// overrides with its own open spot); payout comes from get-initialization-data (msg.blitz.actives). Protocol: notes/blitz-protocol.md
const BLITZ = process.env.PRODUCT === 'blitz' || process.env.BLITZ === '1';
const BLITZ_EXPIRY = Number(process.env.BLITZ_EXPIRY || 120);   // Blitz fixed expiry in seconds (2 min default)
const BLITZ_OPTION_TYPE_ID = 12;                                // 12 = blitz (captured 2026-07-03)
const PAPER = process.env.PAPER === '1';                      // forward paper trade: virtual balance, trades settled off the candle feed (no real orders)
const PAPER_START = Number(process.env.PAPER_START_BAL || 100);
// Path resolution: env IQOPTION_LOGS_DIR > <repo>/iqoption/logs (relative to this file). Makes the bot portable.
const path = require('path');
const LOGS_DIR = process.env.IQOPTION_LOGS_DIR || path.join(__dirname, '..', 'logs');
const LOG = path.join(LOGS_DIR, 'autotrader.log');
const REPORTS_DIR = path.join(LOGS_DIR, 'reports');
const ASSET_STATS_FILE = path.join(LOGS_DIR, 'asset-stats.json');
const SYSTEM_STATS_FILE = path.join(LOGS_DIR, 'system-stats.json');  // all-time W/L/PnL for the current entry rule (PB Combo 3 / PB Combo 2 / PB Stack)
const ASSET_SNAPSHOT_FILE = path.join(LOGS_DIR, 'asset-snapshot.json');  // per-asset live state for dashboard (refreshed every 5s)
const RESUME_STATE_FILE = path.join(LOGS_DIR, 'resume-state.json');  // written after EVERY trade; primary source for RESUME=1 (5-min [hb] is fallback)
const LOCK_FILE = path.join(LOGS_DIR, 'autotrader.lock');  // exclusive single-instance guard — prevents duplicate-bot bug seen 2026-05-31
const PREV_CANDLE_LOG = path.join(LOGS_DIR, 'prev-candle-log.jsonl');  // per-trade: colour of the candle BEFORE the signal candle + result (research, 2026-06-15)
const DAY_PEAK_FILE = path.join(LOGS_DIR, 'day-peak.json');            // MYT-day balance peak (day-level DD backstop, 2026-07-09)
try { require('fs').mkdirSync(LOGS_DIR, { recursive: true }); } catch (_) {}
const STOP_DD_PCT = Number(process.env.STOP_DD_PCT || 0);   // optional: stop session if balance drops this % below peak (0=disabled)
const DAY_DD_STOP_PCT = Number(process.env.DAY_DD_STOP_PCT || 0);  // hard-stop if balance drops this % below the DAY's peak (persisted across session relaunches; 0=disabled) — 2026-07-09
const TARGET_BAL = Number(process.env.TARGET_BAL || 0);     // optional: shows "est N wins to target" in RESULT msg (0=disabled)
const MIN_ASSET_WINRATE = Number(process.env.MIN_ASSET_WINRATE || 0);  // 0=disabled; else skip placing on assets whose lifetime winrate is below this (0..1)
const MIN_ASSET_TRADES = Number(process.env.MIN_ASSET_TRADES || 10);   // only apply MIN_ASSET_WINRATE when an asset has at least this many lifetime trades
let _assetStatsCache = null;
function assetStats() { if (_assetStatsCache) return _assetStatsCache; try { _assetStatsCache = JSON.parse(fs.readFileSync(ASSET_STATS_FILE,'utf8')); } catch (_) { _assetStatsCache = {}; } return _assetStatsCache; }
// Rotate log at startup: keep last 5 archives (.1..5), rotates only when >2 MB
try { const st = fs.statSync(LOG); if (st.size > 2*1024*1024) { for (let i=4;i>=1;i--){ try{ fs.renameSync(LOG+'.'+i, LOG+'.'+(i+1)); }catch(_){} } fs.renameSync(LOG, LOG+'.1'); } } catch (_) {}
try { fs.mkdirSync(REPORTS_DIR, { recursive: true }); } catch (_) {}
// Removed 2026-06-01: USD/ARS (2186, 1/7 wr 14%), USD/DOP (2188, 1/5 wr 20%). Swapped 2026-06-03 evening: USD/BDT (2439) → BTC/USD (2270, brought back at 88% payout). Added USD/SAR (2431), USD/VND (2434), USD/PHP (auto-register). Added AUS200 (2048, ~8686) 2026-06-05 — NOT in RANGES (overlaps US500 6000-12000); attributed live via active_id like USD/PHP.
const ASSETS = (() => {
  // 18-asset liquid OTC roster (default). With SELF_SUBSCRIBE=1 the bot subscribes candle+price for all on ONE tab (no panels).
  // Dynamic roster (user 2026-06-27): if ROSTER_FILE points to a valid {id:name} JSON (written by tools/pick-roster.js at
  // session start, top-N by live payout), use it instead. Safe fallback to this default if the file is missing/unreadable.
  const def = { 2045:'FR40', 2048:'AUS200', 1971:'US500', 1973:'US30', 2050:'EU50', 1857:'XAUUSD', 1941:'ETH/USD', 2270:'BTC/USD', 2155:'DASH', 2149:'DOT', 76:'EUR/USD', 78:'USD/CHF', 84:'GBP/JPY', 1382:'USD/HKD', 2119:'CAD/CHF', 2113:'AUD/JPY', 2130:'AUD/NZD', 2123:'USD/SEK' };
  const rf = process.env.ROSTER_FILE;
  if (rf) { try { const r = JSON.parse(fs.readFileSync(rf, 'utf8')); const keys = r && Object.keys(r);
    if (keys && keys.length >= 1) { const out = {}; for (const k of keys) out[k] = r[k];
      console.log(`[roster] dynamic roster from ${rf} (${keys.length}): ${Object.values(out).join(', ')}`); return out; }
  } catch (e) { console.log(`[roster] ROSTER_FILE unreadable (${e.message}) — using default roster`); } }
  return def;
})();
const RANGES = [[2,10,2431],[3.9,4.5,2432],[1200,1399,2435],[3000,6000,1857],[6000,12000,1971],[40000,100000,2270]];  // SOL/USOUSD/EUR-JPY (~76/83/184) all overlap [70,200] — removed that range so they attribute by active_id only, never by price (2026-06-16). USD/VND range also dropped.
const assetByValue = v => { for (const [lo,hi,id] of RANGES) if (v>=lo&&v<=hi) return id; return null; };
const BLOCKLIST = new Set((process.env.BLOCKLIST||'2439,1978').split(',').map(Number).filter(Boolean));  // active_ids to NEVER auto-register/trade. 2026-06-26 (2nd swap): removed 1941 (ETH/USD) — now in roster. Still blocked: USD/BDT 2439, SOL/USD 1978.
const SELF_SUBSCRIBE = process.env.SELF_SUBSCRIBE === '1';  // self-subscribe candle-generated + digital-option price streams for ALL ASSETS on ONE tab (no UI panels needed) — bypasses the 9-panels-per-tab UI limit so the roster can be 18+. Proven 18/18 via tools/probe-selfsubscribe.js (user 2026-06-26). Re-fired after every page reload.
const ceilCent = x => Math.ceil(x*100)/100;
const roundCent = x => Math.round(x*100)/100;     // round to nearest cent
const floorCent = x => Math.floor(x*100)/100;     // for all-in (never exceed balance)
const sma = (a,n) => a.length<n ? null : a.slice(-n).reduce((x,y)=>x+y,0)/n;
// Parabolic SAR (Wilder 0.02/0.02/0.2). highs/lows chronological. Returns {sar, up} at the last bar, or null on short history.
const psar = (highs, lows, step=0.02, maxAf=0.2) => {
  const n = highs.length; if (n < 5 || highs.some(v=>v==null) || lows.some(v=>v==null)) return null;
  let up = highs[1] >= highs[0];
  let sar = up ? lows[0] : highs[0];
  let ep = up ? highs[0] : lows[0];
  let af = step;
  for (let i=1;i<n;i++){
    sar = sar + af*(ep - sar);
    if (up) {
      sar = Math.min(sar, lows[i-1], i>=2?lows[i-2]:lows[i-1]);
      if (lows[i] < sar) { up=false; sar=ep; ep=lows[i]; af=step; }
      else if (highs[i] > ep) { ep=highs[i]; af=Math.min(af+step, maxAf); }
    } else {
      sar = Math.max(sar, highs[i-1], i>=2?highs[i-2]:highs[i-1]);
      if (highs[i] > sar) { up=true; sar=ep; ep=highs[i]; af=step; }
      else if (lows[i] < ep) { ep=lows[i]; af=Math.min(af+step, maxAf); }
    }
  }
  return { sar, up };
};
const ema = (a,n) => { const k=2/(n+1); const o=[]; let e=a[0]; for(let i=0;i<a.length;i++){ e=i?a[i]*k+e*(1-k):a[0]; o.push(e);} return o; };
// MACD histogram (12,26,9) — returns last bar's hist value. Positive = MACD line above signal, negative = below.
const macdHist = (closes) => {
  if (closes.length < 35) return null;
  const e12 = ema(closes, 12), e26 = ema(closes, 26);
  const macdLine = closes.map((_, i) => e12[i] - e26[i]);
  const signal = ema(macdLine, 9);
  const i = closes.length - 1;
  return macdLine[i] - signal[i];
};
// Parabolic SAR (Wilder 1978): returns { sar:[], trend:['UP'|'DOWN', ...] } aligned to highs/lows arrays.
// Standard params: AF_start=0.02, AF_step=0.02, AF_max=0.20. Assumes uptrend at bar 0.
const parabolicSAR = (highs, lows, AFstart=0.02, AFstep=0.02, AFmax=0.20) => {
  const n = highs.length;
  if (n < 2) return { sar: [], trend: [] };
  const sar = new Array(n), trend = new Array(n);
  let ep, af, t;
  // bar 0: assume UP, SAR = lows[0], EP = highs[0]
  sar[0] = lows[0]; trend[0] = 'UP'; ep = highs[0]; af = AFstart; t = 'UP';
  for (let i = 1; i < n; i++) {
    let newSar = sar[i-1] + af * (ep - sar[i-1]);
    if (t === 'UP') {
      // SAR can't exceed prior 2 lows
      newSar = Math.min(newSar, lows[i-1], i >= 2 ? lows[i-2] : lows[i-1]);
      if (lows[i] < newSar) { // flip to DOWN
        t = 'DOWN'; sar[i] = ep; ep = lows[i]; af = AFstart;
      } else {
        sar[i] = newSar;
        if (highs[i] > ep) { ep = highs[i]; af = Math.min(af + AFstep, AFmax); }
      }
    } else { // DOWN
      newSar = Math.max(newSar, highs[i-1], i >= 2 ? highs[i-2] : highs[i-1]);
      if (highs[i] > newSar) { // flip to UP
        t = 'UP'; sar[i] = ep; ep = highs[i]; af = AFstart;
      } else {
        sar[i] = newSar;
        if (lows[i] < ep) { ep = lows[i]; af = Math.min(af + AFstep, AFmax); }
      }
    }
    trend[i] = t;
  }
  return { sar, trend };
};
// parse instrument expiry (epoch seconds, UTC) from the price frame's symbol — used as a freshness proxy: an instrument is tradeable while it hasn't yet entered the 30s deadtime, regardless of quote_time staleness.
const instrumentExpirySec = price => { const sym = price && price.prices && price.prices[0] && price.prices[0].call && price.prices[0].call.symbol; if (!sym) return 0; const m = sym.match(/A(\d{8})D(\d{6})T1M/); if (!m) return 0; const d=m[1], t=m[2]; return Date.UTC(+d.slice(0,4), +d.slice(4,6)-1, +d.slice(6,8), +t.slice(0,2), +t.slice(2,4), +t.slice(4,6)) / 1000; };
const https = require('https');
const TG = (() => {
  // Telegram env path: env IQOPTION_TG_ENV > portable layout (config/telegram.env) > legacy home dir
  const candidates = [
    process.env.IQOPTION_TG_ENV,
    path.join(__dirname, '..', '..', '..', '..', 'config', 'telegram.env'),  // portable layout: <portable>/config/telegram.env (4× .. from iqoption/src — matches tools/tg-push.js)
    require('os').homedir() + '/.claude/channels/telegram/.env',
  ].filter(Boolean);
  for (const p of candidates) {
    try {
      const t = fs.readFileSync(p, 'utf8');
      return { tok:(t.match(/TELEGRAM_BOT_TOKEN=(.+)/)||[])[1]?.trim(), cid:(t.match(/TELEGRAM_CHAT_ID=(.+)/)||[])[1]?.trim() };
    } catch(_) {}
  }
  return {};
})();
// Sequential Telegram queue — each message awaits the previous one's HTTP completion before being sent,
// so out() calls in code-order arrive in chat-order (fixes SESSION-END-before-RESULT race seen 2026-06-01).
let _tgQueue = Promise.resolve();
function _tgSendOnce(text, attempt, parseMode) {
  return new Promise(resolve => {
    if(!TG.tok||!TG.cid) return resolve();
    const payload={chat_id:TG.cid,text}; if(parseMode) payload.parse_mode=parseMode;
    const data=JSON.stringify(payload);
    const req=https.request({hostname:'api.telegram.org',path:`/bot${TG.tok}/sendMessage`,method:'POST',headers:{'Content-Type':'application/json','Content-Length':Buffer.byteLength(data)},timeout:5000},res=>{res.on('data',()=>{}); res.on('end',()=>resolve());});
    req.on('timeout',()=>{ try{ req.destroy(new Error('timeout')); }catch(_){}; resolve(); });
    req.on('error',e=>{ try{fs.appendFileSync(LOG,`[tg-err a${attempt}] `+e.message+'\n');}catch(_){}; if(attempt<3) setTimeout(()=>{ _tgQueue = _tgQueue.then(() => _tgSendOnce(text, attempt+1, parseMode)); resolve(); }, 1500*attempt); else resolve(); });
    req.write(data); req.end();
  });
}
function notifyTg(text, parseMode){ _tgQueue = _tgQueue.then(() => _tgSendOnce(text, 1, parseMode)); return _tgQueue; }
let _msgSeq = 0;
const out = (l, parseMode) => { _msgSeq++; const body = (process.env.PAPER==='1') ? `🧪 PAPER (virtual balance)\n${l}` : l; const tagged = `#${_msgSeq}\n${body}`; console.log(tagged); if (process.env.TG_QUIET !== '1') notifyTg(tagged, parseMode); };   // TG_QUIET=1 → console only, no Telegram push (external monitor owns TG for tournaments)
const vlog = l => { if (DRY) console.log(l); else { try { fs.appendFileSync(LOG, l+'\n'); } catch(e){} } };

// SINGLE-INSTANCE LOCK — prevents the duplicate-bot bug (2026-05-31 incident: orphan autotrader
// from prior session ran alongside new one, both fired the same signal → broker placed 2 trades).
// On startup: refuse to launch if another autotrader's PID is still alive. Stale locks (dead PID) are taken over.
function isPidAlive(pid) { try { process.kill(pid, 0); return true; } catch (_) { return false; } }
function releaseLock() {
  try {
    if (fs.existsSync(LOCK_FILE) && Number((fs.readFileSync(LOCK_FILE, 'utf8') || '').trim()) === process.pid) {
      fs.unlinkSync(LOCK_FILE);
    }
  } catch (_) {}
}
(function acquireLock() {
  if (fs.existsSync(LOCK_FILE)) {
    const oldPid = Number((fs.readFileSync(LOCK_FILE, 'utf8') || '').trim());
    if (oldPid && isPidAlive(oldPid) && oldPid !== process.pid) {
      const msg = `❌ FATAL: another autotrader is already running (PID ${oldPid}). Refusing to start to prevent duplicate-bot trades. Kill it first via PowerShell or session-controller.`;
      console.error(msg);
      try { fs.appendFileSync(LOG, '\n' + new Date().toISOString() + ' ' + msg + '\n'); } catch (_) {}
      notifyTg(msg);
      process.exit(1);
    }
    vlog(`[lock] stale lock from dead PID ${oldPid} — taking over`);
  }
  fs.writeFileSync(LOCK_FILE, String(process.pid));
  vlog(`[lock] acquired (PID ${process.pid})`);
})();
process.on('exit', releaseLock);
process.on('SIGINT', () => { releaseLock(); process.exit(0); });
process.on('SIGTERM', () => { releaseLock(); process.exit(0); });
process.on('uncaughtException', (e) => { try { vlog('[uncaught] ' + e.message); } catch (_) {}; releaseLock(); process.exit(1); });

// OWN-TAB (user 2026-07-13, "1 bot 1 tab"): with BOT_TAG set, this instance owns a dedicated traderoom tab instead of
// sharing the first one. Two bots on ONE page contend on page.evaluate and both stall (diagnosed twice this session).
// Resolution order: (1) my previously-tagged tab (survives self-heal relaunches), (2) claim an untagged traderoom tab,
// (3) open a fresh one. Tag is set via evaluate AND addInitScript so it survives page reloads. Falls back to the old
// shared-page behaviour on any error, so a tagging failure can never leave the bot without a page.
async function acquirePage(b, tag) {
  const pages = b.contexts().flatMap(c => c.pages());
  const trade = pages.filter(p => { try { return /traderoom/i.test(p.url()); } catch (_) { return false; } });
  const legacy = () => trade[0] || pages[0];
  if (!tag) return legacy();
  const tagOf = async p => { try { return await p.evaluate(() => window.__botTag || null); } catch (_) { return null; } };
  try {
    for (const p of trade) if (await tagOf(p) === tag) { vlog(`[own-tab] reusing my tagged tab (${tag})`); return p; }
    for (const p of trade) if (await tagOf(p) == null) {
      await p.evaluate(t => { window.__botTag = t; }, tag).catch(() => {});
      await p.addInitScript(t => { window.__botTag = t; }, tag).catch(() => {});
      vlog(`[own-tab] claimed an untagged traderoom tab (${tag})`);
      return p;
    }
    const ctx = b.contexts()[0]; if (!ctx) return legacy();
    const np = await ctx.newPage();
    await np.addInitScript(t => { window.__botTag = t; }, tag).catch(() => {});
    await np.goto('https://iqoption.com/traderoom', { waitUntil: 'domcontentloaded', timeout: 90000 });
    await np.evaluate(t => { window.__botTag = t; }, tag).catch(() => {});
    vlog(`[own-tab] opened a NEW traderoom tab (${tag})`);
    return np;
  } catch (e) { vlog(`[own-tab] failed (${e.message}) — falling back to shared page`); return legacy(); }
}

(async () => {
  const b = await chromium.connectOverCDP('http://127.0.0.1:9222', { timeout: 60000 });
  const page = await acquirePage(b, process.env.BOT_TAG || '');
  // (no reload — reads via CDP Network domain, sends via a prototype.send hook; both set up below)

  const st = {}; for (const id in ASSETS) st[id] = { closesByFrom:new Map(), opensByFrom:new Map(), highsByFrom:new Map(), lowsByFrom:new Map(), cur:null, price:null, payout:({77:0.89,79:0.89,84:0.89,1857:0.88,2045:0.89,2048:0.89,2188:0.89,2299:0.88,2432:0.88}[id]||0.88) };
  let serverMs=null, balance=(PAPER?PAPER_START:null), balanceSeen=PAPER, balDumps=0;
  let USER_ID=null, blitzPosSubbed=false;   // USER_ID from balances; blitz position-changed subscription flag (Blitz mode)
  // wins ALWAYS reset to 0 per session (5-win target is per-session, never carried). lossStreak/stake CAN resume.
  let stake=null, wins=0, lossStreak=Number(process.env.LOSS_STREAK_INIT||0);
  let tcPressWins=0;  // Trend Catcher win-press: consecutive base-stake WINS in the current ride (0 = not in a ride / in recovery). Caps at TC_WIN_CAP.
  let recovAsset=null, recovNextDir=null, recovMode=null, recovLockDir=null, recovAnchorMs=0;  // recovery: target asset, next dir, locked mode, fixed dir, and (seq4) last-activity time for the re-anchor timeout.
  let lastLossAsset=null;  // seq0 SEQ0_NO_RETRY: the asset of the most recent loss (kept for logging).
  let lastLossMs=0;        // serverMs of the most recent LOSS — basis for the post-loss cooldown (LOSS_COOLDOWN_MS).
  let lastEntryDoneMs=0;   // serverMs of the most recent trade RESOLVE (win/loss/tie) — basis for the inter-trade cooldown (ENTRY_COOLDOWN_MS).
  let _cooldownLogged=false; // one-shot vlog guard for the post-loss cooldown wait
  let _entryCdLogged=false;  // one-shot vlog guard for the inter-trade cooldown wait
  const streakLossCount=new Map();  // seq0 SEQ0_NO_RETRY: loss-count per asset during the CURRENT streak (recovery only). An asset is blocked once its count exceeds SEQ0_RETRY_MAX (0=block after 1st loss; 1=allow one retry). Cleared on WIN → after recovery every asset is usable again.
  // Daily total wins (user 2026-07-01): persists across sessions in logs/daily-wins.json, resets at MYT midnight, shown in every TG push ("today N wins"). Distinct from session `wins` (per-session, reset at 0).
  const DAILY_WINS_FILE = path.join(__dirname, '..', 'logs', 'daily-wins.json');
  const mytDate = () => new Date(Date.now() + 8*3600*1000).toISOString().slice(0,10);
  let dailyWins = (() => { try { const j = JSON.parse(fs.readFileSync(DAILY_WINS_FILE,'utf8')); if (j && j.date === mytDate()) return Number(j.wins)||0; } catch(_){} return 0; })();
  const bumpDailyWins = () => { dailyWins++; try { fs.writeFileSync(DAILY_WINS_FILE, JSON.stringify({date:mytDate(), wins:dailyWins})); } catch(_){} };
  // RESUME drift detection — set during sidecar load, compared to broker bal on first balance-seen event.
  let _resumeSidecarBal=null, _resumeStakeNext=null, _resumeDriftChecked=false;
  // RESUME=1: prefer the per-trade resume-state.json sidecar (written after EVERY trade); fall back to last [hb] in autotrader.log if missing.
  // The [hb] heartbeat fires every 5 min, so it can lag behind by several trades — that lag caused a wrong-stake recovery in session 14 (lossStreak=2 read instead of the actual 3, stake=$10.62 instead of $22.83).
  if (process.env.RESUME === '1' && !PAPER) {   // PAPER never resumes from the live sidecar — its balance is virtual (PAPER_START); loading live resume-state (e.g. a wiped $0.01) produced base-stake-$0 and killed the paper session (2026-07-09 fix).
    let loaded = false;
    try {
      const raw = fs.readFileSync(RESUME_STATE_FILE, 'utf8');
      const s = JSON.parse(raw);
      if (s && Number.isFinite(s.lossStreak) && Number.isFinite(s.stake)) {
        // Only honor sidecar if its account matches the launch ACCOUNT (don't bleed demo state into live).
        const launchAcct = (process.env.ACCOUNT || 'demo').toLowerCase();
        if (!s.account || s.account === launchAcct) {
          lossStreak = s.lossStreak;
          const _killAt = Number(process.env.KILL_AT_LOSS||0);
          // MART-MODE-CHANGE guard (2026-07-07 fix, after an L6→L7 RESUME carried the L6 base stake ($5.80 vs L7 $2.46)
          // → a 2.36× oversized ladder wiped 46% on a 5-loss streak): a saved stake is only valid for its own mode.
          // If the mode changed, reset to a FRESH ladder — streak 0, base stake recomputes for the NEW mode from live balance.
          const _modeReset = (s.mode && s.mode !== MART_MODE);
          if (_modeReset) { vlog(`[resume] MART-MODE CHANGED ${s.mode}→${MART_MODE} — resetting ladder to streak 0 (won't carry an ${s.mode}-sized stake into ${MART_MODE}); base stake recomputes for ${MART_MODE} from live balance`); lossStreak = 0; }
          const _killReset = (_killAt > 0 && lossStreak >= _killAt);   // never RESUME into a streak already at/past the kill threshold (would place the all-in) — reset to 0, base stake from live balance
          if (_killReset) { vlog(`[resume] KILL-AT-LOSS guard: restored streak ${lossStreak} >= ${_killAt} — resetting to 0 (won't resume into all-in), base stake seeds from live balance`); lossStreak = 0; }
          // Only restore a stake for a genuine MID-LADDER recovery (streak>0). At streak 0 there is no ladder to carry —
          // the stake MUST recompute as baseStake() for the CURRENT mode+balance (guardrail: a banked/flat session's saved
          // stake is mode-specific and must never seed the next session's base). (2026-07-07)
          if (!process.env.STAKE_INIT && !_killReset && !_modeReset && lossStreak > 0) process.env.STAKE_INIT = s.stake.toFixed(2);
          if (Number.isFinite(s.balance)) { _resumeSidecarBal = s.balance; _resumeStakeNext = _modeReset ? null : s.stake; }
          if (!_killReset && !_modeReset && s.streakLossCount && typeof s.streakLossCount === 'object') { for (const [_a,_n] of Object.entries(s.streakLossCount)) if (Number.isFinite(_n)) streakLossCount.set(_a, _n); if (streakLossCount.size) vlog(`[resume] seq0 retry-counts restored: ${JSON.stringify(Object.fromEntries(streakLossCount))} (per-asset blocks survive the pause)`); }
          vlog(`[resume] sidecar loaded: lossStreak=${lossStreak} stake=$${s.stake.toFixed(2)} bal=$${(s.balance||0).toFixed(2)} (ts=${s.ts||'?'}, after ${s.lastResult||'?'} ${s.lastAsset||''})`);
          loaded = true;
        } else {
          vlog(`[resume] sidecar account mismatch (file=${s.account} launch=${launchAcct}) — ignoring`);
        }
      }
    } catch (e) { /* file may not exist on first launch — silent fallback */ }
    if (!loaded) {
      try {
        const tail = fs.readFileSync(LOG, 'utf8').split('\n').reverse();
        const hb = tail.find(l => l.includes('[hb] ') && l.match(/lossStreak=\d+/));
        if (hb) { const m = hb.match(/lossStreak=(\d+).*stake=\$([\d.]+)/);
          if (m) { lossStreak = Number(m[1]); if (!process.env.STAKE_INIT) process.env.STAKE_INIT = m[2]; vlog(`[resume] fallback [hb] loaded: lossStreak=${lossStreak} stake=$${m[2]} (sidecar missing — may be stale by up to 5 min)`); } }
      } catch (e) { vlog('[resume] read failed: '+e.message); }
    }
  }
  let position=null, pending=null, evaluatedFor=null, stopped=false, finished=false, reqN=0;
  let _placeFailStreak=0;  // #4 watchdog: consecutive PLACE-FAIL → bot hung (broker WS silently dropped despite Chrome healthy)
  let _rfSkipLeft = 0;  // post-win skip counter (RF_POSTWIN_SKIP): entries to skip after each win
  let _higherLossStreak=0, _lowerLossStreak=0;  // direction-performance circuit breaker (per-session) — blocks new signals in a direction after N consecutive losses in that direction. Reset on ANY win.
  const DIR_CIRCUIT_LIMIT = Number(process.env.DIR_CIRCUIT_LIMIT || 3);
  let firstTradeMs=null, windDown=false, startBalance=null, peakBalance=null;     // peakBalance: max balance during session for drawdown calc
  let openCount=0, lastPosStateMs=0, extLogged=false, blockedSince=null;
  let lossStreakAlertedAt=0; // remembers highest streak we've already pushed an alert for (3..MAX-1)
  let maxLossStreak=0;  // session-only: highest lossStreak reached this session (shown in [winrate] log)
  const REFRESH_AFTER_TRADES = Number(process.env.REFRESH_AFTER_TRADES || 1);  // reload traderoom after this many completed trades, fired from the result handler when FLAT (1 = after every trade, 2026-06-13 per user). recovBusy defers it mid-recovery, so it never reloads during a live trade or an open streak — only once a trade has settled and the bot is idle.
  let tradesSinceRefresh = 0;
  // IDLE refresh (user 2026-06-23): when >0, DON'T reload immediately after a trade resolves (a fresh next-candle entry may be coming). Instead only reload if the bot stays FLAT with NO new entry for this long. Any new trade resets the clock. Overrides REFRESH_AFTER_TRADES.
  const REFRESH_IDLE_MS = Number(process.env.REFRESH_IDLE_MIN || 0) * 60 * 1000;
  let lastResolveMs = 0;  // wall-clock of last trade resolve while flat — basis for the idle-refresh timer
  const NO_TRADE_REFRESH_MS = Number(process.env.NO_TRADE_REFRESH_MIN || 15) * 60 * 1000;  // if 0 trades placed within this long after startup, reload page once (rules out stale-page glitch before the 30-min strike; 2026-06-09 per user)
  const botStartMs = Date.now();
  let noTradeRefreshed = false;
  // MAINTENANCE trigger: end session as soon as ≥MAINT_DISABLE_THRESHOLD assets are auto-disabled
  // (stale feed). Outer loop waits 1h before relaunching to let the broker side recover.
  const MAINT_DISABLE_THRESHOLD = Number(process.env.MAINT_DISABLE_THRESHOLD || 2);
  const trades=[];
  const candleReq = {};   // request_id -> asset_id (seed attribution)
  const assetPnL = {};    // per-asset session stats: id -> {W,L,T,pnl}
  const staleSkipCount = {}; // asset_id -> consecutive fresh=false skips this session
  let _evalCount = 0, _sigCount = 0, _skipCount = 0;  // signal-flow proof counters since last [hb] (user 2026-07-04: heartbeat must show the bot is actively evaluating, not passively idle)
  // ML meta-gate state: pending self-label queue + [hb] counters. Init loads logs/ml-state.json (seeded offline).
  const _mlQueue = []; let _mlScored = 0, _mlSkips = 0, _mlLabeled = 0, _mlLabWins = 0;
  const _rfMlQueue = [];  // RF-ML self-label queue: every run-follow signal (taken or ML-skipped) labels from the entry candle's own colour
  // stream-health guard: rolling label outcomes [{t,w}] + suspend/soft state. PERSISTED across relaunches
  // (2026-07-09 gap fix): the bot relaunches every bank/pause — without persistence the guard restarts blind for
  // the 6-15 min it takes to refill, which is exactly the window the 9-streak lived in. Stale entries (>45 min) drop.
  const STREAM_RING_FILE = path.join(LOGS_DIR, 'stream-ring.json');
  const _streamRing = (() => { try {
    const a = JSON.parse(fs.readFileSync(STREAM_RING_FILE, 'utf8'));
    const cut = Date.now()/1000 - 45*60;
    return Array.isArray(a) ? a.filter(x => x && x.t > cut) : [];
  } catch (_) { return []; } })();
  let _streamSuspended = false, _streamSoftWarned = false, _streamFade = false;
  let _rfHoldDir = null, _rfHoldAsset = null, _rfHoldFrom = null;   // RF seq1-HOLD: locked recovery {dir, asset}, + last-fired candle from (dedup)
  let _rfLastPlacedAsset = null;   // RF no-repeat: id of the most recently PLACED asset (skip an immediate re-entry on it)
  if (FCB_ML || RF_ML) { const r = mlScorer.init(LOGS_DIR, { keep: ML_KEEP, shadow: ML_SHADOW, keepRungs: process.env.ML_KEEP_RUNGS || null, file: RF_ML ? 'ml-state-rf.json' : 'ml-state.json' });
    if (r.ok) vlog(`[ml] scorer active (${RF_ML?'run-follow':'fcb'}) · ${r.feats} feats · seen ${r.seen} (live ${r.liveSeen}) · keep ${Math.round(ML_KEEP*100)}%${ML_SHADOW?' · SHADOW (no skips)':''}`);
    else vlog(`[ml] DISABLED — ${r.err}`); }
  const sessionDisabled = new Set(); // asset_ids disabled for the rest of the session (auto-arms keepalive on first add)
  const STALE_DISABLE_THRESHOLD = Number(process.env.STALE_DISABLE_THRESHOLD || 5);
  // Danger-zone alert/edge-filter threshold: default 3 losses (early warning at streak 3 — set 2026-06-15 per user). Override via env.
  const LOSS_STREAK_ALERT_AT = Number(process.env.LOSS_STREAK_ALERT_AT || 3);
  // DANGER-RECOVERY lock-in threshold: a WIN clearing a streak >= this ends the session. Default 4 (don't bank too eagerly on a streak-3 recovery — 2026-06-15 per user). Override via env.
  const DANGER_RECOVERY_AT = Number(process.env.DANGER_RECOVERY_AT || 4);
  // Loss-streak cooldown (user 2026-06-20): on a LOSS reaching this streak, END the session so the outer auto-loop
  // cools off 15 min then relaunches RESUME=1 — pauses the martingale ladder mid-run to let volatility settle, then
  // continues the streak. Fires on the loss event only (not on resume startup), so it re-triggers at each new
  // danger-level loss (3,4,5…). LS_PAUSE_AT=0 disables.
  const LS_PAUSE_AT = Number(process.env.LS_PAUSE_AT || 0);
  // Post-loss cooldown (user 2026-06-30): after a LOSS, wait this many MINUTES before the next entry — don't chain recovery
  // entries back-to-back (anti-clustering: spaces martingale rungs out so a bad regime can shift). Applies while lossStreak>0.
  const LOSS_COOLDOWN_MS = Number(process.env.LOSS_COOLDOWN_MIN || 0) * 60000;
  const ENTRY_COOLDOWN_MS = Number(process.env.ENTRY_COOLDOWN_SEC || 0) * 1000;  // inter-trade pause (user 2026-07-07): after EVERY trade resolves, wait this long before the next entry (spaces trades out). 0 = off.
  const KILL_AT_LOSS = (process.env.KILL_AT_LOSS === 'auto' || process.env.KILL_AT_LOSS === '-1') ? (MAX_LOSS_STREAK - 1) : Number(process.env.KILL_AT_LOSS || 0);  // HARD-stop when lossStreak reaches this on a LOSS — ends BEFORE the all-in rung, preserving the rest of the balance. `auto`/`-1` = MAX_LOSS_STREAK − 1 = "one before the all-in" (L7→6, L6→5, L5→4), auto-adjusts with the mode (user 2026-06-22). 0=off. Caps per-streak drawdown but LOCKS IN those losses (no recovery). Distinct from LS_PAUSE_AT.
  let keepaliveSpawned = false;

  // Sorted-closes cache per asset — invalidated when a new closed bar lands (size changes).
  // Same cache stores aligned highs/lows arrays so evalAssetPB doesn't re-sort for PSAR.
  const _arrCache = new WeakMap();
  function getSortedArrays(s) {
    const cached = _arrCache.get(s);
    const size = s.closesByFrom.size;
    if (cached && cached.size === size) return cached;
    const froms = [...s.closesByFrom.keys()].sort((a,b)=>a-b);
    const closes = new Array(froms.length), highs = new Array(froms.length), lows = new Array(froms.length);
    let allHL = true;
    for (let i=0;i<froms.length;i++){
      const f = froms[i];
      closes[i] = s.closesByFrom.get(f);
      const h = s.highsByFrom.get(f), l = s.lowsByFrom.get(f);
      if (h == null || l == null) allHL = false;
      highs[i] = h; lows[i] = l;
    }
    const next = { size, froms, closes, highs, lows, allHL };
    _arrCache.set(s, next);
    return next;
  }
  const closesArr = s => getSortedArrays(s).closes;
  const baseStake = () => Math.max(MIN_STAKE, roundCent(UNIT * Math.floor((balance||0)/TIER)));   // floor at broker min ($1) — sub-min stakes get silently rejected (never open)

  // RESUME DRIFT: compare sidecar bal to broker bal once on first balance-seen.
  // Bot kill mid-trade leaves the broker resolving the trade WITHOUT writing the sidecar →
  // next launch loads stale state. This patches lossStreak/stake to reflect missed losses.
  // SAFETY: if drift is implausibly large (>10× next stake or >50% of sidecar bal), treat as a
  // deposit/withdrawal not a missed trade — pause for manual review instead of auto-patching.
  function checkResumeDrift() {
    if (_resumeDriftChecked || !balanceSeen || _resumeSidecarBal == null || _resumeStakeNext == null) return;
    _resumeDriftChecked = true;
    const drift = _resumeSidecarBal - balance;  // positive = missed LOSS(es); negative = missed WIN
    if (Math.abs(drift) < 0.5) { vlog(`[drift] sidecarBal=$${_resumeSidecarBal.toFixed(2)} brokerBal=$${balance.toFixed(2)} drift=$${drift.toFixed(2)} — within tolerance, no patch`); return; }
    const implausible = Math.abs(drift) > 10 * _resumeStakeNext || Math.abs(drift) > 0.5 * _resumeSidecarBal;
    if (implausible) {
      const dir = drift > 0 ? 'WITHDRAWAL?' : 'DEPOSIT?';
      const msg = `⚠️ RESUME DRIFT implausible (${dir})\nsidecarBal $${_resumeSidecarBal.toFixed(2)} → brokerBal $${balance.toFixed(2)} (drift ${drift>=0?'+':''}$${drift.toFixed(2)})\nnextStake $${_resumeStakeNext.toFixed(2)} — drift > 10× stake or > 50% sidecar bal\npausing for manual review (lossStreak unchanged at ${lossStreak})`;
      vlog('[drift] ' + msg.replace(/\n/g,' · '));
      out(msg);
      stopped = true;
      return;
    }
    if (drift > 0) {
      // Cascade: subtract each successive martingale stake until drift exhausted.
      let remaining = drift, curStake = _resumeStakeNext, missedLosses = 0;
      while (remaining >= curStake * 0.5 && lossStreak < MAX_LOSS_STREAK) {
        remaining -= curStake;
        lossStreak++;
        missedLosses++;
        curStake = (lossStreak >= MAX_LOSS_STREAK - 1) ? floorCent(balance) : roundCent(curStake * MULT);
      }
      stake = curStake;
      process.env.STAKE_INIT = String(curStake.toFixed(2));
      const msg = `⚠️ RESUME DRIFT detected (missed LOSS)\nsidecarBal $${_resumeSidecarBal.toFixed(2)} → brokerBal $${balance.toFixed(2)} (−$${drift.toFixed(2)})\n${missedLosses}× missed loss(es) (cascaded, residual $${remaining.toFixed(2)})\npatched: lossStreak=${lossStreak} stake=$${stake.toFixed(2)}`;
      vlog('[drift] ' + msg.replace(/\n/g,' · '));
      out(msg);
    } else {
      lossStreak = 0;
      stake = baseStake();
      process.env.STAKE_INIT = String(stake.toFixed(2));
      const msg = `⚠️ RESUME DRIFT detected (missed WIN)\nbrokerBal $${balance.toFixed(2)} > sidecarBal $${_resumeSidecarBal.toFixed(2)} (+$${(-drift).toFixed(2)})\npatched: lossStreak=0 stake=$${stake.toFixed(2)}`;
      vlog('[drift] ' + msg.replace(/\n/g,' · '));
      out(msg);
    }
  }

  function setBalanceFrom(msg) {
    // search common shapes for our balance id + amount
    const scan = o => {
      if (!o || typeof o !== 'object') return;
      if ((o.id===BALANCE_ID || o.balance_id===BALANCE_ID) && (o.amount!=null)) { balance=Number(o.amount); balanceSeen=true; if (o.user_id) { USER_ID=o.user_id; if (BLITZ && !blitzPosSubbed) subscribeBlitzPositions(); } }
      for (const k in o) if (typeof o[k]==='object') scan(o[k]);
    };
    scan(msg);
    checkResumeDrift();
  }

  function handle(payload) {
    let p; try { p = JSON.parse(payload); } catch { return; }
    const n = p.name;
    if (DRY && /balance/i.test(n||'') && balDumps<4) { balDumps++; vlog('BALMSG '+n+': '+payload.slice(0,300)); }
    if (n==='timeSync') { serverMs=p.msg; tick(); return; }
    // Balance is SEEDED ONCE at startup, then tracked purely from deal P&L in resolve() — feed reads land mid-settlement and would drift it, so ignore them after seeding.
    if (n==='balances' && Array.isArray(p.msg)) { for (const bal of p.msg) if (bal.id===BALANCE_ID){ if (bal.user_id && !USER_ID) { USER_ID=bal.user_id; if (BLITZ && !blitzPosSubbed) subscribeBlitzPositions(); } if (!balanceSeen){ balance=Number(bal.amount); balanceSeen=true; checkResumeDrift(); } } return; }
    if (/balance/i.test(n||'')) { if (!balanceSeen) setBalanceFrom(p.msg); return; }
    if (n==='candles' && p.msg && Array.isArray(p.msg.candles)) {
      const cs = p.msg.candles.filter(c=>c.to-c.from===60); if (!cs.length) return;
      const id = candleReq[p.request_id] || assetByValue(cs[Math.floor(cs.length/2)].close);
      if (id && st[id]) for (const c of cs) {
        if (!st[id].closesByFrom.has(c.from)) st[id].closesByFrom.set(c.from, c.close);
        if (c.open != null && !st[id].opensByFrom.has(c.from)) st[id].opensByFrom.set(c.from, c.open);
        if (c.max  != null && !st[id].highsByFrom.has(c.from)) st[id].highsByFrom.set(c.from, c.max);
        if (c.min  != null && !st[id].lowsByFrom.has(c.from))  st[id].lowsByFrom.set(c.from, c.min);
      }
      return;
    }
    if (n==='candle-generated' && p.msg && p.msg.size===60) {
      const m=p.msg, id=m.active_id;
      if (BLOCKLIST.has(id)) return;  // removed/blocked asset — ignore its feed entirely (never auto-register or trade)
      if (SELF_SUBSCRIBE && !st[id]) return;  // SELF_SUBSCRIBE = curated roster only — ignore stray open-panel feeds (no auto-register of a 19th asset, user 2026-06-26)
      // Auto-register unknown active_ids — no manual ASSETS/RANGES edit needed for new charts.
      // Defers seed request to a background interval (every 2 s) that catches new ids and fetches their history.
      if (!st[id]) { ASSETS[id] = ASSETS[id] || ('asset-'+id); st[id] = { closesByFrom:new Map(), opensByFrom:new Map(), highsByFrom:new Map(), lowsByFrom:new Map(), cur:null, price:null, payout:({77:0.89,79:0.89,84:0.89,1857:0.88,2045:0.89,2048:0.89,2188:0.89,2299:0.88,2432:0.88}[id]||0.88), needsSeed:true }; vlog(`[auto-register] new active_id ${id} as ${ASSETS[id]}`); }
      const s = st[id];
      if (s.cur && m.from!==s.cur.from) {
        if (!s.closesByFrom.has(s.cur.from)) s.closesByFrom.set(s.cur.from, s.cur.close);
        if (!s.opensByFrom.has(s.cur.from)) s.opensByFrom.set(s.cur.from, s.cur.open);
        if (!s.highsByFrom.has(s.cur.from)) s.highsByFrom.set(s.cur.from, s.cur.max);
        if (!s.lowsByFrom.has(s.cur.from))  s.lowsByFrom.set(s.cur.from, s.cur.min);
        // PAPER settlement: digital settles at close[entryFrom+60] (1 candle); Blitz holds BLITZ_EXPIRY → settle +N candles.
        const _settleOff = BLITZ ? Math.max(60, Math.round(BLITZ_EXPIRY/60)*60) : 60;
        if (PAPER && position && position.paper && String(position.asset)===String(id) && s.cur.from === position.entryFrom + _settleOff) {
          const entryPx = s.closesByFrom.get(position.entryFrom), settlePx = s.cur.close;
          if (entryPx != null && settlePx != null) {
            const pay = s.payout || 0.87, buy = position.stake;
            const eff = settlePx===entryPx ? buy : ((position.dir==='HIGHER' ? settlePx>entryPx : settlePx<entryPx) ? buy*(1+pay) : 0);
            resolve({ buy_amount: buy, close_effect_amount: eff });
          } else position=null;
        }
      }
      s.cur = { from:m.from, to:m.to, open:m.open, close:m.close, min:m.min, max:m.max };
      s.curAt = serverMs;   // freshness stamp for the Blitz tradeable gate (candle-native; digital uses priceAt instead)
      return;
    }
    if (n==='positions-state' && p.msg && Array.isArray(p.msg.positions)) { openCount=p.msg.positions.length; lastPosStateMs=serverMs||lastPosStateMs; return; }
    if (BLITZ && n==='initialization-data' && p.msg && p.msg.blitz && p.msg.blitz.actives) {   // Blitz payout feed: payout% = 100 - commission (captured 2026-07-03)
      const acts = p.msg.blitz.actives;
      for (const id in st) { const a = acts[id]; if (a && a.enabled!==false && a.option && a.option.profit && a.option.profit.commission!=null) st[id].payout = (100 - a.option.profit.commission)/100; }
      return;
    }
    if (SELF_SUBSCRIBE && n==='instruments' && p.msg && Array.isArray(p.msg.instruments) && p.msg.instruments.length && p.msg.instruments[0].index!=null) {
      // self-subscribe bootstrap: get-instruments response → pick the 60s instrument's index → subscribe its price stream (gives instrument_index + expiry + strikes for placement)
      const aid=p.msg.instruments[0].asset_id;
      if (aid!=null && st[aid] && st[aid].instrIndex==null) {
        // pick the earliest 1-min instrument that is still TRADEABLE (>40s to expiry, past the deadtime) — i.e. the next-candle
        // option. Picking sixty[0] (soonest) grabbed the one already expiring/in deadtime → fresh=false → asset never placed (BUG fix user 2026-06-27).
        const nowSec=(serverMs||Date.now())/1000;
        const sixty=p.msg.instruments.filter(x=>x.period===60 && x.expiration>nowSec+40).sort((a,b)=>a.expiration-b.expiration);
        const pick=sixty[0]||p.msg.instruments.filter(x=>x.expiration>nowSec+40).sort((a,b)=>a.expiration-b.expiration)[0]||p.msg.instruments.slice().sort((a,b)=>a.expiration-b.expiration)[0];
        if (pick) { st[aid].instrIndex=pick.index;
          const sub={ name:'subscribeMessage', request_id:'ssp'+(++reqN), msg:{ name:'trading-settings.digital-option-client-price-generated', version:'1.0', params:{ routingFilters:{ instrument_type:'digital-option', asset_id:Number(aid), instrument_index:pick.index } } } };
          page.evaluate(o=>{ const s=window.__iqsock; if(s&&s.readyState===1) s.send(JSON.stringify(o)); }, sub).catch(()=>{});
          vlog(`[self-subscribe] ${ASSETS[aid]||aid} idx=${pick.index} exp=${pick.expiration?Math.round(pick.expiration-nowSec)+'s':'?'} → price subscribed`);
        }
      }
      return;
    }
    if (n==='digital-option-client-price-generated' && p.msg && st[p.msg.asset_id]) { st[p.msg.asset_id].price=p.msg; st[p.msg.asset_id].priceAt=serverMs; return; }  // priceAt: wall-clock (broker) receipt time of the last live quote — basis for the stale-quote guard
    if (n==='digital-option-placed') { if (pending && !pending.orderId){ pending.orderId=p.msg&&p.msg.id; vlog('PLACED ok id='+pending.orderId); } return; }
    if (n==='position-changed' && p.msg && p.msg.raw_event) {
      const rB = p.msg.raw_event.binary_options_option_changed1;   // Blitz path (option_type 'blitz', captured 2026-07-03)
      if (rB && rB.option_type==='blitz') {
        // link on OPEN (match by active_id — single-position model, so no ambiguity)
        if (pending && pending.blitz && rB.result==='opened' && rB.active_id===Number(pending.asset)) {
          position={posId:rB.option_id,orderId:pending.orderId,asset:pending.asset,dir:pending.dir,stake:pending.stake,m10:pending.m10,entryC:pending.entryC,er:pending.er,prevColours:pending.prevColours,opp:pending.opp,k:pending.k,body:pending.body,strat:pending.strat,run:pending.run,fade:pending.fade,ptype:pending.ptype,flip:pending.flip,blitz:true};
          pending=null; vlog('BLITZ-OPENED id='+rB.option_id);
        }
        // settle on CLOSE (result: win | loose | equal) — map to resolve()'s buy/close_effect contract
        if (position && position.blitz && rB.option_id===position.posId && rB.result!=='opened') {
          const buy=Number(rB.amount); const eff = rB.result==='win' ? Number(rB.profit_amount||0) : (rB.result==='equal' ? buy : 0);
          resolve({ buy_amount:buy, close_effect_amount:eff });
        }
        return;
      }
      const r = p.msg.raw_event.digital_options_position_changed1; if (!r) return;
      // link our placed order to its position; fall back to asset-match so an order is never left untracked (prevents the leftover-position deadlock)
      if (pending && r.status==='open' && (
            (pending.orderId && Array.isArray(r.order_ids) && r.order_ids.includes(pending.orderId)) ||
            (r.instrument_active_id===Number(pending.asset))
          )) {
        position={posId:r.id,orderId:pending.orderId,asset:pending.asset,dir:pending.dir,stake:pending.stake,m10:pending.m10,entryC:pending.entryC,er:pending.er,prevColours:pending.prevColours,opp:pending.opp,k:pending.k,body:pending.body,strat:pending.strat,run:pending.run,fade:pending.fade,ptype:pending.ptype,flip:pending.flip}; pending=null;
      }
      if (position && r.id===position.posId && r.status==='closed') resolve(r);
      return;
    }
  }

  function resolve(r) {
    const buy=Number(r.buy_amount), eff=Number(r.close_effect_amount);
    const kind = eff>=buy*1.5 ? 'WIN' : (eff<=buy*0.5 ? 'LOSS' : 'TIE');
    balance = (balance||0) + (eff-buy);
    if (peakBalance===null || balance>peakBalance) peakBalance = balance;
    const a = position.asset, dir = position.dir;
    trades.push({ asset:ASSETS[a], dir:position.dir, stake:buy, kind, pnl:eff-buy, k:position.k, body:position.body, opp:position.opp, strat:position.strat, run:position.run, at:serverMs });
    const ap = assetPnL[a] = assetPnL[a] || { W:0, L:0, T:0, pnl:0 };
    ap[kind==='WIN'?'W':kind==='LOSS'?'L':'T']++; ap.pnl += (eff-buy);
    const prevLossStreak = lossStreak;  // captured for danger-zone-recovery-stop check below
    if (RF_ML && mlScorer.active() && kind !== 'TIE') try { mlScorer.observeRung(prevLossStreak, kind === 'WIN'); } catch (_) {}  // per-rung outcome window → adaptive rung tightener (2026-07-09)
    // research log: colour of the candle before the signal candle + this trade's result (entry vs recovery leg distinguished by streak)
    try { fs.appendFileSync(PREV_CANDLE_LOG, JSON.stringify({ ts:new Date(serverMs).toISOString(), asset:ASSETS[a], dir, prevColours:position.prevColours||['?','?'], result:kind, entry:prevLossStreak===0, streak:prevLossStreak, stake:buy, pnl:Number((eff-buy).toFixed(2)) })+'\n'); } catch(_) {}
    if (kind==='WIN'){ st[a].payout=eff/buy-1; wins++; bumpDailyWins(); lossStreak=0; lossStreakAlertedAt=0; stake=baseStake(); _higherLossStreak=0; _lowerLossStreak=0; lastLossAsset=null; streakLossCount.clear(); if (RF_POSTWIN_SKIP > 0) _rfSkipLeft = RF_POSTWIN_SKIP;  // arm post-win skip (weakest bucket)   // streak cleared → reset seq0 retry counts (all assets unblocked, usable again after recovery)
      // Win-press: a base-stake win (prevLossStreak===0) extends the ride; a recovery win (prevLossStreak>0) clears the ladder → fresh ride.
      if (STRATEGY==='trend-catcher') tcPressWins = prevLossStreak===0 ? tcPressWins+1 : 0;
      if (RECOVERY_ON) { recovAsset=null; recovNextDir=null; recovMode=null; recovLockDir=null; } }  // win clears the streak → recovery ends
    else if (kind==='LOSS'){ lossStreak++; lastLossAsset=a; lastLossMs=serverMs; streakLossCount.set(String(a), (streakLossCount.get(String(a))||0)+1);  // tally this asset's losses this streak for seq0 retry-limit
      if (lossStreak>maxLossStreak) maxLossStreak=lossStreak; stake = (lossStreak>=MAX_LOSS_STREAK-1) ? floorCent(balance) : roundCent(stake*MULT); if (position.dir==='HIGHER') _higherLossStreak++; else if (position.dir==='LOWER') _lowerLossStreak++;
      if (STRATEGY==='trend-catcher') tcPressWins=0;  // loss ends the press → normal martingale recovery takes over
      if (RECOVERY_ON) { recovAsset=a; recovAnchorMs=serverMs;  // mark last recovery activity (seq4 re-anchor timer)
        if (prevLossStreak===0 || recovMode==null) {  // first loss (or RESUME mid-recovery w/ no mode) → lock the recovery mode
          recovMode = RECOVERY_SEQ;
          recovLockDir = position.dir;  // original entry dir — seq1 holds it every leg; seq3 alternates once (leg1) then holds it
        }
        recovNextDir = (recovMode==='seq2' || recovMode==='seq4') ? (recovLockDir==='HIGHER'?'LOWER':'HIGHER')  // seq2/seq4 = REVERSAL (opposite dir)
                     : recovLockDir; } }  // seq1/seq3 = CONTINUATION (same/original dir). FINAL 2026-06-18: seq1=N2-cont · seq2=N2-rev · seq3=N3-cont · seq4=N3-rev (all wait nCand opposite-to-original candles + break-gate, re-anchor 20m).
    const pnl = eff-buy;
    const emoji = kind==='WIN' ? '🟢' : kind==='LOSS' ? '🔴' : '⚪';
    // Estimate wins-to-target: compounded growth via successive step-1 wins (each WIN grows bal → grows next baseStake).
    // Uses BASE stake (not current `stake`, which may be bumped by martingale after a LOSS).
    // Formula: bal × (1 + winPct)^N = target  →  N = ln(target/bal) / ln(1 + winPct), where winPct = (baseStake × 0.87) / bal
    let targetLine = '';
    if (TARGET_BAL > 0 && balance < TARGET_BAL) {
      const baseS = baseStake();
      if (baseS > 0) {
        const winPct = (baseS * 0.87) / balance;
        const n = Math.ceil(Math.log(TARGET_BAL / balance) / Math.log(1 + winPct));
        targetLine = ` · ~${n} to $${TARGET_BAL.toFixed(0)}`;
      }
      // ETA (user 2026-07-08): trailing pnl/min over the last 2h of settled trades (prev-candle-log, this trade
      // already appended above) — embeds skips/recoveries/bank-pauses. Clock time in MYT per user preference.
      try {
        const cutoff = Date.now() - 120 * 60000;
        const w = fs.readFileSync(PREV_CANDLE_LOG, 'utf8').trim().split('\n').slice(-300)
          .map(l => { try { return JSON.parse(l); } catch (_) { return null; } })
          .filter(x => x && Date.parse(x.ts) >= cutoff);
        if (w.length >= 5) {
          // ACTIVE minutes, not wall-clock (2026-07-08 fix): cap inter-trade gaps at 10 min so bot downtime
          // (teardowns, stops) doesn't dilute the rate — bank pauses (7 min) still count as real overhead.
          let spanMin = 0;
          for (let i = 1; i < w.length; i++) spanMin += Math.min((Date.parse(w[i].ts) - Date.parse(w[i-1].ts)) / 60000, 10);
          spanMin += Math.min((Date.now() - Date.parse(w[w.length-1].ts)) / 60000, 10);
          const rate = w.reduce((s2, x) => s2 + (x.pnl || 0), 0) / spanMin;
          if (spanMin > 10 && rate > 0) {
            const mins = (TARGET_BAL - balance) / rate;
            const clock = new Date(Date.now() + mins * 60000).toLocaleTimeString('en-GB', { timeZone: 'Asia/Kuala_Lumpur', hour: '2-digit', minute: '2-digit' });
            targetLine += ` · ETA ~${clock} MYT (${Math.round(mins)}m)`;
          }
        }
      } catch (_) {}
    }
    // TG result push — de-redundified 2026-07-08 (user audit): dropped [run N] (constant for RF, lives in READY cfg),
    // pay% (derivable pnl÷stake), streak 0/x on wins (always 0), and `today NW` (already in READY + SESSION END).
    // Streak shows only when the ladder is live (>0). Non-RF extras (K/body/OPP/fade) keep their conditionals.
    out(`${emoji} ${kind} ${ASSETS[a]} ${dir}${RF?(position.flip?' · INVERSE ⇄':' · follow'):`${position.ptype?` ${position.ptype}`:(position.fade?` F${position.fade}`:'')}${position.run!=null?` [run ${position.run}]`:''}`}${position.opp?' (OPP)':''}${position.k!=null?` · K=${position.k.toFixed(2)}σ`:''}${position.body!=null?` body=${position.body.toFixed(2)}×`:''}\nstake $${buy.toFixed(2)} · pnl ${pnl>=0?'+':''}$${pnl.toFixed(2)} · bal $${balance.toFixed(2)}\nnext $${stake.toFixed(2)}${lossStreak>0?` · streak ${lossStreak}/${MAX_LOSS_STREAK}`:''} · wins ${wins}/${MAX_WINS}${targetLine}`);
    // MONITOR REDESIGN (2026-07-08): out() above only reaches Telegram/stdout — the LOG never carried results,
    // so external monitors had to diff [winrate] counters. Emit ONE machine-parseable RESULT line per settle,
    // plus logs/live-status.json — a single snapshot of everything a status check needs (balance, streak, session
    // W/L/pnl, last trade, ML gate stats) instead of reconstructing it from grep archaeology.
    const _sW = trades.filter(t=>t.kind==='WIN').length, _sL = trades.filter(t=>t.kind==='LOSS').length, _sT = trades.filter(t=>t.kind==='TIE').length;
    const _sPnl = trades.reduce((s,t)=>s+t.pnl,0);
    vlog(`RESULT ${kind} ${ASSETS[a]} ${dir} $${buy.toFixed(2)} ${pnl>=0?'+':''}$${pnl.toFixed(2)} · bal $${balance.toFixed(2)} · streak ${lossStreak}/${MAX_LOSS_STREAK} next $${stake.toFixed(2)} · session ${_sW}W/${_sL}L${_sT?`/${_sT}T`:''} ${_sPnl>=0?'+':''}$${_sPnl.toFixed(2)} · wins ${wins}/${MAX_WINS}${targetLine}`);
    try { fs.writeFileSync(path.join(LOGS_DIR, 'live-status.json'), JSON.stringify({
      ts: new Date(serverMs).toISOString(), balance: Number(balance.toFixed(2)), startBalance, peakBalance,
      lossStreak, maxLossStreak: MAX_LOSS_STREAK, nextStake: stake, wins, maxWins: MAX_WINS,
      session: { W: _sW, L: _sL, T: _sT, pnl: Number(_sPnl.toFixed(2)) },
      last: { kind, asset: ASSETS[a], dir, stake: buy, pnl: Number(pnl.toFixed(2)) },
      target: TARGET_BAL || null, strategy: STRATEGY, mode: MART_MODE,
      ml: ((FCB_ML || RF_ML) && mlScorer.active()) ? mlScorer.stats() : null,
      stream: STREAM_GUARD ? { wr: _streamRing.length ? Number((_streamRing.slice(-STREAM_GUARD_N).reduce((a,b)=>a+b.w,0)/Math.min(_streamRing.length,STREAM_GUARD_N)).toFixed(3)) : null, n: Math.min(_streamRing.length, STREAM_GUARD_N), suspended: _streamSuspended, fade: _streamFade } : null,
    }, null, 1)); } catch (_) {}
    const pos_dir = position.dir;  // capture before null for downstream uses
    position=null;
    resubscribeAsset(a);  // flush throttled feed buffer post-trade (RESUB_ON_RESOLVE=0 to disable)
    // Persist resume state AFTER every trade (sidecar) — so a hard kill between heartbeats doesn't lose the latest stake/streak.
    // Atomic write: tmp + rename so a crash mid-write can't corrupt the file (a missing sidecar falls back to [hb] which is the prior behavior).
    if (!PAPER) try {
      const payload = JSON.stringify({
        lossStreak, stake, wins, balance,
        account: (process.env.ACCOUNT || 'demo').toLowerCase(),
        mode: MART_MODE,   // record ladder mode — RESUME must NOT carry an L6-sized stake into an L7 session (2026-07-07 fix)
        lastResult: kind, lastAsset: ASSETS[a], ts: new Date().toISOString(),
        maxWins: MAX_WINS, maxLossStreak: MAX_LOSS_STREAK,
        streakLossCount: Object.fromEntries(streakLossCount),  // seq0 retry-once tracking — persisted so per-asset blocks survive a LS_PAUSE/RESUME (user 2026-06-21)
      }, null, 2);
      fs.writeFileSync(RESUME_STATE_FILE + '.tmp', payload);
      fs.renameSync(RESUME_STATE_FILE + '.tmp', RESUME_STATE_FILE);
    } catch (e) { vlog('[resume-write-err] ' + e.message); }
    // SYSTEM WINRATE TRACKER (all-time across sessions): bump W/L per direction + per MYT hour, dump rolling [winrate] line.
    // PnL tracking removed 2026-06-03 evening per user — only W/L/T counts.
    if (!PAPER) try {
      let stats = { W:0, L:0, T:0, byDir: { HIGHER:{W:0,L:0,T:0}, LOWER:{W:0,L:0,T:0} }, byHour: {} };
      try { stats = JSON.parse(fs.readFileSync(SYSTEM_STATS_FILE, 'utf8')); } catch (_) {}
      if (!stats.byHour) stats.byHour = {};
      const k = kind === 'WIN' ? 'W' : kind === 'LOSS' ? 'L' : 'T';
      stats[k]++;
      if (pos_dir === 'HIGHER' || pos_dir === 'LOWER') {
        const d = stats.byDir[pos_dir];
        d[k]++;
      }
      // Per MYT hour-of-day stats (UTC+8). Bucket key = 0-23.
      const hour = String(new Date((serverMs || Date.now()) + 8 * 3600 * 1000).getUTCHours()).padStart(2, '0');
      const hr = stats.byHour[hour] = stats.byHour[hour] || { W:0, L:0, T:0 };
      hr[k]++;
      fs.writeFileSync(SYSTEM_STATS_FILE, JSON.stringify(stats, null, 2));
      const wr = (W, L) => { const n = W + L; return n ? (W / n * 100).toFixed(1) + '%' : 'n/a'; };
      const h = stats.byDir.HIGHER, lo = stats.byDir.LOWER;
      vlog(`[winrate] n=${stats.W + stats.L + stats.T}  total ${stats.W}W/${stats.L}L ${wr(stats.W, stats.L)}  ·  session max-streak ${maxLossStreak}  ·  HIGHER ${h.W}/${h.W + h.L} (${wr(h.W, h.L)})  ·  LOWER ${lo.W}/${lo.W + lo.L} (${wr(lo.W, lo.L)})`);
    } catch (e) { vlog('[winrate-err] ' + e.message); }
    // PAGE REFRESH: trade-count based (every REFRESH_AFTER_TRADES trades) — see the trigger at the end of this handler + refreshTraderoom().
    if (windDown && kind==='WIN') return finish(`${SESSION_CAP_MS/60000}-min cap reached + win`);
    // TARGET_BAL auto-finish (added 2026-06-02 after iter 5 missed-target incident): the moment bal crosses the
    // target threshold, end the session — don't keep trading toward MAX_WINS where a subsequent loss could push
    // bal back below target. Outer loop sees `TARGET_BAL reached` and stops the auto-loop.
    if (TARGET_BAL > 0 && balance >= TARGET_BAL) return finish(`TARGET_BAL reached: bal $${balance.toFixed(2)} >= $${TARGET_BAL.toFixed(0)}`);
    if (wins>=MAX_WINS) return finish(`TARGET reached: ${wins} wins`);
    if (lossStreak>=MAX_LOSS_STREAK) return finish(`KILL-SWITCH: ${lossStreak} consecutive losses`);
    if (KILL_AT_LOSS > 0 && kind==='LOSS' && lossStreak >= KILL_AT_LOSS && lossStreak < MAX_LOSS_STREAK) return finish(`KILL-AT-LOSS: ${lossStreak} consecutive losses — hard stop before the all-in rung`);
    // Danger-zone recovery stop: any WIN that clears a loss-streak >= DANGER_RECOVERY_AT (default 4) ends the session.
    // Rationale: the recovery payout has cleared the prior losses + base profit; further trades risk re-entering the danger zone for marginal gain.
    // Disable with DANGER_RECOVERY_STOP=0 (default ON).
    if (kind==='WIN' && prevLossStreak >= DANGER_RECOVERY_AT && process.env.DANGER_RECOVERY_STOP !== '0' && RECOVERY_SEQ !== 'seq1') {  // seq1: no danger-recovery lock-in — only the hard KILL stops the ladder (user 2026-06-26)
      return finish(`DANGER-RECOVERY: WIN cleared loss-streak ${prevLossStreak}/${MAX_LOSS_STREAK} — locking in`);
    }
    // Loss-streak cooldown (user 2026-06-20): a LOSS reaching lossStreak >= LS_PAUSE_AT ends the session → outer loop
    // waits 15 min then RESUME=1 (resumes the ladder). Below MAX (wipe) level; KILL-SWITCH (above) handles streak 6.
    if (LS_PAUSE_AT > 0 && kind==='LOSS' && lossStreak === LS_PAUSE_AT && RECOVERY_SEQ !== 'seq1') {  // seq1: no LS-pause cooldown — only the hard KILL stops it (user 2026-06-26)  // pause ONLY when the streak first hits exactly LS_PAUSE_AT (user 2026-06-22: was `>=`, which re-fired at 4,5,…; now one-time cool-off at streak 3, then rides the ladder to kill with NO further pauses)
      out(`❄️ COOLING OFF — ${lossStreak} losses, pausing ~15 min, ladder resumes after`);  // trimmed 2026-07-04 (streak/next-stake already in the preceding LOSS push)
      return finish(`LOSS-STREAK-PAUSE: ${lossStreak} losses in a row — cooling off, resume ladder after`);
    }
    // #2: danger-zone alert — fire once at each new lossStreak level >= LOSS_STREAK_ALERT_AT (default 3)
    if (lossStreak >= LOSS_STREAK_ALERT_AT && lossStreak > lossStreakAlertedAt && lossStreak < MAX_LOSS_STREAK) {
      lossStreakAlertedAt = lossStreak;
      const remaining = MAX_LOSS_STREAK - lossStreak;
      vlog(`[danger] lossStreak ${lossStreak}/${MAX_LOSS_STREAK} · ${remaining} from wipe · next $${stake.toFixed(2)} · bal $${balance.toFixed(2)}`);
    }
    if (stake>balance) return finish(`INSUFFICIENT: nextStake $${stake.toFixed(2)} > bal $${balance.toFixed(2)}`);
    if (STOP_DD_PCT > 0 && peakBalance>0) {
      const ddPct = (peakBalance - balance) / peakBalance * 100;
      if (ddPct >= STOP_DD_PCT) return finish(`DD-STOP: drawdown ${ddPct.toFixed(2)}% from peak $${peakBalance.toFixed(2)} >= ${STOP_DD_PCT}%`);
    }
    // DAY-PEAK DD BACKSTOP (2026-07-09 gap fix): session peaks reset every bank/pause relaunch, so a slow bleed
    // across sessions (the 9-streak lost 27% over THREE sessions) never trips the session stop. Track the MYT-day
    // peak in a sidecar; DAY_DD_STOP_PCT below it = DD-STOP hard stop (outer loop does not resume).
    if (DAY_DD_STOP_PCT > 0) try {
      const dayKey = new Date(serverMs).toLocaleDateString('en-CA', { timeZone: 'Asia/Kuala_Lumpur' });
      let dp = null; try { dp = JSON.parse(fs.readFileSync(DAY_PEAK_FILE, 'utf8')); } catch (_) {}
      if (!dp || dp.day !== dayKey) dp = { day: dayKey, peak: balance };
      if (balance > dp.peak) dp.peak = balance;
      fs.writeFileSync(DAY_PEAK_FILE, JSON.stringify(dp));
      const dayDd = (dp.peak - balance) / dp.peak * 100;
      if (dayDd >= DAY_DD_STOP_PCT) return finish(`DD-STOP: DAY drawdown ${dayDd.toFixed(2)}% from day peak $${dp.peak.toFixed(2)} >= ${DAY_DD_STOP_PCT}%`);
    } catch (_) {}
    // TRADE-COUNT PAGE REFRESH (2026-06-08 per user): reload the traderoom every REFRESH_AFTER_TRADES completed trades (when flat).
    // Trend Catcher: NEVER reload mid-ride. A reload tears down the candle feed for the re-seed window; firing it between
    // trade 1 (win) and the trade-2 continuation, or during martingale recovery, breaks the ride / misses recovery entries.
    // Defer while in recovery (lossStreak>0) or mid win-press (tcPressWins 1..cap-1 = expecting a continuation). The counter
    // keeps incrementing while deferred, so the reload still fires — at the next safe idle boundary (cap reached / recovery cleared).
    lastEntryDoneMs = serverMs;   // inter-trade cooldown clock — starts when a trade resolves (win/loss/tie)
    if (REFRESH_IDLE_MS > 0) {
      // Idle mode: don't reload now — arm/reset the idle clock. The interval below reloads only if no new entry for REFRESH_IDLE_MS.
      lastResolveMs = Date.now();
      vlog(`[refresh-idle] armed — reload in ${(REFRESH_IDLE_MS/60000)}min if no new entry (a next-candle entry may still come)`);
    } else if (REFRESH_AFTER_TRADES > 0 && ++tradesSinceRefresh >= REFRESH_AFTER_TRADES) {
      // 2026-06-13 per user: refresh after EVERY settled trade, INCLUDING losses / mid-recovery (recovBusy defer removed).
      // Safe — fires from the result handler when flat (no open position); recovery state (recovAsset/dir/streak/stake) lives
      // in the Node process and survives the page reload, and reconnecting the feed helps re-establish a gapped option feed
      // (e.g. the AUS200 stall). Only trend-catcher's win-press still defers (a reload mid-press loses the continuation context).
      const tcBusy = STRATEGY==='trend-catcher' && (tcPressWins>0 && tcPressWins<TC_WIN_CAP);
      if (tcBusy) vlog(`[refresh-defer] trend-catcher win-press active (press=${tcPressWins}) — deferring reload (count=${tradesSinceRefresh})`);
      else { tradesSinceRefresh = 0; refreshTraderoom(); }
    }
  }

  // Entry rule: PB COMBO 3 (default) / PB COMBO 2 / PB STACK — selected via STRATEGY env var.
  //   Common to all:
  //     Stack m10<m20 (10x20) or m10<m20<m60 (10x20x60) for downtrend; reversed for uptrend
  //     Touch fallback: MA10 → MA9 (MA8 removed 2026-06-10 per user; MA9 re-added 2026-06-07)
  //     Close-back on correct side of touched MA
  //     Sig color = fade direction (HIGHER needs RED in-progress; LOWER needs GREEN)
  //     Prev color = trend direction (HIGHER needs prev GREEN; LOWER needs prev RED)
  //     PSAR sign on correct side
  //     MACD hist sign matches direction
  //   Combo depth (COMBO_CANDLES): 3 (default) also requires prevPrev candle = EITHER color / non-doji (UNION of R-G-R/G-R-G + G-G-R/R-R-G);
  //     2 (PB Combo 2) drops the prevPrev check (just prev→sig: G-R / R-G).
  //   PB STACK extra (10x20x60): stack-separation gate — (m20-m10)/m20 > STACK_MIN_SEP_PCT AND (m60-m20)/m60 > STACK_MIN_SEP_PCT
  //     Filters sideways markets where MAs are ordered but cling too tight (no real trend).
  function evalAssetPB(s, id) {
    const arr = closesArr(s);
    if (arr.length < 60 || !s.cur) return null;
    const pr = [...arr, s.cur.close];
    const m8 = sma(pr, 8), m9 = sma(pr, 9), m10 = sma(pr, 10), m20 = sma(pr, 20), m60 = sma(pr, 60);
    if (m8 == null || m9 == null || m10 == null || m20 == null || m60 == null) return null;
    const c = s.cur.close, hi = s.cur.max, lo = s.cur.min;
    // Stack alignment + separation gate. STACK_FULL (10x20x60): m10<m20<m60, gate both pairs.
    // else (10x20): m10<m20 only, gate that one pair. (m60 dropped from the trend filter.)
    let sepDown, sepUp, stackDown, stackUp;
    if (STACK_FULL) {
      sepDown = (m20 - m10) / m20 > STACK_MIN_SEP_PCT && (m60 - m20) / m60 > STACK_MIN_SEP_PCT;
      sepUp   = (m10 - m20) / m20 > STACK_MIN_SEP_PCT && (m20 - m60) / m60 > STACK_MIN_SEP_PCT;
      stackDown = m10 < m20 && m20 < m60 && sepDown;
      stackUp   = m10 > m20 && m20 > m60 && sepUp;
    } else {
      sepDown = (m20 - m10) / m20 > STACK_MIN_SEP_PCT;
      sepUp   = (m10 - m20) / m20 > STACK_MIN_SEP_PCT;
      // MA60 trend GATE (2026-06-07 per user): m20 must agree with m60 (m20<m60 down / m20>m60 up). NOT part of the m10/m20 separation — just a directional filter.
      stackDown = m10 < m20 && sepDown && m20 < m60;
      stackUp   = m10 > m20 && sepUp && m20 > m60;
    }
    let entry = null;
    // Touch fallback: MA10 → MA9 (MA8 removed 2026-06-10 per user).
    if (stackDown) {
      if (c < m10 && hi >= m10) entry = 'LOWER';
      else if (c < m9 && hi >= m9) entry = 'LOWER';
    } else if (stackUp) {
      if (c > m10 && lo <= m10) entry = 'HIGHER';
      else if (c > m9 && lo <= m9) entry = 'HIGHER';
    }
    if (!entry) return null;
    // Direction-performance circuit breaker: block new signals in a direction after N consecutive losses
    // in that direction (per-session). Reset on ANY win. Catches regime-shift cascades like the 2026-06-03 wipe.
    if (entry === 'HIGHER' && _higherLossStreak >= DIR_CIRCUIT_LIMIT) { vlog(`[skip-dir-circuit] HIGHER blocked — ${_higherLossStreak} consecutive HIGHER losses (limit ${DIR_CIRCUIT_LIMIT})`); return null; }
    if (entry === 'LOWER'  && _lowerLossStreak  >= DIR_CIRCUIT_LIMIT) { vlog(`[skip-dir-circuit] LOWER blocked — ${_lowerLossStreak} consecutive LOWER losses (limit ${DIR_CIRCUIT_LIMIT})`); return null; }
    // Combo gate (UNION set default 2026-06-07 per user — accepts BOTH R-G-R/G-R-G and G-G-R/R-R-G; paired with LEAD=5).
    //   3-candle UNION: HIGHER prev GREEN → in-progress RED, prevPrev EITHER color (R-G-R or G-G-R); LOWER mirror (G-R-G or R-R-G).
    //   2-candle: HIGHER prev GREEN → in-progress RED (G-R); LOWER R-G. (prevPrev check skipped)
    // sig (in-progress) = fade direction (HIGHER=RED, LOWER=GREEN)
    // prev (last closed) = trend color (HIGHER=GREEN, LOWER=RED)
    // prevPrev = EITHER color, just non-doji (union of the two 3-candle combos) — only checked when COMBO_CANDLES >= 3
    const o = s.cur.open;
    const sigGreen = c > o, sigRed = c < o;
    const sigOK = entry === 'HIGHER' ? sigRed : sigGreen;
    if (!sigOK) { vlog(`[skip-sig] ${entry} need ${entry==='HIGHER'?'RED':'GREEN'} sig candle but cur o=${o.toFixed(5)} c=${c.toFixed(5)}`); return null; }
    let prevFrom = null;
    for (const f of s.closesByFrom.keys()) { if (f < s.cur.from && (prevFrom === null || f > prevFrom)) prevFrom = f; }
    const prevOpen = prevFrom != null ? s.opensByFrom.get(prevFrom) : null;
    const prevClose = prevFrom != null ? s.closesByFrom.get(prevFrom) : null;
    if (prevOpen == null || prevClose == null) return null;
    const prevGreen = prevClose > prevOpen, prevRed = prevClose < prevOpen;
    const prevOK = entry === 'HIGHER' ? prevGreen : prevRed;
    if (!prevOK) { vlog(`[skip-prev] ${entry} need prev ${entry==='HIGHER'?'GREEN':'RED'} candle but prev o=${prevOpen.toFixed(5)} c=${prevClose.toFixed(5)}`); return null; }
    if (COMBO_CANDLES >= 3) {
      let prevPrevFrom = null;
      for (const f of s.closesByFrom.keys()) { if (f < prevFrom && (prevPrevFrom === null || f > prevPrevFrom)) prevPrevFrom = f; }
      const prevPrevOpen = prevPrevFrom != null ? s.opensByFrom.get(prevPrevFrom) : null;
      const prevPrevClose = prevPrevFrom != null ? s.closesByFrom.get(prevPrevFrom) : null;
      if (prevPrevOpen == null || prevPrevClose == null) return null;
      const prevPrevGreen = prevPrevClose > prevPrevOpen, prevPrevRed = prevPrevClose < prevPrevOpen;
      const prevPrevOK = prevPrevGreen || prevPrevRed;   // UNION: prevPrev either color (R-G-R + G-G-R / G-R-G + R-R-G), just not a doji
      if (!prevPrevOK) { vlog(`[skip-prev-prev] ${entry} need prevPrev non-doji (R or G) but o=${prevPrevOpen.toFixed(5)} c=${prevPrevClose.toFixed(5)}`); return null; }
    }
    // PSAR confluence gate: check in-progress close against the CURRENT VISIBLE SAR level (from the last
    // closed bar — i.e. the dot the user sees on the chart at signal time). For LOWER, close must be
    // BELOW SAR (still in downtrend territory; if close > SAR the dot will flip UP next bar = bullish reversal).
    // For HIGHER, close must be ABOVE SAR. Don't include in-progress in PSAR calc — that'd hide the imminent flip.
    const ca = getSortedArrays(s);
    if (!ca.allHL) return null;
    if (ca.highs.length >= 30) {
      const { sar, trend } = parabolicSAR(ca.highs, ca.lows);
      const sarLast = sar[sar.length - 1];        // visible SAR dot at signal time
      const trendLast = trend[trend.length - 1];  // current PSAR trend (UP=dots below, DOWN=dots above)
      const psarOK = entry === 'HIGHER' ? c > sarLast : c < sarLast;
      if (!psarOK) { vlog(`[skip-psar] ${entry} close=${c.toFixed(5)} SAR=${sarLast.toFixed(5)} trend=${trendLast} — close on wrong side of SAR`); return null; }
    }
    // MACD histogram confluence gate: HIGHER needs hist>0 (bullish momentum), LOWER needs hist<0 (bearish).
    // Computed on closes including in-progress close — captures current candle's momentum bias.
    const hist = macdHist(pr);
    if (hist != null) {
      const macdOK = entry === 'HIGHER' ? hist > 0 : hist < 0;
      if (!macdOK) { vlog(`[skip-macd] ${entry} need hist ${entry==='HIGHER'?'>0':'<0'} but hist=${hist.toFixed(6)}`); return null; }
    }
    return { dir: entry, m10, m20, m60, c };
  }

  // ── Trend Catcher ────────────────────────────────────────────────────────────────────────
  // Trend-continuation entry — the inverse selection of evalAssetPB's pullback logic.
  // PB waits for a green fade that touches the MA, then fires ONCE; the red continuation bars
  // all fail its green-sig + MA-touch gates ("win 1 and stop"). Trend Catcher drops both of
  // those gates and instead ENTERS ON each trend-colour momentum candle while a strong,
  // wide-separation trend is confirmed — so it re-arms through the run (multiple entries on a
  // clean waterfall). Keeps PSAR + MACD confluence + the per-direction circuit breaker.
  // HA-STREAK: N same-colour Heiken-Ashi candles (smoothed: haC=(o+h+l+c)/4, haO=(prevHaO+prevHaC)/2) → follow the
  // streak at the next-candle boundary (≤RF_LATE_SEC after close). One evaluation per closed candle, no fresh-only —
  // an extending HA streak re-fires each boundary (matches the challenger-strategies-bt.js form that scored 50.5%/n=57k).
  function evalAssetHA(s, id) {
    if (!s.cur) return null;
    const A = getSortedArrays(s);
    const froms = A.froms, closes = A.closes;
    if (froms.length < HA_N + 5) return null;
    const lastFrom = froms[froms.length - 1];
    if (s._haEvalFrom === lastFrom) return null;               // once per closed candle
    s._haEvalFrom = lastFrom;
    const sinceClose = serverMs / 1000 - (lastFrom + 60);
    // WINDOW: up to one candle late (dedup gives one entry per closed candle). The backtest form re-fires every
    // candle while the streak stands, so a 1-candle-late boundary on a standing streak is the same signal. The
    // closed-candle map runs ~60s behind on this feed (diagnosed 2026-07-13: sinceClose was exactly 60.0 at eval).
    if (sinceClose < 0 || sinceClose > 70) { vlog(`[ha-eval] ${ASSETS[id]} WINDOW-MISS sinceClose=${sinceClose.toFixed(1)}s`); return null; }
    for (let k = 1; k <= HA_N; k++) {                          // last N closed candles must be consecutive minutes
      const i = froms.length - k;
      if (k > 1 && froms[i + 1] - froms[i] !== 60) { vlog(`[ha-eval] ${ASSETS[id]} GAP in last ${HA_N} candles`); return null; }
    }
    // build the HA series over the last ~40 closed candles (seed converges quickly)
    const start = Math.max(0, froms.length - 40);
    let haO = null, haC = null;
    const cols = [];
    for (let i = start; i < froms.length; i++) {
      const f = froms[i], o = s.opensByFrom.get(f), c = closes[i];
      if (o == null || c == null) return null;
      const h = s.highsByFrom.get(f), l = s.lowsByFrom.get(f);
      const hh = h != null ? h : Math.max(o, c), ll = l != null ? l : Math.min(o, c);
      const nc = (o + hh + ll + c) / 4;
      const no = haO == null ? (o + c) / 2 : (haO + haC) / 2;
      haO = no; haC = nc;
      cols.push(nc > no ? 'H' : nc < no ? 'L' : null);
    }
    const lastN = cols.slice(-HA_N);
    vlog(`[ha-eval] ${ASSETS[id]} lastN=${lastN.map(x=>x||'·').join('')} sinceClose=${sinceClose.toFixed(1)}s cols=${cols.length}`);
    const dir0 = lastN[0];
    if (!dir0) return null;
    for (const cl of lastN) if (cl !== dir0) return null;      // all N same HA colour (HA doji breaks the streak)
    const live = s.cur.close; if (live == null) return null;
    const dir = dir0 === 'H' ? 'HIGHER' : 'LOWER';
    vlog(`[ha-streak] ${ASSETS[id]} ${dir} · ${HA_N} same-colour HA candles · boundary · live ${live.toFixed(5)}`);
    return { dir, c: live, band: null, m10: null, m20: null, m60: null, run: HA_N, fcb: false, ptype: 'HA' };
  }

  function evalAssetTrend(s, id) {
    const arr = closesArr(s);
    if (arr.length < 60 || !s.cur) return null;
    const pr = [...arr, s.cur.close];
    const m10 = sma(pr, 10), m20 = sma(pr, 20), m60 = sma(pr, 60);
    if (m10 == null || m20 == null || m60 == null) return null;
    const c = s.cur.close, o = s.cur.open;
    // 1) Regime gate — full stack aligned + WIDE separation on both pairs (real trend, not drift).
    const sepDown = (m20 - m10) / m20 > TREND_SEP_PCT && (m60 - m20) / m60 > TREND_SEP_PCT;
    const sepUp   = (m10 - m20) / m20 > TREND_SEP_PCT && (m20 - m60) / m60 > TREND_SEP_PCT;
    const trendDown = m10 < m20 && m20 < m60 && sepDown && c < m10;  // price in the trend body
    const trendUp   = m10 > m20 && m20 > m60 && sepUp   && c > m10;
    let entry = null;
    if (trendDown) entry = 'LOWER';
    else if (trendUp) entry = 'HIGHER';
    if (!entry) return null;
    // 2) Continuation candle — must be the TREND colour (momentum, not a fade). LOWER=RED, HIGHER=GREEN.
    const sigGreen = c > o, sigRed = c < o;
    const contOK = entry === 'HIGHER' ? sigGreen : sigRed;
    if (!contOK) { vlog(`[skip-cont] ${entry} need ${entry==='HIGHER'?'GREEN':'RED'} continuation candle but o=${o.toFixed(5)} c=${c.toFixed(5)}`); return null; }
    // 2b) Body filter — skip dojis / indecision candles.
    if (TREND_MIN_BODY > 0) {
      const range = s.cur.max - s.cur.min, body = Math.abs(c - o);
      if (range > 0 && body / range < TREND_MIN_BODY) { vlog(`[skip-body] ${entry} body/range ${(body/range).toFixed(2)} < ${TREND_MIN_BODY}`); return null; }
    }
    // 2c) Momentum — close must extend beyond the prior close (new lower-low / higher-high). This is
    //     what makes it RIDE a run: each candle making a fresh extreme re-arms the signal.
    if (TREND_REQUIRE_BREAK) {
      let prevFrom = null;
      for (const f of s.closesByFrom.keys()) { if (f < s.cur.from && (prevFrom === null || f > prevFrom)) prevFrom = f; }
      const prevClose = prevFrom != null ? s.closesByFrom.get(prevFrom) : null;
      if (prevClose == null) return null;
      const breakOK = entry === 'LOWER' ? c < prevClose : c > prevClose;
      if (!breakOK) { vlog(`[skip-break] ${entry} close ${c.toFixed(5)} not beyond prev ${prevClose.toFixed(5)}`); return null; }
    }
    // 3) Direction-performance circuit breaker (same as PB) — block a direction after N consecutive losses.
    if (entry === 'HIGHER' && _higherLossStreak >= DIR_CIRCUIT_LIMIT) { vlog(`[skip-dir-circuit] HIGHER blocked — ${_higherLossStreak} consecutive`); return null; }
    if (entry === 'LOWER'  && _lowerLossStreak  >= DIR_CIRCUIT_LIMIT) { vlog(`[skip-dir-circuit] LOWER blocked — ${_lowerLossStreak} consecutive`); return null; }
    // 4) PSAR confluence — close on the trend side of the visible SAR dot (same as PB).
    const ca = getSortedArrays(s);
    if (!ca.allHL) return null;
    if (ca.highs.length >= 30) {
      const { sar } = parabolicSAR(ca.highs, ca.lows);
      const sarLast = sar[sar.length - 1];
      const psarOK = entry === 'HIGHER' ? c > sarLast : c < sarLast;
      if (!psarOK) { vlog(`[skip-psar] ${entry} close=${c.toFixed(5)} SAR=${sarLast.toFixed(5)} — wrong side`); return null; }
    }
    // 5) MACD confluence — blue/orange aligned with direction (HIGHER hist>0, LOWER hist<0).
    const hist = macdHist(pr);
    if (hist != null && !(entry === 'HIGHER' ? hist > 0 : hist < 0)) { vlog(`[skip-macd] ${entry} hist=${hist.toFixed(6)} wrong sign`); return null; }
    const L=pr.length; let er10=0; if (L>11) { const net=Math.abs(pr[L-1]-pr[L-11]); let path=0; for (let k=L-10;k<L;k++) path+=Math.abs(pr[k]-pr[k-1]); er10=path>0?net/path:0; }
    return { dir: entry, m10, m20, m60, c, er: er10 };
  }

  // ── BB Breakout (STRATEGY=bb-breakout) ──────────────────────────────────────────────────
  // Momentum entry: bet WITH a Bollinger(20,BB_K) breakout — in-progress close beyond the band. Pure rule (no PSAR/MACD/
  // combo gates) to faithfully match the backtest. Pairs with RECOVERY_SEQ=seq1 (re-press the breakout direction —
  // best recovery for a momentum entry, per 2026-06-13 backtest). HONEST: ~50.3% raw WR < 53.2% breakeven = negative-EV.
  function evalAssetBB(s, id) {
    const arr = closesArr(s);
    if (arr.length < 60 || !s.cur) return null;
    const pr = [...arr, s.cur.close];
    const m10 = sma(pr, 10), m20 = sma(pr, 20), m60 = sma(pr, 60);
    if (m10 == null || m20 == null || m60 == null) return null;
    const n = 20, slice = pr.slice(-n);
    const mean = slice.reduce((a, b) => a + b, 0) / n;
    let v = 0; for (const x of slice) v += (x - mean) * (x - mean);
    const sd = Math.sqrt(v / n), upper = mean + BB_K * sd, lower = mean - BB_K * sd, c = s.cur.close;
    if (mean <= 0 || (BB_K * sd) / mean < BB_MIN_WIDTH) return null;  // degenerate/near-flat band — would fire on micro-noise (pegged assets)
    const entry = c > upper ? 'HIGHER' : c < lower ? 'LOWER' : null;
    if (!entry) return null;
    // MA3 TREND GATE (user 2026-06-28): replaces the K-band as the directional filter. HIGHER valid ONLY if the 3-period MA
    // is above the 20-MA AND rising (m3 > m3-one-ago); LOWER mirror (below 20-MA AND falling). Enable with MA3_GATE=1
    // (typically alongside BB_K=0 BB_K_EXHAUST=0 to fully disable the σ-band). Keeps run/body/candle/reject gates.
    if (process.env.MA3_GATE === '1') {
      const m3 = sma(pr, 3), m3prev = sma(pr.slice(0, -1), 3);
      if (m3 == null || m3prev == null) return null;
      const ma3ok = entry === 'HIGHER' ? (m3 > m20 && m3 > m3prev) : (m3 < m20 && m3 < m3prev);
      if (!ma3ok) { vlog(`[skip-ma3] ${ASSETS[id]} ${entry}: m3=${m3.toFixed(5)} ${m3>m20?'>':'<'}20MA, ${m3>m3prev?'rising':m3<m3prev?'falling':'flat'} — MA3 gate fail`); return null; }
    }
    // σ-distance + body ratio (computed up-front for the OPP fade rule + logging)
    const D = sd > 0 ? Math.abs(c - mean) / sd : 0;
    const _b1 = Math.abs(c - s.cur.open);   // breakout (signal) candle body
    let _bsum = 0, _bcnt = 0;               // denominator = MEAN body over the (BODY_N − 1) prior candles
    for (let _j = 1; _j <= BODY_N - 1; _j++) { const _o = s.opensByFrom ? s.opensByFrom.get(s.cur.from - _j*60) : null; const _cl = s.closesByFrom ? s.closesByFrom.get(s.cur.from - _j*60) : null; if (_o != null && _cl != null) { _bsum += Math.abs(_cl - _o); _bcnt++; } }
    const _b2 = _bcnt > 0 ? _bsum / _bcnt : null;
    const bodyRatio = (_b2 != null) ? (_b2 > 0 ? _b1 / _b2 : (_b1 > 0 ? 99 : 1)) : null;
    // OPP fade rule: a fat-bodied breakout (body ratio > OPP_BODY = exhaustion/blow-off) → enter the OPPOSITE direction.
    // user 2026-06-24: fires on BODY ALONE (OPP_K optional — if OPP_K>0 also require D>OPP_K). Bypasses the exhaust + body
    // gates (those would reject the fat-body setup); the run-3 gate still applies. Tagged (OPP) in the result.
    let entryDir = entry, opp = false;
    if (OPP_BODY > 0 && bodyRatio != null && bodyRatio > OPP_BODY && (OPP_K <= 0 || D > OPP_K)) {
      entryDir = entry === 'HIGHER' ? 'LOWER' : 'HIGHER'; opp = true;
      vlog(`[bb-opp] ${ASSETS[id]} breakout ${entry} D=${D.toFixed(2)}σ body=${bodyRatio.toFixed(2)}× > body>${OPP_BODY}${OPP_K>0?`,K>${OPP_K}`:''} → FADE ${entryDir}`);
    }
    if (!opp && BB_K_EXHAUST > 0) {  // EXHAUSTION gate (user 2026-06-19): skip if the entry candle's close is beyond the K_EXHAUST σ band — too extended, high reversal risk.
      const upE = mean + BB_K_EXHAUST * sd, loE = mean - BB_K_EXHAUST * sd;
      const exhausted = entry === 'HIGHER' ? (c > upE) : (c < loE);
      if (exhausted) { vlog(`[skip-bb-exhaust] ${ASSETS[id]} ${entry}: close ${c} beyond ${BB_K_EXHAUST}σ (${entry==='HIGHER'?upE.toFixed(5):loE.toFixed(5)}) — exhaustion risk`); return null; }
    }
    if (BB_SIGMA_MIN > 0) {  // σ-distance gate (user 2026-06-20): require the close to clear the band by >= BB_SIGMA_MIN σ — skip marginal pokes that mean-revert.
      const sigBeyond = entry === 'HIGHER' ? (c - upper) / sd : (lower - c) / sd;
      if (sigBeyond < BB_SIGMA_MIN) { vlog(`[skip-bb-sigma] ${ASSETS[id]} ${entry}: ${sigBeyond.toFixed(2)}σ beyond band < ${BB_SIGMA_MIN}σ — marginal poke`); return null; }
    }
    // ── Colour-run length (shared by BB + MidBB) ── consecutive SAME-COLOUR candles (GREEN for HIGHER, RED for LOWER) ending at the forming candle; a non-matching candle breaks it.
    let run = 0;
    if (BB_RUN_MIN > 0) {
      const want = entry === 'HIGHER' ? 'GREEN' : 'RED';
      const colOf = (o, cl) => (o != null && cl != null) ? (cl > o ? 'GREEN' : cl < o ? 'RED' : 'DOJI') : null;
      for (let k = 0; ; k++) {
        const o = k === 0 ? s.cur.open : (s.opensByFrom ? s.opensByFrom.get(s.cur.from - k * 60) : null);
        const cl = k === 0 ? s.cur.close : (s.closesByFrom ? s.closesByFrom.get(s.cur.from - k * 60) : null);
        const col = colOf(o, cl);
        if (col === want) run++; else break;
      }
      if (run < BB_RUN_MIN || (BB_RUN_MAX > 0 && run > BB_RUN_MAX)) { vlog(`[skip-bb-run] ${ASSETS[id]} ${entry}: ${want} run=${run}, need ${BB_RUN_MIN}-${BB_RUN_MAX>0?BB_RUN_MAX:'∞'}`); return null; }  // BB_RUN_MAX=0 = no upper cap
    }
    // ── Candle-TYPE gate (shared, user 2026-06-24): solid signal candle (BR>SIG_BR_MIN) after a non-full prior (BR<=PRIOR_BR_MAX) ──
    if (!opp && (SIG_BR_MIN > 0 || PRIOR_BR_MAX > 0)) {
      const sigRng = s.cur.max - s.cur.min, sigBR = sigRng > 0 ? Math.abs(s.cur.close - s.cur.open) / sigRng : null;
      const pf = s.cur.from - 60;
      const pHi = s.highsByFrom ? s.highsByFrom.get(pf) : null, pLo = s.lowsByFrom ? s.lowsByFrom.get(pf) : null;
      const pO = s.opensByFrom ? s.opensByFrom.get(pf) : null, pC = s.closesByFrom ? s.closesByFrom.get(pf) : null;
      const pRng = (pHi != null && pLo != null) ? (pHi - pLo) : null;
      const priorBR = (pRng != null && pRng > 0 && pO != null && pC != null) ? Math.abs(pC - pO) / pRng : null;
      if (SIG_BR_MIN > 0 && (sigBR == null || sigBR <= SIG_BR_MIN)) { vlog(`[skip-candletype] ${ASSETS[id]} ${entry}: sigBR ${sigBR != null ? sigBR.toFixed(2) : '?'} <= ${SIG_BR_MIN} (not solid)`); return null; }
      if (PRIOR_BR_MAX > 0 && (priorBR == null || priorBR > PRIOR_BR_MAX)) { vlog(`[skip-candletype] ${ASSETS[id]} ${entry}: priorBR ${priorBR != null ? priorBR.toFixed(2) : '?'} > ${PRIOR_BR_MAX} (prior too full)`); return null; }
    }
    // ── Variant gates: BODY (BB) and RUN-START-FAR (MidBB) — evaluated, not hard-rejected, so combo can prefer ──
    const bodyGateSet = (BODY_RATIO_MIN > 0 || BODY_RATIO_MAX > 0);
    const bodyOk = !bodyGateSet || (bodyRatio != null && !((BODY_RATIO_MIN > 0 && bodyRatio <= BODY_RATIO_MIN) || (BODY_RATIO_MAX > 0 && bodyRatio > BODY_RATIO_MAX)));  // (MIN, MAX] lower-excl upper-incl
    let startFarOk = true;
    if (run > 0) {  // oldest run candle opens on the far side of the SMA20 mid (LOWER: open>mean; HIGHER: open<mean)
      const oldO = run - 1 === 0 ? s.cur.open : (s.opensByFrom ? s.opensByFrom.get(s.cur.from - (run - 1) * 60) : null);
      startFarOk = oldO != null && (entry === 'HIGHER' ? oldO < mean : oldO > mean);
    }
    if (REJECT_START_FAR && !opp && startFarOk) { vlog(`[skip-reject-startfar] ${ASSETS[id]} ${entry}: run starts on far side of mid — rejected (REJECT_START_FAR; non-start-far outperforms)`); return null; }  // trade ONLY the non-start-far (higher-WR) subset
    const midbbGateSet = (MIDBB_BODY_MIN > 0 || MIDBB_BODY_MAX > 0);  // MidBB's OWN body gate (separate from BB's)
    const midbbBodyOk = !midbbGateSet || (bodyRatio != null && !((MIDBB_BODY_MIN > 0 && bodyRatio <= MIDBB_BODY_MIN) || (MIDBB_BODY_MAX > 0 && bodyRatio > MIDBB_BODY_MAX)));
    const mbQualifies = startFarOk && midbbBodyOk;  // MidBB needs BOTH start-far AND its own body range
    // ── Decide qualifying strategy (MidBB preferred when both fire) ──
    let strat;
    if (opp) { strat = 'BB'; }  // OPP fade (legacy, disabled) bypasses variant gates
    else if (COMBO) {  // run BOTH: MidBB = start-far + MidBB-body; BB = BB-body; prefer MidBB
      if (mbQualifies) strat = 'MBB';
      else if (bodyGateSet && bodyOk) strat = 'BB';
      else { vlog(`[skip-combo] ${ASSETS[id]} ${entry}: MidBB(startFar=${startFarOk},body=${midbbBodyOk}) / BB(body=${bodyOk}) body=${bodyRatio!=null?bodyRatio.toFixed(2):'?'}× — neither qualified`); return null; }
    } else if (RUN_START_FAR) {  // MidBB only: start-far + MidBB-body required, BB body ignored
      if (!mbQualifies) { vlog(`[skip-midbb] ${ASSETS[id]} ${entry}: startFar=${startFarOk} body=${midbbBodyOk} (${bodyRatio!=null?bodyRatio.toFixed(2):'?'}×) — MidBB gate fail`); return null; }
      strat = 'MBB';
    } else {  // BB only: body gate required (if set), no start-far
      if (bodyGateSet && !bodyOk) { vlog(`[skip-bb-body] ${ASSETS[id]} ${entry}: body ${bodyRatio!=null?bodyRatio.toFixed(2):'?'}× outside (${BODY_RATIO_MIN||0}, ${BODY_RATIO_MAX||'∞'}]×n${BODY_N}`); return null; }
      strat = 'BB';
    }
    if (BB_EXPAND) {  // expanding-any: band width must be rising vs 3 bars ago (volatility opening up, not contracting)
      const s3 = pr.slice(-n - 3, -3);
      if (s3.length === n) {
        const mean3 = s3.reduce((a, b) => a + b, 0) / n;
        let v3 = 0; for (const x of s3) v3 += (x - mean3) * (x - mean3);
        const sd3 = Math.sqrt(v3 / n);
        const bwNow = mean > 0 ? (2 * BB_K * sd) / mean : 0, bw3 = mean3 > 0 ? (2 * BB_K * sd3) / mean3 : 0;
        if (!(bwNow > bw3)) { vlog(`[skip-bb-contracting] ${ASSETS[id]} band not expanding (now ${(bwNow * 100).toFixed(4)}% <= 3-ago ${(bw3 * 100).toFixed(4)}%)`); return null; }
      }
    }
    if (BB_NO_DROP) {  // don't enter if band width is dropping (contracting) vs the previous candle — even if still above the 3-ago level (BB_EXPAND)
      const s1 = pr.slice(-n - 1, -1);
      if (s1.length === n) {
        const mean1 = s1.reduce((a, b) => a + b, 0) / n;
        let v1 = 0; for (const x of s1) v1 += (x - mean1) * (x - mean1);
        const sd1 = Math.sqrt(v1 / n);
        const bwNow = mean > 0 ? (2 * BB_K * sd) / mean : 0, bw1 = mean1 > 0 ? (2 * BB_K * sd1) / mean1 : 0;
        if (bwNow < bw1) { vlog(`[skip-bb-dropping] ${ASSETS[id]} width dropping (now ${(bwNow * 100).toFixed(4)}% < prev ${(bw1 * 100).toFixed(4)}%)`); return null; }
      }
    }
    if (entryDir === 'HIGHER' && _higherLossStreak >= DIR_CIRCUIT_LIMIT) { vlog(`[skip-dir-circuit] HIGHER blocked — ${_higherLossStreak} consec HIGHER losses`); return null; }
    if (entryDir === 'LOWER'  && _lowerLossStreak  >= DIR_CIRCUIT_LIMIT) { vlog(`[skip-dir-circuit] LOWER blocked — ${_lowerLossStreak} consec LOWER losses`); return null; }
    return { dir: entryDir, m10, m20, m60, c, sigDist: D, bodyRatio, opp, strat, run };  // strat = 'MBB'|'BB'; run = colour-run length (tagged as [run N] in the TG result, user 2026-06-27)
  }

  // ── Fractal Chaos Bands (FCB) strategy (user 2026-06-29) ───────────────────────────────────────────────
  // Bands = Bill Williams 2-2 fractals. upper = high of the latest CONFIRMED up-fractal (H[j] strictly highest of
  // H[j-2..j+2]); lower = low of the latest confirmed down-fractal. A fractal centred at j is confirmed only at j+2
  // (needs 2 bars to its right), so the band as-of the signal candle uses fractals with centre ≤ t−2 (k≥2 below).
  // Signal — LOWER: a RED breakout candle (A) closes BELOW the lower band, then exactly ONE GREEN fade candle (B)
  // that STILL closes below the band → enter LOWER on the next candle. If the fade closes back inside the band it's
  // invalid (price has to remain below the band). HIGHER mirrors (green breakout above upper band → 1 red fade still
  // above → HIGHER). No other gates (user spec). Activate with STRATEGY=fcb (or FCB_GATE=1).
  function evalAssetFCB(s, id) {
    if (!s.cur) return null;
    const Hb = s.highsByFrom, Lb = s.lowsByFrom, Ob = s.opensByFrom, Cb = s.closesByFrom;
    if (!Hb || !Lb || !Ob || !Cb) return null;
    const t = s.cur.from;
    const H = f => f === t ? s.cur.max : Hb.get(f);
    const L = f => f === t ? s.cur.min : Lb.get(f);
    const O = f => f === t ? s.cur.open : Ob.get(f);
    const C = f => f === t ? s.cur.close : Cb.get(f);
    let upper = null, lower = null;  // latest confirmed fractal bands as of t (centre j needs j+2 ≤ t → k≥2)
    for (let k = 2; k <= FCB_LOOKBACK && (upper == null || lower == null); k++) {
      const j = t - k * 60;
      if (upper == null) { const h = H(j), h1 = H(j-60), h2 = H(j-120), p1 = H(j+60), p2 = H(j+120);
        if (h!=null&&h1!=null&&h2!=null&&p1!=null&&p2!=null && h>h1&&h>h2&&h>p1&&h>p2) upper = h; }
      if (lower == null) { const l = L(j), l1 = L(j-60), l2 = L(j-120), p1 = L(j+60), p2 = L(j+120);
        if (l!=null&&l1!=null&&l2!=null&&p1!=null&&p2!=null && l<l1&&l<l2&&l<p1&&l<p2) lower = l; }
    }
    const oB = s.cur.open, cB = s.cur.close;           // fade candle B (current / just-closed)
    const fA = t - 60, oA = O(fA), cA = C(fA);         // breakout candle A (prior)
    if (oA == null || cA == null) return null;
    // MA5-side gate (user 2026-06-30, FCB_MA5=1): the fade close must sit on the trend side of the 5-period SMA of closes
    // (LOWER → close < MA5, HIGHER → close > MA5). Computed up-front; null (insufficient history) fails the gate.
    let m5 = null;
    if (FCB_MA5) { let s5 = 0, ok5 = true; for (let k = 0; k < 5; k++) { const cc = C(t - k * 60); if (cc == null) { ok5 = false; break; } s5 += cc; } if (ok5) m5 = s5 / 5; }
    const ma5Lower = !FCB_MA5 || (m5 != null && cB < m5);
    const ma5Higher = !FCB_MA5 || (m5 != null && cB > m5);
    // ADX directional gate (user 2026-06-30, FCB_ADX=1): HIGHER valid only if +DI > ADX; LOWER only if -DI > ADX.
    // Computed from FCB_ADX_WARMUP contiguous candles ending at the fade candle; null (gap/insufficient) fails the gate.
    let adxR = null;
    if (FCB_ADX) { const hi = [], lo = [], cl = []; let okA = true;
      for (let k = FCB_ADX_WARMUP - 1; k >= 0; k--) { const f = t - k * 60, h = H(f), l = L(f), c = C(f); if (h == null || l == null || c == null) { okA = false; break; } hi.push(h); lo.push(l); cl.push(c); }
      if (okA) adxR = wilderADX(hi, lo, cl, FCB_ADX_PERIOD); }
    const adxLower = !FCB_ADX || (adxR != null && adxR.minusDI > adxR.adx + FCB_ADX_MARGIN);
    const adxHigher = !FCB_ADX || (adxR != null && adxR.plusDI > adxR.adx + FCB_ADX_MARGIN);
    // SOLID frequency gates (user 2026-07-04, backtest/solid-final.js): both direction-agnostic; null history fails.
    //   FCB_BODYA_MIN: breakout candle A body >= X × ATR(14 · frames t-13..t)  — keeps only decisive breakouts.
    //   FCB_RUN_MAX:   same-colour run ending at A (incl. A) <= N              — skips exhausted multi-candle runs.
    //   NOTE: both measure the t−60 candle = breakout A on the F1 path. In CMO 2-FADE mode (F2) t−60 is the 1st
    //   fade, not the breakout — gates still apply but to the fade candle. The SOLID preset runs F1-only.
    let solidOk = true;
    if (FCB_BODYA_MIN > 0) {
      let atr = null; { let a = null, okT = true;
        for (let k = 13; k >= 0; k--) { const f = t - k * 60, h = H(f), l = L(f), c = C(f), pc = C(f - 60);
          if (h == null || l == null || c == null || pc == null) { okT = false; break; }
          const tr = Math.max(h - l, Math.abs(h - pc), Math.abs(l - pc)); a = a == null ? tr : (a * 13 + tr) / 14; }
        if (okT) atr = a; }
      solidOk = atr != null && atr > 0 && Math.abs(cA - oA) >= FCB_BODYA_MIN * atr;
    }
    if (solidOk && FCB_RUN_MAX > 0) {
      const colA = cA > oA ? 1 : cA < oA ? -1 : 0;
      let runN = 1;
      for (let k = 2; k <= 12; k++) { const f = t - k * 60, o = O(f), c = C(f);
        if (o == null || c == null) break;
        const g = c > o ? 1 : c < o ? -1 : 0;
        if (g === colA) runN++; else break; }
      solidOk = runN <= FCB_RUN_MAX;
    }
    if (!solidOk) return null;
    // CMO(9) momentum logic (user 2026-07-01/02, FCB_CMO=1). CMO = 100·(ΣUp−ΣDn)/(ΣUp+ΣDn) over FCB_CMO_PERIOD close-to-close changes.
    //  Reject mode (default): HIGHER only if CMO NOT overbought (≤+OB); LOWER only if NOT oversold (≥−OB) — extended breakouts skipped.
    //  2-FADE mode (FCB_CMO_2FADE=1): don't reject an extended (in-zone) breakout — require a 2ND fade candle (also beyond band) before entry.
    //    F1 = not-in-zone → 1 fade (current candle t). F2 = in-zone at the 1st fade (t−1) → this candle t is the 2nd fade → enter.
    const cmoAtFrame = (endF) => { let su = 0, sd = 0; for (let k = 0; k < FCB_CMO_PERIOD; k++) { const c1 = C(endF - k * 60), c0 = C(endF - (k + 1) * 60); if (c1 == null || c0 == null) return null; const d = c1 - c0; if (d > 0) su += d; else sd += -d; } const den = su + sd; return den === 0 ? 0 : 100 * (su - sd) / den; };
    const cmoV = FCB_CMO ? cmoAtFrame(t) : null;                              // CMO at the current fade candle
    const cmoPrev = (FCB_CMO && FCB_CMO_2FADE) ? cmoAtFrame(t - 60) : null;   // CMO at the prior candle (the 1st fade, for F2)
    const cmoLowerF1 = !FCB_CMO || (cmoV != null && cmoV >= -FCB_CMO_OB);     // not oversold → 1 fade
    const cmoHigherF1 = !FCB_CMO || (cmoV != null && cmoV <= FCB_CMO_OB);     // not overbought → 1 fade
    const oA2 = O(t - 120), cA2 = C(t - 120);                                 // breakout candle for the F2 (2-fade) path (t−2)
    const f2Lower = FCB_CMO && FCB_CMO_2FADE && lower != null && cA2 != null && cA2 < lower && cA2 < oA2 && cA > oA && cA < lower && cmoPrev != null && cmoPrev < -FCB_CMO_OB;   // t−2 breakout below · t−1 green 1st fade still below · CMO(t−1) oversold
    const f2Higher = FCB_CMO && FCB_CMO_2FADE && upper != null && cA2 != null && cA2 > upper && cA2 > oA2 && cA < oA && cA > upper && cmoPrev != null && cmoPrev > FCB_CMO_OB;    // t−2 breakout above · t−1 red 1st fade still above · CMO(t−1) overbought
    // LOWER F1: red break below (t−1) → green fade still below (t), CMO not oversold → enter after 1 fade.
    if (lower != null && cA < lower && cA < oA && cB > oB && cB < lower && ma5Lower && adxLower && cmoLowerF1) {
      vlog(`[fcb] ${ASSETS[id]} LOWER F1 · band ${lower.toFixed(5)} · breakout ${cA.toFixed(5)} (red) → fade ${cB.toFixed(5)} (green) still below${FCB_CMO?` · CMO ${cmoV.toFixed(0)} ≥ -${FCB_CMO_OB} ✓`:''}`);
      return { dir: 'LOWER', c: cB, band: lower, m10: null, m20: null, m60: null, run: null, fcb: true, fade: 1 };
    }
    // LOWER F2: extended (CMO oversold at the 1st fade t−1) → this candle t is the 2nd green fade still below → enter.
    if (f2Lower && cB > oB && cB < lower && ma5Lower && adxLower) {
      vlog(`[fcb] ${ASSETS[id]} LOWER F2 · band ${lower.toFixed(5)} · breakout ${cA2.toFixed(5)} → 1st fade CMO ${cmoPrev.toFixed(0)} < -${FCB_CMO_OB} (oversold) → 2nd fade ${cB.toFixed(5)} still below ✓`);
      return { dir: 'LOWER', c: cB, band: lower, m10: null, m20: null, m60: null, run: null, fcb: true, fade: 2 };
    }
    // HIGHER F1: green break above (t−1) → red fade still above (t), CMO not overbought → enter after 1 fade.
    if (upper != null && cA > upper && cA > oA && cB < oB && cB > upper && ma5Higher && adxHigher && cmoHigherF1) {
      vlog(`[fcb] ${ASSETS[id]} HIGHER F1 · band ${upper.toFixed(5)} · breakout ${cA.toFixed(5)} (green) → fade ${cB.toFixed(5)} (red) still above${FCB_CMO?` · CMO ${cmoV.toFixed(0)} ≤ ${FCB_CMO_OB} ✓`:''}`);
      return { dir: 'HIGHER', c: cB, band: upper, m10: null, m20: null, m60: null, run: null, fcb: true, fade: 1 };
    }
    // HIGHER F2: extended (CMO overbought at the 1st fade t−1) → this candle t is the 2nd red fade still above → enter.
    if (f2Higher && cB < oB && cB > upper && ma5Higher && adxHigher) {
      vlog(`[fcb] ${ASSETS[id]} HIGHER F2 · band ${upper.toFixed(5)} · breakout ${cA2.toFixed(5)} → 1st fade CMO ${cmoPrev.toFixed(0)} > ${FCB_CMO_OB} (overbought) → 2nd fade ${cB.toFixed(5)} still above ✓`);
      return { dir: 'HIGHER', c: cB, band: upper, m10: null, m20: null, m60: null, run: null, fcb: true, fade: 2 };
    }
    return null;
  }

  // ── FCB WICK-BREAK (STRATEGY=fcb-wick, user 2026-07-04 from chart markup) ────────────────────────────────
  // LOWER: red candle A closes BELOW the lower band → 1..FCB_WICK_MAXF fade candles (close>=open) → the CURRENT
  // candle B is RED and closes BELOW the LOWEST WICK (min low) of the fade cluster → enter LOWER (settle next).
  // HIGHER mirrored (green A above upper band → fades close<=open → B green closes above HIGHEST fade wick).
  // No CMO / ADX / MA5 / body / run gates — pure price-structure rule per user spec.
  function evalAssetFCBWick(s, id) {
    if (!s.cur) return null;
    const Hb = s.highsByFrom, Lb = s.lowsByFrom, Ob = s.opensByFrom, Cb = s.closesByFrom;
    if (!Hb || !Lb || !Ob || !Cb) return null;
    const t = s.cur.from;
    const H = f => f === t ? s.cur.max : Hb.get(f);
    const L = f => f === t ? s.cur.min : Lb.get(f);
    const O = f => f === t ? s.cur.open : Ob.get(f);
    const C = f => f === t ? s.cur.close : Cb.get(f);
    let upper = null, lower = null;  // latest confirmed 2-2 fractal bands as of t (same scan as evalAssetFCB)
    for (let k = 2; k <= FCB_LOOKBACK && (upper == null || lower == null); k++) {
      const j = t - k * 60;
      if (upper == null) { const h = H(j), h1 = H(j-60), h2 = H(j-120), p1 = H(j+60), p2 = H(j+120);
        if (h!=null&&h1!=null&&h2!=null&&p1!=null&&p2!=null && h>h1&&h>h2&&h>p1&&h>p2) upper = h; }
      if (lower == null) { const l = L(j), l1 = L(j-60), l2 = L(j-120), p1 = L(j+60), p2 = L(j+120);
        if (l!=null&&l1!=null&&l2!=null&&p1!=null&&p2!=null && l<l1&&l<l2&&l<p1&&l<p2) lower = l; }
    }
    if (upper == null && lower == null) return null;
    const oB = s.cur.open, cB = s.cur.close;
    // Optional CMO(9)/ADX(14) directional gates (user 2026-07-04, FCB_CMO=1 / FCB_ADX=1) — same semantics as evalAssetFCB,
    // evaluated at the signal candle t. Computed once; a null (insufficient history) FAILS the gate for that direction.
    let cmoV = null;
    if (FCB_CMO) { let su = 0, sd = 0, okC = true; for (let k = 0; k < FCB_CMO_PERIOD; k++) { const c1 = C(t - k * 60), c0 = C(t - (k + 1) * 60); if (c1 == null || c0 == null) { okC = false; break; } const d = c1 - c0; if (d > 0) su += d; else sd += -d; } if (okC) { const den = su + sd; cmoV = den === 0 ? 0 : 100 * (su - sd) / den; } }
    const cmoLowerOk = !FCB_CMO || (cmoV != null && cmoV >= -FCB_CMO_OB);     // not oversold
    const cmoHigherOk = !FCB_CMO || (cmoV != null && cmoV <= FCB_CMO_OB);     // not overbought
    const adxAtFrame = (endF) => { const hi = [], lo = [], cl = []; for (let k = FCB_ADX_WARMUP - 1; k >= 0; k--) { const f = endF - k * 60, h = H(f), l = L(f), c = C(f); if (h == null || l == null || c == null) return null; hi.push(h); lo.push(l); cl.push(c); } return wilderADX(hi, lo, cl, FCB_ADX_PERIOD); };
    let adxR = null;
    if (FCB_ADX || FCB_DISPREAD_WIDEN) adxR = adxAtFrame(t);
    const adxLowerOk = !FCB_ADX || (adxR != null && adxR.minusDI > adxR.adx + FCB_ADX_MARGIN);
    const adxHigherOk = !FCB_ADX || (adxR != null && adxR.plusDI > adxR.adx + FCB_ADX_MARGIN);
    // DI-spread-widening gate (user 2026-07-05): trade-dir (DI_dir − DI_opp) must be >= its value LOOKBACK bars ago.
    // Excludes DI-convergence (structure exhausting) which loses 44.6% OOS. null history fails the gate.
    let adxPrev = null;
    if (FCB_DISPREAD_WIDEN) adxPrev = adxAtFrame(t - FCB_DISPREAD_LOOKBACK * 60);
    const diWidenLowerOk = !FCB_DISPREAD_WIDEN || (adxR != null && adxPrev != null && (adxR.minusDI - adxR.plusDI) >= (adxPrev.minusDI - adxPrev.plusDI));
    const diWidenHigherOk = !FCB_DISPREAD_WIDEN || (adxR != null && adxPrev != null && (adxR.plusDI - adxR.minusDI) >= (adxPrev.plusDI - adxPrev.minusDI));
    const gateTag = `${FCB_CMO && cmoV != null ? ` · CMO ${cmoV.toFixed(0)}` : ''}${FCB_ADX && adxR != null ? ` · ADX ${adxR.adx.toFixed(0)}(+${adxR.plusDI.toFixed(0)}/-${adxR.minusDI.toFixed(0)})` : ''}`;
    // BO quality gates (user 2026-07-05, best config bodyA≥1ATR + breakMag≥0.2 — 53.2%/52.4% OOS, kills 35→9):
    //   FCB_BODYA_MIN  = breakout candle A body ≥ X × ATR(14)   (decisive breakout only)
    //   FCB_BREAKMAG_MIN = signal close breaks the fade wick by ≥ Y × ATR(14)  (clean break only)
    // Apply to BO only (not PB). ATR(14) over frames t-13..t; null history fails the gate.
    let atr14 = null;
    if (FCB_BODYA_MIN > 0 || FCB_BREAKMAG_MIN > 0) { let a = null, okT = true;
      for (let k = 13; k >= 0; k--) { const f = t - k * 60, h = H(f), l = L(f), c = C(f), pc = C(f - 60);
        if (h == null || l == null || c == null || pc == null) { okT = false; break; }
        const tr = Math.max(h - l, Math.abs(h - pc), Math.abs(l - pc)); a = a == null ? tr : (a * 13 + tr) / 14; }
      if (okT) atr14 = a; }
    const boGatesPass = (oA_, cA_, wick_) => {
      if (FCB_BODYA_MIN > 0 && !(atr14 != null && atr14 > 0 && Math.abs(cA_ - oA_) >= FCB_BODYA_MIN * atr14)) return false;
      if (FCB_BREAKMAG_MIN > 0 && !(atr14 != null && atr14 > 0 && Math.abs(cB - wick_) >= FCB_BREAKMAG_MIN * atr14)) return false;
      return true;
    };
    // ── ML meta-gate feature builder + consult (2026-07-05). Feature definitions MUST match backtest/ml-features.js
    // (the offline seed was trained on those exact values). All causal, computed at the signal candle t. Any missing
    // history → null → gate falls open (rule already passed the hand gates).
    const mlFeats = (H1, nf, band, wick, oA_, cA_) => {
      // ATR14/ATR100 (simple mean of TR ending at t), CMO(14), MACD(12,26,9) hist over last 100 closes, run length
      const trAt = f => { const h = H(f), l = L(f), pc = C(f - 60); return (h == null || l == null || pc == null) ? null : Math.max(h - l, Math.abs(h - pc), Math.abs(l - pc)); };
      let a14 = 0; for (let k = 0; k < 14; k++) { const v = trAt(t - k * 60); if (v == null) return null; a14 += v; } a14 /= 14;
      if (!(a14 > 0)) return null;
      let a100 = 0, n100 = 0; for (let k = 0; k < 100; k++) { const v = trAt(t - k * 60); if (v == null) break; a100 += v; n100++; }
      const atr100 = n100 >= 50 ? a100 / n100 : a14;
      let su = 0, sdn = 0; for (let k = 0; k < 14; k++) { const c1 = C(t - k * 60), c0 = C(t - (k + 1) * 60); if (c1 == null || c0 == null) return null; const d = c1 - c0; if (d > 0) su += d; else sdn -= d; }
      const cmo14 = (su + sdn) ? 100 * (su - sdn) / (su + sdn) : 0;
      const cls = []; for (let k = 99; k >= 0; k--) { const c = C(t - k * 60); if (c == null) { if (k > 60) continue; return null; } cls.push(c); }
      if (cls.length < 40) return null;
      let e12 = cls[0], e26 = cls[0], e9 = 0, hPrev = 0, hNow = 0; const k12 = 2 / 13, k26 = 2 / 27, k9 = 2 / 10;
      for (let i = 0; i < cls.length; i++) { e12 = i ? cls[i] * k12 + e12 * (1 - k12) : cls[0]; e26 = i ? cls[i] * k26 + e26 * (1 - k26) : cls[0];
        const m = e12 - e26; e9 = i ? m * k9 + e9 * (1 - k9) : m; hPrev = hNow; hNow = m - e9; }
      let run = 1; const sB = Math.sign(cB - oB);
      for (let k = 1; k <= 6; k++) { const o1 = O(t - k * 60), c1 = C(t - k * 60); if (o1 == null || c1 == null || Math.sign(c1 - o1) !== sB || sB === 0) break; run++; }
      let fHi = -Infinity, fLo = Infinity, fBody = 0;
      for (let k = nf; k >= 1; k--) { const f = t - k * 60, fh = H(f), fl = L(f), fo = O(f), fc = C(f); if (fh == null || fl == null || fo == null || fc == null) return null;
        if (fh > fHi) fHi = fh; if (fl < fLo) fLo = fl; fBody += Math.abs(fc - fo); }
      const aR = adxR || adxAtFrame(t); if (!aR) return null;
      const aP = adxPrev || adxAtFrame(t - FCB_DISPREAD_LOOKBACK * 60); if (!aP) return null;
      const dirDI = H1 ? aR.plusDI : aR.minusDI, oppDI = H1 ? aR.minusDI : aR.plusDI;
      const spread = dirDI - oppDI, spreadPrev = H1 ? aP.plusDI - aP.minusDI : aP.minusDI - aP.plusDI;
      const c3 = C(t - 180), c5 = C(t - 300), hB = H(t), lB = L(t);
      if (c3 == null || c5 == null || hB == null || lB == null) return null;
      return { dir: H1 ? 1 : 0, nf, adx: aR.adx, dirDI, oppDI, spread, spreadChg: spread - spreadPrev, adxChg: aR.adx - aP.adx,
        atrReg: a14 / atr100, bodyA: Math.abs(cA_ - oA_) / a14, breakMag: (H1 ? cA_ - band : band - cA_) / a14,
        sigBody: Math.abs(cB - oB) / a14, wickMargin: (H1 ? cB - wick : wick - cB) / a14, bandDist: Math.abs(cB - band) / a14,
        fadeSpan: (fHi - fLo) / a14, fadeBodyAvg: fBody / nf / a14, run, cmo: cmo14,
        macdH: hNow / a14, macdShrink: Math.abs(hNow) < Math.abs(hPrev) ? 1 : 0, macdAlign: (H1 ? hNow > 0 : hNow < 0) ? 1 : 0,
        roc3: (cB - c3) / a14 * (H1 ? 1 : -1), roc5: (cB - c5) / a14 * (H1 ? 1 : -1), rangeB: (hB - lB) / a14,
        hour: Math.floor((t % 86400) / 3600), dow: Math.floor(t / 86400 + 4) % 7 };
    };
    const mlConsult = (H1, nf, band, wick, oA_, cA_) => {
      if (!FCB_ML || !mlScorer.active()) return { take: true };
      if (s._mlT === t && s._mlDec) return s._mlDec;                    // one score per (asset,candle) — dedup re-evals
      let dec;
      try {
        const feats = mlFeats(H1, nf, band, wick, oA_, cA_);
        dec = feats ? mlScorer.decide(id, feats) : { take: true, reason: 'feats-null' };
        if (feats) { _mlScored++; if (!dec.take) _mlSkips++;
          if (_mlQueue.length < 500) _mlQueue.push({ id, t, dir: H1 ? 'HIGHER' : 'LOWER', feats, p: dec.p }); }  // self-label in ~2 candles (taken or skipped); dir = RULE dir (labels are rule-direction wins)
      } catch (e) { dec = { take: true, reason: 'ml-err' }; vlog(`[ml-err] ${e.message} — gate falls open`); }    // never let the ML layer crash the ladder
      s._mlT = t; s._mlDec = dec;
      return dec;
    };
    for (let nf = 1; nf <= FCB_WICK_MAXF; nf++) {
      const fA = t - (nf + 1) * 60, oA = O(fA), cA = C(fA);
      if (oA == null || cA == null) break;
      // LOWER: A red below band · nf fades (c>=o) · B red closes below lowest fade wick
      if (lower != null && cA < lower && cA < oA && cB < oB && cmoLowerOk && adxLowerOk && diWidenLowerOk) {
        let fadesOk = true, lowWick = Infinity;
        for (let k = nf; k >= 1; k--) { const f = t - k * 60, fo = O(f), fc = C(f), fl = L(f);
          if (fo == null || fc == null || fl == null || fc < fo) { fadesOk = false; break; }
          if (fl < lowWick) lowWick = fl; }
        if (fadesOk && cB < lowWick && boGatesPass(oA, cA, lowWick)) {
          const md = mlConsult(false, nf, lower, lowWick, oA, cA);
          if (!md.take) { vlog(`[ml-skip] ${ASSETS[id]} LOWER BO — ${md.reason}`); return null; }
          const flipL = md.action === 'flip';
          if (flipL) vlog(`[ml-flip] ${ASSETS[id]} LOWER BO → REVERSAL HIGHER — ${md.reason}`);
          vlog(`[fcb-wick] ${ASSETS[id]} LOWER BO · band ${lower.toFixed(5)} · breakout ${cA.toFixed(5)} → ${nf} fade(s), low wick ${lowWick.toFixed(5)} → close ${cB.toFixed(5)} breaks below ✓${gateTag}${md.p!=null?` · ml ${md.p.toFixed(3)}`:''}`);
          return { dir: flipL ? 'HIGHER' : 'LOWER', c: cB, band: lower, m10: null, m20: null, m60: null, run: null, fcb: true, fade: nf, ptype: flipL ? 'RV' : 'BO', ml: md.p };   // TG result tag: BO = follow breakout dir, RV = ML reversal (user 2026-07-05)
        }
      }
      // HIGHER mirror
      if (upper != null && cA > upper && cA > oA && cB > oB && cmoHigherOk && adxHigherOk && diWidenHigherOk) {
        let fadesOk = true, hiWick = -Infinity;
        for (let k = nf; k >= 1; k--) { const f = t - k * 60, fo = O(f), fc = C(f), fh = H(f);
          if (fo == null || fc == null || fh == null || fc > fo) { fadesOk = false; break; }
          if (fh > hiWick) hiWick = fh; }
        if (fadesOk && cB > hiWick && boGatesPass(oA, cA, hiWick)) {
          const md = mlConsult(true, nf, upper, hiWick, oA, cA);
          if (!md.take) { vlog(`[ml-skip] ${ASSETS[id]} HIGHER BO — ${md.reason}`); return null; }
          const flipH = md.action === 'flip';
          if (flipH) vlog(`[ml-flip] ${ASSETS[id]} HIGHER BO → REVERSAL LOWER — ${md.reason}`);
          vlog(`[fcb-wick] ${ASSETS[id]} HIGHER BO · band ${upper.toFixed(5)} · breakout ${cA.toFixed(5)} → ${nf} fade(s), high wick ${hiWick.toFixed(5)} → close ${cB.toFixed(5)} breaks above ✓${gateTag}${md.p!=null?` · ml ${md.p.toFixed(3)}`:''}`);
          return { dir: flipH ? 'LOWER' : 'HIGHER', c: cB, band: upper, m10: null, m20: null, m60: null, run: null, fcb: true, fade: nf, ptype: flipH ? 'RV' : 'BO', ml: md.p };   // TG result tag: BO = follow breakout dir, RV = ML reversal (user 2026-07-05)
        }
      }
    }
    // ── Pullback (PB) continuation (user 2026-07-04 chart): a SHALLOW fade that does NOT close past the 50% midpoint
    // of the PREVIOUS trend candle's body → enter WITH the trend on the next candle. Mirror for LOWER. Trend anchor =
    // prev candle colour + the ADX DI gate (already applied). Distinct from the breakout-fade (BO) path above.
    // OPT-IN (FCB_PB=1): default off — 49.7% WR + ~16× the BO trade rate → much higher kill@6 exposure (see solid-pb.js).
    if (FCB_PB) {
      const fP = t - 60, oP = O(fP), cP = C(fP);            // previous (trend) candle
      if (oP != null && cP != null) {
        const mid = (oP + cP) / 2;                          // 50% of prev body
        // HIGHER: prev GREEN trend candle · current candle is a RED fade · fade close stays >= midpoint (shallow)
        if (cP > oP && cB < oB && cB >= mid && adxHigherOk) {
          vlog(`[fcb-wick] ${ASSETS[id]} HIGHER PB · prev green body [${oP.toFixed(5)},${cP.toFixed(5)}] mid ${mid.toFixed(5)} · fade close ${cB.toFixed(5)} ≥ mid (shallow) → continue up ✓${gateTag}`);
          return { dir: 'HIGHER', c: cB, band: upper, m10: null, m20: null, m60: null, run: null, fcb: true, fade: null, ptype: 'PB' };
        }
        // LOWER mirror: prev RED trend candle · current GREEN fade · fade close stays <= midpoint (shallow)
        if (cP < oP && cB > oB && cB <= mid && adxLowerOk) {
          vlog(`[fcb-wick] ${ASSETS[id]} LOWER PB · prev red body [${oP.toFixed(5)},${cP.toFixed(5)}] mid ${mid.toFixed(5)} · fade close ${cB.toFixed(5)} ≤ mid (shallow) → continue down ✓${gateTag}`);
          return { dir: 'LOWER', c: cB, band: lower, m10: null, m20: null, m60: null, run: null, fcb: true, fade: null, ptype: 'PB' };
        }
      }
    }
    return null;
  }

  // MA10x20 Pullback — Blitz anytime-entry (user 2026-07-06). SMA(MAPB_FAST)/SMA(MAPB_SLOW) on CLOSED 1-min candles.
  // Uptrend (fast>slow): on the tick where live price pulls back and TOUCHES the fast MA from above (was above,
  // now <=), enter HIGHER. Mirror (fast<slow): live price rises to touch the fast MA from below -> LOWER. Fires
  // once per crossing; s._maAbove tracks the live price's side of the fast MA so it re-arms only after price
  // returns to the trend side. Entry is IMMEDIATE at the touch (ANYTIME_ENTRY bypasses the candle-boundary wait).
  function evalAssetMAPullback(s, id) {
    if (!s.cur) return null;
    const closes = closesArr(s);                       // closed 1-min candle closes, chronological (excludes forming)
    if (!closes || closes.length < (MAPB_MA60 ? MAPB_SLOW2 : MAPB_SLOW)) return null;
    const maF = sma(closes, MAPB_FAST), maS = sma(closes, MAPB_SLOW);
    if (maF == null || maS == null) return null;
    // MA60 full-stack trend gate (user 2026-07-07): HIGHER only if MA10>MA20>MA60, LOWER only if MA10<MA20<MA60.
    const maS2 = MAPB_MA60 ? sma(closes, MAPB_SLOW2) : null;
    if (MAPB_MA60 && maS2 == null) return null;
    const stackUp   = !MAPB_MA60 || (maS > maS2);      // MA20>MA60 (with maF>maS below → full bull stack)
    const stackDown = !MAPB_MA60 || (maS < maS2);      // MA20<MA60 (full bear stack)
    const live = s.cur.close;                           // current forming price (live)
    if (live == null) return null;
    const above = live > maF;
    const prevAbove = s._maAbove;
    s._maAbove = above;                                 // remember the side for next tick
    if (prevAbove === undefined) return null;           // need a prior sample to detect a crossing
    // TOUCH CANDLE MUST BE A FADE CANDLE (user 2026-07-07): the forming candle doing the touch must move AGAINST the
    // trend — a genuine pullback into the MA, not price drifting in. Uptrend fade = RED (close<open, pulling down);
    // downtrend fade = GREEN (close>open, pulling up).
    const fadeRed = s.cur.close < s.cur.open;           // bearish forming candle (pullback in an uptrend)
    const fadeGreen = s.cur.close > s.cur.open;         // bullish forming candle (pullback in a downtrend)
    // MA10 SLOPE (user 2026-07-07): the fast MA must still be sloping WITH the trade — up for HIGHER, down for LOWER.
    // Compare MA10 now vs MA10 MAPB_SLOPE_LB candles ago (skips a flattening/rolling-over MA). null history blocks.
    const maFprev = closes.length >= MAPB_FAST + MAPB_SLOPE_LB ? sma(closes.slice(0, closes.length - MAPB_SLOPE_LB), MAPB_FAST) : null;
    // slope in bps/candle (signed). MAPB_FLAT_MAX>0 → require MA10 NEAR-FLAT (|slope|≤threshold) instead of sloping-with-trade
    // (user 2026-07-07: winners today had marginally flatter MA10 — target range/consolidation pullbacks, not steep trends).
    const _slopeBps = (maFprev != null && maFprev !== 0) ? (maF - maFprev) / maFprev / MAPB_SLOPE_LB * 10000 : null;
    const _flat = MAPB_FLAT_MAX > 0;
    const slopeUp = !MAPB_SLOPE || (maFprev != null && (_flat ? Math.abs(_slopeBps) <= MAPB_FLAT_MAX : maF > maFprev));
    const slopeDn = !MAPB_SLOPE || (maFprev != null && (_flat ? Math.abs(_slopeBps) <= MAPB_FLAT_MAX : maF < maFprev));
    // PSAR trend-confirm gate (user 2026-07-07, MAPB_PSAR=1): HIGHER only if PSAR is BULLISH (up / SAR below price), LOWER only if bearish.
    let psarUp = null;
    if (MAPB_PSAR) { const A = getSortedArrays(s); const P = A.allHL ? psar(A.highs.slice(-60), A.lows.slice(-60)) : null; if (P == null) return null; psarUp = P.up; }
    const psarHigher = !MAPB_PSAR || psarUp === true;
    const psarLower  = !MAPB_PSAR || psarUp === false;
    // TOUCH-COUNT filter (user 2026-07-07, MAPB_MAX_TOUCH>0): count prior touches of MAfast in the last MAPB_TOUCH_WIN
    // closed candles (a down-cross for uptrend / up-cross for downtrend = one pullback touch). If already > MAPB_MAX_TOUCH,
    // skip — a repeatedly-tested level is weakening and likely to break; don't fade it again.
    let priorTouches = 0;
    if (MAPB_MAX_TOUCH > 0) {
      const maAt = end => { if (end < MAPB_FAST-1) return null; let sm=0; for (let k=0;k<MAPB_FAST;k++) sm+=closes[end-k]; return sm/MAPB_FAST; };
      const cUp = maF > maS;
      for (let i = Math.max(MAPB_FAST, closes.length - MAPB_TOUCH_WIN); i < closes.length; i++) {
        const mi = maAt(i), mp = maAt(i-1); if (mi==null||mp==null) continue;
        if (cUp) { if (closes[i-1] > mp && closes[i] <= mi) priorTouches++; }
        else     { if (closes[i-1] < mp && closes[i] >= mi) priorTouches++; }
      }
    }
    const touchOk = MAPB_MAX_TOUCH === 0 || priorTouches <= MAPB_MAX_TOUCH;
    // uptrend: full bull stack MA10>MA20>MA60, MA10 sloping UP, price pulled back to touch it from above on a RED fade candle -> HIGHER
    if (maF > maS && stackUp && slopeUp && psarHigher && touchOk && prevAbove && !above && fadeRed) {
      vlog(`[ma-pullback] ${ASSETS[id]} HIGHER · MA${MAPB_FAST} ${maF.toFixed(5)} > MA${MAPB_SLOW} ${maS.toFixed(5)}${MAPB_MA60?` > MA${MAPB_SLOW2} ${maS2.toFixed(5)}`:''} (${!MAPB_SLOPE?'slope-off':_flat?`flat ${_slopeBps.toFixed(1)}bps/c`:'sloping up'})${MAPB_MAX_TOUCH?` · ${priorTouches} prior touch(es)`:''} · live ${live.toFixed(5)} touched MA${MAPB_FAST} from above on a RED fade candle`);
      return { dir: MAPB_REVERSE ? 'LOWER' : 'HIGHER', c: live, band: maF, m10: maF, m20: maS, m60: maS2, run: null, fcb: false, ptype: 'MA' };
    }
    // downtrend: full bear stack MA10<MA20<MA60, MA10 sloping DOWN, price pulled back up to touch it from below on a GREEN fade candle -> LOWER
    if (maF < maS && stackDown && slopeDn && psarLower && touchOk && !prevAbove && above && fadeGreen) {
      vlog(`[ma-pullback] ${ASSETS[id]} LOWER · MA${MAPB_FAST} ${maF.toFixed(5)} < MA${MAPB_SLOW} ${maS.toFixed(5)}${MAPB_MA60?` < MA${MAPB_SLOW2} ${maS2.toFixed(5)}`:''} (${!MAPB_SLOPE?'slope-off':_flat?`flat ${_slopeBps.toFixed(1)}bps/c`:'sloping down'})${MAPB_MAX_TOUCH?` · ${priorTouches} prior touch(es)`:''} · live ${live.toFixed(5)} touched MA${MAPB_FAST} from below on a GREEN fade candle`);
      return { dir: MAPB_REVERSE ? 'HIGHER' : 'LOWER', c: live, band: maF, m10: maF, m20: maS, m60: maS2, run: null, fcb: false, ptype: 'MA' };
    }
    return null;
  }

  // RF-ML feature vector — MUST stay in exact lockstep with backtest/rf-ml-seed.js (same names, same math,
  // same windows) or the seeded mu/sd normalization is garbage. Computed on the CLOSED candles ending the run.
  // Returns null when history is short (first ~4h after a cold launch) — decide() then falls through to take.
  function rfFeatures(s, A, runLen) {
    if (!A.allHL) return null;
    const froms = A.froms, closes = A.closes, highs = A.highs, lows = A.lows;
    const n = froms.length; if (n < 32) return null;
    const openAt = i => s.opensByFrom.get(froms[i]);
    const colAt = i => { const o = openAt(i), c = closes[i]; return (o == null || c == null || c === o) ? 0 : (c > o ? 1 : -1); };
    const li = n - 1, col = colAt(li); if (!col) return null;
    // actual run length (may exceed RF_N when fresh-only is off) + opposite run before it
    let run = 0; for (let k = li; k >= 0; k--) { const c = colAt(k); if (c !== col) break; run++; }
    let opp = 0; for (let k = li - run; k >= 0; k--) { const c = colAt(k); if (!c || c === col) break; opp++; }
    const fi = li - run + 1;
    // ATR14 (TR mean over last 14 ending at last candle)
    let atr = 0; if (li < 14) return null;
    for (let k = li - 13; k <= li; k++) atr += Math.max(highs[k] - lows[k], Math.abs(highs[k] - closes[k-1]), Math.abs(lows[k] - closes[k-1]));
    atr /= 14; if (!atr) return null;
    // mean |body| of last 30
    let b30 = 0, b30n = 0; for (let k = Math.max(0, li - 29); k <= li; k++) { const o = openAt(k); if (o == null) continue; b30 += Math.abs(closes[k] - o); b30n++; }
    if (b30n < 30) return null; b30 /= b30n; if (!b30) return null;
    // SMA10/20 + sd20 on closes ending at last candle
    if (li < 19) return null;
    let s10 = 0; for (let k = li - 9; k <= li; k++) s10 += closes[k]; s10 /= 10;
    let s20 = 0; for (let k = li - 19; k <= li; k++) s20 += closes[k]; s20 /= 20;
    let v20 = 0; for (let k = li - 19; k <= li; k++) { const d = closes[k] - s20; v20 += d * d; }
    const sd = Math.sqrt(v20 / 20); if (!sd) return null;
    // trailing same-colour transition rate over the last 240 valid transitions
    let same = 0, cnt = 0;
    for (let k = li; k >= 1 && cnt < 240; k--) { const a = colAt(k - 1), c2 = colAt(k); if (!a || !c2) continue; cnt++; if (a === c2) same++; }
    if (cnt < 240) return null;
    const lo = openAt(li), fo = openAt(fi); if (lo == null || fo == null) return null;
    const lb = Math.abs(closes[li] - lo), fb = Math.abs(closes[fi] - fo);
    const wick = col > 0 ? highs[li] - Math.max(lo, closes[li]) : Math.min(lo, closes[li]) - lows[li];
    let rba = 0; for (let k = fi; k <= li; k++) { const o = openAt(k); rba += Math.abs(closes[k] - (o == null ? closes[k] : o)); } rba = rba / run / b30;
    const hr = (froms[li] % 86400) / 3600;
    return { runLen: Math.min(run, 8), runMoveAtr: Math.abs(closes[li] - fo) / atr, lastBodyR: lb / b30, runBodyAvgR: rba,
      wickAgainst: lb > 0 ? wick / lb : 0, accel: fb > 0 ? Math.min(lb / fb, 5) : 1,
      zClose: (closes[li] - s20) / sd * col, cv20: sd / s20 * 10000, trendAlign: (s10 - s20) / atr * col, dir: col,
      roc5: li >= 5 ? (closes[li] - closes[li - 5]) / atr * col : 0,
      hourSin: Math.sin(2 * Math.PI * hr / 24), hourCos: Math.cos(2 * Math.PI * hr / 24),
      prevOppLen: Math.min(opp, 6), samecol240: same / cnt };
  }

  function evalAssetRunFollow(s, id) {
    // RUN-FOLLOW: fire ONCE per candle boundary — when a new closed candle lands and the last RF_N closed candles
    // are the same colour (doji breaks the run), enter WITH the run (RF_FADE=1 flips). Entry must be within
    // RF_LATE_SEC of the boundary so the live entry price ≈ next candle open (matches the backtest mechanics and
    // avoids the mid-move adverse-selection that bled the anytime-touch strategy live).
    // RF_TOUCH mode (2026-07-09): the run ARMS a retrace level (2nd run candle's open) instead of entering at the
    // boundary; the entry fires on ANY tick that touches the level.
    if (!s.cur) return null;
    if (RF_BLOCK.size && RF_BLOCK.has(ASSETS[id])) return null; // follow-blocklist (anti-momentum assets)
    if (RF_NO_REPEAT && _rfLastPlacedAsset === id) return null;  // no-repeat: skip an immediate re-entry on the just-traded asset
    // touch-fire check runs EVERY tick (before the once-per-candle dedup below)
    if (RF_TOUCH && s._rfArm) {
      const a = s._rfArm;
      if (serverMs / 1000 > a.until) { s._rfArm = null; vlog(`[run-follow] ${ASSETS[id]} armed level expired untouched (${a.runDir === 'H' ? 'GREEN' : 'RED'} run @ ${a.level.toFixed(5)})`); }
      else {
        const live = s.cur.close;
        if (live != null && (a.runDir === 'L' ? live >= a.level : live <= a.level)) {
          s._rfArm = null;
          vlog(`[run-follow] ${ASSETS[id]} ${a.dir} · TOUCH entry — live ${live.toFixed(5)} hit 2nd-candle open ${a.level.toFixed(5)} (${a.runDir === 'H' ? 'GREEN' : 'RED'} run${a.mlTag || ''})`);
          return { dir: a.dir, c: live, band: a.level, m10: null, m20: null, m60: null, run: RF_N, fcb: false, ptype: 'RFT' };
        }
      }
    }
    const A = getSortedArrays(s);
    const froms = A.froms, closes = A.closes;
    const need = Math.max(RF_N + 1, RF_BODY_CAP > 0 ? 31 : RF_N + 1);
    if (froms.length < need) return null;
    let dirRun = null, lastFrom;
    if (RF_LEAD_ENTRY) {
      // LEAD ENTRY: the run's last member is the FORMING candle; fire in its final LEAD seconds, before it confirms.
      const secsToClose = s.cur.to - serverMs / 1000;
      if (secsToClose > LEAD || secsToClose < 0) return null;   // only in the last LEAD sec of the forming candle
      if (s._rfLeadFrom === s.cur.from) return null;            // once per forming candle
      s._rfLeadFrom = s.cur.from;
      const co = s.cur.open, cc = s.cur.close;                  // forming candle colour (live)
      if (co == null || cc == null || cc === co) return null;   // doji forming → no run yet
      dirRun = cc > co ? 'H' : 'L';
      if (froms[froms.length - 1] !== s.cur.from - 60) return null;  // forming candle must directly follow the last closed
      for (let k = 0; k < RF_N - 1; k++) {                      // the (RF_N-1) CLOSED members, contiguous + same colour
        const i = froms.length - 1 - k, f = froms[i];
        if (k > 0 && froms[i + 1] - f !== 60) return null;
        const o = s.opensByFrom.get(f), c = closes[i];
        if (o == null || c == null || c === o) return null;
        if ((c > o ? 'H' : 'L') !== dirRun) return null;
      }
      lastFrom = s.cur.from;                                    // entry candle = the forming one
    } else {
      lastFrom = froms[froms.length - 1];
      if (s._rfEvalFrom === lastFrom) return null;             // one evaluation per closed candle
      s._rfEvalFrom = lastFrom;
      const sinceClose = serverMs / 1000 - (lastFrom + 60);    // seconds since the run candle closed
      if (sinceClose < 0 || sinceClose > RF_LATE_SEC) return null; // stale boundary (feed lag / mid-trade catch-up)
      for (let k = 0; k < RF_N; k++) {
        const i = froms.length - 1 - k, f = froms[i];
        if (k > 0 && froms[i + 1] - f !== 60) return null;     // candles must be consecutive minutes
        const o = s.opensByFrom.get(f), c = closes[i];
        if (o == null || c == null || c === o) return null;    // doji/missing breaks the run
        const col = c > o ? 'H' : 'L';
        if (dirRun == null) dirRun = col; else if (col !== dirRun) return null;
      }
    }
    if (RF_FRESH_ONLY) {                                       // exact-N runs only: the candle BEFORE the run must be opposite/doji/missing (an extending run means we already fired on it)
      const i0 = froms.length - 1 - (RF_LEAD_ENTRY ? RF_N - 1 : RF_N);  // LEAD: run's Nth member is the forming candle, so it occupies one fewer CLOSED candle
      if (i0 >= 0 && froms[i0 + 1] - froms[i0] === 60) {
        const o0 = s.opensByFrom.get(froms[i0]), c0 = closes[i0];
        if (o0 != null && c0 != null && (c0 > o0 ? 'H' : c0 < o0 ? 'L' : null) === dirRun) return null;
      }
    }
    if (RF_BODY_CAP > 0) {                                     // quiet-run gate: every run candle body ≤ cap × avg|body|(30)
      let sum = 0, cnt = 0;
      for (let i = froms.length - 31; i < froms.length - 1; i++) { const o = s.opensByFrom.get(froms[i]); if (o == null) continue; sum += Math.abs(closes[i] - o); cnt++; }
      if (cnt < 20) return null;
      const avg = sum / cnt; if (!avg) return null;
      for (let k = 0; k < RF_N; k++) { const i = froms.length - 1 - k, o = s.opensByFrom.get(froms[i]); if (Math.abs(closes[i] - o) > RF_BODY_CAP * avg) return null; }
    }
    if (RF_PSAR_OPP) {                                         // breakout gate: run must be breaking AGAINST the PSAR trend
      if (!A.allHL) return null;
      const P = psar(A.highs.slice(-60), A.lows.slice(-60));
      if (P == null) return null;
      if (dirRun === 'H' ? P.up !== false : P.up !== true) { vlog(`[rf-psar] ${ASSETS[id]} ${dirRun==='H'?'GREEN':'RED'} run skipped — PSAR already ${P.up?'bullish':'bearish'} (need opposed for breakout)`); return null; }
    }
    if (RF_FCB_GATE) {                                         // FCB breakout: 3rd run candle must close BEYOND the latest fractal band
      const Hb = s.highsByFrom, Lb = s.lowsByFrom, Cb = s.closesByFrom;
      if (!Hb || !Lb || !Cb) return null;
      const f3 = lastFrom;                                     // the run's 3rd (last closed) candle
      const c3 = Cb.get(f3); if (c3 == null) return null;
      let upper = null, lower = null;                          // latest confirmed 2-2 fractal band as of the 3rd candle
      for (let k = 2; k <= FCB_LOOKBACK && (upper == null || lower == null); k++) {
        const j = f3 - k * 60;
        if (upper == null) { const h=Hb.get(j),h1=Hb.get(j-60),h2=Hb.get(j-120),p1=Hb.get(j+60),p2=Hb.get(j+120);
          if (h!=null&&h1!=null&&h2!=null&&p1!=null&&p2!=null && h>h1&&h>h2&&h>p1&&h>p2) upper=h; }
        if (lower == null) { const l=Lb.get(j),l1=Lb.get(j-60),l2=Lb.get(j-120),p1=Lb.get(j+60),p2=Lb.get(j+120);
          if (l!=null&&l1!=null&&l2!=null&&p1!=null&&p2!=null && l<l1&&l<l2&&l<p1&&l<p2) lower=l; }
      }
      if (dirRun === 'H') { if (upper == null || c3 <= upper) { vlog(`[rf-fcb] ${ASSETS[id]} GREEN run — 3rd close ${c3?.toFixed(5)} not above upper band ${upper?.toFixed(5)}`); return null; } }
      else { if (lower == null || c3 >= lower) { vlog(`[rf-fcb] ${ASSETS[id]} RED run — 3rd close ${c3?.toFixed(5)} not below lower band ${lower?.toFixed(5)}`); return null; } }
    }
    if (RF_MACD_GATE) {                                        // MACD momentum confluence: HIGHER needs hist>0 (bullish), LOWER needs hist<0
      const formingLast = froms[froms.length - 1] === s.cur.from;
      const hist = macdHist(formingLast ? closes.slice(0, -1) : closes);   // MACD(12,26,9) hist on CLOSED candles
      if (hist == null) return null;
      const ok = dirRun === 'H' ? hist > 0 : hist < 0;
      if (!ok) { vlog(`[rf-macd] ${ASSETS[id]} ${dirRun === 'H' ? 'GREEN' : 'RED'} run — hist ${hist.toFixed(6)} not ${dirRun === 'H' ? '>0' : '<0'}`); return null; }
    }
    const live = s.cur.close; if (live == null) return null;
    let dir = RF_FADE ? (dirRun === 'H' ? 'LOWER' : 'HIGHER') : (dirRun === 'H' ? 'HIGHER' : 'LOWER');
    let mlTag = '';
    // REGIME-INVERT (opt-in): while the stream guard flags an inverted follow-regime, enter AGAINST the run.
    // Applied to the base follow dir; the per-signal ML flip below still composes on top. (Off by default — the
    // backtest shows regime inversion doesn't persist, so this doesn't beat plain follow. Forward-test only.)
    if (RF_REGIME_INVERT && _streamFade) { dir = dir === 'HIGHER' ? 'LOWER' : 'HIGHER'; mlTag = ' · REGIME-FADE'; }
    // RF-ML meta-gate: score the RULE direction (follow). Every signal is queued for self-labeling (taken or
    // skipped) so the model keeps learning; decide() adapts the keep-threshold + cold-asset gate as it goes.
    if (RF_ML && mlScorer.active()) {
      const feats = rfFeatures(s, A, RF_N);
      const dec = feats ? mlScorer.decide(id, feats, lossStreak) : { take: true, action: 'follow', p: null, reason: 'feats-null' };  // rung-aware: deeper ladder rung = stricter score quantile (2026-07-09)
      _mlScored++;
      if (feats && _rfMlQueue.length < 500) _rfMlQueue.push({ id, t: lastFrom + 60, dir: dirRun === 'H' ? 'HIGHER' : 'LOWER', feats, p: dec.p });
      if (!dec.take) { _mlSkips++; vlog(`[rf-ml skip] ${ASSETS[id]} ${dirRun === 'H' ? 'HIGHER' : 'LOWER'} — ${dec.reason}`); return null; }
      if (dec.action === 'flip') { dir = dirRun === 'H' ? 'LOWER' : 'HIGHER'; mlTag = ` · ML-REVERSAL p=${dec.p.toFixed(3)}`; }
      else if (dec.p != null) mlTag = ` · ml p=${dec.p.toFixed(3)}`;
    }
    // FLIP-SEQ / streak-flip — AUTHORITATIVE direction on the designated recovery rungs: enter AGAINST the run
    // (inverse), overriding any ML flip. Applied AFTER the ML block so the tag isn't clobbered and ML can't undo it.
    // seq2 flips rungs {2,3}, seq3 flips {3,4,5}; RF_STREAK_FLIP_AT is the legacy "flip from rung N onward". A win
    // resets lossStreak → 0 → back to following.
    const _flipRung = RF_FLIP_RUNGS.has(lossStreak) || (RF_STREAK_FLIP_AT > 0 && lossStreak >= RF_STREAK_FLIP_AT);
    if (_flipRung) {
      dir = dirRun === 'H' ? 'LOWER' : 'HIGHER';
      mlTag += ` · FLIP-INVERSE(${RF_FLIP_SEQ || 'rung' + RF_STREAK_FLIP_AT}·rung${lossStreak})`;
    }
    if (RF_MA10_GATE) {                                       // directional MA10 gate: bet must agree with price vs its 10-candle mean
      const formingLast = froms[froms.length - 1] === s.cur.from;
      const ma10 = sma(formingLast ? closes.slice(0, -1) : closes, 10);   // MA10 over CLOSED candles (exclude the forming one)
      if (ma10 == null) return null;
      const ok = dir === 'HIGHER' ? live > ma10 : live < ma10;
      if (!ok) { vlog(`[rf-ma10] ${ASSETS[id]} ${dir} skipped — live ${live.toFixed(5)} ${dir === 'HIGHER' ? 'not above' : 'not below'} MA10 ${ma10.toFixed(5)}`); return null; }
    }
    if (RF_TOUCH) {
      // ARM the retrace level instead of entering: open of the run's 2nd candle (index len-2 of the closed set).
      const secondOpen = s.opensByFrom.get(froms[froms.length - 2]);
      if (secondOpen == null) return null;
      s._rfArm = { level: secondOpen, runDir: dirRun, dir, until: serverMs / 1000 + RF_TOUCH_TTL, mlTag };
      vlog(`[run-follow] ${ASSETS[id]} ARMED ${dir} @ ${secondOpen.toFixed(5)} (2nd-candle open of ${RF_N} ${dirRun === 'H' ? 'GREEN' : 'RED'} run${mlTag}) · TTL ${RF_TOUCH_TTL / 60}min`);
      return null;
    }
    vlog(`[run-follow] ${ASSETS[id]} ${dir} · ${RF_N} consecutive ${dirRun === 'H' ? 'GREEN' : 'RED'} candles${RF_LEAD_ENTRY ? ' (LEAD)' : ''}${RF_FADE ? ' (FADE)' : ''}${mlTag} · ${RF_LEAD_ENTRY ? `−${(s.cur.to - serverMs / 1000).toFixed(1)}s to close` : 'boundary'} · live ${live.toFixed(5)}`);
    return { dir, c: live, band: null, m10: null, m20: null, m60: null, run: RF_N, fcb: false, ptype: 'RF', flip: _flipRung };
  }

  const evalAsset = STRATEGY === 'run-follow' ? evalAssetRunFollow : STRATEGY === 'ha-streak' ? evalAssetHA : STRATEGY === 'fcb-wick' ? evalAssetFCBWick : STRATEGY === 'ma-pullback' ? evalAssetMAPullback : STRATEGY === 'fcb' ? evalAssetFCB : (STRATEGY === 'bb-breakout' || STRATEGY === 'midbb-breakout' || STRATEGY === 'combo') ? evalAssetBB : STRATEGY === 'trend-catcher' ? evalAssetTrend : evalAssetPB;

  function tick() {
    if (stopped || serverMs==null) return;
    if (balance==null) return;                          // wait until balance known
    // TARGET check BEFORE any placement (2026-07-08): the resolve-time check misses the boot case — a RESUME whose
    // drift-patch lands the balance already >= target must stop immediately, not place one more trade first.
    if (TARGET_BAL > 0 && balance >= TARGET_BAL && !position && !pending) return finish(`TARGET_BAL reached: bal $${balance.toFixed(2)} >= $${TARGET_BAL.toFixed(0)}`);
    // STREAM-HEALTH GUARD (layered, 2026-07-09): FAST trip (12 labels ≤20% — violent inversion) OR SLOW trip
    // (30 labels <40%) → suspend entries; SOFT band (<46%) → halve the ML rung keeps + one warning push.
    if (STREAM_GUARD && _streamRing.length >= STREAM_FAST_N) {
      const nSlow = Math.min(_streamRing.length, STREAM_GUARD_N);
      const swr = _streamRing.slice(-nSlow).reduce((a, b) => a + b.w, 0) / nSlow;
      const fwr = _streamRing.slice(-STREAM_FAST_N).reduce((a, b) => a + b.w, 0) / STREAM_FAST_N;
      const _inverted = fwr <= STREAM_FAST_MIN || (nSlow >= STREAM_GUARD_N && swr < STREAM_GUARD_MIN);
      const _recovered = swr >= STREAM_GUARD_RESUME && fwr > STREAM_FAST_MIN;
      if (RF_REGIME_INVERT) {
        // INVERT MODE (opt-in): don't suspend — flip to fading the run while the follow-regime is inverted, revert
        // to following when it normalises. Same trip/recover thresholds; keeps trading throughout. (Backtest says
        // this doesn't beat plain follow — see RF_REGIME_INVERT decl — so it's here for forward-testing only.)
        if (!_streamFade && _inverted) {
          _streamFade = true;
          out(`🔄 REGIME INVERTED → FADING runs\nfollow-stream WR ${(100*(fwr <= STREAM_FAST_MIN ? fwr : swr)).toFixed(0)}% (last ${fwr <= STREAM_FAST_MIN ? STREAM_FAST_N : nSlow}) — entering AGAINST the run until it clears ≥${(STREAM_GUARD_RESUME*100).toFixed(0)}%`);
        } else if (_streamFade && _recovered) {
          _streamFade = false;
          out(`✅ REGIME NORMALISED → FOLLOWING runs\nfollow-stream WR ${(swr*100).toFixed(0)}% over last ${nSlow} — back to entering WITH the run`);
        }
      } else {
        if (!_streamSuspended && _inverted) {
          _streamSuspended = true;
          out(`🛑 STREAM GUARD${fwr <= STREAM_FAST_MIN ? ' (fast-trip)' : ''}\nsignal stream WR ${(100*(fwr <= STREAM_FAST_MIN ? fwr : swr)).toFixed(0)}% (last ${fwr <= STREAM_FAST_MIN ? STREAM_FAST_N : nSlow} labels) — follow-regime inverted\nsuspending entries until stream recovers ≥${(STREAM_GUARD_RESUME*100).toFixed(0)}% (labeling continues)`);
        } else if (_streamSuspended && _recovered) {
          _streamSuspended = false;
          out(`✅ STREAM RECOVERED\nsignal stream WR ${(swr*100).toFixed(0)}% over last ${nSlow} labels — resuming entries`);
        }
      }
      // SOFT band: not suspend-worthy but tighten-worthy — rung keeps halved while the stream is weak.
      const soft = !_streamSuspended && swr < STREAM_SOFT;
      try { mlScorer.setKeepScale(soft ? 0.5 : 1); } catch (_) {}
      if (soft && !_streamSoftWarned) { _streamSoftWarned = true; out(`⚠️ STREAM WEAK\nsignal stream WR ${(swr*100).toFixed(0)}% (last ${nSlow}) — ML gates tightened 2× until it clears ${(STREAM_SOFT*100).toFixed(0)}%`); }
      if (!soft && swr >= STREAM_GUARD_RESUME) _streamSoftWarned = false;
      if (_streamSuspended && !position && !pending) {
        // LABEL-ONLY SWEEP (2026-07-09 fix): keep evaluating signals WHILE suspended so the self-label stream stays
        // live and the guard can actually SEE recovery (≥RESUME). The old early-return here stopped eval entirely →
        // _rfMlQueue drained → _streamRing froze at the trip WR → PERMANENT suspension (never climbs back to RESUME).
        // We call eval purely for its _rfMlQueue side-effect (line ~1636, gated behind ALL entry filters incl. PSAR-
        // opposed, so it measures tradeable-signal WR); its own once-per-candle dedup + boundary window self-gate it.
        // We ignore the returned signal and NEVER place — suspension still blocks all entries.
        if (RF) { for (const id in st) { if (sessionDisabled.has(id)) continue; try { if (evalAssetRunFollow(st[id], id)) _sigCount++; } catch (_) {} } }
        return;
      }
    }
    if (stake==null) {
      stake = process.env.STAKE_INIT ? Number(process.env.STAKE_INIT) : baseStake();
      // GUARDRAIL (2026-07-07, after an L6→L7 RESUME carried a 2.36× oversized base and wiped 46%): at streak 0 the stake
      // MUST be the base for THIS mode+balance. If a restored/env stake exceeds 1.5× the freshly-computed base, CLAMP it —
      // catches any wrong-stake path (mode change, stale sidecar, bad STAKE_INIT). Only affects the base (streak 0).
      if (lossStreak === 0) { const _bs = baseStake(); if (_bs > 0 && stake > _bs * 1.5) { out(`⚠️ STAKE GUARDRAIL\nbase stake $${stake.toFixed(2)} > 1.5× computed base $${_bs.toFixed(2)} (${MART_MODE} @ $${balance.toFixed(2)}) — CLAMPING to $${_bs.toFixed(2)}\n(prevents an oversized ladder)`); stake = _bs; process.env.STAKE_INIT = ''; } }
      if (stake<=0) return finish(`base stake $0 (balance $${balance.toFixed(2)} < $${TIER})`);
      // READY debounce: suppress Telegram push if the previous process pushed a READY within 60s
      // (prevents duplicate notifications when restarting mid-config-change).
      const READY_LOCK = path.join(LOGS_DIR, 'last-ready.ts');
      let suppress = false;
      try { const last = Number(fs.readFileSync(READY_LOCK, 'utf8')); if (Date.now() - last < 60000) suppress = true; } catch (_) {}
      let readyTargetLine = '';
      if (TARGET_BAL > 0 && balance < TARGET_BAL) {
        const baseS = baseStake();
        if (baseS > 0) {
          const winPct = (baseS * 0.87) / balance;
          const n = Math.ceil(Math.log(TARGET_BAL / balance) / Math.log(1 + winPct));
          readyTargetLine = `\nest ~${n} wins to $${TARGET_BAL.toFixed(0)} target`;
        }
      }
      const _seqN = (RECOVERY_SEQ==='seq1'||RECOVERY_SEQ==='seq2') ? 2 : 3;
      const _seqDir = (RECOVERY_SEQ==='seq2'||RECOVERY_SEQ==='seq4') ? 'reversal' : 'continuation';
      const seqDesc = !RECOVERY_ON ? `recovery=${RECOVERY_SEQ==='seq0'?'seq0 (off)':'off'}`
        : RECOVERY_SEQ==='seq1' ? `recovery=seq1 (1 fade → same dir, SAME asset until recover · hard-stop only)`
        : `recovery=${RECOVERY_SEQ} (N${_seqN} ${_seqDir}${SAME_ASSET_ONCE?', 1x→reanchor':''}${MIDLINE_GATE?', mid-gate':''}) · reanchor ${SEQ4_REANCHOR_MS>=9e8?'off':Math.round(SEQ4_REANCHOR_MS/60000)+'m'}`;
      const cfgLine = STRATEGY==='run-follow'
        ? `\ncfg: RUN-FOLLOW ${RF_N} · ${RF_N} same-colour closed 1-min candles → ${RF_TOUCH?`enter ${RF_FADE?'AGAINST':'WITH'} the run on RETRACE to the 2nd candle's open (TTL ${RF_TOUCH_TTL/60}min)`:(RF_LEAD_ENTRY?`enter ${RF_FADE?'AGAINST':'WITH'} the run ${LEAD}s before the run's last (${RF_N}th) candle closes (lead)`:`enter ${RF_FADE?'AGAINST':'WITH'} the run at the boundary (≤${RF_LATE_SEC}s)`)}${RF_FRESH_ONLY?' · fresh-runs-only':''}${RF_PSAR_OPP?' · PSAR-opposed breakout':''}${RF_FCB_GATE?' · FCB-breakout (3rd candle beyond band)':''}${RF_MACD_GATE?' · MACD-gate (HIGHER hist>0 / LOWER hist<0)':''}${RF_MA10_GATE?' · MA10-gate (HIGHER>MA10 / LOWER<MA10)':''}${RF_POSTWIN_SKIP>0?` · post-win-skip ${RF_POSTWIN_SKIP}`:''}${RF_NO_REPEAT?' · no-repeat-asset':''}${RF_BLOCK.size?` · block[${[...RF_BLOCK].join(',')}]`:''}${RF_REGIME_INVERT?' · regime-invert (fade when stream inverted)':''}${RF_SEQ1_HOLD?` · ${RF_FLIP_SEQ} (HOLD same asset · ${RF_HOLD_MODE==='alt'?'alternate dir':'same dir'} · ${RF_HOLD_WAIT>0?`wait ${RF_HOLD_WAIT}c`:'no wait'} · martingale until recover)`:(RF_FLIP_SEQ?(RF_FLIP_RUNGS.size?` · ${RF_FLIP_SEQ} (flip rungs ${[...RF_FLIP_RUNGS].join(',')})`:` · ${RF_FLIP_SEQ} (pure follow, no flip)`):(RF_STREAK_FLIP_AT>0?` · inverse@rung${RF_STREAK_FLIP_AT}+`:''))}${RF_BODY_CAP>0?` · quiet-run body≤${RF_BODY_CAP}×avg30`:''}${RF_ML&&mlScorer.active()?` · ML ${process.env.ML_KEEP_RUNGS?`rung-keep[${process.env.ML_KEEP_RUNGS}]`:`keep${Math.round(ML_KEEP*100)}%`}+cold-asset+rev-auto${ML_SHADOW?' (SHADOW)':''}`:''} · ${BLITZ_EXPIRY}s expiry · pay≥${(PAYOUT_MIN*100).toFixed(0)}% (payout-ranked) · ${(LS_PAUSE_AT>0)?`ls-pause@${LS_PAUSE_AT}`:`kill@${KILL_AT_LOSS}`}`
        : STRATEGY==='ma-pullback'
        ? `\ncfg: MA${MAPB_FAST}x${MAPB_SLOW} PULLBACK · MA${MAPB_FAST}>MA${MAPB_SLOW} → price pulls back & touches MA${MAPB_FAST} on a fade candle → enter (mirror) · BLITZ anytime-entry · ${BLITZ_EXPIRY}s expiry${PAYOUT_MIN>=0.85?` · pay≥${(PAYOUT_MIN*100).toFixed(0)}%`:''} · ${(LS_PAUSE_AT>0)?`ls-pause@${LS_PAUSE_AT}`:`kill@${KILL_AT_LOSS}`}`
        : STRATEGY==='fcb-wick'
        ? `\ncfg: FCB WICK-BREAK · breakout beyond band → 1-${FCB_WICK_MAXF} fades → close breaks fade-cluster wick → enter${FCB_CMO?` · CMO(${FCB_CMO_PERIOD}) gate ±${FCB_CMO_OB}`:''}${FCB_ADX?` · ADX(${FCB_ADX_PERIOD}) DI gate${FCB_ADX_MARGIN>0?`+${FCB_ADX_MARGIN}`:''}`:''}${FCB_DISPREAD_WIDEN?` · DI-spread widening(${FCB_DISPREAD_LOOKBACK})`:''}${FCB_BODYA_MIN>0?` · bodyA≥${FCB_BODYA_MIN}ATR`:''}${FCB_BREAKMAG_MIN>0?` · breakMag≥${FCB_BREAKMAG_MIN}ATR`:''}${FCB_ML&&mlScorer.active()?` · ML meta-gate keep${Math.round(ML_KEEP*100)}%+cold-asset+rev-auto${ML_SHADOW?' (SHADOW)':''}`:''}${PAYOUT_MIN>0.87?` · pay≥${(PAYOUT_MIN*100).toFixed(0)}%`:''} · ${(LS_PAUSE_AT>0)?`ls-pause@${LS_PAUSE_AT}`:`kill@${KILL_AT_LOSS}`}`
        : FCB_ON
        ? `\ncfg: Fractal Chaos Bands (2-2) · breakout→1 fade still beyond band → enter${FCB_MA5?' · MA5-side gate':''}${FCB_ADX?` · ADX gate (+DI/-DI > ADX${FCB_ADX_MARGIN>0?`+${FCB_ADX_MARGIN}`:''})`:''}${FCB_CMO?(FCB_CMO_2FADE?` · CMO(${FCB_CMO_PERIOD}) 2-fade (in-zone±${FCB_CMO_OB}→2nd fade; F1/F2 tagged)`:` · CMO(${FCB_CMO_PERIOD}) not-in-zone gate (H≤+${FCB_CMO_OB}/L≥-${FCB_CMO_OB})`):''}${FCB_BODYA_MIN>0?` · bodyA≥${FCB_BODYA_MIN}×ATR14`:''}${FCB_RUN_MAX>0?` · run≤${FCB_RUN_MAX}`:''}${PAYOUT_MIN>0.87?` · pay≥${(PAYOUT_MIN*100).toFixed(0)}%`:''} · ${(LS_PAUSE_AT>0)?`ls-pause@${LS_PAUSE_AT}`:`kill@${KILL_AT_LOSS}`}${LOSS_COOLDOWN_MS>0?` · ${LOSS_COOLDOWN_MS/60000}min/loss cooldown`:''}`
        : `\ncfg: ${seqDesc} · K(${BB_K},${BB_K_EXHAUST}]σ · run ${BB_RUN_MIN>0?`${BB_RUN_MIN}-${BB_RUN_MAX}`:'off'}${BB_SIGMA_MIN>0?` · σ≥${BB_SIGMA_MIN}`:''}${(BODY_RATIO_MIN>0||BODY_RATIO_MAX>0)?` · body(${BODY_RATIO_MIN||0},${BODY_RATIO_MAX||'∞'}]×n${BODY_N}`:''}${(OPP_BODY>0)?` · FADE body>${OPP_BODY}${OPP_K>0?`,K>${OPP_K}`:''}`:''}${(SIG_BR_MIN>0||PRIOR_BR_MAX>0)?` · candle[sigBR>${SIG_BR_MIN||0},priorBR≤${PRIOR_BR_MAX||'∞'}]`:''}${(LS_PAUSE_AT>0 && RECOVERY_SEQ!=='seq1')?` · ls-pause@${LS_PAUSE_AT}`:''}${RECOVERY_SEQ==='seq1'?` · kill@${KILL_AT_LOSS} (hard-stop only)`:` · alert${LOSS_STREAK_ALERT_AT}/lock${DANGER_RECOVERY_AT}`}`;
      // READY cfg dedupe (2026-07-08 TG audit): with 5-win banking the bot relaunches ~every 20 min and was re-pushing
      // the identical 2-line cfg every time. Push cfg only when it CHANGED since the last READY (sidecar hash file).
      let cfgOut = cfgLine;
      try {
        const cfgFile = path.join(LOGS_DIR, 'last-ready-cfg.txt');
        let prev = null; try { prev = fs.readFileSync(cfgFile, 'utf8'); } catch (_) {}
        if (prev === cfgLine) cfgOut = ''; else fs.writeFileSync(cfgFile, cfgLine);
      } catch (_) {}
      const msg = `⚡ READY ${DRY?'[DRY]':'[LIVE]'} · ${MART_MODE} · ${STRATEGY_LABEL}${cfgOut}\nbalance ~$${balance.toFixed(2)} · base stake $${stake.toFixed(2)} · today ${dailyWins}W${readyTargetLine}`;
      if (suppress) { vlog('[ready-debounce] suppressing duplicate READY (last <60s ago) — ' + msg.replace(/\n/g, ' · ')); }
      else { out(msg); try { fs.writeFileSync(READY_LOCK, String(Date.now())); } catch (_) {} }
    }
    if (SESSION_CAP_MS > 0 && firstTradeMs!==null && !windDown && serverMs-firstTradeMs>=SESSION_CAP_MS) {
      windDown=true; out('⏰ SESSION CAP reached\nwinding down — will stop when flat after a win (not mid-recovery)');
      if (!position && !pending && lossStreak===0) return finish(`${SESSION_CAP_MS/60000}-min cap (idle, flat after win)`);
    }
    // MAINTENANCE finish (clock-based, user 2026-06-27): inside the 15:40-17:15 MYT window, end when flat + no loss-streak
    // (never mid-recovery). Outer loop closes Chrome + resumes after 17:15. Robust in continuous + SELF_SUBSCRIBE mode.
    if (inMaintenanceWindow() && !position && !pending && lossStreak === 0) {
      return finish(`MAINTENANCE-WINDOW: inside 15:40-17:15 MYT — pausing for broker maintenance`);
    }
    // MAINTENANCE finish: ≥N assets auto-disabled (stale feed) AND flat with no loss-streak.
    // If mid-recovery, keep trading on remaining assets until next WIN.
    if (sessionDisabled.size >= MAINT_DISABLE_THRESHOLD && !position && !pending && lossStreak === 0) {
      return finish(`MAINTENANCE: ${sessionDisabled.size} assets disabled (>=${MAINT_DISABLE_THRESHOLD}) — pausing for broker recovery`);
    }
    if (position||pending) return;
    // INTER-TRADE COOLDOWN (user 2026-07-07): after EVERY trade resolves (win OR loss), wait ENTRY_COOLDOWN_MS before the
    // next entry — spaces trades out (e.g. 1-min pause). Applies regardless of streak/outcome.
    if (ENTRY_COOLDOWN_MS > 0 && lastEntryDoneMs && (serverMs - lastEntryDoneMs) < ENTRY_COOLDOWN_MS) {
      if (!_entryCdLogged) { _entryCdLogged = true; const waitS = Math.ceil((ENTRY_COOLDOWN_MS - (serverMs - lastEntryDoneMs))/1000); vlog(`[entry-cooldown] waiting ${waitS}s (${ENTRY_COOLDOWN_MS/1000}s) before next trade — inter-trade pause`); }
      return;
    }
    _entryCdLogged = false;
    // POST-LOSS COOLDOWN (user 2026-06-30): after a loss, hold off the next entry for LOSS_COOLDOWN_MS — don't chain
    // recovery entries back-to-back. Applies only while in a streak (lossStreak>0); a WIN clears it (lastLossMs reset path).
    if (LOSS_COOLDOWN_MS > 0 && lossStreak > 0 && lastLossMs && (serverMs - lastLossMs) < LOSS_COOLDOWN_MS) {
      if (!_cooldownLogged) { _cooldownLogged = true; const waitS = Math.ceil((LOSS_COOLDOWN_MS - (serverMs - lastLossMs))/1000); vlog(`[loss-cooldown] streak ${lossStreak} — waiting ${waitS}s (${LOSS_COOLDOWN_MS/60000}min) before next entry (no chaining)`); }
      return;
    }
    _cooldownLogged = false;
    const posStale=(serverMs-lastPosStateMs)>4000;
    if (!posStale && openCount>0) {
      if (!blockedSince) blockedSince=serverMs;
      if (serverMs-blockedSince>90000) { out('🔧 [recover] open-position block >90s — forcing flat (phantom/leftover cleared)'); openCount=0; blockedSince=null; extLogged=false; }
      else { if(!extLogged){ extLogged=true; vlog('waiting for leftover/external position to clear...'); } return; }
    } else { blockedSince=null; extLogged=false; }
    const nowSec=serverMs/1000, close=Math.ceil(nowSec/60)*60;
    // ANYTIME_ENTRY (MA-pullback blitz): evaluate the live price on EVERY tick and place the instant price touches
    // the fast MA — not once-per-candle at LEAD before close. The eval's own re-arm (s._maAbove) prevents spam.
    if (!ANYTIME_ENTRY) {
      if (close-nowSec>LEAD) return;
      if (evaluatedFor===close) return;
      evaluatedFor=close;
    }
    // SAME-ASSET HOLD recovery (2026-07-11): after a loss, re-enter the LOCKED asset each candle (martingale) until a
    // win recovers. Direction per RF_HOLD_MODE: 'follow' = locked dir every rung; 'alt' = flip on odd rungs. Wait
    // RF_HOLD_WAIT candles between re-entries. Reached only when flat. Never scans new signals mid-hold.
    if (RF_SEQ1_HOLD && lossStreak > 0 && _rfHoldAsset != null && _rfHoldDir) {
      const rid = _rfHoldAsset, rs = st[rid];
      const holdDir = (RF_HOLD_MODE === 'alt' && lossStreak % 2 === 1) ? (_rfHoldDir === 'HIGHER' ? 'LOWER' : 'HIGHER') : _rfHoldDir;  // alt flips odd rungs
      if (rs && rs.cur && _rfHoldFrom != null && (rs.cur.from - _rfHoldFrom) / 60 >= (RF_HOLD_WAIT + 1)
          && (nowSec - rs.cur.from) <= RF_LATE_SEC && !sessionDisabled.has(rid) && (rs.payout == null || rs.payout >= PAYOUT_MIN)) {
        vlog(`[rf-hold] ${ASSETS[rid]} ${holdDir} · ${RF_HOLD_MODE} recovery rung ${lossStreak}${RF_HOLD_WAIT>0?` (waited ${RF_HOLD_WAIT}c)`:''} (same asset, ${holdDir===_rfHoldDir?'locked dir':'FLIP'}, stake $${stake?stake.toFixed(2):'?'})`);
        place(rid, holdDir, { ptype: 'RFH', run: RF_N, flip: holdDir !== _rfHoldDir, c: rs.cur.close });
      }
      return;   // mid-hold: never fall through to signal scanning
    }
    // Recovery: after a loss, ignore signals and re-enter the locked direction (seq1 same / seq2 alternate / seq3 alternate-once-then-same)
    // every (other) candle until a win clears the streak. Reached only when flat (position/pending guard above).
    // SAME-ASSET ONLY (2026-06-12 per user, after the re-target wipe): recovery stays locked to the asset that lost.
    // If its feed gaps, WAIT for it — do not re-target to another asset and do not fall through to signal scanning.
    // Tradeoff accepted: a long feed gap stalls the recovery until the asset returns (watchdog alerts at 8 min).
    if (RECOVERY_ON && lossStreak>0 && recovAsset!=null) {
      const rid=recovAsset, rs=st[rid];
      const rexp = rs && rs.price ? instrumentExpirySec(rs.price) : 0;
      const rTradeable = rs && rs.price && !sessionDisabled.has(rid) && rs.payout>=PAYOUT_MIN && rexp>0 && (rexp - serverMs/1000) > 35 && (PAPER || (rs.priceAt!=null && (serverMs - rs.priceAt) <= HARD_STALE_MS));  // incl. stale-quote guard
      // seq4 gate: the 4th opposite candle (the about-to-close candle) is the SIGNAL → enter NEXT candle in the recovery dir.
      // So count 4 opposite candles ENDING AT the forming candle (rs.cur). Placing now (LEAD) settles forming→next candle.
      let seq4ok = true;
      if ((recovMode === 'seq1' || recovMode === 'seq2' || recovMode === 'seq3' || recovMode === 'seq4') && rs && rs.cur) {
        const nCand = recovMode === 'seq1' ? 1 : recovMode === 'seq2' ? 2 : 3;  // seq1=1 fade candle (user 2026-06-26: single-fade same-asset continuation, hold until recover); seq2 waits 2; seq3/seq4 wait 3.
        // Trigger is ALWAYS candles opposite to the ORIGINAL losing dir (recovLockDir) — the pullback. seq2/seq4 then bet SAME dir (continuation); seq3 bets OPPOSITE dir (reversal) on the same trigger.
        const wantOpp = recovLockDir === 'HIGHER' ? 'RED' : 'GREEN';  // candles run against the original direction (the pullback we wait for)
        const colOf = (o, c) => (o != null && c != null) ? (c > o ? 'GREEN' : c < o ? 'RED' : 'DOJI') : null;
        let cnt = 0;  // count nCand consecutive opposite candles ending at the about-to-close candle (the last = the signal)
        for (let k = 0; k < nCand; k++) {
          const col = k === 0 ? colOf(rs.cur.open, rs.cur.close)
                              : colOf(rs.opensByFrom.get(rs.cur.from - k*60), rs.closesByFrom.get(rs.cur.from - k*60));
          if (col === wantOpp) cnt++; else break;
        }
        // Trend-break gate for legs AFTER the 1st (lossStreak>=2): the N-opposite run must be preceded by a BREAK candle
        // (a non-opposite candle that interrupts the run), so we never re-fire into a continuous trend — wait for the trend
        // to crack, THEN count N from there (user 2026-06-16). leg 1 (streak 1) still fires on a plain N-run.
        let hasBreak = true;
        if (lossStreak >= 2 && recovMode !== 'seq1') { const bf = rs.cur.from - nCand*60, bcol = colOf(rs.opensByFrom.get(bf), rs.closesByFrom.get(bf)); hasBreak = bcol != null && bcol !== wantOpp; }  // seq1: no trend-break gate — re-enter on every single fade (user 2026-06-26)
        seq4ok = cnt >= nCand && hasBreak;
        // MID-LINE GATE (user 2026-06-18, default ON): the run is ready, but only place the same-asset bet if price is
        // still on the trend side of the BB mid (SMA20) for the bet dir — above mid for HIGHER, below mid for LOWER.
        // If price crossed back over the mid, the trend has reversed → don't continue, re-anchor instead.
        let midFail = false;
        if (seq4ok && MIDLINE_GATE && recovMode !== 'seq1') {  // seq1 ignores the mid-line gate: same-dir re-entry until recover (user 2026-06-26)
          const cl = closesArr(rs); const mid = sma([...cl, rs.cur.close], 20);
          if (mid != null) { const midOk = recovNextDir === 'HIGHER' ? (rs.cur.close > mid) : (rs.cur.close < mid);
            if (!midOk) { midFail = true; vlog(`[recov-${recovMode}] ${ASSETS[rid]} run ready but price ${rs.cur.close} on wrong side of mid ${mid.toFixed(5)} for ${recovNextDir} (trend reversed) → re-anchor`); } }
        }
        // SAME-ASSET-ONCE (user 2026-06-18, default ON): the original losing asset gets ONE recovery leg (lossStreak===1).
        // After it loses (lossStreak>=2) force a re-anchor to a fresh BB signal each leg — don't keep retrying the same asset.
        // (Backtest showed this wipes ~25% more — user override; SAME_ASSET_ONCE=0 reverts to retry-until-20m-stall.)
        const forceReanchor = recovMode !== 'seq1' && ((SAME_ASSET_ONCE && lossStreak >= 2) || midFail);  // seq1 holds the SAME asset until recover — never re-anchors (user 2026-06-26)
        if (forceReanchor) seq4ok = false;
        if (!seq4ok) {
          if (forceReanchor || (recovMode !== 'seq1' && serverMs - recovAnchorMs > SEQ4_REANCHOR_MS)) {  // streak>=2 same-asset-once OR stuck >20m → re-anchor (seq1 never re-anchors; holds same asset until recover, user 2026-06-26)
            for (const nid in st) {
              if (sessionDisabled.has(nid)) continue;
              const sig = evalAsset(st[nid], nid); if (!sig) continue;
              const nexp = instrumentExpirySec(st[nid].price), nfresh = nexp > 0 && (nexp - serverMs/1000) > 35;
              const nquote = st[nid].priceAt != null && (serverMs - st[nid].priceAt) <= HARD_STALE_MS;
              if (st[nid].price && st[nid].payout >= PAYOUT_MIN && nfresh && (PAPER || nquote)) {
                const why = forceReanchor ? `same-asset-once, streak ${lossStreak}` : `${Math.round((serverMs-recovAnchorMs)/60000)}min stall`;
                vlog(`[recov-${recovMode}] RE-ANCHOR (${why}) on ${ASSETS[rid]} → new setup ${ASSETS[nid]} ${sig.dir} (stake $${stake.toFixed(2)})`);
                recovAsset = nid; recovLockDir = sig.dir; recovNextDir = sig.dir; recovAnchorMs = serverMs;
                place(nid, sig.dir, sig); return;
              }
            }
            vlog(`[recov-${recovMode}] re-anchor pending (${forceReanchor ? `same-asset-once streak ${lossStreak}` : `waited ${Math.round((serverMs-recovAnchorMs)/60000)}min`}) on ${ASSETS[rid]}, no fresh signal this tick`);
          } else if (cnt >= nCand && !hasBreak) {
            vlog(`[recov-${recovMode}] ${ASSETS[rid]} has ${nCand} ${wantOpp} but no trend-break before them — waiting for the run to crack first (streak ${lossStreak})`);
          } else {
            vlog(`[recov-${recovMode}] ${ASSETS[rid]} waiting for ${nCand} ${wantOpp} candles (signal) before ${recovNextDir} (have ${cnt})`);
          }
          return;
        }
      }
      if (rTradeable && seq4ok) {
        vlog(`RECOVERY[${RECOVERY_SEQ}] ${ASSETS[rid]} ${recovNextDir} lossStreak=${lossStreak}/${MAX_LOSS_STREAK} stake=$${stake.toFixed(2)}`);
        place(rid, recovNextDir);
      } else if (!rTradeable) {
        vlog(`[recov] ${ASSETS[rid]} not tradeable this tick — waiting (same-asset recovery, no re-target)`);
      }
      return;  // mid-recovery: never scan signals / trade other assets
    }
    const cands=[];
    let anySig=false;  // did ANY asset produce a valid trend signal this tick (for Trend Catcher ride-lapse reset)
    // Danger-zone-only edge filter: MIN_ASSET_WINRATE only enforced when lossStreak >= LOSS_STREAK_ALERT_AT (default 3).
    // Trade liberally in safe conditions; tighten to proven assets when one wrong move = wipe.
    const inDangerZone = lossStreak >= LOSS_STREAK_ALERT_AT;
    const stats = (MIN_ASSET_WINRATE > 0 && inDangerZone) ? assetStats() : null;
    for (const id in st) {
      if (sessionDisabled.has(id)) continue;  // dropped from rotation this session (stale-feed auto-disable)
      if (!RF && !RECOVERY_ON && SEQ0_NO_RETRY && lossStreak > 0 && (streakLossCount.get(String(id))||0) > SEQ0_RETRY_MAX) { vlog(`[seq0-no-retry] skipping ${ASSETS[id]} (lost ${streakLossCount.get(String(id))}× this streak > retry-max ${SEQ0_RETRY_MAX}) — taking a different asset`); continue; }  // seq0: block an asset once its streak losses exceed SEQ0_RETRY_MAX. NOT for run-follow (RF): its signal is a fresh 3-run, asset-agnostic — blocking streak-losers starves the ladder (2026-07-08: deadlocked a streak-3 recovery when only 3 assets were 3-running & all had lost once).
      _evalCount++;
      const sig=evalAsset(st[id], id); if (!sig) continue;
      _sigCount++;
      anySig=true;
      const pay=st[id].payout;
      const exp = instrumentExpirySec(st[id].price);
      const fresh = exp>0 && (exp - serverMs/1000) > 35;        // instrument tradeable (past 30s deadtime) — decouples from price-feed quote_time throttling
      const quoteFresh = st[id].priceAt!=null && (serverMs - st[id].priceAt) <= HARD_STALE_MS;  // stale-quote guard: last live frame must be recent — else don't place on a frozen quote
      // Blitz freshness is candle-native (no digital instrument/price feed): the live candle must be updating recently.
      const blitzFresh = st[id].cur!=null && st[id].curAt!=null && (serverMs - st[id].curAt) <= HARD_STALE_MS;
      const tradeable = BLITZ ? blitzFresh : (st[id].price && fresh && quoteFresh);
      // Per-asset lifetime edge filter — only fires in danger zone (lossStreak >= LOSS_STREAK_ALERT_AT)
      // AND when asset has >=MIN_ASSET_TRADES samples in asset-stats.json.
      let edgeOK = true;
      if (stats && stats[ASSETS[id]]) { const s=stats[ASSETS[id]]; const n=s.W+s.L; if (n>=MIN_ASSET_TRADES && (s.W/n)<MIN_ASSET_WINRATE) edgeOK = false; }
      if (pay>=PAYOUT_MIN && (PAPER || tradeable) && edgeOK) {
        cands.push({id,sig,pay});
        staleSkipCount[id] = 0;  // eligible signal => reset stale counter for this asset
      } else {
        _skipCount++;
        vlog(`[skip ${ASSETS[id]}] ${sig.dir} payout=${(pay*100).toFixed(0)}% ${BLITZ?`blitzFresh=${blitzFresh}`:`fresh=${fresh} quoteFresh=${quoteFresh}`} edgeOK=${edgeOK}`);
        // Track feed-staleness skips for auto-disable (fresh=false expiry-proxy OR quoteFresh=false frozen-quote); payout/edge issues are different problems
        if ((!fresh || !quoteFresh) && st[id].price) {
          staleSkipCount[id] = (staleSkipCount[id] || 0) + 1;
          if (staleSkipCount[id] >= STALE_DISABLE_THRESHOLD && !sessionDisabled.has(id)) {
            sessionDisabled.add(id);
            vlog(`⚠️ ASSET DISABLED ${ASSETS[id]} — ${staleSkipCount[id]} consecutive stale-skips, out of rotation until next launch`)  // log-only 2026-07-04 (plumbing, was TG push);
            // #5: auto-arm keepalive on first disabled asset (gated by env)
            if (!keepaliveSpawned && process.env.KEEPALIVE_AUTO_ARM === '1') {
              keepaliveSpawned = true;
              try {
                const { spawn } = require('child_process');
                const ka = spawn(process.execPath, ['tools/keepalive.js'], { detached:true, stdio:'ignore', env:process.env });
                ka.unref();
                vlog(`🔧 KEEPALIVE auto-armed (${sessionDisabled.size} stale asset${sessionDisabled.size>1?'s':''} triggered it)`);  // log-only 2026-07-04 (plumbing, was TG push)
              } catch (e) { vlog('[keepalive-spawn-err] '+e.message); }
            } else if (!keepaliveSpawned) {
              vlog('[note] keepalive NOT auto-armed (set KEEPALIVE_AUTO_ARM=1 to enable; verify spots first)');
            }
          }
        }
      }
    }
    // Trend Catcher win-press control (only when in press mode — lossStreak===0; recovery always trades).
    if (STRATEGY==='trend-catcher' && lossStreak===0) {
      // Ride re-arm: once the trend signal lapses (no eligible signal this tick) while flat, reset the press cap.
      if (!anySig && !position && !pending && tcPressWins) { vlog(`[tc] ride reset — signal lapsed, re-arming (was ${tcPressWins}/${TC_WIN_CAP} press-wins)`); tcPressWins=0; }
      // Stand down after the cap: keep skipping continuation entries until the lapse above re-arms us.
      if (tcPressWins>=TC_WIN_CAP) { vlog(`[tc] press cap ${tcPressWins}/${TC_WIN_CAP} reached — standing down for a fresh setup`); return; }
    }
    if (!cands.length) return;
    // RANDOM_TIEBREAK (user 2026-06-21): Fisher-Yates shuffle BEFORE the stable sort below, so ties (equal tier+payout)
    // resolve uniformly at random instead of by asset-scan/ID order — kills the low-ID bias under PAYOUT_SORT=0.
    if (RANDOM_TIEBREAK) for (let i=cands.length-1;i>0;i--){ const j=Math.floor(Math.random()*(i+1)); [cands[i],cands[j]]=[cands[j],cands[i]]; }
    // PREFER MidBB (user 2026-06-22): in combo, an MBB-qualified candidate outranks a BB-only one. THEN BB_K_PREFER tiers, THEN payout. Node sort is stable → shuffle preserved among equals.
    const stratRank = c => (c.sig && c.sig.strat === STRAT_PREFER) ? 1 : 0;
    const bodyTier = c => (c.sig && c.sig.bodyRatio != null) ? BODY_PREFER.filter(th => c.sig.bodyRatio >= th).length : 0;  // prefer FATTEST body first (user 2026-06-24)
    const tier = c => (c.sig && c.sig.sigDist != null) ? BB_K_PREFER.filter(th => c.sig.sigDist >= th).length : 0;
    cands.sort((a,b)=> (bodyTier(b)-bodyTier(a)) || (stratRank(b)-stratRank(a)) || (tier(b)-tier(a)) || (PAYOUT_SORT ? (b.pay-a.pay) : 0));
    // POST-WIN SKIP: sidestep the weak post-win entry (winner-cfg data: 44.6% WR right after a win)
    if (_rfSkipLeft > 0) { vlog(`[postwin-skip] skipping ${ASSETS[cands[0].id]} ${cands[0].sig.dir} (${_rfSkipLeft} post-win skip${_rfSkipLeft>1?'s':''} left)`); _rfSkipLeft--; return; }
    const k=cands[0];
    const detail = k.sig.m10 != null ? `MA10=${k.sig.m10.toFixed(3)} MA20=${k.sig.m20.toFixed(3)}${k.sig.m60!=null?` MA60=${k.sig.m60.toFixed(3)}`:''}` : (k.sig.band != null ? `band=${k.sig.band.toFixed(5)}` : '');   // m60 null-safe (ma-pullback has no 3rd MA)
    vlog(`SIGNAL [${STRATEGY}]${k.sig.strat?`[${k.sig.strat}]`:''} ${ASSETS[k.id]} ${k.sig.dir} payout=${(k.pay*100).toFixed(0)}% close=${k.sig.c.toFixed(3)}${k.sig.sigDist!=null?` K=${k.sig.sigDist.toFixed(2)}σ`:''}${k.sig.bodyRatio!=null?` body=${k.sig.bodyRatio.toFixed(2)}×`:''} ${detail} stake=$${stake.toFixed(2)}`);
    place(k.id, k.sig.dir, k.sig);
  }

  async function place(id, dir, sig) {
    if (REVERSE_ENTRY) { dir = dir === 'HIGHER' ? 'LOWER' : 'HIGHER'; if (sig) sig.ptype = 'RV'; vlog(`[reverse-entry] ${ASSETS[id]} → flipped to ${dir}`); }
    _rfLastPlacedAsset = id;   // RF no-repeat: remember the asset we're trading so the next tick skips an immediate re-entry on it
    // RF seq1-HOLD: LOCK the asset + direction on the streak-0 (signal) entry; on every hold placement record the
    // entry candle so the recovery can WAIT RF_HOLD_WAIT candles past it before re-entering.
    if (RF_SEQ1_HOLD) {
      if (lossStreak === 0) { _rfHoldDir = dir; _rfHoldAsset = id; }
      if (st[id] && st[id].cur) _rfHoldFrom = st[id].cur.from;
    }
    // colours of the 2 candles BEFORE the signal candle (st[id].cur) — logged with the result at resolve(). Order [2-ago, 1-ago].
    const _ps0 = st[id], _cf0 = (_ps0 && _ps0.cur) ? _ps0.cur.from : null;
    const _col0 = f => { if (f == null || !_ps0) return '?'; const o = _ps0.opensByFrom.get(f), c = _ps0.closesByFrom.get(f); return (o != null && c != null) ? (c > o ? 'GREEN' : c < o ? 'RED' : 'DOJI') : '?'; };
    const prevColours = _cf0 != null ? [_col0(_cf0 - 120), _col0(_cf0 - 60)] : ['?', '?'];
    if (PAPER) {
      const s = st[id]; if (!s || !s.cur) { vlog('PAPER-SKIP no in-progress candle '+ASSETS[id]); return; }
      if (firstTradeMs===null) { firstTradeMs=serverMs; startBalance=balance; peakBalance=balance;
        out(`🚀 PAPER START · ${MART_MODE} · ${STRATEGY_LABEL} · recovery=${RECOVERY_SEQ||'off'}\nvirtual $${balance.toFixed(2)} → target $${TARGET_BAL.toFixed(0)}`); }
      position = { posId:'paper', asset:id, dir, stake, entryFrom:s.cur.from, m10:sig&&sig.m10, entryC:sig&&sig.c, er:sig&&sig.er, prevColours, opp:sig&&sig.opp, k:sig&&sig.sigDist, body:sig&&sig.bodyRatio, strat:sig&&sig.strat, run:sig&&sig.run, fade:sig&&sig.fade, ptype:sig&&sig.ptype, flip:sig&&sig.flip, paper:true };
      vlog(`PAPER PLACE ${ASSETS[id]} ${dir} $${stake.toFixed(2)} entryFrom=${s.cur.from} (settles +2 candles)`);
      return;
    }
    // Hard payout floor AT PLACEMENT (user 2026-07-01, "min payout must be 87%, nothing lower"): the eval gate reads
    // ~1s pre-close, but the OTC payout can drift below the floor by the time the order locks (88% read → 84% fill).
    // Re-read the freshest feed payout right before sending and SKIP rather than fill a sub-floor trade.
    { const _payNow = st[id] && st[id].payout;
      if (_payNow == null || _payNow < PAYOUT_MIN) {
        vlog(`[payout-floor] skip ${ASSETS[id]} ${dir} — placement payout ${_payNow!=null?(_payNow*100).toFixed(0):'?'}% < ${(PAYOUT_MIN*100).toFixed(0)}% floor`);
        return; } }
    if (BLITZ) {
      // Blitz placement: binary-options.open-option v2.0, fixed BLITZ_EXPIRY from now. Spot from the live candle (advisory —
      // server overrides with its own open spot); payout from the initialization-data feed. Self-contained send path.
      const s = st[id];
      // ENTER ON THE CANDLE AFTER THE FADE (user 2026-07-03): the FCB signal fires on the FORMING fade candle at LEAD s
      // before it closes, and Blitz opens at SEND time — so a naive immediate send opens the option ON the fade candle.
      // Digital avoids this by placing the NEXT-candle option; the 2-min backtest also assumes entry = fade close = next
      // candle open. So reserve the pending slot (blocks the tick busy-guard re-entry), then wait out the fade candle's
      // remaining time and send at the boundary → the option opens at the next candle's open.
      pending = { blitz:true, asset:id, dir, placing:true };
      // ANYTIME_ENTRY (MA-pullback): place IMMEDIATELY at the touch — do NOT wait for the candle boundary. The FCB
      // wick-break path keeps the boundary wait (its signal fires on the forming fade candle; entry = next candle open).
      if (!ANYTIME_ENTRY && s && s.cur && s.cur.to) { const w = s.cur.to*1000 - serverMs; if (w > 0 && w < 5000) await new Promise(r=>setTimeout(r, w + 200)); }
      if (stopped) { pending=null; return; }
      const spot = (s && s.cur && s.cur.close!=null) ? s.cur.close : (sig && sig.c);
      if (spot==null) { out('❌ PLACE-FAIL no spot '+ASSETS[id]); pending=null; return; }
      const payPct = Math.round((st[id].payout||0)*100);
      const expired = Math.floor(serverMs/1000) + BLITZ_EXPIRY;
      const order={ name:'sendMessage', request_id:'at_'+(++reqN), msg:{ name:'binary-options.open-option', version:'2.0',
        body:{ user_balance_id:BALANCE_ID, active_id:Number(id), option_type_id:BLITZ_OPTION_TYPE_ID, direction: dir==='HIGHER'?'call':'put', expired, refund_value:0, price:Number(stake.toFixed(2)), value:Math.round(spot*1e6), profit_percent:payPct, expiration_size:BLITZ_EXPIRY } } };
      pending={ orderId:null, asset:id, dir, stake, m10:sig&&sig.m10, entryC:sig&&sig.c, er:sig&&sig.er, prevColours, opp:sig&&sig.opp, k:sig&&sig.sigDist, body:sig&&sig.bodyRatio, strat:sig&&sig.strat, run:sig&&sig.run, fade:sig&&sig.fade, ptype:sig&&sig.ptype, flip:sig&&sig.flip, blitz:true, sentMs:serverMs };
      if (firstTradeMs===null) { firstTradeMs=serverMs; startBalance=balance; peakBalance=balance;
        const capLine = SESSION_CAP_MS>0 ? `session ends ${new Date(firstTradeMs+SESSION_CAP_MS).toLocaleTimeString('en-GB',{timeZone:'Asia/Kuala_Lumpur',hour12:false})} MYT` : `no cap · runs until TARGET (${MAX_WINS} wins) / KILL-SWITCH (${MAX_LOSS_STREAK} losses) / DANGER-RECOVERY`;
        vlog(`[session-start] ${MART_MODE} · BLITZ ${BLITZ_EXPIRY}s · start bal $${balance.toFixed(2)} · ${capLine}`); }
      vlog(`PLACE-BLITZ ${ASSETS[id]} ${dir} $${stake.toFixed(2)} exp=${BLITZ_EXPIRY}s pay=${payPct}% value=${Math.round(spot*1e6)}`);
      if (DRY) { out(`DRY-BLITZ: ${ASSETS[id]} ${dir} $${stake.toFixed(2)} exp=${BLITZ_EXPIRY}s pay=${payPct}% — not sending`); pending=null; return; }
      const res=await page.evaluate(o=>{ const s=window.__iqsock; if(!s||s.readyState!==1) return 'NO-SOCK'; s.send(JSON.stringify(o)); return 'SENT'; }, order).catch(e=>'EVAL-ERR '+e.message);
      if (res!=='SENT') { _placeFailStreak++; (_placeFailStreak>=2?out:vlog)(`❌ PLACE-FAIL ${res} (streak ${_placeFailStreak}/3)`); pending=null;  // 1st fail log-only, push from 2nd (2026-07-04)
        if (_placeFailStreak>=3){ out(`🚨 BOT HUNG\nPLACE-FAIL ${_placeFailStreak}× consecutively (broker WS silently dropped)\nexiting — outer loop will recover`); stopped=true; setTimeout(()=>{releaseLock();process.exit(1);},1500); } }
      else { _placeFailStreak=0; if (process.env.ENTRY_PUSH==='1') out(`📲 ENTRY ${ASSETS[id]} ${dir}${sig&&sig.run!=null?` [run ${sig.run}]`:''}${sig&&sig.fade?` F${sig.fade}`:''}\nstake $${stake.toFixed(2)} · streak ${lossStreak}/${MAX_LOSS_STREAK} · bal $${(balance||0).toFixed(2)} · BLITZ ${BLITZ_EXPIRY}s`); }
      return;
    }
    const pr=st[id].price; if (!pr) { out('❌ PLACE-FAIL no price '+ASSETS[id]); return; }
    const sym=pr.prices[0].call.symbol;
    const iid=sym.slice(0, sym.indexOf('T1M')+3) + (dir==='HIGHER'?'C':'P') + 'SPT';
    const order={ name:'sendMessage', request_id:'at_'+(++reqN), msg:{ name:'digital-options.place-digital-option', version:'3.0',
      body:{ user_balance_id:BALANCE_ID, instrument_id:iid, amount:stake.toFixed(2), instrument_index:pr.instrument_index, asset_id:Number(id) } } };
    pending={ orderId:null, asset:id, dir, stake, m10:sig&&sig.m10, entryC:sig&&sig.c, er:sig&&sig.er, prevColours, opp:sig&&sig.opp, k:sig&&sig.sigDist, body:sig&&sig.bodyRatio, strat:sig&&sig.strat, run:sig&&sig.run, fade:sig&&sig.fade, ptype:sig&&sig.ptype, flip:sig&&sig.flip, sentMs:serverMs };
    if (firstTradeMs===null) {
      firstTradeMs=serverMs; startBalance=balance; peakBalance=balance;
      const capLine = SESSION_CAP_MS > 0
        ? `session ends ${new Date(firstTradeMs+SESSION_CAP_MS).toLocaleTimeString('en-GB',{timeZone:'Asia/Kuala_Lumpur',hour12:false})} MYT`
        : `no cap · runs until TARGET (${MAX_WINS} wins) / KILL-SWITCH (${MAX_LOSS_STREAK} losses) / DANGER-RECOVERY`;
      vlog(`[session-start] ${MART_MODE} · start bal $${balance.toFixed(2)} · ${capLine}`);
    }
    vlog(`PLACE ${ASSETS[id]} ${dir} $${stake.toFixed(2)} iid=${iid} idx=${pr.instrument_index}`);
    if (DRY) { out('DRY: not sending'); pending=null; return; }
    const res=await page.evaluate(o=>{ const s=window.__iqsock; if(!s||s.readyState!==1) return 'NO-SOCK'; s.send(JSON.stringify(o)); return 'SENT'; }, order).catch(e=>'EVAL-ERR '+e.message);
    if (res!=='SENT') {
      _placeFailStreak++;
      (_placeFailStreak>=2?out:vlog)(`❌ PLACE-FAIL ${res} (streak ${_placeFailStreak}/3)`);  // 1st fail log-only, push from 2nd (2026-07-04)
      pending=null;
      if (_placeFailStreak >= 3) {
        out(`🚨 BOT HUNG\nPLACE-FAIL ${_placeFailStreak}× consecutively (broker WS silently dropped)\nexiting — outer loop will recover`);
        stopped = true;
        setTimeout(() => { releaseLock(); process.exit(1); }, 1500);
      }
    } else {
      _placeFailStreak = 0;
      // Entry push to TG when a trade is TAKEN — OFF by default (user 2026-07-04: results only; the WIN/LOSS
      // push already carries asset/dir/stake/streak/bal). Set ENTRY_PUSH=1 to re-enable.
      if (process.env.ENTRY_PUSH === '1') {
        out(`📲 ENTRY ${ASSETS[id]} ${dir}${sig&&sig.run!=null?` [run ${sig.run}]`:''}${sig&&sig.opp?' (OPP)':''}${sig&&sig.sigDist!=null?` · K=${sig.sigDist.toFixed(2)}σ`:''}${sig&&sig.bodyRatio!=null?` body=${sig.bodyRatio.toFixed(2)}×`:''}\nstake $${stake.toFixed(2)} · streak ${lossStreak}/${MAX_LOSS_STREAK} · bal $${(balance||0).toFixed(2)}`);
      }
    }
  }

  // Post-resolve feed refresh: unsubscribe + resubscribe the just-traded asset to flush any
  // throttled price-feed buffer. Same protocol the IQ Option UI itself uses on minute-roll
  // (captured 2026-05-30): trading-settings.digital-option-client-price-generated v1.0 with
  // routingFilters.{instrument_type,asset_id,instrument_index}. Idempotent — server no-ops if
  // already subscribed to the same (asset_id, instrument_index) pair.
  async function resubscribeAsset(id) {
    if (process.env.RESUB_ON_RESOLVE === '0') return;
    const px = st[id] && st[id].price;
    if (!px || px.instrument_index == null) { vlog(`[resub] ${ASSETS[id]} no instrument_index — skip`); return; }
    const idx = px.instrument_index;
    const filter = { instrument_type:'digital-option', asset_id:Number(id), instrument_index:idx };
    const unsub = { name:'unsubscribeMessage', request_id:'rs_u_'+(++reqN), msg:{ name:'trading-settings.digital-option-client-price-generated', version:'1.0', params:{ routingFilters:filter } } };
    const sub   = { name:'subscribeMessage',   request_id:'rs_s_'+(++reqN), msg:{ name:'trading-settings.digital-option-client-price-generated', version:'1.0', params:{ routingFilters:filter } } };
    try {
      await page.evaluate(o=>{ const s=window.__iqsock; if(s&&s.readyState===1) s.send(JSON.stringify(o)); }, unsub);
      await new Promise(r=>setTimeout(r,150));
      await page.evaluate(o=>{ const s=window.__iqsock; if(s&&s.readyState===1) s.send(JSON.stringify(o)); }, sub);
      vlog(`[resub] ${ASSETS[id]} asset_id=${id} idx=${idx}`);
    } catch (e) { vlog(`[resub-err] ${ASSETS[id]} ${e.message}`); }
  }

  let recoveryModeAnnounced = false;
  function finish(reason) {
    if (finished) return;
    if (FCB_ML || RF_ML) try { mlScorer.persist(); } catch (_) {}   // flush learned ML state before exit
    // SESSION_END_GUARD: defer non-hard finishes when bal < startBalance ("still in recovery").
    // Hard finishes (KILL-SWITCH / INSUFFICIENT / DD-STOP) always proceed — they can't be deferred.
    // Soft finishes (TARGET / cap / DANGER-RECOVERY) loop until a WIN brings bal >= start.
    // Disable with SESSION_END_GUARD=0.
    const HARD = /KILL-SWITCH|KILL-AT-LOSS|INSUFFICIENT|DD-STOP/;
    if (process.env.SESSION_END_GUARD !== '0'
        && !HARD.test(reason)
        && startBalance != null && balance != null
        && balance < startBalance) {
      // BOUNDED RECOVERY: stop deferring once safety ceiling hit (default: 90 min total OR 20 trades).
      // Prevents stuck-in-recovery-forever scenarios. Hard finish despite deficit — log clearly so user knows.
      const MAX_EXT_MS = Number(process.env.RECOVERY_MAX_MS || 90 * 60 * 1000);
      const MAX_TRADES = Number(process.env.RECOVERY_MAX_TRADES || 20);
      const elapsed = firstTradeMs ? (serverMs - firstTradeMs) : 0;
      if (elapsed >= MAX_EXT_MS || trades.length >= MAX_TRADES) {
        const reasonHit = elapsed >= MAX_EXT_MS ? `${Math.round(elapsed/60000)}min elapsed >= ${MAX_EXT_MS/60000}min` : `${trades.length} trades >= ${MAX_TRADES}`;
        out(`🛑 RECOVERY-CAP\nforced end despite deficit\n${reasonHit}\nbal $${balance.toFixed(2)} < start $${startBalance.toFixed(2)} (deficit $${(startBalance-balance).toFixed(2)})`);
        reason = `RECOVERY-CAP: ${reason} | ${reasonHit}`;
        // Fall through to the actual finish below (don't return — let finished=true path run)
      } else {
        if (!recoveryModeAnnounced) {
          recoveryModeAnnounced = true;
          out(`⏳ RECOVERY MODE\nwould stop (${reason})\nbut bal $${balance.toFixed(2)} < start $${startBalance.toFixed(2)} (deficit $${(startBalance-balance).toFixed(2)})\nholding until WIN brings bal >= start (max ${MAX_EXT_MS/60000}min or ${MAX_TRADES} trades)`);
        } else {
          vlog(`[recovery-mode] defer finish (${reason}) bal $${balance.toFixed(2)} < $${startBalance.toFixed(2)} elapsed=${Math.round(elapsed/60000)}min trades=${trades.length}`);
        }
        return;
      }
    }
    finished=true; stopped=true;
    const w=trades.filter(t=>t.kind==='WIN').length, l=trades.filter(t=>t.kind==='LOSS').length, ti=trades.filter(t=>t.kind==='TIE').length;
    const net=trades.reduce((s,t)=>s+t.pnl,0);
    const durMin=(firstTradeMs!==null && serverMs) ? ((serverMs-firstTradeMs)/60000).toFixed(1) : '0.0';
    const decided = w + l;
    const winrate = decided ? (w/decided*100).toFixed(1)+'%' : 'n/a';
    const sb=(startBalance!=null?startBalance:0), eb=(balance||0), grow=sb?((eb-sb)/sb*100):0;
    const peakDD = (peakBalance && peakBalance>0) ? ((peakBalance - eb)/peakBalance*100) : 0;
    // TG audit 2026-07-08: per-trade list DROPPED (fully redundant — every trade already got its own 🟢/🔴 push);
    // peak/DD line folded in only when there WAS a drawdown. W:L:T line already summarizes the session.
    const endEmoji = /TARGET/.test(reason) ? '🏆' : /KILL-SWITCH|KILL-AT-LOSS|INSUFFICIENT|DD-STOP/.test(reason) ? '❌' : '🏁';
    out([
      `${endEmoji} SESSION END · ${MART_MODE}`,
      `stop: ${reason}`,
      `duration ${durMin} min · ${trades.length} trades · W:${w} L:${l} T:${ti} · winrate ${winrate}`,
      `start $${sb.toFixed(2)} → end $${eb.toFixed(2)} · net ${net>=0?'+':''}$${net.toFixed(2)} (${grow>=0?'+':''}${grow.toFixed(2)}%)${peakDD>0.01?` · DD-from-peak ${peakDD.toFixed(2)}%`:''}`,
      `today ${dailyWins} wins`,
    ].join('\n'));
    // ---- Write per-session JSON report ----
    const tsFn = new Date().toISOString().replace(/[:.]/g,'-');
    const perAsset = Object.keys(assetPnL).map(id => ({ asset: ASSETS[id], W: assetPnL[id].W, L: assetPnL[id].L, T: assetPnL[id].T, pnl: roundCent(assetPnL[id].pnl) }));
    const report = {
      stoppedAt: new Date().toISOString(), reason, account: ACCOUNT, mode: MART_MODE,
      durationMin: Number(durMin), trades: trades.length, W: w, L: l, T: ti, winrate,
      startBalance: sb, endBalance: eb, peakBalance: peakBalance||eb, netPnl: roundCent(net), growPct: Number(grow.toFixed(2)), peakDdPct: Number(peakDD.toFixed(2)),
      perAsset, ladder: trades.map(t=>({ asset:t.asset, dir:t.dir, stake:t.stake, kind:t.kind, pnl:roundCent(t.pnl), k:(t.k!=null?Math.round(t.k*100)/100:null), body:(t.body!=null?Math.round(t.body*100)/100:null), opp:!!t.opp }))
    };
    try { fs.writeFileSync(`${REPORTS_DIR}\\session-${tsFn}.json`, JSON.stringify(report, null, 2)); } catch(e){ vlog('[report-err] '+e.message); }
    // ---- Update cumulative asset-stats.json (rolls forward across sessions) ----
    try {
      let cum = {}; try { cum = JSON.parse(fs.readFileSync(ASSET_STATS_FILE,'utf8')); } catch(_) {}
      for (const id of Object.keys(assetPnL)) {
        const name = ASSETS[id]; const c = cum[name] = cum[name] || { W:0, L:0, T:0, trades:0 };
        c.W += assetPnL[id].W; c.L += assetPnL[id].L; c.T += assetPnL[id].T;
        c.trades = c.W + c.L + c.T;
      }
      fs.writeFileSync(ASSET_STATS_FILE, JSON.stringify(cum, null, 2));
    } catch (e) { vlog('[stats-err] '+e.message); }
    // protocol markers — console only (no Telegram noise)
    // NOTE: we never call browser.close() over CDP (would kill the user's real Chrome).
    // This just marks that our CDP client is detaching; Chrome + the traderoom tab keep running.
    console.log('CDP-CLIENT-DETACHED (Chrome left running)');
    console.log('AUTOTRADER STOPPED');
    setTimeout(()=>process.exit(0),1500);
  }

  // reads: CDP Network domain on the existing socket (no reload — robust with many charts)
  const client = await page.context().newCDPSession(page);
  await client.send('Network.enable');
  client.on('Network.webSocketFrameReceived', e => { const pl=e.response&&e.response.payloadData; if (typeof pl==='string') handle(pl); });
  // send-hook: capture the app's live socket via prototype.send patch (no reload)
  // Idempotent — installable many times. Re-installed periodically below to survive SPA
  // navigations / context resets (saw `__iqHooked` get wiped mid-session 2026-05-30 → PLACE-FAIL NO-SOCK).
  const installHook = async () => page.evaluate(() => {
    if (!window.__iqHooked) {
      const O = WebSocket.prototype.send;
      WebSocket.prototype.send = function(d) {
        try { if (/iqoption|quadcode|echo/i.test(this.url || '')) window.__iqsock = this; } catch (e) {}
        return O.call(this, d);
      };
      window.__iqHooked = true;
    }
  }).catch(() => {});
  await installHook();
  // Hook-presence + Chrome-responsiveness watchdog (#1 + #5 2026-06-03 after Chrome-froze incident):
  // every 15s, verify __iqHooked + __iqsock alive AND page.evaluate responds within 3s.
  // #1: 3 consecutive eval failures → BOT HUNG exit (outer loop relaunches). 1.5s+ latency → warning.
  // #5: __iqsock stays not-OPEN for >5min → silently-no-trade state, exit so outer loop can recover.
  let _evalFailStreak = 0;
  let _sockNotOpenSinceMs = null;
  const SOCK_NOT_OPEN_LIMIT_MS = Number(process.env.SOCK_NOT_OPEN_LIMIT_MS || 5 * 60 * 1000);
  setInterval(async () => {
    if (stopped) return;
    const start = Date.now();
    try {
      const state = await Promise.race([
        page.evaluate(() => ({
          hooked: !!window.__iqHooked,
          sockOpen: !!(window.__iqsock && window.__iqsock.readyState === 1),
        })),
        new Promise((_, rej) => setTimeout(() => rej(new Error('eval-timeout-3s')), 3000)),
      ]);
      const lat = Date.now() - start;
      if (lat > 1500) vlog(`[hook-watchdog] slow eval ${lat}ms — Chrome may be degrading`);
      if (!state.hooked) { vlog('[hook-watchdog] __iqHooked missing — re-installing'); await installHook(); }
      if (state.sockOpen) {
        _sockNotOpenSinceMs = null;
      } else {
        if (_sockNotOpenSinceMs == null) _sockNotOpenSinceMs = Date.now();
        const stuckMs = Date.now() - _sockNotOpenSinceMs;
        vlog(`[hook-watchdog] __iqsock not OPEN (stuck ${Math.round(stuckMs/1000)}s, limit ${SOCK_NOT_OPEN_LIMIT_MS/1000}s)`);
        if (stuckMs >= SOCK_NOT_OPEN_LIMIT_MS) {
          out(`🚨 BOT HUNG\n__iqsock stayed not-OPEN for ${Math.round(stuckMs/60000)}min (silent-no-trade state)\nexiting — outer loop will recover`);
          stopped = true;
          setTimeout(() => { releaseLock(); process.exit(1); }, 1500);
          return;
        }
      }
      _evalFailStreak = 0;
    } catch (e) {
      _evalFailStreak++;
      vlog(`[hook-watchdog-err] streak=${_evalFailStreak} ${e.message}`);
      if (_evalFailStreak >= 3) {
        out(`🚨 BOT HUNG\nChrome page.evaluate failed ${_evalFailStreak}× consecutively\nexiting — outer loop will recover`);
        stopped = true;
        setTimeout(() => { releaseLock(); process.exit(1); }, 1500);
      }
    }
  }, 15000);
  vlog(`autotrader ${DRY?'[DRY-RUN]':'[LIVE]'} starting (no-reload, ${Object.keys(ASSETS).length} assets)...`);
  // wait for socket hook + server time, then request candle history per asset
  for (let i=0;i<30 && !((await page.evaluate(()=>!!(window.__iqsock&&window.__iqsock.readyState===1))) && serverMs!=null); i++) await new Promise(r=>setTimeout(r,1000));
  // request balances (no reload misses the one-time balances frame)
  await page.evaluate(o=>{ const s=window.__iqsock; if(s&&s.readyState===1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:'getbal', msg:{ name:'get-balances', version:'1.0', body:{} } });
  await new Promise(r=>setTimeout(r,600));
  // Balance retry (2026-06-12): the single get-balances above is fire-and-forget — on a cold Chrome the trading socket is
  // often still authenticating, the reply gets missed, and tick() then blocks forever on balance==null (silent dead session:
  // feeds healthy, READY never pushed, zero trades). Mirror the seed-retry: re-request every 5s until seen; alert at 60s.
  { let balTries = 0;
    const balIv = setInterval(async () => {
      if (balanceSeen || stopped) { clearInterval(balIv); return; }
      balTries++;
      vlog(`[bal-retry] attempt ${balTries}: balance still unknown — re-requesting get-balances`);
      await page.evaluate(o=>{ const s=window.__iqsock; if(s&&s.readyState===1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:'getbal-r'+balTries, msg:{ name:'get-balances', version:'1.0', body:{} } }).catch(()=>{});
      if (balTries === 12) out('⚠️ BALANCE UNKNOWN 60s after start\nstill re-requesting — bot cannot trade until balance arrives (check login/session)');
    }, 5000); }
  // Seed function: sends get-candles for specified ids (or all assets); reusable for retry + auto-registered assets
  async function seedAssets(ids) {
    const toSecLocal = Math.floor((serverMs||Date.now())/1000);
    for (const id of ids) {
      const rid='seed'+id+'-'+(++reqN); candleReq[rid]=Number(id);
      await page.evaluate(o=>{ const s=window.__iqsock; if(s&&s.readyState===1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:rid, msg:{ name:'get-candles', version:'2.0', body:{ active_id:Number(id), size:60, to:toSecLocal, count:600, only_closed:true } } });
      await new Promise(r=>setTimeout(r,250));
      if (st[id]) st[id].needsSeed = false;
    }
  }
  // SELF-SUBSCRIBE (user 2026-06-26): subscribe candle-generated + (via get-instruments) the price stream for EVERY asset,
  // so the full roster trades on one tab with no UI panels. Price subs fire from the 'instruments' handler above.
  // Re-called after every page reload (the WS reconnects and drops subs). No-op unless SELF_SUBSCRIBE=1.
  async function selfSubscribe() {
    if (!SELF_SUBSCRIBE) return;
    for (let i=0;i<20;i++){ const ok=await page.evaluate(()=>!!(window.__iqsock&&window.__iqsock.readyState===1)).catch(()=>false); if(ok) break; await new Promise(r=>setTimeout(r,1000)); }
    let nn=0;
    for (const id of Object.keys(ASSETS)) {
      if (BLOCKLIST.has(Number(id))) continue;
      // Blitz doesn't use the digital instrument/price feed (payout comes from initialization-data, spot from candles) — skip get-instruments.
      if (!BLITZ) await page.evaluate(o=>{ const s=window.__iqsock; if(s&&s.readyState===1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:'ssi'+(++reqN), msg:{ name:'digital-option-instruments.get-instruments', version:'1.0', body:{ asset_id:Number(id) } } }).catch(()=>{});
      await page.evaluate(o=>{ const s=window.__iqsock; if(s&&s.readyState===1) s.send(JSON.stringify(o)); }, { name:'subscribeMessage', request_id:'ssc'+(++reqN), msg:{ name:'candle-generated', version:'1.0', params:{ routingFilters:{ active_id:Number(id), size:60 } } } }).catch(()=>{});
      nn++; await new Promise(r=>setTimeout(r,80));
    }
    if (BLITZ) { blitzPosSubbed=false; await requestBlitzInit(); await subscribeBlitzPositions(); }   // seed Blitz payouts + (re)subscribe position stream (USER_ID may not be known yet → balances handler retries)
    vlog(`[self-subscribe] candle${BLITZ?'':'+instruments'} subs sent for ${nn} assets${BLITZ?' (BLITZ: payouts via initialization-data)':' (price subs fire on instruments responses)'}`);
  }
  // Blitz payout feed: get-initialization-data → msg.blitz.actives → st[id].payout (handled in the WS receive dispatch).
  async function requestBlitzInit() {
    if (!BLITZ || stopped) return;
    await page.evaluate(o=>{ const s=window.__iqsock; if(s&&s.readyState===1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:'binit'+(++reqN), msg:{ name:'get-initialization-data', version:'3.0', body:{} } }).catch(()=>{});
  }
  // Blitz position stream: the bot's own subscription so the opened/win/loose position-changed events flow regardless of
  // UI state (the UI subscribes per-instrument_type and its blitz-option sub lapses when idle → settlement was never linked).
  async function subscribeBlitzPositions() {
    if (!BLITZ || stopped || !USER_ID) return;
    const sub = { name:'subscribeMessage', request_id:'bps'+(++reqN), msg:{ name:'portfolio.position-changed', version:'3.0', params:{ routingFilters:{ user_id:Number(USER_ID), user_balance_id:BALANCE_ID, instrument_type:'blitz-option' } } } };
    const ok = await page.evaluate(o=>{ const s=window.__iqsock; if(s&&s.readyState===1){ s.send(JSON.stringify(o)); return true; } return false; }, sub).catch(()=>false);
    if (ok) { blitzPosSubbed=true; vlog(`[blitz-pos-sub] subscribed portfolio.position-changed blitz-option (user ${USER_ID})`); }
  }
  if (BLITZ) setInterval(() => { requestBlitzInit(); subscribeBlitzPositions(); }, 30000);   // refresh payouts + re-assert position sub every 30s (drift, reloads, newly-open assets)
  if (SELF_SUBSCRIBE) await selfSubscribe();
  // Digital-option instruments ROLL every ~60s → a price subscription bound to one instrument_index dies on the roll.
  // Re-fetch get-instruments every 25s (reset instrIndex → the 'instruments' handler re-subscribes the fresh index) so ALL
  // roster assets keep a live price stream for placement — not just the few with an open UI panel (user 2026-06-26 feed-health fix:
  // 70s probe showed only the 6 panel-backed assets streamed price; the 12 panel-less ones went stale after the first roll).
  async function refreshInstrumentSubs() {
    if (!SELF_SUBSCRIBE || stopped) return;
    for (const id of Object.keys(st)) st[id].instrIndex = null;
    for (const id of Object.keys(ASSETS)) {
      if (BLOCKLIST.has(Number(id))) continue;
      await page.evaluate(o=>{ const s=window.__iqsock; if(s&&s.readyState===1) s.send(JSON.stringify(o)); }, { name:'sendMessage', request_id:'ssi'+(++reqN), msg:{ name:'digital-option-instruments.get-instruments', version:'1.0', body:{ asset_id:Number(id) } } }).catch(()=>{});
      await new Promise(r=>setTimeout(r,40));
    }
  }
  if (SELF_SUBSCRIBE && !BLITZ) setInterval(refreshInstrumentSubs, 15000);  // 15s: re-pick the next-tradeable 1-min instrument (digital only — Blitz has no instrument_index)
  await seedAssets(Object.keys(ASSETS));
  // Cold-start auto-retry: if any charted asset has <60 closes after 4s, re-send the seed (up to 3 attempts)
  for (let attempt = 1; attempt <= 3; attempt++) {
    await new Promise(r=>setTimeout(r,4000));
    const charted = Object.keys(st).filter(id => st[id].cur != null);  // only those with a live forming candle = chart open
    const underseeded = charted.filter(id => st[id].closesByFrom.size < 60);
    if (underseeded.length === 0) break;
    vlog(`[seed-retry] attempt ${attempt}: re-seeding ${underseeded.length} asset(s) under 60 closes (${underseeded.map(id=>ASSETS[id]+'='+st[id].closesByFrom.size).join(',')})`);
    await seedAssets(underseeded);
  }
  // Periodic seed for any asset that auto-registered later (e.g., user opens a new chart mid-session)
  setInterval(async () => {
    const needs = Object.keys(st).filter(id => st[id].needsSeed);
    if (needs.length) { vlog(`[auto-seed] ${needs.length} newly-registered asset(s): ${needs.map(id=>ASSETS[id]).join(',')}`); await seedAssets(needs); }
  }, 15000);
  setInterval(()=>{ if (pending && serverMs && serverMs-pending.sentMs>75000){ vlog('PLACE timeout 75s; clearing pending (past option life — no re-fire during a live trade)'); pending=null; } }, 2000);
  setInterval(()=>{ if (!stopped) { const mst = (FCB_ML || RF_ML) ? mlScorer.stats() : null; vlog(`[hb] wins=${wins} lossStreak=${lossStreak} bal~$${(balance||0).toFixed(2)} stake=$${stake?stake.toFixed(2):'?'} pos=${position?ASSETS[position.asset]+' '+position.dir:(pending?'placing':'flat')} · flow: ${_evalCount} evals ${_sigCount} sigs ${_skipCount} skips /5min${mst?` · ml: ${_mlScored} scored ${_mlSkips} skip ${_mlLabeled} lbl${_mlLabeled?` (${(100*_mlLabWins/_mlLabeled).toFixed(0)}%W)`:''} thr ${mst.thr!=null?mst.thr.toFixed(3):'-'} cold[${mst.coldAssets.map(a=>ASSETS[a]||a).join(',')||'-'}] flip ${mst.flip.armed?'ARMED':'off'}(${mst.flip.n?`${(100*mst.flip.wr).toFixed(0)}%/${mst.flip.n}`:'0'})${STREAM_GUARD&&_streamRing.length?` stream ${(100*_streamRing.slice(-STREAM_GUARD_N).reduce((a,b)=>a+b.w,0)/Math.min(_streamRing.length,STREAM_GUARD_N)).toFixed(0)}%${_streamSuspended?' SUSPENDED':''}${_streamFade?' FADING':''}`:''}`:''}`); _evalCount=0; _sigCount=0; _skipCount=0; _mlScored=0; _mlSkips=0; _mlLabeled=0; _mlLabWins=0; } }, 300000);
  // ML self-label sweeper: once a scored signal's NEXT candle has closed (t+120s + margin), label win/loss from the
  // feed history and feed the online learner — every signal teaches, taken or skipped. Gaps/ties drop (matches backtest).
  if (FCB_ML) setInterval(() => {
    if (!_mlQueue.length || !serverMs || !mlScorer.active()) return;
    const nowS = serverMs / 1000;
    for (let i = _mlQueue.length - 1; i >= 0; i--) {
      const q = _mlQueue[i];
      if (nowS < q.t + 125) continue;
      if (nowS > q.t + 600) { _mlQueue.splice(i, 1); continue; }          // feed never delivered → drop
      const ps = st[q.id], Cb = ps && ps.closesByFrom;
      const c0 = Cb ? Cb.get(q.t) : null, c1 = Cb ? Cb.get(q.t + 60) : null;
      if (c0 == null || c1 == null) continue;                              // candles not in history yet — retry next sweep
      _mlQueue.splice(i, 1);
      if (c1 === c0) continue;                                             // tie → no label
      const win = q.dir === 'HIGHER' ? (c1 > c0 ? 1 : 0) : (c1 < c0 ? 1 : 0);
      mlScorer.observe(q.id, q.feats, win, q.p);
      _mlLabeled++; _mlLabWins += win;
    }
  }, 5000);
  // RF-ML self-label sweeper: the label is the ENTRY candle's own colour vs the rule dir (entry ≈ candle open,
  // settle 60s ≈ candle close — the exact mechanics the seed model was trained on). Ready once the candle at q.t
  // has closed and been committed to the history maps. Ties drop (blitz refunds equals), stale entries drop.
  if (RF_ML) setInterval(() => {
    if (!_rfMlQueue.length || !serverMs || !mlScorer.active()) return;
    const nowS = serverMs / 1000;
    for (let i = _rfMlQueue.length - 1; i >= 0; i--) {
      const q = _rfMlQueue[i];
      if (nowS < q.t + 70) continue;                                       // entry candle not closed yet
      if (nowS > q.t + 600) { _rfMlQueue.splice(i, 1); continue; }         // feed never delivered → drop
      const ps = st[q.id];
      const o = ps && ps.opensByFrom.get(q.t), c = ps && ps.closesByFrom.get(q.t);
      if (o == null || c == null) continue;                                // not committed yet — retry next sweep
      _rfMlQueue.splice(i, 1);
      if (c === o) continue;                                               // doji/tie → no label
      const win = q.dir === 'HIGHER' ? (c > o ? 1 : 0) : (c < o ? 1 : 0);
      mlScorer.observe(q.id, q.feats, win, q.p);
      _mlLabeled++; _mlLabWins += win;
      if (STREAM_GUARD) { _streamRing.push({ t: nowS, w: win }); if (_streamRing.length > STREAM_GUARD_N + 10) _streamRing.shift();
        try { fs.writeFileSync(STREAM_RING_FILE, JSON.stringify(_streamRing)); } catch (_) {} }
    }
  }, 5000);
  // TRADEROOM REFRESH — now trade-count based (every REFRESH_AFTER_TRADES completed trades, 2026-06-08 per user; replaced the 9-min timer).
  // Called from the result handler when flat. Skips if mid-trade (shouldn't happen — position is null at call site).
  function refreshTraderoom() {
    if (stopped) return;
    if (position || pending) { vlog('[refresh-skip] mid-trade — deferring trade-count reload'); return; }
    vlog(`[refresh] reloading traderoom page (every ${REFRESH_AFTER_TRADES} trades)`);
    page.reload({ waitUntil: 'domcontentloaded', timeout: 30000 })
      .then(async () => { try { await installHook(); if (SELF_SUBSCRIBE) { Object.keys(st).forEach(id=>{ st[id].instrIndex=null; }); await selfSubscribe(); } vlog('[refresh] reloaded + hook re-installed'+(SELF_SUBSCRIBE?' + self-subs re-sent':'')); } catch (e) { vlog('[refresh-hook-err] '+e.message); } })
      .catch(e => vlog('[refresh-err] ' + e.message));
  }
  // NO-TRADE PAGE REFRESH (2026-06-09 per user): if 0 trades placed within NO_TRADE_REFRESH_MS of startup, reload the page ONCE.
  // Rules out a stale-page glitch (silently dropped trades) earlier than the 30-min no-trade strike. Fires once; resets when a trade is placed.
  setInterval(() => {
    if (stopped || noTradeRefreshed) return;
    if (firstTradeMs != null) return;                       // a trade was placed — rule no longer applies
    if (Date.now() - botStartMs < NO_TRADE_REFRESH_MS) return;
    if (position || pending) return;                         // flat only
    noTradeRefreshed = true;
    vlog(`🔄 NO-TRADE REFRESH — 0 trades in ${(NO_TRADE_REFRESH_MS/60000)}min, reloading page (rule out stale feed)`);  // log-only 2026-07-04 (plumbing, was TG push)
    refreshTraderoom();
  }, 30000);
  // PER-ASSET SNAPSHOT for dashboard: every 5s dump close/MAs/colors/stack per asset to JSON.
  setInterval(() => {
    if (stopped) return;
    try {
      const snap = { ts: new Date().toISOString(), assets: {} };
      for (const id of Object.keys(st)) {
        const s = st[id];
        const arr = closesArr(s);
        if (arr.length < 60 || !s.cur) continue;
        const pr = [...arr, s.cur.close];
        const m9 = sma(pr, 9), m10 = sma(pr, 10), m20 = sma(pr, 20), m60 = sma(pr, 60);
        const c = s.cur.close, o = s.cur.open;
        // last closed candle color
        let prevFrom = null;
        for (const f of s.closesByFrom.keys()) { if (f < s.cur.from && (prevFrom === null || f > prevFrom)) prevFrom = f; }
        const prevO = prevFrom != null ? s.opensByFrom.get(prevFrom) : null;
        const prevC = prevFrom != null ? s.closesByFrom.get(prevFrom) : null;
        const prevColor = (prevO != null && prevC != null) ? (prevC > prevO ? 'GREEN' : prevC < prevO ? 'RED' : 'DOJI') : null;
        const sigColor = c > o ? 'GREEN' : c < o ? 'RED' : 'DOJI';
        const stackUp = m10 > m20 && m20 > m60;
        const stackDown = m10 < m20 && m20 < m60;
        snap.assets[ASSETS[id]] = {
          close: c, open: o, m9, m10, m20, m60,
          sigColor, prevColor,
          stackUp, stackDown,
          stackLabel: stackUp ? 'UP' : stackDown ? 'DOWN' : 'MIXED',
          payout: s.payout,
        };
      }
      fs.writeFileSync(ASSET_SNAPSHOT_FILE, JSON.stringify(snap));
    } catch (e) { /* silent */ }
  }, 10000);
  // PERIODIC RESUB CYCLE: pre-emptively un/re-sub all active assets every RESUB_CYCLE_MS to prevent feed throttle.
  // Replaces tools/keepalive.js (mouse-click) as the primary anti-throttle path — pure WS, no DOM coords, can't mis-click.
  // Default 60000 ms (60s). Set RESUB_CYCLE_MS=0 to disable. Honors RESUB_ON_RESOLVE=0 (same kill switch).
  if (Number(process.env.RESUB_CYCLE_MS || 60000) > 0) {
    const CYCLE_MS = Number(process.env.RESUB_CYCLE_MS || 60000);
    setInterval(async () => {
      if (stopped || process.env.RESUB_ON_RESOLVE === '0') return;
      const ids = Object.keys(st).filter(id => !sessionDisabled.has(id) && st[id].price && st[id].price.instrument_index != null);
      if (!ids.length) return;
      vlog(`[resub-cycle] starting ${ids.length} assets (${CYCLE_MS/1000}s cadence)`);
      for (const id of ids) {
        await resubscribeAsset(id);
        await new Promise(r => setTimeout(r, 50)); // stagger to avoid burst
      }
    }, CYCLE_MS);
  }
  // IDLE PAGE REFRESH (user 2026-06-23): reload the traderoom only after REFRESH_IDLE_MS of FLAT idle since the last resolve —
  // never immediately after a trade (a fresh next-candle entry may still be coming). Any new trade resets lastResolveMs.
  if (REFRESH_IDLE_MS > 0) {
    setInterval(() => {
      if (stopped || position || pending) return;       // not flat → not idle (also blocks mid-trade reload)
      if (!lastResolveMs) return;                         // no trade resolved yet → nothing to refresh from
      if (Date.now() - lastResolveMs < REFRESH_IDLE_MS) return;
      const tcBusy = STRATEGY==='trend-catcher' && (tcPressWins>0 && tcPressWins<TC_WIN_CAP);
      if (tcBusy) return;
      lastResolveMs = Date.now();                         // re-arm so it doesn't loop-reload every tick while still idle
      vlog(`[idle-refresh] no new entry for ${(REFRESH_IDLE_MS/60000)}min — reloading page (local only, not pushed to TG per user 2026-06-23)`);
      refreshTraderoom();
    }, 15000);
  }
  setTimeout(()=>{ vlog('SEED '+Object.keys(ASSETS).map(id=>ASSETS[id]+'='+st[id].closesByFrom.size).join(' ')+` balance=${balanceSeen?('$'+balance):'?'}`); }, 20000);
})().catch(e => { console.error('ERROR:', e.message); process.exit(1); });
