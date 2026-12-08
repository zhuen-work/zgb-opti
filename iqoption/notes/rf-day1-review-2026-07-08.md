# Run-Follow Day-1 Review & Improvement Plan — 2026-07-08

Created by Zee

## The day in numbers

54 colour-flow trades, 04:29–09:15 UTC · **24W/30L raw = 44.4% ±13.3** · **net +$24.38** ($67.22 → $91.60, stopped flat)

The profit came from martingale recoveries landing in time + 5-win banking, NOT from the signal. Every deep rung that
had to win, won (or tied). That includes one genuine brush with death.

## What the trades showed (backtest/rf-today-analysis.js)

1. **Near-wipe at 08:49–08:57**: LUNA L → HYPE L $4.63 → OpenAI L $9.97 → Anthropic L $21.46 → **SpaceX-op TIE at the
   $46.02 rung-5 all-in (refunded — pure luck)** → LUNA W $46.02 (+$41.42). Five losses + a tie in 8 minutes. With
   no-kill, one different tick on the tie = account zero.
2. **HYPE 0/4** — it is the one anti-momentum asset in the roster (48.8% same-colour diagnostic, worst in both the
   tournament and today). A follow strategy should never trade it.
3. **rung-1 hole (2/13) and back-to-back weakness (41% at <90s gaps)** — CHECKED against the 7d cache
   (backtest/rf-conditional-check.js): post-loss <90s entries run **50.86% (n=4,587)** — identical to baseline.
   **Day-1 noise, not structure. No cooldown added.**
4. **Fresh vs extending runs**: cache says exact-3 runs win **51.50%** vs **50.68%** for extending re-fires (run>3).
   Live was neutral-to-contrary (LUNA win-press 8/11) but tiny n. Fresh-only is the better default.
5. **Payouts ran 89–90%** (SpaceX-op paid 90%) while the floor was 88% — floor can rise a notch. BE 52.91% @88 →
   **52.36% @89**.
6. **Chrome died mid-day** → outer loop spun on `ECONNREFUSED :9222` through its rest cycles until manually relaunched.
7. Mid-day roster re-rank worked (swapped in 90%-payers incl. SpaceX-op, BXY/CXY/AXY, RAYDIUM, PEN, MAG7).
8. TIE handling confirmed live: equal = full refund (pnl 0), ladder rung unchanged.

## Changes applied (all live in code/preset now)

| # | Change | Where | Evidence |
|---|--------|-------|----------|
| 1 | `RF_FRESH_ONLY=1` — enter only exact 3-runs | autotrader.js + RF preset | cache 51.50% fresh vs 50.68% extending |
| 2 | `RF_BLOCKLIST=HYPE-OTC` | autotrader.js + RF preset | 48.8% same-colour diagnostic; 0/4 live |
| 3 | `PAYOUT_MIN 0.88 → 0.89` | RF preset | 89–90% payers consistently available day 1 |
| 4 | `LS_PAUSE_AT=4` — 15-min cool-off at streak 4, ladder persists via RESUME | RF preset | near-wipe was 4 losses in 8 min; spaces the deep rungs through a hostile burst without locking in losses |
| 5 | CDP self-heal — `Ensure-Cdp` before every RESUME | run.ps1 outer loop | Chrome death stalled the loop for ~1.5h |

Explicitly NOT added: post-loss cooldown (disproved, see #3 above), per-asset follow/fade switching (holdout: asset
personalities don't persist week-to-week, r=0.119).

## Standing recommendation (user's call)

**kill@5** (`remove -NoKill`) — the sim says it costs almost nothing in P(hit target) (60.5% vs 61.6%) and today
demonstrated exactly the tail it protects: the account survived the rung-5 all-in on a coin-flip tie. LS_PAUSE_AT=4
softens streaks but does NOT cap the wipe — only the kill does.

## What to watch next session

- WR with fresh-only + 89% floor (expect fewer trades/day; quality over volume)
- Whether the streak-4 pause visibly breaks loss bursts or just delays them
- LUNA: 8/11 today — small n, but if its generator keeps trending, it stays the roster MVP; check per-asset after ~3 sessions

Created by Zee

---

## Evening addendum — full-day + ML-era review (2026-07-08 ~22:15 MYT, backtest/rf-fullday-analysis.js)

**Day final: $67.22 → $116.04 (+73%), both targets hit ($100, $116), full teardown done.**

| Era | Trades | WR | Net |
|-----|--------|-----|-----|
| PRE-ML (04:29–09:15 UTC, hand gates) | 56 | 47.3% (26W/29L/1T) | +$26.32 |
| ML-ERA (10:05→, keep+cold+fresh+block+pay≥89) | 27 | **70.4% (19W/8L)** | +$22.62 |

**ML gate live value**: the un-gated signal stream self-labeled **48.7%** (n=435) while taken trades ran **70.4%** —
the gate skipped 72% of signals (seed-miscalibrated threshold = accidentally strict) and picked winners. The pre-ML
rung-1 hole (2-11) VANISHED in the ML era (4-2) — the gate skips the weak immediate re-entries. OpenAI benched by the
cold gate right as it turned (5-8 pre → 0-1 after). All wins settled 89–90% payout.

**Evening tweaks applied (run.ps1 RF preset):**
1. `ML_KEEP 0.5 → 0.4` — the live threshold is normalizing down (0.524→0.483) as the buffer refreshes; keep 0.4
   preserves the strictness that just won (cache replay: keep0.4 = fewest deep streaks, WR intact).
2. `ROSTER_PAYFLOOR 0.87 → 0.89` — re-ranker was filling roster slots with 87%-payers the bot then skipped (dead
   slots: DOT all evening). Now every slot is tradeable.

**System check**: all 4 modules compile · ML weights stable after 450 live updates (max|w| 0.914, no explosion) ·
reversal shadow 45.7% = firmly dormant (follow is correct) · cold bench adaptively at 5 assets · state files
consistent · teardown left zero stray processes · resume-state/live-status agree at $116.04.

**Open items for next session**: watch effective skip-rate under keep 0.4 (expect ~60-70%); confirm the re-ranked
roster still fills ≥8 slots at ≥89% (re-ranker keeps old roster if not — safe); the ML-era 70.4% will regress —
judge the gate by label-vs-taken spread, not absolute WR.
