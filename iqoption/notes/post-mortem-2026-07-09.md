# Post-Mortem — 2026-07-09 (account wipe + regime-invert forward-test)

Created by Zee

## What happened

Two live-money losses and one paper forward-test, all on RF Blitz / L5:

1. **Live account: $54.92 → $70.21 peak → $0.01 (WIPED).** Ran up +$15 over two loss-recoveries, then a 5-loss streak. The fatal detail: I `-Resume`d **mid-ladder at rung 3 ($17.80)** after a Chrome-death restart. From rung 3, only **two** more losses ($17.80 + $38.48) hit streak 5 → account zeroed. On L5 **no-kill** full-ladder, a completed 5-loss streak = total loss by design.
2. **Paper v2: $100 → $59.90 (−40%), KILL@4.** Died on a 4-loss streak while the stream still read 57% "healthy." kill@4 stopped it before the all-in.
3. **Regime-invert feature: 0 faded trades placed** across both paper runs despite being ON.

## Root cause — it's the EV, not the decisions

Monte Carlo, 20k runs each, $100→$200, follow WR 51.5% (best case), payout 87%:

| Config | P(reach $200) | P(WIPE→$0) | median trades |
|---|---|---|---|
| L5 **no-kill** | **41.9%** | 58.1% | 41 |
| L5 kill@4 | 31.2% | 68.8% | 511 |
| L5 kill@3 | 21.5% | 78.5% | 1209 |

**Per-trade EV = −3.69% of stake** (0.515 × 1.87 − 1). At the true ~50% follow rate it's −6.5%.

Two things fall out of this, both important:

- **No configuration is profitable.** Every path wipes more often than it reaches target. The martingale converts "many small wins" into "rare catastrophic loss"; negative EV guarantees ruin in the limit regardless of ladder depth or stopping rule.
- **The kill switch does NOT improve the odds — it makes them worse.** I said earlier "kill@4 saved the paper account." That's wrong at the level that matters. kill@4 stopped *that one session* at −40%, but statistically kill *raises* the lifetime wipe rate (68.8% vs 58.1%) because it abandons the ladder's recovery and forces far more trades (511 vs 41), and every extra trade bleeds the −3.69% edge. **Kill only changes the failure mode** — fast 100% wipe (no-kill) vs slow grind to broke (kill) — not whether you fail.

So the resume-at-rung-3 decision changed *which day* the account wiped, not *whether*. Even a flawless session had a ~58% chance of wiping before doubling. The wipe wasn't the anomaly; it was the base case.

## Regime-invert — dead on both backtest and forward-test

- **Backtest** (12,228 signals / 8 days): after the stream drops <40%, the next follow-signal still wins ~49–52% (= the 51.5% baseline). The dip doesn't persist, so fading chases variance. Invert policy lost to plain follow in 17/18 configs; IS +0.18pp → OOS −0.20pp.
- **Forward-test** (11 paper trades): triggered inversion once, reverted before any signal fired, **placed 0 faded trades**, and was *following* (57% stream) through the entire 4-loss kill streak.
- **Structural reason it can't work:** the guard reads a 30-label window. A 4–6 loss kill-streak is only 4–6 bad labels out of 30 — not enough to cross the 40% inversion trip. So it reacts far too slowly to catch the fast streaks that actually blow up the account, and per the backtest has no predictive value when it does react.

It's wired and ON (user's call), but it is inert against real risk.

## My errors

1. **Resumed mid-ladder at rung 3** into a regime that had just tripped the guard, one message after I'd described that exact exposure. Should have confirmed "resume ladder vs fresh base" given the whole $56 was at stake.
2. **Overstated the kill switch** as protective. It changes the failure mode; it does not reduce the probability of ruin (it raises it). Corrected above.
3. Didn't run this ruin math *before* today's live runs — it would have reframed every config discussion.

## The honest bottom line

There is no signal edge (48–51.5% follow, breakeven 53.48%), streaks are ~iid (1,550-trade quant review), and no ladder/kill/direction rule overcomes the −3.69%/trade house edge. Best single-shot $100→$200 is ~42% and every continuation trends to $0. This isn't a strategy to be tuned — it's a negative-EV game where the only winning move is position size = money you've decided to lose for entertainment, or not playing.

**What actually "helps":** nothing inside the game. The kill switch's only real value is capping a *single* session's damage so you choose when to stop — it buys control of the failure mode, not an edge.

Created by Zee
