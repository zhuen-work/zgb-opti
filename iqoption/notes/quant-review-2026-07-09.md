# Quant Review — full trade history & the strategy that follows — 2026-07-09

Created by Zee

## The evidence (1,550 decided trades, Jun 15 → Jul 9)

| Fact | Number |
|---|---|
| Lifetime win rate | **50.26%** (needs 53.5% @87% payout to break even) |
| Lifetime net P&L | **−$807.26** |
| Loss-streak structure | **Perfectly iid** — observed/expected ratio ≈ 1.0 at every length (1→9); P(L\|L)=48.96% vs P(L)=49.74% |
| Green days | 15 days, average **+$91** |
| Red days | 9 days, average **−$240** (−$821, −$398, −$374, −$369…) |
| Where the money dies | $12–30 stake band (deep recovery rungs): **−$395**; $30+ all-ins: −$184 |

Interpretation, without euphemism:
1. **There is no signal edge.** ~50 configurations tested across tournaments, holdouts, personalities, hours,
   MA/PSAR, breadth. Trades are fair coin flips minus the payout spread ⇒ **per-trade EV ≈ −3.5% of stake.**
2. **Streaks are memoryless.** The 9-streak was expected once in this sample size (expected 0.7, observed 1).
   There is no streak pattern to fix — only exposure to manage.
3. **The martingale converts −EV into "frequent small green days + rare huge red days."** The lifetime −$807 IS
   the house edge realized. The red-day tail is the entire problem.
4. The ML/gate stack is worth its ~+1pp and the survival layers work (tonight the DD-stop froze the account at
   $53.35 instead of coin-flipping it) — but no gate can flip the sign of the EV.

## The strategy: "ONE-TARGET DISCIPLINE" (best possible shape for a −EV game)

Since per-trade EV is fixed and negative, the ONLY controllable things are staked volume, distribution shape,
and stopping rules. This strategy optimizes P(green day) while hard-capping red days:

1. **One target per day: +8–10% of the day's starting balance. Teardown on hit. NEVER raise the target intraday.**
   Both recent days died from target-raising: Jul 8 hit $100 → hit $116 → raised to $136 → gave back to $53.
   Stopped at the FIRST target, both days end green. This is the single highest-impact rule.
2. **kill@5 restored** (stop passing `-NoKill`): sim shows P(hit target) barely changes (60.5% vs 61.6%) while the
   wipe branch disappears. The stake-band table is the empirical receipt: deep rungs are where the −$807 lives.
3. **Day loss-stop −20%** (`DAY_DD_STOP_PCT` 25→20): ~one killed ladder = day over. Kills the reset-and-re-enter
   spiral (Jul 8's 9-streak was 3 ladders chained by manual resets).
4. **Keep the whole validated gate stack**: payout-ranked ≥87/89, ML rung-keeps [.5/.25/.12/.06] + adaptive
   tightener, stream guard (fast/soft/slow), 2-min post-loss spacing, ls-pause@3. Each independently tested.
5. **Expected shape** (sim + live): ~75–80% of days end +8–10%; ~20–25% end −20% (hard-capped). Slight negative
   drift remains — that is the price of the game; it cannot be engineered away, only bounded.

## Honest bottom line

The only positive-EV move is not to play: the broker's 10–13% spread cannot be out-signaled with 1-minute
binaries on synthetic feeds. If playing anyway, the strategy above is the optimal shape: bounded downside,
frequent bankable green days, zero unbounded branches. Discipline (rule 1) matters more than any indicator
ever tested.

Created by Zee
