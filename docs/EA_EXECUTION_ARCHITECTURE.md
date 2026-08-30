# EA_EXECUTION_ARCHITECTURE — ExecLab_v1 (Phase 1B)

Scope note: the only EA **used or created by the fresh-research project** is
`ea/ExecLab_v1.mq5` (compiled md5 `0985766ECDCDB081C1B1DB72E4283FBC`, source
in-repo). Legacy EAs (FB_v1, DT818_pro_v8, GoldBook_v1, …) are inventory
artifacts, not research instruments; auditing them is Phase 2 work (their live
deals are being reconstructed, not re-run). This document therefore maps
ExecLab_v1 — the instrument every parity claim rests on.

## 1. Control flow (ordered)

```
OnInit
  ├─ open ledger (Common\Files\exec_lab_ledger_mt5_<tag>.csv), write header
  ├─ parse scenario CSV (Common\Files) → arrays, state[i]=WAITING(0)
  └─ Led(INIT): account_margin_mode, terminal_build, full symbol economics,
     stops/freeze/filling constraints                                [1B §1,§12]

OnTick (single-threaded; per incoming tick)
  for each experiment i (fixed scenario order):
    1  WAITING  && TimeCurrent()≥trigger  → PlaceEntry(i)
    2  PENDING  && !OrderSelect(ticket)   → position search by magic
                                          → PENDING_FILLED (state=FILLED)
    3  FILLED:
       a  find position by magic (PositionGetTicket scan)     [state read
          fresh every tick — no cached position state]
       b  MFE/MAE update from close-side quote (long: bid)
       c  break-even: once, profit ≥ be_pts → MODIFY_REQUEST/RESULT
       d  trailing: candidate = quote ∓ trail; only if ≥10pt improvement
       e  TimeCurrent()≥close_time → timed market close (IOC, logged)
    4  PENDING && TimeCurrent()≥close_time → TRADE_ACTION_REMOVE
  [order within one tick: entry placement precedes management; experiment
   order is scenario order — deterministic]

OnTradeTransaction (async in live, synchronous-in-order in tester)
  DEAL_ADD only → HistoryDealSelect → Led(DEAL_IN/DEAL_OUT):
  deal reason (SL/TP/EXPERT), price, volume, profit, swap, commission,
  DEAL_TIME_MSC                                            [1B §5,§16]

OnDeinit → UNRESOLVED experiments logged, DEINIT row, ledger closed.
OnTimer / OnTrade: unused (no hidden control paths).
```

## 2. Price-side map (1B §4) — explicit, from source

| Trigger | Side used |
|---|---|
| market buy fill / buy pending reference | **ask** (`tk.ask`) |
| market sell fill / sell pending reference | **bid** (`tk.bid`) |
| buy_stop price | ref **ask** + offset (server triggers on ask) |
| sell_stop price | ref **bid** − offset (server triggers on bid) |
| buy_limit / sell_limit | ref ask − / bid + offset |
| long SL/TP levels | attached absolute; server-side (bid-triggered) |
| short SL/TP levels | attached absolute; server-side (ask-triggered) |
| MFE/MAE + trail + BE evaluation | close-side quote (long: bid, short: ask) |

SL/TP triggering itself is **broker/tester-side** (levels attached to the
order); the EA never simulates its own stops — a deliberate design so the lab
measures MT5's stop semantics, not the EA's.

## 3. Order-send mechanics (1B §5)

Raw `OrderSend(MqlTradeRequest)` — no CTrade wrapper. Every request logs:
action, type, price, sl, tp, volume, filling, stops/freeze/filling constraints
at that instant; every result logs: retcode (decoded), deal, order, fill
price, volume, broker comment. Market: `TRADE_ACTION_DEAL`, IOC, deviation
effectively unlimited (1,000,000) — the lab measures slippage rather than
rejecting on it. Pendings: `TRADE_ACTION_PENDING`, RETURN filling, GTC.
SL/TP attached to the entry request (never post-fill modification), base =
request quote (market) / pending price (spec 1.1).

## 4. Retry policy (1B §6) — no silent retries

Default: **no retry**; a failed request terminates the experiment with its
retcode on the ledger. Exactly three scripted, individually-logged retries
exist (each is itself a probe):
- `INVALID_VOLUME` → floor volume to `SYMBOL_VOLUME_STEP`, one retry (case 16)
- `INVALID_PRICE`/`INVALID_STOPS` on pending → round to tick_size, one retry (case 15)
- `INVALID_FILL` on pending → switch RETURN→IOC, one retry (filling-policy probe)
Duplicate-exposure risk: none — each retry replaces a request that returned a
failure retcode; a DONE/PLACED result is never re-sent.

## 5. State model (1B §9)

Per-experiment `int` state machine (0 WAITING → 1 PENDING → 2 FILLED → 3 DONE);
position existence re-derived from `PositionsTotal()` scan by magic on every
tick — the EA holds no cached belief about open positions. Pending-fill
detection = order ticket disappearing from live orders + position appearing
(both checked in the same tick pass). Restart/reconnect state: the scenario
array rebuilds from file on OnInit, but in-flight experiment state does NOT
survive a restart — acceptable for a tester-scoped probe, listed as a live-only
residual (final report, question F).

## 6. Netting/hedging (1B §10)

`ACCOUNT_MARGIN_MODE` logged at INIT (Vantage = 2, hedging; verified in ledger).
Simultaneous-order case (E10–E12) exercises coexisting same-symbol positions —
meaningless under netting, so the INIT line is the validity guard for the case.

## 7. Rounding & constraints (1B §11, §12)

Deliberate probes rather than defensive normalization: case 15 sends a
sub-tick price (x.xx7), case 16 an off-step volume (0.014) — the broker's
retcode IS the measurement, the scripted retry the recovery. Trailing
candidates are `NormalizeDouble`d; constraint fields (stops/freeze level,
filling mode) are logged on every REQUEST and MODIFY_REQUEST so any
INVALID_STOPS/FROZEN can be root-caused from the same row.

## 8. Executable parity (1B §13)

| Item | Value |
|---|---|
| Source | `ea/ExecLab_v1.mq5` @ this commit (untracked → to be committed with Phase 1) |
| .ex5 md5 | `0985766ECDCDB081C1B1DB72E4283FBC` |
| Scenario file sha-relevant | `output/fresh_research/execution_lab/scenarios.csv` (generated by `fresh_make_scenarios.py`) |
| Inputs | `.set` per run (`execlab_<tag>.set`), tag = window+model |
| Terminal build | logged in every run's INIT ledger row |
| No bool inputs | tester ExpertParameters bool-flip quirk designed out |

## 9. Timing instrumentation (1B §15)

Every ledger row carries `server_time` (s) + the current tick's `time_msc`;
DEAL rows carry `DEAL_TIME_MSC`. In the tester, request→fill latency is 0 by
construction — measured latencies are therefore **tester semantics, not live
latencies**; live signal→fill latency measurement requires a live/shadow run
(question F residual).
