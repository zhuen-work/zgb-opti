# DATA_VALIDATION_REPORT — XAUUSD import for CFX-XAU-v1.0.0-screen

**Date**: 2026-08-16 (supersedes the 2026-08-16 DATA_INCOMPLETE revision after
the completing data pull). Authority: `docs/PRE_SCREEN_AUDIT.md` §8–9 + the
cfx_sim data contract. No strategy screen was run; no profitability computed;
no parameters optimized; no strategy rules changed; no gaps filled
synthetically. Importer/validator: `cfx_sim/scripts/import_house_data.py`;
machine-readable stats: `cfx_sim/data/validation_stats.json`.

## 1. Data provenance

House MT5 cache `output/sim_cache/` (Vantage sim account, login 18912087,
symbol `XAUUSD`), extended 2026-08-16 by two pulls executed for this import via
the house `init_account("sim")` pattern (`zgb_sim.mt5_accounts` +
`tick_loader` cache paths; MT5 terminal killed and verified dead afterwards):
- **M1 bars 2026-01-01 → 2026-08-16** (merge-only-grows into
  `bars_XAUUSD_M1.parquet`) — closes the January warm-up gap;
- **ticks 2026-06 (re-pull), 2026-07, 2026-08** (weekly-chunked
  `copy_ticks_range`, newest-first, merged never-shrink).

Contract exports for the screen live in `cfx_sim/data/` and the frozen screen
configs (`configs/trc_v1.json`, `configs/sol_v1.json`) now point at them.

## 2. File fingerprints (SHA-256, first 16 hex; full digests in stats JSON)

| File | Bytes/rows | SHA-256 |
|---|---|---|
| ticks_XAUUSD_202602.parquet | 124,403,368 | add4608ac9f1e3f3 |
| ticks_XAUUSD_202603.parquet | 143,909,957 | 8cf92b204ad2622f |
| ticks_XAUUSD_202604.parquet | 113,030,814 | 8d3046e6f54d76b2 |
| ticks_XAUUSD_202605.parquet | 106,339,910 | 3076faee6a3caf02 |
| ticks_XAUUSD_202606.parquet | 122,109,531 | cb625be539a57dab |
| ticks_XAUUSD_202607.parquet | 122,442,420 | d2d0bdeb9734e62e |
| ticks_XAUUSD_202608.parquet | 50,061,330 | a5bb7b9ca5d6a021 |
| bars_XAUUSD_M1.parquet | 5,177,957 | 35fb9cd01e4106e6 |
| meta_XAUUSD.json | 173 | adc3402d315d6d2d |
| **export** data/xauusd_m1_house.csv | 219,527 rows | c05a6d0a9324fec9 |
| **export** data/xauusd_ticks_screen.csv | 43,678,176 rows | 6614142037b6368b |

## 3. Symbol metadata

digits **2**, point **0.01**, tick_size **0.01**, tick_value **1.0**,
stops_level **0** (freeze 0), volume min/step/max **0.01 / 0.01 / 100** —
match the frozen configs; `SymbolMeta` validation passes. Contract size 100 oz
(config; standard XAUUSD). Commission input `0.0` roundtrip (spread-only
account; the 30 pt screen override exceeds the observed 21–25 pt median).
Swap: not modeled (documented limitation).

## 4. Timezone and DST findings

- Cache timestamps are tz-tagged "UTC" but are **broker server time**: every
  month shows Monday first bar 01:00 and (normal) Friday last bar 23:56 —
  the gold session (Sun 17:00 NY open / Fri ~17:00 NY close) in a server clock
  tracking NY DST. True-UTC values would put Friday trade after the NY close.
- **DST**: session boundaries constant in server time across the March US/EU
  transitions → the frozen server-time killzones (OD-6) stay aligned with
  London/NY sessions all year. Spec F6 drift check remains as a live safeguard.
- **Holiday early closes** (new months): Fri 2026-06-19 (Juneteenth) and
  Fri 2026-07-03 (pre-Independence-Day) end at 19:59 server — legitimate
  short sessions, retained as-is.
- Import convention: naive timestamps + `source_timezone: "server"`;
  `validate_bars`/`validate_ticks` localize to SRV+3; **CLI `validate-data`
  passed on the wired config** (219,527 bars; 43,678,176 ticks; fixed-offset
  zone ⇒ no ambiguous/nonexistent timestamps possible).

## 5. Coverage statistics

**By year**: 2026 only (owner scope). M1 **2026-01-02 → 2026-08-14** (160
trading days; Aug 15–16 = weekend, so this is complete to date); ticks
**2026-02-02 → 2026-08-14** (95.8M rows).

**By month / session (M1 minutes present vs expected; server-time windows)**

| Month | Days | Bars | Asia 01–08 | London KZ 10–13 | NY KZ 15:30–19 |
|---|---|---|---|---|---|
| 2026-01 | 21 | 28,785 | 100.0% | 100.0% | 100.0% |
| 2026-02 | 20 | 27,408 | 100.0% | 100.0% | 100.0% |
| 2026-03 | 22 | 30,312 | 100.0% | 100.0% | 100.0% |
| 2026-04 | 21 | 28,932 | 100.0% (8817/8820) | 100.0% | 100.0% |
| 2026-05 | 21 | 28,785 | 100.0% | 100.0% | 100.0% |
| 2026-06 | 22 | 30,075 | 100.0% | 100.0% | 100.0% |
| 2026-07 | 23 | 31,452 | 100.0% | 100.0% | 100.0% |
| 2026-08 | 10 | 13,778 | 100.0% | 100.0% | 100.0% |

**Tick vs M1 availability (trading days)**

| Month | M1 days | Tick days | M1-only | Tick-only |
|---|---|---|---|---|
| 2026-01 | 21 | 0 | 21 (warm-up: bars-only by design) | 0 |
| 2026-02 | 20 | 20 | 0 | 0 |
| 2026-03 | 22 | 22 | 0 | 0 |
| 2026-04 | 21 | 21 | 0 | 0 |
| 2026-05 | 21 | 21 | 0 | 0 |
| 2026-06 | 22 | 22 | 0 | 0 |
| 2026-07 | 23 | 23 | 0 | 0 |
| 2026-08 | 10 | 10 | 0 | 0 |

Bid/ask execution availability: every tick row carries bid **and** ask →
tick-mode execution fully supported on all covered days. Tick-volume: absent
(optional column; the volume filter is frozen OFF in v1).

## 6. Gap and duplicate statistics

- M1: **0** duplicate timestamps, **0** ordering violations, **0** weekend
  bars, **0** missing minutes inside any traded span, **0** non-positive
  prices, **0** OHLC violations across 219,527 bars. Missing weekdays inside
  range: **2026-04-03 only = Good Friday** (holiday, documented).
- Ticks: **0** duplicate rows, all 7 files sorted, **0** weekend ticks, **0**
  non-positive prices across 95.8M rows. Max intraday tick gap 25–62 s in six
  months; **298.9 s in April** (one brief feed thinning; §8, §11).
- Abnormal intraday jumps (>$5 close→open, same day): **5** in 160 days,
  largest **$25.47 at 2026-05-27 01:01** (Asia-open thin liquidity); all
  genuine prints, retained.
- Broker session pattern: uniform daily 23:57→01:00 maintenance window; the
  two holiday early closes noted in §4.

## 7. Spread distribution (ask − bid)

| Month | median | p90 | p99 | max | crossed/zero |
|---|---|---|---|---|---|
| 2026-02 | $0.21 (21 pt) | $0.25 | $0.31 | $0.32 | 0 |
| 2026-03 | $0.24 | $0.28 | $0.30 | $0.32 | 0 |
| 2026-04 | $0.25 | $0.27 | $0.29 | $0.31 | 0 |
| 2026-05 | $0.24 | $0.24 | $0.29 | $0.31 | 0 |
| 2026-06 | $0.24 | $0.24 | $0.30 | $0.31 | 0 |
| 2026-07 | $0.24 | $0.24 | $0.30 | $0.31 | 0 |
| 2026-08 | $0.22 | $0.22 | $0.28 | **$0.50** | 0 |

Consistent with live observation (21–22 pt) and under the 30 pt screen
override. One 50 pt print in August exceeds the 45 pt `Inp_MaxSpread_Points`
entry guard — the guard would simply block an entry on that tick (by design).

## 8. Tick-to-M1 reconciliation (bid-OHLC rebuild vs cached M1)

| Month | Minutes compared | Max abs diff | >1 pt | >50 pt | M1 minutes absent from ticks |
|---|---|---|---|---|---|
| 2026-02 | 27,408 | **$0.00** | 0 | 0 | 0 |
| 2026-03 | 30,312 | **$0.00** | 0 | 0 | 0 |
| 2026-04 | 28,928 | $2.02 | 2 | 2 | 4 |
| 2026-05 | 28,785 | **$0.00** | 0 | 0 | 0 |
| 2026-06 | 30,075 | **$0.00** | 0 | 0 | 0 |
| 2026-07 | 31,452 | **$0.00** | 0 | 0 | 0 |
| 2026-08 | 13,778 | **$0.00** | 0 | 0 | 0 |

Byte-exact in 6 of 7 months (162k minutes). April: 6 affected minutes
coinciding with the 298 s tick gap — broker M1 bridges a short tick outage;
negligible for bar logic, sparse-but-real ticks for fills in that window.

## 9. Rejected records

**None.** Nothing met a rejection criterion across 95.8M ticks + 219,527 bars
(no duplicates, crossed/zero spreads, weekend records, OHLC violations,
non-positive prices, or ambiguous timestamps). The validator rejects rather
than repairs; there was nothing to reject.

## 10. Required-period compliance (PRE_SCREEN_AUDIT §8)

| Requirement | Required | Available | Status |
|---|---|---|---|
| Warm-up M1 | 2026-01-02 → 02-13 (31 trading days, ≥30) | **31/31** | **PASS** |
| Dev/screen M1 | 2026-02-14 → 04-25 | complete (04-03 = Good Friday) | PASS |
| Dev/screen ticks | 2026-02-14 → 04-26 | complete | PASS |
| Hold-out / WFO tail | 2026-04-28 → latest | through 2026-08-14 (~78 trading days) | PASS |
| Timezone | server or declared IANA | server (verified empirically) | PASS |
| Symbol metadata | match frozen configs | match | PASS |
| Contract validation | `validate-data` on wired configs | bars + ticks OK | PASS |

## 11. Warnings

1. April tick-feed thinning: one ~5-minute sparse-tick window (6 minutes
   affected; M1 unaffected).
2. Screen tick CSV spans 2026-02-02 → 04-24 (dev window). The **WFO run will
   need a full-span tick CSV** materialized from the (already pulled) parquets
   at that point — deliberate deferral of a ~5 GB file until WFO is unlocked.
3. M1 carries no tick-volume column (optional; volume filter frozen OFF).
4. Cache parquet timestamps are mislabeled "UTC" (actual: server time); the
   importer normalizes. Anyone reading parquets directly should know.
5. Holiday sessions: 2026-04-03 closed; 2026-06-19 and 2026-07-03 early close
   19:59; retained as genuine short sessions.
6. One 50 pt spread print (2026-08) exceeds the 45 pt entry guard — entries on
   such ticks are blocked by `RC_SPREAD_BLOCK` (by design, not a data defect).

## 12. Verdict

## **DATA_READY_FOR_PREREG_SCREEN**

All required fields and periods are present and contract-valid: warm-up 31/31,
dev window complete for bars and ticks (Good Friday documented), hold-out tail
through 2026-08-14, timezone semantics verified, symbol metadata matched,
zero rejected records, tick↔M1 reconciliation exact outside one documented
6-minute April window. Data is complete to date (Aug 15–16 = weekend).

Pre-registered screen command (run from `cfx_sim/`):

```
python -m cfx_sim.cli prereg-screen --trc-config configs/trc_v1.json --sol-config configs/sol_v1.json --out output/cfx_runs
```
