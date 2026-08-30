# FRESH_RESEARCH_INVENTORY — clean-room evidence census (2026-08-30)

Scope: everything in `c:\Users\Zhu-En\zgb-opti` (+ `D:\` staging mirrors) relating
to XAUUSD / MT5 / backtesting / live trading. Compiled read-only; nothing was
modified, repaired, or re-run. Unrelated project trees `iqoption/` and `haoming/`
are excluded from scope.

**Classification legend**
`RAW` original market/broker evidence · `DERIVED` transformed data ·
`CODE` executable research/EA source · `CONFIG` parameters/settings ·
`RESULT` experiment output · `LIVE_EVIDENCE` real-account artifacts ·
`LEGACY_CONCLUSION` prior belief — **never input truth** · `UNKNOWN` unverified.

---

## 1. Raw market data

### 1.1 Tick data (parquet, `output/sim_cache/`) — RAW (with caveat, §1.4)

| File | Rows | Range (as stored) | Note |
|---|---:|---|---|
| ticks_XAUUSD_202602 | 14,998,804 | 02-02 01:00 → 02-27 23:56 | sha256 in validation_stats.json |
| ticks_XAUUSD_202603 | 17,372,402 | 03-02 01:00 → 03-31 23:57 | sha256 recorded |
| ticks_XAUUSD_202604 | 13,911,513 | 04-01 01:00 → 04-30 23:57 | sha256 recorded |
| ticks_XAUUSD_202605 | 13,062,646 | 05-01 01:00 → 05-29 23:56 | sha256 recorded |
| ticks_XAUUSD_202606 | 15,001,508 | 06-01 01:00 → 06-30 23:57 | sha256 recorded |
| ticks_XAUUSD_202607 | 15,277,128 | 07-01 01:00 → 07-31 23:56 | sha256 recorded |
| ticks_XAUUSD_202608 | 6,214,045 | 08-03 01:00 → 08-14 23:56 | partial month; sha256 recorded |
| ticks_XAUUSD.sc_202605 | 5,187,343 | 05-01 → 05-15 08:53 | **only** live-symbol tick set; partial |
| ticks_NAS100.r_2026{02..06} | ~23M total | 02-02 → 06-05 | out of XAUUSD scope, catalogued |

**Total XAUUSD ticks: ~95.8M, 2026-02-02 → 2026-08-14 (~6.5 months). No
pre-2026 tick data exists anywhere in the workspace.** Columns: `ts, bid, ask`
(millisecond precision via MT5 `time_msc`; volume/flags/last discarded at pull).

Source: MT5 Python API `copy_ticks_range(COPY_TICKS_ALL)` against **sim account
18912087** (VantageInternational-Live 3, symbol `XAUUSD`). The **live** account
trades `XAUUSD.sc` on login 21478621 — cross-symbol feed identity is UNVERIFIED
(one overlapping half-month exists to test it).

### 1.2 Bar data (parquet, `output/sim_cache/`) — RAW (same caveat)

| Series | Rows | Coverage |
|---|---:|---|
| XAUUSD M1 | 219,527 | 2026-01-02 → 2026-08-14 |
| XAUUSD M5 | 15,978 | 2026-03-17 → 2026-06-05 |
| XAUUSD M15 | 81,079 | **2022-12-30** → 2026-06-05 |
| XAUUSD H1 | 849 | 2026-04-16 → 2026-06-05 |
| XAUUSD H4 | 12,763 | **2018-01-02** → 2026-06-05 |
| XAUUSD D1 | 4,606 | **2008-12-30** → 2026-06-05 |
| XAUUSD W1 | 909 | **2009-01-04** → 2026-05-31 |
| ~60 other symbols (D1/W1 mostly) | — | multi-asset scan leftovers, Jun 07 |

Pre-2026 history exists **only as bars** (M15 from Dec-2022, H4 from 2018,
D1/W1 from 2009). Bar `ts` = MT5 `copy_rates_range` epoch labeled UTC.

### 1.3 CFX frozen exports (`cfx_sim/data/`) — DERIVED (from 1.1/1.2, hashed)

- `xauusd_ticks_screen.csv` — 1.78 GB, 2026-02-02 → 04-24, sha256 `66141420…` (freeze-recorded)
- `xauusd_m1_house.csv` — 219,527 rows, 2026-01-02 → 08-14, sha256 `c05a6d0a…`
- `validation_stats.json` — per-file sha256 fingerprints of all 7 XAUUSD tick
  parquets + M1 bars + symbol meta. **This is the only pre-existing cryptographic
  fingerprint set; adopt and extend it.**

### 1.4 ⚠ Data caveats observed (facts, not conclusions)

1. **Timestamp basis.** `_pull_ticks_month` stores `time_msc` with `utc=True`.
   Observed week boundaries: first tick Monday **01:00** "UTC", last tick Friday
   **23:56** "UTC" — consistent with **broker-clock (UTC+2/+3) values wearing a
   UTC label**, not real UTC. All downstream session logic compensates ad hoc.
   Formal verification = Phase 0A task; DST flip (March 2026) inside the sample.
2. **Spread ceiling.** July-2026 probe: real tick spread min 20 / p50 24 /
   p99 30 / **max 31 pt**, zero negative/zero-spread ticks, zero duplicate or
   backward timestamps, 22 intraweek gaps >10 min. This cleanliness is itself
   suspicious: a documented live event (2026-05-29 spread-spike stop-cascade)
   implies live spreads spike far above 31 pt. Whether MT5-*served tick history*
   equals the *live-experienced feed* is UNKNOWN and material.
3. **Synthetic spread injection.** `tick_loader` discards real spreads by
   default and re-centers a flat spread on mid (60 pt default; env-overridable).
   Every cached-derived research result inherits this. LEGACY assumption.

## 2. Broker / contract metadata — RAW (thin)

- `meta_XAUUSD.json` (2026-05-02 snapshot): point 0.01, digits 2, tick_value 1.0,
  stops_level 0, vol 0.01–100 step 0.01. **Missing:** contract_size, trade/filling
  modes, freeze level, sessions, commission, swap, margin mode.
- `meta_NAS100.r.json`: richer (contract_size, trade_mode, spread snapshot).
- `src/zgb_sim/mt5_accounts.py`: live=21478621 `XAUUSD.sc` / sim=18912087
  `XAUUSD`, both VantageInternational-Live 3. Prior live login 23836999 (Live 11)
  retired 2026-05-12 — its history is **evidence at risk**.
- No historical record of contract-spec *changes*. Swap/commission history: none
  on disk (memory notes claim $0 commission/swap — LEGACY_CONCLUSION until the
  account's own deal rows confirm).

## 3. Code

### 3.1 Python research engines (`src/zgb_sim/`, 24 modules) — CODE
Live-relevant: `tick_loader` `orb.py`/`orb_fast.py` (tick-level ORB, numba,
`fill_mode` 0/1/2) · `fractal_breakout.py` (M15 bar-close FB) · `trend.py` +
`tsmom.py` (H4/D1/W1 bar-close) · `cap_state.py` (realized-loss caps) ·
`wfo_helpers.py` (windows, P0/plateau/boundary ranking) · `mt5_accounts.py`.
Research graveyard: gmma, msb50, scalper_v1, meanrev, sweep_reclaim, wma_cross,
regime, ma_trail, sma_cross, indicators, fractals, cf_publish.

### 3.2 CFX clean-room simulator (`cfx_sim/`, 23 modules + 7 test files) — CODE
Bar/tick FSM engine with decision-log parity fixtures, golden tests, prereg
screen CLI, freeze/manifest records. The most methodologically rigorous code in
the workspace; its parity-contract pattern is reusable for the execution lab.

### 3.3 MQL5 EAs (`ea/`, 18 sources, 15 compiled) — CODE
Active line: `FB_v1` (live, magics 41001-6), `GoldBook_v1` (staged), `GoldTrend_v1`,
`DT818_pro_v8` v8.12 (dormant). Chassis/rejected: `ORB_plain_v1`, `ORB_TS`,
DT818 v1→v7 lineage. Utility: `time_probe.mq5` (broker-clock probe — directly
reusable in Phase 1). `ORB_TS.*`/`ORB_plain_v1.*` are untracked in git.

### 3.4 Scripts (`scripts/`, 194 files) — CODE
WFO drivers (`sim_wfo_*`), reconciliation (`live_check`, `sim_vs_live_divergence`,
`investigate_sim_vs_live_today`, `phase3_live_vs_sim_correlation`), the workflow
audit `audit_wfo_gap.py`, projections (`save_*_projection*`), setfile builders,
tick refresh, cap sims. All encode LEGACY methodology; reusable as evidence of
*what was done*, not as validated tooling.

## 4. Configs — CONFIG
- 80 setfiles `configs/sets/*.set` (dt818 v1→v8, fb_v1 jun06→jul11, goldbook,
  goldtrend, orb) — a complete deployment paper trail with dates in filenames.
- Tester INIs: `fb_tester.ini`, `gb_tester.ini`, `gt_{h4,w1}_tester.ini` — all
  `Model=1` (1-min OHLC), XAUUSD.sc.
- `cfx_sim/configs/{trc_v1,sol_v1,wfo_v1}.json` — hash-frozen.
- D:\ mirrors: `D:\{v2.1..v8, FB_v1, GoldBook_v1, GoldTrend_v1, archive}` —
  deployed-binary+setfile snapshots (md5-verified against repo on 2026-08-30).

## 5. Results — RESULT
- 57 `output/` experiment dirs: WFO runs with per-window IS/OOS parquets +
  `winner.json` (orb may2→jun06 at 3 spreads, hedge variants, fb, tsmom_h4, …).
- `docs/reports/` — 10 dated study reports (May 2026).
- `output/forward_projection.json` — View C projection (jul11 book, decay 0.25).
- `cfx_sim/output/cfx_runs*/` — prereg screen artifacts (INSUFFICIENT_SAMPLE),
  freeze record, determinism rerun PASS, causality truncation check.
- **Absent:** MT5 tester report files (`fb_rep*`, `gb_rep*` paths referenced by
  INIs do not exist) — tester evidence was read from agent logs and discarded.
  Tester runs are therefore **not reproducible from stored artifacts**.

## 6. Live evidence — LIVE_EVIDENCE
- `output/daily_trade_log.csv` — 144 enriched live ORB deals, 2026-05-11 → 05-25
  (entry/exit px, pnl, volume, session, regime tags). Only deal-level export on disk.
- `output/`: `asia_session_log.csv`, `sl_post_log.csv`, `regime_log.csv`.
- `dashboard.html` (2026-07-19 snapshot) — rendered live metrics.
- Memory notes: daily live-vs-sim calibration table (May 4–29), FB live daily log
  (since 06-18) — DERIVED records of live evidence, not raw.
- **Preservation exports completed 2026-08-30** (owner-approved, read-only) →
  `output/fresh_research/live_evidence/` + sha256 manifest:
  - live 21478621: **2,580 deals + 5,786 orders, 2026-02-18 → 2026-07-31**,
    symbol XAUUSD.sc; deal-row commission and swap sums = 0.0 (L13 now MEASURED
    for this span). Note: coverage starts 02-18, earlier than the registry
    note implied — the pre-05-12 era is on THIS account.
  - sim 18912087: 20 deals. retired 23836999: connects (balance $0.76) but
    returns 0 deals/orders since 2026-01-01 — possible lazy history sync;
    open P2 item, low priority since 21478621 covers the live era.
  - Full symbol specs (all `symbol_info` fields, both symbol variants, per
    account) exported alongside.
  The Cloudflare dashboard worker's store (`C:\Projects\zee-trading-agent`)
  remains an additional uncaptured copy.

## 7. Legacy conclusions register — LEGACY_CONCLUSION (hypotheses to falsify)

| ID | Prior belief | Status in fresh project |
|---|---|---|
| L1 | Sim ≈ live × 1.05; 5–8% NP haircut, 0.25 PF haircut | hypothesis; based on 6-trade calibration + May logs |
| L2 | ORB V2-fractal edge = fill-model artifact (PF 2.8 sim vs 0.98 tester) | strong evidence exists; re-verify in execution lab |
| L3 | Plain-ORB/FB resting-stop fills are realizable | hypothesis |
| L4 | Weekly-rotation WFO destroys value (−4.5% vs +17–30% hold) | evidence in audit_wfo_gap; re-derive independently |
| L5 | Claim→OOS decay ≈ 1.0 in live era; projection decay 0.25 | derived from L4's method |
| L6 | Slow TSMOM (H4/W1) is fill-insensitive and WFO-stable | hypothesis |
| L7 | Spread 30 pt = live-match; 60 pt = conservative default | contradicted by §1.4-2 probe (p50 24 pt); re-measure |
| L8 | Spread irrelevant on all-stops days | hypothesis (one sweep) |
| L9 | Vantage broker clock = UTC+3 (summer) | verify formally incl. DST flip |
| L10 | Tester Model=1 adequate for slow strategies | untested assumption |
| L11 | 4-fold rolling weekly WFO windows are appropriate | never compared against alternatives |
| L12 | prof_count-primary ranking beats plateau-primary | single test, 2026-05-03 |
| L13 | $0 commission/swap on Vantage XAUUSD | confirm from deal rows |
| L14 | Regime meter (20d trend efficiency, 0.30 threshold) | in-sample construct |

## 8. Evidence gaps (things that do not exist)

1. **No pre-2026 tick data**; intraday execution studies are confined to
   2026-02 → 2026-08 (≈140 trading days), one broker, one instrument.
2. **No raw live deal export on disk**; prior-account (23836999) history at risk.
3. **No tester report artifacts** preserved; no tester-vs-python event ledgers.
4. **No contract-spec/swap/commission history**; XAUUSD meta snapshot incomplete.
5. **No second broker feed** → broker generalization untestable (standing risk).
6. **No demo-account evidence** distinct from sim/live.
7. **Holdout reality**: virtually all 2026 data has been touched by prior
   selection (Jan–May by WFO reopts, Jun–Jul by the gap audit, Feb–Apr by the
   CFX screen; Aug 1–14 pulled and fingerprinted but — per the prereg manifest —
   not evaluated). A genuinely untouched XAUUSD holdout can only be **future
   data**; the least-contaminated existing slice is 2026-04-28 → (CFX's never-
   loaded interval) *for CFX-family decisions only*, and ~Aug 1–14 for others.
   Formal lock decision deferred to the spec (do not lock in this document).
