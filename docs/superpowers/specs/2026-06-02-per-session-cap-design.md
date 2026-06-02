# Per-Session Hybrid Daily-Loss Cap — DT818_pro_v8

**Date:** 2026-06-02
**Status:** Design approved; ready for implementation plan.
**EA:** `ea/DT818_pro_v8.mq5`

## 1. Problem

The current v8 global daily-loss cap is a single **whole-day** −4.5% realized circuit
breaker. On the live account it trips during the losing **LDN morning** session (11 of
13 cap-fire days) and then **blocks the profitable NY afternoon** — forgoing **+$17,657**
of NY profit over 05‑07→06‑02, including blocking entire NY recovery days (05‑13 +$24k,
05‑18 +$19k, 05‑14 +$15k). NY is ~breakeven over the window (−$464); **LDN is essentially
the entire loss (−$33,775).** The cap treats a symptom and damages the good session.

## 2. Goal

Stop a bad LDN morning from blocking NY, while keeping a whole-day tail backstop. Convert
the single whole-day cap into a **hybrid per-session cap**: each session gets its own cap
that **resets at session start** (so NY is never hostage to LDN), plus a **looser
whole-day outer** backstop for catastrophic both-sessions-bad days.

## 3. Thresholds (chosen by WFO on live deals)

| Cap | 9pct setfile | 6pct setfile (÷1.5) |
|---|---|---|
| Per-session (`_SessionCapLossPct`) | **4.5%** | 3.0% |
| Whole-day outer (`_GlobalDailyLossPct`, repurposed) | **9.0%** | 6.0% |

WFO findings that drove this (`scripts/model_session_cap_wfo.py`, live deals 05‑04→06‑02,
real per-day balances, ranked by NP/maxDD):
- **The per-session threshold value is indifferent** in [3–6%] — within a session, entries
  are one simultaneous wave, so any threshold in range blocks the same trades. 4.5% chosen
  to match the existing config.
- **A tight whole-day outer BACKFIRES** — at −7% the day cap trips mid-NY (after LDN's
  −4.5%) and re-blocks NY, the exact bug we're fixing (tested −$18,329, one of the worst).
  Only a **loose −9% outer** stays out of NY's way (+$13,346 NP, lowest maxDD $52,810) while
  still catching the one >9% catastrophe day that no-cap misses.
- Result vs current daily 4.5%: **NP −$13,271 → +$13,346**, **maxDD $65,920 → $52,810**,
  never re-blocks NY. Worst-day slightly looser (−$16,812 → −$22,526).

### Caveat (carried forward — this is a stopgap, not the cure)
**No cap config is robust** — every one (including this) is *negative* on NP/maxDD in the
recent sub-window (W2 ≈ −0.46); the edge comes from the early recovery days. The cap is a
weak, regime-dependent lever. **LDN is the disease** (where the −$33k of losses live); the
durable fix is per-session LDN re-optimisation / de-risking (a separate future project,
options B1/B2 from brainstorming). This change is the immediate stopgap that strictly beats
today's cap.

## 4. Design

### 4.1 Inputs (setfile)
- **Add** `input double _SessionCapLossPct = 0.0;` — per-session cap %. EA default 0 (off);
  setfiles enable (9pct=4.5, 6pct=3.0).
- **Repurpose** `_GlobalDailyLossPct` — now the **whole-day outer** backstop (9pct=9.0,
  6pct=6.0). EA default stays 0 (off). Semantics change from "the cap" to "the outer cap";
  update its inline comment.
- `_GlobalDailyTargetPct` — unchanged (locked 0/off).

### 4.2 Three cap states (mirror the existing `g_global_*` pattern, ×3)
Replace the single (`g_global_day`, `g_global_bal_start`, `g_global_lock`) with three sets:

| State | `bal_start` captured at | Threshold | On lock, blocks |
|---|---|---|---|
| **LDN** (`g_ldn_*`) | first tick in the LDN window of a new broker day | −`_SessionCapLossPct`% | new **LDN** parent entries |
| **NY** (`g_ny_*`) | first tick in the NY window of a new broker day | −`_SessionCapLossPct`% | new **NY** parent entries |
| **Day** (`g_day_*`, the renamed existing global) | broker day start (`DayStart`) | −`_GlobalDailyLossPct`% | **all** parent entries |

Each tracks `*_day` (broker day the baseline belongs to), `*_bal_start`, `*_lock`. Reset
when its window rolls into a new day (same `*_day != today` guard the current cap uses).

### 4.3 Realized-P&L attribution (the approved simplification)
Per-session realized P&L = **balance-change since that session's start** = `SumRealizedSince(session_start_time)`
over all EA magics, by **close time**. Generalise the existing `SumRealizedTodayAllEA(dayStart)`
into `SumRealizedSince(datetime from)`.

**Accepted simplification:** a late-closing LDN trade that books after NY-start counts
toward NY's budget (close-time, not entry-session attribution). Minor contamination; kept
because (a) it keeps the MQL5 simple and matches the existing realized-cap style, and (b)
the session caps barely bind anyway (the −9% day outer does the tail work).

### 4.4 Session windows
From `_ORB_LDN_StartHour` (real UTC 04:00 live) and `_ORB_NY_StartHour` (10:00), via
`TimeGMT()` (already how the EA defines sessions). Active session at a tick:
- LDN if `_ORB_LDN_StartHour ≤ TimeGMT-hour < _ORB_NY_StartHour`
- NY if `TimeGMT-hour ≥ _ORB_NY_StartHour`
- (before LDN start: neither active; ORB places no pendings then anyway)

`session_start_time` = today's `DayStart`-anchored datetime at the session's start hour
(real UTC).

### 4.5 Cap-check logic (replaces `GlobalDailyCapCheck`)
New `UpdateCapStates()` runs each tick:
1. Roll/reset each of the 3 states whose `*_day != DayStart(now)` (capture `*_bal_start` =
   current balance, clear `*_lock`). LDN/NY baselines captured at first tick inside their
   window for the day.
2. If `_SessionCapLossPct > 0`: for the **active** session, `sess_realized = SumRealizedSince(session_start)`;
   if `sess_realized ≤ −_SessionCapLossPct% × sess_bal_start` → set that session's lock +
   `CancelParentPendings()` + log.
3. If `_GlobalDailyLossPct > 0`: `day_realized = SumRealizedSince(DayStart)`; if
   `≤ −_GlobalDailyLossPct% × day_bal_start` → set day lock + `CancelParentPendings()` + log.

`CancelParentPendings()` is reused unchanged: sessions are time-separated, so during LDN
only LDN pendings exist, and by NY time LDN pendings have expired/filled — so cancelling all
parent pendings on a session lock only affects the active session's pendings.

### 4.6 OnTick gating
Replace the single `global_locked` with per-session blocked flags:
```
UpdateCapStates();
bool ldn_blocked = g_day_lock || g_ldn_lock;
bool ny_blocked  = g_day_lock || g_ny_lock;
```
`ProcessORBStream(cfg, ldn_state, ny_state)` gains two params `(bool ldn_blocked, bool ny_blocked)`
and internally gates the **LDN** init/update on `!ldn_blocked` and the **NY** init/update on
`!ny_blocked` (today it processes both unconditionally inside one call). Per-stream
`sN_locked` (per-stream daily cap, unrelated) is preserved.

`CheckSMACrossExitOnNewM5Bar()` (risk-reducing runner exit) is gated on **`g_day_lock` only**
(runs unless the whole day is locked) — preserves today's "stop managing when fully locked"
behavior without letting a session lock suppress risk-reducing exits.

### 4.7 Unchanged (deliberate)
- **Hedges always fire** (`ProcessHedgeStream` x6) — recovery layer, never gated.
- **Open parents ride** to their own SL/TP — realized-only, never MTM-closed.
- The **one-tick simultaneous multi-stream stop-out** is still not bounded (books before any
  cap can act) — per-session doesn't change this; it fixes cross-session blocking only.

## 5. Setfile changes
- `dt818_pro_v8_9pct_jun06_may30_hybrid.set`: add `_SessionCapLossPct=4.5`, set
  `_GlobalDailyLossPct=9.0`.
- `dt818_pro_v8_6pct_…`: `_SessionCapLossPct=3.0`, `_GlobalDailyLossPct=6.0`.
- Mirror to `D:\v8\` per the mirror rule; show parent+hedge+cap tables + md5 on regen.

## 6. Validation (before any live deploy)
1. **Python model parity** (`scripts/model_session_cap_wfo.py`, already built): the hybrid
   4.5/9.0 on live deals must reproduce — NP +$13,346, maxDD $52,810, NY freed. This IS the
   reference the EA must match.
2. **Compile** `metaeditor64.exe /compile` → 0/0; run `check_ea_version_log.py`.
3. **EA-vs-model spot check:** on a known cap-fire day (e.g. 05‑18), confirm the EA's session
   lock fires at the same point the Python model blocks.
4. **Reload only in a dormant window** (zero open positions/pendings) per the reload protocol;
   confirm the OnInit log prints the new cap config.

## 7. Out of scope (future)
- LDN root-cause fix (per-session WFO of LDN params / LDN de-risk / spread-regime filter) —
  the durable solution; this cap change is the stopgap.
- Entry-session (vs close-time) P&L attribution — not worth the MQL5 complexity now.

## 8. Files touched
- `ea/DT818_pro_v8.mq5` — inputs, 3 cap-state globals, `SumRealizedSince`, `UpdateCapStates`,
  `ProcessORBStream` signature + internal gating, `OnTick` gating, OnInit log, version bump.
- `configs/sets/dt818_pro_v8_{9,6}pct_*` — new cap inputs.
- `scripts/model_session_cap_wfo.py` — already the validation reference.
