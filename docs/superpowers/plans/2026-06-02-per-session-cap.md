# Per-Session Hybrid Cap — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Convert the v8 single whole-day −4.5% realized cap into a hybrid: per-session (LDN/NY) −4.5% caps that reset at session start (so NY is never blocked by a bad LDN morning) + a loose −9% whole-day outer backstop.

**Architecture:** Three independent cap states (LDN, NY, Day), each with a baseline balance + lock, reset at its own window start. Session realized = balance-change since the session's captured baseline (realized-only, no `HistorySelect`/timezone math). The day outer keeps the existing `SumRealizedTodayAllEA` logic. `OnTick` computes per-session blocked flags and passes them into `ProcessORBStream`, which gates the LDN and NY sub-blocks independently. Hedges always fire; open parents ride.

**Tech Stack:** MQL5 (`ea/DT818_pro_v8.mq5`), MetaEditor compiler; Python 3 + pytest for the reference cap model (`scripts/model_session_cap_wfo.py`) which is the behavioral oracle the EA mirrors.

**Spec:** `docs/superpowers/specs/2026-06-02-per-session-cap-design.md`

**Note on TDD for MQL5:** there is no MQL5 unit-test harness in this repo. The Python cap model (`simulate_day` in `scripts/model_session_cap_wfo.py`) is the validated behavioral oracle; Task 1 locks it with pytest. EA tasks (2–7) use **compile-clean (0 errors / 0 warnings)** as the gate and mirror the oracle's logic; Task 9 does the behavioral parity + reload check.

---

### Task 1: Lock the cap-model oracle with regression tests

**Files:**
- Test: `tests/test_session_cap_model.py` (create)
- Reference (read-only): `scripts/model_session_cap_wfo.py` (`simulate_day`)

- [ ] **Step 1: Write the tests**

```python
"""Locks the hybrid per-session cap logic (simulate_day) that the DT818_pro_v8 EA
mirrors. simulate_day(positions, day_start_bal, ldn_pct, ny_pct, day_pct) returns the
list of KEPT {exit_ts,pnl} after applying: per-session caps (reset at session start)
+ a whole-day outer. See docs/superpowers/specs/2026-06-02-per-session-cap-design.md.
"""
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import model_session_cap_wfo as m  # noqa: E402

BIG = m.BIG


def ts(h, mi):
    return datetime(2026, 5, 20, h, mi, tzinfo=timezone.utc)


def _p(entry_h, exit_h, pnl, session):
    return {"entry_ts": ts(entry_h, 0), "exit_ts": ts(exit_h, 30), "pnl": pnl, "session": session}


def test_ny_freed_after_ldn_session_cap():
    """Bad LDN trips its session cap; later LDN entries are blocked, but NY (winning)
    trades fully and recovers — the core fix."""
    bal = 100_000.0
    positions = [
        _p(8, 8, -3_000, "LDN"),    # LDN loses -3k...
        _p(9, 9, -3_000, "LDN"),    # ...-6k total (> 4.5% of 100k = 4.5k) -> LDN locks after this exit
        _p(10, 10, -3_000, "LDN"),  # enters 10:00 AFTER LDN lock -> BLOCKED
        _p(14, 14, +20_000, "NY"),  # NY winner -> kept (NY never locked)
    ]
    kept = m.simulate_day(positions, bal, ldn_pct=4.5, ny_pct=4.5, day_pct=9.0)
    pnls = sorted(k["pnl"] for k in kept)
    assert -3_000 in pnls and 20_000 in pnls          # first two LDN + NY kept
    assert pnls.count(-3_000) == 2                      # third LDN (entered post-lock) blocked
    assert sum(k["pnl"] for k in kept) == 14_000        # -3k -3k +20k


def test_day_outer_binds_when_both_sessions_bad():
    """Both sessions losing: the -9% day outer blocks entries once cumulative crosses it."""
    bal = 100_000.0
    positions = [
        _p(8, 8, -4_000, "LDN"),
        _p(9, 9, -4_000, "LDN"),    # LDN -8k (LDN session locks at -4.5k earlier; this is the 2nd)
        _p(14, 14, -2_000, "NY"),   # day now -10k (> 9k) -> day locks after this exit
        _p(15, 15, -5_000, "NY"),   # enters 15:00 after day lock -> BLOCKED
    ]
    kept = m.simulate_day(positions, bal, ldn_pct=4.5, ny_pct=4.5, day_pct=9.0)
    assert all(k["pnl"] != -5_000 for k in kept)        # last NY blocked by day outer
    assert sum(k["pnl"] for k in kept) == -10_000


def test_no_caps_keeps_everything():
    bal = 100_000.0
    positions = [_p(8, 8, -50_000, "LDN"), _p(14, 14, -50_000, "NY")]
    kept = m.simulate_day(positions, bal, ldn_pct=BIG, ny_pct=BIG, day_pct=BIG)
    assert len(kept) == 2
```

- [ ] **Step 2: Run the tests**

Run: `python -m pytest tests/test_session_cap_model.py -v`
Expected: PASS (the model already implements this logic; these lock it as the EA's oracle). If any FAIL, the model — not the test — is wrong; stop and reconcile against the spec before touching the EA.

- [ ] **Step 3: Commit**

```bash
git add tests/test_session_cap_model.py
git commit -m "test: lock hybrid per-session cap model as EA oracle"
```

---

### Task 2: EA inputs + version bump

**Files:**
- Modify: `ea/DT818_pro_v8.mq5:166` (version), `:187-188` (inputs)

- [ ] **Step 1: Bump version**

At line 166, change:
```
#property version   "8.00"
```
to:
```
#property version   "8.10"
```

- [ ] **Step 2: Add the session-cap input + repurpose the day-cap comment**

At lines 187-188, replace:
```
input double  _GlobalDailyTargetPct    = 0.0;    // LOCKED OFF: profit target truncates trend edge (degrades NDD)
input double  _GlobalDailyLossPct      = 0.0;    // EA default OFF; setfiles enable it (9pct=4.5, 6pct=3.0). Circuit-breaker.
```
with:
```
input double  _GlobalDailyTargetPct    = 0.0;    // LOCKED OFF: profit target truncates trend edge (degrades NDD)
input double  _GlobalDailyLossPct      = 0.0;    // WHOLE-DAY OUTER backstop. EA default OFF; setfiles enable (9pct=9.0, 6pct=6.0).
input double  _SessionCapLossPct       = 0.0;    // PER-SESSION cap (LDN+NY each), resets at session start. EA default OFF; setfiles enable (9pct=4.5, 6pct=3.0).
```

- [ ] **Step 3: Compile**

Run: `& "C:\Program Files\Vantage International MT5 Terminal\metaeditor64.exe" /compile:"C:\Users\Zhu-En\zgb-opti\ea\DT818_pro_v8.mq5" /log`
Then read `ea\DT818_pro_v8.log`.
Expected: `0 errors, 0 warnings`. (If the MetaEditor path differs, use the project's standard compile per `feedback_always_compile`.)

- [ ] **Step 4: Commit**

```bash
git add ea/DT818_pro_v8.mq5
git commit -m "feat(v8): add _SessionCapLossPct input; repurpose _GlobalDailyLossPct as day-outer (v8.10)"
```

---

### Task 3: Three cap-state globals

**Files:**
- Modify: `ea/DT818_pro_v8.mq5:469`

- [ ] **Step 1: Replace the single global cap-state line**

At line 469, replace:
```
datetime g_global_day = 0;   double g_global_bal_start = 0.0;   bool g_global_lock = false;
```
with:
```
// Whole-day OUTER cap state (renamed semantics; vars kept for minimal churn).
datetime g_global_day = 0;   double g_global_bal_start = 0.0;   bool g_global_lock = false;
// Per-session cap states. bal_start captured at first tick inside each session window
// for the day; *_day tracks which broker day the baseline belongs to.
datetime g_ldn_cap_day = 0;  double g_ldn_cap_bal_start = 0.0;  bool g_ldn_cap_lock = false;
datetime g_ny_cap_day  = 0;  double g_ny_cap_bal_start  = 0.0;  bool g_ny_cap_lock  = false;
```

- [ ] **Step 2: Compile**

Run the compile command from Task 2 Step 3.
Expected: `0 errors, 0 warnings`.

- [ ] **Step 3: Commit**

```bash
git add ea/DT818_pro_v8.mq5
git commit -m "feat(v8): add LDN/NY per-session cap-state globals"
```

---

### Task 4: Replace `GlobalDailyCapCheck()` with `UpdateCapStates()`

**Files:**
- Modify: `ea/DT818_pro_v8.mq5:783-815` (the `GlobalDailyCapCheck` function)

- [ ] **Step 1: Replace the function body**

Replace the entire `bool GlobalDailyCapCheck() { ... }` (lines 783-815) with:
```
// Updates all three cap states (LDN, NY, Day). Sets g_*_lock globals; OnTick reads
// them. Realized-only: day cap uses booked EA P&L since broker midnight; session caps
// use BALANCE-CHANGE since their captured session-start baseline (= realized-only on an
// EA-only account, and avoids HistorySelect/timezone conversion). On lock-fire it cancels
// PARENT pendings (blocks new parent entries); open parents ride to own SL/TP; hedges
// always fire (see 2026-05-29 incident).
void UpdateCapStates()
{
   datetime today = DayStart(TimeCurrent());           // broker-midnight (unchanged day convention)
   double   bal   = AccountInfoDouble(ACCOUNT_BALANCE);

   // ---- whole-day OUTER cap ----
   if(today != g_global_day)
   { g_global_day = today; g_global_bal_start = bal; g_global_lock = false; }
   if(!g_global_lock && g_global_bal_start > 0)
   {
      double day_pnl = SumRealizedTodayAllEA(today);    // realized since broker midnight
      if(_GlobalDailyTargetPct > 0 && day_pnl >= g_global_bal_start * _GlobalDailyTargetPct / 100.0)
      {
         CancelParentPendings(); g_global_lock = true;
         PrintFormat("[DT818_pro_v8] DAY-OUTER TARGET hit $%.2f (+%.2f%%) — all parent entries blocked.",
                     day_pnl, day_pnl / g_global_bal_start * 100.0);
      }
      else if(_GlobalDailyLossPct > 0 && day_pnl <= -g_global_bal_start * _GlobalDailyLossPct / 100.0)
      {
         CancelParentPendings(); g_global_lock = true;
         PrintFormat("[DT818_pro_v8] DAY-OUTER LOSS hit $%.2f (%.2f%%) — all parent entries blocked.",
                     day_pnl, day_pnl / g_global_bal_start * 100.0);
      }
   }

   // ---- per-session caps (real-UTC session windows via TimeGMT) ----
   MqlDateTime g; TimeToStruct(TimeGMT(), g);
   bool in_ldn = (g.hour >= _ORB_LDN_StartHour && g.hour < _ORB_NY_StartHour);
   bool in_ny  = (g.hour >= _ORB_NY_StartHour);

   if(in_ldn && today != g_ldn_cap_day)
   { g_ldn_cap_day = today; g_ldn_cap_bal_start = bal; g_ldn_cap_lock = false; }
   if(in_ny && today != g_ny_cap_day)
   { g_ny_cap_day = today; g_ny_cap_bal_start = bal; g_ny_cap_lock = false; }

   if(_SessionCapLossPct > 0)
   {
      if(in_ldn && !g_ldn_cap_lock && g_ldn_cap_bal_start > 0 &&
         (bal - g_ldn_cap_bal_start) <= -g_ldn_cap_bal_start * _SessionCapLossPct / 100.0)
      {
         CancelParentPendings(); g_ldn_cap_lock = true;
         PrintFormat("[DT818_pro_v8] LDN SESSION cap hit $%.2f (%.2f%%) — new LDN parent entries blocked.",
                     bal - g_ldn_cap_bal_start, (bal - g_ldn_cap_bal_start) / g_ldn_cap_bal_start * 100.0);
      }
      if(in_ny && !g_ny_cap_lock && g_ny_cap_bal_start > 0 &&
         (bal - g_ny_cap_bal_start) <= -g_ny_cap_bal_start * _SessionCapLossPct / 100.0)
      {
         CancelParentPendings(); g_ny_cap_lock = true;
         PrintFormat("[DT818_pro_v8] NY SESSION cap hit $%.2f (%.2f%%) — new NY parent entries blocked.",
                     bal - g_ny_cap_bal_start, (bal - g_ny_cap_bal_start) / g_ny_cap_bal_start * 100.0);
      }
   }
}
```

- [ ] **Step 2: Compile**

Run the compile command from Task 2 Step 3.
Expected: `0 errors, 0 warnings`. (`OnTick` still references the old name until Task 6 — if the compiler errors on `GlobalDailyCapCheck` undefined, that is expected and resolved in Task 6; do Tasks 4→5→6 before re-checking, or temporarily leave `OnTick` until Task 6. To keep each task compile-clean, implement Task 6 immediately after this task and compile once.)

- [ ] **Step 3: Commit**

```bash
git add ea/DT818_pro_v8.mq5
git commit -m "feat(v8): UpdateCapStates() — 3-state hybrid cap (LDN/NY session + day outer)"
```

---

### Task 5: Per-session gating inside `ProcessORBStream`

**Files:**
- Modify: `ea/DT818_pro_v8.mq5:1028-1057`

- [ ] **Step 1: Add params + gate each session block**

Replace the signature and the two session blocks (lines 1028-1057) with:
```
void ProcessORBStream(const ORBStreamCfg &cfg,
                       ORBSession &ldn_state, ORBSession &ny_state,
                       bool ldn_blocked, bool ny_blocked)
{
   if(!cfg.enabled) return;
   if(!SpreadOK()) return;
   // Use TimeGMT() so session timing is broker-tz-independent.
   // _ORB_LDN_StartHour / _ORB_NY_StartHour are UTC; no offset applied.
   datetime now = TimeGMT();
   MqlDateTime mt; TimeToStruct(now, mt);

   if(_ORB_LDN_Enabled && !ldn_blocked)
   {
      int ldn_hour = _ORB_LDN_StartHour;
      if(!ldn_state.active && mt.hour == ldn_hour && mt.min < 5)
         InitORBSession(ldn_state, cfg, ldn_hour, now);
      UpdateORBSession(ldn_state, cfg, now);
   }
   if(_ORB_NY_Enabled && !ny_blocked)
   {
      int ny_hour = _ORB_NY_StartHour;
      if(!ny_state.active && mt.hour == ny_hour && mt.min < 5)
         InitORBSession(ny_state, cfg, ny_hour, now);
      UpdateORBSession(ny_state, cfg, now);
   }
}
```

- [ ] **Step 2: Compile (with Task 6)**

Compile after Task 6 (the callers change there). Expected after Task 6: `0 errors, 0 warnings`.

- [ ] **Step 3: Commit**

```bash
git add ea/DT818_pro_v8.mq5
git commit -m "feat(v8): ProcessORBStream gates LDN/NY sub-blocks independently"
```

---

### Task 6: OnTick gating

**Files:**
- Modify: `ea/DT818_pro_v8.mq5:1660` and `:1684-1693`

- [ ] **Step 1: Replace the cap call + per-stream gating**

At line 1660, replace:
```
   bool global_locked = GlobalDailyCapCheck();
```
with:
```
   UpdateCapStates();
   bool day_locked  = g_global_lock;
   bool ldn_blocked = day_locked || g_ldn_cap_lock;
   bool ny_blocked  = day_locked || g_ny_cap_lock;
```

At lines 1684-1689, replace:
```
   if(!global_locked && !s1_locked) ProcessORBStream(g_cfg_s1, g_s1_ldn, g_s1_ny);
   if(!global_locked && !s2_locked) ProcessORBStream(g_cfg_s2, g_s2_ldn, g_s2_ny);
   if(!global_locked && !s3_locked) ProcessORBStream(g_cfg_s3, g_s3_ldn, g_s3_ny);
   if(!global_locked && !s4_locked) ProcessORBStream(g_cfg_s4, g_s4_ldn, g_s4_ny);
   if(!global_locked && !s5_locked) ProcessORBStream(g_cfg_s5, g_s5_ldn, g_s5_ny);
   if(!global_locked && !s6_locked) ProcessORBStream(g_cfg_s6, g_s6_ldn, g_s6_ny);
```
with:
```
   if(!s1_locked) ProcessORBStream(g_cfg_s1, g_s1_ldn, g_s1_ny, ldn_blocked, ny_blocked);
   if(!s2_locked) ProcessORBStream(g_cfg_s2, g_s2_ldn, g_s2_ny, ldn_blocked, ny_blocked);
   if(!s3_locked) ProcessORBStream(g_cfg_s3, g_s3_ldn, g_s3_ny, ldn_blocked, ny_blocked);
   if(!s4_locked) ProcessORBStream(g_cfg_s4, g_s4_ldn, g_s4_ny, ldn_blocked, ny_blocked);
   if(!s5_locked) ProcessORBStream(g_cfg_s5, g_s5_ldn, g_s5_ny, ldn_blocked, ny_blocked);
   if(!s6_locked) ProcessORBStream(g_cfg_s6, g_s6_ldn, g_s6_ny, ldn_blocked, ny_blocked);
```

At line 1693, replace:
```
   if(!global_locked) CheckSMACrossExitOnNewM5Bar();
```
with:
```
   if(!day_locked) CheckSMACrossExitOnNewM5Bar();   // runner-exit runs unless the whole day is locked
```

- [ ] **Step 2: Compile**

Run the compile command from Task 2 Step 3.
Expected: `0 errors, 0 warnings` (Tasks 4, 5, 6 now consistent — `UpdateCapStates`, new `ProcessORBStream` signature, and gating all resolve).

- [ ] **Step 3: Commit**

```bash
git add ea/DT818_pro_v8.mq5
git commit -m "feat(v8): OnTick per-session cap gating; SMA cross-exit on day-lock only"
```

---

### Task 7: OnInit log + parameter echo

**Files:**
- Modify: `ea/DT818_pro_v8.mq5:1529` (the cap parameter Print)

- [ ] **Step 1: Update the init log to show both cap layers**

At line 1529, find the `PrintFormat(...)` that echoes `_GlobalDailyTargetPct, _GlobalDailyLossPct, g_global_bal_start, g_ea_magic_count`. Update its format string and args to include the session cap, e.g. replace the existing call with:
```
   PrintFormat("[DT818_pro_v8] v8.10 cap: SESSION=%.1f%% (LDN+NY) DAY-OUTER=%.1f%% TARGET=%.1f%% "
               "bal_start=$%.2f magics=%d",
               _SessionCapLossPct, _GlobalDailyLossPct, _GlobalDailyTargetPct,
               g_global_bal_start, g_ea_magic_count);
```
(If the original spans multiple lines or has different surrounding text, preserve the surrounding lines and only swap this PrintFormat. Read lines 1520-1535 first to place it exactly.)

- [ ] **Step 2: Compile + version-log check**

Run the compile command from Task 2 Step 3. Expected: `0 errors, 0 warnings`.
Then run: `python scripts/check_ea_version_log.py`
Expected: PASS (version 8.10 consistent across `#property version` + OnInit Print tags). Fix any mismatch it reports.

- [ ] **Step 3: Commit**

```bash
git add ea/DT818_pro_v8.mq5
git commit -m "feat(v8): OnInit echoes session + day-outer cap config (v8.10)"
```

---

### Task 8: Setfiles + D:\v8 mirror

**Files:**
- Modify: `configs/sets/dt818_pro_v8_9pct_jun06_may30_hybrid.set`
- Modify: `configs/sets/dt818_pro_v8_6pct_jun06_may30_hybrid.set`

- [ ] **Step 1: 9pct setfile — set day-outer 9.0 + add session 4.5**

In `dt818_pro_v8_9pct_jun06_may30_hybrid.set`, change the `_GlobalDailyLossPct` line to:
```
_GlobalDailyLossPct=9.0||9.0||1||9.0||9.0||N
```
and add immediately after it:
```
_SessionCapLossPct=4.5||4.5||1||4.5||4.5||N
```

- [ ] **Step 2: 6pct setfile — day-outer 6.0 + session 3.0**

In `dt818_pro_v8_6pct_jun06_may30_hybrid.set`, set:
```
_GlobalDailyLossPct=6.0||6.0||1||6.0||6.0||N
_SessionCapLossPct=3.0||3.0||1||3.0||3.0||N
```

- [ ] **Step 3: Mirror to D:\v8 + verify md5**

```bash
cp configs/sets/dt818_pro_v8_9pct_jun06_may30_hybrid.set /d/v8/
cp configs/sets/dt818_pro_v8_6pct_jun06_may30_hybrid.set /d/v8/
md5sum configs/sets/dt818_pro_v8_9pct_jun06_may30_hybrid.set /d/v8/dt818_pro_v8_9pct_jun06_may30_hybrid.set
```
Expected: the two md5 hashes match (per `feedback_setfile_mirror_d_drive`). Repeat for the 6pct file.

- [ ] **Step 4: Commit**

```bash
git add configs/sets/dt818_pro_v8_9pct_jun06_may30_hybrid.set configs/sets/dt818_pro_v8_6pct_jun06_may30_hybrid.set
git commit -m "feat(v8): setfiles — session cap 4.5/3.0 + day-outer 9.0/6.0"
```

---

### Task 9: Behavioral parity + deploy gate

**Files:**
- Read-only: `scripts/model_session_cap_wfo.py`, `ea\DT818_pro_v8.log`

- [ ] **Step 1: Confirm the model reference numbers (the EA must match this intent)**

Run: `python scripts/model_session_cap_wfo.py --since 2026-04-15`
Expected (the "Free-NY + 9% day backstop" intent): the `sym hybrid 4.5 / day9` and `ASYM LDN3 / NY6 / day9` rows show **NP +$13,346, maxDD $52,810** — i.e. NY freed, lower maxDD than current daily-only (−$13,271 / $65,920). This is the behavior the EA implements.

- [ ] **Step 2: Final compile is clean**

Confirm the last compile (Task 7) reported `0 errors, 0 warnings` and `check_ea_version_log.py` PASSED.

- [ ] **Step 3: Manual reload (dormant window only) — document, do not automate**

Per `feedback_ea_reload_protocol`, reload the recompiled `.ex5` + new setfile on the live VPS **only when there are zero open positions/pendings** (weekend or pre-04:00 UTC). On reload, confirm the Experts log prints:
`[DT818_pro_v8] v8.10 cap: SESSION=4.5% (LDN+NY) DAY-OUTER=9.0% TARGET=0.0% ...`
Then watch the first cap-fire day: a `LDN SESSION cap hit` line should appear (not `DAY-OUTER`), and NY trades should still place afterward.

- [ ] **Step 4: Final commit (if any docs/notes updated)**

```bash
git add -A
git commit -m "feat(v8): per-session hybrid cap complete (v8.10) — pending dormant-window reload"
```

---

## Self-Review

**Spec coverage:**
- Inputs (`_SessionCapLossPct` add, `_GlobalDailyLossPct` repurpose) → Task 2. ✓
- Three cap-state globals → Task 3. ✓
- Realized attribution (balance-change since session start) → Task 4 (`UpdateCapStates`). ✓ (Refinement vs spec: session caps use balance-change rather than `SumRealizedSince`+HistorySelect, to avoid timezone conversion — noted in Architecture; day outer keeps `SumRealizedTodayAllEA`.)
- Session windows via `TimeGMT` + `_ORB_*_StartHour` → Task 4. ✓
- Gating (per-session blocked flags into `ProcessORBStream`; SMA cross on day-lock) → Tasks 5, 6. ✓
- Hedges always fire / open parents ride → unchanged (no task touches `ProcessHedgeStream` or adds position-closing). ✓
- Setfiles 4.5/9.0 + 3.0/6.0 + mirror → Task 8. ✓
- Validation (model parity, compile, version-log, dormant reload) → Tasks 1, 7, 9. ✓
- Caveat (stopgap, not robust) → recorded in spec §3; no code impact. ✓

**Placeholder scan:** No TBD/TODO. The only conditional note is the MetaEditor path (Task 2 Step 3) — a real command with a fallback instruction, not a placeholder.

**Type/name consistency:** `UpdateCapStates` (Task 4) called in Task 6; `g_ldn_cap_lock`/`g_ny_cap_lock`/`g_global_lock` defined Task 3, set Task 4, read Task 6; `ProcessORBStream(..., bool ldn_blocked, bool ny_blocked)` signature (Task 5) matches all 6 call sites (Task 6); `_SessionCapLossPct` defined Task 2, used Tasks 4, 7, 8. ✓
