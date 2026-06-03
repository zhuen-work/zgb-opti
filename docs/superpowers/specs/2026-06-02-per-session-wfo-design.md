# Per-Session WFO Analysis — LDN vs NY parameter optimization

**Date:** 2026-06-02
**Status:** Design approved; ready for implementation plan.
**Scope:** Analysis only (no EA change). Approach A (extend the existing parametric WFO).

## 1. Problem / Goal

The v8.10 per-session cap is a **stopgap** for LDN's bleeding; the durable fix is to make
LDN stop bleeding via better parameters. The current weekly WFO optimizes the ORB grid
**jointly** (both LDN+NY active), which compromises both sessions toward one param set.

**Goal:** run the WFO **per session** (LDN-only and NY-only, separately) to learn each
session's own best params, and answer the decision question: **does LDN have robust
standalone +EV params?** That answer drives the downstream deploy choice (split streams
vs per-session params per stream vs disable LDN) — which is a SEPARATE future project.

## 2. Background

- Live (05‑07→06‑02): LDN session −$33,775 vs NY −$464. LDN is essentially the entire loss.
- The sim is optimistic on LDN (rides through the morning spike stop-outs that hit live), so
  the per-session WFO's LDN result is a BEST CASE — if LDN has no viable params even in the
  optimistic sim, that's a strong signal to de-weight/disable it.
- The ORB sim already supports session isolation via `ORBConfig.ldn_enabled`/`ny_enabled`;
  `build_grid()` in `sim_wfo_orb_v2_fractal_parametric.py` currently hardcodes both `True`.

## 3. Design (Approach A — extend the existing WFO)

### 3.1 `--session {both,ldn,ny}` flag
Add to `scripts/sim_wfo_orb_v2_fractal_parametric.py`. `build_grid(session)` sets the
session flags on every grid config:
- `both` (default): `ldn_enabled=True, ny_enabled=True` — current behavior, unchanged.
- `ldn`: `ldn_enabled=True, ny_enabled=False`.
- `ny`: `ldn_enabled=False, ny_enabled=True`.
Output directory gets a session suffix when not `both`: `output/wfo_orb_v2_<key>_spread<N>_<session>/`
(e.g. `wfo_orb_v2_jun06_spread30_ldn/`). `both` keeps the existing dir name (no suffix) for
backward compatibility with the hybrid build script.

### 3.2 `WINDOWS_JUN06`
Add to `src/zgb_sim/wfo_helpers.py`, rolled +1 week from `WINDOWS_MAY30`:
```
WINDOWS_JUN06 = [
    ("W1", date(2026, 3, 21), date(2026, 4, 18), date(2026, 4, 18), date(2026, 5,  2)),
    ("W2", date(2026, 4,  4), date(2026, 5,  2), date(2026, 5,  2), date(2026, 5, 16)),
    ("W3", date(2026, 4, 18), date(2026, 5, 16), date(2026, 5, 16), date(2026, 5, 30)),
    ("W4", date(2026, 5,  2), date(2026, 5, 30), date(2026, 5, 30), date(2026, 6,  6)),
]
```
W4 OOS = may30→jun06 (captures the jun01-05 trading week). Register `"jun06": WINDOWS_JUN06`
in `WINDOWS_BY_KEY` and add `jun06` to the `--window-key` choices.

### 3.3 Per-session report
`scripts/report_per_session_wfo.py`: given a window-key + spread, run (or read cached)
the three WFOs (`both`, `ldn`, `ny`) and tabulate per session:
- top-N configs: Range / SL / RR / HTP, OOS NP/DD$, PF, `prof_count` (windows profitable / total).
- a one-line verdict per session: does its best config clear a robustness bar (e.g.
  `prof_count == all windows` AND OOS NP/DD$ > 0)?
The report is the decision artifact for "is LDN fixable via params?".

### 3.4 Spread
spread30 (live-match) is the analysis primary → 3 WFO runs (both/ldn/ny at spread30).
spread60 is optional/later; not required to answer the LDN-viability question.

## 4. Validation / ready state
- jun06 needs ticks through Fri jun05 (not available until then). So **validate the runner
  NOW on the `may30` windows** (data cached): run `--session ldn` and `--session ny` at
  spread30 over may30, confirm the runner produces sane per-session `oos_rank.csv` + the
  report tabulates. This proves the tooling; the actual jun06 run happens Saturday jun06.
- A small pytest locks `build_grid(session)` (the only new pure logic): asserts the session
  flags are set correctly for each of `both`/`ldn`/`ny`.

## 5. Out of scope (separate future project)
- The EA change to DEPLOY session-specific params (per-stream session toggles, or per-session
  params per stream) + the setfile build. Decided only after this analysis shows whether LDN
  has viable params.
- spread60 per-session runs (optional follow-up).

## 6. Files touched
- `scripts/sim_wfo_orb_v2_fractal_parametric.py` — `--session` flag + `build_grid(session)` + output-dir suffix.
- `src/zgb_sim/wfo_helpers.py` — `WINDOWS_JUN06`.
- `scripts/report_per_session_wfo.py` — new report script.
- `tests/test_build_grid_session.py` — new test for `build_grid(session)`.
