# PROJECT_STATE

Current state only. **Replace sections; do not append.** Keep under ~1,500 words.

## Current Objective

**FRESH program — forward confirmation of UEP_v1.** The clean-room methodology study
(`docs/FRESH_RESEARCH_SPEC.md`) has completed Phases 0 → EA discovery. UEP_v1 is the sole
`FORWARD_CONFIRMATION_CANDIDATE`; DLR_v1 and PDC_v1 were rejected by the gauntlet.

The program is now in a **waiting state by design**. The forward window opened 2026-09-01;
the first and only formal checkpoint is **2026-12-01**. Between now and then the only sanctioned
activity is descriptive monthly monitoring per the pre-registered protocol. Nothing may be
concluded from partial-period data.

## Current Branch / Worktree

`main` (also present: local branch `feature/ma7-trail-post-htp`, stale 2026-05 work).
Remote: `origin/main`.

## Recently Completed

00. **MSTE_v1 research project (2026-11-01, uncommitted):** public-source study of Goldie Razor /
    Quantum Queen / Forex Fury (`research/01..06`), original 3-module MQL5 EA with shared risk
    engine (`research/eas/MSTE_v1/`, v1.02, compiles 0/0, functional + regression tests on
    real ticks), pre-registered validation on Vantage real ticks 2024-10-21 → 2026-08-28.
    **All modules NO-GO** (D-16). New fact: the broker serves real XAUUSD ticks from 2024-10-16
    (`results/DATA_AVAILABILITY.md`); ~5 % of minutes are still silently generated. UEP_v1,
    its freeze and the holdout were not touched.
0. **Claude workflow moved to user-global `build` skill + `verifier` agent** (2026-10-03, D-15);
   `CLAUDE.md` Operating Rules trimmed to project-specific overrides. No code or research state changed.
1. **Capital / ROI / DD reporting layer** for the frozen UEP_v1 — 6 sizing models, Monte-Carlo
   risk (10,000 seeded paths), 9 tests (`107cec6`, `50fae77`). Reporting only; strategy, params,
   protocol and holdout untouched.
2. **Forward-confirmation phase armed** — freeze record `output/fresh_research/forward/UEP_FREEZE.json`,
   pre-registered `docs/UEP_FORWARD_PROTOCOL.md`, shadow EA, monitor script (`fa6e476`).
3. **EA discovery final** — UEP_v1 selected, DLR_v1/PDC_v1 rejected (`29503b7`).
4. **3 candidate EAs built + validated** — specs, plateau selection, RFG gates, MT5 Model-4
   parity 72/72 (`d5bbc8a`).
5. **WFO methodology tournament v2** + gauntlet remediations (`74ff75e`, `9f67442`).

## Active Work

- **Monthly forward monitoring only.** Run
  `FRESH_HOLDOUT_RELEASE=1 PYTHONPATH=src .venv/Scripts/python.exe scripts/fresh_forward_monitor.py`
  (add `--gate` only at a quarterly checkpoint). Every access is logged to
  `output/fresh_research/holdout_access_log.jsonl` — the audit trail is part of the record.
- No open implementation task. `docs/UEP_FORWARD_REPORT.md` and `docs/RFG_FORWARD_CONFIRMATION.md`
  are intentionally stubs marked **PENDING** until 2026-12-01. Do not fill them early.

## P0 / P1 / P2 Open Issues

See `docs/claude-ops/OPEN_ISSUES.md` — it is authoritative. Summary: no P0 or P1; four P2 items (incl. OI-5: sim-account Python login now needs OTP — owner action)
(OI-1 uncommitted working tree, OI-2 two MCP servers that fail to connect, OI-3 eight cfx-owned
`docs/*.md` in this repo's root docs folder).

## Next Recommended Action

1. Nothing is blocked and nothing is due until the next monthly monitoring run.
2. If the user asks for research work: confirm it does not touch UEP_v1's frozen strategy,
   parameters, or holdout. Any strategy change makes it **UEP_v2 with a new forward period** —
   it does not modify UEP_v1.
3. Recommended housekeeping when convenient: commit the 61 pre-existing uncommitted paths (8 cfx
   `docs/*.md`, 19 setfiles, 16 scripts, and the new `src/zgb_sim` modules `cap_state.py`,
   `fractal_breakout.py`, `meanrev.py`) so the working state is recoverable.
   Untracked foreign trees (`cfx_sim/`, `haoming/`, `iqoption/`, `resume-site/`) must **not** be
   added to this repo.
4. Live-account monitoring (FB_v1, DT818 line) is a separate operational track — see the user's
   memory index, not this file.

## Last Updated

2026-11-01 · commit `b8fda2f` (MSTE work uncommitted) · MSTE_v1 study completed, NO-GO (D-16); UEP_v1 forward state unchanged.
