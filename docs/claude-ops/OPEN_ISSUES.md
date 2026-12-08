# OPEN_ISSUES

P0–P2 only. P3 is recorded at the bottom and deliberately not worked. Close items by deleting them.

## P0 — invalid / catastrophic

None.

## P1 — material correctness

None.

## P2 — robustness / quality

| ID | Issue | Impact | Suggested fix |
|---|---|---|---|
| OI-1 | **61 uncommitted paths on `main`**, including 8 cfx-owned `docs/*.md`, 19 setfiles, 16 scripts and new `src/zgb_sim/` modules (`cap_state.py`, `fractal_breakout.py`, `meanrev.py`). | Working state is not recoverable from git; resuming after a machine problem loses real work. | Commit the tracked-project changes. Do **not** add `cfx_sim/`, `haoming/`, `iqoption/`, `resume-site/` — they are separate projects (D-13). |
| OI-2 | **INFORMATIONAL — do not act.** Two MCP servers fail to connect every session: `plugin:github:github` (400, malformed Authorization header) and `plugin:telegram:telegram` (connection closed). Several others need OAuth. | Wasted startup attempts and prompt weight; neither is used by this repo's work. | **Machine-level configuration, outside this repo — explicitly out of scope for rule 3 auto-fix.** Only the user should fix or disable these, via `claude mcp` or `/mcp` in an interactive session. |
| OI-3 | **Eight root `docs/*.md` files belong to `cfx_sim`**, not zgb-opti (`STRATEGY_SPEC.md`, `SIMULATOR_PARITY_CONTRACT.md`, `SIMULATOR_IMPLEMENTATION_REPORT.md`, `OWNER_DECISIONS.md`, `PREREG_SCREEN_REPORT.md`, `PRE_SCREEN_AUDIT.md`, `DATA_VALIDATION_REPORT.md`, `REVIEW_REPORT.md`). | Name collision — `SIMULATOR_PARITY_CONTRACT.md` (cfx) reads like `PYTHON_MT5_EXECUTION_PARITY.md` (zgb). Misdirects research work. | Documented in `REPO_MAP.md`. Moving them into `cfx_sim/docs/` would break `cfx_sim/README.md` links — do it only with the owner's agreement. |
| OI-5 | **Python MT5 API login to sim account 18912087 fails**: `(-7, 'Unsupported authorization mode, OTP or certificate password needed')` (observed 2026-11-01). The GUI terminal still logs in. | `tests/zgb_sim/test_orb_fast_ma_trail.py::test_ma_trail_off_matches_baseline_golden` fails (needs a live pull); any `init_account("sim")` tick/bar pull fails. MT5 tester runs are unaffected. | Account/terminal security setting (OTP/certificate) — **owner action**, outside repo scope. |

## P3 — recorded, not being worked

- **MSTE_v1 (2026-11-01, all modules NO-GO — not deployed):** (a) module B can re-fire the same H1
  signal if the terminal restarts inside the bar it was stopped out in (no persisted "signal consumed"
  flag); (b) a trailing stop that would land beyond the market after a fast intra-bar reversal is
  skipped rather than acted on; (c) netting-account behaviour, B pyramiding and A mode-2 retest
  disarm were never exercised in the tester; (d) GV flush is throttled to 60 s outside risk-state
  changes and fills; (e) `GVDel` does not mark state dirty (orphan keys only); (f) `run_tester.ps1`
  prints full-window final balance (a disclosed leak path for future sequential reveals).
  See `research/eas/MSTE_v1/results/RESULTS.md`.
- `README.md` beyond the one-paragraph refresh done here.
- `scripts/` (219 flat files) would read better grouped into `scripts/{fresh,legacy,live,build}/`; the
  prefix convention in `REPO_MAP.md` covers navigation adequately, and moving files would break the
  many `docs/` reports that cite driver paths.
- No linter/formatter/typechecker/CI configured. Adding one is a real change to the repo's contract,
  not an ops optimization.
- Stale local branch `feature/ma7-trail-post-htp` (2026-05).
- `pytest` emits `PytestUnknownMarkWarning: integration` — one `markers` line in `pyproject.toml`
  would silence it, but `pyproject.toml` currently has no `[tool.pytest.ini_options]` section and
  adding one changes test-collection behaviour.

## Last Updated

2026-10-03 · commit `3dffdf8` · OI-2 rule ref updated; OI-4 (stale pixel-agents hooks) closed — hooks removed
