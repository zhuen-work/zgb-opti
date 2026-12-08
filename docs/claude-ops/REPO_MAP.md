# REPO_MAP — where things are and when to open them

Navigation map, not a directory dump. Read this once per session; do not re-scan the tree.

---

## Python source

**`src/zgb_opti/`** — MT5 optimization job automation.
`cli.py` (entry: `python -m zgb_opti.cli`), `job_builder.py`, `ini_writer.py`, `launcher.py`,
`xml_parser.py`, `collector.py`, `analysis.py`, `robustness.py`, `recommender.py`, `portfolio.py`,
`research.py`, `models.py`, `study_config.py`.
→ Read only for MT5 tester automation / optimization-pipeline work.

**`src/zgb_sim/`** — Python strategy simulators and shared primitives. The most-touched code.
- Strategies: `orb.py`, `orb_fast.py` (vectorized ORB), `fractal_breakout.py`, `tsmom.py`,
  `sma_cross.py`, `wma_cross.py`, `meanrev.py`, `msb50.py`, `scalper_v1.py`, `gmma.py`
- Primitives: `indicators.py`, `fractals.py`, `trend.py`, `regime.py`, `ma_trail.py`, `cap_state.py`
- Infrastructure: `tick_loader.py` (bar/tick loading + cache), `holdout_guard.py` (**the seal**),
  `wfo_helpers.py`, `mt5_accounts.py`, `cf_publish.py`
- Sweeps: `sweep_orb.py`, `sweep_gmma.py`, `sweep_reclaim.py`
→ Read the specific module the task names. Never read the whole package.

## Research drivers

**`scripts/`** — 218 flat one-shot drivers (216 `.py`, plus `fresh_run_exec_lab_tester.ps1` and
`run_all_wfos.sh`). Do **not** `ls` and skim; match the prefix:

| Prefix | Meaning | When |
|---|---|---|
| `fresh_*` (23) | **Current FRESH program.** Engine, parity, surfaces, stress/MC, forward monitor, capital report | Any current-program work |
| `sim_wfo_*` | Historical walk-forward runs per strategy/version | Only when reproducing a named past run |
| `sim_*`, `compare_*`, `backfill_*` | Historical A/Bs, portfolio sims, deal backfills | Mostly superseded — check `docs/` for the report first |
| `build_*_setfile.py` | Setfile generators (the only sanctioned way to write a `.set`) | Deploying/changing params |
| `verify_*`, `check_*` | Setfile / EA-version / build-drift verification | Before any deploy |
| `live_check.py`, `weekly_recap.py`, `daily_trade_log.py`, `build_dashboard_html.py` | Live monitoring and reporting | Live/monitoring requests |
| `update_*_projection.py` | Forward-projection refresh from a WFO | After a re-optimization |

Rule: a `docs/` report almost always already answers "what did that script conclude". Read the
report before re-running the script.

**Weekly WFO re-optimization → deploy chain** (the most frequent operational workflow; see the
user's memory index for the current risk/spread policy): run the relevant `sim_wfo_*` driver →
`extract_top_n.py` → the matching `build_*_setfile.py` → `verify_setfile.py` (DT818/ORB only) →
MT5 tester Init echo of the intended params → `update_*_projection.py`. `sim_wfo_hedge.py` is the
hedge-leg driver that `verify_setfile.py` imports.

## MQL5

**`ea/`** — the DT818_pro line v2→v8 (with `.log` compile records), `FB_v1`, `ORB_*`, `GoldTrend`,
`GoldBook`, `ExecLab_v1`, and mirrors of the three FRESH candidates including `UEP_v1.mq5` and
`UEP_v1_shadow.mq5` (the armed forward recorder).
**`research/eas/{UEP_v1,DLR_v1,PDC_v1}/`** — FRESH candidates, each with `SPEC.md`, `hypothesis.md`,
`mql5/`, `mt5_model4/parity.json`, `parameter_surface/`, `critic_reports/gauntlet.md`, `sets/`.
**`research/eas/MSTE_v1/`** — Multi-Strategy Trading Engine (2026-11): modular MQL5 EA
(`mql5/MSTE_v1.mq5` + `mql5/MSTE/*.mqh`), `compile.ps1`, holdout-guarded `run_tester.ps1`,
`run_research.ps1`, `results/` (RESULTS, DECISION_LOG, DATA_AVAILABILITY). Verdict NO-GO (D-16).
Docs in `docs/mste/`, vendor research in `research/01..06*.md`, analysis `scripts/mste_analyze.py`,
raw runs `output/mste/<tag>/`.
→ Edit `.mq5` only; `.ex5` is a build artifact. Compile after every edit.
→ UEP_v1 is **frozen** — any change makes it UEP_v2 with a new forward period.

## Configuration

**`configs/sets/`** — deployed setfiles (`*.set`, plus `*_tester.set` variants).
Generated, never hand-edited. Known trap: a `;` inline comment on a bare-bool line silently
disables the parameter.
**`configs/mt5/`** — tester `.ini` templates.
**`*_tester.ini`** (root) — per-EA tester configs (`fb_`, `gb_`, `gt_h4_`, `gt_w1_`).

## Documentation

**`docs/*.md`** (29 files) — the research record. Highest-value entry points:
- `FRESH_RESEARCH_SPEC.md` — methodology ground rules; **authoritative** for research conduct
- `FRESH_RESEARCH_INVENTORY.md` — evidence census: exactly what data exists and its provenance
- `EA_DISCOVERY_REPORT.md`, `EA_DISCOVERY_GAUNTLET.md`, `EA_CANDIDATE_COMPARISON.md` — how UEP_v1 was selected
- `UEP_FORWARD_PROTOCOL.md` — pre-registered forward test (frozen 2026-08-31)
- `RFG_FORWARD_CONFIRMATION.md` — the pending 2026-12-01 checkpoint
- `CAPITAL_ROI_DD_REPORT.md` — sizing models, ROI/DD, Monte-Carlo risk
- `PYTHON_MT5_EXECUTION_PARITY.md` — Python↔MT5 execution semantics
- `XAUUSD_DATA_AUDIT.md`, `XAUUSD_FEED_IDENTITY.md`, `SERVED_HISTORY_VS_LIVE.md` — data trust
- `METHODOLOGY_CALIBRATION.md`, `WFO_METHOD_TOURNAMENT*.md` — how the WFO method itself was scored
- `docs/reports/` — dated A/B and sweep results (2026-05 era)
- `docs/superpowers/{plans,specs}/` — older per-feature design docs (2026-05→07)
→ Read the one report the task is about. Do not read the folder.

⚠️ **Eight root `docs/*.md` files belong to the `cfx_sim` project, not to zgb-opti**:
`STRATEGY_SPEC.md`, `SIMULATOR_PARITY_CONTRACT.md` (`cfx_sim/README.md` links these two),
`SIMULATOR_IMPLEMENTATION_REPORT.md`, `OWNER_DECISIONS.md`, `PREREG_SCREEN_REPORT.md`,
`PRE_SCREEN_AUDIT.md`, `DATA_VALIDATION_REPORT.md`, `REVIEW_REPORT.md` (same-program siblings).
They describe **CHoCH_v1 / CFX-XAU-v1.0.0-screen** and say nothing about UEP/FB/ORB/DT818. Do not
read them for zgb-opti work, and do not confuse `SIMULATOR_PARITY_CONTRACT.md` (cfx) with
`PYTHON_MT5_EXECUTION_PARITY.md` (zgb).
One exception: `DATA_VALIDATION_REPORT.md` is CFX-titled but validates the **shared** XAUUSD tick
cache in `output/sim_cache/` — it is legitimate evidence for data-trust questions in either project.

**`specs/`** — `EA_COMMON_EXECUTION_SPEC.md` plus per-EA specs for UEP/DLR/PDC v1.

**`docs/claude-ops/`** — this operating system: `REPO_MAP.md`, `PROJECT_STATE.md`, `DECISIONS.md`,
`OPEN_ISSUES.md`, `TASK_HANDOFF_TEMPLATE.md`, `OPTIMIZATION_SPEC.md`, `OPTIMIZATION_REPORT.md`,
`NEW_PROJECT_BOOTSTRAP.md`.

## Tests

**`tests/`** (12 files) + **`tests/zgb_sim/`** (5 files) — 117 tests. Names map to modules:
`test_orb_fractal_v*`, `test_orb_fast_fractal_equivalence`, `test_fractals`, `test_cap_state_*`,
`test_session_cap_model`, `test_holdout_guard`, `test_capital_report`, `test_recommender`,
`test_live_check_fixes`; `zgb_sim/test_{ma_trail,sma_cross,sweep_reclaim,cf_publish_friction,orb_fast_ma_trail}`.
→ Run the matching file first; the full suite only for Level 2–3 changes.

---

## Generated / data — search selectively, never ingest

| Path | Contents |
|---|---|
| `output/` (~1 GB, gitignored) | `sim_cache/` tick+bar parquet (~95.8 M XAUUSD ticks, 2026-02→08); `fresh_research/` current-program artifacts (`HOLDOUT_LOCK.json`, `forward/`, `capital/`, ledgers, CSV/JSON results); dozens of `wfo_*` run dirs; CSV trade logs |
| `logs/`, `data/` | Runtime traces, local research artifacts (gitignored) |
| `*.ex5`, `*compile*.log` | MQL5 build artifacts |
| root `*.png`, `dashboard.html` | Browser-tool scratch and generated dashboard (gitignored) |
| `.venv/`, `src/zgb_opti.egg-info/`, `__pycache__/` | Environment and build metadata |

Query these with `Grep`/`head`/a small script. Never `Read` a parquet or a whole run directory.

## Not part of this repository — do not touch

These are untracked, unrelated projects that happen to sit in the same working directory. They have
their own toolchains, and nothing in this repo depends on them.

| Path | What it is |
|---|---|
| `cfx_sim/` (1.7 GB) | Separate Python package: CFX CHoCH screening simulator. Own `pyproject.toml`, own `tests/`, own `README.md`. Work on it only when explicitly asked, and then treat `cfx_sim/` as the root. |
| `haoming/` (1.3 GB) | Next.js product (haomingday.com). Has its own `CLAUDE.md`/`AGENTS.md`. Includes `node_modules/`. |
| `iqoption/` (16 MB) | Node.js IQ Option automation/backtest project. Includes `node_modules/`. |
| `resume-site/` | Personal résumé site (static HTML build). |
| `_memory/` | Junction to the user's memory vault. Loaded automatically; never edit through this path. |

Exclude all of them from any repo-wide search unless the task names them.
