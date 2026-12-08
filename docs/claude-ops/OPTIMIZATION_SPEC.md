# OPTIMIZATION_SPEC — Claude Code operating system for `zgb-opti`

One-time repository operating-system optimization. Date: 2026-09-06. Commit at start: `107cec6`.
Scope: repository operating instructions and workflow efficiency only. **No product/strategy/business code changes.**

---

## 1. Current-state audit

### 1.1 What exists today

| Item | State |
|---|---|
| Root `CLAUDE.md` | **absent** |
| Root `AGENTS.md` | **absent** |
| `README.md` | 3 lines, stale ("Phase 1: MT5 optimization job automation") |
| `docs/claude-ops/` | **absent** |
| `.claude/` | `settings.local.json` (permission allowlist only) + `scheduled_tasks.lock`. **`.claude/` is gitignored** → no shareable repo-local Claude config, no repo agents/commands/hooks/skills. |
| Repo-local agents / commands / hooks / skills / MCP config | none |
| `~/.claude/commands`, `~/.claude/agents` | empty (the `/live-check`, `/weekly-recap` referenced in user memory resolve to `scripts/live_check.py` + `scripts/weekly_recap.py`, not slash commands) |
| Sub-project instruction files | `haoming/CLAUDE.md` → `@AGENTS.md`; `haoming/AGENTS.md` = auto-generated Next.js block. Untracked, foreign project. |
| Tests | 117 collected across `tests/` + `tests/zgb_sim/` |
| CI | none |

### 1.2 Repository shape (the core problem)

The working tree is a **single git repo (`zgb-opti`) with ~3.5 GB of untracked foreign project trees inside it**:

| Path | Size | Tracked by git? |
|---|---:|---|
| `cfx_sim/` | 1.7 GB | no |
| `haoming/` | 1.3 GB | no |
| `output/` | 1023 MB | no (gitignored) |
| `iqoption/` | 16 MB | no |
| `resume-site/` | 5.6 MB | no |
| `scripts/` | 218 drivers, flat | yes |
| `docs/` | 29 markdown reports (8 of them belong to `cfx_sim`) | yes |
| `ea/` | ~60 `.mq5` / `.ex5` / logs | yes |

Nothing signposts which tree a task belongs to. A naive `Glob **/*.py` or repo-wide grep sweeps `node_modules`, tick parquet caches, and three unrelated products.

### 1.3 Major inefficiencies discovered

| # | Inefficiency | Responsible | Cost |
|---|---|---|---|
| I1 | **Zero repo-level orientation.** Every session re-derives purpose, layout, source of truth, and which of 5 projects it is in. | no `CLAUDE.md`, no repo map, stale `README.md` | Highest single cost: ~10–25 recon tool calls before any work starts. |
| I2 | **Multi-GB foreign trees in the working dir with no guard.** | untracked `cfx_sim/`, `haoming/`, `iqoption/`, `resume-site/`, gitignored `output/` | Glob/grep floods; accidental cross-project edits; enormous context. |
| I3 | **218 flat scripts with near-duplicate names** (`sim_wfo_orb*.py` ×8, `compare_*` ×20, `backfill_*` ×8). | `scripts/` layout | Wrong-file reads; repeated `ls scripts` + grep archaeology every session. |
| I4 | **Undocumented run mechanics.** `.venv/Scripts/python.exe`, `PYTHONPATH=src`, `FRESH_HOLDOUT_RELEASE=1`, MQL5 compile step, MT5 terminal lifecycle — all rediscovered from user memory or trial and error. | nothing in-repo | Failed first commands, extra permission prompts, wasted turns. |
| I5 | **Session hook mandates skill invocation before *any* response**, including questions and exploration. Two skills it steers to (`dispatching-parallel-agents`, `subagent-driven-development`) are fan-out-by-default. | SessionStart Superpowers hook | Ceremony and subagent spawning on trivial work. Mitigated in-repo: that skill states user instructions (CLAUDE.md) take precedence. |
| I6 | **Uniform GAUNTLET intensity.** The FRESH program correctly mandates SPEC→MVP→GAUNTLET→RELEASE with 6–8 critics (`docs/EA_DISCOVERY_GAUNTLET.md`). Right for statistical/money claims, wrong for a docstring fix — but nothing says so. | `docs/FRESH_RESEARCH_SPEC.md` §1.7 applied indiscriminately | Multi-agent gauntlets on Level-0/1 work. |
| I7 | **Irrelevant tool surface.** Loaded plugins/MCP: chrome-devtools, playwright, cloudflare, supabase, telegram, github. Two (`github`, `telegram`) fail to connect every session; others need auth. None are needed for MT5/Python research. | machine-level plugin config (out of scope to change) | Retry attempts + prompt weight. Documented, not modified. |
| I8 | **Full-suite reflex.** No stated targeted-test path, though tests separate cleanly by module. | no test matrix | Repeated 117-test runs for one-module changes. |
| I9 | **Durable knowledge lives only in user-level memory**, not in the repo. Memory is auto-loaded but user-scoped, unversioned, and can drift from the tree. Settled decisions (ORB has no edge; no rotation; spread30; holdout lock) get re-litigated when memory is not consulted. | no `DECISIONS.md` | Repeated re-derivation of dead ends. |
| I10 | **60 uncommitted paths**, including 8 new `docs/*.md` and 12 new setfiles. Working state is not recoverable from git. | repo hygiene | Resume cost; P2 risk. |

### 1.4 What is *not* wrong

- `.claude/settings.local.json` permission allowlist genuinely reduces prompts. Keep.
- The FRESH program's rigor (holdout guard, pre-registration, parity contracts) is the point of this repo. **Do not dilute it.**
- `docs/` reports are the research record. Do not delete or restructure.
- The user-level memory index is high quality and auto-loaded; repo files must **reference** it, not duplicate it.

---

## 2. Compact repository model

**Purpose.** Quantitative trading research and deployment tooling for MT5 (XAUUSD / NAS100): a Python simulation + walk-forward-optimization stack, MQL5 Expert Advisors, and a clean-room methodology program (FRESH) whose current output is the frozen candidate **UEP_v1**, in pre-registered forward confirmation until 2026-12-01.

**Source-of-truth hierarchy** (`docs/FRESH_RESEARCH_SPEC.md` §1.1, measured not assumed):
live MT5 account → MT5 tester on real ticks → raw broker tick data → Python. Python is never execution truth.

**Architecture.**
- `src/zgb_opti/` — MT5 optimization job automation (ini writing, launching, XML parsing, robustness, recommender).
- `src/zgb_sim/` — Python strategy simulators + shared primitives (`orb`, `orb_fast`, `fractal_breakout`, `tsmom`, `indicators`, `tick_loader`, `holdout_guard`, `wfo_helpers`).
- `scripts/` — one-shot research drivers (`fresh_*` = current program; `sim_*` / `compare_*` / `backfill_*` = historical).
- `ea/`, `research/eas/*/mql5/` — MQL5 EAs; `configs/sets/` — setfiles.
- `docs/`, `specs/` — the research record and EA specs.

**Commands** (verified this session): `.venv/Scripts/python.exe`, `PYTHONPATH=src`, `python -m pytest tests -q` → 117 collected. `cfx_sim` is a separate package with its own `pyproject.toml` and `testpaths`.

**Do-not-touch.** `output/`, `logs/`, `data/` (gitignored, ~1 GB); `cfx_sim/`, `haoming/`, `iqoption/`, `resume-site/` (untracked foreign trees); `*.ex5` (build artifacts — edit `.mq5` and compile); data at or after 2026-09-01 (holdout lock; violation is P0).

**Constraints.** Windows 11, PowerShell primary; MT5 terminal is a shared exclusive resource; MetaEditor compile required after `.mq5` edits; `HOLDOUT_START = 2026-09-01`.

---

## 3. Proposed changes

### Files to create
| Path | Purpose |
|---|---|
| `CLAUDE.md` | Root operating instructions: purpose, source of truth, architecture, commands, operating rules, severity, test matrix, resume protocol. |
| `docs/claude-ops/REPO_MAP.md` | Navigation map: path → purpose → when to read. Includes explicit do-not-ingest zones. |
| `docs/claude-ops/PROJECT_STATE.md` | Current objective, active work, open P0–P2, next action. Updated, not appended. |
| `docs/claude-ops/DECISIONS.md` | ~12 settled decisions that are repeatedly rediscovered. |
| `docs/claude-ops/OPEN_ISSUES.md` | P0–P2 only. |
| `docs/claude-ops/TASK_HANDOFF_TEMPLATE.md` | Compact handoff format. |
| `docs/claude-ops/NEW_PROJECT_BOOTSTRAP.md` | Reusable, project-agnostic bootstrap guide. |
| `docs/claude-ops/OPTIMIZATION_REPORT.md` | Release summary (Phase 4). |

### Files to update
| Path | Change |
|---|---|
| `README.md` | Stale 3-line stub → short accurate description + pointer to `CLAUDE.md`. Human-facing only. |

### Explicitly NOT changed
- `.claude/settings.local.json` (useful allowlist; `.claude/` is gitignored anyway).
- `.gitignore` (current patterns are correct; changing them risks hiding source of truth).
- Any machine-wide/global Claude configuration, plugins, MCP servers, or the Superpowers SessionStart hook.
- `haoming/CLAUDE.md`, `haoming/AGENTS.md` (foreign untracked project; auto-generated by `next dev`).
- All product code: `src/`, `scripts/`, `ea/`, `configs/`, `specs/`, and every existing `docs/*.md`.
- `cfx_sim/`, `iqoption/`, `resume-site/`.
- User-level memory files (referenced, not duplicated).

---

## 4. Expected efficiency benefits

- **Orientation:** ~10–25 recon tool calls → 3 file reads (~6–8 k tokens).
- **Context blowup:** explicit do-not-ingest list removes the ~3.5 GB foreign-tree and ~1 GB `output/` hazard from routine globbing.
- **Subagents:** single-lead default with hard caps (≤2 workers, ≤1 verifier, no recursion) replaces skill-driven fan-out on routine work.
- **Verification:** risk-tiered matrix — a docs edit no longer draws a 6-critic gauntlet; money/statistical claims still do.
- **Resume:** `PROJECT_STATE.md` + handoff template replace conversation replay.
- **Dead ends:** `DECISIONS.md` stops re-litigation of ORB/rotation/hedge/scope questions.

## 5. Risks

| Risk | Mitigation |
|---|---|
| Weakening the FRESH program's genuine rigor | Level 3 explicitly mandates the existing gauntlet for money/statistical/trading-logic/holdout work; `docs/FRESH_RESEARCH_SPEC.md` remains authoritative and is cited, not superseded. |
| Docs drifting from reality | Keep them short; `PROJECT_STATE.md` carries date + commit; `REPO_MAP.md` describes stable areas, not file inventories. |
| Duplicating user memory | Reference the memory index; do not copy its content. |
| Over-documentation | 7 new files, all short; no per-module docs, no generated inventories. |

## 6. Acceptance criteria

1. A future session orients using only `CLAUDE.md` + `REPO_MAP.md` + `PROJECT_STATE.md`.
2. Those three are accurate against the tree and cheap to read.
3. No existing repo instruction lost (nothing pre-existing deleted or rewritten except the stale `README.md` stub).
4. Ordinary work needs no full repo scan; do-not-ingest zones explicit.
5. Single-lead default; subagent caps explicit (≤2 workers, ≤1 verifier, no recursion).
6. Verification risk-proportionate and derived from real, verified commands.
7. P0–P3 severity and auto-iteration rules explicit.
8. No product behaviour changed — `git diff` touches no `src/`, `scripts/`, `ea/`, `configs/`, `specs/` file.
9. No global Claude configuration changed.
10. `python -m pytest tests -q` still collects 117 tests.
