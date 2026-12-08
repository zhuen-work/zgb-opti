# zgb-opti

Quantitative trading research and deployment tooling for MetaTrader 5 (XAUUSD, some NAS100):
a Python simulation and walk-forward-optimization stack (`src/zgb_sim`), MT5 optimization job
automation (`src/zgb_opti`), MQL5 Expert Advisors (`ea/`, `research/eas/`), and the research
record (`docs/`, `specs/`).

Current program: **FRESH** — a clean-room methodology study (`docs/FRESH_RESEARCH_SPEC.md`) whose
frozen candidate **UEP_v1** is in pre-registered forward confirmation until 2026-12-01.

## Quick start

```bash
PYTHONPATH=src .venv/Scripts/python.exe -m pytest tests -q       # 117 tests
PYTHONPATH=src .venv/Scripts/python.exe -m zgb_opti.cli --help
```

## Orientation

- `CLAUDE.md` — operating instructions, commands, source-of-truth hierarchy, verification levels
- `docs/claude-ops/REPO_MAP.md` — where things live and when to open them
- `docs/claude-ops/PROJECT_STATE.md` — what is happening right now
- `docs/claude-ops/DECISIONS.md` — what is already settled

Note: `cfx_sim/`, `haoming/`, `iqoption/` and `resume-site/` sit in this working directory but are
separate, untracked projects.
