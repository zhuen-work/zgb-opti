# NEW_PROJECT_BOOTSTRAP — reusable Claude operating setup

Project-agnostic. Copy this file into any repository and follow it once. It takes about an hour and
pays for itself in the first few sessions.

Goal: **maximum outcome quality per minimum context, tool calls, subagents, and repeated work.**

---

## The four files

Create exactly these. More documentation is not better documentation.

| File | Answers | Lifetime |
|---|---|---|
| `CLAUDE.md` (root) | What is this, where is the truth, how do I run it, how do I behave here | Stable — edit rarely |
| `docs/claude-ops/REPO_MAP.md` | Where things are and **when to open them** | Stable — edit on structural change |
| `docs/claude-ops/PROJECT_STATE.md` | What is happening right now | Volatile — replaced, never appended |
| `docs/claude-ops/DECISIONS.md` | What is already settled | Append-only, one line per decision |

Optional, only if they earn it: `OPEN_ISSUES.md` (P0–P2 only) and `TASK_HANDOFF_TEMPLATE.md`.

## One reconnaissance pass

Do this once, as the lead, in roughly ten tool calls. Do not spawn agents to explore.

1. Root listing + directory sizes — find the multi-GB hazards before reading anything.
2. Existing `CLAUDE.md` / `AGENTS.md` / `README` / package manifests / build + test config.
3. `.claude/` and any repo-local agents, commands, hooks, skills, MCP config.
4. `git status`, `git log --oneline -12`, branch list, `.gitignore`.
5. Targeted greps to answer specific questions — never a recursive read of the tree.

If the repo already has Claude configuration, **audit and improve it**. Do not overwrite it.

## CLAUDE.md skeleton

```
# Project          one paragraph: what it is and what it is for
# Source of Truth  authoritative locations, and the hierarchy when sources disagree
# Architecture     a table of important modules — no file inventories
# Commands         install / test / targeted test / build / lint — verified, never invented
# Operating Rules  the list below
# Never Ingest     directories that must stay out of context
# Verification Matrix   change type → cheapest sufficient check
# Severity         P0–P3 with auto-iterate rules
# Resume Protocol  read these three files, then only what the task needs
```

## Operating rules

The generic workflow (SPEC → MVP → GAUNTLET → RELEASE, single lead, ≤2 workers + ≤1 verifier,
no recursion, bounded repair loops, evidence-based release) lives in the user-global `build`
skill and `verifier` agent (`~/.claude/skills/build/`, `~/.claude/agents/verifier.md`).
**Do not paste it into the project's `CLAUDE.md`.** Write one pointer line to `build`, then only
project-specific overrides, e.g.:

- Conceptual roles in project docs ("critic", "architect") are not a mandate to spawn agents.
- Name the skills/plugins that are irrelevant here so they are not reached for by reflex.
- Where P3s are recorded, and which fixes are out of scope (machine config, other projects).
- Domain invariants (data handling, evidence labelling, protected files, deployment rules).

## Severity

- **P0** invalid or catastrophic · **P1** material correctness · **P2** important robustness/quality ·
  **P3** nice-to-have.
- Auto-iterate P0–P2. Record P3.

## Verification levels

| Level | Example | Verification |
|---|---|---|
| 0 | Docs, comments, formatting | Read the diff |
| 1 | Small helper, routine fix, one component | Targeted tests + lint/typecheck + self-review |
| 2 | Data transforms, complex logic, APIs, significant refactor | Targeted + broader tests, edge cases, adversarial self-review |
| 3 | Money, statistical claims, security, auth, irreversible migrations | Independent verifier tasked to **falsify**, plus broad regression |

Level is set by **consequence, not size**. A one-line change to a risk multiplier is Level 3.
Build the matrix from commands that actually exist in the repo.

## Never-ingest list

Name the real ones: dependency directories, build output, coverage, caches, large logs, datasets,
media, vendored code, archives — and, in a working tree that hosts more than one project, the other
projects. Prefer documenting them over changing `.gitignore`; never hide a source-of-truth file.

## Keeping it alive

- After substantial work: **replace** `PROJECT_STATE.md`, add any new settled decision to
  `DECISIONS.md`.
- Date-stamp `PROJECT_STATE.md` with a commit hash.
- If a file starts growing a history section, it is being appended to. Trim it back.
- Delete anything nobody reads. An inaccurate map is worse than none.

## Gauntlet for the setup itself

Give one verifier **only** the acceptance criteria, the diff, and the new files — not the
transcript. Ask it to falsify: contradictions, instructions that would cause unnecessary subagent
spawning or recursion, inaccurate commands, missing critical paths, lost pre-existing instructions,
accidental behaviour changes. Fix P0–P2, record P3, re-verify only what changed.
