# zee-wiki MCP server — design

**Date:** 2026-07-04
**Status:** Approved design, pending implementation plan

## Purpose

Expose the Obsidian vault `C:\Obsidian\Zee` as an MCP "wiki" so an MCP client
(Claude Code, Claude Desktop) can search, read, navigate, and write the notes on
demand — from any project, not just the `zgb-opti` session.

The vault currently surfaces two symlinked bodies of content:

- `zgb-opti/docs` → `C:\Users\Zhu-En\zgb-opti\docs` (25 files: WFO reports, specs, plans)
- `zgb-opti/memory` → `C:\Users\Zhu-En\.claude\projects\c--Users-Zhu-En-zgb-opti\memory`
  (133 notes with frontmatter + `[[wikilinks]]` + a `MEMORY.md` index)

**Problem it solves:** today this knowledge only reaches Claude when injected into
context, and `MEMORY.md` (30 KB) already exceeds its 24 KB load limit and truncates.
Search-on-demand makes every note reachable without pre-loading, and convention-aware
writes keep the index from drifting.

**Non-goal:** this is a retrieval/authoring layer, not analysis. It does not run
backtests or generate trading edges.

## Scope decision

The wiki root **is** the Obsidian vault `C:\Obsidian\Zee`. The server follows the
existing symlinks and reads/writes the real files behind them, so Obsidian's graph
view and the MCP wiki are always the same content — one source of truth.

## Architecture

A single Python **FastMCP** server communicating over **stdio**, run via
`uv run` / `python`. Lives in `mcp/zee-wiki/` inside the `zgb-opti` repo.

Internals are split into small, independently testable units:

- **`vault.py`** — path resolution + safety, file IO.
  - Resolves every incoming path relative to the vault root.
  - Confines all access to the vault root and its symlink targets; rejects
    path traversal (`..`, absolute paths outside the allowed roots) after
    resolving symlinks with `realpath`.
  - Knows the `memory` vs `docs` scopes.
- **`notes.py`** — content understanding.
  - Parse YAML frontmatter (graceful when absent).
  - Extract and resolve `[[wikilink]]` targets to note paths; flag unresolved links.
  - Parse and upsert the `MEMORY.md` index (`- [Title](file.md) — hook` lines).
  - Full-text search over note bodies with optional scope/type/tag filters.
- **`server.py`** — FastMCP tool definitions; thin wrappers over the above.

## Tool surface (7 tools)

### Read / search / graph

| Tool | Signature | Returns |
|------|-----------|---------|
| `search_notes` | `(query, scope?, type?, tag?)` | list of `{path, snippet, score}` |
| `read_note` | `(path)` | `{raw, frontmatter, outgoing_links}` |
| `list_notes` | `(scope?, type?, tag?)` | list of note paths + titles |
| `get_backlinks` | `(note)` | notes that `[[link]]` to `note` |
| `get_links` | `(note)` | outgoing links, resolved; broken ones flagged |
| `get_index` | `()` | parsed `MEMORY.md` as `{title, file, hook}[]` |

- `scope` ∈ `memory` | `docs` | `all` (default `all`).
- `type` filters on frontmatter `metadata.type` (`user` | `feedback` | `project` | `reference`).
- `tag` filters on frontmatter tags / inline tags.

### Write (convention-aware)

| Tool | Signature | Behavior |
|------|-----------|----------|
| `write_note` | `(path, content, frontmatter?)` | create/overwrite |
| `append_note` | `(path, text)` | append to an existing note |

**Write semantics:**

- Under `memory/`: validate required frontmatter (`name`, `description`,
  `metadata.type`). **Reject** with a clear message if missing. On success,
  upsert the single matching line in `MEMORY.md` (format
  `- [Title](file.md) — hook`), never touching other lines. Upsert is
  idempotent — writing the same note twice yields one index line.
- Under `docs/`: plain markdown, no frontmatter requirement, no index update.
- `delete_note` is intentionally **out of scope** (YAGNI; riskiest tool).

## Path safety

Every tool resolves its `path`/`note` argument through `vault.py`:

1. Reject absolute paths and `..` segments up front.
2. Join against the vault root, `realpath` to follow symlinks.
3. Confirm the resolved real path is inside one of the allowed real roots
   (vault root, `docs` target, `memory` target). Otherwise raise.

## Testing

`pytest` against a temporary fixture vault (a handful of fake `memory/` and
`docs/` notes with wikilinks and a `MEMORY.md`). No live MT5 / network. Cases:

- wikilink resolution (resolved + broken)
- `get_backlinks` correctness
- frontmatter validation reject (missing field) and accept
- `MEMORY.md` upsert idempotency (write same note twice → one line)
- path-traversal rejection (`..`, absolute path outside roots, symlink escape)
- `search_notes` scope/type/tag filtering

## Registration

Registered with Claude Code via `.mcp.json` (or `claude mcp add`), pointing at the
server entry (`uv run python -m zee_wiki` or equivalent). The implementation plan
documents the exact command and config block. Because the server is stdio-based and
reads the vault filesystem directly, Obsidian does **not** need to be running.

## Open questions

None outstanding. Location (`mcp/zee-wiki/` in `zgb-opti`) and tool set (no
`delete_note`) are decided.
