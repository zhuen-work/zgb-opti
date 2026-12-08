"""Fix MT5-unparseable inline ; comments on BARE-BOOL setfile lines.

MT5 parses `_Key=value` up to end-of-line. On `||`-suffixed lines an inline
`; comment` lands in the lenient last field and is tolerated, but on a bare bool
(`_ORB_FractalConfirm=true   ; comment`) the whole `true   ; comment` fails to
convert -> the input silently falls back to the EA default (false). This moves any
such inline comment to its own `;` line above, leaving a clean `_Key=true/false`.

Idempotent. Run: python scripts/fix_setfile_inline_comments.py <file...>
Returns nonzero if any file still has a bare-bool inline comment after fixing.
"""
from __future__ import annotations
import re
import sys
from pathlib import Path

# bare-bool line with an inline ; comment -> move comment to its own line above
BARE_BOOL_COMMENT = re.compile(r"^(_\w+=(?:true|false))[ \t]+;[ \t]*([^\n]*)$", re.M)


def fix_text(text: str) -> tuple[str, int]:
    n = len(BARE_BOOL_COMMENT.findall(text))
    return BARE_BOOL_COMMENT.sub(r"; \2\n\1", text), n


def main(argv) -> int:
    bad = 0
    for f in argv:
        p = Path(f)
        if not p.exists():
            print(f"  MISSING: {f}"); bad += 1; continue
        text = p.read_text(encoding="utf-8")
        fixed, n = fix_text(text)
        if n:
            p.write_text(fixed, encoding="utf-8")
        # verify none remain
        remain = len(BARE_BOOL_COMMENT.findall(fixed))
        print(f"  {p.name}: fixed {n} line(s), {remain} remaining")
        if remain:
            bad += 1
    return 1 if bad else 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
