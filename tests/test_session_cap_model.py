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
