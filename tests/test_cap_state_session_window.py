"""Regression test for the v8.10 NY-cap rollover bug (2026-06-04).

The EA keys session baselines off the BROKER day (midnight = 21:00 UTC on Vantage
UTC+3) but classifies sessions off real UTC. With an unbounded NY window
(`hour >= NY_start`), the NY baseline is captured at the 21:00 UTC broker rollover
the evening BEFORE the session — pre-LDN — so LDN's loss bleeds into NY's cap and
falsely locks NY. The fix bounds the NY window at the broker-rollover UTC hour.

Mirrors ea/DT818_pro_v8.mq5 UpdateCapStates() via src/zgb_sim/cap_state.py.
"""
import sys
from datetime import datetime, timezone, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from zgb_sim.cap_state import CapState  # noqa: E402

# UTC+3 broker, LDN 04:00 UTC, NY 10:00 UTC, rollover 21:00 UTC.
OFF = 3


def _utc(y, mo, d, h, mi=0):
    return datetime(y, mo, d, h, mi, tzinfo=timezone.utc)


def _broker(utc_dt):
    return utc_dt + timedelta(hours=OFF)


def _drive(cs, ticks):
    """ticks: list of (utc_dt, balance). Feeds each as (broker_dt, utc_dt, bal)."""
    for utc_dt, bal in ticks:
        cs.update(_broker(utc_dt), utc_dt, bal)


# Broker day 2026-06-04 = real-UTC 2026-06-03 21:00 -> 2026-06-04 21:00.
# LDN loses -8% (> 4.5% session cap, < 9% day cap); NY then opens flat.
DAY = [
    (_utc(2026, 6, 3, 21, 5), 100_000.0),   # broker-day rollover (the trap)
    (_utc(2026, 6, 4, 4, 0), 100_000.0),    # LDN open
    (_utc(2026, 6, 4, 7, 0),  92_000.0),    # LDN booked -8% -> LDN cap trips
    (_utc(2026, 6, 4, 10, 0), 92_000.0),    # NY open (flat since)
]


def test_rollover_bug_is_reproduced_when_unbounded():
    """Characterization: the unbounded NY window reproduces the live bug —
    NY is wrongly blocked by LDN's loss."""
    cs = CapState(ldn_start_hour=4, ny_start_hour=10, broker_offset_h=OFF,
                  session_pct=4.5, day_pct=9.0, bounded_ny=False)
    _drive(cs, DAY)
    assert cs.g_ldn_lock is True          # LDN correctly locks on its -8%
    assert cs.g_global_lock is False      # -8% < 9% day cap
    assert cs.ny_blocked() is True        # BUG: NY blocked by LDN's loss


def test_ny_free_after_contained_ldn_loss():
    """The fix (default): NY gets a fresh baseline at its real 10:00 UTC open, so a
    contained LDN loss does NOT block NY."""
    cs = CapState(ldn_start_hour=4, ny_start_hour=10, broker_offset_h=OFF,
                  session_pct=4.5, day_pct=9.0)   # default bounded_ny
    _drive(cs, DAY)
    assert cs.g_ldn_lock is True          # LDN still correctly locks
    assert cs.g_global_lock is False      # day outer not tripped
    assert cs.ny_blocked() is False       # FIXED: NY free


def test_ny_still_locks_on_its_own_loss():
    """The fix must not disable NY's own cap: an NY-session loss > 4.5% still locks NY."""
    cs = CapState(ldn_start_hour=4, ny_start_hour=10, broker_offset_h=OFF,
                  session_pct=4.5, day_pct=9.0)
    _drive(cs, DAY + [(_utc(2026, 6, 4, 14, 0), 87_000.0)])  # NY loses -5k from 92k (-5.4%)
    assert cs.ny_blocked() is True


def test_ny_only_day_unaffected():
    """Regression guard for the days that already worked (06-01/06-03): LDN never trades,
    NY trades freely. Fix must not change this."""
    cs = CapState(ldn_start_hour=4, ny_start_hour=10, broker_offset_h=OFF,
                  session_pct=4.5, day_pct=9.0)
    day = [
        (_utc(2026, 6, 3, 21, 5), 100_000.0),   # rollover
        (_utc(2026, 6, 4, 7, 0), 100_000.0),    # LDN window, no trade (flat)
        (_utc(2026, 6, 4, 10, 0), 100_000.0),   # NY open, flat
    ]
    _drive(cs, day)
    assert cs.g_ldn_lock is False
    assert cs.ny_blocked() is False             # NY free to trade


def test_overnight_window_captures_no_session_baseline():
    """Between rollover (21:00) and LDN (04:00) UTC, neither session is active, so no
    baseline is captured — the root-cause window is fully closed."""
    cs = CapState(ldn_start_hour=4, ny_start_hour=10, broker_offset_h=OFF,
                  session_pct=4.5, day_pct=9.0)
    _drive(cs, [(_utc(2026, 6, 3, 22, 0), 100_000.0),   # 22:00 UTC (new broker day)
                (_utc(2026, 6, 4, 2, 0), 100_000.0)])    # 02:00 UTC pre-LDN
    assert cs.g_ny_day is None                  # NY baseline NOT captured overnight
    assert cs.g_ldn_day is None                 # LDN baseline NOT captured overnight


def test_fix_holds_at_broker_offset_plus_2():
    """DST / +2 broker: rollover hour is 22:00; the bug must still not appear."""
    off = 2
    cs = CapState(ldn_start_hour=4, ny_start_hour=10, broker_offset_h=off,
                  session_pct=4.5, day_pct=9.0)
    day = [
        (_utc(2026, 6, 3, 22, 5), 100_000.0),               # rollover at 22:00 UTC for +2
        (_utc(2026, 6, 4, 4, 0),  100_000.0),               # LDN open (flat)
        (_utc(2026, 6, 4, 7, 0),  92_000.0),                # LDN -8%
        (_utc(2026, 6, 4, 10, 0), 92_000.0),                # NY open
    ]
    for u, b in day:
        cs.update(u + timedelta(hours=off), u, b)
    assert cs.g_ldn_lock is True
    assert cs.ny_blocked() is False             # NY free despite LDN loss


def test_day_outer_still_binds_both_sessions():
    """The day outer (9%) still blocks NY when the whole day is deep enough, even with
    a fresh NY baseline."""
    cs = CapState(ldn_start_hour=4, ny_start_hour=10, broker_offset_h=OFF,
                  session_pct=4.5, day_pct=9.0)
    day = [
        (_utc(2026, 6, 3, 21, 5), 100_000.0),
        (_utc(2026, 6, 4, 4, 0), 100_000.0),
        (_utc(2026, 6, 4, 7, 0),  90_500.0),   # LDN -9.5% -> day outer (9%) trips
        (_utc(2026, 6, 4, 10, 0), 90_500.0),   # NY open
    ]
    _drive(cs, day)
    assert cs.g_global_lock is True
    assert cs.ny_blocked() is True            # blocked by day outer, not NY session
