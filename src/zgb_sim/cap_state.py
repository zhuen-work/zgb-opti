"""Faithful Python port of the DT818_pro_v8 EA's UpdateCapStates() session-cap
state machine — the SAME logic that runs live, so it can be regression-tested.

The EA mixes two clocks: the per-broker-day key (`today = DayStart(TimeCurrent())`,
broker-midnight) and the per-session window (`TimeGMT()`, real UTC). On a broker
that is ahead of UTC (Vantage = UTC+3), broker-midnight lands at 21:00 UTC, so an
unbounded NY window (`hour >= NY_StartHour`) is already "in NY" at the broker-day
rollover the evening before — capturing the NY baseline pre-LDN. The fix bounds the
NY window at the broker-rollover UTC hour, mirroring how LDN is bounded by NY_start.

State is updated tick-by-tick via `update(broker_dt, utc_dt, bal)`; lock flags are
read after each call. Realized-only: session/day P&L = balance-change since the
captured baseline (exact on an EA-only account).
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime


def broker_rollover_utc_hour(broker_offset_h: int) -> int:
    """UTC hour at which the broker calendar day rolls over (broker-midnight in UTC).
    UTC+3 -> 21. UTC+0 -> 0."""
    return ((24 - broker_offset_h) % 24 + 24) % 24


@dataclass
class CapState:
    ldn_start_hour: int = 4
    ny_start_hour: int = 10
    broker_offset_h: int = 3
    session_pct: float = 4.5     # per-session cap (0 = off)
    day_pct: float = 9.0         # whole-day outer loss cap (0 = off)
    target_pct: float = 0.0      # whole-day outer target (0 = off)
    bounded_ny: bool = True      # True = fix (default); False = reproduce the live bug

    # day-outer
    g_global_day: date | None = field(default=None, init=False)
    g_global_bal_start: float = field(default=0.0, init=False)
    g_global_lock: bool = field(default=False, init=False)
    # per-session
    g_ldn_day: date | None = field(default=None, init=False)
    g_ldn_bal_start: float = field(default=0.0, init=False)
    g_ldn_lock: bool = field(default=False, init=False)
    g_ny_day: date | None = field(default=None, init=False)
    g_ny_bal_start: float = field(default=0.0, init=False)
    g_ny_lock: bool = field(default=False, init=False)

    def _in_ny(self, utc_hour: int) -> bool:
        if not self.bounded_ny:
            return utc_hour >= self.ny_start_hour          # BUG: no upper bound
        roll = broker_rollover_utc_hour(self.broker_offset_h)
        if roll <= self.ny_start_hour:
            roll = 24
        return self.ny_start_hour <= utc_hour < roll

    def update(self, broker_dt: datetime, utc_dt: datetime, bal: float) -> None:
        today = broker_dt.date()                            # DayStart(TimeCurrent())
        h = utc_dt.hour                                     # TimeGMT()

        # ---- whole-day OUTER cap ----
        if today != self.g_global_day:
            self.g_global_day = today
            self.g_global_bal_start = bal
            self.g_global_lock = False
        if not self.g_global_lock and self.g_global_bal_start > 0:
            day_pnl = bal - self.g_global_bal_start         # realized-since-midnight (EA-only acct)
            if self.target_pct > 0 and day_pnl >= self.g_global_bal_start * self.target_pct / 100.0:
                self.g_global_lock = True
            elif self.day_pct > 0 and day_pnl <= -self.g_global_bal_start * self.day_pct / 100.0:
                self.g_global_lock = True

        # ---- per-session caps (real-UTC windows) ----
        in_ldn = self.ldn_start_hour <= h < self.ny_start_hour
        in_ny = self._in_ny(h)

        if in_ldn and today != self.g_ldn_day:
            self.g_ldn_day = today
            self.g_ldn_bal_start = bal
            self.g_ldn_lock = False
        if in_ny and today != self.g_ny_day:
            self.g_ny_day = today
            self.g_ny_bal_start = bal
            self.g_ny_lock = False

        if self.session_pct > 0:
            if (in_ldn and not self.g_ldn_lock and self.g_ldn_bal_start > 0
                    and (bal - self.g_ldn_bal_start) <= -self.g_ldn_bal_start * self.session_pct / 100.0):
                self.g_ldn_lock = True
            if (in_ny and not self.g_ny_lock and self.g_ny_bal_start > 0
                    and (bal - self.g_ny_bal_start) <= -self.g_ny_bal_start * self.session_pct / 100.0):
                self.g_ny_lock = True

    # convenience: would a new parent entry in this session be blocked right now?
    def ldn_blocked(self) -> bool:
        return self.g_global_lock or self.g_ldn_lock

    def ny_blocked(self) -> bool:
        return self.g_global_lock or self.g_ny_lock
