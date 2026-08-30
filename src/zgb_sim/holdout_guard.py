"""Holdout enforcement — output/fresh_research/HOLDOUT_LOCK.json (2026-09-01).

Research loaders call enforce_frame() (or check_range()) on every load. Data
timestamped >= HOLDOUT_START raises HoldoutViolation unless the RELEASE
override is active. Override:
  - env FRESH_HOLDOUT_RELEASE=1  (disabled by default)
  - every overridden access is appended to
    output/fresh_research/holdout_access_log.jsonl with timestamp, caller
    script, argv, and the caller file's sha256.
A holdout violation in research code is P0.
"""
from __future__ import annotations

import hashlib
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

HOLDOUT_START = pd.Timestamp("2026-09-01 00:00:00", tz="UTC")
_ROOT = Path(__file__).resolve().parents[2]
_LOG = _ROOT / "output" / "fresh_research" / "holdout_access_log.jsonl"


class HoldoutViolation(RuntimeError):
    """Attempted access to locked holdout data without RELEASE override."""


def _override_active() -> bool:
    return os.environ.get("FRESH_HOLDOUT_RELEASE", "") == "1"


def _log_override(source: str, max_ts: str) -> None:
    caller = Path(sys.argv[0]).resolve() if sys.argv and sys.argv[0] else None
    code_hash = None
    try:
        if caller and caller.exists():
            code_hash = hashlib.sha256(caller.read_bytes()).hexdigest()
    except OSError:
        pass
    rec = {
        "accessed_at": datetime.now(timezone.utc).isoformat(),
        "source": source,
        "max_data_ts": max_ts,
        "caller": str(caller),
        "argv": sys.argv,
        "caller_sha256": code_hash,
    }
    _LOG.parent.mkdir(parents=True, exist_ok=True)
    with open(_LOG, "a", encoding="utf-8") as f:
        f.write(json.dumps(rec) + "\n")


def check_range(end_ts, source: str = "") -> None:
    """Guard a requested load range end. Raises unless override is active."""
    end = pd.Timestamp(end_ts)
    if end.tzinfo is None:
        end = end.tz_localize("UTC")
    if end < HOLDOUT_START:
        return
    if _override_active():
        _log_override(source or "check_range", str(end))
        return
    raise HoldoutViolation(
        f"Requested range end {end} >= holdout start {HOLDOUT_START} "
        f"(source={source!r}). Set FRESH_HOLDOUT_RELEASE=1 only for "
        f"RELEASE validation; access is logged.")


def enforce_frame(df: pd.DataFrame, ts_col: str = "ts",
                  source: str = "") -> pd.DataFrame:
    """Guard a loaded DataFrame. Raises if it contains holdout rows.

    FAIL-CLOSED (gauntlet P1-1, 2026-08-30): a frame whose timestamps cannot
    be located/interpreted raises instead of passing. Accepts the ts column or
    a DatetimeIndex; integer epoch columns are interpreted by magnitude
    (s/ms/us/ns), never fed to pd.to_datetime as raw ns.
    """
    if df is None or not len(df):
        return df
    if ts_col in df.columns:
        raw = df[ts_col]
    elif isinstance(df.index, pd.DatetimeIndex):
        raw = df.index.to_series()
    else:
        raise HoldoutViolation(
            f"holdout guard cannot locate timestamps (no {ts_col!r} column, "
            f"no DatetimeIndex) in frame from {source!r} — refusing to pass "
            f"unguarded data (fail-closed)")
    if pd.api.types.is_integer_dtype(raw) or pd.api.types.is_float_dtype(raw):
        v = float(pd.Series(raw).max())
        # epoch magnitude heuristic: s ~1e9, ms ~1e12, us ~1e15, ns ~1e18
        unit = ("s" if v < 1e11 else "ms" if v < 1e14 else
                "us" if v < 1e17 else "ns")
        ts = pd.to_datetime(raw, unit=unit, utc=True)
    else:
        ts = pd.to_datetime(raw)
    if isinstance(ts, pd.Series) and getattr(ts.dt, "tz", None) is None:
        ts = ts.dt.tz_localize("UTC")
    elif isinstance(ts, pd.DatetimeIndex) and ts.tz is None:
        ts = ts.tz_localize("UTC")
    mx = ts.max()
    if mx < HOLDOUT_START:
        return df
    if _override_active():
        _log_override(source or "enforce_frame", str(mx))
        return df
    raise HoldoutViolation(
        f"Loaded data reaches {mx} >= holdout start {HOLDOUT_START} "
        f"(source={source!r}). Set FRESH_HOLDOUT_RELEASE=1 only for "
        f"RELEASE validation; access is logged.")
