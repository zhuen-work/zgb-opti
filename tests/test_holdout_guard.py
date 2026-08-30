"""Holdout guard tests — a violation reaching research code is P0.

Gauntlet P1-1 (2026-08-30): guard is FAIL-CLOSED — frames whose timestamps
cannot be located raise instead of passing. Test-log pollution fix: override
tests point the audit log at a temp file (monkeypatched _LOG).
"""
import json
import os

import pandas as pd
import pytest

import zgb_sim.holdout_guard as hg
from zgb_sim.holdout_guard import (HOLDOUT_START, HoldoutViolation,
                                   check_range, enforce_frame)


def _frame(ts_list):
    return pd.DataFrame({"ts": pd.to_datetime(ts_list, utc=True),
                         "bid": 1.0, "ask": 1.0})


def test_pre_holdout_passes():
    df = _frame(["2026-08-14 12:00", "2026-08-31 23:59"])
    assert len(enforce_frame(df, source="test")) == 2
    check_range("2026-08-31 23:59:59", source="test")


def test_boundary_and_post_holdout_blocked(monkeypatch):
    monkeypatch.delenv("FRESH_HOLDOUT_RELEASE", raising=False)
    with pytest.raises(HoldoutViolation):
        enforce_frame(_frame(["2026-09-01 00:00"]), source="test")
    with pytest.raises(HoldoutViolation):
        enforce_frame(_frame(["2026-08-30", "2026-09-02"]), source="test")
    with pytest.raises(HoldoutViolation):
        check_range("2026-09-01", source="test")


def test_naive_timestamps_are_guarded(monkeypatch):
    monkeypatch.delenv("FRESH_HOLDOUT_RELEASE", raising=False)
    df = pd.DataFrame({"ts": pd.to_datetime(["2026-09-05 10:00"])})  # naive
    with pytest.raises(HoldoutViolation):
        enforce_frame(df, source="test")


# ---- fail-closed additions (gauntlet P1-1) ----

def test_missing_ts_column_fails_closed(monkeypatch):
    monkeypatch.delenv("FRESH_HOLDOUT_RELEASE", raising=False)
    df = pd.DataFrame({"time": pd.to_datetime(["2026-09-15"], utc=True)})
    with pytest.raises(HoldoutViolation):
        enforce_frame(df, source="test")           # renamed column


def test_datetime_index_is_guarded(monkeypatch):
    monkeypatch.delenv("FRESH_HOLDOUT_RELEASE", raising=False)
    df = _frame(["2026-09-15 10:00"]).set_index("ts")
    with pytest.raises(HoldoutViolation):
        enforce_frame(df, source="test")
    ok = _frame(["2026-08-01 10:00"]).set_index("ts")
    assert len(enforce_frame(ok, source="test")) == 1


@pytest.mark.parametrize("unit,factor", [("s", 1), ("ms", 1e3), ("us", 1e6)])
def test_epoch_integer_columns_are_guarded(monkeypatch, unit, factor):
    monkeypatch.delenv("FRESH_HOLDOUT_RELEASE", raising=False)
    post = int(pd.Timestamp("2026-09-15", tz="UTC").timestamp() * factor)
    pre = int(pd.Timestamp("2026-08-01", tz="UTC").timestamp() * factor)
    with pytest.raises(HoldoutViolation):
        enforce_frame(pd.DataFrame({"ts": [post]}), source="test")
    assert len(enforce_frame(pd.DataFrame({"ts": [pre]}), source="test")) == 1


def test_override_disabled_by_default():
    assert os.environ.get("FRESH_HOLDOUT_RELEASE", "") != "1"


def test_override_allows_and_logs(monkeypatch, tmp_path):
    monkeypatch.setenv("FRESH_HOLDOUT_RELEASE", "1")
    monkeypatch.setattr(hg, "_LOG", tmp_path / "access.jsonl")  # no prod-log pollution
    out = enforce_frame(_frame(["2026-09-03 08:00"]), source="test_override")
    assert len(out) == 1
    rec = json.loads((tmp_path / "access.jsonl").read_text().strip())
    assert rec["source"] == "test_override" and "2026-09-03" in rec["max_data_ts"]


def test_lock_constant_matches_lock_file():
    lock = json.loads(open("output/fresh_research/HOLDOUT_LOCK.json").read())
    assert str(HOLDOUT_START) == "2026-09-01 00:00:00+00:00"
    assert lock["holdout_start"].startswith("2026-09-01")
