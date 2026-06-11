"""Tests for the 2026-06-01 live_check.py fixes:
  1. fetch_deals_with_sync_retry — guards the async MT5 history-sync lag after
     init_account() that produced a false "0 deals / UNRECONCILED" on 2026-06-01.
  2. load_stream_source — parses the deployed setfile so the stream-source mapping
     reflects live params instead of the stale hardcoded v6 table.
"""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import live_check as lc  # noqa: E402


def _rec(delta, gap, reconciled):
    return {"delta_actual": delta, "gap": gap, "reconciled": reconciled, "prior": 100.0}


def test_sync_retry_waits_until_history_syncs():
    """First 2 fetches return [] (terminal still syncing), 3rd returns the deals."""
    calls = {"n": 0}
    real_deals = ["d1", "d2"]

    def fetch_fn():
        calls["n"] += 1
        return [] if calls["n"] < 3 else list(real_deals)

    def reconcile_fn(deals):
        return _rec(-4938.0, 0.0, True) if deals else _rec(-4938.0, -4938.0, False)

    sleeps = []
    deals, rec, tries = lc.fetch_deals_with_sync_retry(
        fetch_fn, reconcile_fn, prior_balance=100.0,
        max_retries=6, sleep_s=0.01, sleep_fn=lambda s: sleeps.append(s))
    assert deals == real_deals
    assert rec["reconciled"] is True
    assert tries == 3
    assert len(sleeps) == 2  # retried twice before success


def test_sync_retry_no_retry_when_balance_flat():
    """No balance move -> empty deals are legitimate -> accept on first try, no sleep."""
    def fetch_fn():
        return []

    def reconcile_fn(deals):
        return _rec(0.0, 0.0, False)  # delta ~0 -> accepted via the |delta|<=1 branch

    sleeps = []
    deals, rec, tries = lc.fetch_deals_with_sync_retry(
        fetch_fn, reconcile_fn, prior_balance=100.0, sleep_fn=lambda s: sleeps.append(s))
    assert tries == 1
    assert sleeps == []


def test_sync_retry_gives_up_after_max():
    """A genuine unexplained gap (e.g. real deposit) exhausts retries then returns unreconciled."""
    def fetch_fn():
        return []

    def reconcile_fn(deals):
        return _rec(-5000.0, -5000.0, False)

    sleeps = []
    deals, rec, tries = lc.fetch_deals_with_sync_retry(
        fetch_fn, reconcile_fn, prior_balance=100.0, max_retries=4,
        sleep_s=0.01, sleep_fn=lambda s: sleeps.append(s))
    assert tries == 4
    assert rec["reconciled"] is False
    assert len(sleeps) == 3


def test_sync_retry_no_prior_balance_accepts_immediately():
    """First run (no marker) can't reconcile -> accept whatever deals are there."""
    deals, rec, tries = lc.fetch_deals_with_sync_retry(
        lambda: [], lambda d: _rec(None, None, False), prior_balance=None,
        sleep_fn=lambda s: (_ for _ in ()).throw(AssertionError("should not sleep")))
    assert tries == 1


# FB_v1 setfile format (load_stream_source rewired 2026-06-08): per-stream
# _S{i}_SwingN/SLATR/RR/HTPratio, magics 41001-6, NO hedge layer.
SAMPLE_SETFILE = """
_S1_Comment=FB_S1_N5_H0
_S1_SwingN=5
_S1_SLATR=4.0
_S1_RR=2.0
_S1_HTPratio=0.0
_S1_Risk=1.50
_S6_Comment=FB_S6_N5_H0.4
_S6_SwingN=5
_S6_SLATR=5.0
_S6_RR=4.0
_S6_HTPratio=0.4
_S6_Risk=1.50
"""


def test_load_stream_source_parses_parent_and_hedge():
    parents, hedges = lc.load_stream_source(SAMPLE_SETFILE)
    # FB parents are keyed 41001-6 (NOT the old v8 1111-6666).
    assert 41001 in parents
    assert "FB_S1_N5_H0" in parents[41001]
    assert "N=5" in parents[41001]
    assert "SL=4.0" in parents[41001]
    assert "RR=2.0" in parents[41001]
    assert "HTP=0.0" in parents[41001]
    assert 41006 in parents
    assert "RR=4.0" in parents[41006]
    assert "HTP=0.4" in parents[41006]
    # FB_v1 has NO hedge layer -> hedges map is empty.
    assert hedges == {}
    # must NOT carry any stale v8/ORB params.
    assert "ORB" not in parents[41001]
