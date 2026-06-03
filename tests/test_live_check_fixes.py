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


SAMPLE_SETFILE = """
_ORB_S1_Comment=ORB_S1_v8sp30_may30
_ORB_S1_RangeMinutes=60||60||1||60||60||N
_ORB_S1_FixedSL_Pts=400||400||1||400||400||N
_ORB_S1_RR_Ratio=4.0||4.0||1||4.0||4.0||N
_ORB_S1_HalfTP_Ratio=0.4||0.4||1||0.4||0.4||N
_ORB_S1_PendingExpireMinutes=240||240||1||240||240||N
_HEDGE_S1_Magic=8111||8111||1||8111||8111||N
_HEDGE_S1_Comment=ORB_S1r_v8sp30_may30
_HEDGE_S1_SLMult=1.0||1.0||1||1.0||1.0||N
_HEDGE_S1_TPMult=3.0||3.0||0.1||3.0||3.0||N  ; v6: TP = ExtPts x TPMult
"""


def test_load_stream_source_parses_parent_and_hedge():
    parents, hedges = lc.load_stream_source(SAMPLE_SETFILE)
    assert 1111 in parents
    assert "ORB_S1_v8sp30_may30" in parents[1111]
    assert "R=60" in parents[1111]
    assert "SL=400" in parents[1111]
    assert "RR=4.0" in parents[1111]
    assert "HTP=0.4" in parents[1111]
    assert 8111 in hedges
    assert "ORB_S1r_v8sp30_may30" in hedges[8111]
    assert "TPMult=3.0" in hedges[8111]
    assert "SLMult=1.0" in hedges[8111]
    # must NOT echo the stale hardcoded v6 params
    assert "v6 rank" not in parents[1111]
