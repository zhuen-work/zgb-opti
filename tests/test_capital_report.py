"""Validation tests for the capital/ROI/DD reporting layer (reporting only)."""
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import fresh_capital_report as cr  # noqa: E402


def synth(pnls, stops=None, start="2026-01-05"):
    n = len(pnls)
    ts = pd.date_range(start, periods=n, freq="7D", tz="UTC")
    return pd.DataFrame(dict(
        entry_ts=ts, exit_ts=ts + pd.Timedelta(hours=8),
        entry_px=100.0, exit_px=100.0,
        pnl_pts=pnls, exit_reason=["TIME"] * n,
        stop_dist_pts=stops if stops is not None else [400.0] * n))


def test_volume_normalization():
    assert cr.normalize_volume(0.014) == 0.01     # floor to step
    assert cr.normalize_volume(0.009) == 0.0      # below min -> no trade
    assert cr.normalize_volume(0.10) == 0.10
    assert cr.normalize_volume(250.0) == 100.0    # clamp to max
    assert cr.normalize_volume(0.999999) == 0.99  # floor, not round


def test_fixed_lot_pnl_conversion():
    t = cr.size_trades(synth([100.0, -50.0]), 10000, lot=0.10, risk_pct=None)
    assert list(t.usd.round(2)) == [10.0, -5.0]   # 1 USD/pt/lot measured


def test_risk_sizing_uses_stop_and_equity_compounding():
    # 1% of 10k = $100 risk; stop 400pt -> 0.25 lots exactly
    t = cr.size_trades(synth([400.0, 400.0], stops=[400.0, 400.0]),
                       10000, lot=None, risk_pct=1.0)
    assert t.lots.iloc[0] == 0.25
    assert t.usd.iloc[0] == 100.0
    # second trade sized on equity 10100 -> raw 0.2525 -> floors to 0.25
    assert t.lots_raw.iloc[1] == pytest.approx(0.2525, abs=1e-4)
    assert t.lots.iloc[1] == 0.25


def test_risk_sizing_skips_below_min():
    t = cr.size_trades(synth([100.0], stops=[50000.0]), 10000, None, 0.25)
    assert t.lots.iloc[0] == 0.0                  # $25 risk / 50k pt stop -> < 0.01
    met, *_ = cr.full_metrics(t, 10000, None)
    assert met["trade_count"] == 0
    assert met["trades_skipped_below_min_lot"] == 1


def test_roi_and_dd():
    t = cr.size_trades(synth([1000.0, -500.0, 800.0]), 10000, 0.10, None)
    met, bal, eps, _ = cr.full_metrics(t, 10000, None)
    assert met["roi_pct"] == pytest.approx(1.30, abs=0.01)    # +130 USD on 10k
    assert met["max_dd_usd_balance"] == pytest.approx(50.0)   # -500pt * 0.1
    assert met["max_dd_pct_balance"] == pytest.approx(50 / 10100 * 100, abs=0.01)
    assert met["return_over_dd"] == pytest.approx(130 / 50, abs=0.01)


def test_drawdown_duration_and_recovery():
    t = cr.size_trades(synth([100, -300, -200, 600]), 10000, 0.10, None)
    met, bal, eps, _ = cr.full_metrics(t, 10000, None)
    top = eps.iloc[0]
    assert top.dd_usd == pytest.approx(50.0)      # (300+200)*0.1
    assert pd.notna(top.recovery)                 # recovered by trade 4
    assert top.days == 14                         # 2 weekly steps trough->recovery span


def test_monthly_aggregation():
    pnls = [100.0] * 5
    t = cr.size_trades(synth(pnls, start="2026-01-05"), 10000, 0.10, None)
    met, bal, eps, mpct = cr.full_metrics(t, 10000, None)
    assert met["positive_month_share"] == 1.0
    assert abs(mpct.sum() - met["roi_pct"]) < 0.05  # near-additive at tiny returns


def test_compounding_vs_fixed():
    pnls = [500.0] * 10
    fixed = cr.size_trades(synth(pnls), 10000, 0.10, None)
    risk = cr.size_trades(synth(pnls), 10000, None, 1.0)
    assert fixed.usd.nunique() == 1               # fixed lot: constant USD
    assert risk.usd.iloc[-1] > risk.usd.iloc[0]   # compounding grows size


def test_monte_carlo_seed_reproducible():
    t = cr.size_trades(synth(list(np.tile([300.0, -200.0], 15))), 10000, 0.10, None)
    a = cr.monte_carlo(t, 10000, 0.10, None, n_paths=300)
    b = cr.monte_carlo(t, 10000, 0.10, None, n_paths=300)
    assert a["end_eq"] == b["end_eq"] and a["maxdd_pct"] == b["maxdd_pct"]
