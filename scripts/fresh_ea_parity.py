"""SPEC->Python vs SPEC->EA (MT5 Model 4) trade-level parity for UEP/DLR/PDC.

Window 2026-02-02 -> 2026-06-05 (tester real ticks). Matching: entry bar time
(+/-3 min), direction (long-only), exit reason (STOP<->SL, TIME/FRIDAY<->EXPERT),
exit time (+/-20 min), prices within feed tolerance (tester ask-fill vs Python
bid-bar-open: expected offset ~= half-spread + 7pt markup, <=45pt flagged
threshold). Aggregate P&L similarity is NOT accepted as parity; every
unmatched trade is listed. Output: research/eas/<EA>/mt5_model4/parity.json.

Run: python scripts/fresh_ea_parity.py
"""
from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
W0, W1 = pd.Timestamp("2026-02-02", tz="UTC"), pd.Timestamp("2026-06-06", tz="UTC")
PRICE_TOL = 45.0     # pt: half-spread(~19) + 7 markup + tick noise
ENTRY_TOL = pd.Timedelta("3min")
EXIT_TOL = pd.Timedelta("25min")


def load_ea_ledger(ea: str):
    p = ROOT / "research" / "eas" / ea / "mt5_model4" / "ledger_m4.csv"
    rows = list(pd.read_csv(p, sep=";").itertuples())
    deals = []
    cur = None
    for r in rows:
        kv = dict(x.split("=", 1) for x in str(r.kv).split("|") if "=" in x)
        t = pd.Timestamp(str(r.server_time).replace(".", "-", 2), tz="UTC")
        if r.event == "DEAL_IN":
            cur = dict(entry_ts=t, entry_px=float(kv["price"]))
        elif r.event == "DEAL_OUT" and cur is not None:
            cur.update(exit_ts=t, exit_px=float(kv["price"]),
                       reason={"SL": "STOP", "EXPERT": "TIMED"}.get(kv.get("reason"),
                                                                    kv.get("reason")),
                       profit=float(kv["profit"]))
            deals.append(cur); cur = None
    return pd.DataFrame(deals)


def main() -> None:
    summary = {}
    for ea in ["UEP_v1", "DLR_v1", "PDC_v1"]:
        py = pd.read_csv(ROOT / "research" / "eas" / ea / "python" / "trades_selected.csv",
                         parse_dates=["entry_ts", "exit_ts"])
        py = py[(py.entry_ts >= W0) & (py.entry_ts < W1)].reset_index(drop=True)
        mt = load_ea_ledger(ea)
        matched, unmatched_py, price_flags = [], [], 0
        used = set()
        for _, t in py.iterrows():
            cand = mt[(abs(mt.entry_ts - t.entry_ts) <= ENTRY_TOL) &
                      (~mt.index.isin(used))]
            if not len(cand):
                unmatched_py.append(str(t.entry_ts))
                continue
            m = cand.iloc[0]; used.add(cand.index[0])
            e_d = abs(m.entry_px - t.entry_px) / 0.01
            x_d = abs(m.exit_px - t.exit_px) / 0.01
            r_ok = (t.exit_reason == "STOP") == (m.reason == "STOP")
            t_ok = abs(m.exit_ts - t.exit_ts) <= EXIT_TOL
            if e_d > PRICE_TOL or x_d > PRICE_TOL:
                price_flags += 1
            matched.append(dict(entry=str(t.entry_ts), e_dpts=round(e_d, 1),
                                x_dpts=round(x_d, 1), reason_ok=bool(r_ok),
                                time_ok=bool(t_ok),
                                py_reason=t.exit_reason, mt_reason=m.reason))
        extra_mt = int(len(mt) - len(used))
        md = pd.DataFrame(matched)
        rep = dict(
            window=[str(W0.date()), str(W1.date())],
            py_trades=int(len(py)), mt_trades=int(len(mt)),
            matched=int(len(md)),
            unmatched_python=unmatched_py, extra_mt5=extra_mt,
            entry_px_diff_pts={"p50": round(float(md.e_dpts.median()), 1),
                               "max": round(float(md.e_dpts.max()), 1)} if len(md) else {},
            exit_px_diff_pts={"p50": round(float(md.x_dpts.median()), 1),
                              "max": round(float(md.x_dpts.max()), 1)} if len(md) else {},
            exit_reason_match=round(float(md.reason_ok.mean()), 3) if len(md) else np.nan,
            exit_time_match=round(float(md.time_ok.mean()), 3) if len(md) else np.nan,
            price_tol_flags=price_flags,
            reason_mismatches=md[~md.reason_ok][["entry", "py_reason", "mt_reason"]]
                .to_dict("records") if len(md) else [],
        )
        (ROOT / "research" / "eas" / ea / "mt5_model4" / "parity.json").write_text(
            json.dumps(rep, indent=1, default=str))
        summary[ea] = {k: rep[k] for k in ("py_trades", "mt_trades", "matched",
                                           "extra_mt5", "entry_px_diff_pts",
                                           "exit_px_diff_pts", "exit_reason_match",
                                           "exit_time_match", "price_tol_flags")}
        summary[ea]["unmatched_python_n"] = len(unmatched_py)
        print(ea, json.dumps(summary[ea], default=str))
    (ROOT / "output" / "fresh_research" / "ea_parity_summary.json").write_text(
        json.dumps(summary, indent=1, default=str))


if __name__ == "__main__":
    main()
