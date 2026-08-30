"""Execution-lab differ v2 — event-level Python vs MT5, gauntlet-hardened.

Gauntlet fixes (2026-08-30):
  - WINDOW-SCOPED loading: each experiment is read ONLY from its designated
    window's ledger (trigger-month -> w1..w4); spurious re-fire rows in other
    windows are ignored by construction, not by luck.
  - MODIFY SEQUENCES compared (count + level sequence + times), material.
  - Both RAW and TRANSFORMED (+7pt/side, ledger_python_m7.csv) comparisons
    computed and persisted in one run of this script.
  - EXACT (0pt/0ms) metrics reported alongside tolerance metrics.
  - Vacuous matches (both sides absent) labeled VACUOUS, not counted OK.
  - Manual annotations (root_cause/fix/retest_status) PRESERVED across reruns
    by (experiment_id, engines, field) merge from the existing ledger.

Run: python scripts/fresh_exec_lab_diff.py
"""
from __future__ import annotations

import csv
import json
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
LAB = ROOT / "output" / "fresh_research" / "execution_lab"
OUT = ROOT / "output" / "fresh_research"

TOL_PTS = 2.0
TOL_MS = 1500
WINDOW_OF_MONTH = {2: "w1", 3: "w2", 5: "w3", 6: "w4"}


def scenario_windows() -> dict:
    m = {}
    for r in csv.DictReader(open(LAB / "scenarios.csv"), delimiter=";"):
        month = int(r["trigger"].split(".")[1])
        m[r["id"]] = WINDOW_OF_MONTH[month]
    return m


def parse_kv(s: str) -> dict:
    d = {}
    for part in str(s).split("|"):
        if "=" in part:
            k, v = part.split("=", 1)
            d[k] = v
    return d


def load_mt5(model: str, windows: dict) -> dict:
    """{exp_id: summary} — each experiment read only from its own window."""
    out = {}
    for eid, w in windows.items():
        f = LAB / f"ledger_mt5_{w}{model}.csv"
        if not f.exists():
            continue
        s = out.setdefault(eid, {"modifies": [], "retcodes": [], "events": 0,
                                 "retries": 0})
        for r in csv.DictReader(open(f, encoding="utf-8"), delimiter=";"):
            if r["experiment_id"] != eid:
                continue
            s["events"] += 1
            kv = parse_kv(r.get("kv", ""))
            ev = r["event"]
            if ev == "RESULT":
                s["retcodes"].append(kv.get("retcode"))
            if ev == "RETRY":
                s["retries"] += 1
            if ev == "DEAL_IN" and "fill_time" not in s:
                s["fill_price"] = float(kv["price"])
                s["fill_time"] = int(kv["deal_time_msc"])
            if ev == "DEAL_OUT":
                s["exit_price"] = float(kv["price"])
                s["exit_time"] = int(kv["deal_time_msc"])
                s["exit_reason"] = {"SL": "SL", "TP": "TP",
                                    "EXPERT": "TIMED_CLOSE"}.get(
                    kv.get("reason"), kv.get("reason"))
                s["profit"] = s.get("profit", 0.0) + float(kv["profit"])
                s["swap"] = s.get("swap", 0.0) + float(kv["swap"])
            if ev == "MODIFY_RESULT" and kv.get("retcode") == "DONE":
                s.setdefault("_pending_mod_ok", True)
            if ev == "MODIFY_REQUEST":
                s["_last_mod"] = (int(r["time_msc"]), kv.get("new_sl"))
            if ev == "MODIFY_RESULT":
                if kv.get("retcode") == "DONE" and "_last_mod" in s:
                    s["modifies"].append(s.pop("_last_mod"))
                else:
                    s.pop("_last_mod", None)
            if ev == "PENDING_DELETED":
                s["exit_reason"] = "TIMED_DELETE"
            if ev == "REJECT" or (ev == "RESULT" and
                                  kv.get("retcode") == "MARKET_CLOSED"):
                s["rejected"] = kv.get("retcode", "MARKET_CLOSED")
    return out


def load_py(path: Path) -> dict:
    out = {}
    for r in csv.DictReader(open(path, encoding="utf-8"), delimiter=";"):
        eid = r["experiment_id"]
        s = out.setdefault(eid, {"modifies": [], "events": 0})
        s["events"] += 1
        ev = r["event"]
        if ev == "FILL":
            s["fill_price"] = float(r["fill_price"])
            s["fill_time"] = int(r["time_msc"])
        if ev == "MODIFY_SL":
            s["modifies"].append((int(r["time_msc"]), r["effective_sl"]))
        if ev == "EXIT":
            s["exit_price"] = float(r["exit_price"])
            s["exit_time"] = int(r["time_msc"])
            s["exit_reason"] = r["exit_reason"]
            s["profit"] = float(r["gross_pnl"])
        if ev == "PENDING_DELETED":
            s["exit_reason"] = "TIMED_DELETE"
        if ev == "REJECT":
            s["rejected"] = r["retcode"]
    return out


def seq_match(a: list, b: list) -> tuple[bool, str]:
    if len(a) != len(b):
        return False, f"count {len(a)} vs {len(b)}"
    for (ta, la), (tb, lb) in zip(a, b):
        if abs(float(la or 0) - float(lb or 0)) > TOL_PTS * 0.01:
            return False, f"level {la} vs {lb}"
        if abs(ta - tb) > TOL_MS:
            return False, f"time d={abs(ta-tb)}ms"
    return True, ""


def diff(py: dict, mt: dict, label: str, ledger: list) -> dict:
    st = {"n": 0, "fill_exact_0pt_0ms": 0, "fill_ok_tol": 0,
          "exit_reason_match": 0, "exit_exact_0pt_0ms": 0, "exit_ok_tol": 0,
          "modify_seq_match": 0, "modify_seq_total": 0,
          "vacuous": 0, "material": 0}
    for eid in sorted(set(py) | set(mt)):
        p, m = py.get(eid), mt.get(eid)
        st["n"] += 1

        def add(cls, sev, field, pv, mv, note=""):
            ledger.append({"experiment_id": eid, "engines": label,
                           "field": field, "python": pv, "other": mv,
                           "class": cls, "severity": sev, "note": note,
                           "root_cause": "", "fix": "", "retest_status": ""})

        if p is None or m is None:
            add("EA_STATE" if p else "PYTHON_LOGIC", "P1", "presence",
                bool(p), bool(m))
            st["material"] += 1
            continue
        # rejection parity (session gate etc.)
        pr, mr = p.get("rejected"), m.get("rejected")
        if (pr is None) != (mr is None):
            add("SESSION", "P1", "rejection", pr, mr)
            st["material"] += 1
            continue
        if pr is not None and mr is not None:
            st["vacuous"] += 1        # agree-by-rejection; excluded from fill/exit stats
            continue
        # entry
        fp, fm = p.get("fill_price"), m.get("fill_price")
        if fp is None and fm is None:
            st["vacuous"] += 1        # both unfilled pendings
        elif fp is None or fm is None:
            add("FILL", "P1", "fill_presence", fp, fm)
            st["material"] += 1
        else:
            dpts = abs(fp - fm) / 0.01
            dt = abs(p["fill_time"] - m["fill_time"])
            if dpts == 0 and dt == 0:
                st["fill_exact_0pt_0ms"] += 1
            if dpts <= TOL_PTS and dt <= TOL_MS:
                st["fill_ok_tol"] += 1
            else:
                add("FILL", "P2" if dpts <= 10 else "P1", "fill",
                    f"{fp}@{p['fill_time']}", f"{fm}@{m['fill_time']}",
                    f"d={dpts:.1f}pt/{dt}ms")
                st["material"] += 1
        # exit
        er_p, er_m = p.get("exit_reason"), m.get("exit_reason")
        if er_p is not None and er_p == er_m:
            st["exit_reason_match"] += 1
        elif er_p != er_m:
            add("SL_TP" if {"SL", "TP"} & {er_p, er_m} else "ORDER_STATE",
                "P1", "exit_reason", er_p, er_m)
            st["material"] += 1
        ep, em = p.get("exit_price"), m.get("exit_price")
        if ep is not None and em is not None:
            dpts = abs(ep - em) / 0.01
            dt = abs(p.get("exit_time", 0) - m.get("exit_time", 0))
            if dpts == 0 and dt == 0:
                st["exit_exact_0pt_0ms"] += 1
            if dpts <= TOL_PTS:
                st["exit_ok_tol"] += 1
            elif er_p == er_m:
                add("FILL", "P2" if dpts <= 20 else "P1", "exit_price",
                    ep, em, f"d={dpts:.1f}pt/{dt}ms")
                st["material"] += 1
        # modify sequences (material on mismatch — gauntlet P1)
        pm, mm = p.get("modifies", []), m.get("modifies", [])
        if pm or mm:
            st["modify_seq_total"] += 1
            ok, why = seq_match(pm, mm)
            if ok:
                st["modify_seq_match"] += 1
            else:
                add("TRAILING", "P1", "modify_sequence",
                    f"{len(pm)} mods", f"{len(mm)} mods", why)
                st["material"] += 1
        # swap
        if m.get("swap", 0.0) != 0.0:
            add("SWAP", "P3", "swap", "NOT_MODELED", m["swap"],
                "expected: python does not model swap")
    return st


def main() -> None:
    windows = scenario_windows()
    py_raw = load_py(LAB / "ledger_python.csv")
    py_m7_p = LAB / "ledger_python_m7.csv"
    py_m7 = load_py(py_m7_p) if py_m7_p.exists() else None
    m4 = load_mt5("m4", windows)
    m1 = load_mt5("m1", windows)

    ledger: list = []
    summary = {"tolerances": {"price_pts": TOL_PTS, "time_ms": TOL_MS},
               "raw_python_vs_model4": diff(py_raw, m4, "python_vs_mt5_model4", ledger),
               "raw_python_vs_model1": diff(py_raw, m1, "python_vs_mt5_model1", ledger)}
    if py_m7:
        summary["transformed_python_m7_vs_model4"] = diff(
            py_m7, m4, "python_m7_vs_mt5_model4", ledger)

    # preserve prior annotations
    prev_p = OUT / "discrepancy_ledger.csv"
    if prev_p.exists():
        prev = pd.read_csv(prev_p).fillna("")
        key = lambda r: (r["experiment_id"], r["engines"], r["field"])
        amap = {key(r): r for _, r in prev.iterrows()
                if r.get("root_cause") or r.get("retest_status")}
        for row in ledger:
            old = amap.get((row["experiment_id"], row["engines"], row["field"]))
            if old is not None:
                for c in ("root_cause", "fix", "retest_status"):
                    row[c] = old.get(c, "")

    with open(prev_p, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["experiment_id", "engines", "field",
                                          "python", "other", "class",
                                          "severity", "note", "root_cause",
                                          "fix", "retest_status"])
        w.writeheader()
        w.writerows(ledger)

    summary["n_discrepancy_rows"] = len(ledger)
    if ledger:
        summary["severity_counts"] = pd.DataFrame(ledger).severity.value_counts().to_dict()
    (LAB / "parity_summary.json").write_text(json.dumps(summary, indent=1))
    print(json.dumps(summary, indent=1))


if __name__ == "__main__":
    main()
