"""Phase 0.1 evidence preservation — read-only MT5 exports (fresh-research).

Exports, per account: account_info, FULL symbol specs (every field of
symbol_info for XAUUSD + XAUUSD.sc), complete deal history and order history
since 2026-01-01. Writes CSVs + a sha256 manifest under
output/fresh_research/live_evidence/. Strictly read-only: no orders, no
modifications, no writes to the terminal.

Account order matters (init_account('live') breaks later sim pulls):
  1. sim 18912087   2. retired 23836999 (best-effort)   3. live 21478621 LAST.

Run: python scripts/fresh_preserve_live_evidence.py
"""
from __future__ import annotations

import hashlib
import json
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "output" / "fresh_research" / "live_evidence"
OUT.mkdir(parents=True, exist_ok=True)

SINCE = datetime(2026, 1, 1, tzinfo=timezone.utc)
UNTIL = datetime(2027, 1, 1, tzinfo=timezone.utc)

# (label, login, server) — retired server per account-registry note "was 23836999 on Live 11"
TARGETS = [
    ("sim_18912087", 18912087, "VantageInternational-Live 3"),
    ("retired_23836999", 23836999, "VantageInternational-Live 11"),
    ("live_21478621", 21478621, "VantageInternational-Live 3"),
]
SYMBOLS = ["XAUUSD", "XAUUSD.sc"]


def sha256(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def kill_terminal() -> None:
    import subprocess
    subprocess.run(["taskkill", "/F", "/IM", "terminal64.exe"],
                   capture_output=True)
    time.sleep(2)


def export_account(label: str, login: int, server: str, manifest: dict) -> None:
    import MetaTrader5 as mt5
    kill_terminal()
    entry: dict = {"login": login, "server": server, "status": None, "files": {}}
    manifest["accounts"][label] = entry

    if not mt5.initialize(login=login, server=server):
        entry["status"] = f"INIT_FAILED: {mt5.last_error()}"
        print(f"[{label}] init FAILED: {mt5.last_error()}")
        kill_terminal()
        return

    # wait for connection and confirm the right account actually came up
    acct = None
    for _ in range(30):
        acct = mt5.account_info()
        if acct is not None and acct.login == login:
            break
        time.sleep(1)
    if acct is None or acct.login != login:
        got = None if acct is None else acct.login
        entry["status"] = f"WRONG_OR_NO_ACCOUNT: got {got}, wanted {login}"
        print(f"[{label}] {entry['status']}")
        mt5.shutdown(); kill_terminal()
        return

    entry["account_info"] = acct._asdict()

    # full symbol specs — every field, both symbol variants
    specs = {}
    for sym in SYMBOLS:
        mt5.symbol_select(sym, True)
        si = mt5.symbol_info(sym)
        specs[sym] = si._asdict() if si is not None else None
    spath = OUT / f"symbol_specs_{label}.json"
    spath.write_text(json.dumps(specs, indent=1, default=str))
    entry["files"]["symbol_specs"] = {"path": spath.name, "sha256": sha256(spath)}

    # deals + orders since 2026-01-01
    for kind, getter in [("deals", mt5.history_deals_get),
                         ("orders", mt5.history_orders_get)]:
        arr = getter(SINCE, UNTIL)
        n = 0 if arr is None else len(arr)
        fpath = OUT / f"{kind}_{label}.csv"
        if n:
            df = pd.DataFrame([x._asdict() for x in arr])
            df.to_csv(fpath, index=False)
            entry["files"][kind] = {"path": fpath.name, "rows": n,
                                    "sha256": sha256(fpath)}
        else:
            entry["files"][kind] = {"path": None, "rows": 0,
                                    "note": f"empty ({mt5.last_error()})"}
        print(f"[{label}] {kind}: {n} rows")

    entry["status"] = "OK"
    mt5.shutdown()
    kill_terminal()


def main() -> None:
    manifest = {
        "exported_at": datetime.now(timezone.utc).isoformat(),
        "since": SINCE.isoformat(),
        "read_only": True,
        "accounts": {},
    }
    for label, login, server in TARGETS:
        print(f"=== {label} ===", flush=True)
        try:
            export_account(label, login, server, manifest)
        except Exception as e:  # preserve whatever succeeded so far
            manifest["accounts"].setdefault(label, {})["status"] = f"EXCEPTION: {e}"
            print(f"[{label}] EXCEPTION: {e}")
            kill_terminal()
    mpath = OUT / "preservation_manifest.json"
    mpath.write_text(json.dumps(manifest, indent=1, default=str))
    print(f"\nmanifest -> {mpath}")
    for label, e in manifest["accounts"].items():
        print(f"  {label}: {e.get('status')}")


if __name__ == "__main__":
    main()
