"""Generate MSTE_v1 DEMO presets (setfiles are generated, never hand-edited — DECISIONS D-10).

Writes configs/sets/mste_v1_<preset>.set. One `Name=value` per line, no inline comments
(a ';' on a bare-bool line silently disables the parameter — repo memory).
Every preset keeps the live gate closed; there is deliberately no live preset.

Usage: python scripts/build_mste_setfile.py            # all presets
       python scripts/build_mste_setfile.py --check    # verify files match generator
"""
from __future__ import annotations

import argparse
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(ROOT, "configs", "sets")

COMMON = {
    "InpMagicBase": 61000,
    "InpLogFile": "true",
    "InpLogJournal": "false",
    "InpShowPanel": "true",
    "InpAllowLive": "false",
    "InpLiveConfirm": "",
    "InpContractSizeOverride": 0,
    "InpRiskPct": 0.25,
    "InpMaxLotsPerTrade": 1.0,
    "InpDailyLossPct": 1.0,
    "InpDailyClosesAll": "false",
    "InpTotalDDPct": 5.0,
    "InpDDClosesAll": "true",
    "InpPeakResetToken": 0,
    "InpEmergencyHalt": "false",
    "InpHaltClosesAll": "false",
    "InpMaxPosAccount": 3,
    "InpMaxPosSymbol": 2,
    "InpMaxOpenRiskPct": 0.75,
    "InpMinMarginLevel": 500,
    "InpAB_MaxSpreadPts": 60,
    "InpAB_MaxSlipPts": 50,
    "InpNewsFile": "",
}

# Research verdict (research/eas/MSTE_v1/results/RESULTS.md): A, B and C are all NO-GO.
# The only presets are ENGINEERING SHAKEDOWNS on a demo account. They exercise live spreads,
# restarts, journal/panel and execution plumbing; they are not an edge test.
# Gold sizing needs demo equity of about $30k or more at 0.25 % risk (0.01-lot minimum vs $40-65 stops).
PRESETS: dict[str, dict] = {
    "demo_shakedown_xau": {"InpRunTag": "shakedown_xau", "InpA_Enable": "false", "InpB_Enable": "true",
                           "InpC_Enable": "false"},
    "demo_shakedown_fx": {"InpRunTag": "shakedown_fx", "InpA_Enable": "false", "InpB_Enable": "false",
                          "InpC_Enable": "true"},
}


def render(name: str) -> str:
    vals = dict(COMMON)
    vals.update(PRESETS[name])
    if str(vals.get("InpAllowLive")).lower() != "false":
        raise SystemExit("refusing to generate a preset with the live gate open")
    return "".join(f"{k}={v}\n" for k, v in vals.items())


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--check", action="store_true")
    a = ap.parse_args()
    bad = 0
    for name in PRESETS:
        path = os.path.join(OUT, f"mste_v1_{name}.set")
        txt = render(name)
        if a.check:
            cur = open(path, encoding="ascii").read() if os.path.exists(path) else None
            ok = cur == txt
            bad += 0 if ok else 1
            print(("OK   " if ok else "DIFF ") + path)
        else:
            with open(path, "w", encoding="ascii", newline="\n") as fh:
                fh.write(txt)
            print("wrote", path, f"({txt.count(chr(10))} params)")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
