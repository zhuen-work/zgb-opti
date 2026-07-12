"""Compose an FB week-hybrid setfile: latest-WFO top-3 in slots S1-S3 +
previous-WFO top-3 in slots S4-S6 (the 'ROT' rotation scheme).

Reads the two source FB setfiles (each already rank-ordered S1..S6 = ranks
1..6), takes S1-S3 from each, and writes the hybrid (9pct) + a 6pct variant.
Magics/comments are re-slotted (S4-S6 take the prev book's S1-S3 params).

Run: python scripts/build_fb_hybrid_setfile.py
"""
from __future__ import annotations
import re, sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SETS = ROOT / "configs" / "sets"
LATEST = SETS / "fb_v1_htp_jul11.set"   # latest WFO -> S1-S3
PREV   = SETS / "fb_v1_htp_jul04.set"   # deployed book's fresh source -> S4-S6
# Labeling rule (user, 2026-07-12): ALWAYS emit explicit _9pct + _6pct suffixes;
# never a bare hybrid filename.
OUT    = SETS / "fb_v1_htp_jul11_hybrid_9pct.set"
OUT6   = SETS / "fb_v1_htp_jul11_hybrid_6pct.set"

HEADER = ["_CapitalProtectionAmount=0.0", "_LotMode=1", "LotStep=0.01", "_MaxSpreadPts=100",
          "_SignalTF=15", "_ATRPeriod=14", "_SwingScan=500", "_HTPfrac=0.5"]


def stream(text: str, i: int) -> dict:
    def f(k):
        m = re.search(rf"_S{i}_{k}=([^\n;|]+)", text)
        return m.group(1).strip()
    return {"N": int(f("SwingN")), "SL": float(f("SLATR")), "RR": float(f("RR")),
            "HTP": float(f("HTPratio"))}


def emit(slot: int, c: dict, risk: float) -> list[str]:
    mag = 41000 + slot
    cm = f"FB_S{slot}_N{c['N']}_H{c['HTP']:g}"
    return [f"_S{slot}_Enabled=true", f"_S{slot}_Magic={mag}", f"_S{slot}_Comment={cm}",
            f"_S{slot}_SwingN={c['N']}", f"_S{slot}_BufferPts=0", f"_S{slot}_SLATR={c['SL']}",
            f"_S{slot}_SLpct=0.0", f"_S{slot}_RR={c['RR']}", f"_S{slot}_HTPratio={c['HTP']}",
            f"_S{slot}_Risk={risk:.2f}"]


def build(risk: float) -> str:
    lt, pv = LATEST.read_text(), PREV.read_text()
    streams = [stream(lt, 1), stream(lt, 2), stream(lt, 3),   # latest top-3 -> S1-S3
               stream(pv, 1), stream(pv, 2), stream(pv, 3)]    # prev top-3   -> S4-S6
    L = list(HEADER)
    for slot, c in enumerate(streams, 1):
        L += emit(slot, c, risk)
    return "\n".join(L) + "\n"


def main():
    OUT.write_text(build(1.5), encoding="ascii")
    OUT6.write_text(build(1.0), encoding="ascii")
    print(f"wrote {OUT.name} (9pct) + {OUT6.name} (6pct)")
    print(f"  source S1-S3: {LATEST.name}   source S4-S6: {PREV.name}")
    for ln in OUT.read_text().splitlines():
        if "_Comment=" in ln:
            print("   ", ln)
    return 0


if __name__ == "__main__":
    sys.exit(main())
