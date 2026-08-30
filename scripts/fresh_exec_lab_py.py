"""Execution-lab Python twin — independent implementation of SPEC_semantics.json.

Deliberately NOT derived from zgb_sim.orb_fast or any legacy engine. Reads the
scenario file + raw tick parquets (REAL spreads, no synthetic override),
executes per the spec, writes ledger_python.csv with event rows. Optional
FRESH_FEED_MARKUP_PTS=N applies a symmetric +/-N pt/side transform (hypothesis
runs; output goes to ledger_python_mN.csv, never the baseline file).

Run: python scripts/fresh_exec_lab_py.py
"""
from __future__ import annotations

import csv
import json
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
LAB = ROOT / "output" / "fresh_research" / "execution_lab"
CACHE = ROOT / "output" / "sim_cache"
import sys
sys.path.insert(0, str(ROOT / "src"))
from zgb_sim.holdout_guard import enforce_frame  # noqa: E402

SPEC = json.load(open(LAB / "SPEC_semantics.json"))
POINT = SPEC["symbol"]["point"]
TICK = SPEC["symbol"]["tick_size"]
VSTEP = SPEC["symbol"]["volume_step"]
VMIN = SPEC["symbol"]["volume_min"]
USD_PER_PT_PER_LOT = SPEC["symbol"]["contract_per_lot_per_point_usd"]
MIN_TRAIL_STEP = SPEC["trailing"]["min_step_pts"]

LEDGER_FIELDS = SPEC["ledger_required_fields"]


def st(s: str) -> pd.Timestamp:
    """Server-clock scenario time -> stored-clock timestamp (same clock)."""
    return pd.Timestamp(datetime.strptime(s, "%Y.%m.%d %H:%M:%S"), tz="UTC")


def rprice(p: float) -> float:
    return round(round(p / TICK) * TICK, 2)


def rvol(v: float) -> tuple[float, bool]:
    """Spec rounding: floor to step; below min -> reject. Returns (vol, ok)."""
    f = np.floor(v / VSTEP + 1e-9) * VSTEP
    f = round(f, 2)
    return f, f >= VMIN


class Ledger:
    def __init__(self, path: Path):
        self.f = open(path, "w", newline="", encoding="utf-8")
        self.w = csv.DictWriter(self.f, fieldnames=LEDGER_FIELDS, delimiter=";")
        self.w.writeheader()
        self.seq = 0

    def log(self, **kw):
        self.seq += 1
        row = {k: "" for k in LEDGER_FIELDS}
        row.update(kw, engine="python", seq=self.seq)
        self.w.writerow(row)

    def close(self):
        self.f.close()


def load_window(t0: pd.Timestamp, t1: pd.Timestamp) -> pd.DataFrame:
    months = sorted({(d.year, d.month) for d in pd.date_range(t0, t1, freq="D")})
    parts = []
    for y, m in months:
        p = CACHE / f"ticks_XAUUSD_{y}{m:02d}.parquet"
        df = pd.read_parquet(p)
        parts.append(df[(df.ts >= t0) & (df.ts <= t1)])
    out = pd.concat(parts, ignore_index=True).sort_values("ts").reset_index(drop=True)
    import os
    mk = float(os.environ.get("FRESH_FEED_MARKUP_PTS", "0"))
    if mk:
        out = out.assign(bid=out.bid - mk * POINT, ask=out.ask + mk * POINT)
    return enforce_frame(out, source="exec_lab_py")


def run_experiment(e: dict, led: Ledger) -> None:
    trig, closet = st(e["trigger"]), st(e["close_time"])
    ticks = load_window(trig - pd.Timedelta("5s"), closet + pd.Timedelta("120s"))
    ts = ticks.ts.dt.tz_localize(None).to_numpy().astype("datetime64[ms]")
    bid = ticks.bid.to_numpy()
    ask = ticks.ask.to_numpy()
    n = len(ticks)
    i0 = int(np.searchsorted(ts, np.datetime64(trig.tz_localize(None), "ms")))
    if i0 >= n:
        led.log(experiment_id=e["id"], case=e["case"], event="ERROR",
                note="no ticks at/after trigger")
        return
    ic = int(np.searchsorted(ts, np.datetime64(closet.tz_localize(None), "ms")))

    def T(i):  # stored/server time string + ms epoch
        t = pd.Timestamp(ts[i])
        return str(t)[:23], int(t.value // 1_000_000)

    if closet <= trig:
        led.log(experiment_id=e["id"], case=e["case"], event="ERROR",
                note="malformed scenario: close_time <= trigger (spec 1.3)")
        return
    off = float(e["offset_pts"]) * POINT
    sl_o = float(e["sl_pts"]) * POINT
    tp_o = float(e["tp_pts"]) * POINT
    trail = float(e["trail_pts"]) * POINT
    be = float(e["be_pts"]) * POINT
    vol_req = float(e["volume"])
    act = e["action"]
    side = "long" if act.startswith(("market_buy", "buy")) else "short"

    stime, smsc = T(i0)
    sp0 = round((ask[i0] - bid[i0]) / POINT, 1)
    led.log(experiment_id=e["id"], case=e["case"], event="SIGNAL",
            server_time=stime, time_msc=smsc, bid=bid[i0], ask=ask[i0],
            spread_pts=sp0, order_type=act, note=e["note"])

    # trade-session gate (spec 1.2): reject requests 01:00:00-01:00:59 server
    tt = pd.Timestamp(ts[i0])
    if tt.hour == 1 and tt.minute == 0:
        led.log(experiment_id=e["id"], case=e["case"], event="REJECT",
                server_time=stime, time_msc=smsc, retcode="MARKET_CLOSED",
                note="trade session opens 01:01:00 (spec 1.2)")
        return

    # volume normalization per spec
    vol, vol_ok = rvol(vol_req)
    if vol != vol_req:
        led.log(experiment_id=e["id"], case=e["case"], event="VOLUME_NORMALIZED",
                server_time=stime, time_msc=smsc, volume=vol,
                retcode="SPEC_FLOOR", note=f"requested {vol_req} -> {vol}")
    if not vol_ok:
        led.log(experiment_id=e["id"], case=e["case"], event="REJECT",
                server_time=stime, retcode="VOLUME_BELOW_MIN")
        return

    # ---- entry ----
    fill_i = None
    fill_px = None
    pend_px = None
    if act in ("market_buy", "market_sell"):
        fill_i = i0
        fill_px = ask[i0] if side == "long" else bid[i0]
        led.log(experiment_id=e["id"], case=e["case"], event="FILL",
                server_time=stime, time_msc=smsc, bid=bid[i0], ask=ask[i0],
                spread_pts=sp0, order_type=act, requested_price="market",
                requested_sl=round(fill_px - sl_o, 2) if (sl_o and side == "long") else
                             round(fill_px + sl_o, 2) if sl_o else "",
                requested_tp=round(fill_px + tp_o, 2) if (tp_o and side == "long") else
                             round(fill_px - tp_o, 2) if tp_o else "",
                volume=vol, fill_price=round(fill_px, 2))
    else:
        ref = ask[i0] if act.startswith("buy") else bid[i0]
        pend_px = rprice({"buy_stop": ref + off, "sell_stop": ref - off,
                          "buy_limit": ref - off, "sell_limit": ref + off}[act])
        led.log(experiment_id=e["id"], case=e["case"], event="PLACE_PENDING",
                server_time=stime, time_msc=smsc, bid=bid[i0], ask=ask[i0],
                order_type=act, requested_price=pend_px,
                requested_sl=round(pend_px - sl_o, 2) if (sl_o and side == "long") else
                             round(pend_px + sl_o, 2) if sl_o else "",
                requested_tp=round(pend_px + tp_o, 2) if (tp_o and side == "long") else
                             round(pend_px - tp_o, 2) if tp_o else "",
                volume=vol)
        j = i0 + 1
        while j < min(ic, n):
            hit = {"buy_stop": ask[j] >= pend_px, "buy_limit": ask[j] <= pend_px,
                   "sell_stop": bid[j] <= pend_px, "sell_limit": bid[j] >= pend_px}[act]
            if hit:
                fill_i, fill_px = j, (ask[j] if act.startswith("buy") else bid[j])
                ftime, fmsc = T(j)
                led.log(experiment_id=e["id"], case=e["case"], event="FILL",
                        server_time=ftime, time_msc=fmsc, bid=bid[j], ask=ask[j],
                        spread_pts=round((ask[j] - bid[j]) / POINT, 1),
                        order_type=act, requested_price=pend_px, volume=vol,
                        fill_price=round(fill_px, 2))
                break
            j += 1
        if fill_i is None:
            ctime, cmsc = T(min(ic, n - 1))
            led.log(experiment_id=e["id"], case=e["case"], event="PENDING_DELETED",
                    server_time=ctime, time_msc=cmsc,
                    requested_price=pend_px, exit_reason="TIMED_DELETE")
            return

    # ---- bracket: base = request quote (market) or pending price (spec 1.1) ----
    base = fill_px if pend_px is None else pend_px
    sl = rprice(base - sl_o) if (sl_o and side == "long") else \
         rprice(base + sl_o) if sl_o else None
    tp = rprice(base + tp_o) if (tp_o and side == "long") else \
         rprice(base - tp_o) if tp_o else None
    be_armed = be > 0
    mfe = -1e18
    mae = 1e18

    exit_i = None
    exit_px = None
    exit_reason = None
    def ipts(x):        # integer points (spec 1.3 rounding.arithmetic)
        return int(round(x / TICK))
    j = fill_i          # management starts on the tick AFTER the entry event (spec 1.3)
    while True:
        j += 1
        if j >= n or j >= ic:
            k = min(ic, n - 1)
            exit_i, exit_reason = k, "TIMED_CLOSE"
            exit_px = bid[k] if side == "long" else ask[k]
            break
        q = bid[j] if side == "long" else ask[j]       # close-side quote
        prof_pts = (q - fill_px) / POINT if side == "long" else (fill_px - q) / POINT
        mfe = max(mfe, prof_pts)
        mae = min(mae, prof_pts)
        # break-even (once)
        prof_ipts = ipts(q) - ipts(fill_px) if side == "long" else ipts(fill_px) - ipts(q)
        if be_armed and prof_ipts >= ipts(be):
            old = sl
            cand_be = rprice(fill_px)
            # monotone stop (spec 1.3): BE may only improve the stop
            if sl is None or (side == "long" and cand_be > sl) or                (side == "short" and cand_be < sl):
                sl = cand_be
            be_armed = False
            t_, m_ = T(j)
            led.log(experiment_id=e["id"], case=e["case"], event="MODIFY_SL",
                    server_time=t_, time_msc=m_, bid=bid[j], ask=ask[j],
                    effective_sl=sl, note=f"break_even from {old}")
        # trailing
        if trail > 0:
            cand = rprice(q - trail) if side == "long" else rprice(q + trail)
            better = (sl is None) or \
                     (side == "long" and cand >= (sl + MIN_TRAIL_STEP * POINT)) or \
                     (side == "short" and cand <= (sl - MIN_TRAIL_STEP * POINT))
            if better:
                sl = cand
                t_, m_ = T(j)
                led.log(experiment_id=e["id"], case=e["case"], event="MODIFY_SL",
                        server_time=t_, time_msc=m_, bid=bid[j], ask=ask[j],
                        effective_sl=sl, note="trail")
        # exits (long: bid<=sl SL, bid>=tp TP; short mirrored on ask)
        if sl is not None and ((side == "long" and q <= sl) or
                               (side == "short" and q >= sl)):
            exit_i, exit_px, exit_reason = j, q, "SL"
            break
        if tp is not None and ((side == "long" and q >= tp) or
                               (side == "short" and q <= tp)):
            exit_i, exit_px, exit_reason = j, q, "TP"
            break

    gross = (exit_px - fill_px) * vol * 100 * USD_PER_PT_PER_LOT / 1.0 if side == "long" \
        else (fill_px - exit_px) * vol * 100 * USD_PER_PT_PER_LOT
    etime, emsc = T(exit_i)
    led.log(experiment_id=e["id"], case=e["case"], event="EXIT",
            server_time=etime, time_msc=emsc,
            bid=bid[exit_i], ask=ask[exit_i],
            spread_pts=round((ask[exit_i] - bid[exit_i]) / POINT, 1),
            volume=vol, fill_price=round(fill_px, 2),
            effective_sl=sl if sl is not None else "",
            effective_tp=tp if tp is not None else "",
            exit_reason=exit_reason, exit_price=round(exit_px, 2),
            gross_pnl=round(gross, 2), net_pnl=round(gross, 2),
            commission=0.0, swap="NOT_MODELED",
            mfe_pts=round(mfe, 1) if mfe > -1e17 else "",
            mae_pts=round(mae, 1) if mae < 1e17 else "")


def main() -> None:
    rows = list(csv.DictReader(open(LAB / "scenarios.csv"), delimiter=";"))
    import os
    _sfx = "_m" + os.environ.get("FRESH_FEED_MARKUP_PTS") if os.environ.get("FRESH_FEED_MARKUP_PTS") else ""
    led = Ledger(LAB / f"ledger_python{_sfx}.csv")
    for e in rows:
        print(f"{e['id']} {e['action']:12s} {e['trigger']}", flush=True)
        run_experiment(e, led)
    led.close()
    print(f"\nwrote {LAB/'ledger_python.csv'}")


if __name__ == "__main__":
    main()
