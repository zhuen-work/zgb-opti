# MSTE_v1 — data availability (measured 2026-11-01)

**Facts (measured).** Tester probe with a neutral existing EA (`DLR_v1.ex5`; its trading
results were ignored), terminal account 18912087 @ VantageMarkets-Live 3, Model 4
("every tick based on real ticks"). Script: session scratchpad `probe_ticks.ps1`
(re-creatable from `run_tester.ps1`).

| Window requested | Tester journal line | Meaning |
|---|---|---|
| XAUUSD 2026-03-02→03-06 | `XAUUSD : real ticks begin from 2024.10.16 00:00:00` | real ticks used |
| XAUUSD 2025-06-02→06-06 | same | real ticks used |
| XAUUSD 2023-01-09→01-13 | `real ticks begin from 2024.10.16 00:00:00, every tick generation used` | **generated ticks**, silently |
| XAUUSD 2020-03-02→03-06 | same as 2023 | **generated ticks** |
| EURUSD 2023-01-09→01-13 | `EURUSD: ticks data begins from 2024.10.02 00:00` | generated ticks before 2024-10-02 |

Bar history: `XAUUSD: history synchronized from 2008.01.02`.

**Consequences.**
1. Real-tick evidence for MSTE spans **2024-10-21 → 2026-08-28** (≈22 months; Monday after the
   first real-tick day → last Friday before the sealed holdout).
2. 2020–2024 can only be tested with 1-minute OHLC (Model 1). It is lower fidelity: one
   spread per bar and unknown intrabar SL/TP order (`research/06` §1–3). Results from it are
   sign checks only.
3. New evidence for the wider repo (fact): broker-served real XAUUSD ticks exist from
   2024-10-16. `docs/FRESH_RESEARCH_INVENTORY.md` §1 states that "no pre-2026 tick data exists
   anywhere in the workspace". That remains true of the *workspace*, but the broker serves
   ~16 more months on demand. Whether this should reopen D-09 (FB/ORB 2026-only) is an owner
   decision; this note does not change D-09.
4. Every MSTE run's `tester_log_excerpt.txt` records its own `real ticks begin` line, so each
   run's tick provenance is auditable.

## Real-tick coverage inside the window (measured, A_main run 2026-11-01)
The tester journal reports `real ticks discarded for 34909 minutes of 655444 total minute bars,
every tick generation used` for 2024-10-21 → 2026-08-28, i.e. **≈5.3 % of minutes ran on generated
ticks** (the tester discards a minute's real ticks when they disagree with the M1 bar). The
concentration is 2024-10-29 → 2024-11-14 (500–1,300 of ~1,378 minutes per day), plus whole or
near-whole days on 2025-06-27, 2025-09-26, 2025-10-02, 2025-10-20, 2025-11-19, 2025-12-04,
2025-12-19 and 2026-04-08. Yet the HTML report states "History Quality 100%". **The report's quality
figure cannot be relied on**; the journal is the authoritative provenance record. All per-run
excerpts keep these lines.
