# EA_CANDIDATE_COMPARISON — final table (2026-08-31)

Historical figures are DESCRIPTIVE (RFG: no magnitude forecasts). Costs
Track-A 38 pt RT; window 2023-01 → 2026-06-05; parity window 2026-02→06.

| Field | UEP_v1 | DLR_v1 | PDC_v1 |
|---|---|---|---|
| Strategy family | momentum/extension | spike mean-reversion | level breakout |
| Market hypothesis | H02 upside-extension persistence | H01(+H04) downside-liquidity reversion | H03 PDH continuation |
| Parameters (meaningful) | 4 | 4 | 3 |
| Execution sensitivity | LOW-MEDIUM | MEDIUM | MEDIUM |
| Trades (41 mo) | 368 (9.0/mo) | 199 (4.9/mo) | 375 (9.1/mo) |
| Historical expectancy (desc.) | 328 pt (2023-25 base ~148) | 137 pt | 231 pt |
| Historical PF (desc.) | 1.63 | 1.31 | 1.41 |
| Win rate | 0.54 | 0.57 | 0.52 |
| 3m blocks positive | 11/14 | 9/14 | 9/14 |
| RFG gate (median fold) | **PASS +446** (5/5 folds >0) | PASS +386 (ruled artifact) | PASS +652 (last fold −349) |
| Yearly means (pt/trade) | +110/+172/+160/+2145 | −42/+67/+640/−332 | −37/+62/+485/+720 |
| Month-null yearly excess | +18/+114/−38/+2322 | placebo p=0.64 | exclusive comp. −313 |
| DD band (desc. max) | 14.4k pt | 18.9k pt | 17.7k pt |
| Param stability | 81/81 grid >0; pick=grid max (flag) | 50/54 >0; pick=grid max + drift | 18/18 >0; true plateau pick |
| Profit concentration | top-5 wins 17%; top-5 WEEKS 74% of excess | top-5 weeks 92% of net | 95% of net in 2025-26 |
| Stress p75/p90/p95 (stop-slip) | +318/+309/+298 all PF>1.5 | +132/+127/+121 | +222/+212/+202 |
| Combined worst-case stress | +260 / PF 1.46 | +83 / PF 1.17 | +164 / PF 1.27 |
| 60s-delay bound (p50/p95 of entry-bar 1-min range) | +100 / −357 (UEP only; live latency is sub-second, 7–10 pt measured) | — | — |
| MT5 Model-4 parity | 25/25, 100% reasons/times | 20/20, 100% | 27/27, 100% (post spec-v1.1) |
| Correlation to others | +0.62 w/ PDC, −0.22 w/ DLR | diversifier (moot) | 0.62 w/ UEP, 57% time overlap |
| Critic result | survives all; regime-framed | 2×P0 | 1×P0 (non-independence) |
| **STATUS** | **FORWARD_CONFIRMATION_CANDIDATE** | **REJECTED** | **REJECTED** |
