# 05 — Source register (consolidated)

Compiled 2026-11-01. Each product report keeps its own detailed claim register; this file
lists every source once, plus the facts **we measured ourselves** in this project.
Types: vendor-reported · independently observed · inferred · measured (by us, reproducible).

## A. External sources
| ID | Source | Used in | Accessed 2026-11-01 | Nature / bias | Reliability |
|---|---|---|---|---|---|
| GR-1 | https://www.pro-scalper.com/ | 01 | yes, via summarising fetch (paraphrased; screenshots not seen) | vendor marketing; bundle sales | low as evidence; medium as "what they claim" |
| GR-2 | web search "Goldie Razor EA …" | 01 | yes | search results — no independent review found | n/a |
| QQ-3 | https://newyorkcityservers.com/blog/quantum-queen-ea-review (upd. 2026-10-07) | 02 | yes | VPS reseller; promotional; affiliate relationship undisclosed | low |
| QQ-4 | https://newyorkcityservers.com/blog/quantum-queen-x-review (2026-07-22) | 02 | yes | same | low–medium for dates/versions |
| QQ-5 | https://www.mql5.com/ko/market/product/185687 | 02 | **search summary only** (mql5.com refused connections) | vendor listing | medium for requirements |
| QQ-6 | https://www.mql5.com/en/blogs/post/772412 | 02 | search summary only | single user blog (30 % DD anecdote) | low–medium |
| QQ-7 | mql5.com blog posts 772308, 772726 | 02 | search summary only | third party | low |
| QQ-8 | gvwire.com 2026-01-30; thepeninsulaqatar.com 2026-01-31; xtb.com 2026-03-23 (gold moves) | 02, 04 | via search summaries | news (Reuters/LSEG data relayed) | medium–high |
| QQ-L | https://www.mql5.com/en/market/product/118805(/updates) , /185687 | 02 | **NOT accessed** (ECONNREFUSED) | primary vendor listings + changelog | — (gap) |
| FF-S1 | https://www.forexfury.com/ | 03 | yes (summarised) | vendor; affiliate broker links | low as evidence |
| FF-S2 | https://www.forexfury.com/faq/ | 03 | yes (summarised) | vendor | medium for windows/settings named |
| FF-S3 | https://www.forexfury.com/about-us/ | 03 | yes (summarised) | vendor | medium |
| FF-S4 | https://newyorkcityservers.com/blog/forex-fury-review | 03 | yes | VPS reseller | low |
| FF-S5 | Myfxbook (vendor-linked accounts), forexpeacearmy.com/forex-reviews/12226 | 03 | **HTTP 403 — not read** | would be the best available evidence | — (gap) |
| MT-S1..S7 | metatrader5.com tester help pages; mql5.com book/tester_ticks; article 24562; forum 15373, 430831 | 06 | **search summaries only** (connection refused) | MetaQuotes docs (second-hand) + forum opinion | medium (docs), low (forum) |
| LIT | Pardo 2008; White 2000; Hansen 2005; Harvey-Liu-Zhu 2016; Bailey & López de Prado 2014; Bailey et al. 2017 | 06, BACKTEST-PLAN | citations from background knowledge, not re-fetched | peer-reviewed / standard texts | high (existence) |

**Access gaps that matter:** official MQL5 listings and changelogs (QQ-L), Myfxbook pages
(FF-S5), official MetaQuotes docs (MT-S*). Closing them needs a normal browser. They are
listed as open items in `docs/mste/RESEARCH-SUMMARY.md`.

## B. Facts measured in this project (reproducible from the repo)
| ID | Fact | How measured | Artifact |
|---|---|---|---|
| M-1 | Vantage tester serves **real XAUUSD ticks from 2024-10-16**; before that the tester silently uses generated ticks and logs `real ticks begin from 2024.10.16 00:00:00, every tick generation used` | tester probe, 4 windows (2020, 2023, 2025, 2026) | `research/eas/MSTE_v1/results/DATA_AVAILABILITY.md` |
| M-2 | EURUSD real ticks from 2024-10-02 | same probe | same |
| M-3 | XAUUSD tester symbol: contract 100, tick 0.01, tick value 1.00, vol min/step 0.01, stops level 20 pt, freeze 0, hedging account, commission 0 in tester deals | EA INIT echo + journal | `output/mste/*/MSTE_*.csv` INIT row |
| M-4 | XAUUSD spread at entries in March 2026: 35–42 pt | EA REQUEST rows | smoke audit logs |
| M-5 | At $10,000 equity and 0.25 % risk, the 0.01-lot minimum makes gold entries impossible for stops ≳ $25 (typical 2026 range-midpoint stops were $30–65) → EA correctly refuses (`LOT_BELOW_MIN`) | smoke run `smoke_xau` | `output/mste/smoke_xau/` |
| M-6 | MT5 tester writes `Report=` only inside the terminal data folder; absolute paths are silently ignored | runner debugging | `run_tester.ps1` comment |
| M-7 | Python MT5 API login to the sim account fails ("OTP or certificate password needed"); the GUI terminal logs in normally | `mt5_accounts.init_account("sim")` | session log |

## C. Repo-internal prior evidence cited (LEGACY-UNVERIFIED unless re-derived)
| Ref | Claim | Location |
|---|---|---|
| D-06 | Plain gold ORB: no durable edge once fills were realistic (tester PF ≈ 1.0 vs sim 2.8) | `docs/claude-ops/DECISIONS.md` |
| D-09 | FB/ORB research scope is 2026-only (owner decision). MSTE is a new strategy family; its multi-year windows follow the user's explicit 2026-11-01 request | `DECISIONS.md` |
| MEM | Mean reversion on gold found dead; weekly/H4 TSMOM the most robust gold family; combined uncorrelated books raise monthly consistency | user memory index (not re-derived) |
