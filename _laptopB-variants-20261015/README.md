# Laptop B variants (2026-10-15 reconciliation)

Laptop B versions of untracked/ignored files that DIFFER from this canonical repo. The canonical versions stay in place;
nothing was chosen by timestamp. Review, then either move a Laptop B version over the canonical one or delete it here.

- ea/DT818_pro_v8.mq5.log
- scripts/backfill_parent_vs_hedge.py
- scripts/backfill_with_cap.py

Laptop B's 9 differing output/sim_cache parquet files are in output/sim_cache.laptopB-20261015/ (canonical caches unchanged).

## Laptop B setfiles added to configs/sets (untracked, NOT deployed configurations)

These were untracked on Laptop B and were copied add-only (no existing setfile changed). They are review/research artefacts.
The 4 `*_parentonly.set` files set `_HEDGE_S{i}_Enabled=false` (parent-only). Do not deploy any of them without a decision.

- configs/sets/dt818_pro_v8_6pct_jun06_may30_parentonly.set
- configs/sets/dt818_pro_v8_6pct_jun13_jun06_parentonly.set
- configs/sets/dt818_pro_v8_9pct_jun06_may30_parentonly.set
- configs/sets/dt818_pro_v8_9pct_jun13_jun06_parentonly.set
- configs/sets/fb_v1_fixedpct.set
- configs/sets/fb_v1_htp_jun06.set
- configs/sets/fb_v1_htp_jun06_6pct.set
- configs/sets/fb_v1_jun06.set
- configs/sets/fb_v1_jun06_6pct.set
- configs/sets/fb_v1_pct_jun06.set
- configs/sets/orb_plain_v1.set
- configs/sets/orb_plain_v1_tester.set
- configs/sets/orb_ts_v1.set
- configs/sets/orb_ts_v1_plain.set
- configs/sets/orb_ts_v1_plain_tester.set
  - hedge-off: configs/sets/dt818_pro_v8_6pct_jun06_may30_parentonly.set
  - hedge-off: configs/sets/dt818_pro_v8_6pct_jun13_jun06_parentonly.set
  - hedge-off: configs/sets/dt818_pro_v8_9pct_jun06_may30_parentonly.set
  - hedge-off: configs/sets/dt818_pro_v8_9pct_jun13_jun06_parentonly.set
