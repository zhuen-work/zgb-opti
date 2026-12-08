# STRATEGY_SPEC — CHoCH_v1 (XAUUSD, MT5)

**Frozen research definition**: **`CFX-XAU-v1.0.0-screen`** (owner rulings applied 2026-08-15). Any change to a resolved or provisionally-approved decision after viewing results creates a **new strategy version** and requires **new untouched OOS evaluation**.
**Status**: SPECIFICATION ONLY — approved for simulator implementation. No code exists. Nothing in this document is a claim of profitability.
**Owner**: Zhu-En. **Author**: senior MQL5 quant dev (Claude), 2026-08-15.
**Companion file**: `docs/OWNER_DECISIONS.md` — decision register (OD-1…OD-3 resolved; OD-4…OD-8 provisionally approved for v1).
**Source material**: CallistoFx CHoCH cheatsheet (21 pp), CFX Pre-Trade Checklist, owner's September-2025 discretionary journal, prior brainstorm session (2026-08-15).

---

## 1. Assumptions and unresolved decisions

### 1.1 Assumptions (explicit, owner may veto any)

| # | Assumption | Basis |
|---|---|---|
| A1 | Instrument is XAUUSD with arbitrary broker suffix (`XAUUSD`, `XAUUSD.a`, `GOLD`, `XAUUSD.sc`). All price math uses `SYMBOL_POINT`, `SYMBOL_TRADE_TICK_SIZE`, `SYMBOL_TRADE_TICK_VALUE` — never a hard-coded pip. | House rule (broker symbol naming varies). |
| A2 | Broker server time is UTC+3 during study period (Vantage convention). All session inputs are **server time**; `Inp_ServerUTCOffset` (default `+3`) exists only for logging and DST sanity checks, never for signal math. | House registry. |
| A3 | Research scope is **2026 data only** for screening/WFO, matching the FB/ORB house rule. | Owner's settled scope. |
| A4 | The earlier brainstorm defined SOL as "sweep-reversal mode". **This spec supersedes that**: per the owner's brief, TRC = strict high-confluence mode, SOL = permissive research mode. Reversal-vs-continuation behaviour is now governed solely by the bias-alignment rules (§4.8, §3). Counter-trend results from SOL are held to the house bar PF_hc ≥ 1.10 (§9.6). | Owner brief 2026-08-15. |
| A5 | Entry style is **market order at the first tick after the qualifying M1 confirmation candle closes** (settled in brainstorm). The retest is a *precondition*, not a fill mechanism — no limit orders in v1. | Brainstorm decision; ORB fill-model lesson. |
| A6 | Exit style is a **fixed-R bracket** (SL structural, TP = R multiple, default 2R). Break-even / partials exist as inputs but default OFF. | Brainstorm decision. |
| A7 | Both modes run on the **same detection engine**; a mode is a named preset of filter-requirement inputs (§3), nothing else. Fair A/B comparison requires this. | Owner brief. |
| A8 | No news filter in v1. House research found no exploitable blackout edge for FB; a news-radar can be added later as a separate module. Recorded as failure-mode F13, not a rule. | House memory (FB-ML/news research). |
| A9 | Tick volume is a **secondary, default-off** filter (broker-dependent). | Owner brief. |
| A10 | One position per symbol at a time (both modes share the cap). Hedging-account netting is not used even if the account allows it. | Owner brief. |

### 1.2 Decision status (owner rulings 2026-08-15)

- **Resolved**: OD-1 = Option A (TRC: H1+M15 aligned, H4/D1 must not oppose), OD-2 = Option A (SOL may not trade against M15; M15 aligned or neutral), OD-3 = Option A (retest = CHoCH-level band, ±0.35 ATR(M1)).
- **Provisionally approved for v1** (recommended defaults accepted): OD-4 (risk 1.0%, caps 2/session 3/day, halt −3R/−3%), OD-5 (no bias-flip exit), OD-6 (session hours as specified), OD-7 (1 entry per CHoCH), OD-8 (weekly levels off). Changing any of these after viewing results creates a new strategy version requiring new untouched OOS evaluation.
- **Methodology addendum approved**: 6 optimization axes (not 12); headline conclusions use only untouched post-development OOS windows.
- **Quarantined v2 experiments (documentation only — must not be enabled, tested, optimized, or blended into v1)**: OD-2 Option B (counter-trend cohort) and OD-3 Option B (displacement-origin retest zone). Selecting either after viewing disappointing v1 results is prohibited unless treated as a new research hypothesis with new untouched OOS data.
- Full register: `docs/OWNER_DECISIONS.md` §"Decision register".

---

## 2. Exact terminology

All rules below use **closed candles only**. "Close beyond" always means the candle's **body close** is beyond the level; intrabar penetration without body close is a **wick-only break**. Bar indices are chronological; `bar[t]` closes at `time[t] + TF`.

**Global ATR convention (anti-self-reference)**: every ATR-relative comparison applied to bar `t` (displacement, sweep penetration, break margin, zone widths) uses the ATR value as of the **close of bar `t−1`**. A large candle is therefore measured against the volatility that existed *before* it, and never inflates its own baseline. ATR handle: Wilder ATR(`Inp_ATR_Period`=14) per TF.

**Global points convention (broker digits)**: all `*_Points` inputs are denominated in **gold-points of 0.01** (2-digit XAUUSD). At init the EA reads `SYMBOL_DIGITS`: 2 ⇒ factor 1; 3 ⇒ factor 10 applied to all point-denominated inputs; any other digit count ⇒ `OnInit` hard-fails with a diagnostic. This removes the silent digit-assumption failure on 3-digit gold feeds.

### 2.1 Swing points (pivots)

- **Swing high** at bar `t` with strength `(L,R)`: `High[t] > High[t−j] ∀ j∈1..L` (strict left) **and** `High[t] ≥ High[t+j] ∀ j∈1..R` (non-strict right). The asymmetry makes the *first* bar of an exact double-top the pivot (the second bar fails the strict-left test); the pair is then handled by the equal-highs rule (§4.1) rather than producing two pivots.
- **Swing low**: mirror (`Low[t] < Low[t−j]` strict left, `Low[t] ≤ Low[t+j]` non-strict right).
- **Confirmation delay (non-repainting rule)**: a pivot at bar `t` cannot exist until bar `t+R` has **closed**. The implementation stamps every pivot with `confirm_time = close_time(bar[t+R])` and every consumer (trend state, CHoCH detection, protected levels, liquidity pools) may only reference pivots whose `confirm_time ≤ now`. A pivot is never inserted retroactively into past state; the state machine only advances on information available at the bar close that produced it. This is the single most important anti-repainting invariant in the system.
- Inputs: `Inp_M1_PivotL/R` (default 3/3), `Inp_HTF_PivotL/R` (default 2/2, applied to M15/H1/H4/D1).

### 2.2 Minimum distance between structural points

When a newly confirmed pivot lies within `Inp_MinStructDist_ATRmult` (default **0.5**) × ATR(TF,14) (ATR at the new pivot's `confirm_time`) of the previous same-side structural pivot, the two are **merged**: the surviving structural pivot is the **more extreme** of the pair (lower Low for swing lows, higher High for swing highs; tie → the earlier bar). The merge takes effect **prospectively from the new pivot's `confirm_time`** — protected levels and CHoCH levels derived before that moment are never re-adjudicated. The non-surviving pivot remains eligible as liquidity (§4.1). Rationale: blindly discarding the newer pivot could anchor protected levels and stops to the *less* extreme price, producing structurally wrong CHoCH levels and SLs.

### 2.3 Internal vs external structure

- **External structure (per TF)**: the sequence of confirmed pivots on that TF itself, filtered by §2.2. External structure defines that TF's trend state, BOS/CHoCH events, and dealing range.
- **Internal structure**: from the perspective of a higher TF, all M1 structure forming inside the current higher-TF leg is internal. Concretely in this EA: **M15 (and above) external structure sets context; M1 external structure is the "internal" structure on which the entry CHoCH is detected.** The cheatsheet's "CHoCH is generally used for internal structure breaks" maps to: entry CHoCH = M1 event inside an M15 context leg.

### 2.4 Trend state (per TF)

Each TF holds a state `∈ {BULL, BEAR, NEUTRAL}` driven only by confirmed pivots and body closes:

- `NEUTRAL → BULL`: body close above the most recent confirmed swing high while ≥ `Inp_MinPriorSwings` (default 2) confirmed pivots exist, **of which at least one is a swing high and one a swing low** (a one-sided pivot set cannot define a trend).
- `BULL → BULL` (**BOS**): body close above the most recent confirmed swing high.
- `BULL → BEAR` (**bearish CHoCH**): body close below the current **protected low** (§2.5).
- Mirrors for BEAR. Startup state is NEUTRAL until enough pivots confirm.
- **Ranging override → NEUTRAL** (§2.7) suppresses BULL/BEAR regardless of breaks.

### 2.5 Protected high / low

- After each **BOS-up** (or NEUTRAL→BULL), `protected_low` := the confirmed swing low with the **lowest Low** whose bar time is after the previous structural-break close bar and before the current break's close bar. If no such pivot exists yet, the previous protected low carries forward.
- `protected_high` in BEAR state: mirror (highest confirmed swing high in the same interval).
- **Late-confirming pivots (timing rule)**: the protected level is re-evaluated at every M1 close using the pivots **confirmed by that close**. A pivot whose bar lies inside the qualifying interval but whose `confirm_time` arrives later (right-side bars still forming at break time) **updates the protected level prospectively from its `confirm_time`**. Updates never re-adjudicate a break that already occurred, and a CHoCH that fired against the then-known protected level remains valid even if a later-confirming pivot would have moved the level. This closes the gap between "pivot exists at bar t" and "pivot known at t+R".
- **Side-sanity rule (clarification, 2026-08-16 hardening pass)**: a protected level carried across a state flip must lie on the correct side of the break that created the current state. If the carried `protected_low` is **at or above** the close of the break bar (or `protected_high` at or below it), the level is stale context from the abandoned state and reads as **absent** until a confirmed pivot lands inside the current interval. Without this rule a literal carry-forward produces alternating CHoCH events on every bar against levels that cannot be "the origin of the current leg" — incoherent under §2.4's event semantics. No CHoCH can fire while the protected level is absent.
- The protected level is the **only** level whose body-close violation constitutes a CHoCH. This implements "random wick filtering": a level that is not a confirmed, distance-filtered, protected pivot cannot be CHoCH'd — breaking a random wick extreme is definitionally not a structure event (it may still be a *sweep*, §4.3).

### 2.6 BOS / CHoCH / break classes

- **BOS**: body close beyond the most recent same-direction structural pivot (continuation). **Consumption rule (clarification, 2026-08-16 hardening pass)**: a pivot already consumed by the last structural break cannot re-trigger a BOS — the referenced pivot must either have **confirmed after** the last break, or lie **beyond the last broken level by more than the break margin**. A break is a discrete event; without this rule every bar closing beyond an already-broken level would re-fire BOS and corrupt the §2.5 protected-level intervals.
- **Bullish CHoCH**: while state = BEAR (on that TF), a body close **above** `protected_high`.
- **Bearish CHoCH**: while state = BULL, a body close **below** `protected_low`.
- **Body-close break**: `Close` beyond the level by ≥ `Inp_BreakMinBeyond_ATRmult` (default **0.05**) × ATR(TF,14) — a guard against closes that equal the level to the tick.
- **Wick-only break**: `High/Low` beyond the level but `Close` not qualifying. Wick-only breaks **never** change trend state; they are recorded as sweeps of that level (§4.3). This encodes the cheatsheet's wick-vs-body distinction: wick break ⇒ expect deeper retracement ⇒ not a tradable CHoCH in this system.

### 2.7 Tight / ranging market

TF is **ranging** when `(max(High, N) − min(Low, N)) < Inp_Range_ATRmult` (default **2.0**) × ATR(TF, `Inp_ATR_Period`=14), with `N = Inp_Range_Lookback` (default 20 bars). While ranging, trend state reads NEUTRAL and CHoCH events on that TF are suppressed (the cheatsheet's "CHoCH inside a tight range is invalid").

### 2.8 Meaningful prior trend

A CHoCH on M1 is only *eligible* (before quality filters) if the leg it reverses was meaningful: since the opposing state began, (a) ≥ `Inp_MinPriorBOS` (default **1**) BOS occurred in that direction, and (b) leg height ≥ `Inp_MinLeg_ATRmult` (default **3.0**) × ATR(M1,14). **Leg height, bullish-CHoCH case (BEAR leg being reversed)**: `protected_high − min(Low)` over all bars from the BEAR-state start bar to the CHoCH close bar, evaluated at the CHoCH close. Bearish case: mirror (`max(High) − protected_low`). Encodes "no clear trend prior to the break ⇒ invalid".

---

## 3. TRC vs SOL comparison table

Both modes = same engine, different **minimum filter set**. `Inp_Mode ∈ {TRC, SOL}` selects the preset; every row below is also an individual input so the WFO can perturb one factor at a time.

| Requirement | TRC (strict) | SOL (permissive research) |
|---|---|---|
| HTF bias alignment (§4.8) | H1 **and** M15 aligned with trade direction; H4/D1 must not oppose (neutral allowed) — **RESOLVED OD-1(A)** | M15 aligned **or** neutral; counter-M15 **forbidden** — **RESOLVED OD-2(A)**. The counter-trend cohort (OD-2 Option B) is a quarantined v2 experiment: not enabled, tested, optimized, or blended into v1 |
| POI tap (fresh, §4.7) | **Mandatory**, freshness required | **Mandatory**, freshness relaxed (1 prior mitigation allowed) |
| Liquidity sweep (§4.3) | **Mandatory** | Sweep **or** range-extreme location (§4.5) qualifies |
| Displacement CHoCH, body close (§4.4) | Mandatory | Mandatory |
| Retest + confirmation candle (§4.9) | Mandatory | Mandatory |
| Killzone session (§4.6) | Mandatory (London/NY windows) | Configurable (`Inp_SOL_SessionRequired`, default **true**) |
| Premium/discount alignment (§4.5) | Mandatory (longs in discount, shorts in premium of dealing range) | Optional (counts toward score, not required) |
| Min quality score `Inp_MinScore` (§4.4.4) | 5 of 5 mandatory factors | 3 of 5 |

**Fair-comparison protocol**: a TRC-vs-SOL comparison is valid only when every input outside the mode-differing filter rows above is **byte-identical** between the two runs (risk, caps, sessions, structure, POI, execution), same data window, same spread model. The runner must diff the two setfiles and log the delta; any difference outside the §3 rows voids the comparison.

Changes vs the owner's provisional philosophy (documented per brief): (1) TRC's "stronger HTF agreement" is made concrete as *H1+M15 aligned, none opposing* rather than "all four aligned" — all-four-aligned on gold leaves very few D1-agreeing pullback windows and mostly measures D1 lag; final choice escalated to OD-1. (2) SOL keeps the session filter ON by default (research honesty: Asia chop is where invalid CHoCHs live; turning it off is one input flip). (3) SOL's "reduced" alignment is defined exactly (M15-or-neutral) so the mode cannot silently become a counter-trend system without the owner deciding OD-2.

---

## 4. Complete trading rules

### 4.1 Liquidity definitions

| Object | Deterministic rule |
|---|---|
| **Equal highs (EQH)** | ≥ 2 confirmed M15 swing highs whose Highs lie within `Inp_EqTol_ATRmult` (default **0.10**) × ATR(M15,14) of each other, not separated by a body close above either. Pool level = max of the group. Mirror for **EQL**. **Raw-pivot pairing (clarification, 2026-08-16 hardening pass)**: EQ pools pair from the **raw confirmed pivot stream**, i.e. including pivots the §2.2 structural merge collapsed — §2.2 already states merged non-survivors "remain eligible as liquidity", and near-equal pivots are precisely the ones that merge, so a survivors-only reading would make EQ pools structurally unreachable. |
| **Asia high/low** | `AsiaH/AsiaL` = max High / min Low of M1 bars in `[Inp_AsiaStart, Inp_AsiaEnd)` server time (default **01:00–08:00**, OD-6 provisionally approved for v1). Frozen at window end; valid until next window. |
| **Killzone H/L** | Untested high/low formed inside a killzone window (§4.6), not yet revisited by later price. |
| **PDH/PDL** | Prior D1 bar's High/Low (from closed D1 bar only). Enabled by `Inp_UsePDHPDL` (default **true**). |
| **PWH/PWL** | Prior W1 bar's High/Low. `Inp_UsePWHPWL` (default **false**, *pending OD-8*). |
| **Swept extreme** | After a confirmed sweep (§4.3), the sweep's wick extreme becomes a level (used for SL anchoring and as a POI, §4.7). |

### 4.2 (reserved)

Section intentionally reserved; numbering kept stable for cross-references in code review.

### 4.3 Liquidity sweep and rejection

For a pool at level `P` (buy-side example — pools above price: EQH, AsiaH, KZ high, PDH):

1. **Penetration**: some M1 bar's High ≥ `P + max(Inp_SweepMinPen_Points, Inp_SweepMinPen_ATRmult × ATR(M1,14))`. Defaults: **20 points**, **0.15** ATR.
2. **Rejection**: within `Inp_SweepRejectBars` (default **15**) M1 bars of first penetration, an M1 bar **body-closes back below `P`**. No qualifying close ⇒ no sweep (it's a breakout).
3. **Over-penetration invalidation**: if max penetration exceeds `Inp_SweepMaxPen_ATRmult` (default **3.0**) × ATR(M1,14) before rejection, the event is void (genuine breakout, not a raid).
4. **Sweep→CHoCH window**: the qualifying CHoCH close must occur within `Inp_SweepToChochBars` (default **45**) M1 bars of the rejection close, else the sweep expires.

**Sell-side sweep** (pools below): exact mirror. A sweep event is consumed by at most one CHoCH event (no double-counting; the pool is marked swept and only re-arms if a fresh pool forms per §4.1).

### 4.4 CHoCH rules (entry timeframe = M1)

**Bullish CHoCH — base event:**
1. M1 trend state = BEAR with meaningful prior trend (§2.8).
2. `protected_high` identified per §2.5 (the correct opposing level — never a raw wick).
3. An M1 candle **body-closes above** `protected_high` (§2.6 margin rule).

**Quality filters** (each boolean, evaluated on the CHoCH close bar):

| Factor | Rule | Inputs (defaults) |
|---|---|---|
| F1 Sweep | A qualifying sweep preceded the CHoCH within its window. Side convention: a **bullish** CHoCH requires a **sell-side** sweep (a pool *below* price raided then rejected); a **bearish** CHoCH requires a **buy-side** sweep (pool above) | see §4.3 |
| F2 Displacement | Break candle: body ≥ `Inp_DispBody_ATRmult` (**1.2**) × ATR(M1,14); body/range ≥ `Inp_DispBodyRatio` (**0.55**); close in the top `Inp_DispClosePct` (**30**)% of the candle's range (bullish); close beyond level by ≥ `Inp_DispBreak_ATRmult` (**0.25**) × ATR(M1,14). Optional secondary: tick volume ≥ `Inp_DispVolMult` (**1.5**) × SMA(vol,20), `Inp_UseVolFilter` default **false** | as listed |
| F3 Location | CHoCH close inside the discount extreme of the dealing range (§4.5) for bullish | §4.5 |
| F4 HTF POI context | The setup's originating POI tap (§4.7) is active and un-invalidated | §4.7 |
| F5 Prior-trend quality | §2.8 satisfied with `Inp_MinPriorBOS` and `Inp_MinLeg_ATRmult` | §2.8 |

**Mode gating**: TRC requires F1–F5 all true. SOL requires F2, F4, F5 true plus (F1 **or** F3); i.e., `Inp_MinScore` TRC=5, SOL=3 with F2/F4/F5 marked mandatory-in-both. Every factor's pass/fail is logged per event (§8).

**Expiry**: a CHoCH event expires `Inp_ChochExpiryBars` (default **60**) M1 bars after its close bar if no entry occurred, or at killzone end (TRC), whichever is first.

**Invalidation before entry** (any ⇒ state INVALIDATED, §5): (a) M1 body close back **below** `protected_high − Inp_InvalBuffer_ATRmult (0.10) × ATR(M1)`; (b) any tick below the setup's hard floor = min(sweep extreme, CHoCH origin low); (c) an opposite-direction qualifying CHoCH; (d) session/day caps or Friday cutoff reached.

**Entries per CHoCH**: `Inp_MaxEntriesPerChoch` = **1** (OD-7 provisionally approved for v1). The event is consumed at entry; re-entry requires a new CHoCH event.

**Single binding**: a CHoCH event (keyed by its close-bar time and direction) may bind **at most one FSM lifecycle, ever** — including lifecycles that end INVALIDATED. An FSM returning to IDLE cannot re-detect and re-trade the same CHoCH event; the `signal_id` registry (§4.9.6) is checked at CHOCH_CONFIRMED binding, not only at entry.

**Bearish CHoCH**: exact inverse of every rule above.

### 4.5 Premium / discount (dealing range)

- **Dealing range**: `top` = the most recent confirmed M15 swing high, `bottom` = the most recent confirmed M15 swing low ("confirmed" per §2.1–§2.2, using only pivots whose `confirm_time` has passed). If `top ≤ bottom` (possible in fast one-sided markets where the latest high sits below an older low), the range is **degenerate ⇒ invalid**. Requires height ≥ `Inp_MinRange_ATRmult` (default **2.0**) × ATR(M15,14); smaller or degenerate ranges inherit the previous valid range if one exists, else F3 fails (and TRC is blocked by its mandatory-F3 rule).
- **Equilibrium (EQ)** = 50% of the range. **Premium** = above EQ; **discount** = below EQ.
- **Extreme tolerance**: "at an extreme" = within the top/bottom `Inp_RangeExtremePct` (default **25**)% of the range (F3 uses this band, not the mere premium/discount half).
- **Reset**: on an M15 body close beyond either boundary, the leg extends/flips per M15 structure rules and the range is rebuilt from the new confirmed pivots. **Invalid** (treated as absent; F3 fails, TRC blocked) whenever no leg meets the height minimum.

### 4.6 Sessions / killzones

- London KZ: `[Inp_LDN_Start, Inp_LDN_End)` server, default **10:00–13:00**. New York KZ: `[Inp_NY_Start, Inp_NY_End)` server, default **15:30–19:00** (OD-6 provisionally approved for v1).
- Setup **and** entry must both occur inside an enabled window (TRC always; SOL if `Inp_SOL_SessionRequired`).
- All comparisons use server time; the EA logs a once-per-day warning if `TimeGMTOffset()` disagrees with `Inp_ServerUTCOffset` by > 1h (DST drift detection, F6 in §10).

### 4.7 POI engine

Common properties for every POI instance: `{id, type, direction, tf, top, bottom, formed_time, taps, invalidated, age_bars}`. HTF POIs are computed **only from closed HTF bars** and projected onto M1 as static price bands; the forming HTF bar never contributes (anti-look-ahead invariant #2). A **tap** is detected at **M1 bar close** via OHLC overlap (`Low ≤ top && High ≥ bottom`) and timestamped with that bar's close — tick-level tap detection is deliberately not used, so live, tester, and sim agree bar-for-bar. The same rule defines "revisit" for untested-KZ levels. **Fresh** = `taps == 0` before the current setup's tap. Rules per type:

| Type | Formation | Boundaries | Direction | TFs | Invalidation | Max age (bars of own TF) |
|---|---|---|---|---|---|---|
| **Order block (OB)** | Last opposite-colored candle (or run of ≤ `Inp_OB_MaxClusterBars`=3 consecutive opposite candles) immediately preceding a displacement leg that produced a **BOS or CHoCH on that TF**. Displacement leg: ≥ `Inp_OB_ImpulseATRmult` (**2.0**) × ATR(TF,14) traveled within ≤ `Inp_OB_ImpulseBars` (**3**) bars, containing the break close. *Not* merely "the last opposite candle": no structural consequence ⇒ no OB. | Candle full range (`Inp_OB_BodyOnly` default **false**) | Bullish OB below price (from down-candle before up-impulse); mirror bearish | M15, H1 | Body close (own TF) through the distal edge | `Inp_OB_MaxAge` = **500** |
| **FVG** | 3 closed candles: bullish FVG iff `Low[c3] > High[c1]`; gap = `[High[c1], Low[c3]]`; middle candle body ≥ `Inp_FVG_MidBodyATRmult` (**0.8**) × ATR(TF,14). Min gap = max(`Inp_FVG_MinPoints`=**30**, `Inp_FVG_MinATRmult`=**0.3** × ATR(TF,14)) | The gap; on partial fill the zone shrinks to the unfilled remainder (`Inp_FVG_ShrinkOnFill` default **true**) | Bullish gap = support; mirror | M15, H1 | Full fill: trade through the far edge (wick suffices, `Inp_FVG_InvalOnWick` default **true**) | `Inp_FVG_MaxAge` = **500** |
| **Inverse FVG** | Lifecycle rule resolving the wick-fill conflict: an FVG that is **fully filled by wick** (`Inp_FVG_InvalOnWick`) stops being a support/resistance POI but is retained in a `FILLED` state; if price subsequently (or simultaneously) **body-closes through the far edge**, the `FILLED` FVG flips into an opposite-direction iFVG POI (`Inp_UseIFVG` default **true**). A wick-fill alone never creates an iFVG | Original gap band | Flipped | M15 | Body close back through, or age | `Inp_IFVG_MaxAge` = **200** |
| **Untested KZ H/L** | High/low of a completed killzone window never revisited | Level ± `Inp_LvlBand_ATRmult` (**0.15**) × ATR(M15,14) band | High = sell-side magnet/POI above; mirror | session | First revisit consumes it | 3 trading days |
| **Swept extreme** | Wick extreme of a confirmed sweep (§4.3) | Level ± same band rule | Opposite to sweep direction | M1 | Body close beyond extreme | **90** |
| **PDH/PDL** (**PWH/PWL** if enabled) | Prior day/week H/L from closed D1/W1 bar | Level ± same band rule | Liquidity level (either side) | D1/W1 | Body close through (D1) | 1 day / 1 week |

- **Partial vs full fill**: recorded per POI (`fill_frac`); a POI remains tappable until invalidated. **Reuse**: a tapped-but-not-invalidated POI remains valid for SOL (≤ 1 prior mitigation) and invalid for TRC (freshness mandatory).
- **Overlap handling**: overlapping same-direction POIs are **not merged**; the setup binds to the highest-ranked one and logs the others as confluence count.
- **Ranking** (arm order when multiple are tapped): higher TF > fresh > type priority (OB > FVG > iFVG > swept extreme > KZ H/L > PDH/PDL) > proximity to current price. Deterministic total order; ties broken by younger `formed_time`.

### 4.8 Top-down bias

- Each TF ∈ {D1, H4, H1, M15} exposes `state ∈ {BULL, BEAR, NEUTRAL}` from its own structure engine (§2.4) — pivots `Inp_HTF_PivotL/R`, ranging override §2.7. Score: BULL=+1, BEAR=−1, NEUTRAL=0.
- **Update timing**: only on that TF's bar close. Between closes the last state holds (no intrabar HTF reads — anti-look-ahead invariant #2).
- **Conflict resolution**: no netting/summing across TFs. Modes read the vector directly. **TRC predicate (RESOLVED OD-1(A))**: `bias_H1 == dir && bias_M15 == dir && bias_H4 != opposite(dir) && bias_D1 != opposite(dir)`. **SOL predicate (RESOLVED OD-2(A))**: `bias_M15 ∈ {dir, NEUTRAL}` (counter-M15 forbidden). Neutral TFs are ignorable in both modes (they neither support nor oppose).
- **Open-trade behaviour on bias flip**: `Inp_ExitOnBiasFlip` = **false** (OD-5 provisionally approved for v1) — the bracket manages the trade; a bias flip never modifies SL/TP in v1.

### 4.9 Retest and entry sequence

Execution is market-on-close, but a deterministic retest must precede the confirmation candle:

1. **CHoCH_CONFIRMED** (§4.4) at close of bar `C` at level `P = protected_high` (bullish case).
2. **Retest zone** (**RESOLVED OD-3(A)**): `Inp_RetestZoneMode = LEVEL_BAND` (locked for v1) → zone = `[P − Inp_RetestZone_ATRmult × ATR(M1,14), P + Inp_RetestZone_ATRmult × ATR(M1,14)]`, default mult **0.35**. The alternative modes (`DISP_ORIGIN` = OB/FVG created by the displacement leg; `UNION`) remain documented as **quarantined v2 experiments only** — they must not be selected after viewing disappointing v1 results unless treated as a new research hypothesis with new untouched OOS data.
3. **Return**: within `Inp_RetestMaxWaitBars` (default **30**) M1 bars after `C`, some bar **strictly after `C`** has its Low enter the zone (the CHoCH bar itself never counts as its own retest). **Max depth**: no tick below the hard floor (§4.4 invalidation (b)); additionally the retest bar must not body-close below `P − Inp_RetestMaxDepth_ATRmult` (**0.75**) × ATR(M1,14). **Evaluation order (clarification, 2026-08-16 hardening pass)**: each waiting-bar close checks, in this fixed order — hard floor → §4.4(a) level invalidation → max depth → timeout/expiry → session → touch/confirmation. At frozen defaults the §4.4(a) buffer (0.10 ATR) necessarily binds before the max-depth rule (0.75 ATR), so a deep close terminates as `RC_INVALIDATED_LEVEL`; `RC_RETEST_TOO_DEEP` is reachable only under a wider invalidation buffer. Both rules terminate the setup on the same bar either way — the distinction affects reason-code attribution only, never outcomes.
4. **Confirmation candle**: first closed M1 bar at `C+1` or later that (a) touched the zone itself **or** follows an earlier qualifying touch (step 3), (b) closes bullish (`Close > Open`), and (c) closes back **above `P`**. The retest bar and the confirmation bar may be the same bar. Structural validity must still hold (§4.4 invalidation checks run every bar close).
5. **Entry**: market BUY submitted at the **next tick** after the confirmation close, provided: current spread ≤ `Inp_MaxSpread_Points` (default **45**); `|fill-side price − confirmation Close|` expected slip guard `Inp_MaxEntrySlip_Points` (default **80**) — if the next tick's Ask deviates beyond this (gap/news spike), the setup is **cancelled**, not chased; deviation parameter `Inp_OrderDeviation_Points` (default **30**) passed to the order.
6. **Duplicate prevention**: one live setup per direction; a `signal_id = hash(mode, direction, choch_bar_time, poi_id)` is logged and never re-fired.
7. **Gap handling**: if a session/weekend gap opens beyond TP or SL projections, the pending setup is cancelled; open positions rely on the broker bracket (F7, §10).
8. Fill price ≠ signal close is expected; both are logged (`price_signal`, `price_fill`, `slip_points`) and the R distance is computed from the **fill**.

### 4.10 Risk management

| Rule | Specification | Inputs (defaults) |
|---|---|---|
| Risk per trade | % of **current equity** (OD-4 provisionally approved for v1) | `Inp_RiskPct` = **1.0** |
| Lot sizing | `risk_money = equity × Inp_RiskPct/100`; `ticks = stop_distance / SYMBOL_TRADE_TICK_SIZE`; `lots = risk_money / (ticks × SYMBOL_TRADE_TICK_VALUE)`; normalized down to `SYMBOL_VOLUME_STEP`, clamped to `[VOLUME_MIN, VOLUME_MAX]`. If normalization forces risk above `Inp_RiskOvershootMax` (**1.25×**) intended risk ⇒ **skip** trade (never round up into oversize) | as listed |
| Stop placement | Bullish: `SL = min(sweep_extreme, retest_low) − Inp_SLBuffer_ATRmult (0.50) × ATR(M1,14) − spread`. Mirror for short (+ spread on the Ask side). **ATR reference (clarification, 2026-08-16 hardening pass)**: sizing executes at the first event **after** the confirmation bar closes, so under the §2 convention its ATR reference is the value at the **confirmation bar's close** (the latest known at order time) — this is the "t−1" of the fill event, not of the confirmation bar, and involves no self-reference. The same reference bounds `Inp_MaxStop_ATRmult` | `Inp_SLBuffer_ATRmult` |
| Stop bounds | `stop_distance` clamped: skip if < max(`Inp_MinStop_Points`=**150**, broker `SYMBOL_TRADE_STOPS_LEVEL` + margin) or > `Inp_MaxStop_ATRmult` (**4.0**) × ATR(M1,14). Freeze-level checked before any modify | as listed |
| Target | `TP = fill ± Inp_TP_R × stop_distance`, default **2.0** R | `Inp_TP_R` |
| BE / partials | `Inp_UseBreakEven` (**false**), `Inp_BE_TriggerR` (1.0), `Inp_UsePartial` (**false**), `Inp_Partial_R` (1.0), `Inp_Partial_Pct` (50) | defaults OFF |
| Trade caps | `Inp_MaxTradesPerSession` = **2**, `Inp_MaxTradesPerDay` = **3** (OD-4 provisionally approved for v1) | as listed |
| Daily halt | Two **independent** triggers, whichever fires first halts new entries for the server day: (a) Σ closed `result_r` for the day ≤ −`Inp_MaxDailyLoss_R` (**3.0**); (b) day money P&L ≤ −`Inp_MaxDailyLoss_Pct` (**3.0**)% of day-start equity. (The earlier "min of R and %" wording mixed units and was ambiguous.) | as listed |
| Friday cutoff | No new setups after `Inp_FridayCutoffHour` (**21:00** server); `Inp_FridayFlatten` (**false**) optionally closes at 23:00 | as listed |
| Cooldown | After a losing close: no new entries for `Inp_CooldownBars` (**30**) M1 bars | as listed |
| Rejections/requotes | Retry ≤ `Inp_OrderRetries` (**3**) with 500 ms spacing, re-checking spread/slip guards each attempt; then abandon + reason code. `TRADE_RETCODE_REQUOTE/PRICE_OFF` count as attempts | as listed |
| Pip convention | No hard-coded pip. All *_Points inputs are in `SYMBOL_POINT` units. A convenience input `Inp_PipPoints` (**10** points = "1 pip" display) affects **logging only**, never rules | `Inp_PipPoints` |

---

## 5. State machine (non-repainting)

States: `IDLE → BIAS_VALID → POI_ARMED → POI_TAPPED → LIQUIDITY_EVENT → CHOCH_CONFIRMED → WAITING_FOR_RETEST → ENTRY_READY → POSITION_OPEN → COMPLETED | INVALIDATED`. One FSM instance per direction; all transitions fire **only on M1 bar close**, except POSITION_OPEN entry submission (next tick after ENTRY_READY) and tick-level hard-floor invalidation.

| From | To | Condition | Timeout / reset |
|---|---|---|---|
| IDLE | BIAS_VALID | Mode's bias predicate true (§4.8) at M1 close, inside allowed session, no cap/cooldown/halt active | Re-evaluated every M1 close; falls back to IDLE when predicate fails |
| BIAS_VALID | POI_ARMED | ≥ 1 eligible POI (§4.7: direction-matching, valid, fresh per mode) within `Inp_POI_ArmDist_ATRmult` (**5.0**) × ATR(M15,14) of price; highest-ranked POI bound to setup | Unarm if POI invalidated/aged, or bias lost → IDLE |
| POI_ARMED | POI_TAPPED | M1 bar traded into the POI band (closed-bar check: `Low ≤ poi.top && High ≥ poi.bottom`) | `Inp_TapExpiryBars` (**90**) M1 bars armed without tap → re-rank / IDLE |
| POI_TAPPED | LIQUIDITY_EVENT | A qualifying sweep (§4.3) **exists whose rejection close is within `Inp_SweepToChochBars` before the current bar close — the sweep may have completed before the POI tap or even before arming**. Real sequences often run sweep-into-POI (the sweep *is* the tap); a strict tap-then-sweep ordering would dead-end those setups. If the sweep completed earlier, the transition fires on the same bar close as the tap. **SOL bypass**: if mode = SOL and F3 (range-extreme) already true, transition immediately with `sweep=none` logged | No qualifying sweep within window → remain POI_TAPPED while tap fresh and CHoCH-window math can still be satisfied, else IDLE |
| LIQUIDITY_EVENT | CHOCH_CONFIRMED | Base CHoCH event + mode's mandatory factors all pass (§4.4) | `Inp_SweepToChochBars` exceeded → back per same rule |
| CHOCH_CONFIRMED | WAITING_FOR_RETEST | unconditional (same bar) | — |
| WAITING_FOR_RETEST | ENTRY_READY | Confirmation candle qualifies (§4.9.4) | `Inp_RetestMaxWaitBars` exceeded, or any §4.4 invalidation → INVALIDATED |
| ENTRY_READY | POSITION_OPEN | Market order filled within spread/slip/retry guards | Guard failure or all retries exhausted → INVALIDATED |
| POSITION_OPEN | COMPLETED | SL or TP done (broker-side bracket), or Friday flatten | — |
| any pre-entry state | INVALIDATED | §4.4 invalidation (a)–(d); session end (TRC); daily halt; opposite-direction CHoCH | INVALIDATED → IDLE next M1 close, after logging reason code |
| COMPLETED | IDLE | next M1 close (cooldown timer starts if loss) | — |

No state may consume information that was not available at the bar close (or tick) that triggered its transition. Pivot `confirm_time` (§2.1) is the enforcement point.

---

## 6. Inputs — defaults, ranges, optimization status

Status: **FIX** = fixed constant; **OPT** = in WFO grid; **FRZ** = optimizable once in Stage-1 screen, then frozen for WFO (limits the search surface; §9.7).

| Group | Input | Default | Range | Status |
|---|---|---|---|---|
| Mode | `Inp_Mode` | TRC | {TRC, SOL} | FIX per run |
| | `Inp_MagicNumber` | 45001 | TRC=45001, SOL=45002; 45003–45012 reserved for future streams | FIX |
| | `Inp_ExpectedDigits` | 2 | {2, 3} | FIX (§2 points convention) |
| Structure | `Inp_M1_PivotL` / `Inp_M1_PivotR` | 3 / 3 | 2–5 | FRZ |
| | `Inp_HTF_PivotL` / `Inp_HTF_PivotR` | 2 / 2 | 2–3 | FRZ |
| | `Inp_MinStructDist_ATRmult` | 0.5 | 0.25–1.0 | FRZ |
| | `Inp_ATR_Period` | 14 | — | FIX |
| | `Inp_MinPriorSwings` | 2 | — | FIX |
| | `Inp_MinPriorBOS` | 1 | 0–2 | FRZ |
| | `Inp_MinLeg_ATRmult` | 3.0 | 2–5 | FRZ |
| | `Inp_Range_Lookback` / `Inp_Range_ATRmult` | 20 / 2.0 | 15–30 / 1.5–3 | FRZ |
| | `Inp_BreakMinBeyond_ATRmult` | 0.05 | — | FIX |
| Sweep | `Inp_SweepMinPen_Points` / `_ATRmult` | 20 / 0.15 | 10–50 / 0.1–0.3 | OPT |
| | `Inp_SweepMaxPen_ATRmult` | 3.0 | 2–5 | FRZ |
| | `Inp_SweepRejectBars` | 15 | 5–30 | FRZ |
| | `Inp_SweepToChochBars` | 45 | 20–90 | FRZ |
| Displacement | `Inp_DispBody_ATRmult` | 1.2 | 0.8–2.0 | OPT |
| | `Inp_DispBodyRatio` | 0.55 | 0.4–0.7 | FRZ |
| | `Inp_DispClosePct` | 30 | 20–40 | FRZ |
| | `Inp_DispBreak_ATRmult` | 0.25 | 0.1–0.5 | FRZ |
| | `Inp_UseVolFilter` / `Inp_DispVolMult` | false / 1.5 | — | FIX v1 |
| Range/PD | `Inp_MinRange_ATRmult` | 2.0 | — | FIX |
| | `Inp_RangeExtremePct` | 25 | 20–35 | FRZ |
| POI | `Inp_OB_ImpulseATRmult` / `_ImpulseBars` / `_MaxClusterBars` | 2.0 / 3 / 3 | 1.5–3 / — / — | FRZ/FIX/FIX |
| | `Inp_OB_BodyOnly` / `Inp_OB_MaxAge` | false / 500 | — | FIX |
| | `Inp_FVG_MinPoints` / `_MinATRmult` / `_MidBodyATRmult` | 30 / 0.3 / 0.8 | 20–60 / 0.2–0.5 / — | FRZ |
| | `Inp_FVG_ShrinkOnFill` / `_InvalOnWick` / `_MaxAge` | true / true / 500 | — | FIX |
| | `Inp_UseIFVG` / `Inp_IFVG_MaxAge` | true / 200 | — | FIX |
| | `Inp_UsePDHPDL` / `Inp_UsePWHPWL` | true / false | — | FIX (OD-8 prov. approved v1) |
| | `Inp_LvlBand_ATRmult` | 0.15 | — | FIX |
| | `Inp_POI_ArmDist_ATRmult` | 5.0 | 3–8 | FRZ |
| | `Inp_TapExpiryBars` | 90 | — | FIX |
| CHoCH/retest | `Inp_ChochExpiryBars` | 60 | 30–90 | FRZ |
| | `Inp_InvalBuffer_ATRmult` | 0.10 | — | FIX |
| | `Inp_MaxEntriesPerChoch` | 1 | 1–2 | FIX (OD-7 prov. approved v1) |
| | `Inp_RetestZoneMode` | LEVEL_BAND | LEVEL_BAND only in v1 (DISP_ORIGIN/UNION = quarantined v2) | FIX (OD-3 RESOLVED: A) |
| | `Inp_RetestZone_ATRmult` | 0.35 | 0.2–0.6 | OPT |
| | `Inp_RetestMaxDepth_ATRmult` | 0.75 | 0.5–1.0 | FRZ |
| | `Inp_RetestMaxWaitBars` | 30 | 15–60 | OPT |
| Sessions | `Inp_LDN_Start/End` | 10:00 / 13:00 | ±1h sensitivity only | FIX (OD-6 prov. approved v1) |
| | `Inp_NY_Start/End` | 15:30 / 19:00 | ±1h sensitivity only | FIX (OD-6 prov. approved v1) |
| | `Inp_AsiaStart/End` | 01:00 / 08:00 | ±2h sensitivity only | FIX (OD-6 prov. approved v1) |
| | `Inp_SOL_SessionRequired` | true | — | FIX v1 |
| | `Inp_ServerUTCOffset` | +3 | — | FIX |
| Risk | `Inp_RiskPct` | 1.0 | 0.5–1.5 | FIX live (OD-4 prov. approved v1); screen uses house 6% convention |
| | `Inp_TP_R` | 2.0 | 1.5–3.0 | OPT |
| | `Inp_SLBuffer_ATRmult` | 0.50 | 0.25–1.0 | OPT |
| | `Inp_MinStop_Points` / `Inp_MaxStop_ATRmult` | 150 / 4.0 | — | FIX |
| | `Inp_UseBreakEven` / `Inp_BE_TriggerR` | false / 1.0 | — | FIX v1 |
| | `Inp_UsePartial` / `Inp_Partial_R` / `Inp_Partial_Pct` | false / 1.0 / 50 | — | FIX v1 |
| | `Inp_MaxTradesPerSession` / `PerDay` | 2 / 3 | — | FIX (OD-4 prov. approved v1) |
| | `Inp_MaxDailyLoss_R` / `_Pct` | 3.0 / 3.0 | — | FIX (OD-4 prov. approved v1) |
| | `Inp_CooldownBars` | 30 | 0–60 | FRZ |
| | `Inp_FridayCutoffHour` / `Inp_FridayFlatten` | 21 / false | — | FIX |
| Execution | `Inp_MaxSpread_Points` | 45 | — | FIX (live spread 21–22 pts; screens use 30 pt override) |
| | `Inp_MaxEntrySlip_Points` / `Inp_OrderDeviation_Points` | 80 / 30 | — | FIX |
| | `Inp_OrderRetries` | 3 | — | FIX |
| | `Inp_RiskOvershootMax` | 1.25 | — | FIX |
| Diag | `Inp_PipPoints` | 10 | — | FIX (display only) |
| | `Inp_CSVLog` / `Inp_LogRejected` | true / true | — | FIX |

OPT axes total **6** (`Inp_SweepMinPen_*`, `Inp_DispBody_ATRmult`, `Inp_RetestZone_ATRmult`, `Inp_RetestMaxWaitBars`, `Inp_TP_R`, `Inp_SLBuffer_ATRmult`) — reduced from 12 after the review audit: at realistic OOS trade counts (§9.7's ≥30 trades/axis rule) 12 axes could not be honestly optimized. FRZ axes may be swept **once** in the Stage-1 screen (single pre-registered pass, results reported in full), then locked for all WFO windows. Setfile generation must use the house generator that strips inline `;` comments on bare-bool lines (known silent-disable bug).

---

## 7. MQL5 module architecture

One class per file under `ea/choch_v1/`; the `.mq5` is orchestration only. All modules are pure with respect to input state (no hidden globals), unit-testable via the tester or a script harness.

| Module | Responsibility | Key interface |
|---|---|---|
| `CSymbolX` | Suffix resolution, point/tick/contract properties, stop/freeze levels, spread reads | `Resolve(symbol)`, `StopDistOK()`, `SpreadPts()` |
| `CNewBar` | Closed-bar detection per TF (M1, M15, H1, H4, D1) | `IsNewBar(tf)` |
| `CStructure` (×5 instances) | Pivots with confirm-time stamping (§2.1), trend state, BOS/CHoCH events, protected levels, ranging flag | `State()`, `ProtectedHigh/Low()`, `PollEvents()` |
| `CLiquidity` | EQH/EQL pools, Asia/KZ/PDH/PDL levels, sweep detection & lifecycle (§4.3) | `ActivePools(dir)`, `LastSweep(dir)` |
| `CSessions` | Killzone/Asia windows, Friday cutoff, server-time sanity (§4.6) | `InKillzone()`, `AsiaHL()` |
| `CPoiEngine` | POI formation/mitigation/invalidation/ranking, HTF→M1 projection from closed bars only (§4.7) | `Eligible(dir, mode)`, `Bind(id)` |
| `CBias` | 4-TF state vector, mode predicates (§4.8) | `Vector()`, `Allows(mode, dir)` |
| `CSignalFSM` (×2, one per direction) | The §5 state machine; owns signal_id, reason codes | `OnBarClose()`, `OnTick()` |
| `CRiskSizer` | §4.10 sizing/normalization/skip logic | `Lots(stop_dist)` |
| `CExecutor` | Order submission, retries, deviation, retcode mapping | `MarketOpen(dir, lots, sl, tp)` |
| `CPositions` | Bracket integrity check, BE/partials (if enabled), Friday flatten, orphan recovery on restart | `Manage()` |
| `CDiag` | Reason-code registry — **every** accepted AND rejected setup gets exactly one terminal code | `Code(setup)` |
| `CStats` | CSV writer (§8), summary counters, `OnTester()` export | `LogDecision(row)` |

Reason codes (enum, extensible): `RC_ENTERED, RC_BIAS_FAIL, RC_NO_POI, RC_POI_STALE, RC_NO_TAP, RC_NO_SWEEP, RC_SWEEP_OVERPEN, RC_SWEEP_EXPIRED, RC_CHOCH_TIMEOUT, RC_DISP_FAIL, RC_LOCATION_FAIL, RC_TREND_QUALITY_FAIL, RC_RANGING, RC_RETEST_TIMEOUT, RC_RETEST_TOO_DEEP, RC_INVALIDATED_LEVEL, RC_INVALIDATED_FLOOR, RC_OPPOSITE_CHOCH, RC_SESSION_BLOCK, RC_SPREAD_BLOCK, RC_SLIP_BLOCK, RC_STOP_TOO_TIGHT, RC_STOP_TOO_WIDE, RC_LOT_NORMALIZE_SKIP, RC_CAP_SESSION, RC_CAP_DAY, RC_DAILY_HALT, RC_COOLDOWN, RC_FRIDAY, RC_ORDER_REJECTED`.

---

## 8. Logging schema (CSV, one row per decision)

File: `MQL5/Files/choch_v1/decisions_{symbol}_{magic}.csv`. Delimiter `;`. One row whenever an FSM reaches ENTRY_READY, POSITION_OPEN, COMPLETED, or INVALIDATED (with `Inp_LogRejected` also every terminal rejection).

```
ts_server; ts_utc; mode; direction; state_final; signal_id;
session_window; atr_m1; atr_m15; equity;
bias_d1; bias_h4; bias_h1; bias_m15;
poi_id; poi_type; poi_tf; poi_top; poi_bottom; poi_taps; poi_age_bars; poi_confluence_n;
sweep_pool_type; sweep_level; sweep_pen_points; sweep_pen_atr; sweep_reject_bars; sweep_to_choch_bars;
choch_level; choch_bar_time; hard_floor; leg_height_atr; prior_bos_n;
disp_body_atr; disp_body_ratio; disp_close_pct; disp_break_atr; disp_vol_ratio;
range_top; range_bottom; range_pos_pct; in_extreme;
retest_zone_top; retest_zone_bottom; retest_depth_atr; retest_wait_bars;
price_signal; price_fill; slip_points; spread_points;
sl_price; tp_price; stop_points; lots; risk_pct; risk_money;
factors_pass_mask; score;
result_money; result_r; exit_reason; bars_held;
reject_code
```

Every field is populated at the moment its value became known (no retro-fill). `atr_m1`/`atr_m15` are the §2 reference values (close of `t−1`) used by the ATR-relative rules — without them, no ATR-multiple check could be re-verified offline; `equity` reconstructs sizing; `hard_floor` reconstructs invalidation (b). This schema is sufficient to fully reconstruct and re-adjudicate any decision offline, and doubles as the Python-sim parity fixture (§9.5).

---

## 9. Backtest and walk-forward protocol

House pipeline: **Stage-1 screen → WFO → EA tester proof** (approved in brainstorm).

### 9.1 Data and execution realism
- Tick data, 2026 only (A3). Spread: fixed **30 pt** override for screens (house standard; live runs 21–22 pt), sensitivity leg at **60 pt**. Commission/slippage per house sim conventions; haircut factor ×1.05 (sim ≈ live × 1.05) applied to all reported nets (`_hc` suffix).
- Entries simulated at next tick after M1 close + half-spread; SL/TP intrabar via tick path, conservative tie-break (SL before TP when both touched within one tick gap).

### 9.2 Development / OOS split
- **Development sample (screen)**: 2026-02-14 → 2026-04-25 (house default window). All exploratory iteration happens here and only here.
- **Hold-out**: 2026-04-28 → latest available. Touched once, after the screen configuration is frozen. Any second touch is logged as a protocol violation in the research notes.
- **Warm-up rule (clarification, 2026-08-16 hardening pass)**: every evaluated span is preceded by ≥ **30 trading days** of M1 data (data load starts 2026-01-02 for the screen) so ATR(14) on every timeframe, pivot confirmation, and structure states are market-derived — not cold-start defaults — at the span's first counted bar. Trades filled **before** the span start (screen: `dev_start`; WFO: each window's IS/OOS start) are engine spin-up: they appear in the decision log but are **excluded from all metrics and gate verdicts**. WFO windows are enumerated only where the warm-up requirement is satisfiable (`warmup_days`, default 30). This is a measurement-protocol rule; no signal, entry, stop, or exit behavior depends on it.

### 9.3 Stage-1 screen gates (per mode, independently)
- Screen outcomes are exactly three: **PASS**, **FAIL**, **INSUFFICIENT_SAMPLE**.
- Eligible trades < **150** ⇒ outcome = **INSUFFICIENT_SAMPLE** (owner rule, 2026-08-15). It must not be labelled PASS or FAIL, and **missing statistical power must not be used to justify relaxing filters after examining results** — a filter change motivated by a seen result is a new strategy version with new untouched OOS data.
- PF_hc ≥ **1.05** for with-trend results; any configuration whose trades are net counter-M15 is held to PF_hc ≥ **1.10** (house reversal bar).
- NP/DD$_hc ≥ 0.50; max DD reported in **% and $**.
- Reason-code distribution reviewed: no single rejection code > 90% (a filter that rejects everything is untested, not strict).

### 9.4 Walk-forward (survivors only)
- Rolling windows: IS **20** trading days → OOS **5** days, step 5 (weekly cadence, matching house reopt rhythm). Minimum 6 OOS windows before any verdict.
- **Contamination rule**: exploratory iteration happened on the dev sample (§9.2), so OOS windows falling inside the dev region are contaminated by construction. The **headline stitched-OOS verdict uses only windows whose OOS segment lies after 2026-04-25**; dev-region OOS results are reported separately as secondary evidence.
- Per-window re-optimization over the **OPT** axes only (§6); FRZ axes locked at screen values.
- **Parameter stability**: for each window winner, all grid neighbors (±1 step per axis) must retain ≥ 70% of the winner's NP (plateau rule); winners on grid boundaries trigger the house boundary-check and grid extension.
- Aggregate OOS: stitched OOS-only equity must satisfy the §9.3 gates; wfOOS-based numbers (not IS) are the only projection source (house rule post gap-audit).

### 9.5 Sim ↔ EA parity and final validation
- The Python sim and the EA share the §8 schema. Parity fixture: identical window, identical params ⇒ ≥ **90%** of trades match on (entry bar, direction, SL, TP within 1 tick); every mismatch adjudicated before proceeding.
- **Final checkpoint (house rule)**: MT5 Strategy Tester run in **"Every tick based on real ticks"** mode only (M1-close logic with intrabar SL/TP and tick-level floor checks is not faithfully testable in OHLC or simulated-tick modes) with the intended live setfile; the EA's `OnInit` prints a full parameter echo, and the tester result must reproduce the sim's OOS character (trade count within ±15%, PF_hc same side of gate). No tester proof ⇒ no deploy.
- Monte Carlo: 1,000 trade-order reshuffles of the stitched OOS trade list; report 95th-percentile DD (% and $) and P(ruin at chosen risk); risk% is acceptable only if 95p DD < 2 × backtest DD.
- Broker/data sensitivity: spread 30 vs 60 pt; tick-source cross-check (house cache vs tester ticks); Asia/killzone hour ±1h perturbation must not flip the verdict.

### 9.6 Outcome summary
Three outcomes at every stage: **PASS** = all §9.3 gates on stitched wfOOS + plateau rule + parity + tester proof + MC bound. **FAIL** = a gate missed with sufficient sample, after the pre-registered grid; no post-hoc grid growth to rescue a mode. **INSUFFICIENT_SAMPLE** = eligible trade count below threshold (150 screen / 180 headline OOS); neither pass nor fail, and not a licence to loosen filters (§9.3). A failed mode is recorded (memory note) and retired unless new evidence arrives.

### 9.7 Overfitting warnings (binding)
- 6 OPT axes is the ceiling (reduced from 12 at review; owner-approved 2026-08-15); heuristic ≥ 30 OOS trades per free axis — if headline OOS trade count < 180, the outcome is INSUFFICIENT_SAMPLE. Pruning axes further is permitted only as a **pre-registered** change before viewing the affected results; relaxing filters to manufacture sample size after viewing results is prohibited (§9.3).
- The screen window is a single 50-day regime slice; screen PASS is a *license to run WFO*, never a deployable claim.
- SOL exists to map the confluence-value surface (which filters pay). Its permissiveness makes it the more overfit-prone mode; SOL conclusions require the full WFO, not the screen.
- Prior house evidence: four counter-trend designs on gold failed to clear PF_hc 1.10. Any SOL configuration that is effectively counter-trend inherits that prior — treat marginal passes as noise.

---

## 10. Failure modes and safeguards

| # | Failure mode | Safeguard |
|---|---|---|
| F1 | Pivot repainting (using a pivot before its right-side bars closed) | `confirm_time` stamping (§2.1); consumers filter on it; parity fixture asserts no signal references a pivot younger than R bars |
| F2 | HTF look-ahead (reading the forming H1/H4/D1 bar) | POI/bias update only on that TF's closed bar (§4.7, §4.8); code review checklist item |
| F3 | Optimistic fills | Market-on-close entry only; spread/slip guards; conservative intrabar tie-break (§9.1); tester proof gate |
| F4 | Broker suffix / contract mismatch | `CSymbolX` resolves by prefix match + digits/tick validation at init; hard error if ambiguous |
| F5 | Setfile inline-comment silent disable (house-known bug) | Setfiles generated by the hardened generator only; init echo comparison is the checkpoint |
| F6 | Server DST shift moving killzones | Daily `TimeGMTOffset()` vs `Inp_ServerUTCOffset` check; warning + `RC_SESSION_BLOCK` telemetry if drifted |
| F7 | Weekend/session gaps through SL/TP | Broker-side bracket always attached at open (never hidden stops); gap-cancel rule §4.9.7; Friday cutoff |
| F8 | Spread spikes at session open / news | `Inp_MaxSpread_Points` gate at entry tick; slip guard cancels rather than chases |
| F9 | Requote/rejection loops | Bounded retries with guard re-check; terminal reason code |
| F10 | Lot normalization inflating risk | Round-down + `Inp_RiskOvershootMax` skip rule |
| F11 | Restart with orphan position/pending state | `CPositions` reconciles by magic on init; FSM cold-starts to IDLE and re-derives state from closed bars only |
| F12 | Double-counting one sweep across setups | Sweep consumed on CHoCH bind (§4.3); pool marked swept |
| F13 | News shocks (no filter by design, A8) | Daily-loss halt + per-trade 1R cap bound the damage; revisit only with new evidence |
| F14 | Equity-based sizing feedback during DD | Daily halt + cooldown; risk is % of equity so size shrinks with DD (no recovery sizing, ever) |

---

## 11. Owner decisions — status

All rulings recorded in the versioned decision register in `docs/OWNER_DECISIONS.md` under strategy version **CFX-XAU-v1.0.0-screen** (2026-08-15):

- **RESOLVED**: OD-1(A) TRC bias predicate · OD-2(A) SOL no-counter-M15 · OD-3(A) LEVEL_BAND retest.
- **PROVISIONALLY APPROVED for v1** (recommended defaults): OD-4 risk/caps · OD-5 no bias-flip exit · OD-6 session hours · OD-7 one entry per CHoCH · OD-8 weekly levels off. Changing any of these after viewing results creates a new strategy version and requires new untouched OOS evaluation.
- **Approved methodology**: 6 OPT axes; headline conclusions from untouched post-development OOS windows only; INSUFFICIENT_SAMPLE as a formal third outcome; no filter relaxation motivated by seen results.
- **Quarantined v2 experiments**: OD-2(B) counter-trend cohort, OD-3(B) displacement-origin retest — documentation only in v1.

---

## 12. Acceptance criteria for the eventual EA

1. Compiles clean (0 errors / 0 warnings) on current MetaEditor build; house rule: compile after every `.mq5` edit.
2. `OnInit` prints the full parameter echo (every input, resolved symbol, contract properties); echo matches the setfile byte-for-byte on the checked axes.
3. Determinism: two tester runs, same build/data/inputs ⇒ identical trade list and identical CSV (hash-compared).
4. Non-repainting: for any tester run, replaying the CSV offline against bar data re-derives every transition using only bars closed at each decision timestamp (automated audit script).
5. Sim parity ≥ 90% trade match on the fixture window (§9.5); mismatches documented.
6. Every terminal setup carries exactly one reason code; reason-code totals reconcile with FSM transition counts.
7. All broker-constraint paths exercised in tester (min lot, stop level, freeze level, requote simulation via deviation=0 run) without unhandled errors.
8. Risk engine: for 100 sampled fills, realized `risk_money / equity` within [0.8×, 1.25×] of `Inp_RiskPct` (rounding tolerance), zero round-ups above the overshoot cap.
9. No martingale/grid/averaging/hidden-SL code paths exist (review checklist + static grep for order-in-loss additions).
10. Honors one-position cap and all session/day caps across restart (F11 test: restart mid-position, mid-cooldown, mid-halt).
11. Tester-proof checkpoint (§9.5) recorded with screenshots/log per house workflow before any live attach.
12. Live attach only per house EA-reload protocol (flat, version log updated, D: mirror + both setfile variants).

