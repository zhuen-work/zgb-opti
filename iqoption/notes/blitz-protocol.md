# Blitz option WS protocol (captured 2026-07-03)

Blitz = `binary-options` engine, `option_type_id: 12`, `option_type: "blitz"`. NOT digital-options.

## Placement (SENT)
```json
{"name":"sendMessage","request_id":"...","msg":{
  "name":"binary-options.open-option","version":"2.0",
  "body":{
    "user_balance_id":582558649,   // BALANCE_ID
    "active_id":2452,              // asset id
    "option_type_id":12,           // 12 = blitz
    "direction":"call",            // call=HIGHER, put=LOWER
    "expired":1783065713,          // = serverSec + expiration_size (open_time + 120)
    "refund_value":0,
    "price":5.26,                  // stake (dollars)
    "value":134236155,             // spot × 1e6 — ADVISORY (server overrode w/ its own open spot)
    "profit_percent":93,           // payout %
    "expiration_size":120          // seconds (2 min)
  }}}
```
- `value` advisory: sent 134.236155, server recorded open value 134.219675. Safe to send last candle close × 1e6.
- `expired` = serverSec + 120 (not clock-aligned; blitz is fixed-duration from receipt).

## Position lifecycle (RECV) — `position-changed` → raw_event.binary_options_option_changed1
Open:  result:"opened", amount:5.26, value:134.219675 (open spot), expiration_time, expiration_size:120
Close: result:"loose" (loss) | "win" (win) | "equal" (tie/refund),
       amount:5.26, profit_amount:0 (loss) / stake×(1+payout) (win), win_enrolled_amount,
       value:<open spot>, expiration_value:<settle spot>, actual_expire
- pnl: win → profit_amount - amount ; loose → -amount ; equal → 0
- option_type:"blitz", option_type_id:12 distinguishes from binary/turbo.

## Payout + asset universe — `get-initialization-data` v3.0 → msg.blitz.actives
- payout% = 100 - actives[id].option.profit.commission
- 159 blitz actives, ALL -OTC synthetics. Top: OpenAI-OTC(2452)=92, Anthropic-OTC(2451)=89,
  Coffee/SpaceX/HYPE-OTC=88, then ~87 band (SP500 1971, DOT 2149, USDBRL 2298, USDMXN 2300,
  PLTR 2313, Mag7 2319, USD-EM pairs, commodities), 86 major FX-OTC.
- Blitz assets are broker-generated OTC — FCB ~50% edge was measured on REAL assets; must re-backtest on OTC.
