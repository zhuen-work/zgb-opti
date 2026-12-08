//+------------------------------------------------------------------+
//| ORB_TS.mq5                                                        |
//| Two-engine EA on XAUUSD:                                          |
//|   ORB engine — 4 streams, opening-range breakout on the M15       |
//|     signal TF (range + V2 fractal-confirm + SMA(8,21) cross-exit  |
//|     all computed on _ORB_EntryTF). LDN + NY sessions. Pending      |
//|     stop orders at range high/low, fixed-SL, RR target, optional   |
//|     half-TP runner. Magics 1111/2222/3333/4444.                   |
//|   TS engine  — 4 streams, continuous time-series momentum on the   |
//|     H4 signal TF. On each new H4 bar: tgt = sign(Close[1]-Close[1+N]);|
//|     on a flip, close + market-reverse with an ATR(14)-based stop,  |
//|     NO take-profit (rides until the next flip or the stop).        |
//|     Magics 7111/7222/7333/7444.                                   |
//|                                                                   |
//| Clean v1 (2026-06-06): NO daily-loss cap, NO hedges. Forked from   |
//|   DT818_pro_v8 — the ORB engine is the v8 core retargeted M5->M15  |
//|   (range already TF-parametric; fractal + SMA cross-exit retargeted|
//|   to _ORB_EntryTF; fractal width made PER-STREAM). The v8 hedge    |
//|   engine, global/session/per-stream cap engine, and streams S5/S6  |
//|   are removed entirely.                                            |
//|                                                                   |
//| Risk: engine-level. _ORB_RiskPct per ORB stream (4 x 2.25 = 9%),  |
//|   _TS_RiskPct per TS stream (4 x 0.75 = 3%). Total 12% gross.      |
//|                                                                   |
//| Timezone (preserved from v8): Vantage broker = UTC+3. Session      |
//|   hours are REAL UTC via TimeGMT(). iTime() returns broker time;   |
//|   converted to real UTC via (bt - (TimeCurrent()-TimeGMT())) for   |
//|   the range loop + fractal window. Pending expiry is converted to  |
//|   broker scale before OrderSend.                                   |
//|                                                                   |
//| Python source-of-truth: src/zgb_sim/orb_fast.py (ORB, signal_tf   |
//|   M15) + src/zgb_sim/tsmom.py (TS). Keep the TS engine here in     |
//|   lock-step with simulate_tsmom().                                 |
//+------------------------------------------------------------------+
#property copyright "ZGB Trading"
#property version   "1.00"
#property strict

#include <Trade/Trade.mqh>

CTrade g_trade;

//====================================================================
// Account / sizing inputs
//====================================================================
input double  _CapitalProtectionAmount = 0.0;    // Stop ALL trading below this equity (0=off)
input int     _LotMode                 = 1;      // 0=fixed LotStep, 1=risk%, 2=tiered
input int     TierBase                 = 2000;
input double  LotStep                  = 0.01;
input int     _MaxSpreadPts            = 50;     // Skip new orders if quoted spread > this (0=off)
// Portfolio realized-loss caps (0=off). Balance-change since baseline = realized P&L on
// an EA-only account (faithful to src/zgb_sim/cap_state.py). Day cap locks ALL new entries
// (ORB + TS) for the broker day; session caps block new ORB entries for that LDN/NY session.
// v8 live values: session 4.5%, day 9.0%. Open positions always ride to their own SL/TP.
input double  _GlobalDailyLossPct      = 0.0;    // whole-day OUTER realized-loss cap (v8 live=9.0)
input double  _SessionCapLossPct       = 0.0;    // per-session (LDN+NY) realized-loss cap (v8 live=4.5)

//====================================================================
// ORB engine globals
//====================================================================
input double           _ORB_RiskPct             = 2.25;          // Risk % per ORB stream (4 x 2.25 = 9%)
input ENUM_TIMEFRAMES  _ORB_EntryTF             = PERIOD_M15;    // signal TF: range + fractal + SMA cross-exit
input int              _ORB_MinRangePts         = 200;
input int              _ORB_MaxRangePts         = 5000;
input bool             _ORB_LDN_Enabled         = true;
input int              _ORB_LDN_StartHour       = 7;             // UTC
input bool             _ORB_NY_Enabled          = true;
input int              _ORB_NY_StartHour        = 13;            // UTC
// SMA cross-exit on post-HTP runners (computed on _ORB_EntryTF). FIXED 8/21.
input bool             _ORB_SMA_CrossExit       = true;
input int              _ORB_SMA_FastPeriod      = 8;
input int              _ORB_SMA_SlowPeriod      = 21;

//====================================================================
// ORB streams (4). Fractal-confirm is PER-STREAM (width differs by stream).
//====================================================================
input bool    _ORB_S1_Enabled              = true;
input int     _ORB_S1_Magic                = 1111;
input string  _ORB_S1_Comment              = "ORB_S1";
input int     _ORB_S1_RangeMinutes         = 90;
input int     _ORB_S1_FixedSL_Pts          = 400;
input double  _ORB_S1_RR_Ratio             = 4.0;
input double  _ORB_S1_HalfTP_Ratio         = 0.0;
input int     _ORB_S1_PendingExpireMinutes = 240;
input bool    _ORB_S1_FractalConfirm       = true;
input int     _ORB_S1_FractalWidth         = 5;

input bool    _ORB_S2_Enabled              = true;
input int     _ORB_S2_Magic                = 2222;
input string  _ORB_S2_Comment              = "ORB_S2";
input int     _ORB_S2_RangeMinutes         = 60;
input int     _ORB_S2_FixedSL_Pts          = 550;
input double  _ORB_S2_RR_Ratio             = 4.0;
input double  _ORB_S2_HalfTP_Ratio         = 0.0;
input int     _ORB_S2_PendingExpireMinutes = 240;
input bool    _ORB_S2_FractalConfirm       = true;
input int     _ORB_S2_FractalWidth         = 5;

input bool    _ORB_S3_Enabled              = true;
input int     _ORB_S3_Magic                = 3333;
input string  _ORB_S3_Comment              = "ORB_S3";
input int     _ORB_S3_RangeMinutes         = 90;
input int     _ORB_S3_FixedSL_Pts          = 550;
input double  _ORB_S3_RR_Ratio             = 4.0;
input double  _ORB_S3_HalfTP_Ratio         = 0.0;
input int     _ORB_S3_PendingExpireMinutes = 240;
input bool    _ORB_S3_FractalConfirm       = true;
input int     _ORB_S3_FractalWidth         = 5;

input bool    _ORB_S4_Enabled              = true;
input int     _ORB_S4_Magic                = 4444;
input string  _ORB_S4_Comment              = "ORB_S4";
input int     _ORB_S4_RangeMinutes         = 90;
input int     _ORB_S4_FixedSL_Pts          = 400;
input double  _ORB_S4_RR_Ratio             = 3.5;
input double  _ORB_S4_HalfTP_Ratio         = 0.4;
input int     _ORB_S4_PendingExpireMinutes = 240;
input bool    _ORB_S4_FractalConfirm       = true;
input int     _ORB_S4_FractalWidth         = 3;

//====================================================================
// TS engine globals + streams (4). Momentum on _TS_SignalTF; ATR stop; no TP.
//====================================================================
input double           _TS_RiskPct      = 0.75;          // Risk % per TS stream (4 x 0.75 = 3%)
input ENUM_TIMEFRAMES  _TS_SignalTF     = PERIOD_H4;
input int              _TS_ATRPeriod    = 14;

input bool    _TS_S1_Enabled  = true;
input int     _TS_S1_Magic    = 7111;
input string  _TS_S1_Comment  = "TS_S1";
input int     _TS_S1_N        = 10;     // momentum lookback in H4 bars
input double  _TS_S1_SLATRMult= 4.0;    // stop = sl_mult * ATR(_TS_ATRPeriod, H4)

input bool    _TS_S2_Enabled  = true;
input int     _TS_S2_Magic    = 7222;
input string  _TS_S2_Comment  = "TS_S2";
input int     _TS_S2_N        = 10;
input double  _TS_S2_SLATRMult= 3.5;

input bool    _TS_S3_Enabled  = true;
input int     _TS_S3_Magic    = 7333;
input string  _TS_S3_Comment  = "TS_S3";
input int     _TS_S3_N        = 30;
input double  _TS_S3_SLATRMult= 4.0;

input bool    _TS_S4_Enabled  = true;
input int     _TS_S4_Magic    = 7444;
input string  _TS_S4_Comment  = "TS_S4";
input int     _TS_S4_N        = 27;
input double  _TS_S4_SLATRMult= 4.0;

//====================================================================
// Globals
//====================================================================
datetime g_lastBar_ORB = 0;       // _ORB_EntryTF bar tracker for SMA cross-exit
datetime g_lastBar_TS  = 0;       // _TS_SignalTF bar tracker for the TS engine

struct ORBStreamCfg
{
   bool   enabled;
   int    magic;
   string comment;
   int    range_minutes;
   int    fixed_sl_pts;
   double rr_ratio;
   double half_tp_ratio;
   int    pending_expire_minutes;
   bool   fractal_confirm;
   int    fractal_width;
};
ORBStreamCfg g_cfg_s1, g_cfg_s2, g_cfg_s3, g_cfg_s4;

struct ORBSession
{
   bool       active;
   bool       fired;
   bool       fired_buy;
   bool       fired_sell;
   datetime   range_start;
   datetime   range_end;
   datetime   pending_expire;
   double     range_high;
   double     range_low;
};
ORBSession g_s1_ldn = {0};   ORBSession g_s1_ny = {0};
ORBSession g_s2_ldn = {0};   ORBSession g_s2_ny = {0};
ORBSession g_s3_ldn = {0};   ORBSession g_s3_ny = {0};
ORBSession g_s4_ldn = {0};   ORBSession g_s4_ny = {0};

struct TSStreamCfg
{
   bool   enabled;
   int    magic;
   string comment;
   int    n;             // momentum lookback (bars)
   double sl_atr_mult;   // stop distance = sl_atr_mult * ATR
   // runtime flip state (set at the H4 close, executed by TSReconcile each tick)
   int    target_dir;    // desired held direction (+1 BUY / -1 SELL)
   double sl_dist;       // SL distance (price) captured at signal time
   bool   armed;         // an unfilled flip is outstanding -> reconcile every tick
};
TSStreamCfg g_ts_s1, g_ts_s2, g_ts_s3, g_ts_s4;

//====================================================================
// Helpers
//====================================================================
bool IsNewBar(ENUM_TIMEFRAMES tf, datetime &lastTime)
{
   datetime t = iTime(_Symbol, tf, 0);
   if(t != lastTime) { lastTime = t; return true; }
   return false;
}

double NormPrice(double price)
{
   double ts = SymbolInfoDouble(_Symbol, SYMBOL_TRADE_TICK_SIZE);
   if(ts <= 0) return NormalizeDouble(price, _Digits);
   return NormalizeDouble(MathRound(price / ts) * ts, _Digits);
}

// risk%-of-balance sizing. slPoints = stop distance in POINTS. riskPct supplied
// by the caller (ORB streams use _ORB_RiskPct, TS streams use _TS_RiskPct).
double CalcLots(double slPoints, double riskPct)
{
   double lots = 0;
   if(_LotMode == 0) lots = LotStep;
   else if(_LotMode == 1)
   {
      double riskMoney = AccountInfoDouble(ACCOUNT_BALANCE) * riskPct / 100.0;
      double tickVal   = SymbolInfoDouble(_Symbol, SYMBOL_TRADE_TICK_VALUE);
      double tickSize  = SymbolInfoDouble(_Symbol, SYMBOL_TRADE_TICK_SIZE);
      if(tickVal <= 0 || tickSize <= 0 || slPoints <= 0) return 0;
      double slMoney = (slPoints * _Point / tickSize) * tickVal;
      if(slMoney <= 0) return 0;
      lots = riskMoney / slMoney;
   }
   else if(_LotMode == 2)
   {
      int tiers = (int)MathFloor(AccountInfoDouble(ACCOUNT_BALANCE) / TierBase);
      lots = MathMax(1, tiers) * LotStep;
   }
   double minL = SymbolInfoDouble(_Symbol, SYMBOL_VOLUME_MIN);
   double maxL = SymbolInfoDouble(_Symbol, SYMBOL_VOLUME_MAX);
   double step = SymbolInfoDouble(_Symbol, SYMBOL_VOLUME_STEP);
   if(step <= 0) step = 0.01;
   lots = MathMax(minL, MathMin(maxL, lots));
   lots = MathRound(lots / step) * step;
   return lots;
}

void CancelPendingByMagic(int magic)
{
   for(int i = OrdersTotal() - 1; i >= 0; i--)
   {
      ulong t = OrderGetTicket(i);
      if(t == 0 || !OrderSelect(t)) continue;
      if(OrderGetString(ORDER_SYMBOL) != _Symbol) continue;
      if((int)OrderGetInteger(ORDER_MAGIC) != magic) continue;
      g_trade.OrderDelete(t);
   }
}

void ClosePositionsByMagic(int magic)
{
   for(int i = PositionsTotal() - 1; i >= 0; i--)
   {
      ulong t = PositionGetTicket(i);
      if(t == 0 || !PositionSelectByTicket(t)) continue;
      if(PositionGetString(POSITION_SYMBOL) != _Symbol) continue;
      if((int)PositionGetInteger(POSITION_MAGIC) != magic) continue;
      g_trade.PositionClose(t);
   }
}

// Returns the open-position direction for a magic: +1 BUY, -1 SELL, 0 none.
int PositionDirByMagic(int magic)
{
   for(int i = PositionsTotal() - 1; i >= 0; i--)
   {
      ulong t = PositionGetTicket(i);
      if(t == 0 || !PositionSelectByTicket(t)) continue;
      if(PositionGetString(POSITION_SYMBOL) != _Symbol) continue;
      if((int)PositionGetInteger(POSITION_MAGIC) != magic) continue;
      return (PositionGetInteger(POSITION_TYPE) == POSITION_TYPE_BUY) ? +1 : -1;
   }
   return 0;
}

// Spread sanity guard. Skip new orders when the quoted spread is abnormally wide.
bool SpreadOK()
{
   if(_MaxSpreadPts <= 0) return true;
   long spread_pts = SymbolInfoInteger(_Symbol, SYMBOL_SPREAD);
   return (spread_pts <= _MaxSpreadPts);
}

//====================================================================
// ORB engine
//====================================================================
void InitORBSession(ORBSession &s, const ORBStreamCfg &cfg, int startHourBroker, datetime now_broker)
{
   MqlDateTime mt; TimeToStruct(now_broker, mt);
   mt.hour = startHourBroker; mt.min = 0; mt.sec = 0;
   s.range_start = StructToTime(mt);
   s.range_end   = s.range_start + cfg.range_minutes * 60;
   s.pending_expire = s.range_end + cfg.pending_expire_minutes * 60;
   s.active = true;
   s.fired = false;
   s.fired_buy  = false;
   s.fired_sell = false;
   s.range_high = 0;
   s.range_low  = 0;
}

// V2 fractal confirmation on _ORB_EntryTF. Returns true if a confirmed
// `width`-bar up-fractal exists with high > break_level inside [range_end, now].
// Bar[0] is forming; newest closed = bar[1]; earliest valid candidate = half+1.
bool FractalConfirmedAbove(double break_level, datetime range_end_utc, int width)
{
   if(width < 3 || (width % 2) == 0) return false;
   int half = width / 2;
   long broker_offset_s = (long)TimeCurrent() - (long)TimeGMT();
   for(int i = half + 1; i < 100; i++)
   {
      datetime ct_broker = iTime(_Symbol, _ORB_EntryTF, i);
      if(ct_broker == 0) break;
      datetime ct_utc = (datetime)((long)ct_broker - broker_offset_s);
      if(ct_utc < range_end_utc) break;
      double ch = iHigh(_Symbol, _ORB_EntryTF, i);
      if(ch <= break_level) continue;
      bool is_fractal = true;
      for(int k = 1; k <= half; k++)
      {
         if(iHigh(_Symbol, _ORB_EntryTF, i - k) >= ch ||
            iHigh(_Symbol, _ORB_EntryTF, i + k) >= ch)
         { is_fractal = false; break; }
      }
      if(is_fractal) return true;
   }
   return false;
}

bool FractalConfirmedBelow(double break_level, datetime range_end_utc, int width)
{
   if(width < 3 || (width % 2) == 0) return false;
   int half = width / 2;
   long broker_offset_s = (long)TimeCurrent() - (long)TimeGMT();
   for(int i = half + 1; i < 100; i++)
   {
      datetime ct_broker = iTime(_Symbol, _ORB_EntryTF, i);
      if(ct_broker == 0) break;
      datetime ct_utc = (datetime)((long)ct_broker - broker_offset_s);
      if(ct_utc < range_end_utc) break;
      double cl = iLow(_Symbol, _ORB_EntryTF, i);
      if(cl >= break_level) continue;
      bool is_fractal = true;
      for(int k = 1; k <= half; k++)
      {
         if(iLow(_Symbol, _ORB_EntryTF, i - k) <= cl ||
            iLow(_Symbol, _ORB_EntryTF, i + k) <= cl)
         { is_fractal = false; break; }
      }
      if(is_fractal) return true;
   }
   return false;
}

void UpdateORBSession(ORBSession &s, const ORBStreamCfg &cfg, datetime now)
{
   if(!s.active) return;
   MqlDateTime mt_now, mt_range;
   TimeToStruct(now, mt_now);
   TimeToStruct(s.range_start, mt_range);
   if(mt_now.day != mt_range.day || mt_now.mon != mt_range.mon)
   {
      s.active = false;
      return;
   }

   if(now < s.range_end)
   {
      // iTime() is broker-time; range_start is real UTC. Convert before compare.
      long broker_offset_s = (long)TimeCurrent() - (long)TimeGMT();
      for(int i = 0; i < 50; i++)
      {
         datetime bt_broker = iTime(_Symbol, _ORB_EntryTF, i);
         datetime bt = (datetime)((long)bt_broker - broker_offset_s);
         if(bt < s.range_start) break;
         if(bt >= s.range_end) continue;
         double h = iHigh(_Symbol, _ORB_EntryTF, i);
         double l = iLow(_Symbol, _ORB_EntryTF, i);
         if(s.range_high == 0 || h > s.range_high) s.range_high = h;
         if(s.range_low  == 0 || l < s.range_low)  s.range_low  = l;
      }
      return;
   }

   if(!(s.fired_buy && s.fired_sell) && s.range_high > 0 && s.range_low > 0)
   {
      double range_pts = (s.range_high - s.range_low) / _Point;
      if(range_pts < _ORB_MinRangePts || range_pts > _ORB_MaxRangePts)
      { s.fired_buy = true; s.fired_sell = true; s.fired = true; return; }
      double sl_dist_pts = (cfg.fixed_sl_pts > 0) ? cfg.fixed_sl_pts : range_pts;
      double tp_dist_pts = sl_dist_pts * cfg.rr_ratio;
      double ask = SymbolInfoDouble(_Symbol, SYMBOL_ASK);
      double bid = SymbolInfoDouble(_Symbol, SYMBOL_BID);
      int stopsLvl = (int)SymbolInfoInteger(_Symbol, SYMBOL_TRADE_STOPS_LEVEL);

      double totalLots = CalcLots(sl_dist_pts, _ORB_RiskPct);
      if(totalLots <= 0) { s.fired_buy = true; s.fired_sell = true; s.fired = true; return; }
      double halfLots = totalLots;
      if(cfg.half_tp_ratio > 0)
      {
         double step = SymbolInfoDouble(_Symbol, SYMBOL_VOLUME_STEP);
         double minL = SymbolInfoDouble(_Symbol, SYMBOL_VOLUME_MIN);
         if(step <= 0) step = 0.01;
         halfLots = MathRound(totalLots / 2.0 / step) * step;
         if(halfLots < minL) halfLots = minL;
      }

      g_trade.SetExpertMagicNumber(cfg.magic);

      // MT5 stores pending expiry in broker scale; pending_expire is real UTC.
      long _broker_offset_s = (long)TimeCurrent() - (long)TimeGMT();
      datetime expire_broker = (datetime)((long)s.pending_expire + _broker_offset_s);

      // Per-stream fractal-confirm gate. Each side arms independently.
      bool gate_buy_ok  = !cfg.fractal_confirm || FractalConfirmedAbove(s.range_high, s.range_end, cfg.fractal_width);
      bool gate_sell_ok = !cfg.fractal_confirm || FractalConfirmedBelow(s.range_low,  s.range_end, cfg.fractal_width);

      if(!s.fired_buy && gate_buy_ok)
      {
         double buyEntry = NormPrice(s.range_high);
         double minBuy   = NormPrice(ask + stopsLvl * _Point);
         if(buyEntry < minBuy) buyEntry = minBuy;
         if(buyEntry > ask)
         {
            double sl = NormPrice(buyEntry - sl_dist_pts * _Point);
            double tp = NormPrice(buyEntry + tp_dist_pts * _Point);
            if(cfg.half_tp_ratio > 0)
            {
               double tpHalf = NormPrice(buyEntry + tp_dist_pts * cfg.half_tp_ratio * _Point);
               g_trade.BuyStop(halfLots, buyEntry, _Symbol, sl, tpHalf,
                               ORDER_TIME_SPECIFIED, expire_broker, cfg.comment);
               g_trade.BuyStop(halfLots, buyEntry, _Symbol, sl, tp,
                               ORDER_TIME_SPECIFIED, expire_broker, cfg.comment);
            }
            else
               g_trade.BuyStop(totalLots, buyEntry, _Symbol, sl, tp,
                               ORDER_TIME_SPECIFIED, expire_broker, cfg.comment);
         }
         s.fired_buy = true;
      }
      if(!s.fired_sell && gate_sell_ok)
      {
         double sellEntry = NormPrice(s.range_low);
         double maxSell   = NormPrice(bid - stopsLvl * _Point);
         if(sellEntry > maxSell) sellEntry = maxSell;
         if(sellEntry < bid)
         {
            double sl = NormPrice(sellEntry + sl_dist_pts * _Point);
            double tp = NormPrice(sellEntry - tp_dist_pts * _Point);
            if(cfg.half_tp_ratio > 0)
            {
               double tpHalf = NormPrice(sellEntry - tp_dist_pts * cfg.half_tp_ratio * _Point);
               g_trade.SellStop(halfLots, sellEntry, _Symbol, sl, tpHalf,
                                ORDER_TIME_SPECIFIED, expire_broker, cfg.comment);
               g_trade.SellStop(halfLots, sellEntry, _Symbol, sl, tp,
                                ORDER_TIME_SPECIFIED, expire_broker, cfg.comment);
            }
            else
               g_trade.SellStop(totalLots, sellEntry, _Symbol, sl, tp,
                                ORDER_TIME_SPECIFIED, expire_broker, cfg.comment);
         }
         s.fired_sell = true;
      }
      if(s.fired_buy && s.fired_sell) s.fired = true;
   }

   if(now >= s.pending_expire)
   {
      CancelPendingByMagic(cfg.magic);
      s.active = false;
   }
}

//====================================================================
// Portfolio realized-loss caps (faithful to src/zgb_sim/cap_state.py).
// Realized P&L = balance-change since each baseline (exact on an EA-only acct).
// Day cap locks the whole broker day; session caps reset at each LDN/NY start.
// NY window is bounded at the broker-day rollover (broker-midnight in UTC) so an
// LDN loss can't bleed into NY's baseline. Lock fire cancels open ORB pendings;
// open positions ride to their own SL/TP.
//====================================================================
datetime g_cap_day = 0;   double g_day_bal0  = 0.0;  bool g_day_lock = false;
datetime g_ldn_day = 0;   double g_ldn_bal0  = 0.0;  bool g_ldn_lock = false;
datetime g_ny_day  = 0;   double g_ny_bal0   = 0.0;  bool g_ny_lock  = false;

datetime CapDayStart(datetime now)
{
   MqlDateTime mt; TimeToStruct(now, mt);
   mt.hour = 0; mt.min = 0; mt.sec = 0;
   return StructToTime(mt);
}

void CancelORBPendings()
{
   for(int i = OrdersTotal() - 1; i >= 0; i--)
   {
      ulong t = OrderGetTicket(i);
      if(t == 0 || !OrderSelect(t)) continue;
      if(OrderGetString(ORDER_SYMBOL) != _Symbol) continue;
      int mg = (int)OrderGetInteger(ORDER_MAGIC);
      if(mg == g_cfg_s1.magic || mg == g_cfg_s2.magic ||
         mg == g_cfg_s3.magic || mg == g_cfg_s4.magic)
         g_trade.OrderDelete(t);
   }
}

void UpdateCapStates()
{
   datetime today = CapDayStart(TimeCurrent());     // broker-midnight key
   double   bal   = AccountInfoDouble(ACCOUNT_BALANCE);

   // whole-day OUTER cap
   if(today != g_cap_day) { g_cap_day = today; g_day_bal0 = bal; g_day_lock = false; }
   if(!g_day_lock && g_day_bal0 > 0 && _GlobalDailyLossPct > 0 &&
      (bal - g_day_bal0) <= -g_day_bal0 * _GlobalDailyLossPct / 100.0)
   {
      CancelORBPendings(); g_day_lock = true;
      PrintFormat("[ORB_TS] DAY-OUTER cap hit $%.2f (%.2f%%) — all new entries blocked.",
                  bal - g_day_bal0, (bal - g_day_bal0) / g_day_bal0 * 100.0);
   }

   // per-session caps (real-UTC windows via TimeGMT; NY bounded at broker rollover)
   MqlDateTime g; TimeToStruct(TimeGMT(), g);
   int  bo   = (int)(((long)TimeCurrent() - (long)TimeGMT()) / 3600);
   int  roll = ((24 - bo) % 24 + 24) % 24; if(roll <= _ORB_NY_StartHour) roll = 24;
   bool in_ldn = (g.hour >= _ORB_LDN_StartHour && g.hour < _ORB_NY_StartHour);
   bool in_ny  = (g.hour >= _ORB_NY_StartHour && g.hour < roll);

   if(in_ldn && today != g_ldn_day) { g_ldn_day = today; g_ldn_bal0 = bal; g_ldn_lock = false; }
   if(in_ny  && today != g_ny_day)  { g_ny_day  = today; g_ny_bal0  = bal; g_ny_lock  = false; }

   if(_SessionCapLossPct > 0)
   {
      if(in_ldn && !g_ldn_lock && g_ldn_bal0 > 0 &&
         (bal - g_ldn_bal0) <= -g_ldn_bal0 * _SessionCapLossPct / 100.0)
      { CancelORBPendings(); g_ldn_lock = true;
        PrintFormat("[ORB_TS] LDN session cap hit $%.2f — new LDN ORB entries blocked.", bal - g_ldn_bal0); }
      if(in_ny && !g_ny_lock && g_ny_bal0 > 0 &&
         (bal - g_ny_bal0) <= -g_ny_bal0 * _SessionCapLossPct / 100.0)
      { CancelORBPendings(); g_ny_lock = true;
        PrintFormat("[ORB_TS] NY session cap hit $%.2f — new NY ORB entries blocked.", bal - g_ny_bal0); }
   }
}

void ProcessORBStream(const ORBStreamCfg &cfg, ORBSession &ldn_state, ORBSession &ny_state,
                       bool ldn_blocked, bool ny_blocked)
{
   if(!cfg.enabled) return;
   if(!SpreadOK()) return;
   datetime now = TimeGMT();   // real UTC; session start hours are UTC
   MqlDateTime mt; TimeToStruct(now, mt);

   if(_ORB_LDN_Enabled && !ldn_blocked)
   {
      if(!ldn_state.active && mt.hour == _ORB_LDN_StartHour && mt.min < 5)
         InitORBSession(ldn_state, cfg, _ORB_LDN_StartHour, now);
      UpdateORBSession(ldn_state, cfg, now);
   }
   if(_ORB_NY_Enabled && !ny_blocked)
   {
      if(!ny_state.active && mt.hour == _ORB_NY_StartHour && mt.min < 5)
         InitORBSession(ny_state, cfg, _ORB_NY_StartHour, now);
      UpdateORBSession(ny_state, cfg, now);
   }
}

//====================================================================
// ORB SMA(fast) x SMA(slow) cross-exit on _ORB_EntryTF closes.
// For each stream with HalfTP_Ratio > 0: if exactly ONE position is open
// (half-lot TP'd, runner remains) AND the cross opposes the runner AND the
// runner is in profit -> close at market.
//====================================================================
void CheckSMACrossExitForMagic(int magic, double half_tp_ratio,
                                const string label, int cross_dir)
{
   if(half_tp_ratio <= 0.0) return;
   int active = 0;
   ulong runner_ticket = 0;
   int  runner_dir = 0;
   double runner_profit = 0.0;
   for(int i = PositionsTotal() - 1; i >= 0; i--)
   {
      ulong tk = PositionGetTicket(i);
      if(tk == 0 || !PositionSelectByTicket(tk)) continue;
      if(PositionGetString(POSITION_SYMBOL) != _Symbol) continue;
      if((int)PositionGetInteger(POSITION_MAGIC) != magic) continue;
      active++;
      runner_ticket = tk;
      runner_dir = (PositionGetInteger(POSITION_TYPE) == POSITION_TYPE_BUY) ? +1 : -1;
      runner_profit = PositionGetDouble(POSITION_PROFIT) + PositionGetDouble(POSITION_SWAP);
   }
   if(active != 1) return;
   if(cross_dir == -1 && runner_dir != +1) return;
   if(cross_dir == +1 && runner_dir != -1) return;
   if(runner_profit <= 0.0) return;
   if(!PositionSelectByTicket(runner_ticket)) return;
   g_trade.SetExpertMagicNumber(magic);
   bool ok = g_trade.PositionClose(runner_ticket);
   PrintFormat("[%s] SMA-cross-exit (dir=%s runner=%s profit=$%.2f) close=%s",
               label, (cross_dir == -1 ? "BEARISH" : "BULLISH"),
               (runner_dir == +1 ? "BUY" : "SELL"), runner_profit, (ok ? "OK" : "FAIL"));
}

void CheckSMACrossExitOnNewBar()
{
   if(!_ORB_SMA_CrossExit) return;
   datetime cur = iTime(_Symbol, _ORB_EntryTF, 1);   // just-closed bar
   if(cur == 0 || cur == g_lastBar_ORB) return;
   g_lastBar_ORB = cur;

   int fast = _ORB_SMA_FastPeriod;
   int slow = _ORB_SMA_SlowPeriod;
   if(fast < 2 || slow <= fast) return;

   int needed = slow + 1;
   double closes[];
   ArrayResize(closes, needed);
   for(int k = 0; k < needed; k++)
      closes[k] = iClose(_Symbol, _ORB_EntryTF, k + 1);   // shift 1 = most recent closed

   double sma_fast_cur = 0.0, sma_slow_cur = 0.0, sma_fast_prev = 0.0, sma_slow_prev = 0.0;
   for(int k = 0; k < fast; k++) sma_fast_cur += closes[k];
   for(int k = 0; k < slow; k++) sma_slow_cur += closes[k];
   for(int k = 1; k < fast + 1; k++) sma_fast_prev += closes[k];
   for(int k = 1; k < slow + 1; k++) sma_slow_prev += closes[k];
   sma_fast_cur  /= (double)fast;  sma_slow_cur  /= (double)slow;
   sma_fast_prev /= (double)fast;  sma_slow_prev /= (double)slow;

   double prev_diff = sma_fast_prev - sma_slow_prev;
   double cur_diff  = sma_fast_cur  - sma_slow_cur;
   int cross_dir = 0;
   if(prev_diff >= 0.0 && cur_diff <  0.0) cross_dir = -1;       // bearish
   else if(prev_diff <  0.0 && cur_diff >= 0.0) cross_dir = +1;  // bullish
   if(cross_dir == 0) return;

   CheckSMACrossExitForMagic(g_cfg_s1.magic, g_cfg_s1.half_tp_ratio, "ORB_S1", cross_dir);
   CheckSMACrossExitForMagic(g_cfg_s2.magic, g_cfg_s2.half_tp_ratio, "ORB_S2", cross_dir);
   CheckSMACrossExitForMagic(g_cfg_s3.magic, g_cfg_s3.half_tp_ratio, "ORB_S3", cross_dir);
   CheckSMACrossExitForMagic(g_cfg_s4.magic, g_cfg_s4.half_tp_ratio, "ORB_S4", cross_dir);
}

//====================================================================
// TS engine — continuous time-series momentum on _TS_SignalTF.
// ATR is a SIMPLE moving average of True Range over the last `period` closed
// bars (shifts 1..period) — matches src/zgb_sim/tsmom.py exactly (NOT iATR's
// Wilder smoothing). Keep these in lock-step.
//====================================================================
double ComputeATR_SMA(ENUM_TIMEFRAMES tf, int period)
{
   if(period < 1) return 0.0;
   double sum = 0.0;
   for(int k = 1; k <= period; k++)
   {
      double h  = iHigh(_Symbol, tf, k);
      double l  = iLow(_Symbol, tf, k);
      double cp = iClose(_Symbol, tf, k + 1);   // previous bar's close
      double tr = MathMax(h - l, MathMax(MathAbs(h - cp), MathAbs(l - cp)));
      sum += tr;
   }
   return sum / period;
}

// Called once per closed _TS_SignalTF bar: decide the desired held direction
// from momentum and ARM a flip if it differs from the current position. The
// `armed` flag is set ONLY here (at the bar close), so a stop-out mid-bar does
// NOT trigger an intrabar re-entry — re-entry can only re-arm at the next bar,
// matching simulate_tsmom().
void TSOnNewBar(TSStreamCfg &cfg)
{
   if(!cfg.enabled) return;
   double c1 = iClose(_Symbol, _TS_SignalTF, 1);
   double cN = iClose(_Symbol, _TS_SignalTF, 1 + cfg.n);
   if(c1 <= 0 || cN <= 0) return;
   int tgt = (c1 > cN) ? +1 : ((c1 < cN) ? -1 : 0);

   int curdir = PositionDirByMagic(cfg.magic);
   if(tgt == 0 || tgt == curdir) { cfg.armed = false; return; }   // hold / already aligned

   double atr = ComputeATR_SMA(_TS_SignalTF, _TS_ATRPeriod);
   if(atr <= 0) { cfg.armed = false; return; }

   cfg.target_dir = tgt;
   cfg.sl_dist    = cfg.sl_atr_mult * atr;   // SL distance fixed at signal time
   cfg.armed      = true;
}

// Called every tick: if a flip is armed, execute it (close opposite, open
// target). Retries each tick until filled — so a momentary [Market closed]
// rejection at an H4 session boundary (e.g. the ~01:00 gold break) self-heals
// on the next tick once the market reopens, instead of being lost.
void TSReconcile(TSStreamCfg &cfg)
{
   if(!cfg.enabled || !cfg.armed) return;
   if(!SpreadOK()) return;

   int curdir = PositionDirByMagic(cfg.magic);
   if(curdir == cfg.target_dir) { cfg.armed = false; return; }   // flip complete

   if(curdir != 0)
   {
      ClosePositionsByMagic(cfg.magic);
      if(PositionDirByMagic(cfg.magic) != 0) return;             // close failed -> retry next tick
   }

   double lots = CalcLots(cfg.sl_dist / _Point, _TS_RiskPct);
   if(lots <= 0) { cfg.armed = false; return; }

   g_trade.SetExpertMagicNumber(cfg.magic);
   bool ok;
   if(cfg.target_dir == +1)
   {
      double ask = SymbolInfoDouble(_Symbol, SYMBOL_ASK);
      double sl  = NormPrice(ask - cfg.sl_dist);
      ok = g_trade.Buy(lots, _Symbol, 0.0, sl, 0.0, cfg.comment);    // market, no TP
   }
   else
   {
      double bid = SymbolInfoDouble(_Symbol, SYMBOL_BID);
      double sl  = NormPrice(bid + cfg.sl_dist);
      ok = g_trade.Sell(lots, _Symbol, 0.0, sl, 0.0, cfg.comment);   // market, no TP
   }
   if(ok)
   {
      cfg.armed = false;
      PrintFormat("[%s] TS flip -> %s %.2f lots SL-dist=%.2f (N=%d) OK",
                  cfg.comment, (cfg.target_dir == +1 ? "BUY" : "SELL"), lots, cfg.sl_dist, cfg.n);
   }
   // if !ok (e.g. market closed at the H4 boundary) keep armed -> retry next tick
}

//====================================================================
// OnInit
//====================================================================
int OnInit()
{
   g_trade.SetExpertMagicNumber(_ORB_S1_Magic);
   g_trade.SetDeviationInPoints(50);

   #define BUILD_ORB_CFG(N) \
      g_cfg_s##N.enabled                = _ORB_S##N##_Enabled; \
      g_cfg_s##N.magic                  = _ORB_S##N##_Magic; \
      g_cfg_s##N.comment                = _ORB_S##N##_Comment; \
      g_cfg_s##N.range_minutes          = _ORB_S##N##_RangeMinutes; \
      g_cfg_s##N.fixed_sl_pts           = _ORB_S##N##_FixedSL_Pts; \
      g_cfg_s##N.rr_ratio               = _ORB_S##N##_RR_Ratio; \
      g_cfg_s##N.half_tp_ratio          = _ORB_S##N##_HalfTP_Ratio; \
      g_cfg_s##N.pending_expire_minutes = _ORB_S##N##_PendingExpireMinutes; \
      g_cfg_s##N.fractal_confirm        = _ORB_S##N##_FractalConfirm; \
      g_cfg_s##N.fractal_width          = _ORB_S##N##_FractalWidth
   BUILD_ORB_CFG(1); BUILD_ORB_CFG(2); BUILD_ORB_CFG(3); BUILD_ORB_CFG(4);
   #undef BUILD_ORB_CFG

   #define BUILD_TS_CFG(N) \
      g_ts_s##N.enabled     = _TS_S##N##_Enabled; \
      g_ts_s##N.magic       = _TS_S##N##_Magic; \
      g_ts_s##N.comment     = _TS_S##N##_Comment; \
      g_ts_s##N.n           = _TS_S##N##_N; \
      g_ts_s##N.sl_atr_mult = _TS_S##N##_SLATRMult; \
      g_ts_s##N.target_dir  = 0; \
      g_ts_s##N.sl_dist     = 0.0; \
      g_ts_s##N.armed       = false
   BUILD_TS_CFG(1); BUILD_TS_CFG(2); BUILD_TS_CFG(3); BUILD_TS_CFG(4);
   #undef BUILD_TS_CFG

   g_lastBar_ORB = iTime(_Symbol, _ORB_EntryTF, 1);
   g_lastBar_TS  = iTime(_Symbol, _TS_SignalTF, 0);
   g_cap_day = CapDayStart(TimeCurrent());
   g_day_bal0 = AccountInfoDouble(ACCOUNT_BALANCE);

   long broker_off = (long)TimeCurrent() - (long)TimeGMT();
   PrintFormat("[ORB_TS v1.0] Init. ORB streams S1=%d S2=%d S3=%d S4=%d  (signalTF=%s)  "
               "TS streams T1=%d T2=%d T3=%d T4=%d  (signalTF=%s)  "
               "Sessions LDN_hr=%d NY_hr=%d  SMA_CrossExit=%s(%d,%d)  "
               "RiskPct ORB=%.2f TS=%.2f  Hedges=OFF  Cap(session=%.1f%% day=%.1f%%)  (broker=%+.1fh vs UTC)",
               _ORB_S1_Enabled, _ORB_S2_Enabled, _ORB_S3_Enabled, _ORB_S4_Enabled,
               EnumToString(_ORB_EntryTF),
               _TS_S1_Enabled, _TS_S2_Enabled, _TS_S3_Enabled, _TS_S4_Enabled,
               EnumToString(_TS_SignalTF),
               _ORB_LDN_StartHour, _ORB_NY_StartHour,
               (_ORB_SMA_CrossExit ? "true" : "false"), _ORB_SMA_FastPeriod, _ORB_SMA_SlowPeriod,
               _ORB_RiskPct, _TS_RiskPct, _SessionCapLossPct, _GlobalDailyLossPct,
               broker_off / 3600.0);
   PrintFormat("[ORB_TS v1.0] ORB: "
               "S1[%s R=%d SL=%d RR=%.1f HTP=%.2f Frac=%s/w%d]  "
               "S2[%s R=%d SL=%d RR=%.1f HTP=%.2f Frac=%s/w%d]  "
               "S3[%s R=%d SL=%d RR=%.1f HTP=%.2f Frac=%s/w%d]  "
               "S4[%s R=%d SL=%d RR=%.1f HTP=%.2f Frac=%s/w%d]",
               _ORB_S1_Comment,_ORB_S1_RangeMinutes,_ORB_S1_FixedSL_Pts,_ORB_S1_RR_Ratio,_ORB_S1_HalfTP_Ratio,(_ORB_S1_FractalConfirm?"Y":"N"),_ORB_S1_FractalWidth,
               _ORB_S2_Comment,_ORB_S2_RangeMinutes,_ORB_S2_FixedSL_Pts,_ORB_S2_RR_Ratio,_ORB_S2_HalfTP_Ratio,(_ORB_S2_FractalConfirm?"Y":"N"),_ORB_S2_FractalWidth,
               _ORB_S3_Comment,_ORB_S3_RangeMinutes,_ORB_S3_FixedSL_Pts,_ORB_S3_RR_Ratio,_ORB_S3_HalfTP_Ratio,(_ORB_S3_FractalConfirm?"Y":"N"),_ORB_S3_FractalWidth,
               _ORB_S4_Comment,_ORB_S4_RangeMinutes,_ORB_S4_FixedSL_Pts,_ORB_S4_RR_Ratio,_ORB_S4_HalfTP_Ratio,(_ORB_S4_FractalConfirm?"Y":"N"),_ORB_S4_FractalWidth);
   PrintFormat("[ORB_TS v1.0] TS: "
               "T1[%s N=%d SLx%.1f mag=%d]  T2[%s N=%d SLx%.1f mag=%d]  "
               "T3[%s N=%d SLx%.1f mag=%d]  T4[%s N=%d SLx%.1f mag=%d]  ATRperiod=%d",
               _TS_S1_Comment,_TS_S1_N,_TS_S1_SLATRMult,_TS_S1_Magic,
               _TS_S2_Comment,_TS_S2_N,_TS_S2_SLATRMult,_TS_S2_Magic,
               _TS_S3_Comment,_TS_S3_N,_TS_S3_SLATRMult,_TS_S3_Magic,
               _TS_S4_Comment,_TS_S4_N,_TS_S4_SLATRMult,_TS_S4_Magic, _TS_ATRPeriod);
   return INIT_SUCCEEDED;
}

void OnDeinit(const int reason) {}

//====================================================================
// OnTick
//====================================================================
void OnTick()
{
   if(_CapitalProtectionAmount > 0 &&
      AccountInfoDouble(ACCOUNT_EQUITY) < _CapitalProtectionAmount)
      return;

   // Portfolio realized-loss caps. Day lock blocks ALL new entries (ORB + TS);
   // session locks block new ORB entries for that LDN/NY session. Open positions ride.
   UpdateCapStates();
   bool day_locked  = g_day_lock;
   bool ldn_blocked = day_locked || g_ldn_lock;
   bool ny_blocked  = day_locked || g_ny_lock;

   // ORB engine — tick-driven (range build + pending placement + expiry).
   ProcessORBStream(g_cfg_s1, g_s1_ldn, g_s1_ny, ldn_blocked, ny_blocked);
   ProcessORBStream(g_cfg_s2, g_s2_ldn, g_s2_ny, ldn_blocked, ny_blocked);
   ProcessORBStream(g_cfg_s3, g_s3_ldn, g_s3_ny, ldn_blocked, ny_blocked);
   ProcessORBStream(g_cfg_s4, g_s4_ldn, g_s4_ny, ldn_blocked, ny_blocked);

   // ORB runner cross-exit — once per closed _ORB_EntryTF bar.
   CheckSMACrossExitOnNewBar();

   // TS engine — arm flips once per closed _TS_SignalTF (H4) bar, then reconcile
   // (execute armed flips) every tick so boundary [Market closed] rejects retry.
   // While the whole-day cap is locked: no new flips and no executions (open TS
   // positions ride to their own ATR stop).
   if(!day_locked)
   {
      if(IsNewBar(_TS_SignalTF, g_lastBar_TS))
      {
         TSOnNewBar(g_ts_s1);
         TSOnNewBar(g_ts_s2);
         TSOnNewBar(g_ts_s3);
         TSOnNewBar(g_ts_s4);
      }
      TSReconcile(g_ts_s1);
      TSReconcile(g_ts_s2);
      TSReconcile(g_ts_s3);
      TSReconcile(g_ts_s4);
   }
}
//+------------------------------------------------------------------+
