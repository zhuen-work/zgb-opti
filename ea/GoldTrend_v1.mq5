//+------------------------------------------------------------------+
//| GoldTrend_v1.mq5                                                  |
//| Daily trend-following ENSEMBLE on XAUUSD — the durable edge.       |
//|                                                                   |
//|   Up to 6 independent "trend streams", each one of three signal    |
//|   types evaluated on the DAILY (D1) signal TF:                     |
//|     0 = TSMOM     : sign( Close[1] - Close[1+N] )                  |
//|     1 = MA-cross  : sign( SMA(fast) - SMA(slow) ) on closes        |
//|     2 = Donchian  : +1 above prior-N-bar high, -1 below prior-N    |
//|                     bar low, else hold (channel breakout)          |
//|   Each stream holds one long/short position, ATR(_ATRPeriod)-based |
//|   protective stop, NO take-profit (rides until the signal flips or |
//|   the stop). Position sizing = risk% of balance / ATR-stop dist.   |
//|                                                                   |
//| WHY THIS (vs the dead ORB line): trend-following on gold DAILY is a |
//|   structural, multi-era edge — validated 2009-2026 across bull,    |
//|   bear AND range regimes, in-sample AND out-of-sample, and across  |
//|   MULTIPLE independent signal specifications (the signature of a    |
//|   real edge, not a curve fit). Fill-robust: multi-day holds, bar-  |
//|   close entries -> slippage is a tiny fraction of the move (no      |
//|   intraday fill artifact). See project_orb_fill_model_artifact for  |
//|   why the intraday ORB line failed and this does not.              |
//|                                                                   |
//| Python source-of-truth: src/zgb_sim/trend.py (simulate_trend +     |
//|   sig_tsmom / sig_macross / sig_donchian). Keep in lock-step.      |
//|                                                                   |
//| Engine reused from the ORB_TS TS leg (reconcile/ATR/flip), retarget|
//|   to D1 + generalized to 3 signal types. No caps/hedges (the ATR    |
//|   stop + sizing IS the risk control for a positional strategy).    |
//+------------------------------------------------------------------+
#property copyright "ZGB Trading"
#property version   "1.00"
#property strict

#include <Trade/Trade.mqh>
CTrade g_trade;

//====================================================================
// Account / sizing
//====================================================================
input double  _CapitalProtectionAmount = 0.0;    // Stop ALL trading below this equity (0=off)
input int     _LotMode                 = 1;      // 1=risk% (only mode used)
input double  LotStep                  = 0.01;
input int     _MaxSpreadPts            = 100;    // skip new entry if spread > this (0=off; daily=lax)

//====================================================================
// Trend engine globals
//====================================================================
input ENUM_TIMEFRAMES _Trend_SignalTF = PERIOD_W1;   // signal TF — WEEKLY (robust + stable;
                                                     // daily whipsaws in chop, weekly does not)
input int             _ATRPeriod      = 14;          // ATR period for the protective stop

//====================================================================
// Trend streams (up to 6). SigType: 0=TSMOM, 1=MAcross, 2=Donchian.
//   TSMOM   -> P1 = lookback N            (P2 unused)
//   MAcross -> P1 = fast SMA, P2 = slow SMA
//   Donchian-> P1 = channel N             (P2 unused)
//====================================================================
// DEFAULT = the validated PRODUCTION config: WEEKLY 12-bar time-series momentum,
// single stream, ATR(14)x4 stop. Most robust config tested (13/18 yrs +, maxDD
// 6.6% python) and STABLE through 2026 (realistic tester 2018-2026 PF 1.95 /
// DD 8.1% / 2026 YTD +$797). Weekly trades rarely (~5/yr) so execution slippage
// barely bites — python and realistic nearly agree. Extra streams S2-S6 are off
// by default (adding correlated momentum lookbacks RAISES drawdown, doesn't help).
input bool    _S1_Enabled  = true;
input int     _S1_Magic    = 32001;
input string  _S1_Comment  = "W_TSMOM12";
input int     _S1_SigType  = 0;      // TSMOM (weekly 12-bar momentum)
input int     _S1_P1       = 12;
input int     _S1_P2       = 0;
input double  _S1_SLATR    = 4.0;
input double  _S1_Risk     = 2.00;

input bool    _S2_Enabled  = false;
input int     _S2_Magic    = 32002;
input string  _S2_Comment  = "W_TS20";
input int     _S2_SigType  = 0;
input int     _S2_P1       = 20;
input int     _S2_P2       = 0;
input double  _S2_SLATR    = 4.0;
input double  _S2_Risk     = 1.00;

input bool    _S3_Enabled  = false;
input int     _S3_Magic    = 32003;
input string  _S3_Comment  = "W_MA520";
input int     _S3_SigType  = 1;      // MA-cross (optional weekly diversifier)
input int     _S3_P1       = 5;
input int     _S3_P2       = 20;
input double  _S3_SLATR    = 4.0;
input double  _S3_Risk     = 1.00;

input bool    _S4_Enabled  = false;
input int     _S4_Magic    = 31004;
input string  _S4_Comment  = "TR_TSMOM80";
input int     _S4_SigType  = 0;      // TSMOM (slow)
input int     _S4_P1       = 80;
input int     _S4_P2       = 0;
input double  _S4_SLATR    = 6.0;
input double  _S4_Risk     = 0.75;

input bool    _S5_Enabled  = false;
input int     _S5_Magic    = 31005;
input string  _S5_Comment  = "TR_S5";
input int     _S5_SigType  = 1;
input int     _S5_P1       = 20;
input int     _S5_P2       = 100;
input double  _S5_SLATR    = 5.0;
input double  _S5_Risk     = 0.75;

input bool    _S6_Enabled  = false;
input int     _S6_Magic    = 31006;
input string  _S6_Comment  = "TR_S6";
input int     _S6_SigType  = 2;
input int     _S6_P1       = 55;
input int     _S6_P2       = 0;
input double  _S6_SLATR    = 5.0;
input double  _S6_Risk     = 0.75;

//====================================================================
// State
//====================================================================
datetime g_lastBar = 0;

struct TrendCfg
{
   bool   enabled;
   int    magic;
   string comment;
   int    sig_type;
   int    p1, p2;
   double sl_atr;
   double risk;
   // runtime
   int    target_dir;
   double sl_dist;
   bool   armed;
};
TrendCfg g_s1, g_s2, g_s3, g_s4, g_s5, g_s6;

//====================================================================
// Helpers
//====================================================================
double NormPrice(double price)
{
   double ts = SymbolInfoDouble(_Symbol, SYMBOL_TRADE_TICK_SIZE);
   if(ts <= 0) return NormalizeDouble(price, _Digits);
   return NormalizeDouble(MathRound(price / ts) * ts, _Digits);
}

bool IsNewBar(ENUM_TIMEFRAMES tf, datetime &lastTime)
{
   datetime t = iTime(_Symbol, tf, 0);
   if(t != lastTime) { lastTime = t; return true; }
   return false;
}

bool SpreadOK()
{
   if(_MaxSpreadPts <= 0) return true;
   return ((long)SymbolInfoInteger(_Symbol, SYMBOL_SPREAD) <= _MaxSpreadPts);
}

// risk%-of-balance sizing from a stop distance in POINTS.
double CalcLots(double slPoints, double riskPct)
{
   double riskMoney = AccountInfoDouble(ACCOUNT_BALANCE) * riskPct / 100.0;
   double tickVal   = SymbolInfoDouble(_Symbol, SYMBOL_TRADE_TICK_VALUE);
   double tickSize  = SymbolInfoDouble(_Symbol, SYMBOL_TRADE_TICK_SIZE);
   if(tickVal <= 0 || tickSize <= 0 || slPoints <= 0) return 0;
   double slMoney = (slPoints * _Point / tickSize) * tickVal;
   if(slMoney <= 0) return 0;
   double lots = riskMoney / slMoney;
   double minL = SymbolInfoDouble(_Symbol, SYMBOL_VOLUME_MIN);
   double maxL = SymbolInfoDouble(_Symbol, SYMBOL_VOLUME_MAX);
   double step = SymbolInfoDouble(_Symbol, SYMBOL_VOLUME_STEP);
   if(step <= 0) step = 0.01;
   lots = MathMax(minL, MathMin(maxL, lots));
   return MathRound(lots / step) * step;
}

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

// ATR = simple moving average of True Range over the last `period` CLOSED bars
// (shifts 1..period) — matches src/zgb_sim/trend.py::atr exactly (not iATR/SMMA).
double ComputeATR_SMA(ENUM_TIMEFRAMES tf, int period)
{
   if(period < 1) return 0.0;
   double sum = 0.0;
   for(int k = 1; k <= period; k++)
   {
      double hi = iHigh(_Symbol, tf, k);
      double lo = iLow(_Symbol, tf, k);
      double cp = iClose(_Symbol, tf, k + 1);
      sum += MathMax(hi - lo, MathMax(MathAbs(hi - cp), MathAbs(lo - cp)));
   }
   return sum / period;
}

//====================================================================
// Signal: returns desired held direction (+1/-1) or 0 = hold current.
// Evaluated on the just-closed bar (shift 1) of _Trend_SignalTF.
//====================================================================
int TrendSignal(const TrendCfg &cfg)
{
   if(cfg.sig_type == 0)            // TSMOM: sign(Close[1] - Close[1+N])
   {
      double c1 = iClose(_Symbol, _Trend_SignalTF, 1);
      double cN = iClose(_Symbol, _Trend_SignalTF, 1 + cfg.p1);
      if(c1 <= 0 || cN <= 0) return 0;
      return (c1 > cN) ? +1 : ((c1 < cN) ? -1 : 0);
   }
   else if(cfg.sig_type == 1)       // MA-cross: sign(SMA_fast - SMA_slow) of closes (shift 1..)
   {
      int fast = cfg.p1, slow = cfg.p2;
      if(fast < 1 || slow <= fast) return 0;
      double sf = 0.0, ss = 0.0;
      for(int k = 1; k <= slow; k++)
      {
         double cl = iClose(_Symbol, _Trend_SignalTF, k);
         if(k <= fast) sf += cl;
         ss += cl;
      }
      sf /= fast; ss /= slow;
      return (sf > ss) ? +1 : ((sf < ss) ? -1 : 0);
   }
   else                             // Donchian: breakout of prior-N-bar channel
   {
      int N = cfg.p1;
      if(N < 1) return 0;
      double hh = -1e18, ll = 1e18;
      for(int k = 2; k <= N + 1; k++)     // prior N bars (exclude the just-closed bar 1)
      {
         double hi = iHigh(_Symbol, _Trend_SignalTF, k);
         double lo = iLow(_Symbol, _Trend_SignalTF, k);
         if(hi > hh) hh = hi;
         if(lo < ll) ll = lo;
      }
      double c1 = iClose(_Symbol, _Trend_SignalTF, 1);
      if(c1 >= hh) return +1;
      if(c1 <= ll) return -1;
      return 0;                          // inside channel -> hold
   }
}

// Decide the desired direction at the bar close and arm a flip if it differs
// from the current position. armed is set ONLY here (bar close) so a stop-out
// mid-bar does NOT re-enter intrabar — matches simulate_trend().
void OnNewBar(TrendCfg &cfg)
{
   if(!cfg.enabled) return;
   int tgt = TrendSignal(cfg);
   int curdir = PositionDirByMagic(cfg.magic);
   if(tgt == 0 || tgt == curdir) { cfg.armed = false; return; }
   double atr = ComputeATR_SMA(_Trend_SignalTF, _ATRPeriod);
   if(atr <= 0) { cfg.armed = false; return; }
   cfg.target_dir = tgt;
   cfg.sl_dist    = cfg.sl_atr * atr;
   cfg.armed      = true;
}

// Execute an armed flip; retries each tick until filled (self-heals weekend /
// market-closed rejects). Open positions ride their ATR stop.
void Reconcile(TrendCfg &cfg)
{
   if(!cfg.enabled || !cfg.armed) return;
   if(!SpreadOK()) return;
   int curdir = PositionDirByMagic(cfg.magic);
   if(curdir == cfg.target_dir) { cfg.armed = false; return; }
   if(curdir != 0)
   {
      ClosePositionsByMagic(cfg.magic);
      if(PositionDirByMagic(cfg.magic) != 0) return;     // close failed -> retry next tick
   }
   double lots = CalcLots(cfg.sl_dist / _Point, cfg.risk);
   if(lots <= 0) { cfg.armed = false; return; }
   g_trade.SetExpertMagicNumber(cfg.magic);
   bool ok;
   if(cfg.target_dir == +1)
   {
      double ask = SymbolInfoDouble(_Symbol, SYMBOL_ASK);
      ok = g_trade.Buy(lots, _Symbol, 0.0, NormPrice(ask - cfg.sl_dist), 0.0, cfg.comment);
   }
   else
   {
      double bid = SymbolInfoDouble(_Symbol, SYMBOL_BID);
      ok = g_trade.Sell(lots, _Symbol, 0.0, NormPrice(bid + cfg.sl_dist), 0.0, cfg.comment);
   }
   if(ok)
   {
      cfg.armed = false;
      PrintFormat("[%s] flip -> %s %.2f lots SLd=%.2f", cfg.comment,
                  (cfg.target_dir == +1 ? "BUY" : "SELL"), lots, cfg.sl_dist);
   }
}

//====================================================================
int OnInit()
{
   g_trade.SetExpertMagicNumber(_S1_Magic);
   g_trade.SetDeviationInPoints(100);

   #define BUILD(S, N) \
      g_s##N.enabled=_S##N##_Enabled; g_s##N.magic=_S##N##_Magic; g_s##N.comment=_S##N##_Comment; \
      g_s##N.sig_type=_S##N##_SigType; g_s##N.p1=_S##N##_P1; g_s##N.p2=_S##N##_P2; \
      g_s##N.sl_atr=_S##N##_SLATR; g_s##N.risk=_S##N##_Risk; \
      g_s##N.target_dir=0; g_s##N.sl_dist=0.0; g_s##N.armed=false
   BUILD(g_s1,1); BUILD(g_s2,2); BUILD(g_s3,3); BUILD(g_s4,4); BUILD(g_s5,5); BUILD(g_s6,6);
   #undef BUILD

   g_lastBar = iTime(_Symbol, _Trend_SignalTF, 0);

   string sn[3] = {"TSMOM", "MAcross", "Donchian"};
   PrintFormat("[GoldTrend_v1] Init. SignalTF=%s ATR=%d  Streams:", EnumToString(_Trend_SignalTF), _ATRPeriod);
   PrintFormat("  S1 %s[%s p=%d/%d sl=%.1fxATR r=%.2f%% mag=%d en=%d]  "
               "S2 %s[%s p=%d/%d sl=%.1f r=%.2f mag=%d en=%d]  "
               "S3 %s[%s p=%d/%d sl=%.1f r=%.2f mag=%d en=%d]",
               _S1_Comment, sn[_S1_SigType], _S1_P1,_S1_P2,_S1_SLATR,_S1_Risk,_S1_Magic,_S1_Enabled,
               _S2_Comment, sn[_S2_SigType], _S2_P1,_S2_P2,_S2_SLATR,_S2_Risk,_S2_Magic,_S2_Enabled,
               _S3_Comment, sn[_S3_SigType], _S3_P1,_S3_P2,_S3_SLATR,_S3_Risk,_S3_Magic,_S3_Enabled);
   PrintFormat("  S4 %s[%s p=%d/%d sl=%.1f r=%.2f en=%d]  S5 %s[%s en=%d]  S6 %s[%s en=%d]",
               _S4_Comment, sn[_S4_SigType],_S4_P1,_S4_P2,_S4_SLATR,_S4_Risk,_S4_Enabled,
               _S5_Comment, sn[_S5_SigType],_S5_Enabled, _S6_Comment, sn[_S6_SigType],_S6_Enabled);
   return INIT_SUCCEEDED;
}

void OnDeinit(const int reason) {}

void OnTick()
{
   if(_CapitalProtectionAmount > 0 &&
      AccountInfoDouble(ACCOUNT_EQUITY) < _CapitalProtectionAmount)
      return;

   if(IsNewBar(_Trend_SignalTF, g_lastBar))
   {
      OnNewBar(g_s1); OnNewBar(g_s2); OnNewBar(g_s3);
      OnNewBar(g_s4); OnNewBar(g_s5); OnNewBar(g_s6);
   }
   Reconcile(g_s1); Reconcile(g_s2); Reconcile(g_s3);
   Reconcile(g_s4); Reconcile(g_s5); Reconcile(g_s6);
}
//+------------------------------------------------------------------+
