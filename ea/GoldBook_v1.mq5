//+------------------------------------------------------------------+
//| GoldBook_v1.mq5                                                   |
//| The WFO-PREDICTABLE gold book: multi-timeframe TSMOM, one chart.  |
//|                                                                   |
//|   Up to 6 independent TSMOM streams, EACH ON ITS OWN TIMEFRAME    |
//|   (W1 / H4 / D1 per stream — the capability GoldTrend_v1 lacked,  |
//|   which forced two chart instances and kept the book undeployed). |
//|   Signal: sign( Close[1] - Close[1+N] ) on the stream's TF.       |
//|   One long/short position per stream, ATR(stream TF)-based stop,  |
//|   NO take-profit — rides until the signal flips or the stop.      |
//|                                                                   |
//| WHY THIS DESIGN IS "EASIER / MORE PREDICTABLE WITH WFO"           |
//|  (built from the 2026-07-19 WFO gap audit, audit_wfo_gap.py):     |
//|   1. SLOW signals (multi-day/week holds): the H4/W1 TSMOM family  |
//|      is the only one here whose WFO held OOS — 5/5 walk-forward   |
//|      windows positive (output/wfo_tsmom_h4), python ~= realistic  |
//|      tester (fill-insensitive), slow legs profitable through the  |
//|      2022-23 range years. M15 books' weekly WFO ranks mean-revert |
//|      (actual rotation sequence -4.5% vs hold +17..30%).           |
//|   2. FEW parameters on PLATEAUS: N and SLATR only; picks N10/N27/ |
//|      N30 sit on broad plateaus, so re-optimization rarely moves   |
//|      them -> WFO becomes VERIFICATION (quarterly), not churn.     |
//|   3. NO selection step in operation: all legs run equal-config     |
//|      always; nothing re-picked weekly, nothing to overfit weekly. |
//|   4. Risk-plan file layer (same contract as FB_v1 v1.30): daily   |
//|      money management from COMMON\Files\gb_risk_plan.csv without  |
//|      touching the setfile.                                        |
//|                                                                   |
//| Python source-of-truth: src/zgb_sim/trend.py::simulate_trend +    |
//|   sig_tsmom (cost-aware) — keep in lock-step.                     |
//| Default book = the validated combined-trend config (2026-07-07):  |
//|   S1 W1  TSMOM12/SL4.0/2.0%   (17yr-validated ballast)           |
//|   S2 H4  TSMOM10/SL4.0/0.5%   (fast, bull-regime-dependent)      |
//|   S3 H4  TSMOM10/SL3.5/0.5%   (fast)                             |
//|   S4 H4  TSMOM30/SL4.0/1.0%   (slow, durable 2022-26)            |
//|   S5 H4  TSMOM27/SL4.0/1.0%   (slow, durable)                    |
//|   Total 5.0% book heat. Magics 34001-34006.                       |
//+------------------------------------------------------------------+
#property copyright "ZGB Trading"
#property version   "1.00"
#property strict

#include <Trade/Trade.mqh>
CTrade g_trade;

//====================================================================
// Account / sizing
//====================================================================
input double  _CapitalProtectionAmount = 0.0;    // halt ALL trading below this equity (0=off)
input int     _LotMode                 = 1;      // 1=risk% (only mode)
input double  LotStep                  = 0.01;
input int     _MaxSpreadPts            = 150;    // skip new entry if spread > this (0=off)
input int     _ATRPeriod               = 14;     // ATR period (computed on each stream's TF)

//====================================================================
// Daily risk plan (same contract as FB_v1 v1.30):
// COMMON\Files\<_RiskPlanFile>:  mult=<x>  [expires=YYYY-MM-DD]
// risk_eff = _Sn_Risk x mult (clamped 0.._RiskPlanMax); mult=0 -> no NEW
// entries; missing/stale/unparsable -> 1.0 (neutral).
//====================================================================
input string  _RiskPlanFile = "gb_risk_plan.csv"; // "" disables
input double  _RiskPlanMax  = 4.0;

//====================================================================
// TSMOM streams — each with its OWN signal timeframe.
//====================================================================
input bool            _S1_Enabled = true;
input int             _S1_Magic   = 34001;
input string          _S1_Comment = "GB_W1_TS12";
input ENUM_TIMEFRAMES _S1_TF      = PERIOD_W1;
input int             _S1_N       = 12;
input double          _S1_SLATR   = 4.0;
input double          _S1_Risk    = 2.00;

input bool            _S2_Enabled = true;
input int             _S2_Magic   = 34002;
input string          _S2_Comment = "GB_H4_TS10a";
input ENUM_TIMEFRAMES _S2_TF      = PERIOD_H4;
input int             _S2_N       = 10;
input double          _S2_SLATR   = 4.0;
input double          _S2_Risk    = 0.50;

input bool            _S3_Enabled = true;
input int             _S3_Magic   = 34003;
input string          _S3_Comment = "GB_H4_TS10b";
input ENUM_TIMEFRAMES _S3_TF      = PERIOD_H4;
input int             _S3_N       = 10;
input double          _S3_SLATR   = 3.5;
input double          _S3_Risk    = 0.50;

input bool            _S4_Enabled = true;
input int             _S4_Magic   = 34004;
input string          _S4_Comment = "GB_H4_TS30";
input ENUM_TIMEFRAMES _S4_TF      = PERIOD_H4;
input int             _S4_N       = 30;
input double          _S4_SLATR   = 4.0;
input double          _S4_Risk    = 1.00;

input bool            _S5_Enabled = true;
input int             _S5_Magic   = 34005;
input string          _S5_Comment = "GB_H4_TS27";
input ENUM_TIMEFRAMES _S5_TF      = PERIOD_H4;
input int             _S5_N       = 27;
input double          _S5_SLATR   = 4.0;
input double          _S5_Risk    = 1.00;

input bool            _S6_Enabled = false;
input int             _S6_Magic   = 34006;
input string          _S6_Comment = "GB_S6";
input ENUM_TIMEFRAMES _S6_TF      = PERIOD_D1;
input int             _S6_N       = 60;
input double          _S6_SLATR   = 4.0;
input double          _S6_Risk    = 0.50;

//====================================================================
// State
//====================================================================
struct BookCfg
{
   bool            enabled;
   int             magic;
   string          comment;
   ENUM_TIMEFRAMES tf;
   int             n;
   double          sl_atr;
   double          risk;
   // runtime
   datetime        last_bar;
   int             target_dir;
   double          sl_dist;
   bool            armed;
};
BookCfg g_s1, g_s2, g_s3, g_s4, g_s5, g_s6;

double g_plan_mult   = 1.0;
bool   g_plan_warned = false;

//====================================================================
// Helpers (lock-step with GoldTrend_v1 / trend.py)
//====================================================================
double NormPrice(double price)
{
   double ts = SymbolInfoDouble(_Symbol, SYMBOL_TRADE_TICK_SIZE);
   if(ts <= 0) return NormalizeDouble(price, _Digits);
   return NormalizeDouble(MathRound(price / ts) * ts, _Digits);
}

bool SpreadOK()
{
   if(_MaxSpreadPts <= 0) return true;
   return ((long)SymbolInfoInteger(_Symbol, SYMBOL_SPREAD) <= _MaxSpreadPts);
}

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

void ReadRiskPlan()
{
   if(_RiskPlanFile == "") { g_plan_mult = 1.0; return; }
   double mult = 1.0; datetime expires = 0;
   int fh = FileOpen(_RiskPlanFile, FILE_READ | FILE_TXT | FILE_ANSI | FILE_COMMON);
   if(fh == INVALID_HANDLE) { g_plan_mult = 1.0; return; }
   while(!FileIsEnding(fh))
   {
      string ln = FileReadString(fh);
      string kv[];
      if(StringSplit(ln, '=', kv) != 2) continue;
      StringTrimLeft(kv[0]); StringTrimRight(kv[0]);
      StringTrimLeft(kv[1]); StringTrimRight(kv[1]);
      if(kv[0] == "mult")    mult = StringToDouble(kv[1]);
      if(kv[0] == "expires")
      {
         string d = kv[1]; StringReplace(d, "-", ".");
         expires = StringToTime(d);
      }
   }
   FileClose(fh);
   if(expires > 0 && TimeCurrent() >= expires + 86400)
   {
      if(!g_plan_warned)
         PrintFormat("[GoldBook_v1] risk plan EXPIRED (%s) -> mult=1.0", TimeToString(expires, TIME_DATE));
      g_plan_warned = true; g_plan_mult = 1.0; return;
   }
   double m = MathMax(0.0, MathMin(_RiskPlanMax, mult));
   if(m != g_plan_mult)
      PrintFormat("[GoldBook_v1] risk plan: mult=%.2f", m);
   g_plan_mult = m; g_plan_warned = false;
}

//====================================================================
// TSMOM on the stream's own TF: sign(Close[1] - Close[1+N]).
//====================================================================
int Signal(const BookCfg &cfg)
{
   double c1 = iClose(_Symbol, cfg.tf, 1);
   double cN = iClose(_Symbol, cfg.tf, 1 + cfg.n);
   if(c1 <= 0 || cN <= 0) return 0;
   return (c1 > cN) ? +1 : ((c1 < cN) ? -1 : 0);
}

// Arm a flip at the close of the STREAM'S OWN bar (per-stream new-bar clock).
void OnStreamBar(BookCfg &cfg)
{
   if(!cfg.enabled) return;
   datetime t = iTime(_Symbol, cfg.tf, 0);
   if(t == cfg.last_bar) return;
   cfg.last_bar = t;
   int tgt = Signal(cfg);
   int curdir = PositionDirByMagic(cfg.magic);
   if(tgt == 0 || tgt == curdir) { cfg.armed = false; return; }
   double atr = ComputeATR_SMA(cfg.tf, _ATRPeriod);
   if(atr <= 0) { cfg.armed = false; return; }
   cfg.target_dir = tgt;
   cfg.sl_dist    = cfg.sl_atr * atr;
   cfg.armed      = true;
}

void Reconcile(BookCfg &cfg)
{
   if(!cfg.enabled || !cfg.armed) return;
   if(!SpreadOK()) return;
   int curdir = PositionDirByMagic(cfg.magic);
   if(curdir == cfg.target_dir) { cfg.armed = false; return; }
   if(curdir != 0)
   {
      ClosePositionsByMagic(cfg.magic);
      if(PositionDirByMagic(cfg.magic) != 0) return;     // retry next tick
   }
   if(g_plan_mult <= 0.0) { cfg.armed = false; return; } // plan: no NEW entries
   double lots = CalcLots(cfg.sl_dist / _Point, cfg.risk * g_plan_mult);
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
      PrintFormat("[%s] flip -> %s %.2f lots SLd=%.2f (TF=%s N=%d)", cfg.comment,
                  (cfg.target_dir == +1 ? "BUY" : "SELL"), lots, cfg.sl_dist,
                  EnumToString(cfg.tf), cfg.n);
   }
}

//====================================================================
int OnInit()
{
   g_trade.SetExpertMagicNumber(_S1_Magic);
   g_trade.SetDeviationInPoints(100);

   #define BUILD(N) \
      g_s##N.enabled=_S##N##_Enabled; g_s##N.magic=_S##N##_Magic; g_s##N.comment=_S##N##_Comment; \
      g_s##N.tf=_S##N##_TF; g_s##N.n=_S##N##_N; g_s##N.sl_atr=_S##N##_SLATR; g_s##N.risk=_S##N##_Risk; \
      g_s##N.last_bar=iTime(_Symbol, _S##N##_TF, 0); \
      g_s##N.target_dir=0; g_s##N.sl_dist=0.0; g_s##N.armed=false
   BUILD(1); BUILD(2); BUILD(3); BUILD(4); BUILD(5); BUILD(6);
   #undef BUILD

   ReadRiskPlan();
   PrintFormat("[GoldBook_v1] Init v1.00 (multi-TF TSMOM book; risk-plan %s mult=%.2f). ATR=%d  Streams (TF/N/SLATR/risk/mag/en):",
               (_RiskPlanFile == "" ? "OFF" : _RiskPlanFile), g_plan_mult, _ATRPeriod);
   PrintFormat("  S1 %s[%s N=%d sl=%.1f r=%.2f%% mag=%d en=%d]  S2 %s[%s N=%d sl=%.1f r=%.2f mag=%d en=%d]  S3 %s[%s N=%d sl=%.1f r=%.2f mag=%d en=%d]",
               _S1_Comment, EnumToString(_S1_TF), _S1_N, _S1_SLATR, _S1_Risk, _S1_Magic, _S1_Enabled,
               _S2_Comment, EnumToString(_S2_TF), _S2_N, _S2_SLATR, _S2_Risk, _S2_Magic, _S2_Enabled,
               _S3_Comment, EnumToString(_S3_TF), _S3_N, _S3_SLATR, _S3_Risk, _S3_Magic, _S3_Enabled);
   PrintFormat("  S4 %s[%s N=%d sl=%.1f r=%.2f mag=%d en=%d]  S5 %s[%s N=%d sl=%.1f r=%.2f mag=%d en=%d]  S6 %s[%s N=%d sl=%.1f r=%.2f mag=%d en=%d]",
               _S4_Comment, EnumToString(_S4_TF), _S4_N, _S4_SLATR, _S4_Risk, _S4_Magic, _S4_Enabled,
               _S5_Comment, EnumToString(_S5_TF), _S5_N, _S5_SLATR, _S5_Risk, _S5_Magic, _S5_Enabled,
               _S6_Comment, EnumToString(_S6_TF), _S6_N, _S6_SLATR, _S6_Risk, _S6_Magic, _S6_Enabled);
   return INIT_SUCCEEDED;
}

void OnDeinit(const int reason) {}

void OnTick()
{
   if(_CapitalProtectionAmount > 0 &&
      AccountInfoDouble(ACCOUNT_EQUITY) < _CapitalProtectionAmount)
      return;

   // per-stream bar clocks (H4 streams flip 6x/day, W1 once a week); the plan
   // file is re-read on the FASTEST stream's cadence via any new bar below.
   static datetime lastAny = 0;
   datetime tH4 = iTime(_Symbol, PERIOD_H4, 0);
   if(tH4 != lastAny) { lastAny = tH4; ReadRiskPlan(); }

   OnStreamBar(g_s1); OnStreamBar(g_s2); OnStreamBar(g_s3);
   OnStreamBar(g_s4); OnStreamBar(g_s5); OnStreamBar(g_s6);
   Reconcile(g_s1); Reconcile(g_s2); Reconcile(g_s3);
   Reconcile(g_s4); Reconcile(g_s5); Reconcile(g_s6);
}
//+------------------------------------------------------------------+
