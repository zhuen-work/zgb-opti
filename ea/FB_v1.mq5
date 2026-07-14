//+------------------------------------------------------------------+
//| FB_v1.mq5  —  Fractal Breakout (ORB-style RR + HTP bracket)       |
//|                                                                  |
//|   Trade the break of the most recent CONFIRMED N-bar swing high/  |
//|   low (resting-stop-realizable; no ORB fill artifact). Each NEW    |
//|   breakout opens a BRACKET:                                        |
//|     SL      = SLATR x ATR(_ATRPeriod)                              |
//|     full TP = RR x SL_dist                                         |
//|     HTP     = close _HTPfrac at HTPratio x full-TP (COMMON SL)     |
//|   Exit at TP / SL / opposite-breakout flip. One bracket per        |
//|   breakout event — re-enters only on a FRESH swing-break (sig      |
//|   transition), not while still inside the same breakout.           |
//|                                                                   |
//|   NO hedge, NO MA exit, NO caps. Entry at market on the breakout   |
//|   bar close — matches src/zgb_sim fb_sim_bracket EXACTLY.          |
//+------------------------------------------------------------------+
#property copyright "ZGB Trading"
#property version   "1.30"
#property strict

#include <Trade/Trade.mqh>
CTrade g_trade;

//====================================================================
// Account / sizing
//====================================================================
input double  _CapitalProtectionAmount = 0.0;    // halt ALL trading below this equity (0=off)
input int     _LotMode                 = 1;      // 1=risk% (only mode)
input double  LotStep                  = 0.01;
input int     _MaxSpreadPts            = 100;    // skip new entry if spread > this (0=off)

//====================================================================
// Daily risk plan (v1.30) — the advisor (scripts/fb_apex_advisor.py) writes
// COMMON\Files\<_RiskPlanFile> (FILE_COMMON — shared, tester-visible):
//   mult=<x>  [expires=YYYY-MM-DD]
// risk_eff = _Sn_Risk x mult (clamped 0.._RiskPlanMax). mult=0 -> NO new
// entries (exits/HTP unaffected). File missing/stale/unparsable -> mult=1.0
// = EXACTLY the v1.20 behavior. Re-read on every new signal bar.
//====================================================================
input string  _RiskPlanFile = "fb_risk_plan.csv"; // "" disables the plan layer
input double  _RiskPlanMax  = 4.0;                // hard clamp on the multiplier

double  g_plan_mult  = 1.0;
bool    g_plan_warned = false;

void ReadRiskPlan()
{
   if(_RiskPlanFile == "") { g_plan_mult = 1.0; return; }
   double mult = 1.0; datetime expires = 0;
   int fh = FileOpen(_RiskPlanFile, FILE_READ | FILE_TXT | FILE_ANSI | FILE_COMMON);
   if(fh == INVALID_HANDLE) { g_plan_mult = 1.0; return; }   // no plan = neutral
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
         expires = StringToTime(d);                          // 00:00 of that day
      }
   }
   FileClose(fh);
   if(expires > 0 && TimeCurrent() >= expires + 86400)       // stale -> neutral
   {
      if(!g_plan_warned)
         PrintFormat("[FB_v1] risk plan EXPIRED (%s) -> mult=1.0", TimeToString(expires, TIME_DATE));
      g_plan_warned = true; g_plan_mult = 1.0; return;
   }
   double m = MathMax(0.0, MathMin(_RiskPlanMax, mult));
   if(m != g_plan_mult)
      PrintFormat("[FB_v1] risk plan: mult=%.2f (risk_eff=%.2f%%/stream)", m, _S1_Risk * m);
   g_plan_mult = m; g_plan_warned = false;
}

//====================================================================
// Signal engine
//====================================================================
input ENUM_TIMEFRAMES _SignalTF  = PERIOD_M15;   // TF for swing detection
input int             _ATRPeriod = 14;           // ATR period for the protective stop
input int             _SwingScan = 500;          // max bars back to search for the latest swing
input double          _HTPfrac   = 0.5;          // HTP: fraction to close at the half target (0.5=half)

//====================================================================
// Fractal-breakout streams (up to 6). SigType is always fractal breakout.
//   SwingN    = swing strength (max over +/-N bars)
//   BufferPts = breakout buffer beyond the level (0 = exact swing level)
//   SLATR     = stop = SLATR x ATR ; RR = full TP in R ; HTPratio = half-TP as
//   a fraction of the full TP (0 = no partial). Risk = risk % per trade.
//====================================================================
input bool    _S1_Enabled  = true;
input int     _S1_Magic    = 41001;
input string  _S1_Comment  = "FB_S1";
input int     _S1_SwingN   = 10;
input int     _S1_BufferPts= 0;
input double  _S1_SLATR    = 5.0;
input double  _S1_SLpct    = 0.0;    // >0 = FIXED % of price stop (overrides SLATR) — stable
input double  _S1_RR       = 4.0;
input double  _S1_HTPratio = 0.4;
input double  _S1_Risk     = 1.50;

input bool    _S2_Enabled  = false;
input int     _S2_Magic    = 41002;
input string  _S2_Comment  = "FB_S2";
input int     _S2_SwingN   = 12;
input int     _S2_BufferPts= 0;
input double  _S2_SLATR    = 5.0;
input double  _S2_SLpct    = 0.0;
input double  _S2_RR       = 3.0;
input double  _S2_HTPratio = 0.5;
input double  _S2_Risk     = 1.50;

input bool    _S3_Enabled  = false;
input int     _S3_Magic    = 41003;
input string  _S3_Comment  = "FB_S3";
input int     _S3_SwingN   = 12;
input int     _S3_BufferPts= 0;
input double  _S3_SLATR    = 4.0;
input double  _S3_SLpct    = 0.0;
input double  _S3_RR       = 4.0;
input double  _S3_HTPratio = 0.5;
input double  _S3_Risk     = 1.50;

input bool    _S4_Enabled  = false;
input int     _S4_Magic    = 41004;
input string  _S4_Comment  = "FB_S4";
input int     _S4_SwingN   = 10;
input int     _S4_BufferPts= 0;
input double  _S4_SLATR    = 3.0;
input double  _S4_SLpct    = 0.0;
input double  _S4_RR       = 2.0;
input double  _S4_HTPratio = 0.4;
input double  _S4_Risk     = 1.50;

input bool    _S5_Enabled  = false;
input int     _S5_Magic    = 41005;
input string  _S5_Comment  = "FB_S5";
input int     _S5_SwingN   = 8;
input int     _S5_BufferPts= 0;
input double  _S5_SLATR    = 3.0;
input double  _S5_SLpct    = 0.0;
input double  _S5_RR       = 2.0;
input double  _S5_HTPratio = 0.4;
input double  _S5_Risk     = 1.50;

input bool    _S6_Enabled  = false;
input int     _S6_Magic    = 41006;
input string  _S6_Comment  = "FB_S6";
input int     _S6_SwingN   = 8;
input int     _S6_BufferPts= 0;
input double  _S6_SLATR    = 5.0;
input double  _S6_SLpct    = 0.0;
input double  _S6_RR       = 4.0;
input double  _S6_HTPratio = 0.4;
input double  _S6_Risk     = 1.50;

//====================================================================
// State
//====================================================================
datetime g_lastBar = 0;

struct StreamCfg
{
   bool   enabled;
   int    magic;
   string comment;
   int    swing_n;
   int    buffer_pts;
   double sl_atr;
   double sl_pct;
   double rr;
   double htp_ratio;
   double risk;
   // runtime
   int    target_dir;
   double sl_dist;
   bool   armed;
   int    cur_state;    // PERSISTENT breakout direction (matches sig_fb: holds between levels)
   int    prev_sig;     // previous bar's cur_state (transition = genuine flip only)
   double r_dist;       // stop distance at fill (half-TP measured from this)
   bool   htp_done;     // partial already taken on the live position
};
StreamCfg g_s1, g_s2, g_s3, g_s4, g_s5, g_s6;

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

//====================================================================
// Signal: breakout state +1/-1 (or 0 = inside the last swing band).
//====================================================================
int FractalBreakoutSignal(const StreamCfg &cfg)
{
   int N = cfg.swing_n;
   if(N < 1) return 0;
   double swingHigh = -1.0, swingLow = -1.0;
   for(int s = N + 1; s <= _SwingScan && swingHigh < 0; s++)
   {
      double hs = iHigh(_Symbol, _SignalTF, s);
      bool isHigh = true;
      for(int k = s - N; k <= s + N; k++)
      { if(k == s) continue; if(iHigh(_Symbol, _SignalTF, k) > hs) { isHigh = false; break; } }
      if(isHigh) swingHigh = hs;
   }
   for(int s = N + 1; s <= _SwingScan && swingLow < 0; s++)
   {
      double ls = iLow(_Symbol, _SignalTF, s);
      bool isLow = true;
      for(int k = s - N; k <= s + N; k++)
      { if(k == s) continue; if(iLow(_Symbol, _SignalTF, k) < ls) { isLow = false; break; } }
      if(isLow) swingLow = ls;
   }
   double c1  = iClose(_Symbol, _SignalTF, 1);
   double buf = cfg.buffer_pts * _Point;
   if(swingHigh > 0 && c1 > swingHigh + buf) return +1;
   if(swingLow  > 0 && c1 < swingLow  - buf) return -1;
   return 0;
}

// Arm a flip ONLY on a fresh breakout (sig changed from the previous bar) that
// differs from the current position — matches fb_sim_bracket's is_trans gate.
void OnNewBar(StreamCfg &cfg)
{
   if(!cfg.enabled) return;
   int raw = FractalBreakoutSignal(cfg);     // instantaneous: +1 above high, -1 below low, 0 between
   if(raw != 0) cfg.cur_state = raw;          // PERSIST direction; holds while price is between levels
   int cur = cfg.cur_state;                   // stateful breakout direction (matches sig_fb)
   bool transition = (cur != cfg.prev_sig && cur != 0);   // fire ONLY on a genuine flip
   cfg.prev_sig = cur;
   int curdir = PositionDirByMagic(cfg.magic);
   if(!transition || cur == curdir) { cfg.armed = false; return; }
   if(cfg.sl_pct > 0.0)
   {
      cfg.sl_dist = 0.0;     // FIXED-%: computed from the fill price in Reconcile
   }
   else
   {
      double atr = ComputeATR_SMA(_SignalTF, _ATRPeriod);
      if(atr <= 0) { cfg.armed = false; return; }
      cfg.sl_dist = cfg.sl_atr * atr;
   }
   cfg.target_dir = cur;
   cfg.armed      = true;
}

// Execute the armed flip: close any open, open a market bracket (SL + full TP).
void Reconcile(StreamCfg &cfg)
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
   if(g_plan_mult <= 0.0) { cfg.armed = false; return; } // plan says: no NEW entries
   // Entry price = market fill side; FIXED-% stop is sl_pct% of that price.
   double entry = (cfg.target_dir == +1) ? SymbolInfoDouble(_Symbol, SYMBOL_ASK)
                                          : SymbolInfoDouble(_Symbol, SYMBOL_BID);
   double sl_dist = (cfg.sl_pct > 0.0) ? (cfg.sl_pct / 100.0 * entry) : cfg.sl_dist;
   if(sl_dist <= 0.0) { cfg.armed = false; return; }
   double lots = CalcLots(sl_dist / _Point, cfg.risk * g_plan_mult);
   if(lots <= 0) { cfg.armed = false; return; }
   g_trade.SetExpertMagicNumber(cfg.magic);
   bool ok;
   if(cfg.target_dir == +1)
   {
      double sl = NormPrice(entry - sl_dist);
      double tp = (cfg.rr > 0) ? NormPrice(entry + cfg.rr * sl_dist) : 0.0;
      ok = g_trade.Buy(lots, _Symbol, 0.0, sl, tp, cfg.comment);
   }
   else
   {
      double sl = NormPrice(entry + sl_dist);
      double tp = (cfg.rr > 0) ? NormPrice(entry - cfg.rr * sl_dist) : 0.0;
      ok = g_trade.Sell(lots, _Symbol, 0.0, sl, tp, cfg.comment);
   }
   if(ok)
   {
      cfg.armed   = false;
      cfg.r_dist  = sl_dist;          // HTP half-target measured from this R
      cfg.htp_done= false;
      PrintFormat("[%s] FB bracket %s %.2f SLd=%.2f (%s) RR=%.1f", cfg.comment,
                  (cfg.target_dir == +1 ? "BUY" : "SELL"), lots, sl_dist,
                  (cfg.sl_pct > 0 ? "fix%" : "ATR"), cfg.rr);
   }
}

// Half-TP: close _HTPfrac at HTPratio x full-TP. COMMON SL (no breakeven) — the
// runner keeps its original SL + full TP (broker-managed). Matches fb_sim_bracket.
void CheckHalfTP(StreamCfg &cfg)
{
   if(!cfg.enabled || cfg.htp_ratio <= 0.0 || cfg.htp_done || cfg.r_dist <= 0.0 || cfg.rr <= 0.0) return;
   ulong tk = 0; double entry = 0.0, vol = 0.0; int dir = 0;
   for(int i = PositionsTotal() - 1; i >= 0; i--)
   {
      ulong t = PositionGetTicket(i);
      if(t == 0 || !PositionSelectByTicket(t)) continue;
      if(PositionGetString(POSITION_SYMBOL) != _Symbol) continue;
      if((int)PositionGetInteger(POSITION_MAGIC) != cfg.magic) continue;
      tk = t; entry = PositionGetDouble(POSITION_PRICE_OPEN); vol = PositionGetDouble(POSITION_VOLUME);
      dir = (PositionGetInteger(POSITION_TYPE) == POSITION_TYPE_BUY) ? +1 : -1;
      break;
   }
   if(tk == 0) return;
   double tp_half = entry + dir * cfg.htp_ratio * cfg.rr * cfg.r_dist;
   double price = (dir == +1) ? SymbolInfoDouble(_Symbol, SYMBOL_BID)
                              : SymbolInfoDouble(_Symbol, SYMBOL_ASK);
   if((dir == +1 && price < tp_half) || (dir == -1 && price > tp_half)) return;
   double step = SymbolInfoDouble(_Symbol, SYMBOL_VOLUME_STEP); if(step <= 0) step = 0.01;
   double minL = SymbolInfoDouble(_Symbol, SYMBOL_VOLUME_MIN);
   double closeVol = MathRound((vol * _HTPfrac) / step) * step;
   if(closeVol < minL || (vol - closeVol) < minL) { cfg.htp_done = true; return; }
   g_trade.SetExpertMagicNumber(cfg.magic);
   if(g_trade.PositionClosePartial(tk, closeVol))
   {
      cfg.htp_done = true;
      PrintFormat("[%s] HTP half %.2f @%.2f (runner keeps SL+TP)", cfg.comment, closeVol, tp_half);
   }
}

//====================================================================
int OnInit()
{
   g_trade.SetExpertMagicNumber(_S1_Magic);
   g_trade.SetDeviationInPoints(100);

   #define BUILD(S, N) \
      g_s##N.enabled=_S##N##_Enabled; g_s##N.magic=_S##N##_Magic; g_s##N.comment=_S##N##_Comment; \
      g_s##N.swing_n=_S##N##_SwingN; g_s##N.buffer_pts=_S##N##_BufferPts; g_s##N.sl_atr=_S##N##_SLATR; \
      g_s##N.sl_pct=_S##N##_SLpct; \
      g_s##N.rr=_S##N##_RR; g_s##N.htp_ratio=_S##N##_HTPratio; g_s##N.risk=_S##N##_Risk; \
      g_s##N.target_dir=0; g_s##N.sl_dist=0.0; g_s##N.armed=false; \
      g_s##N.cur_state=0; g_s##N.prev_sig=0; g_s##N.r_dist=0.0; g_s##N.htp_done=false
   BUILD(g_s1,1); BUILD(g_s2,2); BUILD(g_s3,3); BUILD(g_s4,4); BUILD(g_s5,5); BUILD(g_s6,6);
   #undef BUILD

   g_lastBar = iTime(_Symbol, _SignalTF, 0);

   ReadRiskPlan();
   PrintFormat("[FB_v1] Init v1.30 (risk-plan file: %s mult=%.2f max=%.1f; re-entry fix; SLpct). SignalTF=%s ATR=%d scan=%d HTPfrac=%.2f  Streams (N/SLATR/SLpct/RR/H/risk/mag/en):",
               (_RiskPlanFile == "" ? "OFF" : _RiskPlanFile), g_plan_mult, _RiskPlanMax,
               EnumToString(_SignalTF), _ATRPeriod, _SwingScan, _HTPfrac);
   PrintFormat("  S1 %s[N=%d slATR=%.1f slPCT=%.2f RR=%.1f H=%.2f r=%.2f%% mag=%d en=%d]  "
               "S2 %s[N=%d slATR=%.1f slPCT=%.2f RR=%.1f H=%.2f r=%.2f mag=%d en=%d]  "
               "S3 %s[N=%d slATR=%.1f slPCT=%.2f RR=%.1f H=%.2f r=%.2f mag=%d en=%d]",
               _S1_Comment,_S1_SwingN,_S1_SLATR,_S1_SLpct,_S1_RR,_S1_HTPratio,_S1_Risk,_S1_Magic,_S1_Enabled,
               _S2_Comment,_S2_SwingN,_S2_SLATR,_S2_SLpct,_S2_RR,_S2_HTPratio,_S2_Risk,_S2_Magic,_S2_Enabled,
               _S3_Comment,_S3_SwingN,_S3_SLATR,_S3_SLpct,_S3_RR,_S3_HTPratio,_S3_Risk,_S3_Magic,_S3_Enabled);
   PrintFormat("  S4 %s[N=%d slATR=%.1f slPCT=%.2f RR=%.1f H=%.2f r=%.2f en=%d]  S5 %s[N=%d slATR=%.1f slPCT=%.2f RR=%.1f H=%.2f r=%.2f en=%d]  "
               "S6 %s[N=%d slATR=%.1f slPCT=%.2f RR=%.1f H=%.2f r=%.2f en=%d]",
               _S4_Comment,_S4_SwingN,_S4_SLATR,_S4_SLpct,_S4_RR,_S4_HTPratio,_S4_Risk,_S4_Enabled,
               _S5_Comment,_S5_SwingN,_S5_SLATR,_S5_SLpct,_S5_RR,_S5_HTPratio,_S5_Risk,_S5_Enabled,
               _S6_Comment,_S6_SwingN,_S6_SLATR,_S6_SLpct,_S6_RR,_S6_HTPratio,_S6_Risk,_S6_Enabled);
   return INIT_SUCCEEDED;
}

void OnDeinit(const int reason) {}

void OnTick()
{
   if(_CapitalProtectionAmount > 0 &&
      AccountInfoDouble(ACCOUNT_EQUITY) < _CapitalProtectionAmount)
      return;

   if(IsNewBar(_SignalTF, g_lastBar))
   {
      ReadRiskPlan();
      OnNewBar(g_s1); OnNewBar(g_s2); OnNewBar(g_s3);
      OnNewBar(g_s4); OnNewBar(g_s5); OnNewBar(g_s6);
   }
   Reconcile(g_s1); Reconcile(g_s2); Reconcile(g_s3);
   Reconcile(g_s4); Reconcile(g_s5); Reconcile(g_s6);
   CheckHalfTP(g_s1); CheckHalfTP(g_s2); CheckHalfTP(g_s3);
   CheckHalfTP(g_s4); CheckHalfTP(g_s5); CheckHalfTP(g_s6);
}
//+------------------------------------------------------------------+
