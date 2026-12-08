//+------------------------------------------------------------------+
//| Risk.mqh — shared risk engine: account gate, DD states, approval  |
//| SPEC: docs/mste/RISK-MODEL.md                                      |
//+------------------------------------------------------------------+
#define RS_RUN    0
#define RS_DAILY  1
#define RS_HALT   2
#define RS_EMERG  3

int    g_riskState = RS_RUN;
bool   g_allowNew  = true;
string g_riskWhy   = "";
double g_dayPct = 0, g_ddPct = 0, g_dayStartEq = 0, g_peakEq = 0;
datetime g_lastEnforce = 0;
datetime g_newsFrom[], g_newsTo[];
string   g_newsLbl[];

string RiskStateStr(int s)
{
   switch(s) { case RS_RUN: return "RUNNING"; case RS_DAILY: return "DAILY_LOSS_BLOCK";
               case RS_HALT: return "HALTED_TOTAL_DD"; case RS_EMERG: return "EMERGENCY_HALT"; }
   return "?";
}

string AccountModeStr()
{
   if(g_tester) return "TESTER";
   long m = AccountInfoInteger(ACCOUNT_TRADE_MODE);
   return m == ACCOUNT_TRADE_MODE_DEMO ? "DEMO" : (m == ACCOUNT_TRADE_MODE_CONTEST ? "CONTEST" : "REAL");
}
bool IsRealAccount() { return !g_tester && AccountInfoInteger(ACCOUNT_TRADE_MODE) == ACCOUNT_TRADE_MODE_REAL; }

// RISK-MODEL §1 — the live gate. v1 ships closed.
bool AccountGateOK(string &why)
{
   if(g_tester) return true;
   if(!IsRealAccount()) return true;
   if(InpAllowLive && InpLiveConfirm == "LIVE-" + (string)g_login) { why = "LIVE_GATE_OPENED_BY_USER"; return true; }
   why = "REAL account and live gate closed (InpAllowLive=false or confirm code mismatch)";
   return false;
}

void Risk_LoadNews()
{
   ArrayResize(g_newsFrom, 0); ArrayResize(g_newsTo, 0); ArrayResize(g_newsLbl, 0);
   if(StringLen(InpNewsFile) == 0) return;
   int h = FileOpen(InpNewsFile, FILE_READ | FILE_TXT | FILE_ANSI | FILE_COMMON | FILE_SHARE_READ);
   if(h == INVALID_HANDLE) { Log(0, "ERROR", 0, 0, 0, 0, 0, 0, 0, "NEWS_FILE_MISSING", InpNewsFile); return; }
   while(!FileIsEnding(h))
   {
      string line = FileReadString(h);
      string f[];
      if(StringSplit(line, ',', f) < 3) continue;
      datetime t = StringToTime(f[0]);
      if(t <= 0) continue;
      int n = ArraySize(g_newsFrom);
      ArrayResize(g_newsFrom, n + 1); ArrayResize(g_newsTo, n + 1); ArrayResize(g_newsLbl, n + 1);
      g_newsFrom[n] = t - (int)StringToInteger(f[1]) * 60;
      g_newsTo[n]   = t + (int)StringToInteger(f[2]) * 60;
      g_newsLbl[n]  = ArraySize(f) > 3 ? f[3] : "news";
   }
   FileClose(h);
   Log(0, "INFO", 0, 0, 0, 0, 0, 0, 0, "NEWS_LOADED", (string)ArraySize(g_newsFrom) + " windows");
}

bool NewsBlocked(datetime now, string &lbl)
{
   for(int i = 0; i < ArraySize(g_newsFrom); i++)
      if(now >= g_newsFrom[i] && now <= g_newsTo[i]) { lbl = g_newsLbl[i]; return true; }
   return false;
}

void Risk_Init()
{
   double eq = AccountInfoDouble(ACCOUNT_EQUITY);
   if((int)GVGet("peak_token", -999999) != InpPeakResetToken)
   {  // manual reset of the peak / halt latch (RISK-MODEL §4)
      GVSet("peak_token", InpPeakResetToken);
      GVSet("peak_eq", eq);
      GVSet("halt", 0);
      GVFlush(true);
      Log(0, "INFO", 0, 0, 0, 0, 0, 0, 0, "PEAK_RESET", "token=" + (string)InpPeakResetToken + "|eq=" + DoubleToString(eq, 2));
   }
   Risk_LoadNews();
}

void Risk_Enforce(int state)
{
   bool closeAll = (state == RS_HALT && InpDDClosesAll) || (state == RS_DAILY && InpDailyClosesAll) ||
                   (state == RS_EMERG && InpHaltClosesAll);
   int d = Exec_DeleteAll(0, "", RiskStateStr(state));
   int c = closeAll ? Exec_CloseAll(0, "", RiskStateStr(state)) : 0;
   if(d + c > 0) Log(0, "HALT", 0, 0, 0, 0, 0, 0, 0, RiskStateStr(state),
                     "deleted=" + (string)d + "|closed=" + (string)c);
}

// called first on every tick
datetime g_lastRiskSec = 0;

void Risk_OnTick()
{
   datetime now = TimeCurrent();
   if(now == g_lastRiskSec) return;   // equity/limit evaluation at most once per server second
   g_lastRiskSec = now;
   double eq = AccountInfoDouble(ACCOUNT_EQUITY);
   int day = DayKey(now);
   if((int)GVGet("day", 0) != day)
   {
      GVSet("day", day);
      GVSet("day_start_eq", eq);
      GVSet("daily_block", 0);
   }
   g_dayStartEq = GVGet("day_start_eq", eq);
   g_peakEq = GVGet("peak_eq", eq);
   if(eq > g_peakEq) { g_peakEq = eq; GVSet("peak_eq", eq); }
   g_dayPct = g_dayStartEq > 0 ? (eq - g_dayStartEq) / g_dayStartEq * 100.0 : 0;
   g_ddPct  = g_peakEq > 0 ? (eq - g_peakEq) / g_peakEq * 100.0 : 0;

   if(g_ddPct <= -InpTotalDDPct && GVGet("halt", 0) < 0.5) GVSet("halt", 1);
   if(g_dayPct <= -InpDailyLossPct && GVGet("daily_block", 0) < 0.5) GVSet("daily_block", 1);

   int st = RS_RUN;
   if(InpEmergencyHalt)                 st = RS_EMERG;
   else if(GVGet("halt", 0) > 0.5)       st = RS_HALT;
   else if(GVGet("daily_block", 0) > 0.5) st = RS_DAILY;

   if(st != g_riskState)
   {
      Log(0, "HALT", 0, 0, 0, 0, 0, 0, 0, "STATE_" + RiskStateStr(st),
          StringFormat("from=%s|eq=%.2f|day_pct=%.3f|dd_pct=%.3f", RiskStateStr(g_riskState), eq, g_dayPct, g_ddPct));
      g_riskState = st;
      GVFlush(true);
      if(st != RS_RUN) { Risk_Enforce(st); g_lastEnforce = now; }
   }
   else if(st != RS_RUN && now - g_lastEnforce >= 60)
   {  // keep enforcing (e.g. a close that failed on a requote) at most once a minute
      Risk_Enforce(st); g_lastEnforce = now;
   }
   GVFlush(false);
   g_allowNew = (st == RS_RUN);
   g_riskWhy  = st == RS_RUN ? "" : RiskStateStr(st);
}

// global entry windows (STRATEGY-SPEC §0); module-specific windows are checked by the module
bool GlobalEntryWindowOK(string &why)
{
   datetime now = TimeCurrent();
   int hm = Hhmm(now), dw = Dow(now);
   if(dw == 0 || dw == 6)            { why = "WEEKEND"; return false; }
   if(hm >= 2330 || hm < 130)        { why = "ROLLOVER_WINDOW"; return false; }
   if(dw == 5 && hm >= 2000)         { why = "FRIDAY_LATE"; return false; }
   if(!g_tester)
   {
      MqlTick t; SymbolInfoTick(g_sym, t);
      if(TimeCurrent() - t.time > 60) { why = "STALE_TICK"; return false; }
      if(!TerminalInfoInteger(TERMINAL_TRADE_ALLOWED) || !MQLInfoInteger(MQL_TRADE_ALLOWED)) { why = "ALGO_DISABLED"; return false; }
   }
   // quoted trade session for today
   datetime from, to; bool inSess = false;
   uint sod = (uint)(now % 86400);
   for(uint i = 0; i < 10; i++)
   {
      if(!SymbolInfoSessionTrade(g_sym, (ENUM_DAY_OF_WEEK)dw, i, from, to)) break;
      uint f = (uint)(from % 86400), e = (uint)(to % 86400);
      if(to - from >= 86400) { inSess = true; break; }
      if(f < e ? (sod >= f && sod < e) : (sod >= f || sod < e)) { inSess = true; break; }
   }
   if(!inSess)                       { why = "SESSION_CLOSED"; return false; }
   string lbl;
   if(NewsBlocked(now, lbl))         { why = "NEWS_" + lbl; return false; }
   return true;
}

// RISK-MODEL §2–§3. Returns approved lots and the money at risk, or false + reason.
bool Risk_Approve(Proposal &p, double &lots, double &risk, string &why)
{
   lots = 0; risk = 0;
   if(!g_allowNew)                   { why = "RISK_STATE_" + g_riskWhy; return false; }
   string ww;
   if(!GlobalEntryWindowOK(ww))      { why = ww; return false; }
   if(p.sl <= 0)                     { why = "NO_STOP"; return false; }   // every order carries a stop
   if(CountPositions(0, "", 0) >= InpMaxPosAccount) { why = "MAX_POS_ACCOUNT"; return false; }
   if(CountPositions(0, g_sym, 0) >= InpMaxPosSymbol) { why = "MAX_POS_SYMBOL"; return false; }
   // opposite position on this symbol always conflicts; an opposite pending order conflicts only
   // with a market entry (A's own OCO stop pair is allowed to straddle the range)
   if(CountPositions(0, g_sym, -p.side) > 0 || (p.otype == 0 && CountOrders(0, g_sym, -p.side) > 0))
                                     { why = "DIRECTION_CONFLICT"; return false; }
   if(g_netting && (CountPositions(0, g_sym, 0) > 0 || CountForeignPositions(g_sym) > 0))
                                     { why = "NETTING_SINGLE_OWNER"; return false; }
   int spCap = (p.module == MOD_C) ? InpC_MaxSpreadPts : InpAB_MaxSpreadPts;
   if(SpreadPts() > spCap)           { why = "SPREAD_" + (string)SpreadPts(); return false; }
   if(!StopsOK(p.side, p.otype, p.price, p.sl, p.tp, ww)) { why = ww; return false; }

   // sizing from real contract specification and stop distance
   double eq = AccountInfoDouble(ACCOUNT_EQUITY);
   double lpl = 0;
   if(!LossPerLot(p.side, p.price, p.sl, lpl, ww)) { why = ww; return false; }
   double raw = eq * InpRiskPct / 100.0 / lpl;
   lots = NormLotsDown(g_sym, MathMin(raw, MathMin(InpMaxLotsPerTrade, SymbolInfoDouble(g_sym, SYMBOL_VOLUME_MAX))));
   if(lots < SymbolInfoDouble(g_sym, SYMBOL_VOLUME_MIN) - 1e-9)
   { why = StringFormat("LOT_BELOW_MIN raw=%.4f", raw); lots = 0; return false; }
   risk = lpl * lots;

   // aggregate open risk across every MSTE position and pending order, all symbols
   double agg = 0;
   for(int i = PositionsTotal() - 1; i >= 0; i--)
   {
      ulong tk = PositionGetTicket(i);
      if(tk == 0 || MagicMod(PositionGetInteger(POSITION_MAGIC)) == 0) continue;
      int s = PositionGetInteger(POSITION_TYPE) == POSITION_TYPE_BUY ? 1 : -1;
      agg += ExposureRisk(PositionGetString(POSITION_SYMBOL), s, PositionGetDouble(POSITION_VOLUME),
                          PositionGetDouble(POSITION_PRICE_OPEN), PositionGetDouble(POSITION_SL));
   }
   for(int i = OrdersTotal() - 1; i >= 0; i--)
   {
      ulong tk = OrderGetTicket(i);
      if(tk == 0 || MagicMod(OrderGetInteger(ORDER_MAGIC)) == 0) continue;
      long t = OrderGetInteger(ORDER_TYPE);
      int s = (t == ORDER_TYPE_BUY_STOP || t == ORDER_TYPE_BUY_LIMIT) ? 1 : -1;
      agg += ExposureRisk(OrderGetString(ORDER_SYMBOL), s, OrderGetDouble(ORDER_VOLUME_CURRENT),
                          OrderGetDouble(ORDER_PRICE_OPEN), OrderGetDouble(ORDER_SL));
   }
   if(agg + risk > eq * InpMaxOpenRiskPct / 100.0 + 1e-6)
   { why = StringFormat("AGG_RISK %.2f+%.2f>%.2f", agg, risk, eq * InpMaxOpenRiskPct / 100.0); return false; }

   // margin safety
   double mg = 0;
   ENUM_ORDER_TYPE ot = p.side > 0 ? ORDER_TYPE_BUY : ORDER_TYPE_SELL;
   if(!OrderCalcMargin(ot, g_sym, lots, p.price, mg)) { why = "CALC_MARGIN_FAIL"; return false; }
   double used = AccountInfoDouble(ACCOUNT_MARGIN);
   if(mg > AccountInfoDouble(ACCOUNT_MARGIN_FREE)) { why = "NO_FREE_MARGIN"; return false; }
   if(used + mg > 0 && eq / (used + mg) * 100.0 < InpMinMarginLevel)
   { why = StringFormat("MARGIN_LEVEL %.0f", eq / (used + mg) * 100.0); return false; }
   return true;
}
