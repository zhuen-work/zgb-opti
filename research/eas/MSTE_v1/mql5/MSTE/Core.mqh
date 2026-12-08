//+------------------------------------------------------------------+
//| Core.mqh — shared types, clock, persistence, logging, broker spec |
//| SPEC: docs/mste/ARCHITECTURE.md §2                                 |
//+------------------------------------------------------------------+
#define MOD_A 1
#define MOD_B 2
#define MOD_C 3

struct Proposal
{
   int      module;
   int      side;      // +1 buy, -1 sell
   int      otype;     // 0 market, 1 stop, 2 limit
   double   price;     // entry reference (order price; ask/bid for market)
   double   sl;
   double   tp;
   datetime expiry;    // pending only, EA-managed deletion time
   string   reason;
};

string   g_sym;
double   g_pt, g_tick;
int      g_digits;
bool     g_tester, g_optim, g_visual, g_netting;
long     g_login;
string   g_modName[4]   = {"-", "A_GRB", "B_GTP", "C_LVS"};
string   g_modStatus[4] = {"", "", "", ""};
bool     g_modActive[4] = {false, false, false, false};
string   g_lastSignal = "none";
string   g_errors[5];
int      g_errN = 0;
string   g_regime = "n/a";
string   g_closeReasonKey[];   // pos id -> last EA close reason (in-memory)
string   g_closeReasonVal[];

//------------------------------------------------------------- ids
long ModMagic(int m)        { return InpMagicBase + m; }
int  MagicMod(long magic)   { long d = magic - InpMagicBase; return (d >= 1 && d <= 3) ? (int)d : 0; }
string SideStr(int s)       { return s > 0 ? "BUY" : (s < 0 ? "SELL" : "-"); }

//------------------------------------------------------------- clock (server time)
int Hhmm(datetime t)        { MqlDateTime d; TimeToStruct(t, d); return d.hour * 100 + d.min; }
int Dow(datetime t)         { MqlDateTime d; TimeToStruct(t, d); return d.day_of_week; }
int DayKey(datetime t)      { MqlDateTime d; TimeToStruct(t, d); return d.year * 10000 + d.mon * 100 + d.day; }
datetime DayStart(datetime t) { return t - (t % 86400); }
datetime AtHhmm(datetime t, int hhmm) { return DayStart(t) + (hhmm / 100) * 3600 + (hhmm % 100) * 60; }

bool SymbolInList(string list)
{
   string items[];
   int n = StringSplit(list, ',', items);
   for(int i = 0; i < n; i++)
   {
      string it = items[i];
      StringTrimLeft(it); StringTrimRight(it);
      if(StringLen(it) > 0 && StringFind(g_sym, it) == 0) return true;
   }
   return false;
}

void PushError(string e)
{
   for(int i = 4; i > 0; i--) g_errors[i] = g_errors[i - 1];
   g_errors[0] = TimeToString(TimeCurrent(), TIME_MINUTES) + " " + e;
   if(g_errN < 5) g_errN++;
}

//------------------------------------------------------------- persistence (terminal global variables)
string GVName(string k)               { return StringFormat("MSTE_%I64d_%I64d_%s", g_login, InpMagicBase, k); }
double GVGet(string k, double def)    { string n = GVName(k); return GlobalVariableCheck(n) ? GlobalVariableGet(n) : def; }
bool   g_gvDirty = false;
datetime g_gvLastFlush = 0;
void   GVSet(string k, double v)      { GlobalVariableSet(GVName(k), v); g_gvDirty = true; }
// Global variables reach disk only on terminal shutdown unless flushed; a crash would otherwise
// lose the halt latch / daily counters. Forced on risk-state changes and fills, else once a minute.
void   GVFlush(bool force)
{
   if(g_tester || !g_gvDirty) return;
   if(!force && TimeCurrent() - g_gvLastFlush < 60) return;
   GlobalVariablesFlush();
   g_gvDirty = false; g_gvLastFlush = TimeCurrent();
}
void   GVDel(string k)                { GlobalVariableDel(GVName(k)); }

void SetCloseReason(long posId, string why)
{
   string k = (string)posId;
   int n = ArraySize(g_closeReasonKey);
   for(int i = 0; i < n; i++) if(g_closeReasonKey[i] == k) { g_closeReasonVal[i] = why; return; }
   ArrayResize(g_closeReasonKey, n + 1); ArrayResize(g_closeReasonVal, n + 1);
   g_closeReasonKey[n] = k; g_closeReasonVal[n] = why;
}
string TakeCloseReason(long posId)
{
   string k = (string)posId;
   int n = ArraySize(g_closeReasonKey);
   for(int i = 0; i < n; i++)
      if(g_closeReasonKey[i] == k)
      {
         string v = g_closeReasonVal[i];
         g_closeReasonKey[i] = g_closeReasonKey[n - 1]; g_closeReasonVal[i] = g_closeReasonVal[n - 1];
         ArrayResize(g_closeReasonKey, n - 1); ArrayResize(g_closeReasonVal, n - 1);
         return v;
      }
   return "";
}

//------------------------------------------------------------- audit log + trade journal
int g_logH = INVALID_HANDLE;
int g_jrnH = INVALID_HANDLE;

void LogOpen()
{
   if(g_optim) return;
   if(InpLogFile)
   {
      string fn = StringFormat("MSTE_%I64d_%s_%s.csv", g_login, g_sym, InpRunTag);
      g_logH = FileOpen(fn, FILE_WRITE | FILE_TXT | FILE_ANSI | FILE_COMMON | FILE_SHARE_READ);
      if(g_logH != INVALID_HANDLE)
         FileWriteString(g_logH, "time,module,symbol,event,side,price,sl,tp,lots,risk_money,retcode,reason,regime,detail\n");
   }
   string jn = StringFormat("MSTE_trades_%s_%s.csv", g_sym, InpRunTag);
   g_jrnH = FileOpen(jn, FILE_WRITE | FILE_TXT | FILE_ANSI | FILE_COMMON | FILE_SHARE_READ);
   if(g_jrnH != INVALID_HANDLE)
      FileWriteString(g_jrnH, "pos_id,module,symbol,side,open_time,open_price,close_time,close_price,lots,"
                              "init_sl,risk_money,profit,swap,commission,net,r_multiple,exit_reason,regime_at_entry,minutes_held\n");
}

void LogClose()
{
   if(g_logH != INVALID_HANDLE) { FileClose(g_logH); g_logH = INVALID_HANDLE; }
   if(g_jrnH != INVALID_HANDLE) { FileClose(g_jrnH); g_jrnH = INVALID_HANDLE; }
}

void Log(int m, string ev, int side, double price, double sl, double tp, double lots,
         double risk, long rc, string reason, string detail = "")
{
   if(InpLogJournal || ev == "ERROR" || ev == "HALT" || ev == "INIT")
      if(!g_optim) PrintFormat("MSTE %s %s %s %s %s", g_modName[m], ev, SideStr(side), reason, detail);
   if(ev == "ERROR") PushError(g_modName[m] + " " + reason + " " + detail);
   if(g_logH == INVALID_HANDLE) return;
   string row = StringFormat("%s,%s,%s,%s,%s,%s,%s,%s,%.2f,%.2f,%I64d,%s,%s,%s\n",
      TimeToString(TimeCurrent(), TIME_DATE | TIME_SECONDS), g_modName[m], g_sym, ev, SideStr(side),
      DoubleToString(price, g_digits), DoubleToString(sl, g_digits), DoubleToString(tp, g_digits),
      lots, risk, rc, reason, g_regime, detail);
   FileWriteString(g_logH, row);
   FileFlush(g_logH);
}

//------------------------------------------------------------- broker specification adapter
double Bid()        { return SymbolInfoDouble(g_sym, SYMBOL_BID); }
double Ask()        { return SymbolInfoDouble(g_sym, SYMBOL_ASK); }
double SpreadPx()   { return Ask() - Bid(); }
int    SpreadPts()  { return (int)MathRound(SpreadPx() / g_pt); }

double NormPrice(double p)
{
   if(g_tick <= 0) return NormalizeDouble(p, g_digits);
   return NormalizeDouble(MathRound(p / g_tick) * g_tick, g_digits);
}

double NormLotsDown(string sym, double lots)
{
   double step = SymbolInfoDouble(sym, SYMBOL_VOLUME_STEP);
   if(step <= 0) return 0;
   return NormalizeDouble(MathFloor(lots / step + 1e-9) * step, 8);
}

ENUM_ORDER_TYPE_FILLING MarketFilling()
{
   long fm = SymbolInfoInteger(g_sym, SYMBOL_FILLING_MODE);
   if((fm & SYMBOL_FILLING_IOC) == SYMBOL_FILLING_IOC) return ORDER_FILLING_IOC;
   if((fm & SYMBOL_FILLING_FOK) == SYMBOL_FILLING_FOK) return ORDER_FILLING_FOK;
   return ORDER_FILLING_RETURN;
}

// money lost per 1.00 lot if SL is hit (positive number); false if specs disagree
bool LossPerLot(int side, double entry, double sl, double &loss, string &why)
{
   loss = 0;
   double dist = MathAbs(entry - sl);
   if(dist <= 0) { why = "ZERO_STOP"; return false; }
   if(InpContractSizeOverride > 0)
   {  // explicit override: profit currency assumed = account currency (documented limitation)
      loss = dist * InpContractSizeOverride;
      return true;
   }
   double p = 0;
   ENUM_ORDER_TYPE t = side > 0 ? ORDER_TYPE_BUY : ORDER_TYPE_SELL;
   if(!OrderCalcProfit(t, g_sym, 1.0, entry, sl, p)) { why = "CALC_PROFIT_FAIL"; return false; }
   double a = MathAbs(p);
   double tv = SymbolInfoDouble(g_sym, SYMBOL_TRADE_TICK_VALUE_LOSS);
   if(tv <= 0) tv = SymbolInfoDouble(g_sym, SYMBOL_TRADE_TICK_VALUE);
   double b = (g_tick > 0) ? dist / g_tick * tv : 0;
   double mx = MathMax(a, b);
   if(mx <= 0 || MathAbs(a - b) > 0.05 * mx)
   { why = StringFormat("SPEC_MISMATCH calc=%.4f tick=%.4f", a, b); return false; }
   loss = a;
   return true;
}

// money that would be lost if `sl` is hit for an existing exposure (0 if SL locks profit)
double ExposureRisk(string sym, int side, double vol, double open, double sl)
{
   if(sl <= 0) return AccountInfoDouble(ACCOUNT_EQUITY) * InpRiskPct / 100.0 * 4; // unprotected: punitive
   if((side > 0 && sl >= open) || (side < 0 && sl <= open)) return 0;
   if(InpContractSizeOverride > 0 && sym == g_sym) return MathAbs(open - sl) * InpContractSizeOverride * vol;
   double p = 0;
   if(!OrderCalcProfit(side > 0 ? ORDER_TYPE_BUY : ORDER_TYPE_SELL, sym, vol, open, sl, p))
      return AccountInfoDouble(ACCOUNT_EQUITY) * InpRiskPct / 100.0 * 4;   // unknown -> punitive, never 0
   return MathAbs(p);
}

// stops/freeze validation; never moves a stop to make it fit
bool StopsOK(int side, int otype, double price, double sl, double tp, string &why)
{
   long lvl = MathMax(SymbolInfoInteger(g_sym, SYMBOL_TRADE_STOPS_LEVEL),
                      SymbolInfoInteger(g_sym, SYMBOL_TRADE_FREEZE_LEVEL));
   double minD = (lvl + 1) * g_pt;
   double ref = price;
   if(otype == 0) ref = side > 0 ? Bid() : Ask();       // stops are triggered by the opposite side
   if(otype != 0)
   {
      double mkt = side > 0 ? Ask() : Bid();
      if(otype == 1 && ((side > 0 && price - mkt < minD) || (side < 0 && mkt - price < minD))) { why = "STOP_ORDER_TOO_CLOSE"; return false; }
      if(otype == 2 && ((side > 0 && mkt - price < minD) || (side < 0 && price - mkt < minD))) { why = "LIMIT_ORDER_TOO_CLOSE"; return false; }
   }
   if(sl > 0 && ((side > 0 && ref - sl < minD) || (side < 0 && sl - ref < minD))) { why = "SL_INSIDE_STOPS_LEVEL"; return false; }
   if(tp > 0 && ((side > 0 && tp - ref < minD) || (side < 0 && ref - tp < minD))) { why = "TP_INSIDE_STOPS_LEVEL"; return false; }
   return true;
}

//------------------------------------------------------------- indicator buffer read (closed bars only by caller)
double Buf(int h, int b, int shift)
{
   double v[1];
   if(h == INVALID_HANDLE || CopyBuffer(h, b, shift, 1, v) != 1) return 0;
   if(v[0] == EMPTY_VALUE) return 0;
   return v[0];
}
