//+------------------------------------------------------------------+
//| StratA.mqh — Gold Range Breakout (GRB), module_id 1               |
//| SPEC: docs/mste/STRATEGY-SPEC.md "Strategy A"                      |
//+------------------------------------------------------------------+
struct AState
{
   int    day;
   bool   built;
   bool   valid;
   double RH, RL, MID, W, ATRd;
   string why;
};
AState gA;

string AK(string k) { return "A_" + g_sym + "_" + k; }

void A_ResetDay(int day)
{
   gA.day = day; gA.built = false; gA.valid = false;
   gA.RH = 0; gA.RL = 0; gA.MID = 0; gA.W = 0; gA.ATRd = 0;
   gA.why = "WAIT_RANGE";
   if((int)GVGet(AK("day"), 0) != day)
   {  // counters are persisted so a restart cannot reset the daily limits
      GVSet(AK("day"), day); GVSet(AK("trades"), 0); GVSet(AK("fail"), 0);
      GVSet(AK("L"), 0); GVSet(AK("S"), 0); GVSet(AK("PL"), 0); GVSet(AK("PS"), 0);
   }
}

// A.1–A.2: range of M15 bars opening in [RangeStart, RangeEnd) of the current server day
void A_BuildRange(datetime now)
{
   gA.built = true;
   datetime from = AtHhmm(now, InpA_RangeStartHour * 100);
   datetime to   = AtHhmm(now, InpA_RangeEndHour * 100) - 1;
   MqlRates r[];
   int n = CopyRates(g_sym, PERIOD_M15, from, to, r);
   int expected = (InpA_RangeEndHour - InpA_RangeStartHour) * 4;
   if(n < (int)MathCeil(0.8 * expected)) { gA.why = "NO_RANGE bars=" + (string)n; return; }
   double hi = r[0].high, lo = r[0].low;
   for(int i = 1; i < n; i++) { hi = MathMax(hi, r[i].high); lo = MathMin(lo, r[i].low); }
   gA.RH = hi; gA.RL = lo; gA.W = hi - lo; gA.MID = (hi + lo) / 2.0;
   gA.ATRd = Buf(h_atrD1, 0, 1);
   if(gA.ATRd <= 0) { gA.why = "NO_ATR_D1"; return; }
   double q = gA.W / gA.ATRd;
   if(InpA_UseRangeFilter && (q < InpA_MinRangeD1 || q > InpA_MaxRangeD1))
   { gA.why = StringFormat("RANGE_SIZE %.2fxATRd", q); Log(MOD_A, "SKIP", 0, 0, 0, 0, 0, 0, 0, "RANGE_SIZE", gA.why); return; }
   gA.valid = true;
   gA.why = "";
   Log(MOD_A, "RANGE", 0, gA.MID, 0, 0, 0, 0, 0, "RANGE_OK",
       StringFormat("RH=%s|RL=%s|W=%.2f|W_atrd=%.2f|bars=%d", DoubleToString(hi, g_digits),
                    DoubleToString(lo, g_digits), gA.W, q, n));
}

bool A_SideAllowed(int side)
{
   if(!InpA_TrendFilter) return true;
   double c = iClose(g_sym, PERIOD_H4, 1), e = Buf(h_emaH4_A, 0, 1);
   if(e <= 0 || c <= 0) return false;
   return side > 0 ? c > e : c < e;
}

// A.4 stop/target; never shrinks a stop, rejects an over-wide one
bool A_Build(int side, int otype, double price, datetime expiry, string reason, Proposal &p, string &why)
{
   double atrM = Buf(h_atrM15, 0, 1);
   if(atrM <= 0) { why = "NO_ATR_M15"; return false; }
   double sl = gA.MID;
   double d  = side > 0 ? price - sl : sl - price;
   if(d < InpA_MinStopATR * atrM) { d = InpA_MinStopATR * atrM; sl = price - side * d; }
   if(d > InpA_MaxStopD1 * gA.ATRd) { why = StringFormat("STOP_TOO_WIDE d=%.2f", d); return false; }
   p.module = MOD_A; p.side = side; p.otype = otype; p.price = price;
   p.sl = sl; p.tp = price + side * InpA_RR * d; p.expiry = expiry; p.reason = reason;
   return true;
}

bool A_Submit(Proposal &p)
{
   double lots, risk; string why;
   if(!Risk_Approve(p, lots, risk, why))
   { Log(MOD_A, "RISK_BLOCK", p.side, p.price, p.sl, p.tp, 0, 0, 0, why, p.reason); g_modStatus[MOD_A] = "vetoed: " + why; return false; }
   return Exec_Send(p, lots, risk);
}

// A.5–A.6 management of open A positions on this symbol
void A_Manage(bool newBar)
{
   if(CountPositions(MOD_A, g_sym, 0) == 0) return;
   datetime now = TimeCurrent();
   int hm = Hhmm(now);
   double atrM = Buf(h_atrM15, 0, 1);
   for(int i = PositionsTotal() - 1; i >= 0; i--)
   {
      ulong tk = PositionGetTicket(i);
      if(tk == 0 || MagicMod(PositionGetInteger(POSITION_MAGIC)) != MOD_A || PositionGetString(POSITION_SYMBOL) != g_sym) continue;
      long pid = PositionGetInteger(POSITION_IDENTIFIER);
      int side = PositionGetInteger(POSITION_TYPE) == POSITION_TYPE_BUY ? 1 : -1;
      double open = PositionGetDouble(POSITION_PRICE_OPEN), sl = PositionGetDouble(POSITION_SL);
      datetime ot = (datetime)PositionGetInteger(POSITION_TIME);
      double d = MathAbs(open - InitialStop(pid, sl));
      if(d <= 0) continue;
      if(hm >= InpA_ExitHour * 100 || DayKey(ot) != DayKey(now)) { Exec_ClosePosition(tk, "TIME_EXIT"); continue; }
      double px = side > 0 ? Bid() : Ask();
      if(InpA_BE_R > 0 && side * (px - open) >= InpA_BE_R * d && (sl <= 0 || side * (sl - open) < 0))
         if(Exec_ModifySL(tk, open + side * SpreadPx(), "BREAKEVEN")) sl = open + side * SpreadPx();
      if(!newBar || atrM <= 0) continue;
      int n = iBarShift(g_sym, PERIOD_M15, ot, false);   // closed bars from the entry bar onward = shifts 1..n
      if(gA.valid && gA.day == DayKey(ot) && n >= 1 && n <= InpA_FailBars)
      {
         double c1 = iClose(g_sym, PERIOD_M15, 1);
         bool inside = side > 0 ? c1 < gA.RH : c1 > gA.RL;
         if(inside && side * (px - open) / d < 0.5)
         {
            if(Exec_ClosePosition(tk, "FAILED_BREAKOUT")) GVSet(AK("fail"), 1);
            continue;
         }
      }
      if(n >= 1)
      {
         double ext = side > 0 ? iHigh(g_sym, PERIOD_M15, iHighest(g_sym, PERIOD_M15, MODE_HIGH, n, 1))
                               : iLow(g_sym, PERIOD_M15, iLowest(g_sym, PERIOD_M15, MODE_LOW, n, 1));
         if(side * (ext - open) >= InpA_TrailStart_R * d)
            Exec_ModifySL(tk, ext - side * InpA_TrailATR * atrM, "TRAIL");
      }
   }
}

void A_Housekeep()
{
   if(OrdersTotal() == 0) return;
   datetime now = TimeCurrent();
   bool havePos = CountPositions(MOD_A, g_sym, 0) > 0;
   for(int i = OrdersTotal() - 1; i >= 0; i--)
   {
      ulong tk = OrderGetTicket(i);
      if(tk == 0 || MagicMod(OrderGetInteger(ORDER_MAGIC)) != MOD_A || OrderGetString(ORDER_SYMBOL) != g_sym) continue;
      datetime exp = (datetime)GVGet("P" + (string)tk + "_exp", 0);
      if(havePos)                     Exec_DeleteOrder(tk, "OCO");
      else if(exp > 0 && now >= exp)  Exec_DeleteOrder(tk, "EXPIRED");
      else if(exp <= 0)               Exec_DeleteOrder(tk, "NO_EXPIRY_STATE");   // stale order after restart
   }
}

void A_OnTick(bool newBar)
{
   datetime now = TimeCurrent();
   int day = DayKey(now);
   if(gA.day != day) A_ResetDay(day);
   A_Manage(newBar);
   A_Housekeep();
   if(!newBar) return;

   int hm = Hhmm(now);
   int rEnd = InpA_RangeEndHour * 100, eEnd = InpA_EntryEndHour * 100;
   if(hm < rEnd)                             { g_modStatus[MOD_A] = "building range until " + (string)InpA_RangeEndHour + ":00"; return; }
   if(!gA.built) A_BuildRange(now);
   if(!gA.valid)                             { g_modStatus[MOD_A] = "no trade today: " + gA.why; return; }
   if(hm >= eEnd)                            { g_modStatus[MOD_A] = "entry window closed"; return; }
   if(GVGet(AK("fail"), 0) > 0.5)              { g_modStatus[MOD_A] = "cooldown: failed breakout today"; return; }
   if(GVGet(AK("trades"), 0) >= InpA_MaxTradesDay) { g_modStatus[MOD_A] = "max trades today"; return; }
   if(!g_allowNew)                           { g_modStatus[MOD_A] = "blocked: " + g_riskWhy; return; }
   if(CountPositions(MOD_A, g_sym, 0) > 0)   { g_modStatus[MOD_A] = "in position"; return; }

   double atrM = Buf(h_atrM15, 0, 1);
   if(atrM <= 0) return;
   double LL = gA.RH + InpA_BufferATR * atrM, SS = gA.RL - InpA_BufferATR * atrM;
   datetime eEndT = AtHhmm(now, eEnd);
   bool canL = GVGet(AK("L"), 0) < 0.5 && A_SideAllowed(1);
   bool canS = GVGet(AK("S"), 0) < 0.5 && A_SideAllowed(-1);
   g_modStatus[MOD_A] = StringFormat("armed RH=%s RL=%s L:%s S:%s", DoubleToString(gA.RH, g_digits),
                        DoubleToString(gA.RL, g_digits), canL ? "on" : "off", canS ? "on" : "off");
   Proposal p; string why;

   if(InpA_EntryMode == 0)
   {  // stop orders, placed once per side per day
      if(canL && GVGet(AK("PL"), 0) < 0.5 && CountOrders(MOD_A, g_sym, 1) == 0)
      {
         if(A_Build(1, 1, NormPrice(LL), eEndT, "STOP_BREAK_UP", p, why)) { if(A_Submit(p)) GVSet(AK("PL"), 1); }
         else Log(MOD_A, "SKIP", 1, LL, 0, 0, 0, 0, 0, why, "");
      }
      if(canS && GVGet(AK("PS"), 0) < 0.5 && CountOrders(MOD_A, g_sym, -1) == 0)
      {
         if(A_Build(-1, 1, NormPrice(SS), eEndT, "STOP_BREAK_DN", p, why)) { if(A_Submit(p)) GVSet(AK("PS"), 1); }
         else Log(MOD_A, "SKIP", -1, SS, 0, 0, 0, 0, 0, why, "");
      }
      return;
   }

   double c1 = iClose(g_sym, PERIOD_M15, 1), h1 = iHigh(g_sym, PERIOD_M15, 1), l1 = iLow(g_sym, PERIOD_M15, 1);
   double c2 = iClose(g_sym, PERIOD_M15, 2);
   int side = 0;                                   // the crossing bar only: no chasing later bars
   if(canL && c1 > LL && c2 <= LL) side = 1;
   else if(canS && c1 < SS && c2 >= SS) side = -1;
   if(side == 0) return;
   if(h1 - l1 > InpA_MaxBreakBarATR * atrM)
   { Log(MOD_A, "SKIP", side, c1, 0, 0, 0, 0, 0, "SPIKE_BAR", StringFormat("bar=%.2f atr=%.2f", h1 - l1, atrM)); return; }

   if(InpA_EntryMode == 1)
   {
      double px = side > 0 ? Ask() : Bid();
      if(A_Build(side, 0, px, 0, side > 0 ? "CLOSE_BREAK_UP" : "CLOSE_BREAK_DN", p, why)) A_Submit(p);
      else Log(MOD_A, "SKIP", side, px, 0, 0, 0, 0, 0, why, "");
   }
   else if(InpA_EntryMode == 2)
   {  // retest: one limit at the broken range edge per side per day
      string fk = AK(side > 0 ? "PL" : "PS");
      if(GVGet(fk, 0) > 0.5 || CountOrders(MOD_A, g_sym, side) > 0) return;
      double lvl = NormPrice(side > 0 ? gA.RH : gA.RL);
      datetime exp = (datetime)MathMin((double)eEndT, (double)(now + InpA_RetestBars * 900));
      if(A_Build(side, 2, lvl, exp, side > 0 ? "RETEST_UP" : "RETEST_DN", p, why)) { if(A_Submit(p)) GVSet(fk, 1); }
      else Log(MOD_A, "SKIP", side, lvl, 0, 0, 0, 0, 0, why, "");
   }
}

// called from OnTradeTransaction when an A entry deal fills
void A_OnEntryFill(int side)
{
   GVSet(AK("trades"), GVGet(AK("trades"), 0) + 1);
   GVSet(AK(side > 0 ? "L" : "S"), 1);
   Exec_DeleteAll(MOD_A, g_sym, "OCO", -side);
}
