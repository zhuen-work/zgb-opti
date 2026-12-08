//+------------------------------------------------------------------+
//| StratB.mqh — Gold Trend / Pullback (GTP), module_id 2             |
//| SPEC: docs/mste/STRATEGY-SPEC.md "Strategy B"                      |
//+------------------------------------------------------------------+

// B.1 — closed H4 bar; returns +1 up, -1 down, 0 none
int B_Trend()
{
   double e50 = Buf(h_emaH4_50, 0, 1), e200 = Buf(h_emaH4_200, 0, 1), adx = Buf(h_adxH4, 0, 1);
   double c4 = iClose(g_sym, PERIOD_H4, 1);
   if(e50 <= 0 || e200 <= 0 || c4 <= 0) return 0;
   if(e50 > e200 && c4 > e50 && adx >= InpB_MinADX) return 1;
   if(e50 < e200 && c4 < e50 && adx >= InpB_MinADX) return -1;
   return 0;
}

void B_Manage(bool newBar)
{
   if(CountPositions(MOD_B, g_sym, 0) == 0) return;
   double a1 = Buf(h_atrH1, 0, 1);
   int trend = newBar ? B_Trend() : 0;
   double e50 = Buf(h_emaH4_50, 0, 1), c4 = iClose(g_sym, PERIOD_H4, 1);
   for(int i = PositionsTotal() - 1; i >= 0; i--)
   {
      ulong tk = PositionGetTicket(i);
      if(tk == 0 || MagicMod(PositionGetInteger(POSITION_MAGIC)) != MOD_B || PositionGetString(POSITION_SYMBOL) != g_sym) continue;
      long pid = PositionGetInteger(POSITION_IDENTIFIER);
      int side = PositionGetInteger(POSITION_TYPE) == POSITION_TYPE_BUY ? 1 : -1;
      double open = PositionGetDouble(POSITION_PRICE_OPEN), sl = PositionGetDouble(POSITION_SL);
      datetime ot = (datetime)PositionGetInteger(POSITION_TIME);
      double d = MathAbs(open - InitialStop(pid, sl));
      if(d <= 0) continue;
      double px = side > 0 ? Bid() : Ask();
      if(InpB_BE_R > 0 && side * (px - open) >= InpB_BE_R * d && (sl <= 0 || side * (sl - open) < 0))
         Exec_ModifySL(tk, open + side * SpreadPx(), "BREAKEVEN");
      if(!newBar) continue;
      int n = iBarShift(g_sym, PERIOD_H1, ot, false);
      if(n >= InpB_MaxHoldBars) { Exec_ClosePosition(tk, "TIME_STOP"); continue; }
      if(trend != side && e50 > 0 && side * (c4 - e50) < 0) { Exec_ClosePosition(tk, "TREND_EXIT"); continue; }
      if(n >= 1 && a1 > 0)
      {
         double ext = side > 0 ? iHigh(g_sym, PERIOD_H1, iHighest(g_sym, PERIOD_H1, MODE_HIGH, n, 1))
                               : iLow(g_sym, PERIOD_H1, iLowest(g_sym, PERIOD_H1, MODE_LOW, n, 1));
         if(side * (ext - open) >= InpB_TrailStart_R * d)
            Exec_ModifySL(tk, ext - side * InpB_TrailATR * a1, "TRAIL");
      }
   }
}

void B_OnTick(bool newBar)
{
   B_Manage(newBar);
   if(!newBar) return;
   int side = B_Trend();
   if(side == 0)                { g_modStatus[MOD_B] = "no qualified H4 trend"; return; }
   int have = CountPositions(MOD_B, g_sym, 0);
   if(have > 0)
   {
      if(!InpB_Pyramid || g_netting) { g_modStatus[MOD_B] = "in position"; return; }
      if(have >= InpB_MaxEntries)    { g_modStatus[MOD_B] = "max entries"; return; }
      // B.5: add only when every existing B leg is same-direction and risk-free
      for(int i = PositionsTotal() - 1; i >= 0; i--)
      {
         ulong tk = PositionGetTicket(i);
         if(tk == 0 || MagicMod(PositionGetInteger(POSITION_MAGIC)) != MOD_B || PositionGetString(POSITION_SYMBOL) != g_sym) continue;
         int s = PositionGetInteger(POSITION_TYPE) == POSITION_TYPE_BUY ? 1 : -1;
         double o = PositionGetDouble(POSITION_PRICE_OPEN), sl = PositionGetDouble(POSITION_SL);
         if(s != side || sl <= 0 || side * (sl - o) < 0) { g_modStatus[MOD_B] = "in position (not risk-free)"; return; }
      }
   }
   if(!g_allowNew)              { g_modStatus[MOD_B] = "blocked: " + g_riskWhy; return; }

   double c1 = iClose(g_sym, PERIOD_H1, 1), o1 = iOpen(g_sym, PERIOD_H1, 1);
   double e20 = Buf(h_emaH1_20, 0, 1), e50h = Buf(h_emaH1_50, 0, 1), a1 = Buf(h_atrH1, 0, 1);
   if(e20 <= 0 || e50h <= 0 || a1 <= 0) return;
   bool pull = false;
   for(int k = 1; k <= InpB_PullbackBars; k++)
   {
      double ek = Buf(h_emaH1_20, 0, k);
      if(side > 0 && iLow(g_sym, PERIOD_H1, k) <= ek)  { pull = true; break; }
      if(side < 0 && iHigh(g_sym, PERIOD_H1, k) >= ek) { pull = true; break; }
   }
   if(!InpB_RequirePullback) pull = true;
   bool intact  = side > 0 ? c1 > e50h : c1 < e50h;
   bool trigger = side > 0 ? (c1 > e20 && c1 > iHigh(g_sym, PERIOD_H1, 2) && c1 > o1)
                           : (c1 < e20 && c1 < iLow(g_sym, PERIOD_H1, 2) && c1 < o1);
   g_modStatus[MOD_B] = StringFormat("trend %s, waiting pullback=%s intact=%s trigger=%s", side > 0 ? "UP" : "DN",
                        pull ? "y" : "n", intact ? "y" : "n", trigger ? "y" : "n");
   if(!(pull && intact && trigger)) return;

   double px = side > 0 ? Ask() : Bid();
   double swing = side > 0 ? iLow(g_sym, PERIOD_H1, iLowest(g_sym, PERIOD_H1, MODE_LOW, InpB_SwingBars, 1))
                           : iHigh(g_sym, PERIOD_H1, iHighest(g_sym, PERIOD_H1, MODE_HIGH, InpB_SwingBars, 1));
   double sl = swing - side * 0.25 * a1;
   double d  = side * (px - sl);
   if(d < 1.0 * a1) { d = 1.0 * a1; sl = px - side * d; }
   if(d > InpB_MaxStopATR * a1)
   { Log(MOD_B, "SKIP", side, px, sl, 0, 0, 0, 0, "STOP_TOO_WIDE", StringFormat("d=%.2f atr=%.2f", d, a1)); return; }
   Proposal p;
   p.module = MOD_B; p.side = side; p.otype = 0; p.price = px; p.sl = sl;
   p.tp = px + side * InpB_TP_R * d; p.expiry = 0;
   p.reason = have > 0 ? "PYRAMID_ADD" : (side > 0 ? "PULLBACK_LONG" : "PULLBACK_SHORT");
   double lots, risk; string why;
   if(!Risk_Approve(p, lots, risk, why))
   { Log(MOD_B, "RISK_BLOCK", side, px, sl, p.tp, 0, 0, 0, why, p.reason); g_modStatus[MOD_B] = "vetoed: " + why; return; }
   Exec_Send(p, lots, risk);
}
