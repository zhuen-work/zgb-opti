//+------------------------------------------------------------------+
//| Panel.mqh — on-chart monitoring panel (presentation only).        |
//| Reads engine state; never trades. SPEC: ARCHITECTURE.md §6        |
//+------------------------------------------------------------------+
#define PANEL_LINES 22
string g_panelPrefix = "MSTE_PANEL_";

void Panel_Line(int i, string txt, color c)
{
   string n = g_panelPrefix + (string)i;
   if(ObjectFind(0, n) < 0)
   {
      ObjectCreate(0, n, OBJ_LABEL, 0, 0, 0);
      ObjectSetInteger(0, n, OBJPROP_CORNER, CORNER_LEFT_UPPER);
      ObjectSetInteger(0, n, OBJPROP_XDISTANCE, 8);
      ObjectSetInteger(0, n, OBJPROP_YDISTANCE, 18 + i * 15);
      ObjectSetString(0, n, OBJPROP_FONT, "Consolas");
      ObjectSetInteger(0, n, OBJPROP_FONTSIZE, 9);
      ObjectSetInteger(0, n, OBJPROP_SELECTABLE, false);
      ObjectSetInteger(0, n, OBJPROP_HIDDEN, true);
   }
   ObjectSetString(0, n, OBJPROP_TEXT, txt);
   ObjectSetInteger(0, n, OBJPROP_COLOR, c);
}

void Panel_Draw()
{
   if(!InpShowPanel || (g_tester && !g_visual)) return;
   double eq = AccountInfoDouble(ACCOUNT_EQUITY), bal = AccountInfoDouble(ACCOUNT_BALANCE);
   double fl = 0; int np = 0;
   for(int i = PositionsTotal() - 1; i >= 0; i--)
   {
      ulong tk = PositionGetTicket(i);
      if(tk == 0 || MagicMod(PositionGetInteger(POSITION_MAGIC)) == 0) continue;
      np++; fl += PositionGetDouble(POSITION_PROFIT) + PositionGetDouble(POSITION_SWAP);
   }
   double dailyRoom = g_dayStartEq * InpDailyLossPct / 100.0 + (eq - g_dayStartEq);
   int L = 0;
   string mode = AccountModeStr();
   if(IsRealAccount())
      Panel_Line(L++, "!!! LIVE ACCOUNT — REAL MONEY — live gate " + (InpAllowLive ? "OPEN" : "CLOSED (EA idle)") + " !!!", clrRed);
   else
      Panel_Line(L++, "MSTE v" + MSTE_VERSION + "   account: " + mode + "   #" + (string)g_login, clrWhite);
   color sc = g_riskState == RS_RUN ? clrLime : clrOrangeRed;
   Panel_Line(L++, "Status: " + RiskStateStr(g_riskState) + (g_netting ? "   [NETTING]" : "   [HEDGING]"), sc);
   Panel_Line(L++, StringFormat("Symbol %s  spread %d pt  regime %s", g_sym, SpreadPts(), g_regime), clrSilver);
   Panel_Line(L++, StringFormat("Open MSTE pos: %d   floating: %.2f", np, fl), clrSilver);
   Panel_Line(L++, StringFormat("Daily P/L: %.2f (%.2f%%)   limit -%.2f%%", eq - g_dayStartEq, g_dayPct, InpDailyLossPct), g_dayPct < 0 ? clrOrange : clrSilver);
   Panel_Line(L++, StringFormat("DD from peak: %.2f%%   halt at -%.2f%%", g_ddPct, InpTotalDDPct), g_ddPct < -InpTotalDDPct / 2 ? clrOrange : clrSilver);
   Panel_Line(L++, StringFormat("Risk room today: %.2f   per trade %.2f%%   equity %.2f  bal %.2f", MathMax(0, dailyRoom), InpRiskPct, eq, bal), clrSilver);
   for(int m = 1; m <= 3; m++)
   {
      string s = !g_modActive[m] ? "OFF/idle for this symbol" : (g_modStatus[m] == "" ? "waiting for bar" : g_modStatus[m]);
      Panel_Line(L++, g_modName[m] + ": " + s, g_modActive[m] ? clrDeepSkyBlue : clrGray);
   }
   Panel_Line(L++, "Last signal: " + g_lastSignal, clrSilver);
   Panel_Line(L++, "News filter: " + (ArraySize(g_newsFrom) > 0 ? (string)ArraySize(g_newsFrom) + " windows" : "OFF (no file)"), clrSilver);
   Panel_Line(L++, "Recent errors/warnings:", clrSilver);
   for(int e = 0; e < 5; e++) Panel_Line(L++, e < g_errN ? "  " + g_errors[e] : "", clrOrange);
   for(; L < PANEL_LINES; L++) Panel_Line(L, "", clrSilver);
   ChartRedraw(0);
}

void Panel_Destroy() { ObjectsDeleteAll(0, g_panelPrefix); }
