//+------------------------------------------------------------------+
//| StratC.mqh — Low-Volatility Session Scalper (LVS), module_id 3    |
//| SPEC: docs/mste/STRATEGY-SPEC.md "Strategy C"                      |
//+------------------------------------------------------------------+
double gC_spr[96];
int    gC_n = 0, gC_i = 0;

string CK(string k) { return "C_" + g_sym + "_" + k; }

void C_SampleSpread()
{
   gC_spr[gC_i] = SpreadPts();
   gC_i = (gC_i + 1) % 96;
   if(gC_n < 96) gC_n++;
}

double C_MedianSpread()
{
   if(gC_n < 24) return 0;                       // not enough samples yet: absolute cap only
   double a[];
   ArrayResize(a, gC_n);
   for(int i = 0; i < gC_n; i++) a[i] = gC_spr[i];
   ArraySort(a);
   return (gC_n % 2 == 1) ? a[gC_n / 2] : (a[gC_n / 2 - 1] + a[gC_n / 2]) / 2.0;
}

void C_DayCheck(int day)
{
   if((int)GVGet(CK("day"), 0) != day) { GVSet(CK("day"), day); GVSet(CK("n"), 0); GVSet(CK("loss"), 0); }
}

void C_Manage(bool newBar)
{
   if(CountPositions(MOD_C, g_sym, 0) == 0) return;
   datetime now = TimeCurrent();
   int hm = Hhmm(now);
   for(int i = PositionsTotal() - 1; i >= 0; i--)
   {
      ulong tk = PositionGetTicket(i);
      if(tk == 0 || MagicMod(PositionGetInteger(POSITION_MAGIC)) != MOD_C || PositionGetString(POSITION_SYMBOL) != g_sym) continue;
      datetime ot = (datetime)PositionGetInteger(POSITION_TIME);
      if(hm >= InpC_FlatHHMM || DayKey(ot) != DayKey(now)) { Exec_ClosePosition(tk, "SESSION_FLAT"); continue; }
      if(newBar && iBarShift(g_sym, PERIOD_M15, ot, false) >= InpC_MaxHoldBars) Exec_ClosePosition(tk, "TIME_EXIT");
   }
}

void C_OnTick(bool newBar)
{
   C_Manage(newBar);
   if(!newBar) return;
   C_SampleSpread();
   datetime now = TimeCurrent();
   int hm = Hhmm(now);
   C_DayCheck(DayKey(now));
   if(hm < InpC_StartHHMM || hm >= InpC_EndHHMM) { g_modStatus[MOD_C] = "outside session window"; return; }
   if(GVGet(CK("n"), 0) >= InpC_MaxTradesNight)   { g_modStatus[MOD_C] = "max trades tonight"; return; }
   if(GVGet(CK("loss"), 0) > 0.5)                 { g_modStatus[MOD_C] = "stopped after a loss tonight"; return; }
   if(CountPositions(MOD_C, g_sym, 0) > 0)         { g_modStatus[MOD_C] = "in position"; return; }
   if(!g_allowNew)                                 { g_modStatus[MOD_C] = "blocked: " + g_riskWhy; return; }

   // C.1 regime eligibility on closed bars
   int L = InpC_BWLookback, N = L + 1;
   double up[], lo[], md[];
   ArraySetAsSeries(up, true); ArraySetAsSeries(lo, true); ArraySetAsSeries(md, true);
   if(CopyBuffer(h_bbM15, 1, 1, N, up) != N || CopyBuffer(h_bbM15, 2, 1, N, lo) != N ||
      CopyBuffer(h_bbM15, 0, 1, N, md) != N) { g_modStatus[MOD_C] = "warming up"; return; }
   double bw0 = md[0] > 0 ? (up[0] - lo[0]) / md[0] : 0;
   int below = 0;
   for(int j = 1; j <= L; j++) { double b = md[j] > 0 ? (up[j] - lo[j]) / md[j] : 0; if(b < bw0) below++; }
   double pct = (double)below / L;
   double adx = Buf(h_adxM15, 0, 1), atr1 = Buf(h_atrM15, 0, 1), atr2 = Buf(h_atrM15, 0, 2);
   double c1 = iClose(g_sym, PERIOD_M15, 1), h1 = iHigh(g_sym, PERIOD_M15, 1), l1 = iLow(g_sym, PERIOD_M15, 1);
   if(atr1 <= 0 || atr2 <= 0) return;
   if(pct > InpC_MaxBWPct)            { g_modStatus[MOD_C] = StringFormat("not low-vol (bw pct %.2f)", pct); return; }
   if(adx >= InpC_MaxADX)             { g_modStatus[MOD_C] = StringFormat("trending (adx %.1f)", adx); return; }
   if(h1 - l1 > InpC_MaxBarATR * atr2) { g_modStatus[MOD_C] = "abnormal bar range"; return; }

   // C.2 signal
   int side = 0;
   if(c1 < lo[0] && c1 > l1) side = 1;
   else if(c1 > up[0] && c1 < h1) side = -1;
   g_modStatus[MOD_C] = StringFormat("eligible (bw pct %.2f adx %.1f), no band close", pct, adx);
   if(side == 0) return;

   double px = side > 0 ? Ask() : Bid();
   double sl = px - side * InpC_SL_ATR * atr1;
   double tp = md[0];
   // C.3 cost gate
   int spPts = SpreadPts();
   double med = C_MedianSpread();
   double reward = side * (tp - px);
   string why = "";
   if(spPts > InpC_MaxSpreadPts)                                   why = "SPREAD_CAP " + (string)spPts;
   else if(med > 0 && spPts > InpC_SpreadVsMedian * med)           why = StringFormat("SPREAD_VS_MEDIAN %d>%.1fx%.1f", spPts, InpC_SpreadVsMedian, med);
   else if(reward <= 0)                                            why = "TP_BEHIND_PRICE";
   else if(reward < InpC_MinRewardCost * (SpreadPx() + InpC_ExtraCostPts * g_pt)) why = StringFormat("COST reward=%.1fpt spread=%dpt", reward / g_pt, spPts);
   else if(reward < 0.5 * MathAbs(px - sl))                        why = "RR_FLOOR";
   if(why != "") { Log(MOD_C, "SKIP", side, px, sl, tp, 0, 0, 0, why, ""); g_modStatus[MOD_C] = "skip: " + why; return; }

   Proposal p;
   p.module = MOD_C; p.side = side; p.otype = 0; p.price = px; p.sl = sl; p.tp = tp; p.expiry = 0;
   p.reason = side > 0 ? "BAND_REVERT_LONG" : "BAND_REVERT_SHORT";
   double lots, risk;
   if(!Risk_Approve(p, lots, risk, why))
   { Log(MOD_C, "RISK_BLOCK", side, px, sl, tp, 0, 0, 0, why, p.reason); g_modStatus[MOD_C] = "vetoed: " + why; return; }
   Exec_Send(p, lots, risk);
}

void C_OnEntryFill()               { GVSet(CK("n"), GVGet(CK("n"), 0) + 1); }
void C_OnExit(double net)          { if(net < 0) GVSet(CK("loss"), 1); }
