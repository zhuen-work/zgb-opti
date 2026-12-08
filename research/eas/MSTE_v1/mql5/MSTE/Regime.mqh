//+------------------------------------------------------------------+
//| Regime.mqh — indicator handles + descriptive regime classifier    |
//| The label is LOGGED per trade so its predictive value can be      |
//| measured (BACKTEST-PLAN §6). It is not a trading gate in v1.      |
//+------------------------------------------------------------------+
int h_emaH4_50 = INVALID_HANDLE, h_emaH4_200 = INVALID_HANDLE, h_adxH4 = INVALID_HANDLE;
int h_atrD1 = INVALID_HANDLE, h_atrD1_100 = INVALID_HANDLE;
int h_atrM15 = INVALID_HANDLE, h_adxM15 = INVALID_HANDLE, h_bbM15 = INVALID_HANDLE;
int h_emaH1_20 = INVALID_HANDLE, h_emaH1_50 = INVALID_HANDLE, h_atrH1 = INVALID_HANDLE;
int h_emaH4_A = INVALID_HANDLE;   // module A trend EMA (period is an input)

int g_regTrend = 0;   // +1 trend up, -1 trend down, 0 neutral, 2 range
int g_regVol   = 1;   // 0 low, 1 normal, 2 high

bool Regime_Init()
{
   h_emaH4_50  = iMA(g_sym, PERIOD_H4, 50, 0, MODE_EMA, PRICE_CLOSE);
   h_emaH4_200 = iMA(g_sym, PERIOD_H4, 200, 0, MODE_EMA, PRICE_CLOSE);
   h_emaH4_A   = iMA(g_sym, PERIOD_H4, InpA_TrendEMA, 0, MODE_EMA, PRICE_CLOSE);
   h_adxH4     = iADX(g_sym, PERIOD_H4, 14);
   h_atrD1     = iATR(g_sym, PERIOD_D1, 14);
   h_atrD1_100 = iATR(g_sym, PERIOD_D1, 100);
   h_atrM15    = iATR(g_sym, PERIOD_M15, 14);
   h_adxM15    = iADX(g_sym, PERIOD_M15, 14);
   h_bbM15     = iBands(g_sym, PERIOD_M15, 20, 0, 2.0, PRICE_CLOSE);
   h_emaH1_20  = iMA(g_sym, PERIOD_H1, 20, 0, MODE_EMA, PRICE_CLOSE);
   h_emaH1_50  = iMA(g_sym, PERIOD_H1, 50, 0, MODE_EMA, PRICE_CLOSE);
   h_atrH1     = iATR(g_sym, PERIOD_H1, 14);
   return h_emaH4_50 != INVALID_HANDLE && h_emaH4_200 != INVALID_HANDLE && h_emaH4_A != INVALID_HANDLE &&
          h_adxH4 != INVALID_HANDLE && h_atrD1 != INVALID_HANDLE && h_atrD1_100 != INVALID_HANDLE &&
          h_atrM15 != INVALID_HANDLE && h_adxM15 != INVALID_HANDLE && h_bbM15 != INVALID_HANDLE &&
          h_emaH1_20 != INVALID_HANDLE && h_emaH1_50 != INVALID_HANDLE && h_atrH1 != INVALID_HANDLE;
}

void Regime_Release()
{
   int hs[] = {h_emaH4_50, h_emaH4_200, h_emaH4_A, h_adxH4, h_atrD1, h_atrD1_100, h_atrM15, h_adxM15,
               h_bbM15, h_emaH1_20, h_emaH1_50, h_atrH1};
   for(int i = 0; i < ArraySize(hs); i++) if(hs[i] != INVALID_HANDLE) IndicatorRelease(hs[i]);
}

// recomputed on each new M15 bar from closed H4/D1 bars
void Regime_Update()
{
   double e50 = Buf(h_emaH4_50, 0, 1), e200 = Buf(h_emaH4_200, 0, 1), adx = Buf(h_adxH4, 0, 1);
   double a14 = Buf(h_atrD1, 0, 1), a100 = Buf(h_atrD1_100, 0, 1);
   double c4 = iClose(g_sym, PERIOD_H4, 1);
   if(adx >= 25 && e50 > e200 && c4 > e50)      g_regTrend = 1;
   else if(adx >= 25 && e50 < e200 && c4 < e50) g_regTrend = -1;
   else if(adx > 0 && adx < 20)                 g_regTrend = 2;
   else                                         g_regTrend = 0;
   double r = a100 > 0 ? a14 / a100 : 1;
   g_regVol = r > 1.3 ? 2 : (r < 0.8 ? 0 : 1);
   string t = g_regTrend == 1 ? "TREND_UP" : g_regTrend == -1 ? "TREND_DN" : g_regTrend == 2 ? "RANGE" : "NEUTRAL";
   string v = g_regVol == 2 ? "VOL_HIGH" : g_regVol == 0 ? "VOL_LOW" : "VOL_NORM";
   g_regime = t + "|" + v + StringFormat("|adx4=%.1f|atr_ratio=%.2f", adx, r);
}

int RegimeCode() { return (g_regTrend + 1) * 10 + g_regVol; }   // persisted with each position

string RegimeFromCode(int c)
{
   int t = c / 10 - 1, v = c % 10;
   string ts = t == 1 ? "TREND_UP" : t == -1 ? "TREND_DN" : t == 2 ? "RANGE" : "NEUTRAL";
   string vs = v == 2 ? "VOL_HIGH" : v == 0 ? "VOL_LOW" : "VOL_NORM";
   return ts + "|" + vs;
}
