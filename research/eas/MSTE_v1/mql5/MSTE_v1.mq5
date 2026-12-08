//+------------------------------------------------------------------+
//| MSTE_v1.mq5 — Multi-Strategy Trading Engine (DEMO research EA)    |
//| SPEC: docs/mste/STRATEGY-SPEC.md, RISK-MODEL.md, ARCHITECTURE.md  |
//| Status: DEMO-ONLY research candidate. Live gate closed by default.|
//| Modules are OUR hypotheses — not any commercial EA's algorithm.   |
//+------------------------------------------------------------------+
#property copyright "ZGB research"
#property version   "1.02"
#property strict
#define MSTE_VERSION "1.02"

input group "=== General ==="
input long     InpMagicBase   = 61000;        // magic base (A=+1, B=+2, C=+3)
input string   InpRunTag      = "demo";       // tag in audit/journal file names
input bool     InpLogFile     = true;         // audit log CSV (Common\Files)
input bool     InpLogJournal  = false;        // echo every event to the Experts journal
input bool     InpShowPanel   = true;
input datetime InpTesterSeal  = D'2026.09.01 00:00'; // tester only: stop at the sealed holdout

input group "=== Account gate (RISK-MODEL §1) ==="
input bool     InpAllowLive   = false;        // must stay false in v1
input string   InpLiveConfirm = "";           // "LIVE-<login>" required with InpAllowLive
input double   InpContractSizeOverride = 0;   // >0 forces units/lot (broker misreport guard)

input group "=== Shared risk ==="
input double InpRiskPct         = 0.25;  // % equity risked per trade
input double InpMaxLotsPerTrade = 1.00;
input double InpDailyLossPct    = 1.0;   // blocks new trades + deletes pending
input bool   InpDailyClosesAll  = false;
input double InpTotalDDPct      = 5.0;   // latched halt from equity peak
input bool   InpDDClosesAll     = true;
input int    InpPeakResetToken  = 0;     // change to reset peak + halt latch
input bool   InpEmergencyHalt   = false;
input bool   InpHaltClosesAll   = false;
input int    InpMaxPosAccount   = 3;
input int    InpMaxPosSymbol    = 2;
input double InpMaxOpenRiskPct  = 0.75;
input double InpMinMarginLevel  = 500;   // % after the new order
input int    InpAB_MaxSpreadPts = 60;    // gold modules A/B
input int    InpAB_MaxSlipPts   = 50;
input string InpNewsFile        = "";    // Common\Files CSV; empty = no news filter

input group "=== Strategy A — Gold Range Breakout ==="
input bool   InpA_Enable        = true;
input string InpA_Symbols       = "XAUUSD";
input int    InpA_RangeStartHour = 3;
input int    InpA_RangeEndHour   = 10;
input int    InpA_EntryEndHour   = 17;
input int    InpA_ExitHour       = 22;
input int    InpA_EntryMode      = 1;    // 0 stop orders, 1 close-confirm, 2 retest limit
input double InpA_MinRangeD1     = 0.15;
input double InpA_MaxRangeD1     = 0.70;
input bool   InpA_TrendFilter    = true;
input bool   InpA_UseRangeFilter = true;  // ablation switch: false = no W/ATRd band
input int    InpA_TrendEMA       = 50;
input double InpA_BufferATR      = 0.10;
input double InpA_MaxBreakBarATR = 2.5;
input int    InpA_RetestBars     = 6;
input int    InpA_MaxTradesDay   = 2;
input double InpA_MinStopATR     = 1.0;
input double InpA_MaxStopD1      = 0.50;
input double InpA_RR             = 2.0;
input int    InpA_FailBars       = 4;
input double InpA_BE_R           = 1.0;
input double InpA_TrailStart_R   = 1.5;
input double InpA_TrailATR       = 2.0;

input group "=== Strategy B — Gold Trend / Pullback ==="
input bool   InpB_Enable        = true;
input string InpB_Symbols       = "XAUUSD";
input double InpB_MinADX        = 20;
input bool   InpB_RequirePullback = true; // ablation switch: false = trigger without pullback
input int    InpB_PullbackBars  = 4;
input int    InpB_SwingBars     = 5;
input double InpB_MaxStopATR    = 3.0;
input double InpB_TP_R          = 3.0;
input double InpB_BE_R          = 1.0;
input double InpB_TrailStart_R  = 1.0;
input double InpB_TrailATR      = 3.0;
input int    InpB_MaxHoldBars   = 120;
input bool   InpB_HoldWeekend   = false;
input bool   InpB_Pyramid       = false; // EXPERIMENTAL: in-profit adds only
input int    InpB_MaxEntries    = 2;

input group "=== Strategy C — Low-Vol Session Scalper ==="
input bool   InpC_Enable        = true;
input string InpC_Symbols       = "EURUSD,GBPUSD,USDJPY";
input int    InpC_StartHHMM     = 130;
input int    InpC_EndHHMM       = 700;
input int    InpC_FlatHHMM      = 800;
input int    InpC_BWLookback    = 480;
input double InpC_MaxBWPct      = 0.40;
input double InpC_MaxADX        = 22;
input double InpC_MaxBarATR     = 2.0;
input double InpC_SL_ATR        = 1.5;
input int    InpC_MaxSpreadPts  = 20;
input double InpC_SpreadVsMedian = 1.5;
input double InpC_MinRewardCost = 3.0;
input int    InpC_ExtraCostPts  = 0;     // cost stress added to the gate (points)
input int    InpC_MaxSlipPts    = 5;
input int    InpC_MaxHoldBars   = 8;
input int    InpC_MaxTradesNight = 2;

#include "MSTE\Core.mqh"
#include "MSTE\Regime.mqh"
#include "MSTE\Exec.mqh"
#include "MSTE\Risk.mqh"
#include "MSTE\StratA.mqh"
#include "MSTE\StratB.mqh"
#include "MSTE\StratC.mqh"
#include "MSTE\Panel.mqh"

datetime g_barM15 = 0, g_barH1 = 0;
bool     g_sealed = false;

string InputsEcho()
{
   return StringFormat("risk=%.2f|daily=%.2f|dd=%.2f|maxpos=%d/%d|aggrisk=%.2f|A=%s mode=%d range=%d-%d entryEnd=%d exit=%d rng=%.2f-%.2f rf=%s trend=%s/%d buf=%.2f rr=%.2f minstop=%.2f maxstopD1=%.2f fail=%d be=%.2f trail=%.2f/%.2f"
                       "|B=%s adx=%.1f rp=%s pb=%d swing=%d maxstop=%.1f tp=%.1f be=%.1f trail=%.1f/%.1f hold=%d wkend=%s pyr=%s/%d"
                       "|C=%s win=%d-%d flat=%d bw=%d/%.2f adx=%.1f sl=%.2f spread=%d/%.2f rc=%.1f extra=%d hold=%d n=%d",
      InpRiskPct, InpDailyLossPct, InpTotalDDPct, InpMaxPosAccount, InpMaxPosSymbol, InpMaxOpenRiskPct,
      g_modActive[MOD_A] ? "ON" : "off", InpA_EntryMode, InpA_RangeStartHour, InpA_RangeEndHour, InpA_EntryEndHour, InpA_ExitHour,
      InpA_MinRangeD1, InpA_MaxRangeD1, InpA_UseRangeFilter ? "on" : "off", InpA_TrendFilter ? "on" : "off", InpA_TrendEMA, InpA_BufferATR, InpA_RR,
      InpA_MinStopATR, InpA_MaxStopD1, InpA_FailBars, InpA_BE_R, InpA_TrailStart_R, InpA_TrailATR,
      g_modActive[MOD_B] ? "ON" : "off", InpB_MinADX, InpB_RequirePullback ? "on" : "off", InpB_PullbackBars, InpB_SwingBars, InpB_MaxStopATR, InpB_TP_R,
      InpB_BE_R, InpB_TrailStart_R, InpB_TrailATR, InpB_MaxHoldBars, InpB_HoldWeekend ? "y" : "n",
      InpB_Pyramid ? "ON" : "off", InpB_MaxEntries,
      g_modActive[MOD_C] ? "ON" : "off", InpC_StartHHMM, InpC_EndHHMM, InpC_FlatHHMM, InpC_BWLookback, InpC_MaxBWPct,
      InpC_MaxADX, InpC_SL_ATR, InpC_MaxSpreadPts, InpC_SpreadVsMedian, InpC_MinRewardCost, InpC_ExtraCostPts,
      InpC_MaxHoldBars, InpC_MaxTradesNight);
}

int OnInit()
{
   g_sym    = _Symbol;
   g_pt     = SymbolInfoDouble(g_sym, SYMBOL_POINT);
   g_tick   = SymbolInfoDouble(g_sym, SYMBOL_TRADE_TICK_SIZE);
   g_digits = (int)SymbolInfoInteger(g_sym, SYMBOL_DIGITS);
   g_tester = (bool)MQLInfoInteger(MQL_TESTER);
   g_optim  = (bool)MQLInfoInteger(MQL_OPTIMIZATION);
   g_visual = (bool)MQLInfoInteger(MQL_VISUAL_MODE);
   g_login  = AccountInfoInteger(ACCOUNT_LOGIN);
   g_netting = AccountInfoInteger(ACCOUNT_MARGIN_MODE) != ACCOUNT_MARGIN_MODE_RETAIL_HEDGING;

   string why = "";
   if(!AccountGateOK(why))
   {
      Alert("MSTE_v1 REFUSED TO START: ", why);
      Print("MSTE_v1 INIT_FAILED: ", why);
      return INIT_FAILED;
   }
   double cs = SymbolInfoDouble(g_sym, SYMBOL_TRADE_CONTRACT_SIZE);
   if(StringFind(g_sym, "XAU") >= 0 && cs < 10 && InpContractSizeOverride <= 0)
   {
      Print("MSTE_v1 INIT_FAILED: XAU contract size reported as ", cs, " (<10). Set InpContractSizeOverride.");
      return INIT_FAILED;
   }
   if(InpRiskPct <= 0 || InpRiskPct > 2.0) { Print("MSTE_v1 INIT_FAILED: InpRiskPct outside (0, 2]"); return INIT_FAILED; }
   if(InpA_RangeEndHour <= InpA_RangeStartHour || InpA_EntryEndHour <= InpA_RangeEndHour)
   { Print("MSTE_v1 INIT_FAILED: Strategy A hours inconsistent"); return INIT_PARAMETERS_INCORRECT; }

   g_modActive[MOD_A] = InpA_Enable && SymbolInList(InpA_Symbols);
   g_modActive[MOD_B] = InpB_Enable && SymbolInList(InpB_Symbols);
   g_modActive[MOD_C] = InpC_Enable && SymbolInList(InpC_Symbols);

   LogOpen();
   if(!Regime_Init()) { Print("MSTE_v1 INIT_FAILED: indicator handles"); return INIT_FAILED; }
   Risk_Init();
   A_ResetDay(DayKey(TimeCurrent()));

   // restart safety: report adopted state (positions/orders are re-identified by magic)
   int ap = CountPositions(0, g_sym, 0), ao = CountOrders(0, g_sym, 0);
   if(ap + ao > 0) Log(0, "ADOPT", 0, 0, 0, 0, 0, 0, 0, "RESTART", "positions=" + (string)ap + "|orders=" + (string)ao);

   Log(0, "INIT", 0, 0, 0, 0, 0, 0, 0, "MSTE_v" + MSTE_VERSION,
       StringFormat("acct=%s|login=%I64d|build=%d|margin_mode=%s|digits=%d|point=%g|tick=%g|tick_value=%g|contract=%g|vol_min=%g|vol_step=%g|stops=%d|freeze=%d|",
                    AccountModeStr(), g_login, (int)TerminalInfoInteger(TERMINAL_BUILD), g_netting ? "NETTING" : "HEDGING",
                    g_digits, g_pt, g_tick, SymbolInfoDouble(g_sym, SYMBOL_TRADE_TICK_VALUE), cs,
                    SymbolInfoDouble(g_sym, SYMBOL_VOLUME_MIN), SymbolInfoDouble(g_sym, SYMBOL_VOLUME_STEP),
                    (int)SymbolInfoInteger(g_sym, SYMBOL_TRADE_STOPS_LEVEL), (int)SymbolInfoInteger(g_sym, SYMBOL_TRADE_FREEZE_LEVEL))
       + InputsEcho());
   if(!g_tester || g_visual) EventSetTimer(1);
   return INIT_SUCCEEDED;
}

void OnDeinit(const int reason)
{
   EventKillTimer();
   Log(0, "DEINIT", 0, 0, 0, 0, 0, 0, 0, "reason=" + (string)reason, "");
   GVFlush(true);
   Regime_Release();
   Panel_Destroy();
   LogClose();
}

void OnTick()
{
   if(g_sealed) return;
   if(g_tester && TimeCurrent() >= InpTesterSeal)
   {  // holdout seal (DECISIONS D-02): never consume data at/after the seal in the tester
      g_sealed = true;
      Exec_CloseAll(0, "", "HOLDOUT_SEAL");
      Exec_DeleteAll(0, "", "HOLDOUT_SEAL");
      Log(0, "HALT", 0, 0, 0, 0, 0, 0, 0, "HOLDOUT_SEAL", TimeToString(InpTesterSeal));
      ExpertRemove();
      return;
   }
   Risk_OnTick();

   datetime now = TimeCurrent();
   bool newM15 = false, newH1 = false;
   datetime bm = iTime(g_sym, PERIOD_M15, 0), bh = iTime(g_sym, PERIOD_H1, 0);
   if(bm != 0 && bm != g_barM15) { g_barM15 = bm; newM15 = true; Regime_Update(); }
   if(bh != 0 && bh != g_barH1)  { g_barH1 = bh; newH1 = true; }

   // global Friday flat (STRATEGY-SPEC §0)
   if(Dow(now) == 5 && Hhmm(now) >= 2230)
   {
      Exec_CloseAll(0, g_sym, "FRIDAY_FLAT", InpB_HoldWeekend ? MOD_B : 0);
      Exec_DeleteAll(0, g_sym, "FRIDAY_FLAT");
   }
   if(g_modActive[MOD_A]) A_OnTick(newM15);
   if(g_modActive[MOD_B]) B_OnTick(newH1);
   if(g_modActive[MOD_C]) C_OnTick(newM15);
}

void OnTimer() { Panel_Draw(); }

// journal one closed position (all deals of the position identifier)
void Journal_OnClose(long pid, int m, ulong closeDeal)
{
   if(!HistorySelectByPosition(pid)) return;
   datetime ot = 0, ct = 0; double op = 0, cp = 0, vol = 0, prof = 0, swp = 0, com = 0; int side = 0;
   long reason = -1;
   for(int i = 0; i < HistoryDealsTotal(); i++)
   {
      ulong d = HistoryDealGetTicket(i);
      if(d == 0) continue;
      long e = HistoryDealGetInteger(d, DEAL_ENTRY);
      com += HistoryDealGetDouble(d, DEAL_COMMISSION) + HistoryDealGetDouble(d, DEAL_FEE);
      if(e == DEAL_ENTRY_IN)
      {
         ot = (datetime)HistoryDealGetInteger(d, DEAL_TIME); op = HistoryDealGetDouble(d, DEAL_PRICE);
         vol += HistoryDealGetDouble(d, DEAL_VOLUME);
         side = HistoryDealGetInteger(d, DEAL_TYPE) == DEAL_TYPE_BUY ? 1 : -1;
      }
      else
      {
         ct = (datetime)HistoryDealGetInteger(d, DEAL_TIME); cp = HistoryDealGetDouble(d, DEAL_PRICE);
         prof += HistoryDealGetDouble(d, DEAL_PROFIT); swp += HistoryDealGetDouble(d, DEAL_SWAP);
         if(d == closeDeal) reason = HistoryDealGetInteger(d, DEAL_REASON);
      }
   }
   string k = "P" + (string)pid;
   double isl = GVGet(k + "_sl", 0), risk = GVGet(k + "_risk", 0);
   int reg = (int)GVGet(k + "_reg", 0);
   double net = prof + swp + com;
   string why = TakeCloseReason(pid);
   if(why == "")
   {
      if(reason == DEAL_REASON_SL)      why = (side * (cp - op) >= 0) ? "SL_PROTECTED" : "SL";
      else if(reason == DEAL_REASON_TP) why = "TP";
      else if(reason == DEAL_REASON_SO) why = "STOP_OUT";
      else                              why = "OTHER_" + (string)reason;
   }
   if(g_jrnH != INVALID_HANDLE)
   {
      FileWriteString(g_jrnH, StringFormat("%I64d,%s,%s,%s,%s,%s,%s,%s,%.2f,%s,%.2f,%.2f,%.2f,%.2f,%.2f,%.3f,%s,%s,%d\n",
         pid, g_modName[m], g_sym, SideStr(side), TimeToString(ot, TIME_DATE | TIME_SECONDS), DoubleToString(op, g_digits),
         TimeToString(ct, TIME_DATE | TIME_SECONDS), DoubleToString(cp, g_digits), vol, DoubleToString(isl, g_digits), risk,
         prof, swp, com, net, risk > 0 ? net / risk : 0, why, RegimeFromCode(reg), (int)((ct - ot) / 60)));
      FileFlush(g_jrnH);
   }
   if(m == MOD_C) C_OnExit(net);
   GVDel(k + "_sl"); GVDel(k + "_risk"); GVDel(k + "_reg"); GVDel(k + "_exp");
}

void OnTradeTransaction(const MqlTradeTransaction &trans, const MqlTradeRequest &request, const MqlTradeResult &result)
{
   if(trans.type != TRADE_TRANSACTION_DEAL_ADD) return;
   if(!HistoryDealSelect(trans.deal)) return;
   if(HistoryDealGetString(trans.deal, DEAL_SYMBOL) != g_sym) return;   // each instance owns its chart symbol
   long entry = HistoryDealGetInteger(trans.deal, DEAL_ENTRY);
   long pid   = HistoryDealGetInteger(trans.deal, DEAL_POSITION_ID);
   int  m     = MagicMod(HistoryDealGetInteger(trans.deal, DEAL_MAGIC));
   int  side  = HistoryDealGetInteger(trans.deal, DEAL_TYPE) == DEAL_TYPE_BUY ? 1 : -1;
   double px  = HistoryDealGetDouble(trans.deal, DEAL_PRICE), vol = HistoryDealGetDouble(trans.deal, DEAL_VOLUME);
   double pr  = HistoryDealGetDouble(trans.deal, DEAL_PROFIT);
   if(m == 0 && entry != DEAL_ENTRY_IN)
   {  // server-side SL/TP deals: recover ownership from the opening deal
      if(HistorySelectByPosition(pid))
         for(int i = 0; i < HistoryDealsTotal(); i++)
         {
            ulong d = HistoryDealGetTicket(i);
            if(HistoryDealGetInteger(d, DEAL_ENTRY) == DEAL_ENTRY_IN) { m = MagicMod(HistoryDealGetInteger(d, DEAL_MAGIC)); break; }
         }
   }
   if(m == 0) return;
   Log(m, entry == DEAL_ENTRY_IN ? "DEAL_IN" : "DEAL_OUT", side, px, 0, 0, vol, 0, 0,
       "reason=" + (string)HistoryDealGetInteger(trans.deal, DEAL_REASON), "deal=" + (string)trans.deal +
       "|pos=" + (string)pid + "|profit=" + DoubleToString(pr, 2));
   if(entry == DEAL_ENTRY_IN)
   {
      if(m == MOD_A) A_OnEntryFill(side);
      if(m == MOD_C) C_OnEntryFill();
   }
   else if(!PositionSelectByTicket((ulong)pid))      // fully closed
      Journal_OnClose(pid, m, trans.deal);
   GVFlush(true);
}

double OnTester()
{  // custom criterion for optimisation on TRAINING data only: net / equity DD, 0 if too few trades
   double trades = TesterStatistics(STAT_TRADES), dd = TesterStatistics(STAT_EQUITY_DD);
   if(trades < 30 || dd <= 0) return 0;
   return TesterStatistics(STAT_PROFIT) / dd;
}
