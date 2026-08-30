//+------------------------------------------------------------------+
//| ExecLab_v1.mq5 — execution-laboratory probe EA (fresh research)   |
//|                                                                   |
//| NOT a strategy. Reads a scenario file (Common\Files) and executes  |
//| scripted orders at predetermined SERVER-clock timestamps, logging  |
//| an event-level ledger (Common\Files) for Python<->MT5 parity.      |
//| Implements output/fresh_research/execution_lab/SPEC_semantics.json |
//| (ExecLabSpec-1.3) independently of the Python twin.                |
//|                                                                   |
//| Instrumentation (Phase 1B): global event sequence numbers, tick    |
//| time_msc, bid/ask/spread + stops/freeze level at every request,    |
//| raw OrderSend retcodes, scripted (logged) retries only, deal-level |
//| commission/swap, MFE/MAE, account margin mode, terminal build.     |
//| No bool inputs (tester ExpertParameters bool-flip quirk).          |
//+------------------------------------------------------------------+
#property copyright "ZGB fresh-research"
#property version   "1.00"
#property strict

input string InpScenarioFile = "exec_lab_scenarios.csv"; // in Common\Files
input string InpLedgerTag    = "run";                    // ledger file suffix
input int    InpMagicBase    = 90000;

#define MAXE 64

// ---- per-experiment state ----
int      g_n = 0;
string   e_id[MAXE], e_case[MAXE], e_action[MAXE], e_note[MAXE];
datetime e_trigger[MAXE], e_close[MAXE];
double   e_off[MAXE], e_vol[MAXE], e_slp[MAXE], e_tpp[MAXE], e_trail[MAXE], e_bep[MAXE];
// state: 0=waiting 1=pending-placed 2=filled 3=done
int      e_state[MAXE];
ulong    e_order[MAXE];          // pending order ticket
ulong    e_pos[MAXE];            // position ticket
double   e_fill[MAXE], e_mfe[MAXE], e_mae[MAXE];
int      e_beDone[MAXE];

int      g_led = INVALID_HANDLE;
long     g_seq = 0;
double   g_pt;

//---------------------------------------------------------------- utils
string TS(datetime t) { return TimeToString(t, TIME_DATE|TIME_SECONDS); }

void Led(string exp_id, string ecase, string ev, string kv)
{
   g_seq++;
   MqlTick tk;
   SymbolInfoTick(_Symbol, tk);
   double sp = (tk.ask - tk.bid) / g_pt;
   string row = exp_id + ";mt5;" + ecase + ";" + ev + ";" + (string)g_seq + ";" +
                TS(TimeCurrent()) + ";" + (string)tk.time_msc + ";" +
                DoubleToString(tk.bid, _Digits) + ";" + DoubleToString(tk.ask, _Digits) + ";" +
                DoubleToString(sp, 1) + ";" + kv;
   FileWriteString(g_led, row + "\n");
   FileFlush(g_led);
}

string RC(uint rc)
{
   switch(rc)
   {
      case TRADE_RETCODE_DONE: return "DONE";
      case TRADE_RETCODE_PLACED: return "PLACED";
      case TRADE_RETCODE_INVALID_VOLUME: return "INVALID_VOLUME";
      case TRADE_RETCODE_INVALID_PRICE: return "INVALID_PRICE";
      case TRADE_RETCODE_INVALID_STOPS: return "INVALID_STOPS";
      case TRADE_RETCODE_INVALID_FILL: return "INVALID_FILL";
      case TRADE_RETCODE_MARKET_CLOSED: return "MARKET_CLOSED";
      case TRADE_RETCODE_REQUOTE: return "REQUOTE";
      case TRADE_RETCODE_PRICE_CHANGED: return "PRICE_CHANGED";
      case TRADE_RETCODE_PRICE_OFF: return "OFF_QUOTES";
      case TRADE_RETCODE_FROZEN: return "FROZEN";
      default: return (string)rc;
   }
}

string Constraints()
{
   return "stops_level=" + (string)SymbolInfoInteger(_Symbol, SYMBOL_TRADE_STOPS_LEVEL) +
          "|freeze_level=" + (string)SymbolInfoInteger(_Symbol, SYMBOL_TRADE_FREEZE_LEVEL) +
          "|filling=" + (string)SymbolInfoInteger(_Symbol, SYMBOL_FILLING_MODE);
}

//---------------------------------------------------------------- init
int OnInit()
{
   g_pt = _Point;
   // ledger
   string lf = "exec_lab_ledger_mt5_" + InpLedgerTag + ".csv";
   g_led = FileOpen(lf, FILE_WRITE|FILE_TXT|FILE_ANSI|FILE_COMMON);
   if(g_led == INVALID_HANDLE) { Print("ExecLab: ledger open FAILED ", lf); return INIT_FAILED; }
   FileWriteString(g_led,
      "experiment_id;engine;case;event;seq;server_time;time_msc;bid;ask;spread_pts;kv\n");

   // scenarios
   int fh = FileOpen(InpScenarioFile, FILE_READ|FILE_TXT|FILE_ANSI|FILE_COMMON);
   if(fh == INVALID_HANDLE) { Print("ExecLab: scenario open FAILED"); return INIT_FAILED; }
   string header = FileReadString(fh);
   while(!FileIsEnding(fh) && g_n < MAXE)
   {
      string line = FileReadString(fh);
      if(StringLen(line) < 10) continue;
      string f[];
      if(StringSplit(line, ';', f) < 12) continue;
      int i = g_n;
      e_id[i]=f[0]; e_case[i]=f[1]; e_action[i]=f[2];
      e_trigger[i]=StringToTime(f[3]);
      e_off[i]=StringToDouble(f[4]); e_vol[i]=StringToDouble(f[5]);
      e_slp[i]=StringToDouble(f[6]); e_tpp[i]=StringToDouble(f[7]);
      e_trail[i]=StringToDouble(f[8]); e_bep[i]=StringToDouble(f[9]);
      e_close[i]=StringToTime(f[10]); e_note[i]=f[11];
      e_state[i]=0; e_order[i]=0; e_pos[i]=0; e_fill[i]=0;
      e_mfe[i]=-1e18; e_mae[i]=1e18; e_beDone[i]=0;
      g_n++;
   }
   FileClose(fh);

   long mode = AccountInfoInteger(ACCOUNT_MARGIN_MODE);
   Led("BOOT", "-", "INIT",
       "n_experiments=" + (string)g_n +
       "|account_margin_mode=" + (string)mode +           // 2 = hedging
       "|terminal_build=" + (string)TerminalInfoInteger(TERMINAL_BUILD) +
       "|symbol=" + _Symbol + "|digits=" + (string)_Digits +
       "|tick_size=" + DoubleToString(SymbolInfoDouble(_Symbol, SYMBOL_TRADE_TICK_SIZE), 5) +
       "|tick_value=" + DoubleToString(SymbolInfoDouble(_Symbol, SYMBOL_TRADE_TICK_VALUE), 5) +
       "|contract=" + DoubleToString(SymbolInfoDouble(_Symbol, SYMBOL_TRADE_CONTRACT_SIZE), 2) +
       "|vol_step=" + DoubleToString(SymbolInfoDouble(_Symbol, SYMBOL_VOLUME_STEP), 3) + "|" + Constraints());
   return INIT_SUCCEEDED;
}

void OnDeinit(const int reason)
{
   for(int i = 0; i < g_n; i++)
      if(e_state[i] != 3)
         Led(e_id[i], e_case[i], "UNRESOLVED", "state=" + (string)e_state[i]);
   Led("BOOT", "-", "DEINIT", "reason=" + (string)reason);
   if(g_led != INVALID_HANDLE) FileClose(g_led);
}

//---------------------------------------------------------------- order send with logging
bool SendLogged(int i, MqlTradeRequest &req, MqlTradeResult &res, string tag)
{
   Led(e_id[i], e_case[i], "REQUEST",
       tag + "|action=" + (string)req.action + "|type=" + (string)req.type +
       "|price=" + DoubleToString(req.price, _Digits) +
       "|sl=" + DoubleToString(req.sl, _Digits) + "|tp=" + DoubleToString(req.tp, _Digits) +
       "|vol=" + DoubleToString(req.volume, 3) + "|filling=" + (string)req.type_filling +
       "|" + Constraints());
   bool ok = OrderSend(req, res);
   Led(e_id[i], e_case[i], "RESULT",
       tag + "|retcode=" + RC(res.retcode) + "|deal=" + (string)res.deal +
       "|order=" + (string)res.order + "|fill_price=" + DoubleToString(res.price, _Digits) +
       "|vol=" + DoubleToString(res.volume, 3) + "|comment=" + res.comment);
   return ok && (res.retcode == TRADE_RETCODE_DONE || res.retcode == TRADE_RETCODE_PLACED);
}

void PlaceEntry(int i)
{
   MqlTick tk; SymbolInfoTick(_Symbol, tk);
   Led(e_id[i], e_case[i], "SIGNAL", "order_type=" + e_action[i] + "|note=" + e_note[i]);

   MqlTradeRequest rq; MqlTradeResult rs;
   ZeroMemory(rq); ZeroMemory(rs);
   rq.symbol = _Symbol; rq.magic = InpMagicBase + i; rq.comment = e_id[i];
   rq.volume = e_vol[i]; rq.deviation = 1000000; rq.type_time = ORDER_TIME_GTC;

   bool isBuy = (StringFind(e_action[i], "buy") >= 0 || e_action[i] == "market_buy");
   double slo = e_slp[i] * g_pt, tpo = e_tpp[i] * g_pt, off = e_off[i] * g_pt;

   if(e_action[i] == "market_buy" || e_action[i] == "market_sell")
   {
      rq.action = TRADE_ACTION_DEAL;
      rq.type = isBuy ? ORDER_TYPE_BUY : ORDER_TYPE_SELL;
      rq.price = isBuy ? tk.ask : tk.bid;
      rq.type_filling = ORDER_FILLING_IOC;
      double base = rq.price;
      if(e_slp[i] > 0) rq.sl = isBuy ? base - slo : base + slo;
      if(e_tpp[i] > 0) rq.tp = isBuy ? base + tpo : base - tpo;
      if(!SendLogged(i, rq, rs, "entry"))
      {
         // scripted retry: only for volume normalization case (16)
         if(rs.retcode == TRADE_RETCODE_INVALID_VOLUME)
         {
            double step = SymbolInfoDouble(_Symbol, SYMBOL_VOLUME_STEP);
            rq.volume = MathFloor(e_vol[i] / step) * step;
            Led(e_id[i], e_case[i], "RETRY", "reason=INVALID_VOLUME|new_vol=" + DoubleToString(rq.volume, 3));
            if(!SendLogged(i, rq, rs, "entry_retry")) { e_state[i] = 3; return; }
         }
         else { e_state[i] = 3; return; }
      }
      e_state[i] = 2;                        // deal fills sync in tester
      e_fill[i] = rs.price;
   }
   else
   {
      rq.action = TRADE_ACTION_PENDING;
      rq.type_filling = ORDER_FILLING_RETURN;
      double px = 0;
      if(e_action[i] == "buy_stop")   { rq.type = ORDER_TYPE_BUY_STOP;   px = tk.ask + off; }
      if(e_action[i] == "sell_stop")  { rq.type = ORDER_TYPE_SELL_STOP;  px = tk.bid - off; }
      if(e_action[i] == "buy_limit")  { rq.type = ORDER_TYPE_BUY_LIMIT;  px = tk.ask - off; }
      if(e_action[i] == "sell_limit") { rq.type = ORDER_TYPE_SELL_LIMIT; px = tk.bid + off; }
      rq.price = px;                          // deliberately NOT normalized (case 15 probes broker rounding)
      if(e_slp[i] > 0) rq.sl = isBuy ? px - slo : px + slo;
      if(e_tpp[i] > 0) rq.tp = isBuy ? px + tpo : px - tpo;
      if(!SendLogged(i, rq, rs, "pending"))
      {
         if(rs.retcode == TRADE_RETCODE_INVALID_PRICE || rs.retcode == TRADE_RETCODE_INVALID_STOPS)
         {
            double ts_ = SymbolInfoDouble(_Symbol, SYMBOL_TRADE_TICK_SIZE);
            rq.price = MathRound(px / ts_) * ts_;
            if(rq.sl > 0) rq.sl = MathRound(rq.sl / ts_) * ts_;
            if(rq.tp > 0) rq.tp = MathRound(rq.tp / ts_) * ts_;
            Led(e_id[i], e_case[i], "RETRY", "reason=" + RC(rs.retcode) +
                "|new_price=" + DoubleToString(rq.price, _Digits));
            if(!SendLogged(i, rq, rs, "pending_retry")) { e_state[i] = 3; return; }
         }
         else if(rs.retcode == TRADE_RETCODE_INVALID_FILL)
         {
            rq.type_filling = ORDER_FILLING_IOC;
            Led(e_id[i], e_case[i], "RETRY", "reason=INVALID_FILL|filling=IOC");
            if(!SendLogged(i, rq, rs, "pending_retry")) { e_state[i] = 3; return; }
         }
         else { e_state[i] = 3; return; }
      }
      e_state[i] = 1;
      e_order[i] = rs.order;
   }
}

//---------------------------------------------------------------- position helpers
bool FindPos(int i, ulong &ticket, double &vol, double &open_px, double &cur_sl, long &ptype)
{
   for(int p = PositionsTotal() - 1; p >= 0; p--)
   {
      ulong tk = PositionGetTicket(p);
      if(tk > 0 && PositionGetInteger(POSITION_MAGIC) == InpMagicBase + i)
      {
         ticket = tk; vol = PositionGetDouble(POSITION_VOLUME);
         open_px = PositionGetDouble(POSITION_PRICE_OPEN);
         cur_sl = PositionGetDouble(POSITION_SL);
         ptype = PositionGetInteger(POSITION_TYPE);
         return true;
      }
   }
   return false;
}

void ModifySL(int i, ulong ticket, double new_sl, string why)
{
   MqlTradeRequest rq; MqlTradeResult rs;
   ZeroMemory(rq); ZeroMemory(rs);
   rq.action = TRADE_ACTION_SLTP; rq.symbol = _Symbol; rq.position = ticket;
   rq.sl = NormalizeDouble(new_sl, _Digits);
   rq.tp = PositionGetDouble(POSITION_TP);
   Led(e_id[i], e_case[i], "MODIFY_REQUEST",
       why + "|new_sl=" + DoubleToString(rq.sl, _Digits) + "|" + Constraints());
   OrderSend(rq, rs);
   Led(e_id[i], e_case[i], "MODIFY_RESULT", why + "|retcode=" + RC(rs.retcode));
}

//---------------------------------------------------------------- tick
void OnTick()
{
   datetime now = TimeCurrent();
   MqlTick tk; SymbolInfoTick(_Symbol, tk);

   for(int i = 0; i < g_n; i++)
   {
      if(e_state[i] == 3) continue;

      if(e_state[i] == 0 && now >= e_trigger[i])
      { PlaceEntry(i); continue; }   // spec 1.3: no management on the entry tick

      // pending -> filled?
      if(e_state[i] == 1)
      {
         if(!OrderSelect(e_order[i]))       // vanished from live orders => filled or removed
         {
            ulong pt_; double v_, op_, sl_; long pty_;
            if(FindPos(i, pt_, v_, op_, sl_, pty_))
            {
               e_state[i] = 2; e_pos[i] = pt_; e_fill[i] = op_;
               Led(e_id[i], e_case[i], "PENDING_FILLED",
                   "fill_price=" + DoubleToString(op_, _Digits));
               continue;             // spec 1.3: no management on the fill-detect tick
            }
         }
      }

      if(e_state[i] == 2)
      {
         ulong pt_; double v_, op_, sl_; long pty_;
         if(!FindPos(i, pt_, v_, op_, sl_, pty_))
         {
            // position gone -> closed by SL/TP; OnTradeTransaction logged the deal
            e_state[i] = 3;
            Led(e_id[i], e_case[i], "POSITION_GONE",
                "mfe_pts=" + DoubleToString(e_mfe[i], 1) + "|mae_pts=" + DoubleToString(e_mae[i], 1));
            continue;
         }
         bool isLong = (pty_ == POSITION_TYPE_BUY);
         double q = isLong ? tk.bid : tk.ask;
         double prof = (isLong ? q - op_ : op_ - q) / g_pt;
         if(prof > e_mfe[i]) e_mfe[i] = prof;
         if(prof < e_mae[i]) e_mae[i] = prof;

         // break-even (once)
         if(e_bep[i] > 0 && e_beDone[i] == 0 && prof >= e_bep[i])
         { e_beDone[i] = 1; ModifySL(i, pt_, op_, "break_even"); }

         // trailing (min step 10pt per spec)
         if(e_trail[i] > 0)
         {
            double cand = isLong ? q - e_trail[i] * g_pt : q + e_trail[i] * g_pt;
            cand = NormalizeDouble(cand, _Digits);
            bool better = (sl_ == 0) ||
                          (isLong  && cand >= sl_ + 10 * g_pt) ||
                          (!isLong && cand <= sl_ - 10 * g_pt);
            if(better) ModifySL(i, pt_, cand, "trail");
         }

         // timed close
         if(now >= e_close[i])
         {
            MqlTradeRequest rq; MqlTradeResult rs;
            ZeroMemory(rq); ZeroMemory(rs);
            rq.action = TRADE_ACTION_DEAL; rq.symbol = _Symbol; rq.position = pt_;
            rq.volume = v_; rq.deviation = 1000000; rq.type_filling = ORDER_FILLING_IOC;
            rq.type = isLong ? ORDER_TYPE_SELL : ORDER_TYPE_BUY;
            rq.price = isLong ? tk.bid : tk.ask;
            rq.magic = InpMagicBase + i; rq.comment = e_id[i] + "_timed";
            SendLogged(i, rq, rs, "timed_close");
            e_state[i] = 3;
            Led(e_id[i], e_case[i], "TIMED_CLOSE_DONE",
                "mfe_pts=" + DoubleToString(e_mfe[i], 1) + "|mae_pts=" + DoubleToString(e_mae[i], 1));
         }
      }

      // pending never filled by close time -> delete
      if(e_state[i] == 1 && now >= e_close[i])
      {
         MqlTradeRequest rq; MqlTradeResult rs;
         ZeroMemory(rq); ZeroMemory(rs);
         rq.action = TRADE_ACTION_REMOVE; rq.order = e_order[i];
         SendLogged(i, rq, rs, "pending_delete");
         e_state[i] = 3;
         Led(e_id[i], e_case[i], "PENDING_DELETED", "");
      }
   }
}

//---------------------------------------------------------------- transactions
void OnTradeTransaction(const MqlTradeTransaction &trans,
                        const MqlTradeRequest &request,
                        const MqlTradeResult &result)
{
   if(trans.type != TRADE_TRANSACTION_DEAL_ADD) return;
   if(!HistoryDealSelect(trans.deal)) return;
   long magic = HistoryDealGetInteger(trans.deal, DEAL_MAGIC);
   int i = (int)(magic - InpMagicBase);
   if(i < 0 || i >= g_n) return;
   long entry = HistoryDealGetInteger(trans.deal, DEAL_ENTRY);
   long reason = HistoryDealGetInteger(trans.deal, DEAL_REASON);
   string rs_ = (reason == DEAL_REASON_SL ? "SL" : reason == DEAL_REASON_TP ? "TP" :
                 reason == DEAL_REASON_EXPERT ? "EXPERT" : (string)reason);
   Led(e_id[i], e_case[i], entry == DEAL_ENTRY_IN ? "DEAL_IN" : "DEAL_OUT",
       "deal=" + (string)trans.deal +
       "|reason=" + rs_ +
       "|price=" + DoubleToString(HistoryDealGetDouble(trans.deal, DEAL_PRICE), _Digits) +
       "|vol=" + DoubleToString(HistoryDealGetDouble(trans.deal, DEAL_VOLUME), 3) +
       "|profit=" + DoubleToString(HistoryDealGetDouble(trans.deal, DEAL_PROFIT), 2) +
       "|swap=" + DoubleToString(HistoryDealGetDouble(trans.deal, DEAL_SWAP), 2) +
       "|commission=" + DoubleToString(HistoryDealGetDouble(trans.deal, DEAL_COMMISSION), 2) +
       "|deal_time_msc=" + (string)HistoryDealGetInteger(trans.deal, DEAL_TIME_MSC));
   if(entry == DEAL_ENTRY_IN && e_state[i] <= 2) { e_state[i] = 2; e_fill[i] = HistoryDealGetDouble(trans.deal, DEAL_PRICE); }
}
