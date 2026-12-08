//+------------------------------------------------------------------+
//| Exec.mqh — order & position manager (the only file that trades)   |
//| SPEC: docs/mste/ARCHITECTURE.md §3, RISK-MODEL.md §3              |
//+------------------------------------------------------------------+

string RC(uint rc)
{
   switch(rc)
   {
      case TRADE_RETCODE_DONE:          return "DONE";
      case TRADE_RETCODE_PLACED:        return "PLACED";
      case TRADE_RETCODE_REQUOTE:       return "REQUOTE";
      case TRADE_RETCODE_REJECT:        return "REJECT";
      case TRADE_RETCODE_INVALID_VOLUME:return "INVALID_VOLUME";
      case TRADE_RETCODE_INVALID_PRICE: return "INVALID_PRICE";
      case TRADE_RETCODE_INVALID_STOPS: return "INVALID_STOPS";
      case TRADE_RETCODE_INVALID_FILL:  return "INVALID_FILL";
      case TRADE_RETCODE_MARKET_CLOSED: return "MARKET_CLOSED";
      case TRADE_RETCODE_NO_MONEY:      return "NO_MONEY";
      case TRADE_RETCODE_PRICE_OFF:     return "PRICE_OFF";
      case TRADE_RETCODE_FROZEN:        return "FROZEN";
      case TRADE_RETCODE_LIMIT_ORDERS:  return "LIMIT_ORDERS";
      case TRADE_RETCODE_LIMIT_VOLUME:  return "LIMIT_VOLUME";
      case TRADE_RETCODE_CLIENT_DISABLES_AT: return "ALGO_DISABLED";
      default: return (string)rc;
   }
}

bool RcOK(uint rc) { return rc == TRADE_RETCODE_DONE || rc == TRADE_RETCODE_PLACED || rc == TRADE_RETCODE_DONE_PARTIAL; }

//------------------------------------------------------------- inventory
// count MSTE positions. module 0 = any MSTE module; sym "" = any symbol; side 0 = any side
int CountPositions(int module, string sym, int side)
{
   int n = 0;
   for(int i = PositionsTotal() - 1; i >= 0; i--)
   {
      ulong tk = PositionGetTicket(i);
      if(tk == 0) continue;
      int m = MagicMod(PositionGetInteger(POSITION_MAGIC));
      if(m == 0 || (module != 0 && m != module)) continue;
      if(sym != "" && PositionGetString(POSITION_SYMBOL) != sym) continue;
      int s = PositionGetInteger(POSITION_TYPE) == POSITION_TYPE_BUY ? 1 : -1;
      if(side != 0 && s != side) continue;
      n++;
   }
   return n;
}

int CountOrders(int module, string sym, int side)
{
   int n = 0;
   for(int i = OrdersTotal() - 1; i >= 0; i--)
   {
      ulong tk = OrderGetTicket(i);
      if(tk == 0) continue;
      int m = MagicMod(OrderGetInteger(ORDER_MAGIC));
      if(m == 0 || (module != 0 && m != module)) continue;
      if(sym != "" && OrderGetString(ORDER_SYMBOL) != sym) continue;
      long t = OrderGetInteger(ORDER_TYPE);
      int s = (t == ORDER_TYPE_BUY_STOP || t == ORDER_TYPE_BUY_LIMIT || t == ORDER_TYPE_BUY) ? 1 : -1;
      if(side != 0 && s != side) continue;
      n++;
   }
   return n;
}

// any position on symbol not owned by MSTE (netting single-owner rule needs this)
int CountForeignPositions(string sym)
{
   int n = 0;
   for(int i = PositionsTotal() - 1; i >= 0; i--)
   {
      ulong tk = PositionGetTicket(i);
      if(tk == 0) continue;
      if(PositionGetString(POSITION_SYMBOL) != sym) continue;
      if(MagicMod(PositionGetInteger(POSITION_MAGIC)) == 0) n++;
   }
   return n;
}

//------------------------------------------------------------- send entry
bool Exec_Send(Proposal &p, double lots, double risk)
{
   MqlTradeRequest rq; MqlTradeResult rs;
   ZeroMemory(rq); ZeroMemory(rs);
   rq.symbol    = g_sym;
   rq.magic     = ModMagic(p.module);
   rq.volume    = lots;
   rq.sl        = NormPrice(p.sl);
   rq.tp        = p.tp > 0 ? NormPrice(p.tp) : 0;
   rq.deviation = (ulong)(p.module == MOD_C ? InpC_MaxSlipPts : InpAB_MaxSlipPts);
   rq.comment   = StringFormat("MSTE_%s", g_modName[p.module]);
   if(p.otype == 0)
   {
      rq.action = TRADE_ACTION_DEAL;
      rq.type   = p.side > 0 ? ORDER_TYPE_BUY : ORDER_TYPE_SELL;
      rq.price  = p.side > 0 ? Ask() : Bid();
      rq.type_filling = MarketFilling();
   }
   else
   {
      rq.action = TRADE_ACTION_PENDING;
      if(p.otype == 1) rq.type = p.side > 0 ? ORDER_TYPE_BUY_STOP : ORDER_TYPE_SELL_STOP;
      else             rq.type = p.side > 0 ? ORDER_TYPE_BUY_LIMIT : ORDER_TYPE_SELL_LIMIT;
      rq.price  = NormPrice(p.price);
      rq.type_time = ORDER_TIME_GTC;           // EA deletes at p.expiry (broker expiry not relied on)
      rq.type_filling = ORDER_FILLING_RETURN;
   }
   Log(p.module, "REQUEST", p.side, rq.price, rq.sl, rq.tp, lots, risk, 0, p.reason,
       "otype=" + (string)p.otype + "|spread_pts=" + (string)SpreadPts());
   bool ok = OrderSend(rq, rs);
   if(!RcOK(rs.retcode) && rs.retcode == TRADE_RETCODE_INVALID_FILL)
   {  // single deterministic retry with the other filling policy
      rq.type_filling = (rq.type_filling == ORDER_FILLING_RETURN) ? MarketFilling() : ORDER_FILLING_RETURN;
      Log(p.module, "RETRY", p.side, rq.price, rq.sl, rq.tp, lots, risk, rs.retcode, "INVALID_FILL", "");
      ZeroMemory(rs);
      ok = OrderSend(rq, rs);
   }
   Log(p.module, RcOK(rs.retcode) ? "RESULT" : "ERROR", p.side, rs.price, rq.sl, rq.tp, rs.volume, risk,
       rs.retcode, RC(rs.retcode), "order=" + (string)rs.order + "|deal=" + (string)rs.deal +
       (p.otype == 0 && rs.price > 0 ? "|slip_pts=" + DoubleToString(MathAbs(rs.price - rq.price) / g_pt, 1) : ""));
   if(!ok || !RcOK(rs.retcode)) return false;
   // position identifier == ticket of the opening order (market and pending alike)
   string k = "P" + (string)rs.order;
   GVSet(k + "_sl", rq.sl);
   GVSet(k + "_risk", risk);
   GVSet(k + "_reg", RegimeCode());
   if(p.otype != 0) GVSet(k + "_exp", (double)p.expiry);
   g_lastSignal = TimeToString(TimeCurrent(), TIME_DATE | TIME_MINUTES) + " " + g_modName[p.module] + " " +
                  SideStr(p.side) + " " + p.reason;
   return true;
}

//------------------------------------------------------------- close / modify / delete
bool Exec_ClosePosition(ulong ticket, string why)
{
   if(!PositionSelectByTicket(ticket)) return false;
   int m = MagicMod(PositionGetInteger(POSITION_MAGIC));
   if(m == 0) return false;                                   // never touch foreign positions
   string sym = PositionGetString(POSITION_SYMBOL);
   long   pid = PositionGetInteger(POSITION_IDENTIFIER);
   int side   = PositionGetInteger(POSITION_TYPE) == POSITION_TYPE_BUY ? 1 : -1;
   MqlTradeRequest rq; MqlTradeResult rs;
   ZeroMemory(rq); ZeroMemory(rs);
   rq.action   = TRADE_ACTION_DEAL;
   rq.symbol   = sym;
   rq.position = ticket;
   rq.magic    = PositionGetInteger(POSITION_MAGIC);
   rq.volume   = PositionGetDouble(POSITION_VOLUME);
   rq.type     = side > 0 ? ORDER_TYPE_SELL : ORDER_TYPE_BUY;
   rq.price    = side > 0 ? SymbolInfoDouble(sym, SYMBOL_BID) : SymbolInfoDouble(sym, SYMBOL_ASK);
   rq.deviation = 1000;
   long fm = SymbolInfoInteger(sym, SYMBOL_FILLING_MODE);
   rq.type_filling = ((fm & SYMBOL_FILLING_IOC) == SYMBOL_FILLING_IOC) ? ORDER_FILLING_IOC :
                     ((fm & SYMBOL_FILLING_FOK) == SYMBOL_FILLING_FOK) ? ORDER_FILLING_FOK : ORDER_FILLING_RETURN;
   rq.comment  = "MSTE_close_" + why;
   SetCloseReason(pid, why);
   bool ok = OrderSend(rq, rs);
   Log(m, RcOK(rs.retcode) ? "CLOSE" : "ERROR", side, rs.price, 0, 0, rq.volume, 0, rs.retcode, why,
       "ticket=" + (string)ticket + "|rc=" + RC(rs.retcode));
   return ok && RcOK(rs.retcode);
}

bool Exec_ModifySL(ulong ticket, double newSL, string why)
{
   if(!PositionSelectByTicket(ticket)) return false;
   int m    = MagicMod(PositionGetInteger(POSITION_MAGIC));
   int side = PositionGetInteger(POSITION_TYPE) == POSITION_TYPE_BUY ? 1 : -1;
   double cur = PositionGetDouble(POSITION_SL);
   double tp  = PositionGetDouble(POSITION_TP);
   newSL = NormPrice(newSL);
   // stops only ever move in the trade's favour (RISK-MODEL §4)
   if(cur > 0 && ((side > 0 && newSL <= cur + g_tick / 2) || (side < 0 && newSL >= cur - g_tick / 2))) return false;
   string w;
   if(!StopsOK(side, 0, 0, newSL, 0, w)) return false;       // too close to market right now: try later
   MqlTradeRequest rq; MqlTradeResult rs;
   ZeroMemory(rq); ZeroMemory(rs);
   rq.action   = TRADE_ACTION_SLTP;
   rq.symbol   = g_sym;
   rq.position = ticket;
   rq.sl       = newSL;
   rq.tp       = tp;
   rq.magic    = PositionGetInteger(POSITION_MAGIC);
   bool ok = OrderSend(rq, rs);
   Log(m, RcOK(rs.retcode) ? "MODIFY" : "ERROR", side, 0, newSL, tp, 0, 0, rs.retcode, why,
       "ticket=" + (string)ticket + "|old_sl=" + DoubleToString(cur, g_digits));
   return ok && RcOK(rs.retcode);
}

bool Exec_DeleteOrder(ulong ticket, string why)
{
   if(!OrderSelect(ticket)) return false;
   int m = MagicMod(OrderGetInteger(ORDER_MAGIC));
   if(m == 0) return false;
   MqlTradeRequest rq; MqlTradeResult rs;
   ZeroMemory(rq); ZeroMemory(rs);
   rq.action = TRADE_ACTION_REMOVE;
   rq.order  = ticket;
   bool ok = OrderSend(rq, rs);
   Log(m, RcOK(rs.retcode) ? "DELETE" : "ERROR", 0, OrderGetDouble(ORDER_PRICE_OPEN), 0, 0, 0, 0,
       rs.retcode, why, "order=" + (string)ticket);
   if(ok && RcOK(rs.retcode)) { string k = "P" + (string)ticket; GVDel(k + "_sl"); GVDel(k + "_risk"); GVDel(k + "_reg"); GVDel(k + "_exp"); }
   return ok && RcOK(rs.retcode);
}

// sym "" = all symbols; module 0 = all MSTE modules; skipModule excluded (e.g. B when holding weekend)
int Exec_CloseAll(int module, string sym, string why, int skipModule = 0)
{
   int n = 0;
   for(int i = PositionsTotal() - 1; i >= 0; i--)
   {
      ulong tk = PositionGetTicket(i);
      if(tk == 0) continue;
      int m = MagicMod(PositionGetInteger(POSITION_MAGIC));
      if(m == 0 || m == skipModule || (module != 0 && m != module)) continue;
      if(sym != "" && PositionGetString(POSITION_SYMBOL) != sym) continue;
      if(Exec_ClosePosition(tk, why)) n++;
   }
   return n;
}

int Exec_DeleteAll(int module, string sym, string why, int side = 0)
{
   int n = 0;
   for(int i = OrdersTotal() - 1; i >= 0; i--)
   {
      ulong tk = OrderGetTicket(i);
      if(tk == 0) continue;
      int m = MagicMod(OrderGetInteger(ORDER_MAGIC));
      if(m == 0 || (module != 0 && m != module)) continue;
      if(sym != "" && OrderGetString(ORDER_SYMBOL) != sym) continue;
      if(side != 0)
      {
         long t = OrderGetInteger(ORDER_TYPE);
         int s = (t == ORDER_TYPE_BUY_STOP || t == ORDER_TYPE_BUY_LIMIT) ? 1 : -1;
         if(s != side) continue;
      }
      if(Exec_DeleteOrder(tk, why)) n++;
   }
   return n;
}

// position helpers for module managers ------------------------------------------------
double InitialStop(long posId, double fallback) { return GVGet("P" + (string)posId + "_sl", fallback); }
