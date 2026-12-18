//+------------------------------------------------------------------+
//| KLineFileExporter.mq4 - read-only, file-based, per-tick exporter |
//| No trading functions, no network. Writes into MQL4/Files/<Folder>|
//|                                                                  |
//| Per symbol it writes:                                            |
//|   hist_<SYM>_<TF>.csv  candles: time,open,high,low,close,volume  |
//|   ticks_<SYM>.csv      one line per quote change: time,bid,ask   |
//|   ready_<SYM>.txt      published after each history snapshot  |
//| Times are broker SERVER time; the offset to UTC is in ready_*.   |
//+------------------------------------------------------------------+
#property strict

input string SymbolList  = "EURUSD,GBPUSD,AUDUSD,USDJPY,EURJPY,GBPJPY,GBPCHF,US30";
input string SymbolSuffix = "";        // e.g. ".a" if Alpari names them EURUSD.a
input int    HistoryBars = 5000;       // bars per symbol per timeframe
input int    PollMs      = 20;         // how often quotes are checked
input int    ServerOffsetHours = 99;   // 99 = auto; or broker server UTC offset (e.g. 2 or 3)
input string Folder      = "kline";    // sub-folder of MQL4/Files (symlink to your HDD folder)

string base[];
string full[];
int    nsym = 0;
int    tfs[] = {PERIOD_M1, PERIOD_M5, PERIOD_M15, PERIOD_H1, PERIOD_H4, PERIOD_D1};
string tfn[] = {"M1", "M5", "M15", "H1", "H4", "D1"};
int    ntf = 6;

bool     ready[];
int      fh[];
double   lastBid[];
double   lastAsk[];
datetime lastT[];
uint     lastTryMs[];
const uint RetryDelayMs = 3000;
int      attempts[];
bool     repair[];
string   tickSession;

datetime lastTC = 0;
int      cachedOff = 0;

//+------------------------------------------------------------------+
string P(string name) { return Folder + "\\" + name; }

int ServerOffset()
  {
   if(ServerOffsetHours != 99)
      return ServerOffsetHours * 3600;
   datetime tc = TimeCurrent();
   if(tc != lastTC)
     {
      lastTC = tc;
      long off = (long)tc - (long)TimeGMT();
      cachedOff = (int)(MathRound(off / 900.0) * 900.0);
     }
   return cachedOff;
  }

//+------------------------------------------------------------------+
int OnInit()
  {
   nsym = StringSplit(SymbolList, StringGetCharacter(",", 0), base);
   ArrayResize(full, nsym);
   ArrayResize(ready, nsym);
   ArrayResize(fh, nsym);
   ArrayResize(repair, nsym);
   tickSession = IntegerToString((long)TimeLocal()) + "-" + IntegerToString((long)GetTickCount());
   ArrayResize(lastBid, nsym);
   ArrayResize(lastAsk, nsym);
   ArrayResize(lastT, nsym);
   ArrayResize(lastTryMs, nsym);
   ArrayResize(attempts, nsym);
   for(int i = 0; i < nsym; i++)
     {
      StringTrimLeft(base[i]);
      StringTrimRight(base[i]);
      full[i]    = base[i] + SymbolSuffix;
      ready[i]   = false;
      repair[i]  = false;
      fh[i]      = INVALID_HANDLE;
      lastBid[i] = 0;
      lastAsk[i] = 0;
      lastT[i]   = 0;
      lastTryMs[i] = 0;
      attempts[i] = 0;
      FileDelete(P("ready_" + base[i] + ".txt"));   // tells readers "restarting"
      if(!SymbolSelect(full[i], true))
         Print("WARNING: symbol not found at broker: ", full[i], " (check name/suffix in Market Watch)");
     }
   EventSetMillisecondTimer(PollMs);
   Print("KLineFileExporter started, ", nsym, " symbols -> MQL4\\Files\\", Folder);
   return(INIT_SUCCEEDED);
  }

void OnDeinit(const int reason)
  {
   EventKillTimer();
   for(int i = 0; i < nsym; i++)
     {
      FileDelete(P("ready_" + base[i] + ".txt"));
      if(fh[i] != INVALID_HANDLE) FileClose(fh[i]);
     }
  }

void OnTick() {}   // all work is done in OnTimer so every symbol is covered

//+------------------------------------------------------------------+
string CandleLine(const MqlRates &bar, int digits)
  {
   return IntegerToString((long)bar.time) + "," +
          DoubleToString(bar.open, digits) + "," +
          DoubleToString(bar.high, digits) + "," +
          DoubleToString(bar.low, digits) + "," +
          DoubleToString(bar.close, digits) + "," +
          IntegerToString(bar.tick_volume) + "\n";
  }

bool DumpHistory(int si)
  {
   string s = full[si];
   int digits = (int)MarketInfo(s, MODE_DIGITS);
   datetime quoteTime = (datetime)MarketInfo(s, MODE_TIME);
   double bid = MarketInfo(s, MODE_BID);
   double ask = MarketInfo(s, MODE_ASK);
   if(quoteTime == 0 || bid == 0 || ask == 0) return false;

   string marker = P("ready_" + base[si] + ".txt");
   MqlRates rates[];
   ArraySetAsSeries(rates, false);
   int requested = (int)MathMin(HistoryBars, TerminalInfoInteger(TERMINAL_MAXBARS));
   for(int t = 0; t < ntf; t++)
     {
      // CopyRates requests data from the broker if the local series is still loading.
      ENUM_TIMEFRAMES period = (ENUM_TIMEFRAMES)tfs[t];
      int bars = CopyRates(s, period, 0, requested, rates);
      if(bars < 2 && attempts[si] >= 10)
        {
         int available = (int)MathMin(requested, iBars(s, tfs[t]));
         if(available >= 2) bars = CopyRates(s, period, 0, available, rates);
        }
      long seconds = tfs[t] * 60;
      long quoteSeconds = (long)quoteTime;
      datetime currentBar = (datetime)(quoteSeconds - quoteSeconds % seconds);
      if(bars < 2 || rates[bars - 1].time < currentBar || (bars < requested && attempts[si] < 10))
        {
         if(attempts[si] % 5 == 0)
            Print("Waiting for history: ", s, " ", tfn[t], " bars=", bars, " err=", GetLastError());
         return false;
        }
      string name = P("hist_" + base[si] + "_" + tfn[t] + ".csv");
      int h = FileOpen(name + ".tmp", FILE_WRITE | FILE_TXT | FILE_ANSI);
      if(h == INVALID_HANDLE) return false;
      bool written = true;
      for(int i = 0; i < bars; i++)
         if(FileWriteString(h, CandleLine(rates[i], digits)) == 0)
           { written = false; break; }
      FileClose(h);
      if(!written) return false;
     }

   // Keep the existing quote recording on a broker reconnect. A new EA session
   // starts a new log, as before. The marker records the snapshot's log boundary.
   if(fh[si] == INVALID_HANDLE)
      fh[si] = FileOpen(P("ticks_" + base[si] + ".csv"),
                        FILE_WRITE | FILE_TXT | FILE_ANSI | FILE_SHARE_READ | FILE_SHARE_WRITE);
   if(fh[si] == INVALID_HANDLE) return false;

   int r = FileOpen(marker + ".tmp", FILE_WRITE | FILE_TXT | FILE_ANSI);
   if(r == INVALID_HANDLE) return false;
   uint written = FileWriteString(r,
      IntegerToString(ServerOffset()) + "," + IntegerToString(digits) + "," +
      IntegerToString((long)TimeCurrent()) + "," + tickSession + "," +
      IntegerToString((long)FileTell(fh[si])) + "," +
      DoubleToString(bid, digits) + "," + DoubleToString(ask, digits) + "," +
      IntegerToString((long)quoteTime) + "\n");
   FileClose(r);
   if(written == 0 || !IsConnected()) return false;

   // An absent marker keeps readers from loading a partly published snapshot.
   if(FileIsExist(marker) && !FileDelete(marker)) return false;
   for(int t = 0; t < ntf; t++)
     {
      string name = P("hist_" + base[si] + "_" + tfn[t] + ".csv");
      if(!FileMove(name + ".tmp", 0, name, FILE_REWRITE)) return false;
     }
   if(!FileMove(marker + ".tmp", 0, marker, FILE_REWRITE)) return false;

   lastBid[si] = bid;
   lastAsk[si] = ask;
   lastT[si] = quoteTime;
   return true;
  }

//+------------------------------------------------------------------+
void OnTimer()
  {
   if(!IsConnected())
     {
      for(int i = 0; i < nsym; i++)
         if(ready[i] && !repair[i])
           {
            repair[i] = true;
            attempts[i] = 0;
            FileDelete(P("ready_" + base[i] + ".txt"));
           }
      return;
     }

   // A quote gap can also happen without catching a disconnected timer pass.
   // Rebuild at most one symbol per pass, after that symbol has a fresh quote.
   for(int i = 0; i < nsym; i++)
     {
      datetime t = (datetime)MarketInfo(full[i], MODE_TIME);
      if(ready[i] && !repair[i] && (long)t / 60 - (long)lastT[i] / 60 > 1)
        {
         repair[i] = true;
         attempts[i] = 0;
         FileDelete(P("ready_" + base[i] + ".txt"));
        }
     }
   for(int i = 0; i < nsym; i++)
     {
      if(ready[i] && !repair[i]) continue;
      // Elapsed unsigned ticks remain valid when the counter wraps.
      uint elapsed = GetTickCount() - lastTryMs[i];
      if(attempts[i] > 0 && elapsed < RetryDelayMs) continue;
      if(repair[i] && (datetime)MarketInfo(full[i], MODE_TIME) == lastT[i]) continue;
      if(DumpHistory(i))
        {
         ready[i] = true;
         repair[i] = false;
         attempts[i] = 0;
         Print("History ready: ", base[i]);
        }
      else
        {
         attempts[i]++;
         lastTryMs[i] = GetTickCount();
        }
      break;
     }

   for(int i = 0; i < nsym; i++)
     {
      if(!ready[i] || repair[i]) continue;
      string s = full[i];
      double bid = MarketInfo(s, MODE_BID);
      double ask = MarketInfo(s, MODE_ASK);
      datetime t = (datetime)MarketInfo(s, MODE_TIME);
      if(bid == lastBid[i] && ask == lastAsk[i] && t == lastT[i]) continue;
      lastBid[i] = bid;
      lastAsk[i] = ask;
      lastT[i]   = t;
      int d = (int)MarketInfo(s, MODE_DIGITS);
      FileWriteString(fh[i], IntegerToString((long)t) + "," + DoubleToString(bid, d) + "," +
                             DoubleToString(ask, d) + "\n");
      FileFlush(fh[i]);
     }
  }