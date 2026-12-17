//+------------------------------------------------------------------+
//| KLineFileExporter.mq4 - read-only, file-based, per-tick exporter |
//| No trading functions, no network. Writes into MQL4/Files/<Folder>|
//|                                                                  |
//| Per symbol it writes:                                            |
//|   hist_<SYM>_<TF>.csv  candles: time,open,high,low,close,volume  |
//|   ticks_<SYM>.csv      one line per quote change: time,bid,ask   |
//|   ready_<SYM>.txt      written last: offset_seconds,digits,time  |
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
int      nextTry[];
int      attempts[];
long     tickCount = 0;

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
      double off = (double)(tc - TimeGMT());
      cachedOff = (int)(MathRound(off / 900.0) * 900.0);
     }
   return cachedOff;
  }

//+------------------------------------------------------------------+
int OnInit()
  {
   nsym = StringSplit(SymbolList, ',', base);
   ArrayResize(full, nsym);
   ArrayResize(ready, nsym);
   ArrayResize(fh, nsym);
   ArrayResize(lastBid, nsym);
   ArrayResize(lastAsk, nsym);
   ArrayResize(lastT, nsym);
   ArrayResize(nextTry, nsym);
   ArrayResize(attempts, nsym);
   for(int i = 0; i < nsym; i++)
     {
      StringTrimLeft(base[i]);
      StringTrimRight(base[i]);
      full[i]    = base[i] + SymbolSuffix;
      ready[i]   = false;
      fh[i]      = INVALID_HANDLE;
      lastBid[i] = 0;
      lastAsk[i] = 0;
      lastT[i]   = 0;
      nextTry[i] = 0;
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
      if(fh[i] != INVALID_HANDLE) FileClose(fh[i]);
  }

void OnTick() {}   // all work is done in OnTimer so every symbol is covered

//+------------------------------------------------------------------+
string CandleLine(string s, int tf, int i, int d)
  {
   return IntegerToString((long)iTime(s, tf, i)) + "," +
          DoubleToString(iOpen(s, tf, i), d) + "," +
          DoubleToString(iHigh(s, tf, i), d) + "," +
          DoubleToString(iLow(s, tf, i), d) + "," +
          DoubleToString(iClose(s, tf, i), d) + "," +
          IntegerToString((long)iVolume(s, tf, i)) + "\n";
  }

bool DumpHistory(int si)
  {
   string s = full[si];
   int d = (int)MarketInfo(s, MODE_DIGITS);

   // MT4 loads history lazily: ask for the deepest bar we want, then wait for it to arrive
   bool enough = true;
   for(int t = 0; t < ntf; t++)
     {
      ResetLastError();
      iTime(s, tfs[t], HistoryBars - 1);
      int have = iBars(s, tfs[t]);
      if(have < 2)
        {
         if(attempts[si] % 5 == 0)
            Print("Waiting for history: ", s, " ", tfn[t], " bars=", have, " err=", GetLastError());
         attempts[si]++;
         return false;
        }
      if(have < HistoryBars) enough = false;
     }
   if(!enough && attempts[si] < 10)
     {
      attempts[si]++;
      return false;                                 // give MT4 up to ~30 s to download more
     }

   for(int t = 0; t < ntf; t++)
     {
      int bars = MathMin(HistoryBars, iBars(s, tfs[t]));
      int h = FileOpen(P("hist_" + base[si] + "_" + tfn[t] + ".csv"), FILE_WRITE | FILE_TXT | FILE_ANSI);
      if(h == INVALID_HANDLE)
        {
         Print("Cannot open history file, error ", GetLastError(),
               ". Is MQL4\\Files\\", Folder, " there (symlink to your HDD folder)?");
         return false;
        }
      for(int i = bars - 1; i >= 0; i--)            // oldest to newest
         FileWriteString(h, CandleLine(s, tfs[t], i, d));
      FileClose(h);
     }

   // open (and truncate) the tick log, then announce readiness
   fh[si] = FileOpen(P("ticks_" + base[si] + ".csv"),
                     FILE_WRITE | FILE_TXT | FILE_ANSI | FILE_SHARE_READ | FILE_SHARE_WRITE);
   if(fh[si] == INVALID_HANDLE)
     {
      Print("Cannot open tick file, error ", GetLastError());
      return false;
     }
   lastBid[si] = MarketInfo(s, MODE_BID);
   lastAsk[si] = MarketInfo(s, MODE_ASK);
   lastT[si]   = (datetime)MarketInfo(s, MODE_TIME);

   int r = FileOpen(P("ready_" + base[si] + ".txt"), FILE_WRITE | FILE_TXT | FILE_ANSI);
   if(r == INVALID_HANDLE) return false;
   FileWriteString(r, IntegerToString(ServerOffset()) + "," + IntegerToString(d) + "," +
                      IntegerToString((long)TimeCurrent()) + "\n");
   FileClose(r);
   return true;
  }

//+------------------------------------------------------------------+
void OnTimer()
  {
   // 1) dump history for at most one not-yet-ready symbol per timer call
   for(int i = 0; i < nsym; i++)
     {
      if(ready[i] || GetTickCount() < nextTry[i]) continue;
      if(DumpHistory(i))
        {
         ready[i] = true;
         Print("Ready: ", base[i], " (M1 bars ", iBars(full[i], PERIOD_M1),
               ", H1 bars ", iBars(full[i], PERIOD_H1), ", D1 bars ", iBars(full[i], PERIOD_D1), ")");
        }
      else
         nextTry[i] = GetTickCount() + 3000;        // retry in 3 s
      break;
     }

   // 2) log every quote change
   for(int i = 0; i < nsym; i++)
     {
      if(!ready[i]) continue;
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