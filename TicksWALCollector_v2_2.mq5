//+------------------------------------------------------------------+
//|                         TicksWALCollector_v2_2.mq5                |
//| Projeto Ticks - coletor MT5/B3 com WAL 2.2                       |
//|                                                                  |
//| Principais propriedades:                                         |
//| - arquivos criados somente quando existe dado para gravar;       |
//| - fechamento dos WALs quando o simbolo fica inativo;             |
//| - ticks particionados pela hora de exchange_time_msc;            |
//| - recuperacao/truncamento seguro da cauda antes de append;        |
//| - session_id com simbolo e ChartID;                               |
//| - captura em lote explicitamente registrada;                     |
//| - metadados de sessao SESS dentro de cada WAL.                    |
//|                                                                  |
//| NAO EXECUTA ORDENS.                                               |
//+------------------------------------------------------------------+

#property strict
#property version   "2.20"
#property description "Projeto Ticks - WAL 2.2 resiliente e com proveniencia"

//====================================================================
// INPUTS
//====================================================================

input bool   InpCollectTicks       = true;
input bool   InpCollectBook        = true;
input bool   InpUseCommonFolder    = true;
input string InpFolder             = "ProjetoTicks_WAL";

input int InpTimerMs               = 100;
input int InpFlushMs               = 1000;
input int InpInactivitySeconds     = 30;

input int  InpBookWatchdogMs       = 1000;
input int  InpBookEventStaleMs     = 3000;
input bool InpWatchdogWriteBook    = false;

input bool InpShowStatus           = true;
input int  InpStatusSeconds        = 5;
input bool InpVerboseBookDebug     = false;

//====================================================================
// CONSTANTES
//====================================================================

#define WAL_FILE_MAGIC       0x4C415754 // TWAL
#define SESSION_RECORD_MAGIC 0x53534553 // SESS
#define TICK_RECORD_MAGIC    0x4B434954 // TICK
#define BOOK_RECORD_MAGIC    0x4B4F4F42 // BOOK
#define BOOK_TRAILER_MAGIC   0x444E4542 // BEND

#define WAL_VERSION_MAJOR    2
#define WAL_VERSION_MINOR    2

#define WAL_KIND_TICK        1
#define WAL_KIND_BOOK        2

#define PARTITION_EXCHANGE_TIME     1
#define PARTITION_CAPTURE_LOCAL     2

#define COLLECTOR_BUILD       220

#define SESSION_FLAG_TICKS            1
#define SESSION_FLAG_BOOK             2
#define SESSION_FLAG_WATCHDOG_WRITE   4
#define SESSION_FLAG_COMMON_FOLDER    8
#define SESSION_FLAG_VERBOSE_BOOK    16

enum ENUM_BOOK_SOURCE
{
   BOOK_SOURCE_INITIAL   = 1,
   BOOK_SOURCE_EVENT     = 2,
   BOOK_SOURCE_WATCHDOG  = 3,
   BOOK_SOURCE_ROTATION  = 4,
   BOOK_SOURCE_FINAL     = 5
};

enum ENUM_BOOK_GET_STATE
{
   BOOK_GET_NEVER = 0,
   BOOK_GET_OK,
   BOOK_GET_EMPTY,
   BOOK_GET_ERROR
};

//====================================================================
// LAYOUT BINARIO WAL 2.2 - pack(1), little endian
//====================================================================

struct WalFileHeaderV22 pack(1)
{
   uint   magic;
   ushort version_major;
   ushort version_minor;
   uint   kind;
   uint   header_size;
   uint   session_record_size;
   uint   primary_record_size;
   uint   secondary_record_size;
   uint   trailer_record_size;
   long   created_local_time_s;
   long   created_utc_time_s;
   int    local_utc_offset_s;
   int    trade_server_utc_offset_s;
   uint   partition_basis;
   double point;
   uint   digits;
   ulong  symbol_hash;
   uchar  symbol_utf8[64];
   uint   header_crc32;
};

struct WalSessionRecordV22 pack(1)
{
   uint  magic;
   uint  record_size;
   ulong session_id;
   long  started_local_time_s;
   long  started_utc_time_s;
   int   local_utc_offset_s;
   int   trade_server_utc_offset_s;
   uint  flags;
   long  chart_id;
   ulong account_hash;
   uint  terminal_build;
   uint  collector_build;
   uint  timer_ms;
   uint  flush_ms;
   uint  watchdog_ms;
   uint  stale_ms;
   uint  inactivity_ms;
   uint  reserved;
   uchar symbol_utf8[64];
   uchar server_utf8[64];
   uchar company_utf8[64];
   uchar collector_utf8[32];
   uint  crc32;
};

struct TickWalRecordV22 pack(1)
{
   uint  magic;
   ulong session_id;
   ulong sequence;
   long  exchange_time_msc;
   long  capture_local_time_s;
   long  capture_utc_time_s;
   ulong capture_monotonic_us;
   ulong capture_batch_id;
   uint  capture_batch_index;
   uint  capture_batch_size;
   ulong write_monotonic_us;
   double bid;
   double ask;
   double last;
   ulong  volume;
   double volume_real;
   uint   flags;
   uint   crc32;
};

struct BookSnapshotHeaderV22 pack(1)
{
   uint  magic;
   ulong session_id;
   ulong sequence;
   uint  source;
   ulong source_event_sequence;
   long  capture_local_time_s;
   long  capture_utc_time_s;
   ulong capture_monotonic_us;
   long  reference_tick_time_msc;
   double reference_bid;
   double reference_ask;
   double reference_last;
   uint  levels;
   ulong book_state_hash;
};

struct BookLevelRecordV22 pack(1)
{
   int    type;
   double price;
   long   volume;
   double volume_real;
};

struct BookSnapshotTrailerV22 pack(1)
{
   uint  magic;
   ulong sequence;
   uint  levels;
   uint  payload_bytes;
   uint  crc32;
};

struct MagicProbe pack(1)
{
   uint magic;
};

//====================================================================
// ESTADO GLOBAL
//====================================================================

int g_tick_handle = INVALID_HANDLE;
int g_book_handle = INVALID_HANDLE;

string g_tick_hour_key = "";
string g_book_hour_key = "";

bool g_tick_session_written = false;
bool g_book_session_written = false;
bool g_tick_data_in_file = false;
bool g_book_data_in_file = false;

bool g_tick_dirty = false;
bool g_book_dirty = false;
bool g_tick_io_error = false;
bool g_book_io_error = false;

ulong g_session_id = 0;
ulong g_tick_sequence = 0;
ulong g_book_sequence = 0;
ulong g_capture_batch_id = 0;

long g_session_started_local_s = 0;
long g_session_started_utc_s = 0;
int  g_local_utc_offset_s = 0;
int  g_trade_server_utc_offset_s = 0;
ulong g_account_hash = 0;

long g_last_tick_msc = -1;
uint g_consumed_at_last_msc = 0;

bool g_book_subscribed = false;
long g_symbol_book_depth = -1;
int  g_book_subscribe_error = 0;
int  g_last_book_error = 0;
ENUM_BOOK_GET_STATE g_book_get_state = BOOK_GET_NEVER;
MqlBookInfo g_book[];

bool  g_have_book_state_hash = false;
ulong g_last_book_state_hash = 0;

ulong g_book_events_total = 0;
ulong g_book_events_symbol = 0;
ulong g_book_events_other_symbol = 0;
ulong g_last_book_event_us = 0;

ulong g_tick_records = 0;
ulong g_book_snapshots = 0;
ulong g_book_levels = 0;
ulong g_book_watchdog_writes = 0;
ulong g_recovered_tick_bytes = 0;
ulong g_recovered_book_bytes = 0;

ulong g_last_flush_us = 0;
ulong g_last_status_us = 0;
ulong g_last_watchdog_us = 0;
ulong g_last_symbol_activity_us = 0;
bool  g_symbol_idle = false;

//====================================================================
// CRC32
//====================================================================

uint Crc32UpdateByte(uint crc, uchar value)
{
   crc ^= (uint)value;
   for(int i = 0; i < 8; i++)
      crc = ((crc & 1) != 0) ? ((crc >> 1) ^ 0xEDB88320) : (crc >> 1);
   return crc;
}

uint Crc32UpdateBuffer(uint crc, const uchar &buffer[], int count = -1)
{
   int size = ArraySize(buffer);
   if(count < 0 || count > size)
      count = size;
   for(int i = 0; i < count; i++)
      crc = Crc32UpdateByte(crc, buffer[i]);
   return crc;
}

uint Crc32Finish(uint crc)
{
   return crc ^ 0xFFFFFFFF;
}

bool CalculateHeaderCRC(WalFileHeaderV22 &record, uint &result)
{
   uchar raw[];
   uint old = record.header_crc32;
   record.header_crc32 = 0;
   bool ok = StructToCharArray(record, raw);
   record.header_crc32 = old;
   if(!ok)
      return false;
   uint crc = Crc32UpdateBuffer(0xFFFFFFFF, raw, sizeof(WalFileHeaderV22) - sizeof(uint));
   result = Crc32Finish(crc);
   return true;
}

bool CalculateSessionCRC(WalSessionRecordV22 &record, uint &result)
{
   uchar raw[];
   uint old = record.crc32;
   record.crc32 = 0;
   bool ok = StructToCharArray(record, raw);
   record.crc32 = old;
   if(!ok)
      return false;
   uint crc = Crc32UpdateBuffer(0xFFFFFFFF, raw, sizeof(WalSessionRecordV22) - sizeof(uint));
   result = Crc32Finish(crc);
   return true;
}

bool CalculateTickCRC(TickWalRecordV22 &record, uint &result)
{
   uchar raw[];
   uint old = record.crc32;
   record.crc32 = 0;
   bool ok = StructToCharArray(record, raw);
   record.crc32 = old;
   if(!ok)
      return false;
   uint crc = Crc32UpdateBuffer(0xFFFFFFFF, raw, sizeof(TickWalRecordV22) - sizeof(uint));
   result = Crc32Finish(crc);
   return true;
}

bool UpdateCRCWithBookHeader(uint &crc, BookSnapshotHeaderV22 &header)
{
   uchar raw[];
   if(!StructToCharArray(header, raw))
      return false;
   crc = Crc32UpdateBuffer(crc, raw);
   return true;
}

bool UpdateCRCWithBookLevel(uint &crc, BookLevelRecordV22 &level)
{
   uchar raw[];
   if(!StructToCharArray(level, raw))
      return false;
   crc = Crc32UpdateBuffer(crc, raw);
   return true;
}

//====================================================================
// HASH / STRINGS / TEMPO
//====================================================================

ulong Fnv1a64Bytes(const uchar &data[])
{
   ulong hash = 0xCBF29CE484222325;
   int size = ArraySize(data);
   if(size > 0 && data[size - 1] == 0)
      size--;
   for(int i = 0; i < size; i++)
   {
      hash ^= (ulong)data[i];
      hash *= 0x00000100000001B3;
   }
   return hash;
}

ulong Fnv1a64String(string value)
{
   uchar data[];
   StringToCharArray(value, data, 0, WHOLE_ARRAY, CP_UTF8);
   return Fnv1a64Bytes(data);
}

void SetUtf8Fixed(string value, uchar &target[])
{
   ArrayInitialize(target, 0);
   int size = ArraySize(target);
   if(size <= 0)
      return;
   StringToCharArray(value, target, 0, size, CP_UTF8);
   target[size - 1] = 0;
}

string SanitizeSymbol(string symbol)
{
   StringReplace(symbol, ".",  "_");
   StringReplace(symbol, "/",  "_");
   StringReplace(symbol, "\\", "_");
   StringReplace(symbol, ":",  "_");
   StringReplace(symbol, "#",  "_");
   StringReplace(symbol, " ",  "_");
   return symbol;
}

string HourKeyFromSeconds(long time_s)
{
   MqlDateTime dt;
   TimeToStruct((datetime)time_s, dt);
   return StringFormat("%04d%02d%02d_%02d", dt.year, dt.mon, dt.day, dt.hour);
}

string HourKeyFromExchangeMilliseconds(long time_msc)
{
   return HourKeyFromSeconds(time_msc / 1000);
}

string CurrentLocalHourKey()
{
   return HourKeyFromSeconds((long)TimeLocal());
}

ulong MakeSessionId()
{
   string seed = StringFormat(
      "%I64d|%I64d|%I64u|%I64u|%I64d|%s|%I64d|%d",
      (long)TimeLocal(),
      (long)TimeGMT(),
      GetMicrosecondCount(),
      GetTickCount64(),
      ChartID(),
      _Symbol,
      AccountInfoInteger(ACCOUNT_LOGIN),
      (int)TerminalInfoInteger(TERMINAL_BUILD)
   );
   return Fnv1a64String(seed);
}

int CommonFlag()
{
   return InpUseCommonFolder ? FILE_COMMON : 0;
}

void BookDebug(string message)
{
   if(InpVerboseBookDebug)
      Print("[BOOK DEBUG] ", message);
}

void MarkActivity(ulong now_us)
{
   g_last_symbol_activity_us = now_us;
   g_symbol_idle = false;
}

//====================================================================
// HEADER / SESSAO
//====================================================================

bool BuildWalHeader(uint kind, uint partition_basis, WalFileHeaderV22 &header)
{
   header.magic = WAL_FILE_MAGIC;
   header.version_major = WAL_VERSION_MAJOR;
   header.version_minor = WAL_VERSION_MINOR;
   header.kind = kind;
   header.header_size = sizeof(WalFileHeaderV22);
   header.session_record_size = sizeof(WalSessionRecordV22);
   header.primary_record_size = (kind == WAL_KIND_TICK)
      ? sizeof(TickWalRecordV22)
      : sizeof(BookSnapshotHeaderV22);
   header.secondary_record_size = (kind == WAL_KIND_BOOK)
      ? sizeof(BookLevelRecordV22)
      : 0;
   header.trailer_record_size = (kind == WAL_KIND_BOOK)
      ? sizeof(BookSnapshotTrailerV22)
      : 0;
   header.created_local_time_s = (long)TimeLocal();
   header.created_utc_time_s = (long)TimeGMT();
   header.local_utc_offset_s = (int)(header.created_local_time_s - header.created_utc_time_s);
   header.trade_server_utc_offset_s = (int)((long)TimeTradeServer() - header.created_utc_time_s);
   header.partition_basis = partition_basis;
   header.point = SymbolInfoDouble(_Symbol, SYMBOL_POINT);
   header.digits = (uint)SymbolInfoInteger(_Symbol, SYMBOL_DIGITS);
   header.symbol_hash = Fnv1a64String(_Symbol);
   SetUtf8Fixed(_Symbol, header.symbol_utf8);
   header.header_crc32 = 0;
   uint crc;
   if(!CalculateHeaderCRC(header, crc))
      return false;
   header.header_crc32 = crc;
   return true;
}

bool BuildSessionRecord(WalSessionRecordV22 &record)
{
   record.magic = SESSION_RECORD_MAGIC;
   record.record_size = sizeof(WalSessionRecordV22);
   record.session_id = g_session_id;
   record.started_local_time_s = g_session_started_local_s;
   record.started_utc_time_s = g_session_started_utc_s;
   record.local_utc_offset_s = g_local_utc_offset_s;
   record.trade_server_utc_offset_s = g_trade_server_utc_offset_s;
   record.flags = 0;
   if(InpCollectTicks) record.flags |= SESSION_FLAG_TICKS;
   if(InpCollectBook) record.flags |= SESSION_FLAG_BOOK;
   if(InpWatchdogWriteBook) record.flags |= SESSION_FLAG_WATCHDOG_WRITE;
   if(InpUseCommonFolder) record.flags |= SESSION_FLAG_COMMON_FOLDER;
   if(InpVerboseBookDebug) record.flags |= SESSION_FLAG_VERBOSE_BOOK;
   record.chart_id = ChartID();
   record.account_hash = g_account_hash;
   record.terminal_build = (uint)TerminalInfoInteger(TERMINAL_BUILD);
   record.collector_build = COLLECTOR_BUILD;
   record.timer_ms = (uint)InpTimerMs;
   record.flush_ms = (uint)InpFlushMs;
   record.watchdog_ms = (uint)InpBookWatchdogMs;
   record.stale_ms = (uint)InpBookEventStaleMs;
   record.inactivity_ms = (uint)InpInactivitySeconds * 1000;
   record.reserved = 0;
   SetUtf8Fixed(_Symbol, record.symbol_utf8);
   SetUtf8Fixed(AccountInfoString(ACCOUNT_SERVER), record.server_utf8);
   SetUtf8Fixed(AccountInfoString(ACCOUNT_COMPANY), record.company_utf8);
   SetUtf8Fixed("TicksWALCollector_v2_2", record.collector_utf8);
   record.crc32 = 0;
   uint crc;
   if(!CalculateSessionCRC(record, crc))
      return false;
   record.crc32 = crc;
   return true;
}

bool ValidateHeader(int handle, uint expected_kind, uint expected_basis)
{
   if(!FileSeek(handle, 0, SEEK_SET))
      return false;
   WalFileHeaderV22 header;
   if(FileReadStruct(handle, header) != sizeof(WalFileHeaderV22))
      return false;
   if(header.magic != WAL_FILE_MAGIC ||
      header.version_major != WAL_VERSION_MAJOR ||
      header.version_minor != WAL_VERSION_MINOR ||
      header.kind != expected_kind ||
      header.header_size != sizeof(WalFileHeaderV22) ||
      header.session_record_size != sizeof(WalSessionRecordV22) ||
      header.partition_basis != expected_basis ||
      header.symbol_hash != Fnv1a64String(_Symbol))
      return false;

   uint primary = (expected_kind == WAL_KIND_TICK)
      ? sizeof(TickWalRecordV22)
      : sizeof(BookSnapshotHeaderV22);
   uint secondary = (expected_kind == WAL_KIND_BOOK)
      ? sizeof(BookLevelRecordV22)
      : 0;
   uint trailer = (expected_kind == WAL_KIND_BOOK)
      ? sizeof(BookSnapshotTrailerV22)
      : 0;
   if(header.primary_record_size != primary ||
      header.secondary_record_size != secondary ||
      header.trailer_record_size != trailer)
      return false;

   uint stored = header.header_crc32;
   uint calculated;
   if(!CalculateHeaderCRC(header, calculated))
      return false;
   return stored == calculated;
}

bool ValidateSessionRecord(WalSessionRecordV22 &record)
{
   if(record.magic != SESSION_RECORD_MAGIC ||
      record.record_size != sizeof(WalSessionRecordV22))
      return false;
   uint stored = record.crc32;
   uint calculated;
   if(!CalculateSessionCRC(record, calculated))
      return false;
   return stored == calculated;
}

bool ValidateTickRecord(TickWalRecordV22 &record)
{
   if(record.magic != TICK_RECORD_MAGIC)
      return false;
   uint stored = record.crc32;
   uint calculated;
   if(!CalculateTickCRC(record, calculated))
      return false;
   return stored == calculated;
}

//====================================================================
// PERSISTENCIA E RECUPERACAO
//====================================================================

bool FlushAndVerify(int handle, string label)
{
   if(handle == INVALID_HANDLE)
      return true;
   ulong expected = FileTell(handle);
   ResetLastError();
   FileFlush(handle);
   int err = GetLastError();
   ulong visible = FileSize(handle);
   if(err != 0 || visible < expected)
   {
      PrintFormat("%s flush/size invalido | pos=%I64u size=%I64u erro=%d", label, expected, visible, err);
      return false;
   }
   return true;
}

int BinaryOpenFlags()
{
   int flags = FILE_READ | FILE_WRITE | FILE_BIN | FILE_SHARE_READ;
   if(InpUseCommonFolder)
      flags |= FILE_COMMON;
   return flags;
}

bool RewriteValidPrefix(int &handle, const string filename, ulong valid_end)
{
   string temporary = filename + ".repair.tmp";
   FileDelete(temporary, CommonFlag());
   int temp_flags = FILE_WRITE | FILE_BIN;
   if(InpUseCommonFolder)
      temp_flags |= FILE_COMMON;
   int temp = FileOpen(temporary, temp_flags);
   if(temp == INVALID_HANDLE)
   {
      PrintFormat("Nao foi possivel criar reparo %s | erro=%d", temporary, GetLastError());
      return false;
   }

   if(!FileSeek(handle, 0, SEEK_SET))
   {
      FileClose(temp);
      FileDelete(temporary, CommonFlag());
      return false;
   }

   uchar buffer[];
   ArrayResize(buffer, 65536);
   ulong remaining = valid_end;
   while(remaining > 0)
   {
      uint chunk = (uint)MathMin((double)remaining, 65536.0);
      uint read = FileReadArray(handle, buffer, 0, (int)chunk);
      if(read != chunk || FileWriteArray(temp, buffer, 0, (int)chunk) != chunk)
      {
         PrintFormat("Falha copiando prefixo WAL | esperado=%u lido=%u erro=%d", chunk, read, GetLastError());
         FileClose(temp);
         FileDelete(temporary, CommonFlag());
         return false;
      }
      remaining -= chunk;
   }

   FileFlush(temp);
   FileClose(temp);
   FileClose(handle);
   handle = INVALID_HANDLE;

   int move_flags = FILE_REWRITE;
   if(InpUseCommonFolder)
      move_flags |= FILE_COMMON;
   ResetLastError();
   if(!FileMove(temporary, CommonFlag(), filename, move_flags))
   {
      PrintFormat("FileMove do reparo falhou | erro=%d | temporario=%s", GetLastError(), temporary);
      return false;
   }

   handle = FileOpen(filename, BinaryOpenFlags());
   if(handle == INVALID_HANDLE)
   {
      PrintFormat("Reabertura apos reparo falhou | erro=%d", GetLastError());
      return false;
   }
   return FileSeek(handle, 0, SEEK_END);
}

bool TruncateTail(int &handle, const string filename, ulong valid_end, ulong old_size, bool tick_file)
{
   if(valid_end == old_size)
      return FileSeek(handle, 0, SEEK_END);
   if(!RewriteValidPrefix(handle, filename, valid_end))
      return false;
   ulong removed = old_size - valid_end;
   if(tick_file) g_recovered_tick_bytes += removed;
   else g_recovered_book_bytes += removed;
   PrintFormat("WAL 2.2 recuperado | removidos=%I64u bytes", removed);
   return FileSeek(handle, 0, SEEK_END);
}

bool RecoverTickWalTail(int &handle, const string filename)
{
   ulong size = FileSize(handle);
   ulong offset = sizeof(WalFileHeaderV22);
   ulong valid_end = offset;
   while(offset < size)
   {
      if(size - offset < sizeof(MagicProbe))
         break;
      if(!FileSeek(handle, (long)offset, SEEK_SET))
         return false;
      MagicProbe probe;
      if(FileReadStruct(handle, probe) != sizeof(MagicProbe))
         break;
      if(probe.magic == SESSION_RECORD_MAGIC)
      {
         if(size - offset < sizeof(WalSessionRecordV22))
            break;
         FileSeek(handle, (long)offset, SEEK_SET);
         WalSessionRecordV22 session;
         if(FileReadStruct(handle, session) != sizeof(WalSessionRecordV22) || !ValidateSessionRecord(session))
            break;
         offset += sizeof(WalSessionRecordV22);
         valid_end = offset;
         continue;
      }
      if(probe.magic == TICK_RECORD_MAGIC)
      {
         if(size - offset < sizeof(TickWalRecordV22))
            break;
         FileSeek(handle, (long)offset, SEEK_SET);
         TickWalRecordV22 tick;
         if(FileReadStruct(handle, tick) != sizeof(TickWalRecordV22) || !ValidateTickRecord(tick))
            break;
         offset += sizeof(TickWalRecordV22);
         valid_end = offset;
         continue;
      }
      break;
   }
   return TruncateTail(handle, filename, valid_end, size, true);
}

bool RecoverBookWalTail(int &handle, const string filename)
{
   ulong size = FileSize(handle);
   ulong offset = sizeof(WalFileHeaderV22);
   ulong valid_end = offset;
   while(offset < size)
   {
      if(size - offset < sizeof(MagicProbe))
         break;
      FileSeek(handle, (long)offset, SEEK_SET);
      MagicProbe probe;
      if(FileReadStruct(handle, probe) != sizeof(MagicProbe))
         break;
      if(probe.magic == SESSION_RECORD_MAGIC)
      {
         if(size - offset < sizeof(WalSessionRecordV22))
            break;
         FileSeek(handle, (long)offset, SEEK_SET);
         WalSessionRecordV22 session;
         if(FileReadStruct(handle, session) != sizeof(WalSessionRecordV22) || !ValidateSessionRecord(session))
            break;
         offset += sizeof(WalSessionRecordV22);
         valid_end = offset;
         continue;
      }
      if(probe.magic != BOOK_RECORD_MAGIC || size - offset < sizeof(BookSnapshotHeaderV22))
         break;

      FileSeek(handle, (long)offset, SEEK_SET);
      BookSnapshotHeaderV22 header;
      if(FileReadStruct(handle, header) != sizeof(BookSnapshotHeaderV22) || header.levels > 10000)
         break;
      ulong levels_bytes = (ulong)header.levels * sizeof(BookLevelRecordV22);
      ulong end = offset + sizeof(BookSnapshotHeaderV22) + levels_bytes + sizeof(BookSnapshotTrailerV22);
      if(end > size)
         break;

      BookLevelRecordV22 levels[];
      if(ArrayResize(levels, (int)header.levels) != (int)header.levels)
         return false;
      if(header.levels > 0 && FileReadArray(handle, levels, 0, (int)header.levels) != header.levels)
         break;
      BookSnapshotTrailerV22 trailer;
      if(FileReadStruct(handle, trailer) != sizeof(BookSnapshotTrailerV22))
         break;

      uint crc = 0xFFFFFFFF;
      if(!UpdateCRCWithBookHeader(crc, header))
         return false;
      for(uint i = 0; i < header.levels; i++)
         if(!UpdateCRCWithBookLevel(crc, levels[i]))
            return false;
      crc = Crc32Finish(crc);
      uint payload = sizeof(BookSnapshotHeaderV22) + header.levels * sizeof(BookLevelRecordV22);
      if(trailer.magic != BOOK_TRAILER_MAGIC ||
         trailer.sequence != header.sequence ||
         trailer.levels != header.levels ||
         trailer.payload_bytes != payload ||
         trailer.crc32 != crc)
         break;

      offset = end;
      valid_end = offset;
   }
   return TruncateTail(handle, filename, valid_end, size, false);
}

int OpenWalFile(const string filename, uint kind, uint partition_basis)
{
   ResetLastError();
   int handle = FileOpen(filename, BinaryOpenFlags());
   if(handle == INVALID_HANDLE)
   {
      PrintFormat("FileOpen falhou | %s | erro=%d", filename, GetLastError());
      return INVALID_HANDLE;
   }

   ulong size = FileSize(handle);
   if(size == 0)
   {
      WalFileHeaderV22 header;
      if(!BuildWalHeader(kind, partition_basis, header) ||
         FileWriteStruct(handle, header) != sizeof(WalFileHeaderV22) ||
         !FlushAndVerify(handle, "HEADER"))
      {
         FileClose(handle);
         FileDelete(filename, CommonFlag());
         return INVALID_HANDLE;
      }
   }
   else
   {
      if(!ValidateHeader(handle, kind, partition_basis))
      {
         Print("WAL 2.2 existente rejeitado: ", filename);
         FileClose(handle);
         return INVALID_HANDLE;
      }
      bool recovered = (kind == WAL_KIND_TICK)
         ? RecoverTickWalTail(handle, filename)
         : RecoverBookWalTail(handle, filename);
      if(!recovered)
      {
         if(handle != INVALID_HANDLE)
            FileClose(handle);
         return INVALID_HANDLE;
      }
   }
   FileSeek(handle, 0, SEEK_END);
   return handle;
}

bool WriteSessionRecord(int handle)
{
   WalSessionRecordV22 record;
   if(!BuildSessionRecord(record))
      return false;
   if(FileWriteStruct(handle, record) != sizeof(WalSessionRecordV22))
      return false;
   return FlushAndVerify(handle, "SESS");
}

string TickFilename(string key)
{
   return InpFolder + "\\ticks_" + SanitizeSymbol(_Symbol) + "_" + key + "_v22.wal";
}

string BookFilename(string key)
{
   return InpFolder + "\\book_" + SanitizeSymbol(_Symbol) + "_" + key + "_v22.wal";
}

void CloseTickWal(bool preserve_key)
{
   if(g_tick_handle != INVALID_HANDLE)
   {
      if(!FlushAndVerify(g_tick_handle, "TICK CLOSE"))
         g_tick_io_error = true;
      FileClose(g_tick_handle);
      g_tick_handle = INVALID_HANDLE;
   }
   g_tick_dirty = false;
   g_tick_data_in_file = false;
   if(!preserve_key)
   {
      g_tick_hour_key = "";
      g_tick_session_written = false;
   }
}

void CloseBookWal(bool preserve_key)
{
   if(g_book_handle != INVALID_HANDLE)
   {
      if(!FlushAndVerify(g_book_handle, "BOOK CLOSE"))
         g_book_io_error = true;
      FileClose(g_book_handle);
      g_book_handle = INVALID_HANDLE;
   }
   g_book_dirty = false;
   g_book_data_in_file = false;
   if(!preserve_key)
   {
      g_book_hour_key = "";
      g_book_session_written = false;
   }
}

bool EnsureTickWal(string key)
{
   if(g_tick_io_error)
      return false;
   if(key != g_tick_hour_key)
   {
      CloseTickWal(false);
      g_tick_hour_key = key;
   }
   if(g_tick_handle == INVALID_HANDLE)
   {
      g_tick_handle = OpenWalFile(TickFilename(key), WAL_KIND_TICK, PARTITION_EXCHANGE_TIME);
      if(g_tick_handle == INVALID_HANDLE)
      {
         g_tick_io_error = true;
         return false;
      }
   }
   if(!g_tick_session_written)
   {
      if(!WriteSessionRecord(g_tick_handle))
      {
         g_tick_io_error = true;
         return false;
      }
      g_tick_session_written = true;
   }
   return true;
}

bool EnsureBookWal(string key)
{
   if(g_book_io_error)
      return false;
   if(key != g_book_hour_key)
   {
      CloseBookWal(false);
      g_book_hour_key = key;
   }
   if(g_book_handle == INVALID_HANDLE)
   {
      g_book_handle = OpenWalFile(BookFilename(key), WAL_KIND_BOOK, PARTITION_CAPTURE_LOCAL);
      if(g_book_handle == INVALID_HANDLE)
      {
         g_book_io_error = true;
         return false;
      }
   }
   if(!g_book_session_written)
   {
      if(!WriteSessionRecord(g_book_handle))
      {
         g_book_io_error = true;
         return false;
      }
      g_book_session_written = true;
   }
   return true;
}

//====================================================================
// TICKS
//====================================================================

bool WriteTickRecord(
   const MqlTick &tick,
   long capture_local_s,
   long capture_utc_s,
   ulong capture_us,
   ulong batch_id,
   uint batch_index,
   uint batch_size
)
{
   string key = HourKeyFromExchangeMilliseconds(tick.time_msc);
   if(!EnsureTickWal(key))
      return false;

   TickWalRecordV22 record;
   record.magic = TICK_RECORD_MAGIC;
   record.session_id = g_session_id;
   record.sequence = ++g_tick_sequence;
   record.exchange_time_msc = tick.time_msc;
   record.capture_local_time_s = capture_local_s;
   record.capture_utc_time_s = capture_utc_s;
   record.capture_monotonic_us = capture_us;
   record.capture_batch_id = batch_id;
   record.capture_batch_index = batch_index;
   record.capture_batch_size = batch_size;
   record.write_monotonic_us = GetMicrosecondCount();
   record.bid = tick.bid;
   record.ask = tick.ask;
   record.last = tick.last;
   record.volume = tick.volume;
   record.volume_real = tick.volume_real;
   record.flags = tick.flags;
   record.crc32 = 0;
   uint crc;
   if(!CalculateTickCRC(record, crc))
   {
      g_tick_io_error = true;
      return false;
   }
   record.crc32 = crc;
   if(FileWriteStruct(g_tick_handle, record) != sizeof(TickWalRecordV22))
   {
      g_tick_io_error = true;
      PrintFormat("Tick WAL incompleto | erro=%d", GetLastError());
      return false;
   }
   g_tick_records++;
   g_tick_dirty = true;
   MarkActivity(capture_us);
   if(!g_tick_data_in_file)
   {
      g_tick_data_in_file = true;
      if(!FlushAndVerify(g_tick_handle, "FIRST TICK"))
      {
         g_tick_io_error = true;
         return false;
      }
      g_tick_dirty = false;
   }
   return true;
}

bool InitializeTickCursor()
{
   if(!InpCollectTicks)
      return true;
   MqlTick tick;
   if(!SymbolInfoTick(_Symbol, tick))
      return false;
   MqlTick ticks[];
   int count = CopyTicksRange(_Symbol, ticks, COPY_TICKS_ALL, (ulong)tick.time_msc, (ulong)tick.time_msc);
   g_last_tick_msc = tick.time_msc;
   g_consumed_at_last_msc = (count > 0) ? (uint)count : 0;
   PrintFormat("Cursor tick v2.2 | msc=%I64d ordinal=%u", g_last_tick_msc, g_consumed_at_last_msc);
   return true;
}

bool CapturePendingTicks()
{
   if(!InpCollectTicks || g_tick_io_error)
      return !g_tick_io_error;
   MqlTick newest;
   if(!SymbolInfoTick(_Symbol, newest))
      return false;
   if(g_last_tick_msc < 0)
      return InitializeTickCursor();
   if(newest.time_msc < g_last_tick_msc)
      return true;

   MqlTick ticks[];
   ResetLastError();
   int count = CopyTicksRange(_Symbol, ticks, COPY_TICKS_ALL, (ulong)g_last_tick_msc, (ulong)newest.time_msc);
   if(count < 0)
   {
      PrintFormat("CopyTicksRange falhou | erro=%d", GetLastError());
      return false;
   }
   if(count == 0)
      return true;

   long old_msc = g_last_tick_msc;
   uint old_consumed = g_consumed_at_last_msc;
   long group_msc = -1;
   uint group_count = 0;
   uint new_count = 0;
   for(int i = 0; i < count; i++)
   {
      long tm = ticks[i].time_msc;
      if(tm != group_msc)
      {
         group_msc = tm;
         group_count = 0;
      }
      group_count++;
      if(!(tm == old_msc && group_count <= old_consumed))
         new_count++;
   }

   long final_msc = old_msc;
   uint final_count = old_consumed;
   group_msc = -1;
   group_count = 0;
   uint batch_index = 0;
   ulong capture_us = GetMicrosecondCount();
   long capture_local_s = (long)TimeLocal();
   long capture_utc_s = (long)TimeGMT();
   ulong batch_id = (new_count > 0) ? ++g_capture_batch_id : g_capture_batch_id;

   for(int i = 0; i < count; i++)
   {
      long tm = ticks[i].time_msc;
      if(tm != group_msc)
      {
         group_msc = tm;
         group_count = 0;
      }
      group_count++;
      bool consumed = (tm == old_msc && group_count <= old_consumed);
      if(!consumed)
      {
         batch_index++;
         if(!WriteTickRecord(ticks[i], capture_local_s, capture_utc_s, capture_us,
            batch_id, batch_index, new_count))
            return false;
      }
      final_msc = tm;
      final_count = group_count;
   }
   g_last_tick_msc = final_msc;
   g_consumed_at_last_msc = final_count;
   return true;
}

//====================================================================
// BOOK
//====================================================================

bool ReadCurrentBook(string source)
{
   ResetLastError();
   bool ok = MarketBookGet(_Symbol, g_book);
   int err = GetLastError();
   if(!ok)
   {
      g_book_get_state = BOOK_GET_ERROR;
      g_last_book_error = err;
      BookDebug(source + " | MarketBookGet ERRO=" + IntegerToString(err));
      return false;
   }
   int levels = ArraySize(g_book);
   g_book_get_state = (levels > 0) ? BOOK_GET_OK : BOOK_GET_EMPTY;
   BookDebug(StringFormat("%s | MarketBookGet levels=%d", source, levels));
   return true;
}

bool BuildBookLevelRecords(BookLevelRecordV22 &records[], uint &levels, ulong &state_hash)
{
   levels = (uint)ArraySize(g_book);
   if(levels == 0)
      return false;
   if(ArrayResize(records, (int)levels) != (int)levels)
      return false;
   uint crc = 0xFFFFFFFF;
   for(uint i = 0; i < levels; i++)
   {
      records[i].type = (int)g_book[i].type;
      records[i].price = g_book[i].price;
      records[i].volume = g_book[i].volume;
      records[i].volume_real = g_book[i].volume_real;
      if(!UpdateCRCWithBookLevel(crc, records[i]))
         return false;
   }
   state_hash = (ulong)Crc32Finish(crc);
   return true;
}

bool WriteCurrentBookBuffer(
   ENUM_BOOK_SOURCE source,
   string source_name,
   long capture_local_s,
   long capture_utc_s,
   ulong capture_us,
   bool only_if_changed
)
{
   if(!InpCollectBook || g_book_io_error)
      return false;
   BookLevelRecordV22 records[];
   uint levels;
   ulong state_hash;
   if(!BuildBookLevelRecords(records, levels, state_hash))
      return false;

   if(only_if_changed && g_have_book_state_hash && state_hash == g_last_book_state_hash)
      return true;

   string key = HourKeyFromSeconds(capture_local_s);
   if(!EnsureBookWal(key))
      return false;

   BookSnapshotHeaderV22 header;
   header.magic = BOOK_RECORD_MAGIC;
   header.session_id = g_session_id;
   header.sequence = ++g_book_sequence;
   header.source = (uint)source;
   header.source_event_sequence = (source == BOOK_SOURCE_EVENT) ? g_book_events_symbol : 0;
   header.capture_local_time_s = capture_local_s;
   header.capture_utc_time_s = capture_utc_s;
   header.capture_monotonic_us = capture_us;
   MqlTick tick;
   if(SymbolInfoTick(_Symbol, tick))
   {
      header.reference_tick_time_msc = tick.time_msc;
      header.reference_bid = tick.bid;
      header.reference_ask = tick.ask;
      header.reference_last = tick.last;
   }
   else
   {
      header.reference_tick_time_msc = 0;
      header.reference_bid = 0;
      header.reference_ask = 0;
      header.reference_last = 0;
   }
   header.levels = levels;
   header.book_state_hash = state_hash;

   uint crc = 0xFFFFFFFF;
   if(!UpdateCRCWithBookHeader(crc, header))
      return false;
   for(uint i = 0; i < levels; i++)
      if(!UpdateCRCWithBookLevel(crc, records[i]))
         return false;
   crc = Crc32Finish(crc);

   BookSnapshotTrailerV22 trailer;
   trailer.magic = BOOK_TRAILER_MAGIC;
   trailer.sequence = header.sequence;
   trailer.levels = levels;
   trailer.payload_bytes = sizeof(BookSnapshotHeaderV22) + levels * sizeof(BookLevelRecordV22);
   trailer.crc32 = crc;

   if(FileWriteStruct(g_book_handle, header) != sizeof(BookSnapshotHeaderV22) ||
      FileWriteArray(g_book_handle, records, 0, (int)levels) != levels ||
      FileWriteStruct(g_book_handle, trailer) != sizeof(BookSnapshotTrailerV22))
   {
      g_book_io_error = true;
      PrintFormat("Book WAL incompleto | source=%s erro=%d", source_name, GetLastError());
      return false;
   }

   g_book_snapshots++;
   g_book_levels += levels;
   if(source == BOOK_SOURCE_WATCHDOG)
      g_book_watchdog_writes++;
   g_book_dirty = true;
   g_have_book_state_hash = true;
   g_last_book_state_hash = state_hash;
   MarkActivity(capture_us);
   if(!g_book_data_in_file)
   {
      g_book_data_in_file = true;
      if(!FlushAndVerify(g_book_handle, "FIRST BOOK"))
      {
         g_book_io_error = true;
         return false;
      }
      g_book_dirty = false;
   }
   BookDebug(StringFormat("%s | WAL OK seq=%I64u levels=%u", source_name, header.sequence, levels));
   return true;
}

bool CaptureAndWriteBook(ENUM_BOOK_SOURCE source, string source_name, bool only_if_changed)
{
   ulong capture_us = GetMicrosecondCount();
   long capture_local_s = (long)TimeLocal();
   long capture_utc_s = (long)TimeGMT();
   if(!ReadCurrentBook(source_name) || ArraySize(g_book) == 0)
      return false;
   return WriteCurrentBookBuffer(source, source_name, capture_local_s, capture_utc_s,
      capture_us, only_if_changed);
}

void DiagnoseBookAtStartup()
{
   if(!InpCollectBook)
      return;
   g_symbol_book_depth = SymbolInfoInteger(_Symbol, SYMBOL_TICKS_BOOKDEPTH);
   ResetLastError();
   g_book_subscribed = MarketBookAdd(_Symbol);
   g_book_subscribe_error = GetLastError();
   PrintFormat("DOM v2.2 | depth=%d subscribed=%s erro=%d",
      g_symbol_book_depth, g_book_subscribed ? "TRUE" : "FALSE", g_book_subscribe_error);
   if(!g_book_subscribed)
      return;
   if(ReadCurrentBook("STARTUP") && ArraySize(g_book) > 0)
   {
      BookLevelRecordV22 records[];
      uint levels;
      ulong hash;
      if(BuildBookLevelRecords(records, levels, hash))
      {
         g_last_book_state_hash = hash;
         g_have_book_state_hash = true;
      }
   }
}

void BookWatchdog()
{
   if(!InpCollectBook || !g_book_subscribed || g_book_io_error)
      return;
   ulong now = GetMicrosecondCount();
   ulong interval = (ulong)InpBookWatchdogMs * 1000;
   if(now - g_last_watchdog_us < interval)
      return;
   g_last_watchdog_us = now;
   if(!ReadCurrentBook("WATCHDOG") || ArraySize(g_book) == 0)
      return;
   if(!InpWatchdogWriteBook)
      return;
   bool stale = (g_book_events_symbol == 0) ||
      (now - g_last_book_event_us > (ulong)InpBookEventStaleMs * 1000);
   if(!stale)
      return;
   // So grava fallback se o estado do DOM realmente mudou.
   WriteCurrentBookBuffer(BOOK_SOURCE_WATCHDOG, "WATCHDOG_CHANGED",
      (long)TimeLocal(), (long)TimeGMT(), now, true);
}

//====================================================================
// CICLO, INATIVIDADE E STATUS
//====================================================================

void FlushIfNecessary()
{
   ulong now = GetMicrosecondCount();
   if(now - g_last_flush_us < (ulong)InpFlushMs * 1000)
      return;
   if(g_tick_dirty && g_tick_handle != INVALID_HANDLE)
   {
      if(!FlushAndVerify(g_tick_handle, "TICK")) g_tick_io_error = true;
      g_tick_dirty = false;
   }
   if(g_book_dirty && g_book_handle != INVALID_HANDLE)
   {
      if(!FlushAndVerify(g_book_handle, "BOOK")) g_book_io_error = true;
      g_book_dirty = false;
   }
   g_last_flush_us = now;
}

void CloseInactiveFiles()
{
   ulong now = GetMicrosecondCount();
   ulong limit = (ulong)InpInactivitySeconds * 1000000;
   if(now - g_last_symbol_activity_us < limit)
      return;
   if(g_tick_handle != INVALID_HANDLE || g_book_handle != INVALID_HANDLE)
   {
      PrintFormat("Simbolo inativo por %d s: fechando WALs sem criar a proxima hora.", InpInactivitySeconds);
      CloseTickWal(true);
      CloseBookWal(true);
   }
   g_symbol_idle = true;
}

void CloseBookAtLocalHourBoundary()
{
   if(g_book_handle != INVALID_HANDLE && CurrentLocalHourKey() != g_book_hour_key)
      CloseBookWal(false);
}

void UpdateStatus()
{
   if(!InpShowStatus)
      return;
   ulong now = GetMicrosecondCount();
   if(now - g_last_status_us < (ulong)InpStatusSeconds * 1000000)
      return;
   string text = StringFormat(
      "Projeto Ticks WAL 2.2\n%s\n\n"
      "Estado: %s\nTick WAL: %s | %I64u registros\nBook WAL: %s | %I64u snapshots\n"
      "Book events: %I64u | watchdog writes: %I64u\n"
      "Recuperado tick/book: %I64u / %I64u bytes\n"
      "I/O tick/book: %s / %s\nSession: %I64u",
      _Symbol,
      g_symbol_idle ? "INATIVO" : "ATIVO",
      g_tick_handle == INVALID_HANDLE ? "FECHADO" : g_tick_hour_key,
      g_tick_records,
      g_book_handle == INVALID_HANDLE ? "FECHADO" : g_book_hour_key,
      g_book_snapshots,
      g_book_events_symbol,
      g_book_watchdog_writes,
      g_recovered_tick_bytes,
      g_recovered_book_bytes,
      g_tick_io_error ? "ERRO" : "OK",
      g_book_io_error ? "ERRO" : "OK",
      g_session_id
   );
   Comment(text);
   g_last_status_us = now;
}

//====================================================================
// EVENTOS MQL5
//====================================================================

int OnInit()
{
   if(InpTimerMs < 10 || InpFlushMs < 10 || InpInactivitySeconds < 1 ||
      InpBookWatchdogMs < 100 || InpBookEventStaleMs < 100 || InpStatusSeconds < 1)
      return INIT_PARAMETERS_INCORRECT;

   g_session_started_local_s = (long)TimeLocal();
   g_session_started_utc_s = (long)TimeGMT();
   g_local_utc_offset_s = (int)(g_session_started_local_s - g_session_started_utc_s);
   g_trade_server_utc_offset_s = (int)((long)TimeTradeServer() - g_session_started_utc_s);
   g_account_hash = Fnv1a64String(StringFormat("%I64d|%s",
      AccountInfoInteger(ACCOUNT_LOGIN), AccountInfoString(ACCOUNT_SERVER)));
   g_session_id = MakeSessionId();

   FolderCreate(InpFolder, CommonFlag());
   DiagnoseBookAtStartup();
   InitializeTickCursor();

   if(!EventSetMillisecondTimer(InpTimerMs))
   {
      if(g_book_subscribed) MarketBookRelease(_Symbol);
      return INIT_FAILED;
   }

   ulong now = GetMicrosecondCount();
   g_last_flush_us = now;
   g_last_status_us = now;
   g_last_watchdog_us = now;
   g_last_symbol_activity_us = now;

   PrintFormat("TicksWALCollector v2.2 iniciado | symbol=%s session=%I64u", _Symbol, g_session_id);
   PrintFormat("Structs v2.2 | header=%d session=%d tick=%d book=%d level=%d trailer=%d",
      sizeof(WalFileHeaderV22), sizeof(WalSessionRecordV22), sizeof(TickWalRecordV22),
      sizeof(BookSnapshotHeaderV22), sizeof(BookLevelRecordV22), sizeof(BookSnapshotTrailerV22));
   Print("Arquivos WAL serao criados somente no primeiro dado da respectiva hora.");
   return INIT_SUCCEEDED;
}

void OnTick()
{
   // A captura completa permanece no timer via CopyTicksRange.
}

void OnBookEvent(const string &symbol)
{
   g_book_events_total++;
   if(symbol != _Symbol)
   {
      g_book_events_other_symbol++;
      return;
   }
   g_book_events_symbol++;
   g_last_book_event_us = GetMicrosecondCount();
   MarkActivity(g_last_book_event_us);
   if(!g_book_subscribed || g_book_io_error)
      return;
   CaptureAndWriteBook(BOOK_SOURCE_EVENT, "ON_BOOK_EVENT", false);
}

void OnTimer()
{
   CapturePendingTicks();
   BookWatchdog();
   FlushIfNecessary();
   CloseBookAtLocalHourBoundary();
   CloseInactiveFiles();
   UpdateStatus();
}

void OnDeinit(const int reason)
{
   EventKillTimer();
   if(!g_tick_io_error)
      CapturePendingTicks();
   // Nao cria arquivo de book no encerramento. So finaliza se ja havia WAL ativo.
   if(!g_book_io_error && g_book_handle != INVALID_HANDLE && g_book_subscribed && !g_symbol_idle)
      CaptureAndWriteBook(BOOK_SOURCE_FINAL, "FINAL", false);
   CloseTickWal(false);
   CloseBookWal(false);
   if(g_book_subscribed)
      MarketBookRelease(_Symbol);
   Comment("");
   PrintFormat("TicksWALCollector v2.2 encerrado | reason=%d", reason);
}
//+------------------------------------------------------------------+
