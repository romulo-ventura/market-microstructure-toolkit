from __future__ import annotations

import argparse
import json
import mmap
import re
import struct
import zlib
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq


# =====================================================================
# PROJETO TICKS
# Decoder WAL 2.1/2.2 -> Parquet
#
# Compativel com TicksWALCollector 2.1 e 2.2.
#
# Saídas:
#
# raw/
#   ticks/
#   book_levels/
#
# derived/
#   tick_1s/
#   book_features/
#
# reports/
#   summary.csv
#   summary.json
#
# =====================================================================


# =====================================================================
# MAGIC VALUES
# =====================================================================

WAL_MAGIC = b"TWAL"
SESSION_MAGIC = b"SESS"
TICK_MAGIC = b"TICK"
BOOK_MAGIC = b"BOOK"
BEND_MAGIC = b"BEND"

SUPPORTED_WAL_VERSIONS = {(2, 1), (2, 2)}

WAL_KIND_TICK = 1
WAL_KIND_BOOK = 2


# =====================================================================
# ESTRUTURAS BINÁRIAS
#
# "<" = little endian
#
# MQL5 pack(1), sem padding.
# =====================================================================

WAL_HEADER_V21 = struct.Struct("<IHHIIIIIqdII")

TICK_RECORD_V21 = struct.Struct(
    "<IQQqqQdddQdII"
)

BOOK_HEADER_V21 = struct.Struct(
    "<IQQIQqQqdddI"
)

BOOK_LEVEL_V21 = struct.Struct(
    "<idqd"
)

BOOK_TRAILER_V21 = struct.Struct(
    "<IQIII"
)

WAL_HEADER_V22 = struct.Struct(
    "<IHHIIIIIIqqiiIdIQ64sI"
)

SESSION_RECORD_V22 = struct.Struct(
    "<IIQqqiiIqQIIIIIIII64s64s64s32sI"
)

TICK_RECORD_V22 = struct.Struct(
    "<IQQqqqQQIIQdddQdII"
)

BOOK_HEADER_V22 = struct.Struct(
    "<IQQIQqqQqdddIQ"
)

BOOK_LEVEL_V22 = struct.Struct("<idqd")
BOOK_TRAILER_V22 = struct.Struct("<IQIII")

assert WAL_HEADER_V21.size == 52
assert TICK_RECORD_V21.size == 92
assert BOOK_HEADER_V21.size == 84
assert BOOK_LEVEL_V21.size == 28
assert BOOK_TRAILER_V21.size == 24

assert WAL_HEADER_V22.size == 148
assert SESSION_RECORD_V22.size == 320
assert TICK_RECORD_V22.size == 124
assert BOOK_HEADER_V22.size == 100
assert BOOK_LEVEL_V22.size == 28
assert BOOK_TRAILER_V22.size == 24


# =====================================================================
# ENUMS MQL5
# =====================================================================

BOOK_TYPE = {
    1: "SELL",
    2: "BUY",
    3: "SELL_MARKET",
    4: "BUY_MARKET",
}

BOOK_SIDE = {
    1: "ASK",
    2: "BID",
    3: "SELL_MARKET",
    4: "BUY_MARKET",
}

BOOK_SOURCE = {
    1: "INITIAL",
    2: "BOOK_EVENT",
    3: "WATCHDOG",
    4: "ROTATION",
    5: "FINAL",
}

PARTITION_BASIS = {
    1: "EXCHANGE_TIME",
    2: "CAPTURE_LOCAL_TIME",
}

SESSION_FLAG_TICKS = 1
SESSION_FLAG_BOOK = 2
SESSION_FLAG_WATCHDOG_WRITE = 4
SESSION_FLAG_COMMON_FOLDER = 8
SESSION_FLAG_VERBOSE_BOOK = 16


# Tick flags MQL5

TICK_FLAG_BID = 2
TICK_FLAG_ASK = 4
TICK_FLAG_LAST = 8
TICK_FLAG_VOLUME = 16
TICK_FLAG_BUY = 32
TICK_FLAG_SELL = 64


# =====================================================================
# REGEX DO ARQUIVO
# =====================================================================

FILE_PATTERN = re.compile(
    r"^(ticks|book)_(.+)_(\d{8})_(\d{2})_v(21|22)\.wal$",
    re.IGNORECASE,
)


# =====================================================================
# DATA CLASS
# =====================================================================

@dataclass
class WalMetadata:
    path: Path
    kind_name: str
    symbol: str
    date_text: str
    hour: int
    version_text: str


# =====================================================================
# EXCEÇÃO
# =====================================================================

class WalDecodeError(RuntimeError):
    pass


# =====================================================================
# CRC32
# =====================================================================

def crc32(data: bytes) -> int:
    """
    CRC32 padrão, compatível com a implementação da v2.1 MQL5.
    """
    return zlib.crc32(data) & 0xFFFFFFFF


def fnv1a64(data: bytes) -> int:
    value = 0xCBF29CE484222325
    for byte in data:
        value ^= byte
        value = (value * 0x100000001B3) & 0xFFFFFFFFFFFFFFFF
    return value


# =====================================================================
# METADATA PELO NOME DO ARQUIVO
# =====================================================================

def parse_filename(path: Path) -> WalMetadata:

    match = FILE_PATTERN.match(path.name)

    if not match:
        raise WalDecodeError(
            f"Nome não corresponde ao WAL 2.1: {path.name}"
        )

    kind, symbol, date_text, hour, version_text = match.groups()

    return WalMetadata(
        path=path,
        kind_name=kind.lower(),
        symbol=symbol,
        date_text=date_text,
        hour=int(hour),
        version_text=version_text,
    )


# =====================================================================
# DECODIFICAR HEADER WAL
# =====================================================================

def decode_fixed_utf8(raw: bytes) -> str:
    return raw.split(b"\x00", 1)[0].decode(
        "utf-8",
        errors="replace",
    )


def decode_wal_header(mm: mmap.mmap) -> dict[str, Any]:

    if len(mm) < 8:
        raise WalDecodeError("Arquivo menor que o prefixo TWAL.")

    magic, version_major, version_minor = struct.unpack_from(
        "<IHH",
        mm,
        0,
    )

    if mm[:4] != WAL_MAGIC:
        raise WalDecodeError(
            f"Magic WAL inválido: {mm[:4]!r}"
        )

    version = (version_major, version_minor)

    if version not in SUPPORTED_WAL_VERSIONS:
        raise WalDecodeError(
            f"Versão WAL não suportada: {version_major}.{version_minor}."
        )

    if version == (2, 1):
        layout = WAL_HEADER_V21
    else:
        layout = WAL_HEADER_V22

    if len(mm) < layout.size:
        raise WalDecodeError("Arquivo menor que WalFileHeader.")

    raw = mm[:layout.size]
    calculated_crc = crc32(raw[:-4])
    stored_crc = struct.unpack_from("<I", raw, len(raw) - 4)[0]

    if calculated_crc != stored_crc:
        raise WalDecodeError(
            "CRC32 do cabeçalho WAL inválido: "
            f"armazenado={stored_crc:08X} "
            f"calculado={calculated_crc:08X}"
        )

    if version == (2, 1):
        (
            _, _, _, kind, header_size,
            primary_size, secondary_size, trailer_size,
            created_wall_time_s, point, digits, _,
        ) = WAL_HEADER_V21.unpack(raw)

        result = {
            "version_major": 2,
            "version_minor": 1,
            "wal_version": "2.1",
            "kind": kind,
            "header_size": header_size,
            "session_size": 0,
            "primary_size": primary_size,
            "secondary_size": secondary_size,
            "trailer_size": trailer_size,
            "created_wall_time_s": created_wall_time_s,
            "point": point,
            "digits": digits,
            "partition_basis": None,
            "partition_basis_name": "LEGACY_FILENAME_LOCAL_TIME",
            "symbol": None,
            "symbol_hash": None,
            "local_utc_offset_s": None,
            "trade_server_utc_offset_s": None,
            "header_crc32": stored_crc,
            "header_crc_valid": True,
        }

        if header_size != WAL_HEADER_V21.size:
            raise WalDecodeError(
                f"header_size={header_size}; esperado={WAL_HEADER_V21.size}"
            )

        expected_primary = (
            TICK_RECORD_V21.size
            if kind == WAL_KIND_TICK
            else BOOK_HEADER_V21.size
        )
        expected_secondary = (
            0 if kind == WAL_KIND_TICK else BOOK_LEVEL_V21.size
        )
        expected_trailer = (
            0 if kind == WAL_KIND_TICK else BOOK_TRAILER_V21.size
        )

    else:
        (
            _, _, _, kind, header_size, session_size,
            primary_size, secondary_size, trailer_size,
            created_local_time_s, created_utc_time_s,
            local_utc_offset_s, trade_server_utc_offset_s,
            partition_basis, point, digits, symbol_hash,
            symbol_raw, _,
        ) = WAL_HEADER_V22.unpack(raw)

        symbol = decode_fixed_utf8(symbol_raw)

        if fnv1a64(symbol.encode("utf-8")) != symbol_hash:
            raise WalDecodeError(
                "Hash FNV-1a do símbolo no cabeçalho é inválido."
            )

        result = {
            "version_major": 2,
            "version_minor": 2,
            "wal_version": "2.2",
            "kind": kind,
            "header_size": header_size,
            "session_size": session_size,
            "primary_size": primary_size,
            "secondary_size": secondary_size,
            "trailer_size": trailer_size,
            "created_local_time_s": created_local_time_s,
            "created_utc_time_s": created_utc_time_s,
            "local_utc_offset_s": local_utc_offset_s,
            "trade_server_utc_offset_s": trade_server_utc_offset_s,
            "partition_basis": partition_basis,
            "partition_basis_name": PARTITION_BASIS.get(
                partition_basis,
                f"UNKNOWN_{partition_basis}",
            ),
            "point": point,
            "digits": digits,
            "symbol": symbol,
            "symbol_hash": symbol_hash,
            "header_crc32": stored_crc,
            "header_crc_valid": True,
        }

        if header_size != WAL_HEADER_V22.size:
            raise WalDecodeError(
                f"header_size={header_size}; esperado={WAL_HEADER_V22.size}"
            )

        if session_size != SESSION_RECORD_V22.size:
            raise WalDecodeError(
                "WalSessionRecordV22 possui tamanho inesperado."
            )

        expected_primary = (
            TICK_RECORD_V22.size
            if kind == WAL_KIND_TICK
            else BOOK_HEADER_V22.size
        )
        expected_secondary = (
            0 if kind == WAL_KIND_TICK else BOOK_LEVEL_V22.size
        )
        expected_trailer = (
            0 if kind == WAL_KIND_TICK else BOOK_TRAILER_V22.size
        )

    if kind not in (WAL_KIND_TICK, WAL_KIND_BOOK):
        raise WalDecodeError(f"Tipo WAL desconhecido: {kind}")

    if primary_size != expected_primary:
        raise WalDecodeError("Primary record possui tamanho inesperado.")
    if secondary_size != expected_secondary:
        raise WalDecodeError("Secondary record possui tamanho inesperado.")
    if trailer_size != expected_trailer:
        raise WalDecodeError("Trailer record possui tamanho inesperado.")

    return result


# =====================================================================
# SESSION METADATA WAL 2.2
# =====================================================================

def decode_session_record(
    mm: mmap.mmap,
    offset: int,
    metadata: WalMetadata,
) -> tuple[dict[str, Any], int]:

    end = offset + SESSION_RECORD_V22.size
    if end > len(mm):
        raise WalDecodeError("WalSessionRecordV22 truncado.")

    raw = mm[offset:end]
    if raw[:4] != SESSION_MAGIC:
        raise WalDecodeError("Magic SESS inválido.")

    values = SESSION_RECORD_V22.unpack(raw)
    (
        _, record_size, session_id,
        started_local_time_s, started_utc_time_s,
        local_utc_offset_s, trade_server_utc_offset_s,
        flags, chart_id, account_hash,
        terminal_build, collector_build,
        timer_ms, flush_ms, watchdog_ms, stale_ms,
        inactivity_ms, reserved,
        symbol_raw, server_raw, company_raw, collector_raw,
        stored_crc,
    ) = values

    if record_size != SESSION_RECORD_V22.size:
        raise WalDecodeError(
            f"SESS record_size={record_size}; "
            f"esperado={SESSION_RECORD_V22.size}"
        )

    calculated_crc = crc32(raw[:-4])
    if calculated_crc != stored_crc:
        raise WalDecodeError(
            "CRC32 SESS inválido: "
            f"armazenado={stored_crc:08X} "
            f"calculado={calculated_crc:08X}"
        )

    symbol = decode_fixed_utf8(symbol_raw)

    row = {
        "file_symbol": metadata.symbol,
        "symbol": symbol,
        "symbol_matches_filename": symbol == metadata.symbol,
        "session_id": session_id,
        "started_local_time_s": started_local_time_s,
        "started_utc_time_s": started_utc_time_s,
        "local_utc_offset_s": local_utc_offset_s,
        "trade_server_utc_offset_s": trade_server_utc_offset_s,
        "chart_id": chart_id,
        "account_hash": account_hash,
        "terminal_build": terminal_build,
        "collector_build": collector_build,
        "timer_ms": timer_ms,
        "flush_ms": flush_ms,
        "watchdog_ms": watchdog_ms,
        "stale_ms": stale_ms,
        "inactivity_ms": inactivity_ms,
        "collect_ticks": bool(flags & SESSION_FLAG_TICKS),
        "collect_book": bool(flags & SESSION_FLAG_BOOK),
        "watchdog_write_book": bool(
            flags & SESSION_FLAG_WATCHDOG_WRITE
        ),
        "use_common_folder": bool(
            flags & SESSION_FLAG_COMMON_FOLDER
        ),
        "verbose_book_debug": bool(
            flags & SESSION_FLAG_VERBOSE_BOOK
        ),
        "session_flags": flags,
        "server": decode_fixed_utf8(server_raw),
        "company": decode_fixed_utf8(company_raw),
        "collector": decode_fixed_utf8(collector_raw),
        "reserved": reserved,
        "crc32": stored_crc,
        "file_offset": offset,
        "started_local_datetime_naive": pd.to_datetime(
            started_local_time_s,
            unit="s",
            errors="coerce",
        ),
        "started_utc_datetime": pd.to_datetime(
            started_utc_time_s,
            unit="s",
            utc=True,
            errors="coerce",
        ),
    }

    return row, end


def find_next_magic(
    mm: mmap.mmap,
    start: int,
    magics: tuple[bytes, ...],
) -> int:
    positions = [mm.find(magic, start) for magic in magics]
    valid = [position for position in positions if position >= 0]
    return min(valid) if valid else -1


# =====================================================================
# SEQUENCE QUALITY
# =====================================================================

def sequence_quality(
    df: pd.DataFrame,
) -> dict[str, int]:

    if df.empty:
        return {
            "sequence_gaps": 0,
            "sequence_duplicates": 0,
            "sequence_reversals": 0,
        }

    diffs = (
        df.groupby("session_id", sort=False)["sequence"]
        .diff()
    )

    return {
        "sequence_gaps": int((diffs > 1).sum()),
        "sequence_duplicates": int((diffs == 0).sum()),
        "sequence_reversals": int((diffs < 0).sum()),
    }


def book_event_sequence_quality(
    df: pd.DataFrame,
) -> dict[str, int]:

    if df.empty or "source_event_sequence" not in df:
        return {
            "book_event_gap_transitions": 0,
            "book_event_missing_count": 0,
            "book_event_duplicates": 0,
            "book_event_reversals": 0,
        }

    events = df[df["source"] == 2]
    diffs = (
        events.groupby("session_id", sort=False)[
            "source_event_sequence"
        ]
        .diff()
    )
    gaps = diffs[diffs > 1]

    return {
        "book_event_gap_transitions": int((diffs > 1).sum()),
        "book_event_missing_count": int((gaps - 1).sum()),
        "book_event_duplicates": int((diffs == 0).sum()),
        "book_event_reversals": int((diffs < 0).sum()),
    }


# =====================================================================
# TICK DECODER
# =====================================================================

def decode_ticks(
    mm: mmap.mmap,
    header: dict[str, Any],
    metadata: WalMetadata,
) -> tuple[pd.DataFrame, pd.DataFrame, dict[str, Any]]:

    offset = header["header_size"]
    rows: list[dict[str, Any]] = []
    session_rows: list[dict[str, Any]] = []

    crc_errors = 0
    magic_errors = 0
    session_errors = 0
    resync_count = 0

    is_v22 = header["version_minor"] == 2
    record_layout = TICK_RECORD_V22 if is_v22 else TICK_RECORD_V21

    while offset < len(mm):

        if is_v22 and mm[offset:offset + 4] == SESSION_MAGIC:
            try:
                session, offset = decode_session_record(
                    mm,
                    offset,
                    metadata,
                )
                session_rows.append(session)
            except WalDecodeError:
                session_errors += 1
                new_offset = find_next_magic(
                    mm,
                    offset + 1,
                    (SESSION_MAGIC, TICK_MAGIC),
                )
                if new_offset < 0:
                    break
                offset = new_offset
                resync_count += 1
            continue

        if offset + record_layout.size > len(mm):
            break

        raw = mm[offset:offset + record_layout.size]

        if raw[:4] != TICK_MAGIC:
            magic_errors += 1
            if not is_v22:
                offset += record_layout.size
                continue
            new_offset = find_next_magic(
                mm,
                offset + 1,
                (SESSION_MAGIC, TICK_MAGIC),
            )
            if new_offset < 0:
                break
            offset = new_offset
            resync_count += 1
            continue

        stored_crc = struct.unpack_from(
            "<I",
            raw,
            len(raw) - 4,
        )[0]
        crc_ok = crc32(raw[:-4]) == stored_crc
        if not crc_ok:
            crc_errors += 1
            if is_v22:
                new_offset = find_next_magic(
                    mm,
                    offset + 1,
                    (SESSION_MAGIC, TICK_MAGIC),
                )
                if new_offset < 0:
                    break
                offset = new_offset
                resync_count += 1
            else:
                offset += record_layout.size
            continue

        if is_v22:
            (
                _, session_id, sequence, exchange_time_msc,
                capture_local_time_s, capture_utc_time_s,
                capture_monotonic_us, capture_batch_id,
                capture_batch_index, capture_batch_size,
                write_monotonic_us, bid, ask, last,
                volume, volume_real, flags, _,
            ) = TICK_RECORD_V22.unpack(raw)

            row = {
                "symbol": header["symbol"] or metadata.symbol,
                "filename_symbol": metadata.symbol,
                "wal_version": "2.2",
                "session_id": session_id,
                "sequence": sequence,
                "exchange_time_msc": exchange_time_msc,
                "capture_local_time_s": capture_local_time_s,
                "capture_utc_time_s": capture_utc_time_s,
                "capture_monotonic_us": capture_monotonic_us,
                "capture_batch_id": capture_batch_id,
                "capture_batch_index": capture_batch_index,
                "capture_batch_size": capture_batch_size,
                "write_monotonic_us": write_monotonic_us,
                "local_utc_offset_s": header[
                    "local_utc_offset_s"
                ],
                "trade_server_utc_offset_s": header[
                    "trade_server_utc_offset_s"
                ],
                "bid": bid,
                "ask": ask,
                "last": last,
                "volume": volume,
                "volume_real": volume_real,
                "flags": flags,
                "crc32": stored_crc,
                "file_offset": offset,
            }

        else:
            (
                _, session_id, sequence, exchange_time_msc,
                ingest_wall_time_s, ingest_monotonic_us,
                bid, ask, last, volume, volume_real, flags, _,
            ) = TICK_RECORD_V21.unpack(raw)

            row = {
                "symbol": metadata.symbol,
                "filename_symbol": metadata.symbol,
                "wal_version": "2.1",
                "session_id": session_id,
                "sequence": sequence,
                "exchange_time_msc": exchange_time_msc,
                "ingest_wall_time_s": ingest_wall_time_s,
                "ingest_monotonic_us": ingest_monotonic_us,
                "bid": bid,
                "ask": ask,
                "last": last,
                "volume": volume,
                "volume_real": volume_real,
                "flags": flags,
                "crc32": stored_crc,
                "file_offset": offset,
            }

        rows.append(row)
        offset += record_layout.size

    trailing_bytes = len(mm) - offset
    df = pd.DataFrame(rows)
    sessions_df = pd.DataFrame(session_rows)

    if not df.empty:
        df = enrich_ticks(df)

    if not sessions_df.empty:
        sessions_df = sessions_df.drop_duplicates(
            subset=["session_id"],
            keep="first",
        ).reset_index(drop=True)

    quality = {
        "valid_tick_records": len(df),
        "tick_crc_errors": crc_errors,
        "tick_magic_errors": magic_errors,
        "session_record_errors": session_errors,
        "session_metadata_records": len(sessions_df),
        "tick_resync_count": resync_count,
        "trailing_bytes": trailing_bytes,
    }

    quality.update(sequence_quality(df))

    return df, sessions_df, quality


# =====================================================================
# TICK DERIVED FIELDS
# =====================================================================

def enrich_ticks(df: pd.DataFrame) -> pd.DataFrame:

    df = df.copy()

    flags = df["flags"].astype(np.uint32)

    df["flag_bid"] = (
        flags & TICK_FLAG_BID
    ) != 0

    df["flag_ask"] = (
        flags & TICK_FLAG_ASK
    ) != 0

    df["flag_last"] = (
        flags & TICK_FLAG_LAST
    ) != 0

    df["flag_volume"] = (
        flags & TICK_FLAG_VOLUME
    ) != 0

    df["flag_buy"] = (
        flags & TICK_FLAG_BUY
    ) != 0

    df["flag_sell"] = (
        flags & TICK_FLAG_SELL
    ) != 0

    df["is_trade"] = (
        df["flag_last"]
        | df["flag_buy"]
        | df["flag_sell"]
    )

    buy_only = (
        df["flag_buy"]
        & ~df["flag_sell"]
    )

    sell_only = (
        df["flag_sell"]
        & ~df["flag_buy"]
    )

    df["aggressor_side"] = np.select(
        [
            buy_only,
            sell_only,
            df["flag_buy"] & df["flag_sell"],
        ],
        [
            "BUY",
            "SELL",
            "AMBIGUOUS",
        ],
        default="NONE",
    )

    df["buy_trade"] = df["aggressor_side"] == "BUY"
    df["sell_trade"] = df["aggressor_side"] == "SELL"
    df["ambiguous_trade"] = (
        df["aggressor_side"] == "AMBIGUOUS"
    )

    # Volume só é interpretado como volume de negócio
    # quando o tick é de trade.

    effective_volume = np.where(
        df["volume_real"] > 0,
        df["volume_real"],
        df["volume"].astype(float),
    )

    df["trade_volume"] = np.where(
        df["is_trade"],
        effective_volume,
        np.nan,
    )

    df["signed_volume"] = np.select(
        [
            buy_only,
            sell_only,
        ],
        [
            effective_volume,
            -effective_volume,
        ],
        default=np.nan,
    )

    # -------------------------------------------------------------
    # Quote microstructure
    # -------------------------------------------------------------

    df["spread_raw"] = df["ask"] - df["bid"]
    df["mid_raw"] = (df["ask"] + df["bid"]) / 2.0

    df["is_locked_quote"] = (
        (df["bid"] > 0)
        & (df["ask"] > 0)
        & (df["ask"] == df["bid"])
    )

    df["is_crossed_quote"] = (
        (df["bid"] > 0)
        & (df["ask"] > 0)
        & (df["ask"] < df["bid"])
    )

    df["quote_valid"] = (
        (df["bid"] > 0)
        & (df["ask"] > 0)
        & (df["ask"] >= df["bid"])
    )

    df["spread"] = np.where(
        df["quote_valid"],
        df["spread_raw"],
        np.nan,
    )

    df["mid"] = np.where(
        df["quote_valid"],
        df["mid_raw"],
        np.nan,
    )

    df["spread_bps"] = np.where(
        df["mid"] > 0,
        df["spread"] / df["mid"] * 10_000,
        np.nan,
    )

    # -------------------------------------------------------------
    # Inter-arrival
    # -------------------------------------------------------------

    df["interarrival_exchange_ms"] = (
        df.groupby(
            "session_id",
            sort=False,
        )["exchange_time_msc"]
        .diff()
    )

    if "capture_monotonic_us" in df.columns:

        capture_diff = (
            df.groupby(
                "session_id",
                sort=False,
            )["capture_monotonic_us"]
            .diff()
        )

        batch_changed = (
            df.groupby(
                "session_id",
                sort=False,
            )["capture_batch_id"]
            .diff()
            .fillna(0)
            != 0
        )

        df["interbatch_capture_us"] = np.where(
            batch_changed,
            capture_diff,
            np.nan,
        )

        df["batch_processing_offset_us"] = (
            df["write_monotonic_us"]
            - df["capture_monotonic_us"]
        )

    else:

        df["interarrival_ingest_us"] = (
            df.groupby(
                "session_id",
                sort=False,
            )["ingest_monotonic_us"]
            .diff()
        )

    # -------------------------------------------------------------
    # CVD baseado exclusivamente nas flags fornecidas pelo feed
    # -------------------------------------------------------------

    df["cvd_flag_based"] = (
        df["signed_volume"]
        .fillna(0)
        .groupby(df["session_id"])
        .cumsum()
    )

    # -------------------------------------------------------------
    # Datas apenas para visualização.
    #
    # Não atribuímos timezone porque o protocolo WAL ainda não
    # contém informação explícita de timezone do servidor/local.
    # -------------------------------------------------------------

    df["exchange_datetime_naive"] = pd.to_datetime(
        df["exchange_time_msc"],
        unit="ms",
        errors="coerce",
    )

    if "capture_utc_time_s" in df.columns:

        df["exchange_datetime_utc"] = pd.to_datetime(
            df["exchange_time_msc"]
            - df["trade_server_utc_offset_s"] * 1000,
            unit="ms",
            utc=True,
            errors="coerce",
        )

        df["capture_local_datetime_naive"] = pd.to_datetime(
            df["capture_local_time_s"],
            unit="s",
            errors="coerce",
        )

        df["capture_utc_datetime"] = pd.to_datetime(
            df["capture_utc_time_s"],
            unit="s",
            utc=True,
            errors="coerce",
        )

    else:

        df["ingest_datetime_naive"] = pd.to_datetime(
            df["ingest_wall_time_s"],
            unit="s",
            errors="coerce",
        )

    return df


# =====================================================================
# TICK AGGREGATION 1 SECOND
# =====================================================================

def aggregate_ticks_1s(
    df: pd.DataFrame,
) -> pd.DataFrame:

    if df.empty:
        return pd.DataFrame()

    work = df.copy()

    work["exchange_second"] = (
        work["exchange_time_msc"] // 1000
    )

    work["buy_volume"] = np.where(
        work["aggressor_side"] == "BUY",
        work["trade_volume"],
        0.0,
    )

    work["sell_volume"] = np.where(
        work["aggressor_side"] == "SELL",
        work["trade_volume"],
        0.0,
    )

    result = (
        work.groupby(
            [
                "symbol",
                "session_id",
                "exchange_second",
            ],
            sort=False,
        )
        .agg(
            event_count=("sequence", "size"),
            trade_count=("is_trade", "sum"),

            buy_trade_count=(
                "buy_trade",
                "sum",
            ),

            sell_trade_count=(
                "sell_trade",
                "sum",
            ),

            ambiguous_trade_count=(
                "ambiguous_trade",
                "sum",
            ),

            buy_volume=(
                "buy_volume",
                "sum",
            ),

            sell_volume=(
                "sell_volume",
                "sum",
            ),

            signed_volume=(
                "signed_volume",
                "sum",
            ),

            bid_last=("bid", "last"),
            ask_last=("ask", "last"),
            last_price=("last", "last"),

            mid_last=("mid", "last"),

            spread_mean=("spread", "mean"),

            spread_bps_mean=(
                "spread_bps",
                "mean",
            ),

            spread_bps_median=(
                "spread_bps",
                "median",
            ),

            cvd_last=(
                "cvd_flag_based",
                "last",
            ),
        )
        .reset_index()
    )

    result["exchange_datetime_naive"] = pd.to_datetime(
        result["exchange_second"],
        unit="s",
        errors="coerce",
    )

    result["mid_return_bps"] = (
        result.groupby(
            "session_id",
            sort=False,
        )["mid_last"]
        .pct_change()
        * 10_000
    )

    return result


# =====================================================================
# BOOK DECODER
# =====================================================================

def decode_book(
    mm: mmap.mmap,
    header: dict[str, Any],
    metadata: WalMetadata,
) -> tuple[
    pd.DataFrame,
    pd.DataFrame,
    pd.DataFrame,
    dict[str, Any],
]:

    offset = header["header_size"]

    level_rows: list[dict[str, Any]] = []
    feature_rows: list[dict[str, Any]] = []
    session_rows: list[dict[str, Any]] = []

    valid_snapshots = 0

    crc_errors = 0
    structural_errors = 0
    truncated_snapshots = 0
    resync_count = 0
    session_errors = 0

    is_v22 = header["version_minor"] == 2
    book_header_layout = (
        BOOK_HEADER_V22 if is_v22 else BOOK_HEADER_V21
    )
    book_level_layout = (
        BOOK_LEVEL_V22 if is_v22 else BOOK_LEVEL_V21
    )
    book_trailer_layout = (
        BOOK_TRAILER_V22 if is_v22 else BOOK_TRAILER_V21
    )

    while offset < len(mm):

        if is_v22 and mm[offset:offset + 4] == SESSION_MAGIC:

            try:
                session, offset = decode_session_record(
                    mm,
                    offset,
                    metadata,
                )
                session_rows.append(session)
            except WalDecodeError:
                session_errors += 1
                new_offset = find_next_magic(
                    mm,
                    offset + 1,
                    (SESSION_MAGIC, BOOK_MAGIC),
                )
                if new_offset < 0:
                    break
                offset = new_offset
                resync_count += 1

            continue

        # ---------------------------------------------------------
        # Espaço insuficiente para novo header
        # ---------------------------------------------------------

        if offset + book_header_layout.size > len(mm):
            break

        # ---------------------------------------------------------
        # Procurar BOOK
        # ---------------------------------------------------------

        if mm[offset:offset + 4] != BOOK_MAGIC:

            new_offset = find_next_magic(
                mm,
                offset + 1,
                (SESSION_MAGIC, BOOK_MAGIC)
                if is_v22
                else (BOOK_MAGIC,),
            )

            if new_offset < 0:
                break

            structural_errors += 1
            resync_count += 1

            offset = new_offset
            continue

        header_offset = offset

        raw_header = mm[
            offset:
            offset + book_header_layout.size
        ]

        if is_v22:
            (
                magic,
                session_id,
                sequence,
                source,
                source_event_sequence,
                capture_local_time_s,
                capture_utc_time_s,
                capture_monotonic_us,
                reference_tick_time_msc,
                reference_bid,
                reference_ask,
                reference_last,
                levels,
                book_state_hash,
            ) = BOOK_HEADER_V22.unpack(raw_header)
        else:
            (
                magic,
                session_id,
                sequence,
                source,
                source_event_sequence,
                capture_local_time_s,
                capture_monotonic_us,
                reference_tick_time_msc,
                reference_bid,
                reference_ask,
                reference_last,
                levels,
            ) = BOOK_HEADER_V21.unpack(raw_header)
            capture_utc_time_s = None
            book_state_hash = None

        # Sanity check para evitar interpretar bytes corrompidos
        # como milhares de níveis.

        if levels > 10_000:

            structural_errors += 1

            new_offset = find_next_magic(
                mm,
                offset + 1,
                (SESSION_MAGIC, BOOK_MAGIC)
                if is_v22
                else (BOOK_MAGIC,),
            )

            if new_offset < 0:
                break

            resync_count += 1
            offset = new_offset

            continue

        levels_offset = (
            header_offset
            + book_header_layout.size
        )

        levels_bytes = (
            levels
            * book_level_layout.size
        )

        trailer_offset = (
            levels_offset
            + levels_bytes
        )

        end_offset = (
            trailer_offset
            + book_trailer_layout.size
        )

        # ---------------------------------------------------------
        # Snapshot incompleto
        # ---------------------------------------------------------

        if end_offset > len(mm):

            truncated_snapshots += 1

            # Pode existir outro BOOK depois de um fragmento
            # incompleto devido a reinicialização do EA.

            new_offset = find_next_magic(
                mm,
                offset + 1,
                (SESSION_MAGIC, BOOK_MAGIC)
                if is_v22
                else (BOOK_MAGIC,),
            )

            if new_offset < 0:
                break

            resync_count += 1
            offset = new_offset
            continue

        raw_levels = mm[
            levels_offset:
            trailer_offset
        ]

        raw_trailer = mm[
            trailer_offset:
            end_offset
        ]

        (
            trailer_magic,
            trailer_sequence,
            trailer_levels,
            payload_bytes,
            stored_crc,
        ) = book_trailer_layout.unpack(raw_trailer)

        trailer_magic_ok = (
            raw_trailer[:4]
            == BEND_MAGIC
        )

        expected_payload_bytes = (
            book_header_layout.size
            + levels_bytes
        )

        structural_ok = (
            trailer_magic_ok
            and trailer_sequence == sequence
            and trailer_levels == levels
            and payload_bytes == expected_payload_bytes
        )

        # ---------------------------------------------------------
        # Trailer inválido
        # ---------------------------------------------------------

        if not structural_ok:

            structural_errors += 1

            new_offset = find_next_magic(
                mm,
                offset + 1,
                (SESSION_MAGIC, BOOK_MAGIC)
                if is_v22
                else (BOOK_MAGIC,),
            )

            if new_offset < 0:
                break

            resync_count += 1
            offset = new_offset
            continue

        # ---------------------------------------------------------
        # CRC snapshot
        # ---------------------------------------------------------

        calculated_crc = crc32(
            raw_header + raw_levels
        )

        if calculated_crc != stored_crc:

            crc_errors += 1

            # A estrutura continua conhecida.
            # Podemos avançar diretamente para o próximo snapshot.

            offset = end_offset
            continue

        # ---------------------------------------------------------
        # Decodificação dos níveis
        # ---------------------------------------------------------

        decoded_levels: list[
            tuple[int, float, int, float]
        ] = []

        for i in range(levels):

            position = (
                levels_offset
                + i * book_level_layout.size
            )

            record = book_level_layout.unpack_from(
                mm,
                position,
            )

            decoded_levels.append(record)

        # ---------------------------------------------------------
        # Calcular features do snapshot
        # ---------------------------------------------------------

        feature = calculate_book_features(
            metadata=metadata,
            session_id=session_id,
            sequence=sequence,
            source=source,
            source_event_sequence=source_event_sequence,
            capture_local_time_s=capture_local_time_s,
            capture_utc_time_s=capture_utc_time_s,
            capture_monotonic_us=capture_monotonic_us,
            reference_tick_time_msc=reference_tick_time_msc,
            reference_bid=reference_bid,
            reference_ask=reference_ask,
            reference_last=reference_last,
            decoded_levels=decoded_levels,
            file_offset=header_offset,
            crc=stored_crc,
            wal_version=header["wal_version"],
            book_state_hash=book_state_hash,
        )

        feature_rows.append(feature)

        # ---------------------------------------------------------
        # Ranking por lado
        # ---------------------------------------------------------

        bids = sorted(
            [
                x
                for x in decoded_levels
                if x[0] == 2
            ],
            key=lambda x: x[1],
            reverse=True,
        )

        asks = sorted(
            [
                x
                for x in decoded_levels
                if x[0] == 1
            ],
            key=lambda x: x[1],
        )

        bid_rank = {
            price: rank
            for rank, (
                _,
                price,
                _,
                _,
            ) in enumerate(
                bids,
                start=1,
            )
        }

        ask_rank = {
            price: rank
            for rank, (
                _,
                price,
                _,
                _,
            ) in enumerate(
                asks,
                start=1,
            )
        }

        # ---------------------------------------------------------
        # Long-format levels
        # ---------------------------------------------------------

        for raw_index, (
            book_type,
            price,
            volume,
            volume_real,
        ) in enumerate(decoded_levels):

            side = BOOK_SIDE.get(
                book_type,
                f"UNKNOWN_{book_type}",
            )

            if book_type == 2:
                level_rank = bid_rank.get(price)

            elif book_type == 1:
                level_rank = ask_rank.get(price)

            else:
                level_rank = None

            quantity = (
                volume_real
                if volume_real > 0
                else float(volume)
            )

            level_rows.append(
                {
                    "symbol": header["symbol"] or metadata.symbol,
                    "filename_symbol": metadata.symbol,
                    "wal_version": header["wal_version"],

                    "session_id": session_id,
                    "snapshot_sequence": sequence,

                    "source": source,
                    "source_name": BOOK_SOURCE.get(
                        source,
                        f"UNKNOWN_{source}",
                    ),

                    "source_event_sequence":
                        source_event_sequence,

                    "capture_local_time_s":
                        capture_local_time_s,

                    "capture_utc_time_s":
                        capture_utc_time_s,

                    "capture_monotonic_us":
                        capture_monotonic_us,

                    "reference_tick_time_msc":
                        reference_tick_time_msc,

                    "book_type": book_type,

                    "book_type_name":
                        BOOK_TYPE.get(
                            book_type,
                            f"UNKNOWN_{book_type}",
                        ),

                    "side": side,

                    "raw_index": raw_index,

                    "level_rank": level_rank,

                    "price": price,
                    "volume": volume,
                    "volume_real": volume_real,
                    "quantity": quantity,

                    "snapshot_crc32":
                        stored_crc,

                    "snapshot_file_offset":
                        header_offset,

                    "book_state_hash":
                        book_state_hash,
                }
            )

        valid_snapshots += 1

        offset = end_offset

    levels_df = pd.DataFrame(level_rows)

    features_df = pd.DataFrame(feature_rows)

    sessions_df = pd.DataFrame(session_rows)

    if not sessions_df.empty:
        sessions_df = sessions_df.drop_duplicates(
            subset=["session_id"],
            keep="first",
        ).reset_index(drop=True)

    if not features_df.empty:

        features_df[
            "book_interarrival_us"
        ] = (
            features_df.groupby(
                "session_id",
                sort=False,
            )["capture_monotonic_us"]
            .diff()
        )

        features_df["capture_local_datetime_naive"] = pd.to_datetime(
            features_df["capture_local_time_s"],
            unit="s",
            errors="coerce",
        )

        if features_df["capture_utc_time_s"].notna().any():
            features_df["capture_utc_datetime"] = pd.to_datetime(
                features_df["capture_utc_time_s"],
                unit="s",
                utc=True,
                errors="coerce",
            )

        # Movimento do mid entre snapshots consecutivos.
        # Usado apenas como diagnóstico estatístico.

        future_mid = (
            features_df.groupby(
                "session_id",
                sort=False,
            )["mid"]
            .shift(-1)
        )

        features_df[
            "next_snapshot_mid_return_bps"
        ] = np.where(
            features_df["mid"] > 0,
            (
                future_mid
                / features_df["mid"]
                - 1
            ) * 10_000,
            np.nan,
        )

        features_df[
            "reference_tick_datetime_naive"
        ] = pd.to_datetime(
            features_df[
                "reference_tick_time_msc"
            ],
            unit="ms",
            errors="coerce",
        )

    if not levels_df.empty:

        levels_df["capture_local_datetime_naive"] = pd.to_datetime(
            levels_df["capture_local_time_s"],
            unit="s",
            errors="coerce",
        )

        if levels_df["capture_utc_time_s"].notna().any():
            levels_df["capture_utc_datetime"] = pd.to_datetime(
                levels_df["capture_utc_time_s"],
                unit="s",
                utc=True,
                errors="coerce",
            )

        levels_df[
            "reference_tick_datetime_naive"
        ] = pd.to_datetime(
            levels_df[
                "reference_tick_time_msc"
            ],
            unit="ms",
            errors="coerce",
        )

    quality = {
        "valid_book_snapshots": valid_snapshots,
        "book_crc_errors": crc_errors,
        "book_structural_errors": structural_errors,
        "book_truncated_snapshots": truncated_snapshots,
        "book_resync_count": resync_count,
        "book_level_rows": len(levels_df),
        "session_record_errors": session_errors,
        "session_metadata_records": len(sessions_df),
    }

    quality.update(
        sequence_quality(features_df)
    )

    quality.update(
        book_event_sequence_quality(features_df)
    )

    return (
        levels_df,
        features_df,
        sessions_df,
        quality,
    )


# =====================================================================
# BOOK FEATURES
# =====================================================================

def calculate_book_features(
    *,
    metadata: WalMetadata,
    session_id: int,
    sequence: int,
    source: int,
    source_event_sequence: int,
    capture_local_time_s: int,
    capture_utc_time_s: int | None,
    capture_monotonic_us: int,
    reference_tick_time_msc: int,
    reference_bid: float,
    reference_ask: float,
    reference_last: float,
    decoded_levels: list[
        tuple[int, float, int, float]
    ],
    file_offset: int,
    crc: int,
    wal_version: str,
    book_state_hash: int | None,
) -> dict[str, Any]:

    records = []

    for (
        book_type,
        price,
        volume,
        volume_real,
    ) in decoded_levels:

        quantity = (
            volume_real
            if volume_real > 0
            else float(volume)
        )

        records.append(
            {
                "type": book_type,
                "price": price,
                "quantity": quantity,
            }
        )

    bids = sorted(
        [
            x for x in records
            if x["type"] == 2
            and x["price"] > 0
        ],
        key=lambda x: x["price"],
        reverse=True,
    )

    asks = sorted(
        [
            x for x in records
            if x["type"] == 1
            and x["price"] > 0
        ],
        key=lambda x: x["price"],
    )

    best_bid = (
        bids[0]["price"]
        if bids else np.nan
    )

    best_ask = (
        asks[0]["price"]
        if asks else np.nan
    )

    best_bid_qty = (
        bids[0]["quantity"]
        if bids else np.nan
    )

    best_ask_qty = (
        asks[0]["quantity"]
        if asks else np.nan
    )

    if bids and asks:

        mid_raw = (
            best_bid + best_ask
        ) / 2.0

        spread_raw = (
            best_ask - best_bid
        )

        book_valid = spread_raw >= 0
        is_locked_book = spread_raw == 0
        is_crossed_book = spread_raw < 0

        mid = mid_raw if book_valid else np.nan
        spread = spread_raw if book_valid else np.nan

        spread_bps = (
            spread / mid * 10_000
            if book_valid and mid > 0
            else np.nan
        )

        denominator = (
            best_bid_qty
            + best_ask_qty
        )

        if book_valid and denominator > 0:

            microprice = (
                best_ask * best_bid_qty
                + best_bid * best_ask_qty
            ) / denominator

        else:
            microprice = np.nan

    else:

        mid_raw = np.nan
        spread_raw = np.nan
        book_valid = False
        is_locked_book = False
        is_crossed_book = False
        mid = np.nan
        spread = np.nan
        spread_bps = np.nan
        microprice = np.nan

    result: dict[str, Any] = {
        "symbol": metadata.symbol,
        "filename_symbol": metadata.symbol,
        "wal_version": wal_version,

        "session_id": session_id,
        "sequence": sequence,

        "source": source,

        "source_name": BOOK_SOURCE.get(
            source,
            f"UNKNOWN_{source}",
        ),

        "source_event_sequence":
            source_event_sequence,

        "capture_local_time_s":
            capture_local_time_s,

        "capture_utc_time_s":
            capture_utc_time_s,

        "capture_monotonic_us":
            capture_monotonic_us,

        "reference_tick_time_msc":
            reference_tick_time_msc,

        "reference_bid": reference_bid,
        "reference_ask": reference_ask,
        "reference_last": reference_last,

        "levels_total":
            len(decoded_levels),

        "bid_levels":
            len(bids),

        "ask_levels":
            len(asks),

        "best_bid":
            best_bid,

        "best_ask":
            best_ask,

        "best_bid_qty":
            best_bid_qty,

        "best_ask_qty":
            best_ask_qty,

        "book_valid":
            book_valid,

        "is_locked_book":
            is_locked_book,

        "is_crossed_book":
            is_crossed_book,

        "mid_raw":
            mid_raw,

        "spread_raw":
            spread_raw,

        "mid":
            mid,

        "spread":
            spread,

        "spread_bps":
            spread_bps,

        "microprice":
            microprice,

        "microprice_offset":
            microprice - mid
            if np.isfinite(microprice)
            and np.isfinite(mid)
            else np.nan,

        "microprice_offset_bps":
            (
                (microprice - mid)
                / mid
                * 10_000
            )
            if np.isfinite(microprice)
            and np.isfinite(mid)
            and mid > 0
            else np.nan,

        "crc32":
            crc,

        "file_offset":
            file_offset,

        "book_state_hash":
            book_state_hash,
    }

    # -------------------------------------------------------------
    # Profundidade e imbalance multiescala
    # -------------------------------------------------------------

    for k in (
        1,
        3,
        5,
        10,
        20,
    ):

        bid_depth = sum(
            x["quantity"]
            for x in bids[:k]
        )

        ask_depth = sum(
            x["quantity"]
            for x in asks[:k]
        )

        denominator = (
            bid_depth
            + ask_depth
        )

        depth_complete = (
            len(bids) >= k
            and len(asks) >= k
        )

        imbalance = (
            (
                bid_depth
                - ask_depth
            )
            / denominator
            if depth_complete and denominator > 0
            else np.nan
        )

        result[f"bid_depth_{k}"] = (
            bid_depth if depth_complete else np.nan
        )

        result[f"ask_depth_{k}"] = (
            ask_depth if depth_complete else np.nan
        )

        result[f"imbalance_{k}"] = (
            imbalance
        )

        result[f"depth_{k}_complete"] = (
            depth_complete
        )

    # Profundidade total observada

    total_bid = sum(
        x["quantity"]
        for x in bids
    )

    total_ask = sum(
        x["quantity"]
        for x in asks
    )

    denominator = (
        total_bid + total_ask
    )

    result["bid_depth_observed"] = (
        total_bid
    )

    result["ask_depth_observed"] = (
        total_ask
    )

    result["imbalance_observed"] = (
        (total_bid - total_ask)
        / denominator
        if denominator > 0
        else np.nan
    )

    # Market orders caso apareçam no feed

    result["sell_market_quantity"] = sum(
        x["quantity"]
        for x in records
        if x["type"] == 3
    )

    result["buy_market_quantity"] = sum(
        x["quantity"]
        for x in records
        if x["type"] == 4
    )

    return result


# =====================================================================
# SAFE STATISTICS
# =====================================================================

def safe_mean(series: pd.Series) -> float | None:

    data = series.dropna()

    if data.empty:
        return None

    return float(data.mean())


def safe_median(series: pd.Series) -> float | None:

    data = series.dropna()

    if data.empty:
        return None

    return float(data.median())


def safe_std(series: pd.Series) -> float | None:

    data = series.dropna()

    if len(data) < 2:
        return None

    return float(data.std())


def safe_corr(
    df: pd.DataFrame,
    x: str,
    y: str,
) -> float | None:

    if (
        x not in df.columns
        or y not in df.columns
    ):
        return None

    data = df[[x, y]].dropna()

    if len(data) < 3:
        return None

    return float(
        data[x].corr(data[y])
    )


# =====================================================================
# DURAÇÃO POR SESSÃO
# =====================================================================

def observed_duration_seconds(
    df: pd.DataFrame,
) -> float:

    if df.empty:
        return 0.0

    if "capture_monotonic_us" in df.columns:
        time_column = "capture_monotonic_us"
    elif "ingest_monotonic_us" in df.columns:
        time_column = "ingest_monotonic_us"
    else:
        return 0.0

    total_us = 0

    for _, group in df.groupby(
        "session_id",
        sort=False,
    ):

        if len(group) < 2:
            continue

        total_us += (
            group[time_column].max()
            - group[time_column].min()
        )

    return float(total_us) / 1_000_000


# =====================================================================
# TICK ANALYSIS
# =====================================================================

def summarize_ticks(
    df: pd.DataFrame,
) -> dict[str, Any]:

    if df.empty:
        return {}

    duration = (
        observed_duration_seconds(df)
    )

    trades = df[df["is_trade"]]

    buy = trades[
        trades["aggressor_side"]
        == "BUY"
    ]

    sell = trades[
        trades["aggressor_side"]
        == "SELL"
    ]

    ambiguous = trades[
        trades["aggressor_side"]
        == "AMBIGUOUS"
    ]

    final_cvd_by_session = (
        df.groupby("session_id", sort=False)
        .tail(1)["cvd_flag_based"]
        .sum()
    )

    result = {
        "ticks": len(df),

        "observed_seconds":
            duration,

        "events_per_second":
            len(df) / duration
            if duration > 0
            else None,

        "trade_ticks":
            int(df["is_trade"].sum()),

        "buy_trade_ticks":
            len(buy),

        "sell_trade_ticks":
            len(sell),

        "ambiguous_trade_ticks":
            len(ambiguous),

        "buy_volume":
            float(
                buy["trade_volume"]
                .fillna(0)
                .sum()
            ),

        "sell_volume":
            float(
                sell["trade_volume"]
                .fillna(0)
                .sum()
            ),

        "mean_spread":
            safe_mean(
                df["spread"]
            ),

        "median_spread":
            safe_median(
                df["spread"]
            ),

        "mean_spread_bps":
            safe_mean(
                df["spread_bps"]
            ),

        "median_spread_bps":
            safe_median(
                df["spread_bps"]
            ),

        "median_interarrival_exchange_ms":
            safe_median(
                df[
                    "interarrival_exchange_ms"
                ]
            ),

        "valid_quote_ticks":
            int(df["quote_valid"].sum()),

        "invalid_quote_ticks":
            int((~df["quote_valid"]).sum()),

        "crossed_quote_ticks":
            int(df["is_crossed_quote"].sum()),

        "locked_quote_ticks":
            int(df["is_locked_quote"].sum()),

        "final_cvd_flag_based":
            float(
                final_cvd_by_session
            ),
    }

    if "interbatch_capture_us" in df.columns:

        result["median_interbatch_capture_us"] = safe_median(
            df["interbatch_capture_us"]
        )
        result["median_capture_batch_size"] = safe_median(
            df["capture_batch_size"]
        )
        result["median_batch_processing_offset_us"] = safe_median(
            df["batch_processing_offset_us"]
        )
        result["capture_batches"] = int(
            df[["session_id", "capture_batch_id"]]
            .drop_duplicates()
            .shape[0]
        )

    else:

        result["median_interarrival_ingest_us"] = safe_median(
            df["interarrival_ingest_us"]
        )
        result["timestamp_semantics"] = (
            "LEGACY_WRITE_TIME_PER_RECORD"
        )

    return result


# =====================================================================
# BOOK ANALYSIS
# =====================================================================

def summarize_book(
    df: pd.DataFrame,
) -> dict[str, Any]:

    if df.empty:
        return {}

    duration = (
        observed_duration_seconds(df)
    )

    source_counts = (
        df["source_name"]
        .value_counts()
        .to_dict()
    )

    return {
        "snapshots":
            len(df),

        "valid_book_snapshots":
            int(df["book_valid"].sum()),

        "crossed_book_snapshots":
            int(df["is_crossed_book"].sum()),

        "locked_book_snapshots":
            int(df["is_locked_book"].sum()),

        "observed_seconds":
            duration,

        "snapshots_per_second":
            len(df) / duration
            if duration > 0
            else None,

        "median_levels":
            safe_median(
                df["levels_total"]
            ),

        "median_bid_levels":
            safe_median(
                df["bid_levels"]
            ),

        "median_ask_levels":
            safe_median(
                df["ask_levels"]
            ),

        "mean_spread":
            safe_mean(
                df["spread"]
            ),

        "median_spread_bps":
            safe_median(
                df["spread_bps"]
            ),

        "mean_bid_depth_1":
            safe_mean(
                df["bid_depth_1"]
            ),

        "mean_ask_depth_1":
            safe_mean(
                df["ask_depth_1"]
            ),

        "mean_bid_depth_5":
            safe_mean(
                df["bid_depth_5"]
            ),

        "mean_ask_depth_5":
            safe_mean(
                df["ask_depth_5"]
            ),

        "mean_imbalance_1":
            safe_mean(
                df["imbalance_1"]
            ),

        "std_imbalance_1":
            safe_std(
                df["imbalance_1"]
            ),

        "mean_imbalance_5":
            safe_mean(
                df["imbalance_5"]
            ),

        "std_imbalance_5":
            safe_std(
                df["imbalance_5"]
            ),

        "mean_microprice_offset_bps":
            safe_mean(
                df[
                    "microprice_offset_bps"
                ]
            ),

        "median_book_interarrival_us":
            safe_median(
                df[
                    "book_interarrival_us"
                ]
            ),

        # Diagnósticos estatísticos exploratórios.
        #
        # NÃO são tratados como estratégia de negociação.

        "corr_imbalance_1_next_mid":
            safe_corr(
                df,
                "imbalance_1",
                "next_snapshot_mid_return_bps",
            ),

        "corr_imbalance_5_next_mid":
            safe_corr(
                df,
                "imbalance_5",
                "next_snapshot_mid_return_bps",
            ),

        "corr_microprice_next_mid":
            safe_corr(
                df,
                "microprice_offset_bps",
                "next_snapshot_mid_return_bps",
            ),

        "snapshot_sources":
            source_counts,
    }


# =====================================================================
# PARQUET WRITER
# =====================================================================

def write_parquet(
    df: pd.DataFrame,
    destination: Path,
) -> None:

    if df.empty:
        return

    destination.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    table = pa.Table.from_pandas(
        df,
        preserve_index=False,
    )

    pq.write_table(
        table,
        destination,
        compression="zstd",
        use_dictionary=True,
        write_statistics=True,
    )


# =====================================================================
# PARTITION PATH
# =====================================================================

def partition_dir(
    root: Path,
    dataset: str,
    metadata: WalMetadata,
) -> Path:

    date = (
        f"{metadata.date_text[:4]}-"
        f"{metadata.date_text[4:6]}-"
        f"{metadata.date_text[6:8]}"
    )

    return (
        root
        / dataset
        / f"symbol={metadata.symbol}"
        / f"date={date}"
        / f"hour={metadata.hour:02d}"
    )


# =====================================================================
# OPEN MMAP
# =====================================================================

def open_mmap(
    path: Path,
):

    file = path.open("rb")

    size = path.stat().st_size

    if size == 0:
        file.close()

        raise WalDecodeError(
            f"Arquivo vazio: {path}"
        )

    mm = mmap.mmap(
        file.fileno(),
        0,
        access=mmap.ACCESS_READ,
    )

    return file, mm


# =====================================================================
# SESSION PROVENANCE SUMMARY
# =====================================================================

def session_provenance(
    sessions: pd.DataFrame,
) -> list[dict[str, Any]]:

    if sessions.empty:
        return []

    columns = [
        "symbol",
        "symbol_matches_filename",
        "session_id",
        "started_local_time_s",
        "started_utc_time_s",
        "local_utc_offset_s",
        "trade_server_utc_offset_s",
        "chart_id",
        "account_hash",
        "terminal_build",
        "collector_build",
        "timer_ms",
        "flush_ms",
        "watchdog_ms",
        "stale_ms",
        "inactivity_ms",
        "collect_ticks",
        "collect_book",
        "watchdog_write_book",
        "use_common_folder",
        "verbose_book_debug",
        "server",
        "company",
        "collector",
    ]

    available = [column for column in columns if column in sessions]
    return sessions[available].to_dict(orient="records")


# =====================================================================
# PROCESS ONE WAL
# =====================================================================

def process_wal(
    path: Path,
    output: Path,
) -> dict[str, Any]:

    metadata = parse_filename(path)

    file, mm = open_mmap(path)

    try:

        header = decode_wal_header(mm)

        expected_version = (
            f"{header['version_major']}{header['version_minor']}"
        )
        if metadata.version_text != expected_version:
            raise WalDecodeError(
                "Versão no nome do arquivo diverge do cabeçalho: "
                f"nome=v{metadata.version_text} "
                f"header={header['wal_version']}"
            )

        if (
            header.get("symbol")
            and header["symbol"] != metadata.symbol
        ):
            raise WalDecodeError(
                "Símbolo do cabeçalho diverge do nome: "
                f"header={header['symbol']} "
                f"nome={metadata.symbol}"
            )

        report: dict[str, Any] = {
            "file": str(path),
            "symbol": metadata.symbol,
            "date": metadata.date_text,
            "hour": metadata.hour,
            "wal_version": header["wal_version"],
            "file_bytes": len(mm),
            "point": header["point"],
            "digits": header["digits"],
            "header_crc_valid": True,
            "header_symbol": header.get("symbol"),
            "symbol_hash": header.get("symbol_hash"),
            "partition_basis": header.get(
                "partition_basis_name"
            ),
            "created_local_time_s": header.get(
                "created_local_time_s"
            ),
            "created_utc_time_s": header.get(
                "created_utc_time_s"
            ),
            "local_utc_offset_s": header.get(
                "local_utc_offset_s"
            ),
            "trade_server_utc_offset_s": header.get(
                "trade_server_utc_offset_s"
            ),
        }

        # =========================================================
        # TICK
        # =========================================================

        if header["kind"] == WAL_KIND_TICK:

            if metadata.kind_name != "ticks":
                raise WalDecodeError(
                    "WAL contém ticks mas nome indica book."
                )

            ticks, sessions, quality = decode_ticks(
                mm,
                header,
                metadata,
            )

            tick_1s = aggregate_ticks_1s(
                ticks
            )

            raw_dir = partition_dir(
                output,
                "raw/ticks",
                metadata,
            )

            derived_dir = partition_dir(
                output,
                "derived/tick_1s",
                metadata,
            )

            sessions_dir = partition_dir(
                output,
                "raw/sessions",
                metadata,
            )

            write_parquet(
                ticks,
                raw_dir
                / f"{path.stem}.parquet",
            )

            write_parquet(
                tick_1s,
                derived_dir
                / f"{path.stem}_1s.parquet",
            )

            write_parquet(
                sessions,
                sessions_dir
                / f"{path.stem}_sessions.parquet",
            )

            report["kind"] = "ticks"

            report.update(quality)

            report["session_provenance"] = (
                session_provenance(sessions)
            )

            report["analysis"] = (
                summarize_ticks(ticks)
            )

        # =========================================================
        # BOOK
        # =========================================================

        elif header["kind"] == WAL_KIND_BOOK:

            if metadata.kind_name != "book":
                raise WalDecodeError(
                    "WAL contém book mas nome indica ticks."
                )

            (
                levels,
                features,
                sessions,
                quality,
            ) = decode_book(
                mm,
                header,
                metadata,
            )

            raw_dir = partition_dir(
                output,
                "raw/book_levels",
                metadata,
            )

            feature_dir = partition_dir(
                output,
                "derived/book_features",
                metadata,
            )

            sessions_dir = partition_dir(
                output,
                "raw/sessions",
                metadata,
            )

            write_parquet(
                levels,
                raw_dir
                / f"{path.stem}.parquet",
            )

            write_parquet(
                features,
                feature_dir
                / f"{path.stem}_features.parquet",
            )

            write_parquet(
                sessions,
                sessions_dir
                / f"{path.stem}_sessions.parquet",
            )

            report["kind"] = "book"

            report.update(quality)

            report["session_provenance"] = (
                session_provenance(sessions)
            )

            report["analysis"] = (
                summarize_book(features)
            )

        else:
            raise WalDecodeError(
                "Tipo de WAL desconhecido."
            )

        return report

    finally:

        mm.close()
        file.close()


# =====================================================================
# JSON SERIALIZATION
# =====================================================================

def json_default(obj):

    if isinstance(obj, np.bool_):
        return bool(obj)

    if isinstance(
        obj,
        (
            np.integer,
            np.int64,
            np.uint64,
        ),
    ):
        return int(obj)

    if isinstance(
        obj,
        (
            np.floating,
            np.float64,
        ),
    ):
        value = float(obj)

        if np.isnan(value):
            return None

        return value

    if isinstance(obj, Path):
        return str(obj)

    raise TypeError(
        f"Não serializável: {type(obj)}"
    )


# =====================================================================
# FLATTEN SUMMARY
# =====================================================================

def flatten_report(
    report: dict[str, Any],
) -> dict[str, Any]:

    result = {}

    for key, value in report.items():

        if key == "analysis":

            for akey, avalue in value.items():

                if isinstance(
                    avalue,
                    dict,
                ):
                    result[
                        f"analysis_{akey}"
                    ] = json.dumps(
                        avalue,
                        ensure_ascii=False,
                    )
                else:
                    result[
                        f"analysis_{akey}"
                    ] = avalue

        else:
            if isinstance(value, (dict, list)):
                result[key] = json.dumps(
                    value,
                    ensure_ascii=False,
                    default=json_default,
                )
            else:
                result[key] = value

    return result


# =====================================================================
# DISCOVERY
# =====================================================================

def discover_files(
    input_path: Path,
) -> list[Path]:

    if input_path.is_file():
        return [input_path]

    return sorted(
        input_path.rglob(
            "*_v2?.wal"
        )
    )


# =====================================================================
# PRINT REPORT
# =====================================================================

def print_report(
    report: dict[str, Any],
) -> None:

    print()
    print("=" * 72)

    print(
        f"{report['symbol']} | "
        f"{report['kind']} | "
        f"{Path(report['file']).name}"
    )

    print("=" * 72)

    print(
        f"Arquivo: {report['file_bytes']:,} bytes"
    )

    print(
        f"Header CRC: "
        f"{'OK' if report['header_crc_valid'] else 'ERRO'}"
    )

    if report["kind"] == "ticks":

        print(
            f"Ticks válidos: "
            f"{report['valid_tick_records']:,}"
        )

        print(
            f"CRC inválido: "
            f"{report['tick_crc_errors']}"
        )

        analysis = report.get(
            "analysis",
            {},
        )

        print(
            "Eventos/s: ",
            analysis.get(
                "events_per_second"
            ),
        )

        print(
            "Spread mediano (bps): ",
            analysis.get(
                "median_spread_bps"
            ),
        )

        print(
            "Trades BUY/SELL: "
            f"{analysis.get('buy_trade_ticks')} / "
            f"{analysis.get('sell_trade_ticks')}"
        )

    else:

        print(
            "Snapshots válidos: "
            f"{report['valid_book_snapshots']:,}"
        )

        print(
            "Níveis válidos: "
            f"{report['book_level_rows']:,}"
        )

        print(
            "CRC inválido: "
            f"{report['book_crc_errors']}"
        )

        print(
            "Snapshots truncados: "
            f"{report['book_truncated_snapshots']}"
        )

        analysis = report.get(
            "analysis",
            {},
        )

        print(
            "Snapshots/s: ",
            analysis.get(
                "snapshots_per_second"
            ),
        )

        print(
            "Spread mediano (bps): ",
            analysis.get(
                "median_spread_bps"
            ),
        )

        print(
            "Imbalance médio K=1: ",
            analysis.get(
                "mean_imbalance_1"
            ),
        )

        print(
            "Imbalance médio K=5: ",
            analysis.get(
                "mean_imbalance_5"
            ),
        )

        print(
            "Microprice offset médio (bps): ",
            analysis.get(
                "mean_microprice_offset_bps"
            ),
        )


# =====================================================================
# MAIN
# =====================================================================

def main() -> None:

    parser = argparse.ArgumentParser(
        description=(
            "Projeto Ticks: decoder "
            "WAL v2.1/v2.2 -> Parquet."
        )
    )

    parser.add_argument(
        "--input",
        required=True,
        type=Path,
        help=(
            "Arquivo WAL ou diretório "
            "ProjetoTicks_WAL."
        ),
    )

    parser.add_argument(
        "--output",
        type=Path,
        default=Path("ticks_dataset"),
        help="Diretório de saída.",
    )

    args = parser.parse_args()

    files = discover_files(
        args.input
    )

    if not files:

        raise SystemExit(
            "Nenhum *_v21.wal ou *_v22.wal encontrado."
        )

    reports = []
    had_errors = False

    for path in files:

        print(
            f"Processando {path}..."
        )

        try:

            report = process_wal(
                path,
                args.output,
            )

            reports.append(report)

            print_report(report)

        except Exception as exc:

            had_errors = True

            print(
                f"ERRO em {path.name}: {exc}"
            )

            reports.append(
                {
                    "file": str(path),
                    "error": str(exc),
                }
            )

    # =============================================================
    # REPORTS
    # =============================================================

    reports_dir = (
        args.output
        / "reports"
    )

    reports_dir.mkdir(
        parents=True,
        exist_ok=True,
    )

    # JSON completo

    with (
        reports_dir
        / "summary.json"
    ).open(
        "w",
        encoding="utf-8",
    ) as file:

        json.dump(
            reports,
            file,
            ensure_ascii=False,
            indent=2,
            default=json_default,
        )

    # CSV achatado

    flat = [
        flatten_report(x)
        for x in reports
    ]

    pd.DataFrame(flat).to_csv(
        reports_dir
        / "summary.csv",
        index=False,
    )

    print()
    print("=" * 72)
    print("CONVERSÃO CONCLUÍDA")
    print("=" * 72)

    print(
        f"WALs processados: {len(files)}"
    )

    print(
        f"Dataset: {args.output.resolve()}"
    )

    print(
        f"Relatório: "
        f"{(reports_dir / 'summary.json').resolve()}"
    )

    if had_errors:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
