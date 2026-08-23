#!/usr/bin/env python3
"""Export packed WIN replay trades directly from readable Profit memory."""

from __future__ import annotations

import argparse
import ctypes
import datetime as dt
import hashlib
import json
import struct
from pathlib import Path

import numpy as np

import scan_profit_replay_memory_live as live


RECORD_SIZE = 45
CHUNK_RECORDS = 4096
SEQUENCE_STEP = 10
CHUNK_SEQUENCE_STEP = CHUNK_RECORDS * SEQUENCE_STEP


def scan_chunk_starts(handle: int, target_date: dt.date, chunk_mib: int) -> dict[int, list[int]]:
    candidates: dict[int, list[int]] = {}
    chunk_bytes = chunk_mib * 1024 * 1024
    overlap = RECORD_SIZE - 1
    for base, region_size, _protection, _memory_type in live.regions(handle):
        offset = 0
        carry = b''
        while offset < region_size:
            requested = min(chunk_bytes, region_size - offset)
            block = live.read_memory(handle, base + offset, requested)
            if not block:
                break
            combined = carry + block
            combined_base = base + offset - len(carry)
            usable = len(combined) - RECORD_SIZE
            for alignment in range(4):
                count = max(0, (usable - alignment) // 4)
                if not count:
                    continue
                values = np.frombuffer(combined, dtype='<u4', count=count, offset=alignment)
                indexes = np.flatnonzero((values % CHUNK_SEQUENCE_STEP) == 10)
                for index in indexes:
                    sequence_pos = alignment + int(index) * 4
                    record_pos = sequence_pos - 8
                    record = live.decode_packed(combined, record_pos)
                    if not live.valid(record, target_date):
                        continue
                    sequence = int(record['sequence'])
                    address = combined_base + record_pos
                    addresses = candidates.setdefault(sequence, [])
                    if address not in addresses:
                        addresses.append(address)
            carry = combined[-overlap:]
            offset += len(block)
            if len(block) < requested:
                break
    return candidates


def read_valid_chunk(handle: int, address: int, target_date: dt.date, expected_sequence: int) -> bytes:
    data = live.read_memory(handle, address, CHUNK_RECORDS * RECORD_SIZE)
    valid_bytes = bytearray()
    expected = expected_sequence
    for offset in range(0, len(data) - RECORD_SIZE + 1, RECORD_SIZE):
        record = live.decode_packed(data, offset)
        if not live.valid(record, target_date) or int(record['sequence']) != expected:
            break
        valid_bytes.extend(data[offset : offset + RECORD_SIZE])
        expected += SEQUENCE_STEP
    return bytes(valid_bytes)


def summarize(raw: bytes) -> dict[str, object]:
    count = len(raw) // RECORD_SIZE
    first = live.decode_packed(raw, 0)
    last = live.decode_packed(raw, len(raw) - RECORD_SIZE)
    prices = np.ndarray(count, dtype='<f8', buffer=raw, offset=12, strides=(RECORD_SIZE,))
    quantities = np.ndarray(count, dtype='<u4', buffer=raw, offset=20, strides=(RECORD_SIZE,))
    return {
        'records': count,
        'first': live.serializable(first),
        'last': live.serializable(last),
        'price_min': float(prices.min()),
        'price_max': float(prices.max()),
        'quantity_total': int(quantities.sum(dtype=np.uint64)),
        'sha256': hashlib.sha256(raw).hexdigest(),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--pid', type=int, required=True)
    parser.add_argument('--date', required=True)
    parser.add_argument('--instrument', default='WINV26')
    parser.add_argument('--output', type=Path)
    parser.add_argument('--chunk-mib', type=int, default=4)
    args = parser.parse_args()

    target_date = dt.date.fromisoformat(args.date)
    safe_instrument = ''.join(
        character if character.isalnum() or character in '_-' else '_'
        for character in args.instrument
    )
    output = args.output or Path('memory_captures') / (
        f'{safe_instrument}_replay_{target_date:%Y%m%d}_memory.trd'
    )
    handle = live.kernel32.OpenProcess(
        live.PROCESS_VM_READ | live.PROCESS_QUERY_INFORMATION, False, args.pid
    )
    if not handle:
        raise ctypes.WinError(ctypes.get_last_error())

    try:
        candidates = scan_chunk_starts(handle, target_date, args.chunk_mib)
        selected: list[tuple[int, bytes, int]] = []
        for sequence in sorted(candidates):
            versions = []
            for address in candidates[sequence]:
                raw = read_valid_chunk(handle, address, target_date, sequence)
                if raw:
                    versions.append((len(raw), raw, address))
            if versions:
                _length, raw, address = max(versions, key=lambda item: item[0])
                selected.append((sequence, raw, address))
    finally:
        live.kernel32.CloseHandle(handle)

    if not selected:
        print('Nenhum bloco de trades do Replay foi encontrado.')
        return 2

    assembled = bytearray()
    expected_sequence = selected[0][0]
    used_chunks = []
    for sequence, raw, address in selected:
        if sequence != expected_sequence:
            break
        assembled.extend(raw)
        records = len(raw) // RECORD_SIZE
        used_chunks.append({
            'sequence': sequence,
            'records': records,
            'address_hex': hex(address),
        })
        expected_sequence += records * SEQUENCE_STEP
        if records < CHUNK_RECORDS:
            break

    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_bytes(assembled)
    summary = summarize(assembled)
    report = {
        'pid': args.pid,
        'captured_at': dt.datetime.now().isoformat(timespec='seconds'),
        'target_date': str(target_date),
        'instrument': args.instrument,
        'output': str(output.resolve()),
        'candidate_chunk_sequences': len(candidates),
        'used_chunks': used_chunks,
        **summary,
    }
    report_path = output.with_suffix('.capture.json')
    report_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding='utf-8')

    print(f"Blocos usados: {len(used_chunks)}")
    print(f"Registros exportados: {summary['records']}")
    print(f"Periodo: {summary['first']['timestamp']} -> {summary['last']['timestamp']}")
    print(f"Precos: {summary['price_min']} -> {summary['price_max']}")
    print(f"Arquivo: {output.resolve()}")
    print(f"Relatorio: {report_path.resolve()}")
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
