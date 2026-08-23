#!/usr/bin/env python3
"""Continuously capture the active WIN replay trade buffers from Profit memory."""

from __future__ import annotations

import argparse
import ctypes
import datetime as dt
import hashlib
import json
import os
import struct
import time
from pathlib import Path

import numpy as np

import scan_profit_replay_memory_live as live


RECORD_SIZE = 45
MEM_PRIVATE = 0x20000
PAGE_READWRITE = 0x04
EXPECTED_REGION_SIZE = 3 * 1024 * 1024


def candidate_regions(handle: int) -> list[tuple[int, int]]:
    return [
        (base, size)
        for base, size, protection, memory_type in live.regions(handle)
        if size == EXPECTED_REGION_SIZE
        and protection == PAGE_READWRITE
        and memory_type == MEM_PRIVATE
    ]


def extract_region(handle: int, base: int, size: int, target_date: dt.date) -> dict[int, bytes]:
    data = live.read_memory(handle, base, size)
    if not data:
        return {}
    day_start = dt.datetime.combine(target_date, dt.time.min)
    day_end = day_start + dt.timedelta(days=1)
    ole_min = live.ole_date(day_start)
    ole_max = live.ole_date(day_end)
    usable = len(data) - RECORD_SIZE
    records: dict[int, bytes] = {}
    logical: dict[int, tuple[object, ...]] = {}

    for alignment in range(8):
        count = max(0, (usable - alignment) // 8)
        if not count:
            continue
        timestamps = np.frombuffer(data, dtype='<f8', count=count, offset=alignment)
        indexes = np.flatnonzero((timestamps >= ole_min) & (timestamps < ole_max))
        for index in indexes:
            offset = alignment + int(index) * 8
            record = live.decode_packed(data, offset)
            if not live.valid(record, target_date):
                continue
            sequence = int(record['sequence'])
            signature = (
                record['timestamp'], record['price'], record['quantity'],
                record['financial'], record['buyer'], record['seller'], record['flag'],
            )
            if sequence in logical and logical[sequence] != signature:
                continue
            logical[sequence] = signature
            records[sequence] = data[offset : offset + RECORD_SIZE]
    return records


def record_time(raw: bytes) -> dt.datetime:
    ole = struct.unpack_from('<d', raw, 0)[0]
    return live.OLE_EPOCH + dt.timedelta(days=ole)


def record_price(raw: bytes) -> float:
    return struct.unpack_from('<d', raw, 12)[0]


def discover_active_regions(
    handle: int,
    target_date: dt.date,
    active_window_minutes: float,
    candidate_tail: int,
    sequence_ceiling: int = 0,
) -> tuple[list[tuple[int, int]], dt.datetime | None, int]:
    summaries: list[tuple[int, int, dt.datetime, int]] = []
    scanned = 0
    candidates = candidate_regions(handle)
    if candidate_tail > 0:
        candidates = candidates[-candidate_tail:]
    for base, size in candidates:
        records = extract_region(handle, base, size, target_date)
        scanned += 1
        if sequence_ceiling > 0:
            records = {
                sequence: raw for sequence, raw in records.items()
                if sequence <= sequence_ceiling
            }
        if records:
            maximum = max(record_time(raw) for raw in records.values())
            summaries.append((base, size, maximum, len(records)))
    if not summaries:
        return [], None, scanned
    newest = max(item[2] for item in summaries)
    cutoff = newest - dt.timedelta(minutes=active_window_minutes)
    active = [(base, size) for base, size, maximum, _count in summaries if maximum >= cutoff]
    return active, newest, scanned


def write_state(path: Path, state: dict[str, object]) -> None:
    temporary = path.with_suffix(path.suffix + '.tmp')
    temporary.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding='utf-8')
    temporary.replace(path)


def sequence_gaps(sequences: set[int]) -> list[dict[str, int]]:
    """Return the currently unresolved gaps between captured trade sequences."""
    ordered = sorted(sequences)
    gaps: list[dict[str, int]] = []
    for previous, current in zip(ordered, ordered[1:]):
        missing = max(0, (current - previous) // 10 - 1)
        if missing:
            gaps.append({
                'after_sequence': previous,
                'before_sequence': current,
                'missing_records': missing,
            })
    return gaps


def normalize_output(path: Path) -> tuple[int, int]:
    """Sort and deduplicate an append/backfill capture after it is closed."""
    if not path.exists() or not path.stat().st_size:
        return 0, 0
    data = path.read_bytes()
    if len(data) % RECORD_SIZE:
        raise ValueError(f'Arquivo truncado: {len(data)} bytes nao e multiplo de {RECORD_SIZE}')
    records: dict[int, bytes] = {}
    conflicts = 0
    for offset in range(0, len(data), RECORD_SIZE):
        raw = data[offset : offset + RECORD_SIZE]
        sequence = struct.unpack_from('<I', raw, 8)[0]
        previous = records.get(sequence)
        if previous is not None and previous != raw:
            conflicts += 1
            continue
        records[sequence] = raw
    temporary = path.with_suffix(path.suffix + '.tmp')
    with temporary.open('wb') as sink:
        for sequence in sorted(records):
            sink.write(records[sequence])
        sink.flush()
        os.fsync(sink.fileno())
    temporary.replace(path)
    return len(records), conflicts


def latest_contiguous_run(sequences: list[int]) -> list[int]:
    if not sequences:
        return []
    start = 0
    for index in range(1, len(sequences)):
        if sequences[index] != sequences[index - 1] + 10:
            start = index
    return sequences[start:]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--pid', type=int, required=True)
    parser.add_argument('--date', required=True)
    parser.add_argument('--instrument', default='WINV26')
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--poll-seconds', type=float, default=0.5)
    parser.add_argument('--rediscover-seconds', type=float, default=20.0)
    parser.add_argument('--active-window-minutes', type=float, default=3.0)
    parser.add_argument(
        '--candidate-tail', type=int, default=0,
        help='Regioes finais examinadas na redescoberta; 0 examina todas (recomendado).',
    )
    parser.add_argument('--watch-tail', type=int, default=4)
    parser.add_argument('--max-initial-sequence', type=int, default=0)
    parser.add_argument('--strict-contiguous', action='store_true')
    parser.add_argument('--status-seconds', type=float, default=5.0)
    parser.add_argument('--duration-seconds', type=float, default=0.0)
    args = parser.parse_args()

    target_date = dt.date.fromisoformat(args.date)
    handle = live.kernel32.OpenProcess(
        live.PROCESS_VM_READ | live.PROCESS_QUERY_INFORMATION, False, args.pid
    )
    if not handle:
        raise OSError(f'Nao foi possivel abrir o PID {args.pid}: {os.strerror(ctypes.get_last_error())}')

    args.output.parent.mkdir(parents=True, exist_ok=True)
    state_path = args.output.with_suffix('.monitor.json')
    state: dict[str, object] = {
        'pid': args.pid,
        'target_date': str(target_date),
        'instrument': args.instrument,
        'started_at': dt.datetime.now().isoformat(timespec='seconds'),
        'output': str(args.output.resolve()),
        'records': 0,
        'first_sequence': None,
        'last_sequence': None,
        'first_timestamp': None,
        'last_timestamp': None,
        'last_price': None,
        'gaps': [],
        'backfilled_records': 0,
        'discovery_misses': 0,
        'active_regions': [],
        'status': 'starting',
    }

    started = time.monotonic()
    next_discovery = started
    next_status = started
    active: list[tuple[int, int]] = []
    last_sequence: int | None = None
    initial_cutoff: dt.datetime | None = None
    written_sequences: set[int] = set()
    last_no_buffer_message = 0.0

    try:
        with args.output.open('wb') as sink:
            while True:
                now = time.monotonic()
                if args.duration_seconds and now - started >= args.duration_seconds:
                    break

                if now >= next_discovery:
                    discovered, newest, scanned = discover_active_regions(
                        handle,
                        target_date,
                        args.active_window_minutes,
                        args.candidate_tail,
                        (
                            args.max_initial_sequence
                            if last_sequence is None
                            else last_sequence + 100_000
                        ) if args.strict_contiguous else 0,
                    )
                    if discovered:
                        active = discovered
                    else:
                        # A region can temporarily disappear from the discovery sample
                        # while remaining readable. Never discard a known-good buffer.
                        state['discovery_misses'] += 1
                        current_candidates = set(candidate_regions(handle))
                        active = [region for region in active if region in current_candidates]
                    state['active_regions'] = [hex(base) for base, _size in active]
                    state['last_discovery'] = dt.datetime.now().isoformat(timespec='seconds')
                    state['regions_scanned'] = scanned
                    state['newest_discovered_timestamp'] = (
                        newest.isoformat(timespec='milliseconds') if newest else None
                    )
                    if last_sequence is None and newest is not None:
                        initial_cutoff = newest - dt.timedelta(minutes=args.active_window_minutes)
                    retry_seconds = args.rediscover_seconds if active else min(
                        args.rediscover_seconds, 5.0
                    )
                    next_discovery = time.monotonic() + retry_seconds
                if not active:
                    state['status'] = 'waiting_for_buffer'
                    state['updated_at'] = dt.datetime.now().isoformat(timespec='seconds')
                    state['file_bytes'] = sink.tell()
                    write_state(state_path, state)
                    if now - last_no_buffer_message >= args.status_seconds:
                        print('Nenhum buffer ativo localizado; nova tentativa em breve.', flush=True)
                        last_no_buffer_message = now
                    time.sleep(args.poll_seconds)
                    continue

                found: dict[int, bytes] = {}
                watch = candidate_regions(handle)
                if args.watch_tail > 0:
                    watch = watch[-args.watch_tail:]
                poll_regions = list(dict.fromkeys(active + watch))
                state['polled_regions'] = [hex(base) for base, _size in poll_regions]
                for base, size in poll_regions:
                    for sequence, raw in extract_region(handle, base, size, target_date).items():
                        previous = found.get(sequence)
                        if previous is None or previous == raw:
                            found[sequence] = raw

                new_sequences = sorted(sequence for sequence in found if sequence not in written_sequences)
                if not written_sequences:
                    if args.max_initial_sequence > 0:
                        new_sequences = [
                            sequence for sequence in new_sequences
                            if sequence <= args.max_initial_sequence
                        ]
                    elif initial_cutoff is not None:
                        new_sequences = [
                            sequence for sequence in new_sequences
                            if record_time(found[sequence]) >= initial_cutoff
                        ]
                    new_sequences = latest_contiguous_run(new_sequences)
                elif args.strict_contiguous and last_sequence is not None:
                    backfills = [sequence for sequence in new_sequences if sequence < last_sequence]
                    contiguous: list[int] = []
                    expected = last_sequence + 10
                    while expected in found:
                        if expected not in written_sequences:
                            contiguous.append(expected)
                        expected += 10
                    new_sequences = backfills + contiguous
                if new_sequences:
                    for sequence in new_sequences:
                        raw = found[sequence]
                        if last_sequence is not None and sequence < last_sequence:
                            state['backfilled_records'] += 1
                        sink.write(raw)
                        written_sequences.add(sequence)
                        timestamp = record_time(raw)
                        if state['first_sequence'] is None or sequence < state['first_sequence']:
                            state['first_sequence'] = sequence
                            state['first_timestamp'] = timestamp.isoformat(timespec='milliseconds')
                        if last_sequence is None or sequence > last_sequence:
                            last_sequence = sequence
                            state['last_timestamp'] = timestamp.isoformat(timespec='milliseconds')
                            state['last_price'] = record_price(raw)
                        state['last_sequence'] = sequence
                        state['records'] = len(written_sequences)
                    state['last_sequence'] = last_sequence
                    sink.flush()
                    os.fsync(sink.fileno())

                now = time.monotonic()
                if now >= next_status:
                    state['status'] = 'running'
                    state['updated_at'] = dt.datetime.now().isoformat(timespec='seconds')
                    state['file_bytes'] = sink.tell()
                    state['gaps'] = sequence_gaps(written_sequences)
                    write_state(state_path, state)
                    print(
                        f"records={state['records']} "
                        f"interval={state['first_timestamp']} -> {state['last_timestamp']} "
                        f"gaps={len(state['gaps'])} regions={len(poll_regions)}",
                        flush=True,
                    )
                    next_status = now + args.status_seconds

                time.sleep(args.poll_seconds)
    except KeyboardInterrupt:
        state['status'] = 'stopped_by_user'
    finally:
        live.kernel32.CloseHandle(handle)

    normalized_records, conflicts = normalize_output(args.output)
    state['records'] = normalized_records
    state['normalization_conflicts'] = conflicts
    state['file_order'] = 'sequence_ascending'
    state['gaps'] = sequence_gaps(written_sequences)
    state['status'] = 'completed' if state['status'] != 'stopped_by_user' else state['status']
    state['finished_at'] = dt.datetime.now().isoformat(timespec='seconds')
    state['file_bytes'] = args.output.stat().st_size if args.output.exists() else 0
    if args.output.exists():
        digest = hashlib.sha256()
        with args.output.open('rb') as source:
            for block in iter(lambda: source.read(8 * 1024 * 1024), b''):
                digest.update(block)
        state['sha256'] = digest.hexdigest()
    write_state(state_path, state)
    print(f"Arquivo: {args.output.resolve()}")
    print(f"Estado: {state_path.resolve()}")
    return 0 if state['records'] else 2


if __name__ == '__main__':
    raise SystemExit(main())
