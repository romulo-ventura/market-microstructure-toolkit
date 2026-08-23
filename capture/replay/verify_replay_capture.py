#!/usr/bin/env python3
"""Validate one or more packed Profit replay trade captures."""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
from pathlib import Path

import scan_profit_replay_memory_live as live


RECORD_SIZE = 45


def infer_date(path: Path, data: bytes) -> dt.date:
    first = live.decode_packed(data, 0)
    if first is None:
        raise ValueError(f'Nao foi possivel inferir a data de {path}')
    return first['timestamp'].date()


def inspect(path: Path, target_date: dt.date | None) -> dict[str, object]:
    data = path.read_bytes()
    date = target_date or infer_date(path, data)
    records: list[dict[str, object]] = []
    invalid_offsets: list[int] = []
    for offset in range(0, len(data) - RECORD_SIZE + 1, RECORD_SIZE):
        record = live.decode_packed(data, offset)
        if not live.valid(record, date):
            invalid_offsets.append(offset)
            continue
        records.append(record)

    sequences = [int(record['sequence']) for record in records]
    timestamps = [record['timestamp'] for record in records]
    unique_sequences = sorted(set(sequences))
    gaps = []
    for previous, current in zip(unique_sequences, unique_sequences[1:]):
        missing = max(0, (current - previous) // 10 - 1)
        if missing:
            gaps.append({
                'after_sequence': previous,
                'before_sequence': current,
                'missing_records': missing,
            })

    state_path = path.with_suffix('.monitor.json')
    state = None
    if state_path.exists():
        state = json.loads(state_path.read_text(encoding='utf-8'))

    result: dict[str, object] = {
        'file': str(path.resolve()),
        'bytes': len(data),
        'sha256': hashlib.sha256(data).hexdigest(),
        'target_date': str(date),
        'record_size': RECORD_SIZE,
        'trailing_bytes': len(data) % RECORD_SIZE,
        'records': len(records),
        'invalid_records': len(invalid_offsets),
        'invalid_offsets_sample': invalid_offsets[:20],
        'unique_sequences': len(unique_sequences),
        'duplicate_sequences': len(sequences) - len(unique_sequences),
        'sequence_nonmonotonic': sum(
            current < previous for previous, current in zip(sequences, sequences[1:])
        ),
        'timestamp_nonmonotonic': sum(
            current < previous for previous, current in zip(timestamps, timestamps[1:])
        ),
        'first_sequence': min(sequences) if sequences else None,
        'last_sequence': max(sequences) if sequences else None,
        'first_timestamp': min(timestamps).isoformat(timespec='milliseconds') if timestamps else None,
        'last_timestamp': max(timestamps).isoformat(timespec='milliseconds') if timestamps else None,
        'price_min': min(float(record['price']) for record in records) if records else None,
        'price_max': max(float(record['price']) for record in records) if records else None,
        'quantity_total': sum(int(record['quantity']) for record in records),
        'gap_count': len(gaps),
        'missing_sequences': sum(int(gap['missing_records']) for gap in gaps),
        'gaps': gaps,
        'state_file': str(state_path.resolve()) if state else None,
        'state_status': state.get('status') if state else None,
        'state_sha256_matches': state.get('sha256') == hashlib.sha256(data).hexdigest()
        if state and state.get('sha256') else None,
    }
    result['structurally_valid'] = (
        result['records'] > 0
        and result['trailing_bytes'] == 0
        and result['invalid_records'] == 0
        and result['duplicate_sequences'] == 0
        and result['sequence_nonmonotonic'] == 0
        and result['timestamp_nonmonotonic'] == 0
    )
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('captures', nargs='+', type=Path)
    parser.add_argument('--date', type=dt.date.fromisoformat)
    parser.add_argument('--report', type=Path)
    args = parser.parse_args()

    results = [inspect(path, args.date) for path in args.captures]
    for result in results:
        print(f"Arquivo: {result['file']}")
        print(
            f"  registros={result['records']} "
            f"periodo={result['first_timestamp']} -> {result['last_timestamp']}"
        )
        print(
            f"  valido={result['structurally_valid']} "
            f"duplicados={result['duplicate_sequences']} "
            f"lacunas={result['gap_count']} "
            f"sequencias_ausentes={result['missing_sequences']}"
        )

    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(
            json.dumps({'captures': results}, ensure_ascii=False, indent=2),
            encoding='utf-8',
        )
        print(f'Relatorio: {args.report.resolve()}')

    return 0 if all(result['structurally_valid'] for result in results) else 2


if __name__ == '__main__':
    raise SystemExit(main())
