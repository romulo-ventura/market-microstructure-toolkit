#!/usr/bin/env python3
"""Locate and validate WIN replay trade records inside a Profit memory dump."""

from __future__ import annotations

import argparse
import datetime as dt
import json
import mmap
import struct
from pathlib import Path


OLE_EPOCH = dt.datetime(1899, 12, 30)
KNOWN_FLAGS = {1, 2, 3, 4, 13, 32}
FIELD_BYTES = 45


def ole_date(value: dt.datetime) -> float:
    return (value - OLE_EPOCH).total_seconds() / 86400.0


def decode_record(buffer: mmap.mmap, offset: int) -> dict[str, object] | None:
    if offset < 0 or offset + FIELD_BYTES > len(buffer):
        return None
    try:
        ole, sequence, price, quantity, reserved, financial, buyer, seller, flag = struct.unpack_from(
            '<dIdIIdIIB', buffer, offset
        )
        timestamp = OLE_EPOCH + dt.timedelta(days=ole)
    except (OverflowError, ValueError, struct.error):
        return None
    return {
        'offset': offset,
        'timestamp': timestamp,
        'sequence': sequence,
        'price': price,
        'quantity': quantity,
        'reserved': reserved,
        'financial': financial,
        'buyer': buyer,
        'seller': seller,
        'flag': flag,
    }


def valid_record(record: dict[str, object] | None, target_date: dt.date) -> bool:
    if record is None or record['timestamp'].date() != target_date:
        return False
    price = float(record['price'])
    quantity = int(record['quantity'])
    financial = float(record['financial'])
    expected = price * quantity * 0.2
    return (
        100_000 <= price <= 300_000
        and price % 5 == 0
        and 0 < quantity <= 10_000_000
        and int(record['reserved']) == 0
        and abs(financial - expected) <= max(0.01, abs(expected) * 1e-12)
        and 0 <= int(record['buyer']) <= 1_000_000
        and 0 <= int(record['seller']) <= 1_000_000
        and int(record['flag']) in KNOWN_FLAGS
    )


def find_all(buffer: mmap.mmap, needle: bytes) -> list[int]:
    positions: list[int] = []
    cursor = 0
    while True:
        cursor = buffer.find(needle, cursor)
        if cursor < 0:
            return positions
        positions.append(cursor)
        cursor += 1


def contiguous_run(buffer: mmap.mmap, anchor: int, stride: int, target_date: dt.date) -> tuple[int, int]:
    start = anchor
    while valid_record(decode_record(buffer, start - stride), target_date):
        start -= stride
    end = anchor
    while valid_record(decode_record(buffer, end + stride), target_date):
        end += stride
    return start, end


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('dump', type=Path)
    parser.add_argument('--date', required=True)
    parser.add_argument('--known-time', default='09:00:46.665')
    parser.add_argument('--sequence', type=int, default=10)
    parser.add_argument('--price', type=float, default=172260.0)
    parser.add_argument('--quantity', type=int, default=200)
    parser.add_argument('--buyer', type=int, default=39)
    parser.add_argument('--seller', type=int, default=3)
    parser.add_argument('--flag', type=int, default=4)
    parser.add_argument('--report', type=Path)
    args = parser.parse_args()

    target_date = dt.date.fromisoformat(args.date)
    known_time = dt.time.fromisoformat(args.known_time)
    timestamp = dt.datetime.combine(target_date, known_time)
    financial = args.price * args.quantity * 0.2

    # The 44-byte prefix excludes the final proprietary flag, which may use a
    # replay-specific value even when the other fields match the .trd layout.
    prefix = struct.pack(
        '<dIdIIdII',
        ole_date(timestamp),
        args.sequence,
        args.price,
        args.quantity,
        0,
        financial,
        args.buyer,
        args.seller,
    )

    report: dict[str, object] = {
        'dump': str(args.dump.resolve()),
        'dump_bytes': args.dump.stat().st_size,
        'target_date': str(target_date),
        'known_trade': {
            'timestamp': timestamp.isoformat(timespec='milliseconds'),
            'sequence': args.sequence,
            'price': args.price,
            'quantity': args.quantity,
            'financial': financial,
            'buyer': args.buyer,
            'seller': args.seller,
        },
        'matches': [],
    }

    with args.dump.open('rb') as source, mmap.mmap(source.fileno(), 0, access=mmap.ACCESS_READ) as memory:
        anchors = find_all(memory, prefix)
        for anchor in anchors:
            decoded = decode_record(memory, anchor)
            item: dict[str, object] = {
                'offset': anchor,
                'decoded': None if decoded is None else {
                    **decoded,
                    'timestamp': decoded['timestamp'].isoformat(timespec='milliseconds'),
                },
                'runs': [],
            }
            for stride in (45, 48, 56, 64):
                start, end = contiguous_run(memory, anchor, stride, target_date)
                count = ((end - start) // stride) + 1
                if count > 1:
                    first = decode_record(memory, start)
                    last = decode_record(memory, end)
                    item['runs'].append({
                        'stride': stride,
                        'count': count,
                        'start_offset': start,
                        'end_offset': end,
                        'first_timestamp': first['timestamp'].isoformat(timespec='milliseconds'),
                        'last_timestamp': last['timestamp'].isoformat(timespec='milliseconds'),
                    })
            report['matches'].append(item)

    report_path = args.report or args.dump.with_suffix('.replay_scan.json')
    report_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding='utf-8')
    print(f"Dump: {args.dump}")
    print(f"Assinaturas exatas encontradas: {len(report['matches'])}")
    for match in report['matches']:
        print(f"  offset={match['offset']} flag={match['decoded']['flag']} runs={match['runs']}")
    print(f"Relatorio: {report_path}")
    return 0 if report['matches'] else 2


if __name__ == '__main__':
    raise SystemExit(main())
