#!/usr/bin/env python3
"""Read Profit memory without injection and locate a known replay trade."""

from __future__ import annotations

import argparse
import ctypes
import datetime as dt
import json
import struct
from ctypes import wintypes
from pathlib import Path


PROCESS_VM_READ = 0x0010
PROCESS_QUERY_INFORMATION = 0x0400
MEM_COMMIT = 0x1000
PAGE_NOACCESS = 0x01
PAGE_GUARD = 0x100
OLE_EPOCH = dt.datetime(1899, 12, 30)
KNOWN_FLAGS = {1, 2, 3, 4, 13, 32}


class MEMORY_BASIC_INFORMATION(ctypes.Structure):
    _fields_ = [
        ('BaseAddress', ctypes.c_void_p),
        ('AllocationBase', ctypes.c_void_p),
        ('AllocationProtect', wintypes.DWORD),
        ('PartitionId', wintypes.WORD),
        ('RegionSize', ctypes.c_size_t),
        ('State', wintypes.DWORD),
        ('Protect', wintypes.DWORD),
        ('Type', wintypes.DWORD),
    ]


kernel32 = ctypes.WinDLL('kernel32', use_last_error=True)
kernel32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
kernel32.OpenProcess.restype = wintypes.HANDLE
kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
kernel32.VirtualQueryEx.argtypes = [
    wintypes.HANDLE,
    ctypes.c_void_p,
    ctypes.POINTER(MEMORY_BASIC_INFORMATION),
    ctypes.c_size_t,
]
kernel32.VirtualQueryEx.restype = ctypes.c_size_t
kernel32.ReadProcessMemory.argtypes = [
    wintypes.HANDLE,
    ctypes.c_void_p,
    ctypes.c_void_p,
    ctypes.c_size_t,
    ctypes.POINTER(ctypes.c_size_t),
]
kernel32.ReadProcessMemory.restype = wintypes.BOOL


def ole_date(value: dt.datetime) -> float:
    return (value - OLE_EPOCH).total_seconds() / 86400.0


def read_memory(handle: int, address: int, size: int) -> bytes:
    if size <= 0:
        return b''
    output = ctypes.create_string_buffer(size)
    read = ctypes.c_size_t()
    ok = kernel32.ReadProcessMemory(
        handle, ctypes.c_void_p(address), output, size, ctypes.byref(read)
    )
    if not ok and read.value == 0:
        return b''
    return output.raw[: read.value]


def regions(handle: int):
    address = 0
    mbi = MEMORY_BASIC_INFORMATION()
    while kernel32.VirtualQueryEx(
        handle, ctypes.c_void_p(address), ctypes.byref(mbi), ctypes.sizeof(mbi)
    ):
        base = int(mbi.BaseAddress or 0)
        size = int(mbi.RegionSize)
        if (
            mbi.State == MEM_COMMIT
            and not (mbi.Protect & PAGE_GUARD)
            and not (mbi.Protect & PAGE_NOACCESS)
        ):
            yield base, size, int(mbi.Protect), int(mbi.Type)
        next_address = base + size
        if next_address <= address:
            break
        address = next_address


def find_positions(data: bytes, needle: bytes):
    cursor = 0
    while True:
        cursor = data.find(needle, cursor)
        if cursor < 0:
            return
        yield cursor
        cursor += 1


def decode_packed(data: bytes, offset: int = 0) -> dict[str, object] | None:
    if offset < 0 or offset + 45 > len(data):
        return None
    try:
        ole, sequence, price, quantity, reserved, financial, buyer, seller, flag = struct.unpack_from(
            '<dIdIIdIIB', data, offset
        )
        timestamp = OLE_EPOCH + dt.timedelta(days=ole)
    except (OverflowError, ValueError, struct.error):
        return None
    return {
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


def valid(record: dict[str, object] | None, target_date: dt.date) -> bool:
    if record is None or record['timestamp'].date() != target_date:
        return False
    price = float(record['price'])
    quantity = int(record['quantity'])
    expected = price * quantity * 0.2
    return (
        100_000 <= price <= 300_000
        and price % 5 == 0
        and 0 < quantity <= 10_000_000
        and int(record['reserved']) == 0
        and abs(float(record['financial']) - expected) <= max(0.01, expected * 1e-12)
        and int(record['flag']) in KNOWN_FLAGS
    )


def serializable(record: dict[str, object]) -> dict[str, object]:
    return {**record, 'timestamp': record['timestamp'].isoformat(timespec='milliseconds')}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--pid', type=int, required=True)
    parser.add_argument('--date', required=True)
    parser.add_argument('--known-time', default='09:00:46.665')
    parser.add_argument('--sequence', type=int, default=10)
    parser.add_argument('--price', type=float, default=172260.0)
    parser.add_argument('--quantity', type=int, default=200)
    parser.add_argument('--buyer', type=int, default=39)
    parser.add_argument('--seller', type=int, default=3)
    parser.add_argument('--output', type=Path, default=Path('memory_captures/replay_live_scan.json'))
    parser.add_argument('--chunk-mib', type=int, default=4)
    args = parser.parse_args()

    target_date = dt.date.fromisoformat(args.date)
    timestamp = dt.datetime.combine(target_date, dt.time.fromisoformat(args.known_time))
    financial = args.price * args.quantity * 0.2
    exact = struct.pack(
        '<dIdIIdII', ole_date(timestamp), args.sequence, args.price,
        args.quantity, 0, financial, args.buyer, args.seller,
    )
    core = struct.pack('<IdI', args.sequence, args.price, args.quantity)
    needles = [('exact_44_byte_prefix', exact, 0), ('core_seq_price_qty', core, -8)]

    handle = kernel32.OpenProcess(
        PROCESS_VM_READ | PROCESS_QUERY_INFORMATION, False, args.pid
    )
    if not handle:
        raise ctypes.WinError(ctypes.get_last_error())

    result: dict[str, object] = {
        'pid': args.pid,
        'scanned_at': dt.datetime.now().isoformat(timespec='seconds'),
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
        'bytes_read': 0,
        'regions_read': 0,
        'matches': [],
    }
    seen: set[int] = set()
    chunk_size = args.chunk_mib * 1024 * 1024
    overlap = max(len(item[1]) for item in needles) - 1

    try:
        for base, region_size, protection, memory_type in regions(handle):
            result['regions_read'] += 1
            offset = 0
            carry = b''
            while offset < region_size:
                requested = min(chunk_size, region_size - offset)
                block = read_memory(handle, base + offset, requested)
                if not block:
                    break
                result['bytes_read'] += len(block)
                combined = carry + block
                combined_base = base + offset - len(carry)
                for label, needle, record_delta in needles:
                    for position in find_positions(combined, needle):
                        record_address = combined_base + position + record_delta
                        if record_address in seen:
                            continue
                        candidate = read_memory(handle, record_address, 64 * 1024)
                        record = decode_packed(candidate)
                        if not valid(record, target_date):
                            continue
                        seen.add(record_address)
                        runs = []
                        samples = []
                        for stride in (45, 48, 56, 64):
                            count = 0
                            cursor = 0
                            first = last = None
                            while cursor + 45 <= len(candidate):
                                current = decode_packed(candidate, cursor)
                                if not valid(current, target_date):
                                    break
                                first = first or current
                                last = current
                                if stride == 45 and len(samples) < 20:
                                    samples.append(serializable(current))
                                count += 1
                                cursor += stride
                            if count:
                                runs.append({
                                    'stride': stride,
                                    'records_in_64k_sample': count,
                                    'first_timestamp': first['timestamp'].isoformat(timespec='milliseconds'),
                                    'last_timestamp': last['timestamp'].isoformat(timespec='milliseconds'),
                                })
                        result['matches'].append({
                            'signature': label,
                            'address_hex': hex(record_address),
                            'region_base_hex': hex(base),
                            'region_size': region_size,
                            'protection': protection,
                            'memory_type': memory_type,
                            'record': serializable(record),
                            'runs': runs,
                            'sample_records_stride_45': samples,
                        })
                carry = combined[-overlap:]
                offset += len(block)
                if len(block) < requested:
                    break
    finally:
        kernel32.CloseHandle(handle)

    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding='utf-8')
    print(f"PID: {args.pid}")
    print(f"Memoria legivel: {result['bytes_read'] / 1024 / 1024:.1f} MiB")
    print(f"Regioes: {result['regions_read']}")
    print(f"Assinaturas validadas: {len(result['matches'])}")
    for match in result['matches']:
        print(f"  {match['address_hex']} {match['signature']} {match['record']} runs={match['runs']}")
    print(f"Relatorio: {args.output.resolve()}")
    return 0 if result['matches'] else 2


if __name__ == '__main__':
    raise SystemExit(main())
