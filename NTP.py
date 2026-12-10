#!/usr/bin/env python3
"""
NTP.py — the Daemon's UTC clock. Several NTP servers are asked at once, outliers are dropped, and the one offset that results is
applied to every timestamp the Daemon uses, so all nodes agree on the second a week changes.

Public API:
    now()    -> float     UTC seconds: the local clock plus the last measured offset (0 until a sync has worked)
    offset() -> float     the offset in use (true UTC - local clock), seconds
    sync(servers=None, timeout=5.0) -> dict | None
                          measure and apply. The get_offset() result plus "applied": bool, or None when nobody answered
    get_offset(servers=None, timeout=5.0) -> dict | None
                          measure only: {"true_utc", "local_at", "offset", "spread", "sources", "warning"}
    next_delay(t, epoch, period, halfd=HALFD) -> float
                          seconds from t (UTC) until the next sync, see below
    DEFAULT_SERVERS, TRUSTED_SERVERS     a server is "host" or "host:port"

When to sync (next_delay): every HALFD (6 h). Around each week change B (epoch + n * period) the samples are at B-2h, B-1h and B-1min,
none at B itself, then B+1min, then every HALFD again. The clock is fresh when the week changes and checked once after it.

CLI:
    python NTP.py                # full JSON (measure only)
    python NTP.py --offset       # offset only
    python NTP.py --clock        # true UTC only
"""
import argparse
import json
import os
import socket
import struct
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from statistics import median
from typing import List, Optional

# ─── constants ──────────────────────────────────────────────────────────
DEFAULT_SERVERS  = ["time.google.com", "time.cloudflare.com", "pool.ntp.org"]
TRUSTED_SERVERS  = ("time.google.com", "time.cloudflare.com")

NTP_PORT         = 123
NTP_PACKET_SIZE  = 48
NTP_EPOCH_OFFSET = 2208988800        # seconds between 1900 and 1970

SPREAD_TIGHT     = 0.200             # s: the offsets agree
SPREAD_LOOSE     = 2.0               # s: beyond this, only trusted servers count
RTT_MAX          = 1.0               # s: a slower round trip hides up to rtt/2 of error, so it is used only when nothing better answered

HALFD            = 21600.0           # regular sync interval (the Daemon's HALFD)
BEFORE_CHANGE    = (7200.0, 3600.0, 60.0)   # extra samples this long before a week change
AFTER_CHANGE     = 60.0              # and one this long after it (nothing at the change itself)

_offset = 0.0                        # the applied offset; one float, replaced whole, so no lock


# ─── the clock ──────────────────────────────────────────────────────────
def now() -> float:
    return time.time() + _offset


def offset() -> float:
    return _offset


# ─── single query ───────────────────────────────────────────────────────
def _ntp_to_unix(ts: int) -> float:
    secs, frac = ts >> 32, ts & 0xFFFFFFFF
    if not secs & 0x80000000: secs += 1 << 32           # the 32-bit seconds wrap in 2036: a clear top bit means era 1
    return (secs - NTP_EPOCH_OFFSET) + frac / (2 ** 32)


def _split(server: str):
    host, sep, port = server.rpartition(':')
    return (host, int(port)) if sep and port.isdigit() else (server, NTP_PORT)


def _query_one(server: str, timeout: float = 5.0):
    """-> (server, offset, rtt) or None. offset = true UTC - local clock (RFC 5905: ((T2-T1) + (T3-T4)) / 2); rtt in seconds."""
    host, port = _split(server)
    try:                                                 # resolve first: DNS time must not be counted as network delay
        addr = socket.getaddrinfo(host, port, socket.AF_INET, socket.SOCK_DGRAM)[0][4]
    except (OSError, IndexError):
        return None
    xmt = os.urandom(8)                                  # our transmit time field: the reply must echo it (a stray or forged packet does not)
    packet = bytearray(NTP_PACKET_SIZE)
    packet[0] = (0 << 6) | (4 << 3) | 3                  # LI=0, VN=4, Mode=3 (client)
    packet[40:48] = xmt
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        end = time.monotonic() + timeout
        t1 = time.time()
        s.sendto(bytes(packet), addr)
        while True:
            s.settimeout(max(0.01, end - time.monotonic()))
            data, _ = s.recvfrom(NTP_PACKET_SIZE + 16)
            t4 = time.time()
            if len(data) >= NTP_PACKET_SIZE and data[24:32] == xmt: break
    except OSError:                                      # includes the timeout
        return None
    finally:
        s.close()

    li, mode, stratum = data[0] >> 6, data[0] & 7, data[1]
    if li == 3 or mode != 4 or not 1 <= stratum <= 15:   # unsynchronised, not a server reply, or kiss-o'-death / unsynchronised stratum
        return None
    t2_ntp = struct.unpack("!Q", data[32:40])[0]         # receive timestamp
    t3_ntp = struct.unpack("!Q", data[40:48])[0]         # transmit timestamp
    if t2_ntp == 0 or t3_ntp == 0:
        return None
    t2, t3 = _ntp_to_unix(t2_ntp), _ntp_to_unix(t3_ntp)
    return server, ((t2 - t1) + (t3 - t4)) / 2.0, max(0.0, (t4 - t1) - (t3 - t2))


def _query_many(servers: List[str], timeout: float = 5.0) -> list:
    """All servers in parallel -> list of (server, offset, rtt) for the ones that answered."""
    if not servers: return []
    with ThreadPoolExecutor(max_workers=len(servers)) as ex:
        results = [f.result() for f in [ex.submit(_query_one, s, timeout) for s in servers]]
    return [r for r in results if r is not None]


# ─── combine ────────────────────────────────────────────────────────────
def _combine(samples: list) -> Optional[dict]:
    """samples: (server, offset, rtt). Offsets, not UTC readings, are compared: they are all relative to the same local clock, whereas a UTC
    reading carries the (different) instant each reply arrived."""
    if not samples:
        return None
    good = [s for s in samples if s[2] <= RTT_MAX] or samples
    local_at = time.time()

    def emit(rows: list, spread: float, warn: Optional[str]) -> dict:
        off = median(r[1] for r in rows)
        return {"true_utc": local_at + off, "local_at": local_at, "offset": off, "spread": spread,
                "sources": [r[0] for r in rows], "warning": warn}

    if len(good) == 1:
        return emit(good, 0.0, "single source")
    offs = [r[1] for r in good]
    spread, m = max(offs) - min(offs), median(offs)
    if spread <= SPREAD_TIGHT:
        return emit(good, spread, None)
    trusted = [r for r in good if r[0] in TRUSTED_SERVERS]
    if spread > SPREAD_LOOSE:
        if trusted: return emit(trusted, spread, f"wide spread {spread:.2f}s; trusted sources only")
        return emit(good, spread, f"wide spread {spread:.2f}s; no trusted source")
    if len(good) == 2:                                   # both sit the same distance from their median: nothing says which one is wrong
        if len(trusted) == 1: return emit(trusted, spread, f"two sources differ by {spread:.3f}s; the trusted one is used")
        return emit(good, spread, f"two sources differ by {spread:.3f}s")
    worst = max(good, key=lambda r: abs(r[1] - m))
    return emit([r for r in good if r is not worst], spread, f"dropped outlier {worst[0]}")


def get_offset(servers: Optional[List[str]] = None, timeout: float = 5.0) -> Optional[dict]:
    return _combine(_query_many(list(DEFAULT_SERVERS) if servers is None else list(servers), timeout))


def sync(servers: Optional[List[str]] = None, timeout: float = 5.0) -> Optional[dict]:
    """Measure and apply. Not applied (the old offset stays) when the spread was wide and no trusted server was among the answers."""
    global _offset
    r = get_offset(servers, timeout)
    if r is None:
        return None
    r["applied"] = "no trusted source" not in (r["warning"] or "")
    if r["applied"]:
        _offset = r["offset"]
    return r


# ─── schedule ───────────────────────────────────────────────────────────
def next_delay(t: float, epoch: float, period: float, halfd: float = HALFD) -> float:
    """Seconds from t (UTC) to the next sync: the nearest of the extra samples around the week change, or t + halfd. At least 0.5 s."""
    b = epoch + (int((t - AFTER_CHANGE - epoch) // period) + 1) * period      # the first week change B with B + AFTER_CHANGE after t
    points = [b - d for d in BEFORE_CHANGE] + [b + AFTER_CHANGE]
    nxt = min([p for p in points if p > t + 0.5] + [t + halfd])
    return max(0.5, nxt - t)


# ─── CLI ────────────────────────────────────────────────────────────────
def _main():
    ap = argparse.ArgumentParser(description="NTP multi-source estimate")
    ap.add_argument("--offset", action="store_true", help="print offset only (true - local)")
    ap.add_argument("--clock", action="store_true", help="print true UTC only")
    ap.add_argument("--servers", default=None, help="comma-separated list of NTP servers (host or host:port)")
    ap.add_argument("--timeout", type=float, default=5.0)
    args = ap.parse_args()

    r = get_offset(args.servers.split(",") if args.servers else None, args.timeout)
    if r is None:
        print(json.dumps({"error": "no NTP response"}))
        sys.exit(1)
    if args.offset:
        print(f"{r['offset']:+.6f}")
    elif args.clock:
        print(f"{r['true_utc']:.6f}")
    else:
        print(json.dumps(r, indent=2))


if __name__ == "__main__":
    _main()
