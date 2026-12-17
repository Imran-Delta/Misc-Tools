#!/usr/bin/env python3
# udp.py
"""
UDP transfer: sender + receiver, one-shot process.

  --send=true   (default)  sender
  --send=false             receiver

Sender   : reader -> GSO buffer -> spawn-per-GSO workers -> UDP; a listener
           thread handles ACK/NACK/MNCK/DONE/FORBIDDEN/PING; 30 s silence timer.
Receiver : recv thread -> piece buffers -> verify workers -> disk; the main
           thread is the supervisor (ACK/NACK/MNCK/DONE, loss recovery).

Engines  : the Python code here, or the Rust binary udp-engine (--engine auto|rust|
           python, --bin get|compile). Manifest building, help, progress display
           and the link cache stay in Python either way.
Pacing   : --adapt (default on) finds the rate the link can carry from how many
           blocks get re-requested; --rate is the ceiling. What it learns is saved
           per peer in links.txt and sets the next run's starting rate.
Slots    : --max-sources is a hard ceiling (default 1). --expect-sources says how
           many should show up (a shortfall warns at exit); with no
           --max-sources, named slots or --manifest it lifts the ceiling.
--save-path @discard : receive and hash-check in RAM, write nothing (link test).

Observability: --emit=events -> JSON lines on stdout; --emit=progress ->
ticker + logs on stderr; --emit=none -> errors only. Default: progress when
stderr is a TTY, else none. Errors always go to stderr.

--allow-reroute  : for peers reachable over several addresses (LAN + Tailscale/VPN):
           an unconnected socket bound to 0.0.0.0:<OS-chosen port> accepts a reply
           from any source address; NACK/MNCK echo the sender's own address (`to`).
--debug / -x     : decision log / "everything" trace (bash -x style), on stderr.

Receiver tables: T1 piece inventory (pruned as pieces land), T2 source
registry, T3 shared-hash tracker, T4 pieces written. `--help` is topic-aware
and colour-coded: try `udp.py --help receiver`, `--help exit`, `--help examples`.

Receiver model (addendum): Table 1 piece inventory (hash -> rows of
(source, pid), block_id range check), Table 2 source registry (--sourceid
slots: label | save_path | ip), Table 3 sparse duplicate tracker. Duplicate
hashes are normal. A receiver with no manifest for a peer asks for one
(NACK "manifest"); the sender serves it as a fake piece.

DEFERRED (spec only, no runnable logic; the three flags below are accepted and do
nothing, but a non-default value still makes --engine auto pick the slower Python engine):
  --io-workers>1        parallel readers, each owns a contiguous block range
  --read-cpu-workers>1  two-stage sender (reader + pack workers, pack queue)
  --fec=raptorq|rs      forward error correction
  multi-dest fan-out, multi-IP failover, tiered readers, Windows USO,
  adaptive MNCK sizing, PING/PONG rate probing.
"""

from __future__ import annotations

import argparse
import bisect
import collections
import errno
import glob as _glob
import hashlib
import heapq
import json
import math
import os
import platform
import queue
import re
import select
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import textwrap
import threading
import time
import zlib
from os import PathLike
from typing import Iterator, Optional, Union

try:
    import msgpack
except Exception as e:
    print(f"Message Pack Import Error: {e}")
    sys.exit(1)

try:
    import manifest as mf
    HAVE_MANIFEST = True
except ImportError:
    mf = None
    HAVE_MANIFEST = False


# ── constants ──────────────────────────────────────────────────────

PIECE_HASH_SIZE  = 32
HDR_SIZE         = 44            # piece_hash 32 | block_id 4 | data_len 4 | crc32 4
CTRL_FIXED_SIZE  = 11            # CTRL 4 | op 1 | len 2 | crc 4
CTRL_MAGIC       = b"CTRL"
DEFAULT_SEGMENT  = 1200
DEFAULT_BATCH    = 64
DEFAULT_DEST     = "127.0.0.1:9000"
DEFAULT_LISTEN   = "9000"
DEFAULT_IDLE     = 5.0
DEFAULT_TIMER    = 30.0
DEFAULT_START    = 60.0
DEFAULT_STALL    = 2.0
DEFAULT_MNCK_Y   = 1.0
GSO_LIMIT        = 32 * 1024 * 1024
RECV_LIMIT       = 64 * 1024 * 1024
MNCK_MAX_ENTRIES = 32
MAX_GSO_SEGS     = 64                       # kernel UDP_MAX_SEGMENTS (older kernels)
MAX_UDP_PAYLOAD  = {socket.AF_INET: 65507,  # SPEC BUG FIX: one GSO sendmsg is ONE
                    socket.AF_INET6: 65527}  # UDP datagram, so it must fit 64 KiB
SOL_UDP          = getattr(socket, "SOL_UDP", 17)
UDP_SEGMENT      = getattr(socket, "UDP_SEGMENT", 103)  # Python has no constant

OP_ACK, OP_NACK, OP_DONE, OP_DEATH = 0x01, 0x02, 0x03, 0x04
OP_FORBIDDEN, OP_PING, OP_PONG, OP_MNCK = 0x05, 0x06, 0x07, 0x08
OP_NAMES = {1: "ACK", 2: "NACK", 3: "DONE", 4: "DEATH", 5: "FORBIDDEN",
            6: "PING", 7: "PONG", 8: "MNCK"}

OP_ADDRESSED = 0x80       # opcode flag: a `to` block sits between payload and CRC
ADDRESSED_OPS = (OP_NACK, OP_MNCK)   # protocol rev 2: only these carry it
HOLE_LAG_BLOCKS = 16384   # reorder tolerance before a skipped piece is a "hole"
STOP = threading.Event()  # set by SIGINT/SIGTERM
SIGNUM = [0]
DONE_LINGER = 5.0   # s a finished receiver waits for a re-asked DONE when idle is disabled (--exit-after idle:0)
PING_PATIENCE = 15.0   # s a sender whose pieces are all ACKed keeps waiting for DONE while the receiver still PINGs (3 x its 5 s ping)
def pct_arg(s: str) -> float:
    try:
        v = float(str(s).rstrip("%"))
    except ValueError:
        raise argparse.ArgumentTypeError(f"not a number: {s!r}")
    if not 0 <= v < 100:
        raise argparse.ArgumentTypeError("expected 0 to 100 (percent)")
    return v


def _gso_selftest() -> Optional[str]:
    """None if UDP_SEGMENT really splits one sendmsg into several datagrams (Linux 4.18+), else why not. Older kernels
    accept the option and send ONE big datagram (IP-fragmented), which the receiver reads as a single block."""
    if not sys.platform.startswith("linux"):
        return "not Linux"
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as rx, socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as tx:
            rx.bind(("127.0.0.1", 0))
            rx.settimeout(0.5)
            tx.connect(rx.getsockname())
            tx.sendmsg([bytes(32)], [(SOL_UDP, UDP_SEGMENT, struct.pack("=H", 16))])
            n = len(rx.recv(64))
    except OSError as e:
        return f"self-test failed ({e})"
    return None if n == 16 else f"this kernel ignores UDP_SEGMENT (one {n} B datagram arrived instead of two 16 B)"


class Adapt:
    """Sender-side adaptive rate (--adapt on, the default; --rate is the ceiling). The receiver never says "slow down",
    but every lost datagram comes back as a resend request, so requested blocks / blocks sent is the loss signal.
    Brackets the link's capacity: lo = highest rate that stayed clean, hi = lowest that lost. Ramps x1.5 per step until
    the first loss, falls back to lo, then halves the gap one 3 s probe at a time until hi is within 5% of lo, and
    probes 5% above lo after 20 s without a change in case the link got faster. A step is judged only when its own
    sends and the requests they cause (about 1 s later) are in: 3 s. Guards: if the target is not what limits the send
    rate (sender CPU, a full socket buffer) it stops chasing it; if cutting the rate does not lower the loss it stops
    cutting; it freezes for the last 3% of the first pass. Same rules as the Rust engine."""
    START, MIN, MAX = 4.0 * 1048576, 262144.0, 17179869184.0
    GROW, SAMPLE, STEP_TICKS, REPROBE_TICKS = 1.5, 500, 3, 20

    def __init__(self, cap: int, tol: float, start: int = 0, wire: float = 1272.0):
        self.tol, self.wire = tol, wire
        self.cap = float(cap) if cap else self.MAX
        self.rate = min(max(float(start) if start else self.START, min(self.MIN, self.cap)), self.cap)
        self.lo, self.hi = 0.0, math.inf
        self.ring = collections.deque(maxlen=6)        # (time, blocks sent, blocks requested), cumulative, one per second
        self.next_tick = 0.0
        self.ticks = self.step_at = self.amb = self.futile = 0
        self.gave_up = False
        self.first_loss = 0.0
        self.last_loss = (0.0, 0.0)

    def get(self, now: float, sent: int, req: int, frozen: bool = False) -> float:
        if not self.ring:
            self.ring.append((now, sent, req))
            self.next_tick = now + 1.0
        elif now >= self.next_tick:
            self.next_tick = now + 1.0
            self.ring.append((now, sent, req))
            self.ticks += 1
            if not frozen and not self.gave_up:
                self._step()
        return self.rate

    def _step(self):
        r = self.ring
        if len(r) < 4 or self.ticks < self.step_at + self.STEP_TICKS:
            return
        # sends over the last two whole seconds before the previous tick, the requests they caused over the last two
        t3, s3, _ = r[-4]
        t1, s1, _ = r[-2]
        ds = s1 - s3
        d1, d2 = r[-3][1] - s3, s1 - r[-3][1]
        # a window with a stalled second (the start-up wait, a pause) says nothing about the rate: no verdict
        if ds < self.SAMPLE or min(d1, d2) * 10 < max(d1, d2):
            return
        f = (r[-1][2] - r[-3][2]) / ds
        actual = ds * self.wire / max(t1 - t3, 0.5)
        limited = actual < 0.8 * self.rate
        eff = min(self.rate, actual * 1.1) if limited else self.rate
        if f > 3 * self.tol:
            loss = True
        elif f > self.tol:
            self.amb += 1
            loss = self.amb >= 2
        else:
            self.amb = 0
            loss = False
        if loss:
            self.amb = 0
            self._on_loss(f, eff)
        elif f <= self.tol:
            self._on_clean(eff, actual, limited)

    def _on_loss(self, f: float, eff: float):
        if self.first_loss == 0.0:
            self.first_loss = eff
        lr, lf = self.last_loss
        self.futile = self.futile + 1 if (lr > 0 and eff < 0.8 * lr and f >= 0.8 * lf) else 0
        self.last_loss = (eff, f)
        if self.futile >= 2:
            self.gave_up = True
            self._set(self.first_loss, f"loss {f * 100:.0f}% no longer follows the rate: stopped adapting")
            return
        self.hi = min(self.hi, eff)
        if self.lo >= self.hi:
            self.lo = 0.85 * self.hi
        self._set(self.lo if self.lo > 0 else 0.7 * self.hi, f"loss {f * 100:.1f}% at {eff / 1048576:.2f} MiB/s")

    def _on_clean(self, eff: float, actual: float, limited: bool):
        self.futile = 0
        self.lo = max(self.lo, min(eff, actual))       # credit only what was really sent without loss
        if self.lo >= self.hi:
            self.hi = math.inf
        idle = self.ticks - self.step_at >= self.REPROBE_TICKS
        if limited:
            # the target is not what limits the send rate: hug what the sender really achieves, probe up now and then
            nxt = self.rate * 1.3 if idle else min(actual * 1.3, self.rate)
            why = "target not reached, following the real rate"
        elif math.isinf(self.hi):
            nxt, why = self.rate * self.GROW, "clean, ramping"
        elif self.hi > self.lo * 1.05:
            nxt, why = 0.5 * (self.lo + self.hi), "clean, narrowing"
        elif idle:
            self.hi *= 1.15
            nxt, why = min(self.lo * 1.05, self.hi), "settled, probing a little higher"
        else:
            return
        self._set(nxt, why)

    def _set(self, to: float, why: str):
        to = min(max(to, min(self.MIN, self.cap)), self.cap)
        if abs(to - self.rate) < 1.0:
            return
        hi = "none" if math.isinf(self.hi) else f"{self.hi / 1048576:.2f}"
        dlog("adapt", f"{self.rate / 1048576:.2f} -> {to / 1048576:.2f} MiB/s ({why}; clean up to {self.lo / 1048576:.2f}, loss from {hi})")
        self.rate = to
        self.step_at = self.ticks


# ── link cache ─────────────────────────────────────────────────────
# What the adaptive sender learned about a link (clean speed, where loss starts) is kept in links.txt so the next
# transfer to the same peer starts near it instead of ramping from 4 MiB/s. A starting hint only: a wrong or stale
# line costs one ramp. UDP_MANIFEST_TRANSFER names the folder, or turns the cache off.

CACHE_DIRNAME = "UDP_Manifest_PyRust"
LINK_FILE, LINK_TTL, LINK_MAX, LINK_START_FRAC = "links.txt", 24 * 3600, 64, 0.8
_LAST_SUMMARY: dict = {}       # the sender's final summary, set by whichever engine ran


def _cache_dir() -> Optional[str]:
    v = os.environ.get("UDP_MANIFEST_TRANSFER", "").strip()
    if v.lower() in ("off", "0", "no", "none"):
        return None
    if v:
        return v
    if os.name == "nt":
        base = os.environ.get("LOCALAPPDATA") or os.path.join(os.path.expanduser("~"), "AppData", "Local")
    else:
        base = os.environ.get("XDG_CACHE_HOME") or os.path.join(os.path.expanduser("~"), ".cache")
    return os.path.join(base, CACHE_DIRNAME)


def _link_key(dest: str) -> Optional[tuple]:
    """(local ip, peer host): the local address says which of our networks the path goes out on. A connected UDP
    socket picks its source address without sending anything."""
    try:
        host, port, fam = parse_dest(dest)
        with socket.socket(fam, socket.SOCK_DGRAM) as sk:
            sk.connect((host, port))
            return sk.getsockname()[0], host
    except (OSError, ValueError):
        return None


def _link_read(path: str) -> list:
    rows = []
    try:
        with open(path, encoding="utf-8") as f:
            for ln in f:
                if ln.startswith("#"):
                    continue
                d = dict(w.split("=", 1) for w in ln.split() if "=" in w)   # unknown keys are kept out of the way, not an error
                try:
                    rows.append({"local": d["local"], "peer": d["peer"], "link": int(d["link"]),
                                 "loss_at": int(d.get("loss_at", 0)), "t": int(d["t"])})
                except (KeyError, ValueError):
                    pass
    except OSError:
        pass
    return rows


def _link_lookup(key: tuple) -> int:
    """Cached clean speed (bytes/s) for this link, 0 if none or older than a day."""
    d = _cache_dir()
    if not d or not key:
        return 0
    for r in _link_read(os.path.join(d, LINK_FILE)):
        if (r["local"], r["peer"]) == key and time.time() - r["t"] <= LINK_TTL:
            return r["link"]
    return 0


def _link_store(key: tuple, link: int, loss_at: int) -> Optional[str]:
    """Write this link's line (atomic replace, newest first, 64 lines). Returns the file path, None if it could not."""
    d = _cache_dir()
    if not d or not key:
        return None
    path = os.path.join(d, LINK_FILE)
    try:
        now = int(time.time())
        rows = [r for r in _link_read(path) if (r["local"], r["peer"]) != key and now - r["t"] <= LINK_TTL]
        rows.insert(0, {"local": key[0], "peer": key[1], "link": link, "loss_at": loss_at, "t": now})
        os.makedirs(d, exist_ok=True)
        fd, tmp = tempfile.mkstemp(prefix="links.", suffix=".tmp", dir=d)
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write("# UDP_Manifest_PyRust link cache: one line per link, bytes/s, t = unix time. Safe to delete.\n")
            for r in rows[:LINK_MAX]:
                f.write(f"local={r['local']} peer={r['peer']} link={r['link']} loss_at={r['loss_at']} t={r['t']}\n")
        os.replace(tmp, path)
        return path
    except OSError:
        return None


def _link_start(a, out) -> Optional[tuple]:
    """Before a send: fill a.start_rate from the cache (80% of the cached clean speed) unless given. Returns the key."""
    if a.adapt != "on":
        return None
    key = _link_key(a.dest)
    if key and not a.start_rate:
        cached = _link_lookup(key)
        if cached:
            a.start_rate = int(cached * LINK_START_FRAC)
            out.log(f"link cache: starting at {a.start_rate / 1e6:.1f} MB/s (80% of {cached / 1e6:.1f} MB/s last time)")
    return key


def _link_finish(key: Optional[tuple], a, out):
    """After a send: say what the link looked like and keep it if it is news."""
    s = dict(_LAST_SUMMARY)
    _LAST_SUMMARY.clear()
    if not key or not s.get("done") or a.adapt != "on":
        return
    if s.get("adapt_gave_up"):
        out.log("link: resend requests did not follow the rate, so no speed was learned (not saved)")
        return
    link, loss = int(s.get("link_MBps", 0) * 1e6), int(s.get("loss_point_MBps", 0) * 1e6)
    if link <= 0:
        return
    cached = _link_lookup(key)
    if loss <= 0 and link <= cached:
        out.log(f"link: at least {link / 1e6:.1f} MB/s clean, no loss seen")
        return
    where = _link_store(key, link, loss)
    tail = f", saved to {where}" if where else " (could not save)"
    if loss > 0:
        out.log(f"link: about {link / 1e6:.1f} MB/s clean, loss from {loss / 1e6:.1f} MB/s{tail}")
    else:
        out.log(f"link: at least {link / 1e6:.1f} MB/s clean, no loss seen{tail}")


def _nack_str(s: str) -> bytes:
    """Lowercase ASCII, '01'-padded to 16 bytes, doubled to 32."""
    b = s.encode("ascii")[:16]
    b += (b"01" * 8)[:16 - len(b)]
    return b * 2


NACK_MANIFEST = _nack_str("manifest")
NACK_NEED     = _nack_str("need manifest")
NACK_FATAL    = _nack_str("ufixable issue")       # renamed: old string was 17 B
NACK_STRINGS  = {NACK_MANIFEST: "manifest", NACK_NEED: "need manifest",
                 NACK_FATAL: "ufixable issue"}
MANIFEST_MAGIC = NACK_MANIFEST     # piece_hash of the fake manifest piece
MANIFEST_MAGIC_UP = b"MANIFEST01010101" * 2    # accepted alias (spec Q)
MANIFEST_MAGICS = (MANIFEST_MAGIC, MANIFEST_MAGIC_UP)
MAX_MANIFEST_CHUNKS = 1 << 22


# ── output ─────────────────────────────────────────────────────────

class Out:
    def __init__(self, mode: Optional[str]):
        self.tty = sys.stderr.isatty()
        if mode in (None, "auto"):
            mode = "progress" if self.tty else "none"
        self.mode = mode
        self._lk = threading.Lock()
        self._tl = 0
        _OUT[0] = self

    def _clear(self):
        if self._tl and self.tty:
            sys.stderr.write("\r" + " " * self._tl + "\r")
            self._tl = 0

    def log(self, msg: str):
        if self.mode != "progress":
            return
        with self._lk:
            self._clear()
            print(msg, file=sys.stderr, flush=True)

    def err(self, msg: str):
        if self.tty and not os.environ.get("NO_COLOR"):
            code = "33" if msg.startswith("warn") else "1;31"
            msg = f"\x1b[{code}m{msg}\x1b[0m"
        with self._lk:
            self._clear()
            print(msg, file=sys.stderr, flush=True)

    def raw(self, line: str):
        """A debug/trace line: always printed, but never inside the ticker."""
        with self._lk:
            self._clear()
            print(line, file=sys.stderr, flush=True)

    def tick(self, text: str):
        if self.mode != "progress":
            return
        with self._lk:
            if self.tty:
                pad = max(0, self._tl - len(text))
                sys.stderr.write("\r" + text + " " * pad)
                sys.stderr.flush()
                self._tl = len(text)
            else:
                print(text, file=sys.stderr, flush=True)

    def line(self, text: str):
        """A machine-readable line on stdout, next to 'listening': `done<TAB>label<TAB>save_root` and
        `failed<TAB>label<TAB>count`. Not in events mode (the source_done event says the same there)."""
        if self.mode == "events":
            return
        with self._lk:
            self._clear()
            print(text, flush=True)

    def event(self, ev: str, **kw):
        if self.mode != "events":
            return
        rec = {"ev": ev, "t": round(time.time(), 3)}
        rec.update(kw)
        with self._lk:
            sys.stdout.write(json.dumps(rec, separators=(",", ":")) + "\n")
            sys.stdout.flush()

    def kv(self, title: str, items: dict):
        self.event(title, **items)
        for k, v in items.items():
            self.log(f"{k:<14}: {v}")


# ── debugging ──────────────────────────────────────────────────────
# --debug : decisions and state changes ("what did it decide, and why").
# -x      : everything, in the spirit of bash -x: every datagram in and out, every
#           socket call, every routing/retry decision. Call sites test the flag
#           BEFORE formatting, so both cost nothing when off.
DEBUG = False
XTRACE = False
_T0 = time.monotonic()
_OUT = [None]          # the active Out, so trace lines do not tear the ticker


def _dbg_emit(prefix: str, tag: str, msg: str):
    th = threading.current_thread().name
    line = f"{prefix} [{time.monotonic() - _T0:9.3f}] {'main' if th == 'MainThread' else th[:8]:<8} {tag:<6} {msg}"
    out = _OUT[0]
    if out is not None:
        out.raw(line)
    else:
        print(line, file=sys.stderr, flush=True)


def dlog(tag: str, msg: str):
    """--debug line. Guard the call with `if DEBUG:`."""
    _dbg_emit("D", tag, msg)


def xlog(tag: str, msg: str):
    """-x line. Guard the call with `if XTRACE:`."""
    _dbg_emit("+", tag, msg)


def hx(b, n: int = 12) -> str:
    b = bytes(b[:n])
    return b.hex() + ("..." if len(b) == n else "")


# ── frames ─────────────────────────────────────────────────────────

def addr_to_wire(addr) -> bytes:
    """(ip, port, ...) -> address bytes (4 or 16) + 2-byte port. IPv4-mapped IPv6
    is normalised to IPv4 and an IPv6 zone (%eth0) is dropped, so both ends
    compare the same bytes for the same host."""
    host, port = addr[0].split("%", 1)[0], int(addr[1])
    try:
        raw = socket.inet_pton(socket.AF_INET, host)
    except OSError:
        raw = socket.inet_pton(socket.AF_INET6, host)
        if raw[:12] == b"\0" * 10 + b"\xff\xff":
            raw = raw[12:]
    return raw + struct.pack(">H", port)


def wire_to_addr(b: bytes) -> tuple:
    raw, port = b[:-2], struct.unpack(">H", b[-2:])[0]
    return socket.inet_ntop(socket.AF_INET if len(raw) == 4 else socket.AF_INET6, raw), port


def fmt_addr(addr) -> str:
    return f"[{addr[0]}]:{addr[1]}" if ":" in str(addr[0]) else f"{addr[0]}:{addr[1]}"


def pack_ctrl(op: int, payload: bytes = b"", to: Optional[bytes] = None) -> bytes:
    """`to` (rev 2): the address this frame is sent to, as addr_to_wire() bytes.
    It rides between payload and CRC as `to_len(1) + to`, and sets OP_ADDRESSED."""
    tail = b""
    if to is not None:
        if not 3 <= len(to) <= 255:
            raise ValueError("bad `to` length")
        op |= OP_ADDRESSED
        tail = bytes([len(to)]) + to
    body = CTRL_MAGIC + bytes([op]) + struct.pack(">H", len(payload)) + payload + tail
    return body + struct.pack(">I", zlib.crc32(body) & 0xFFFFFFFF)


def parse_ctrl_ex(data) -> Optional[tuple]:
    """(op, payload, to) or None; `to` is None for a frame without the block. The
    flag is stripped from `op`. A data frame whose piece_hash happens to start
    with b'CTRL' (p=2^-32) fails the CRC here and falls through as data."""
    n = len(data)
    if n < CTRL_FIXED_SIZE or bytes(data[:4]) != CTRL_MAGIC:
        return None
    op = data[4]
    dl = int.from_bytes(data[5:7], "big")
    end = 7 + dl                                  # first byte after the payload
    to = None
    if end > n - 4:
        return None
    if op & OP_ADDRESSED:
        tl = data[end] if end < n - 4 else 0
        if tl < 3 or end + 1 + tl != n - 4:
            return None
        to = bytes(data[end + 1:end + 1 + tl])
        op &= 0x7F
    elif n != CTRL_FIXED_SIZE + dl:
        return None
    if (zlib.crc32(data[:n - 4]) & 0xFFFFFFFF) != int.from_bytes(data[n - 4:], "big"):
        return None
    return op, bytes(data[7:end]), to


def parse_ctrl(data) -> Optional[tuple]:
    """(op, payload) or None; see parse_ctrl_ex for the `to` block."""
    r = parse_ctrl_ex(data)
    return None if r is None else (r[0], r[1])


def pack_slot(buf: bytearray, idx: int, slot: int, ph: bytes,
              block_id: int, data: bytes) -> None:
    off = idx * slot
    ln = len(data)
    buf[off:off + 32] = ph
    struct.pack_into(">II", buf, off + 32, block_id, ln)
    crc = zlib.crc32(memoryview(buf)[off:off + 40])
    crc = zlib.crc32(data, crc)
    struct.pack_into(">I", buf, off + 40, crc & 0xFFFFFFFF)
    buf[off + 44:off + 44 + ln] = data       # rest of the slot stays zero


# ── helpers ────────────────────────────────────────────────────────

def _fix_streams():
    for s in (sys.stdout, sys.stderr):
        if hasattr(s, "reconfigure"):
            try:
                s.reconfigure(encoding="utf-8", errors="replace")
            except Exception:
                pass


def _expand_one_path(s: str, what: str) -> str:
    s = os.path.expanduser(os.path.expandvars(s))
    if not any(c in s for c in "*?["):
        return s
    matches = _glob.glob(s)
    if len(matches) > 1:
        raise ValueError(f"{what}: wildcard {s!r} matched {len(matches)} "
                         f"entries; need exactly 1")
    return matches[0] if matches else s


def _expand_source_list(items: list) -> list:
    out = []
    for item in items:
        s = os.path.expanduser(os.path.expandvars(item))
        if any(c in s for c in "*?["):
            m = _glob.glob(s)
            out.extend(m if m else [s])
        else:
            out.append(s)
    return out


# Spec K: a bare K/M/G/T is binary; the B suffix flips to SI (KB = 1000).
_SIZE_UNITS = {"": 1, "b": 1,
               "k": 1 << 10, "m": 1 << 20, "g": 1 << 30, "t": 1 << 40,
               "kib": 1 << 10, "mib": 1 << 20, "gib": 1 << 30, "tib": 1 << 40,
               "kb": 10**3, "mb": 10**6, "gb": 10**9, "tb": 10**12}
_TIME_UNITS = {"": 1.0, "ms": 0.001, "s": 1.0, "m": 60.0, "h": 3600.0}
_NUM_UNIT = re.compile(r"^\s*([0-9]*\.?[0-9]+)\s*([a-zA-Z]*)\s*$")


def _num_unit(s, table, what):
    m = _NUM_UNIT.match(str(s))
    if not m or m.group(2).lower() not in table:
        raise ValueError(f"bad {what}: {s!r} (units: "
                         f"{', '.join(u for u in table if u) or 'none'})")
    return float(m.group(1)) * table[m.group(2).lower()]


def parse_size(s) -> int:
    if isinstance(s, int):
        return s
    return int(_num_unit(s, _SIZE_UNITS, "size"))


def parse_time(s) -> float:
    if isinstance(s, (int, float)):
        return float(s)
    return _num_unit(s, _TIME_UNITS, "duration")


def _arg(fn):
    """argparse type wrapper: ValueError -> clean usage error."""
    def conv(v):
        try:
            return fn(v)
        except ValueError as e:
            raise argparse.ArgumentTypeError(str(e))
    conv.__name__ = fn.__name__
    return conv


size_arg, time_arg = _arg(parse_size), _arg(parse_time)


def parse_dest(s: str) -> tuple:
    if s.startswith("["):
        host, _, port = s[1:].partition("]:")
        if not port:
            raise ValueError(f"bad IPv6 (need [host]:port): {s!r}")
        return host, int(port), socket.AF_INET6
    if ":" not in s:
        raise ValueError(f"bad dest (need host:port): {s!r}")
    host, _, port = s.rpartition(":")
    if not host or not port:
        raise ValueError(f"bad dest (need host:port): {s!r}")
    return host, int(port), socket.AF_INET


def parse_listen(s: str) -> tuple:
    if s.isdigit():
        return "0.0.0.0", int(s), socket.AF_INET
    if s.startswith("["):
        host, _, port = s[1:].partition("]:")
        if not port:
            raise ValueError(f"bad IPv6 (need [host]:port): {s!r}")
        return host, int(port), socket.AF_INET6
    if ":" in s:
        host, _, port = s.rpartition(":")
        return (host or "0.0.0.0"), int(port), socket.AF_INET
    raise ValueError(f"bad listen: {s!r}")


def _safe_rel(path: str) -> str:
    """Manifest paths are attacker-controlled on the receiver."""
    p = path.replace("\\", "/")
    if "\0" in p or p.startswith("/") or (len(p) > 1 and p[1] == ":"):
        raise ValueError(f"unsafe path in manifest: {path!r}")
    parts = [c for c in p.split("/") if c not in ("", ".")]
    if not parts or ".." in parts:
        raise ValueError(f"unsafe path in manifest: {path!r}")
    return os.path.join(*parts)


def parse_key(s) -> bytes:
    """Same grammar as manifest.py --key: hex (optional 0x). Default MANIFESTO."""
    if s is None:
        return b"MANIFESTO"
    if isinstance(s, (bytes, bytearray)):
        return bytes(s)
    t = s.strip()
    t = t[2:] if t.startswith("0x") else t
    if len(t) % 2:
        raise ValueError(f"--key must be even-length hex: {s!r}")
    try:
        return bytes.fromhex(t)
    except ValueError:
        raise ValueError(f"--key must be hex (manifest.py has no string form): {s!r}")


def check_paths(root: str, files: list) -> list:
    """Spec 10: reject absolute paths, '..', and anything resolving outside root."""
    base = os.path.realpath(root)
    out = []
    for f in files:
        p = os.path.join(root, _safe_rel(f["path"]))
        rp = os.path.realpath(p)
        try:
            inside = os.path.commonpath([base, rp]) == base
        except ValueError:
            inside = False
        if not inside:
            raise ValueError(f"manifest path escapes save path: {f['path']!r}")
        out.append(p)
    return out


# ── manifest ───────────────────────────────────────────────────────

def validate_manifest(m: dict) -> None:
    ps, n, sz = int(m["piece_size"]), int(m["piece_count"]), int(m["size"])
    if ps <= 0:
        raise ValueError("manifest piece_size must be > 0")
    if n != -(-sz // ps):
        raise ValueError(f"manifest piece_count {n} != ceil(size/piece_size)")
    if len(m["pieces"]) != n * PIECE_HASH_SIZE:
        raise ValueError(f"manifest pieces blob is {len(m['pieces'])} bytes, "
                         f"expected {n * PIECE_HASH_SIZE}")
    run = 0
    for f in m["files"]:
        if int(f["offset"]) != run:
            raise ValueError(f"manifest file offsets not contiguous at "
                             f"{f['path']!r}")
        run += int(f["size"])
    if run != sz:
        raise ValueError("manifest file sizes do not sum to size")
    if sz == 0:
        raise ValueError("manifest describes an empty stream")


def load_manifest(path: Union[str, PathLike]) -> dict:
    with open(path, "rb") as fh:
        return parse_manifest_bytes(fh.read())


def parse_manifest_bytes(raw: bytes) -> dict:
    """Manifests from the wire are untrusted: bounded decode, then validate."""
    n = len(raw)
    m = msgpack.unpackb(raw, raw=False, max_bin_len=n, max_str_len=n,
                        max_array_len=n, max_map_len=4096, max_ext_len=0)
    if not isinstance(m, dict):
        raise ValueError("manifest is not a map")
    for k in ("files", "size", "piece_size", "piece_count",
              "pieces", "salt", "hash_alg"):
        if k not in m:
            raise ValueError(f"manifest missing {k!r}")
    validate_manifest(m)
    return m


def _build_manifest_subprocess(a, out) -> tuple[dict, bytes]:
    """Run manifest.py as a subprocess to build the manifest.

    Decouples udp.py from manifest.py internals. Progress comes for free:
    manifest.py renders its own stderr bar. Only the Ext_Piece_Verifier
    API stays imported in-process -- that is manifest.py's designed
    interface, and the receiver needs it for verification.

    Returns (manifest_dict, raw_msgpack_bytes).
    """
    here = os.path.dirname(os.path.abspath(__file__))
    script = os.path.join(here, "manifest.py")
    if not os.path.exists(script):
        if HAVE_MANIFEST and mf is not None:
            script = getattr(mf, "__file__", None)
        if not script or not os.path.exists(script):
            raise RuntimeError(
                "--source requires manifest.py on disk; not found "
                f"alongside udp.py ({here}) and not importable")

    if a.save_manifest:
        manifest_path = a.save_manifest
        keep = True
    else:
        fd, manifest_path = tempfile.mkstemp(
            prefix="udp_manifest_", suffix=".mpk")
        os.close(fd)
        keep = False

    cmd = [sys.executable, script,
           "--source", *a.source,
           "--dest", manifest_path]
    if a.piece_size:
        cmd += ["--piece-size", str(a.piece_size)]
    if a.hash_alg and a.hash_alg != "blake2b":
        cmd += ["--hash-alg", a.hash_alg]
    if a.key:
        cmd += ["--key", a.key]
    if a.threads and a.threads != "auto":
        cmd += ["--threads", str(a.threads)]
    if a.no_follow_symlinks:
        cmd += ["--no-follow-symlinks"]
    if a.support:
        cmd += ["--support", a.support]
    if out.mode == "none":
        cmd += ["--quiet"]

    out.log(f"building manifest: manifest.py --source "
            f"{len(a.source)} path(s) --dest {manifest_path}")
    try:
        result = subprocess.run(cmd, check=False)
    except OSError as e:
        if not keep:
            try: os.unlink(manifest_path)
            except OSError: pass
        raise RuntimeError(f"could not spawn manifest.py: {e}") from e

    try:
        if result.returncode != 0:
            raise RuntimeError(
                f"manifest.py exited {result.returncode}; "
                f"see its output above")
        try:
            with open(manifest_path, "rb") as fh:
                raw = fh.read()
        except OSError as e:
            raise RuntimeError(
                f"manifest.py exited 0 but wrote nothing usable "
                f"to {manifest_path}: {e}") from e
        if keep:
            out.log(f"manifest saved: {manifest_path}")
        return parse_manifest_bytes(raw), raw
    finally:
        if not keep:
            try: os.unlink(manifest_path)
            except OSError: pass


def _resolve_send_paths(files: list, root: str) -> list:
    a1 = [os.path.join(root, f["path"]) for f in files]
    a2 = []
    for f in files:
        parts = f["path"].replace("\\", "/").split("/", 1)
        a2.append(os.path.join(root, parts[1] if len(parts) == 2 else f["path"]))
    if all(os.path.exists(p) for p in a1):
        return a1
    if all(os.path.exists(p) for p in a2):
        return a2
    srcs = sorted({f["path"].split("/", 1)[0] for f in files})
    raise FileNotFoundError(
        f"cannot locate manifest files under root {root!r}\n"
        f"  tried: {a1[0]}\n  tried: {a2[0]}\n"
        f"hint: pass --root as the directory CONTAINING {srcs[0]!r}")


DISCARD = "@discard"         # --save-path value: check every piece in RAM, then drop it (link test, no disk)


def _is_discard(path) -> bool:
    """True for "@discard" and "@discard/<label>". A real folder of that name is still reachable as ./@discard."""
    return bool(path) and str(path).replace("\\", "/").split("/")[0] == DISCARD


def _discards(a) -> bool:
    """Does this receiver run throw data away anywhere?"""
    return a.send.lower() != "true" and (_is_discard(a.save_path) or any(_is_discard(r) for _, r in a.manisource or []))


def _resolve_save_root(root: str, files: list) -> str:
    if not files:
        return root
    parts = files[0]["path"].replace("\\", "/").split("/", 1)
    if len(parts) == 2 and os.path.basename(os.path.normpath(root)) == parts[0]:
        return os.path.dirname(os.path.normpath(root))
    return root


class PieceVerifier:
    """manifest.Ext_Piece_Verifier when available; else builtin keyed BLAKE2b
    (spec 4: blake2b(piece, key=salt, digest_size=32)) for hash_alg=blake2b."""

    def __init__(self, m: dict, support=None, trust_embedded=False):
        self.ext = None
        self.kind = "builtin blake2b"
        self._salt = bytes(m["salt"])
        self._pieces = bytes(m["pieces"])
        if HAVE_MANIFEST and hasattr(mf, "Ext_Piece_Verifier"):
            self.ext = mf.Ext_Piece_Verifier(
                m, output="int", support=support,
                trust_embedded_map=trust_embedded)
            self.kind = "manifest.Ext_Piece_Verifier"
        elif m["hash_alg"] != "blake2b":
            raise RuntimeError(f"hash_alg {m['hash_alg']!r} needs manifest.py")

    def check(self, pid: int, data: bytes) -> bool:
        if self.ext is not None:
            return self.ext.verify_at(pid, data) in (1, True)
        d = hashlib.blake2b(data, key=self._salt, digest_size=32).digest()
        return d == self._pieces[pid * 32:pid * 32 + 32]


# ── sender: planner / reader ───────────────────────────────────────

class BlockPlanner:
    def __init__(self, manifest: dict, root: str, seg: int):
        self.seg         = seg
        self.piece_size  = int(manifest["piece_size"])
        self.piece_count = int(manifest["piece_count"])
        self.size        = int(manifest["size"])
        self.pieces      = bytes(manifest["pieces"])
        self.files       = manifest["files"]
        self.fsizes      = [int(f["size"]) for f in self.files]
        self.offsets     = [int(f["offset"]) for f in self.files]
        self.paths       = _resolve_send_paths(self.files, root)
        for p, sz in zip(self.paths, self.fsizes):
            have = os.path.getsize(p)
            if have != sz:
                raise ValueError(f"source file changed since manifest: {p} "
                                 f"is {have} bytes, manifest says {sz}")
        self.cpp = -(-self.piece_size // seg)
        if (self.piece_count - 1) * self.cpp + self.cpp >= 1 << 32:
            raise ValueError("block_id would overflow uint32; raise "
                             "--segment-size or use bigger pieces")
        self._h2p = None

    def piece_hash(self, pid: int) -> bytes:
        return self.pieces[pid * 32:pid * 32 + 32]

    def piece_len(self, pid: int) -> int:
        return min(self.piece_size, self.size - pid * self.piece_size)

    def chunks_in_piece(self, pid: int) -> int:
        return -(-self.piece_len(pid) // self.seg)

    def pids_for_hash(self, h: bytes) -> list:
        """Identical pieces share a hash, so a hash can name several pids."""
        if self._h2p is None:
            d = collections.defaultdict(list)
            for pid in range(self.piece_count):
                d[self.piece_hash(pid)].append(pid)
            self._h2p = d
        return self._h2p.get(h, [])

    def block_info(self, bid: int):
        pid, ci = divmod(bid, self.cpp)
        if pid >= self.piece_count or ci >= self.chunks_in_piece(pid):
            return None
        off = pid * self.piece_size + ci * self.seg
        end = pid * self.piece_size + self.piece_len(pid)
        return self.piece_hash(pid), off, min(self.seg, end - off)

    def iter_blocks(self, limit: Optional[int]) -> Iterator[tuple]:
        n = self.piece_count if not limit else min(self.piece_count, limit)
        for pid in range(n):
            ph = self.piece_hash(pid)
            for ci in range(self.chunks_in_piece(pid)):
                bid = pid * self.cpp + ci
                _, off, ln = self.block_info(bid)
                yield bid, ph, off, ln

    def total_blocks(self, limit: Optional[int]) -> int:
        n = self.piece_count if not limit else min(self.piece_count, limit)
        tot = n * self.cpp
        if n == self.piece_count:
            tot -= self.cpp - self.chunks_in_piece(self.piece_count - 1)
        return tot


class Reader:
    _PREAD = hasattr(os, "pread")

    def __init__(self, plan: BlockPlanner):
        self.p, self._idx, self._fd = plan, -1, None

    def read(self, off: int, length: int) -> bytes:
        p = self.p
        out = bytearray()
        while len(out) < length:
            idx = bisect.bisect_right(p.offsets, off) - 1
            local = off - p.offsets[idx]
            avail = p.fsizes[idx] - local
            if idx < 0 or avail <= 0:
                raise ValueError(f"stream offset {off} outside any file")
            take = min(length - len(out), avail)
            self._open(idx)
            if self._PREAD:
                chunk = os.pread(self._fd, take, local)
            else:
                self._fd.seek(local)
                chunk = self._fd.read(take)
            if len(chunk) != take:
                raise IOError(f"short read from {p.paths[idx]} at {local}: "
                              f"wanted {take}, got {len(chunk)}")
            out += chunk
            off += take
        return bytes(out)

    def _open(self, idx: int):
        if idx == self._idx:
            return
        self.close()
        path = self.p.paths[idx]
        if self._PREAD:
            self._fd = os.open(path, os.O_RDONLY | getattr(os, "O_BINARY", 0))
        else:
            self._fd = open(path, "rb")
        self._idx = idx

    def close(self):
        if self._fd is not None:
            try:
                os.close(self._fd) if self._PREAD else self._fd.close()
            except OSError:
                pass
        self._fd, self._idx = None, -1


# ── sender: socket / packer / run ──────────────────────────────────

class Tx:
    """The sender's UDP socket, in one of two modes.

    connected (default): connect()ed to the receiver. The kernel then delivers
      only datagrams whose SOURCE address is the receiver's, and reports ICMP
      'port unreachable' as ConnectionRefusedError. If the receiver answers from
      a different address (it has several: LAN + Tailscale/VPN), replies vanish.

    reroute (--allow-reroute): not connected, bound to the wildcard on the port
      the OS picked, so a reply addressed to ANY local address on that port is
      delivered whatever its source. That removes the kernel's source check, so
      SenderRun verifies the `to` echo in NACK/MNCK itself, and ICMP errors are
      read from the error queue (IP_RECVERR, Linux) instead of raised."""

    IP_RECVERR, IPV6_RECVERR = 11, 25          # Linux values; Python has no constants

    def __init__(self, host: str, port: int, family: int, slot: int,
                 reroute: bool = False):
        self.slot, self.reroute, self.family = slot, reroute, family
        # resolve ONCE: sendto() with a hostname would resolve on every datagram
        self.dest = socket.getaddrinfo(host, port, family, socket.SOCK_DGRAM)[0][4]
        self.sock = socket.socket(family, socket.SOCK_DGRAM)
        # let the OS pick the port; bind the wildcard so a datagram addressed to
        # any local address (LAN, VPN, ...) on that port reaches this socket
        self.sock.bind(("::" if family == socket.AF_INET6 else "0.0.0.0", 0))
        # SO_SNDBUF is left at the OS default on purpose: a full send buffer is what makes send() block, which paces the
        # sender to the link. A large one (this used to ask 8 MiB) lets the sender outrun the Wi-Fi queue and lose
        # 15-60% of the datagrams (udp_probe.py, phone -> PC).
        self.errq = False
        if reroute:
            self.errq = self._enable_errqueue()
            probe = socket.socket(family, socket.SOCK_DGRAM)    # routing decision only:
            try:                                               # connect() sends nothing
                probe.connect(self.dest)
                my_ip = probe.getsockname()[0]
            finally:
                probe.close()
        else:
            self.sock.connect(self.dest)
            my_ip = self.sock.getsockname()[0]
        self.port = self.sock.getsockname()[1]
        self.local = (my_ip, self.port)             # what the receiver will see us as
        self.local_wire = addr_to_wire(self.local)
        self.gso_why = _gso_selftest()
        self.gso_ok = self.gso_why is None
        self.gso_note = None
        self._cm = [(SOL_UDP, UDP_SEGMENT, struct.pack("=H", slot))]
        if DEBUG:
            dlog("sock", f"sender socket {'UNCONNECTED (reroute)' if reroute else 'connected'}: "
                         f"local {fmt_addr(self.local)} (bound wildcard, port chosen by the OS) "
                         f"-> dest {fmt_addr(self.dest)}; errqueue={self.errq}")

    def _enable_errqueue(self) -> bool:
        try:
            if self.family == socket.AF_INET6:
                self.sock.setsockopt(socket.IPPROTO_IPV6, self.IPV6_RECVERR, 1)
            else:
                self.sock.setsockopt(socket.IPPROTO_IP, self.IP_RECVERR, 1)
            return True
        except OSError as e:
            if DEBUG:
                dlog("sock", f"IP_RECVERR unavailable ({e}); ICMP port-unreachable cannot be detected")
            return False

    def drain_errqueue(self) -> int:
        """Reroute mode: read the queued ICMP errors; returns how many were
        'connection refused' (nothing is listening at the destination)."""
        refused = 0
        while self.errq:
            try:
                _m, anc, _f, _a = self.sock.recvmsg(2048, 1024, socket.MSG_ERRQUEUE)
            except (BlockingIOError, InterruptedError):
                break
            except OSError:
                break
            for _lvl, typ, data in anc:
                if typ in (self.IP_RECVERR, self.IPV6_RECVERR) and len(data) >= 4:
                    code = struct.unpack("=I", data[:4])[0]
                    if XTRACE:
                        xlog("icmp", f"error queue: errno={code} ({errno.errorcode.get(code, '?')})")
                    if code == errno.ECONNREFUSED:
                        refused += 1
        return refused

    @staticmethod
    def _retry(fn):
        for _ in range(500):
            try:
                return fn()
            except OSError as e:
                if e.errno in (errno.ENOBUFS, errno.EAGAIN):
                    time.sleep(0.001)
                    continue
                raise
        raise OSError(errno.ENOBUFS, "send buffer exhausted")

    def send1(self, data):
        """One datagram to the receiver."""
        if XTRACE:
            xlog("tx", f"{len(data)}B -> {fmt_addr(self.dest)} head={hx(data)}")
        if self.reroute:
            return self._retry(lambda: self.sock.sendto(data, self.dest))
        return self._retry(lambda: self.sock.send(data))

    def send_batch(self, buf: bytearray, n: int):
        slot = self.slot
        mv = memoryview(buf)[:n * slot]
        if self.gso_ok and n > 1:
            try:
                addr = self.dest if self.reroute else None
                self._retry(lambda: self.sock.sendmsg([mv], self._cm, 0, addr))
                if XTRACE:
                    xlog("tx", f"GSO sendmsg {n} segments x {slot}B = {n * slot}B -> {fmt_addr(self.dest)}")
                return
            except (ConnectionRefusedError, ConnectionResetError):
                raise
            except OSError as e:
                if e.errno not in (errno.EINVAL, errno.ENOPROTOOPT,
                                   errno.EOPNOTSUPP, errno.EIO, errno.EMSGSIZE):
                    raise
                self.gso_ok = False
                self.gso_note = f"GSO disabled after {e!r}; using send() loop"
                if DEBUG:
                    dlog("tx", self.gso_note)
        for i in range(n):
            self.send1(mv[i * slot:(i + 1) * slot])

    def ctrl(self, op: int, payload: bytes = b""):
        try:
            self.send1(pack_ctrl(op, payload))
        except OSError as e:
            if XTRACE:
                xlog("tx", f"control {OP_NAMES.get(op, op)} not sent: {e!r}")

    def close(self):
        self.sock.close()


class Packer:
    """Fills one GSO buffer; flush() hands it to a spawned worker."""

    def __init__(self, run: "SenderRun"):
        self.r = run
        self.buf = bytearray(run.batch * run.slot)
        self.n = 0
        self.has_first_end = False

    def add(self, bid: int, ph: bytes, data: bytes):
        r = self.r
        pack_slot(self.buf, self.n, r.slot, ph, bid, data)
        self.n += 1
        if bid == r.first_last_bid:
            self.has_first_end = True
        if self.n == r.batch:
            self.flush()

    def flush(self):
        if self.n == 0:
            return
        r = self.r
        buf, n, fe = self.buf, self.n, self.has_first_end
        self.buf = bytearray(r.batch * r.slot)
        self.n, self.has_first_end = 0, False
        r._dispatch(buf, n)
        r.hi_block = r.hi_pending      # everything packed so far is now on its way
        if fe:
            r._start_timer()


class SenderRun:
    def __init__(self, a, manifest: dict, raw: bytes, out: Out):
        self.a, self.out = a, out
        self.host, self.port, self.family = parse_dest(a.dest)
        self.seg = a.segment_size
        self.slot = HDR_SIZE + self.seg
        self.plan = BlockPlanner(manifest, a.root, self.seg)
        self.manifest_src = "subprocess" if a.source else a.manifest

        lim = MAX_UDP_PAYLOAD[self.family] // self.slot
        if lim < 1:
            raise ValueError("segment-size too large for one UDP datagram")
        want = max(1, min(a.batch_size, MAX_GSO_SEGS))
        self.batch = min(want, lim)
        self.batch_note = (f"batch_size {a.batch_size} -> {self.batch}: one GSO "
                           f"sendmsg must fit {MAX_UDP_PAYLOAD[self.family]} "
                           f"B"
                           if self.batch != a.batch_size else None)
        ovh = 28 if self.family == socket.AF_INET else 48
        per_gso = (self.slot + ovh) * self.batch
        self.max_workers = max(1, a.gso_limit // per_gso)
        self.sem = threading.BoundedSemaphore(self.max_workers)
        self.rate = a.rate or 0
        self.adapt = Adapt(self.rate, a.loss_tolerance / 100.0, a.start_rate or 0, self.slot + 28) if a.adapt == "on" else None
        self._next_t = 0.0

        self.first_last_bid = self.plan.chunks_in_piece(0) - 1
        self.timer_len = a.timer
        self.timer_on = False
        self.last_rx = 0.0
        self.hi_block = -1             # highest block_id actually dispatched
        self.hi_pending = -1           # highest block_id packed
        self.fatal = None
        self.done_evt = threading.Event()
        self.wake = threading.Event()
        self.rs_lock = threading.Lock()
        self.rs_heap, self.rs_set = [], set()
        self.retries = collections.Counter()
        self.given_up = set()
        self.acked = set()
        self.live = set()
        self.live_lock = threading.Lock()
        self.st = collections.Counter()
        self.peak_live = 0
        self.last_prog = 0.0
        self.total = self.plan.total_blocks(a.max_pieces)
        self.n_lim = min(self.plan.piece_count, a.max_pieces or self.plan.piece_count)
        self._want = None
        self.raw = raw
        self.mf_req = False
        self.mf_chunks_req = set()
        self.last_mf_served = 0.0
        self.got_reply = False             # any control frame accepted yet
        self.timer_t0 = None
        self._hinted = False
        self.alt_srcs = set()              # reroute: source IPs other than --dest seen
        self.all_acked_t = None
        self.done_by_acks = False
        self.last_ping_rx = 0.0            # last PING from the receiver (it pings while verifying before DONE)
        self._warned_err = False

    @property
    def want(self) -> int:
        if self._want is None:
            self._want = len({self.plan.piece_hash(p) for p in range(self.n_lim)})
        return self._want

    # -- manifest fetch (sender side) ------------------------------------

    def _serve_manifest(self):
        """Addendum 4: manifest as a fake piece. Magic hash, block_id 1..N,
        sequential send() (no GSO), then the terminator (block_id 0, real
        hash, payload = chunk count N so the receiver can ask for gaps)."""
        now = time.monotonic()
        n = -(-len(self.raw) // self.seg)
        ids, full = None, False
        if self.mf_req and now - self.last_mf_served >= 0.5:
            self.mf_req, full = False, True
            ids = list(range(1, n + 1))
        elif self.mf_chunks_req:
            ids = sorted(self.mf_chunks_req)
            self.mf_chunks_req.clear()
        if not ids:
            return
        self.last_mf_served = now
        buf = bytearray(self.slot)
        if DEBUG:
            dlog("fetch", f"serving manifest: {len(ids)} chunk(s) of {n}"
                          f"{' + terminator' if full else ''} ({len(self.raw)} B)")
        try:
            for i in ids:
                buf[:] = bytes(self.slot)
                pack_slot(buf, 0, self.slot, MANIFEST_MAGIC, i,
                          self.raw[(i - 1) * self.seg:i * self.seg])
                self.tx.send1(buf)
            if full:
                buf[:] = bytes(self.slot)
                pack_slot(buf, 0, self.slot,
                          hashlib.blake2b(self.raw, digest_size=32).digest(),
                          0, struct.pack(">I", n))
                self.tx.send1(buf)
        except (ConnectionRefusedError, ConnectionResetError):
            self._on_refused()
        except OSError:
            self.st["send_err"] += 1
        self.st["manifest_chunks"] += len(ids)

    # -- control state --------------------------------------------------

    def _start_timer(self):
        if not self.timer_on and not self.a.no_ack:
            self.last_rx = self.timer_t0 = time.monotonic()
            self.timer_on = True
            if DEBUG:
                dlog("timer", f"silence timer started ({self.timer_len:g} s)")

    def _set_fatal(self, msg: str, code: int = 1, death: bool = False):
        if self.fatal is None:
            self.fatal = (msg, code)
            if DEBUG:
                dlog("fatal", f"{msg} (exit {code}{', sending DEATH' if death else ''})")
            if death:
                for _ in range(2):
                    self.tx.ctrl(OP_DEATH)
        self.wake.set()

    def _on_refused(self):
        if self.done_evt.is_set():
            return
        self._set_fatal("receiver refused (ICMP port unreachable): "
                        "nothing is listening there", 1, death=True)

    def _enqueue(self, bid: int):
        if bid > self.hi_block:      # not packed yet: initial pass will send it
            if XTRACE:
                xlog("resend", f"block {bid}: not sent yet (cursor {self.hi_block}), the first pass will")
            return
        with self.rs_lock:
            if bid not in self.rs_set:
                self.st["req_blocks"] += 1
                self.rs_set.add(bid)
                heapq.heappush(self.rs_heap, bid)
                if XTRACE:
                    xlog("resend", f"block {bid}: queued for resend")
            elif XTRACE:
                xlog("resend", f"block {bid}: already queued")
        self.wake.set()

    def _on_ctrl(self, op: int, payload: bytes) -> bool:
        """Returns False when the frame must NOT reset the silence timer
        (requests for a piece already given up on)."""
        plan = self.plan
        lim = self.a.max_pieces or plan.piece_count
        if XTRACE:
            xlog("ctrl", f"handling {OP_NAMES.get(op, op)} payload={len(payload)}B "
                         f"{hx(payload, 8) if payload else ''}")
        if op == OP_ACK and len(payload) == 32:
            self.acked.add(payload)
        elif op == OP_NACK and len(payload) == 32:
            name = NACK_STRINGS.get(payload)
            if name == "ufixable issue":
                self._set_fatal("receiver reported ufixable issue", 1)
            elif name:
                self.out.log(f"peer asked for the manifest ({name!r})")
                self.mf_req = True
                self.wake.set()
            else:
                if payload in self.given_up:
                    return False
                # only pieces already packed count: a receiver that is merely
                # waiting on a slow sender must not burn the retry budget
                pids = [p for p in plan.pids_for_hash(payload)
                        if p < lim and p * plan.cpp <= self.hi_block]
                if pids:
                    self.retries[payload] += 1
                    self.st["nacks"] += 1
                    # +1: the receiver's last-mile pass is one request beyond its cap
                    if self.retries[payload] > self.a.max_retries + 1:
                        self.given_up.add(payload)
                        self.out.err(
                            f"warn: giving up on piece {pids[0]} (hash "
                            f"{payload[:4].hex()}..) after {self.a.max_retries + 1} "
                            f"resends; source probably changed since the "
                            f"manifest was built")
                        self.wake.set()
                        return False
                    for pid in pids:
                        for ci in range(plan.chunks_in_piece(pid)):
                            self._enqueue(pid * plan.cpp + ci)
        elif op == OP_MNCK and len(payload) % 36 == 0:
            alive = False
            for i in range(0, len(payload), 36):
                h = payload[i:i + 32]
                bid = int.from_bytes(payload[i + 32:i + 36], "big")
                if h in MANIFEST_MAGICS:                # manifest chunk request
                    if 1 <= bid <= -(-len(self.raw) // self.seg):
                        self.mf_chunks_req.add(bid)
                        self.wake.set()
                    alive = True
                    continue
                pid = bid // plan.cpp
                if h in self.given_up:
                    continue
                alive = True
                if pid < lim and plan.piece_hash(pid) == h:
                    self.st["mnck_blocks"] += 1
                    self._enqueue(bid)
            return alive or not payload
        elif op == OP_DONE:
            self.done_evt.set()
            self.wake.set()
        elif op == OP_FORBIDDEN:
            self._set_fatal("receiver refused further data (FORBIDDEN)", 1)
        elif op == OP_PING and len(payload) == 4:
            self.last_ping_rx = time.monotonic()
            self.tx.ctrl(OP_PONG, payload)
        return True

    def _accept_frame(self, op: int, payload: bytes, to, src) -> bool:
        """Is this control frame for us? Connected mode: the kernel already
        filtered by source address. Reroute mode (no kernel filter):
          NACK/MNCK (they make us resend or serve the manifest) must echo OUR
            address in `to`; without a `to` they are accepted only from the
            peer's own address.
          every other frame is accepted from the peer's port, at any address.
        Frames that fail are counted (summary `foreign`) and traced."""
        tx = self.tx
        if not tx.reroute:
            return True
        dest_ip = addr_to_wire(tx.dest)[:-2]
        src_wire = addr_to_wire(src)
        same_ip = src_wire[:-2] == dest_ip
        if op in ADDRESSED_OPS:
            if to is not None:
                ok, why = to == tx.local_wire, "`to` is not this socket's address"
            else:
                ok, why = same_ip and src[1] == tx.dest[1], "no `to` and not from the peer's address"
        else:
            ok, why = src[1] == tx.dest[1], "not from the peer's port"
        if not ok:
            self.st["foreign"] += 1
            if DEBUG and (self.st["foreign"] <= 5 or XTRACE):
                dlog("drop", f"{OP_NAMES.get(op, op)} from {fmt_addr(src)}: {why}"
                             f"{'; to=' + fmt_addr(wire_to_addr(to)) if to else ''}"
                             f" (expected to={fmt_addr(tx.local)})")
            return False
        if not same_ip and src[0] not in self.alt_srcs:
            self.alt_srcs.add(src[0])
            self.out.log(f"note: replies arrive from {src[0]}, not from --dest "
                         f"{tx.dest[0]} (peer is multi-homed / VPN); accepted")
            if DEBUG:
                dlog("route", f"reply source {fmt_addr(src)} differs from dest {fmt_addr(tx.dest)}")
        return True

    def _listen(self):
        tx = self.tx
        sock = tx.sock
        while not (STOP.is_set() or self.done_evt.is_set() or self.fatal):
            try:
                r, _, _ = select.select([sock], [], [sock] if tx.errq else [], 0.2)
                if tx.errq and tx.drain_errqueue():
                    self._on_refused()
                if not r:
                    continue
                if tx.reroute:
                    data, src = sock.recvfrom(4096, socket.MSG_DONTWAIT)
                else:
                    data, src = sock.recv(4096), tx.dest
            except BlockingIOError:
                continue                    # only an ICMP error was pending
            except (ConnectionRefusedError, ConnectionResetError):
                self._on_refused()
                continue
            except OSError:
                if STOP.is_set() or self.fatal:
                    return
                time.sleep(0.05)
                continue
            rc = parse_ctrl_ex(data)
            if XTRACE:
                xlog("rx", f"{len(data)}B from {fmt_addr(src)} "
                           + (f"{OP_NAMES.get(rc[0], rc[0])} payload={len(rc[1])}B "
                              f"to={fmt_addr(wire_to_addr(rc[2])) if rc[2] else '-'}"
                              if rc else f"not a control frame head={hx(data)}"))
            if rc is None:
                continue
            if not self._accept_frame(rc[0], rc[1], rc[2], src):
                continue
            self.got_reply = True
            if self._on_ctrl(rc[0], rc[1]):
                self.last_rx = time.monotonic()   # valid control frame = alive

    # -- data path ------------------------------------------------------

    def _worker(self, buf: bytearray, n: int):
        try:
            self.tx.send_batch(buf, n)
            with self.live_lock:
                self.st["blocks_sent"] += n
                self.st["gso_batches"] += 1
            if XTRACE:
                xlog("send", f"batch of {n} blocks sent ({self.st['blocks_sent']} total)")
        except (ConnectionRefusedError, ConnectionResetError):
            self._on_refused()
        except OSError as e:
            self.st["send_err"] += 1
            if not self._warned_err:
                self._warned_err = True
                self.out.err(f"warn: send error {e!r} (timer decides)")
        finally:
            with self.live_lock:
                self.live.discard(threading.current_thread())
            self.sem.release()

    def _dispatch(self, buf: bytearray, n: int):
        while not self.sem.acquire(timeout=0.2):      # cap: reader blocks
            if STOP.is_set() or self.fatal:
                return
        if STOP.is_set() or self.fatal:
            self.sem.release()
            return
        now = time.monotonic()
        frozen = self.hi_block >= self.total // 100 * 97       # only resends are left
        rate = self.adapt.get(now, self.st["blocks_sent"], self.st["req_blocks"], frozen) if self.adapt else self.rate
        if rate:
            self._next_t = max(self._next_t, now) + n * (self.slot + 28) / rate
            lag = self._next_t - now
            if lag > 0 and STOP.wait(lag):
                self.sem.release()                  # interrupted while pacing
                return
        t = threading.Thread(target=self._worker, args=(buf, n), name="send", daemon=True)
        with self.live_lock:
            self.live.add(t)
            self.peak_live = max(self.peak_live, len(self.live))
        t.start()

    def _drain_resends(self, rd: Reader, pk: Packer, limit: int = 512):
        for _ in range(limit):
            with self.rs_lock:
                if not self.rs_heap:
                    return
                bid = heapq.heappop(self.rs_heap)
                self.rs_set.discard(bid)
            info = self.plan.block_info(bid)
            if info is None:
                continue
            ph, off, ln = info
            pk.add(bid, ph, rd.read(off, ln))
            self.st["resent"] += 1

    def _service(self, rd: Reader, pk: Packer, final: bool):
        now = time.monotonic()
        if not self.a.no_ack:
            self._serve_manifest()
            self._drain_resends(rd, pk)
        if final:
            pk.flush()
        if (self.timer_on and not self.got_reply and not self._hinted
                and now - self.timer_t0 > 5.0 and not self.a.no_ack):
            self._hinted = True
            foreign = self.st["foreign"]
            self.out.err(
                "warn: no reply from the receiver 5 s after the first piece went out. "
                + (f"{foreign} frame(s) were dropped as not addressed to this socket "
                   f"(see --debug)." if self.tx.reroute and foreign else
                   "Nothing is reaching this socket at all (firewall? wrong --dest?)."
                   if self.tx.reroute else
                   "If the receiver is running, its replies may come from another "
                   "address than --dest (VPN/Tailscale/multi-homed): try --allow-reroute, "
                   "and compare `tcpdump -ni any udp port " + str(self.tx.port) + "`."))
        if (self.timer_on and self.fatal is None and not self.done_evt.is_set()
                and now - self.last_rx > self.timer_len):
            self._set_fatal(f"no ACK/NACK/DONE for {self.timer_len:g} s; "
                            f"giving up", 1, death=True)
        if now - self.last_prog >= 1.0:
            self.last_prog = now
            sent = self.st["blocks_sent"]
            want = self.want
            pct = 100.0 * min(len(self.acked), want) / want if want else 100
            self.out.tick(f"[{pct:5.1f}%] acked {len(self.acked):,}/{want:,} pieces  "
                          f"sent {sent:,} blocks  resent {self.st['resent']:,}"
                          f"  workers {len(self.live)}")
            self.out.event("progress", blocks_sent=sent, total_blocks=self.total, want=want,
                           acked=len(self.acked), resent=self.st["resent"])

    # -- run ------------------------------------------------------------

    def run(self) -> int:
        a, plan, out = self.a, self.plan, self.out
        out.log("opening socket")
        self.tx = Tx(self.host, self.port, self.family, self.slot,
                     reroute=a.allow_reroute)
        if self.batch_note:
            out.log("note: " + self.batch_note)
        if DEBUG:
            dlog("send", f"dest {fmt_addr(self.tx.dest)} slot {self.slot}B batch {self.batch} "
                         f"workers<={self.max_workers} rate={self.rate or ('adaptive' if self.adapt else 'unpaced')} "
                         f"{self.total} blocks in {self.plan.piece_count} piece(s)")
        out.log("send path   : " + ("GSO sendmsg+UDP_SEGMENT" if self.tx.gso_ok and self.batch > 1
                                     else "send() loop"))
        if self.tx.gso_why and sys.platform.startswith("linux"):
            out.log(f"note: GSO not used: {self.tx.gso_why}")
        info = {
            "mode": "sender", "manifest": self.manifest_src, "root": a.root,
            "piece_size": plan.piece_size, "piece_count": plan.piece_count,
            "chunks_per_piece": plan.cpp, "total_blocks": self.total,
            "size": plan.size, "segment_size": self.seg,
            "batch_size": self.batch, "slot_size": self.slot,
            "dest": f"{self.host}:{self.port}", "gso": self.tx.gso_ok and self.batch > 1,
            "max_workers": self.max_workers, "ack_mode": not a.no_ack,
            "socket": "unconnected (--allow-reroute)" if a.allow_reroute else "connected",
            "local": fmt_addr(self.tx.local),
        }
        out.kv("start", info)
        rd = Reader(plan)
        pk = Packer(self)
        listener = None
        if not a.no_ack:
            listener = threading.Thread(target=self._listen, name="listen", daemon=True)
            listener.start()
        t0 = time.monotonic()
        try:
            for bid, ph, off, ln in plan.iter_blocks(a.max_pieces):
                if STOP.is_set() or self.fatal:
                    break
                pk.add(bid, ph, rd.read(off, ln))
                self.hi_pending = bid
                if pk.n == 0:
                    self._service(rd, pk, False)
            pk.flush()
            if not a.no_ack:
                while not (STOP.is_set() or self.fatal or self.done_evt.is_set()):
                    self._service(rd, pk, True)
                    if (self.given_up and not self.rs_set
                            and len(self.acked | self.given_up) >= self.want):
                        break              # spec 9.3: end of job, exit 1
                    if len(self.acked) >= self.want:
                        # every piece ACKed = verified. DONE is unacknowledged,
                        # so if it was lost, do not wait out the 30 s timer.
                        t = time.monotonic()
                        if self.all_acked_t is None:
                            self.all_acked_t = t
                        else:
                            # the receiver PINGs while it re-verifies the files before DONE: keep waiting while it does
                            busy = self.last_ping_rx > self.all_acked_t - 1.0   # first PING can land just before the loop sees the last ACK
                            if busy:
                                wait, ref = max(self.a.done_grace, PING_PATIENCE), self.last_ping_rx
                            else:
                                wait, ref = self.a.done_grace, self.all_acked_t
                            if t - ref > wait:
                                self.done_by_acks = True
                                out.log("note: all pieces ACKed but DONE never arrived; "
                                        "treating transfer as complete")
                                break
                    self.wake.wait(0.1)
                    self.wake.clear()
        except (IOError, ValueError) as e:
            self._set_fatal(f"read error: {e}", 1)
        finally:
            for t in list(self.live):                # drain in-flight batches first,
                t.join(5.0)                          # so DEATH is the last frame sent
            # any end without DONE (signal, read error, pieces given up, ...) tells the receiver; UDP, so twice
            if not self.done_evt.is_set() and not self.done_by_acks and not a.no_ack:
                for _ in range(2):
                    self.tx.ctrl(OP_DEATH)
            stopped = STOP.is_set()
            rd.close()
            self.tx.close()
        el = time.monotonic() - t0
        wire = self.st["blocks_sent"] * (self.slot + (28 if self.family == socket.AF_INET else 48))
        summ = {
            "blocks_sent": self.st["blocks_sent"], "gso_batches": self.st["gso_batches"],
            "resent": self.st["resent"], "nacks": self.st["nacks"],
            "mnck_blocks": self.st["mnck_blocks"], "send_err": self.st["send_err"],
            "foreign": self.st["foreign"], "peak_workers": self.peak_live, "wire_bytes": wire,
            "rate_final_MBps": round((self.adapt.rate if self.adapt else 0) / 1e6, 1),
            "link_MBps": round((self.adapt.lo if self.adapt else 0) / 1e6, 1),
            "loss_point_MBps": round((self.adapt.hi if self.adapt and not math.isinf(self.adapt.hi) else 0) / 1e6, 1),
            "adapt_gave_up": bool(self.adapt and self.adapt.gave_up),
            "elapsed_s": round(el, 3),
            "wire_MBps": round(wire / el / 1e6, 1) if el > 0 else 0,
            "done": self.done_evt.is_set(), "done_by_acks": self.done_by_acks,
        }
        if self.tx.gso_note:
            out.log("note: " + self.tx.gso_note)
        out.log("")
        _LAST_SUMMARY.update(summ)
        out.kv("summary", summ)
        if self.fatal:
            out.err(f"error: {self.fatal[0]}")
            out.event("error", msg=self.fatal[0])
            return self.fatal[1]
        if stopped and not self.done_evt.is_set():
            return 128 + (SIGNUM[0] or signal.SIGINT)
        if self.given_up and not self.done_evt.is_set():
            out.err(f"error: {len(self.given_up)} piece(s) given up; transfer incomplete")
            return 1
        if a.no_ack or self.done_evt.is_set() or self.done_by_acks:
            return 0
        return 1


# ── receiver ───────────────────────────────────────────────────────

class PieceBuf:
    __slots__ = ("src", "pid", "nb", "data", "arrivals", "last_t", "addr")

    def __init__(self, src, pid, nb, seg, now, addr):
        self.src, self.pid, self.nb = src, pid, nb
        self.data = bytearray(nb * seg)
        self.arrivals = set()
        self.last_t = now
        self.addr = addr


class RxStats:
    FIELDS = ("datagrams", "crc_fail", "bad_frame", "bad_len", "bad_index",
              "unknown_hash", "dropped", "dup_blocks", "accepted",
              "pieces_ok", "pieces_bad", "bytes_written", "fanout_writes",
              "acks", "nacks", "mncks", "mnck_blocks", "hole_reqs",
              "manifests_fetched", "pings", "after_death", "parked", "unique_bytes")

    def __init__(self):
        for k in self.FIELDS:
            setattr(self, k, 0)

    def as_dict(self):
        return {k: getattr(self, k) for k in self.FIELDS}


class PiecesWritten:
    """Table 4: which pieces of one source are on disk. A bytearray is
    1 B/piece, so range compression buys nothing until ~1e8 pieces; the API
    (has / add / next_unwritten) is what a range list would implement."""
    __slots__ = ("flags", "n", "_lock")

    def __init__(self, count: int):
        self.flags = bytearray(count)
        self.n = 0
        self._lock = threading.Lock()

    def has(self, pid: int) -> bool:
        return self.flags[pid] == 1

    def add(self, pid: int) -> bool:
        """Atomic test-and-set: True for exactly one caller per piece."""
        with self._lock:
            if self.flags[pid]:
                return False
            self.flags[pid] = 1
            self.n += 1
            return True

    def next_unwritten(self, start: int, end: int) -> int:
        return self.flags.find(0, start, end)


class FileCache:
    """Output files stay open between piece writes (before: open, seek, write, close for every piece).
    Safeguards:
      * at most `cap` files open at once; the least recently used are closed first, a file being written is never closed;
      * POSIX: os.pwrite (no shared offset, no lock). Elsewhere (Windows): seek + write under a per-file lock;
        raw os-level descriptors, so nothing sits in a Python buffer;
      * a failed write drops that handle and retries once on a fresh one (the file may have been replaced meanwhile);
        the second failure raises, as the old code did;
      * a source's files are closed when it completes, before it is reported done (an open handle blocks rename and
        delete on Windows, and the caller may move the files), and everything is closed at exit."""
    PWRITE = hasattr(os, "pwrite")

    def __init__(self, cap: int = 64):
        self.cap = max(1, cap)
        self._lock = threading.Lock()
        self._h = collections.OrderedDict()        # path -> [fd, users, write_lock, retired]

    @staticmethod
    def _close(ent):
        try:
            os.close(ent[0])
        except OSError:
            pass

    def _acquire(self, path: str):
        with self._lock:
            ent = self._h.get(path)
            if ent is None:
                ent = [os.open(path, os.O_WRONLY | getattr(os, "O_BINARY", 0)), 0, threading.Lock(), False]
                self._h[path] = ent                # FileNotFoundError etc. propagate, as before
            else:
                self._h.move_to_end(path)
            ent[1] += 1                            # in use from here: never evicted
            for p in list(self._h):                # over the cap: close idle, oldest first
                if len(self._h) <= self.cap:
                    break
                e = self._h[p]
                if e[1] == 0:
                    del self._h[p]
                    self._close(e)
            return ent

    def _release(self, path: str, ent, bad: bool = False):
        with self._lock:
            ent[1] -= 1
            if bad and self._h.get(path) is ent:
                del self._h[path]
                ent[3] = True
            if ent[3] and ent[1] == 0:
                self._close(ent)                   # retired while in use: the last user closes it

    def _write(self, ent, off: int, data):
        fd, mv = ent[0], memoryview(data)
        if self.PWRITE:
            while len(mv):
                n = os.pwrite(fd, mv, off)
                if n <= 0:
                    raise OSError(errno.EIO, "short write")
                mv, off = mv[n:], off + n
        else:
            with ent[2]:
                os.lseek(fd, off, os.SEEK_SET)
                while len(mv):
                    n = os.write(fd, mv)
                    if n <= 0:
                        raise OSError(errno.EIO, "short write")
                    mv = mv[n:]

    def write(self, path: str, off: int, data):
        for attempt in (0, 1):
            ent = self._acquire(path)
            try:
                self._write(ent, off, data)
            except OSError:
                self._release(path, ent, bad=True)
                if attempt:
                    raise
                continue
            self._release(path, ent)
            return

    def close_paths(self, paths):
        with self._lock:
            for p in set(paths):
                ent = self._h.pop(p, None)
                if ent is None:
                    continue
                if ent[1] == 0:
                    self._close(ent)
                else:
                    ent[3] = True

    def close_all(self):
        self.close_paths(list(self._h))


_FILES = FileCache()


class Slot:
    """Table 2 row: source | save_path | ip.  ip = first peer to deliver for
    this source, never reassigned. Replies use Source.last_peer (rebind/NAT);
    DONE goes to every peer in Source.peers."""
    __slots__ = ("label", "save_path", "ip", "src", "retired", "auto")

    def __init__(self, label, save_path, auto=False):
        self.label, self.save_path, self.ip = label, save_path, None
        self.src, self.retired = None, False
        self.auto = auto               # --max-sources: named by the sender's IP when its manifest arrives


def _canon(path: str) -> str:
    return os.path.normcase(os.path.realpath(path))


class Source:
    """A registered manifest: its pieces, files, progress and liveness."""

    def __init__(self, idx: int, slot: Slot, m: dict, seg: int, a):
        self.idx, self.slot, self.seg = idx, slot, seg
        discard = _is_discard(slot.save_path)            # no paths = nothing is created, written or claimed
        self.save_root = slot.save_path if discard else _resolve_save_root(slot.save_path, m["files"])
        self.piece_size  = int(m["piece_size"])
        self.piece_count = int(m["piece_count"])
        self.size        = int(m["size"])
        self.pieces      = bytes(m["pieces"])
        self.files       = m["files"]
        self.fsizes      = [int(f["size"]) for f in self.files]
        self.offsets     = [int(f["offset"]) for f in self.files]
        self.cpp         = -(-self.piece_size // seg)
        self.target      = (min(self.piece_count, a.max_pieces)
                            if a.max_pieces else self.piece_count)
        self.paths       = [] if discard else check_paths(self.save_root, self.files)    # spec 10
        self.verifier    = PieceVerifier(m, a.support, a.trust_embedded_map)
        self.tab4 = PiecesWritten(self.piece_count)
        self.inflight = {}
        self.peers = set()
        self.last_peer = None
        # completion / DONE bursts
        self.done_at = None
        self.done_left = 0
        self.next_done = 0.0
        self.notified = False       # DONE / give-up burst started
        self.redone = False
        self.last_redone = 0.0
        # liveness: dead = silent (revivable); terminal = peers sent DEATH
        self.dead = False
        self.terminal = False
        self.last_act = time.monotonic()
        self.last_ping = 0.0
        self.ping_seq = 0
        # recovery: per-piece retry states. A piece is exactly one of
        #   written  (tab4)      verified and on disk, terminal (late arrivals still win)
        #   active   (outstanding) pid -> [last_sent_t, attempts]
        #   parked   attempts exhausted; waits for the last-mile pass
        #   failed   gave up; counts toward `complete`, never toward `all_written`
        #   untouched  none of the above
        self.outstanding = {}
        self.parked = set()
        self.failed = set()
        self.bad_verify = collections.Counter()   # hash-mismatch deliveries per piece
        self.lastmile_t = None
        self.last_info_t = time.monotonic()       # last time this source taught us something
        self.scan_pos = 0
        self.gap_peak = 0.0                       # decaying max inter-arrival gap (s)
        self.last_req_t = -1e9                    # when we last sent this source a request
        self.fail_noted = False
        self.fatal_left = 0
        self.fail_next = 0.0
        self.low = 0
        self.pending = []
        self.last_mnck = time.monotonic()
        self.max_seen = -1
        self.got_first = False
        self.last_data_t = time.monotonic()
        self.last_ack = {}

    @property
    def complete(self) -> bool:
        """Done trying: every piece is written or given up on."""
        return self.tab4.n + len(self.failed) >= self.target

    @property
    def all_written(self) -> bool:
        return self.tab4.n >= self.target

    def clear_state(self, pid: int):
        """A piece reached disk: whatever retry state it had is moot."""
        self.outstanding.pop(pid, None)
        self.parked.discard(pid)
        self.failed.discard(pid)
        self.bad_verify.pop(pid, None)

    def ph(self, pid: int) -> bytes:
        return self.pieces[pid * 32:pid * 32 + 32]

    def piece_len(self, pid: int) -> int:
        return min(self.piece_size, self.size - pid * self.piece_size)

    def precreate(self):
        """Spec 8.4: non-destructive."""
        for p, sz in zip(self.paths, self.fsizes):
            d = os.path.dirname(p)
            if d:
                os.makedirs(d, exist_ok=True)
            if os.path.exists(p):
                if os.path.getsize(p) != sz:
                    with open(p, "r+b") as fh:
                        fh.truncate(sz)
            else:
                with open(p, "wb") as fh:
                    fh.truncate(sz)

    def write_at(self, stream_off: int, data):
        if not self.paths:                               # @discard: the piece was already hash-checked
            return
        got, total = 0, len(data)
        while got < total:
            pos = stream_off + got
            idx = bisect.bisect_right(self.offsets, pos) - 1
            local = pos - self.offsets[idx]
            avail = self.fsizes[idx] - local
            if idx < 0 or avail <= 0:
                raise ValueError(f"stream offset {pos} outside any file")
            take = min(total - got, avail)
            _FILES.write(self.paths[idx], local, data[got:got + take])
            got += take

    def close_files(self):
        _FILES.close_paths(self.paths)


class Fetch:
    """Manifest-fetch state for one unbound peer."""
    __slots__ = ("phase", "first_req", "last_req", "last_mf", "last_creq", "need_t",
                 "chunks", "nbytes", "maxid", "total_n", "term_hash",
                 "forbid_t", "last_forbid", "done")

    def __init__(self):
        self.phase = "polite"           # polite -> hard -> forbidden ; rejected
        self.first_req = self.last_req = -1e9
        self.last_mf = self.last_creq = -1e9
        self.need_t = 1e18
        self.chunks = None
        self.nbytes = 0
        self.maxid = 0
        self.total_n = None
        self.term_hash = None
        self.forbid_t = None
        self.last_forbid = -1e9
        self.done = False


class ExitPolicy:
    """--exit-after modes (spec J). 0 disables a mode."""

    def __init__(self, items=None, start=60.0):
        self.idle, self.nprogress, self.total = 5.0, 30.0, 0.0
        self.speed = None                       # unique-delivered bytes: (bytes/s, window s)
        self.speed_write = None                 # bytes written to disk
        self.start = start
        for it in items or []:
            mode, _, val = it.partition(":")
            mode = mode.strip().lower()
            if not val:
                raise ValueError(f"--exit-after {it!r}: expected MODE:VALUE")
            if mode in ("idle", "nprogress", "total"):
                setattr(self, mode, parse_time(val))
            elif mode in ("speed", "speed-write"):
                rate, _, win = val.partition("@")
                spec = (parse_size(rate), parse_time(win) if win else 30.0)
                setattr(self, mode.replace("-", "_"), spec)
            else:
                raise ValueError(f"--exit-after: unknown mode {mode!r} "
                                 f"(idle, nprogress, total, speed, speed-write)")

    def describe(self) -> dict:
        return {"idle": self.idle, "nprogress": self.nprogress, "total": self.total,
                "speed": (f"{self.speed[0]}B/s@{self.speed[1]:g}s" if self.speed else 0),
                "speed-write": (f"{self.speed_write[0]}B/s@{self.speed_write[1]:g}s"
                                if self.speed_write else 0)}


class Receiver:
    def __init__(self, slots: list, prebound: list, listen, a, out: Out,
                 policy: ExitPolicy):
        host, port, family = listen
        self.a, self.out, self.slots, self.policy = a, out, slots, policy
        self.seg = a.segment_size
        self.sources = []                 # active (registered, not retired)
        self.retired = []                 # (label, done, target) of deleted sources
        self.by_idx = {}
        self.n_registered = 0
        # Table 1: piece_hash -> (src,pid) | [(src,pid),..]. Readers are lockless;
        # writers (register / prune) take t1_lock because a row update is a
        # read-modify-write, which dict atomicity does not cover.
        self.t1 = {}
        self.t1_lock = threading.Lock()
        self.multi = set()                # hashes present in >1 source
        self.dups = set()                 # hashes with >1 row anywhere (incl. one source)
        self.dup_written = set()          # of those, hashes already written once
        self.t3 = {}                      # Table 3: hash -> {(src.idx,pid): {ip,..}}
        self.peer_srcs = {}               # peer -> {Source}
        self.fetch = {}
        self.claimed = {}                 # canonical path -> source label
        self.max_alive = max(1, a.max_inflight or a.recv_limit)
        self.mnck_y = a.mnck_interval
        self.stall = a.stall
        self.cooldown = max(self.stall, self.mnck_y)
        self.reply_window = max(0.05, min(0.5, 0.5 * self.cooldown))   # RTT bound for "is a reply"
        self.max_manifest = a.max_manifest
        self.expect = a.expect_sources or 0
        self.max_retries = a.max_retries
        self.last_drop_t = -1e9           # last datagram dropped for lack of a buffer
        self.lock = threading.Lock()      # inflight / alive
        self.alive = 0
        self.verify_q = queue.Queue()
        self.result_q = queue.Queue()
        self.forbid_q = queue.Queue()
        self.st = RxStats()
        self.stlock = threading.Lock()
        self.halt = threading.Event()
        self.fatal = None
        self.fatal_all = False
        self.dead_addrs = set()
        self.after_death_t = {}
        self.bad_by_addr = collections.Counter()
        self.good_addrs, self.forbid_addrs = set(), set()
        self.last_rx = time.monotonic()
        self.first_rx_t = None
        self.last_progress = None
        self.got_first = False
        self.last_prog = 0.0
        self.nsaved = 0
        self.samples = collections.deque()    # (t, unique_bytes, bytes_written)
        self.last_sample = 0.0
        self.ping_cont = None
        pi = a.ping_interval.strip().lower()
        if pi.startswith("continuous:"):
            self.ping_cont = parse_time(pi.split(":", 1)[1])
        elif pi != "adaptive":
            raise ValueError("--ping-interval: adaptive | continuous:DURATION")
        self.delete_grace = (None if a.delete_completed_sources is None
                             else parse_time(a.delete_completed_sources))

        self.sock = socket.socket(family, socket.SOCK_DGRAM)
        try:
            self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        except OSError:
            pass
        try:
            self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 8 << 20)
        except OSError:
            pass
        self.sock.bind((host, port))
        self.sock.settimeout(0.2)
        self.rcvbuf = self.sock.getsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF)
        if DEBUG:
            dlog("sock", f"receiver bound {fmt_addr(self.sock.getsockname())} "
                         f"({'wildcard: replies leave from whichever local address the routing table picks' if host in ('0.0.0.0', '::') else 'one address'}); "
                         f"SO_RCVBUF={self.rcvbuf:,}")
        for slot, m in prebound:
            self._register(slot, m)

    # -- tables ---------------------------------------------------------

    def _register(self, slot: Slot, m: dict) -> Source:
        """Build a Source, append its rows to Table 1, create its files."""
        src = Source(self.n_registered, slot, m, self.seg, self.a)
        canon = [_canon(p) for p in src.paths]
        for c in canon:
            owner = self.claimed.get(c)
            if owner is not None:
                raise ValueError(f"save-path collision: {c!r} is claimed by source "
                                 f"{owner!r} and source {slot.label!r}; give them "
                                 f"distinct roots")
        with self.t1_lock:
            t1 = self.t1
            for pid in range(src.piece_count):
                h = src.ph(pid)
                cur = t1.get(h)
                if cur is None:
                    t1[h] = (src, pid)
                    continue
                rows = [cur] if type(cur) is tuple else cur
                self.dups.add(h)
                if any(s is not src for s, _ in rows):
                    self.multi.add(h)
                if type(cur) is tuple:
                    t1[h] = [cur, (src, pid)]
                else:
                    cur.append((src, pid))
        src.precreate()
        for c in canon:
            self.claimed[c] = slot.label
        self.n_registered += 1
        slot.src = src
        self.by_idx[src.idx] = src
        self.sources.append(src)
        buf = max(s.cpp for s in self.sources) * self.seg
        self.max_alive = max(1, min(self.a.max_inflight or (1 << 30), self.a.recv_limit // buf))
        return src

    def _prune(self, h: bytes, s: Source, pid: int):
        """Spec D: a written piece leaves Table 1 (shared hashes keep the rows of
        sources that still need them)."""
        with self.t1_lock:
            cur = self.t1.get(h)
            if cur is None:
                return
            if type(cur) is tuple:
                if cur[0] is s and cur[1] == pid:
                    del self.t1[h]
                return
            new = [r for r in cur if not (r[0] is s and r[1] == pid)]
            if not new:
                del self.t1[h]
            elif len(new) == 1:
                self.t1[h] = new[0]
            else:
                self.t1[h] = new

    def _mark_received(self, h, s, pid, addr):
        """Table 3 (sparse: shared hashes only; rows exist once received)."""
        if h in self.multi:
            self.t3.setdefault(h, {}).setdefault((s.idx, pid), set()).add(addr)

    def _free_slot(self):
        for sl in self.slots:
            if sl.src is None and not sl.retired:
                return sl
        if getattr(self.a, "open_ended", False):      # no ceiling: one spare slot, made when needed
            sl = Slot(f"auto{len(self.slots) + 1}", self.a.save_path, auto=True)
            self.slots.append(sl)
            return sl
        return None

    def _name_auto_slot(self, slot: Slot, addr):
        """--max-sources: the slot takes the sender's IP as its label (characters a path cannot hold become _), made
        unique with -2, -3 ..; with several slots it saves under --save-path/LABEL."""
        base = re.sub(r"[^0-9A-Za-z._-]", "_", addr[0])
        used = {sl.label for sl in self.slots if sl is not slot}
        label, n = base, 1
        while label in used:
            n += 1
            label = f"{base}-{n}"
        slot.label = label
        slot.save_path = os.path.join(self.a.save_path, label) if len(self.slots) > 1 or getattr(self.a, "open_ended", False) else self.a.save_path

    def _nrows(self, h) -> int:
        cur = self.t1.get(h)
        return 1 if type(cur) is tuple else len(cur or ())

    # -- control out ----------------------------------------------------

    def _send(self, addr, op: int, payload: bytes = b""):
        """NACK and MNCK echo the address they are sent to (`to`, protocol rev 2),
        so a sender that cannot trust the reply's source address (--allow-reroute)
        can still tell the frame is meant for it."""
        if addr is None:
            return
        to = None
        if op in ADDRESSED_OPS:
            try:
                to = addr_to_wire(addr)
            except (OSError, ValueError):
                to = None
        try:
            self.sock.sendto(pack_ctrl(op, payload, to), addr)
        except OSError as e:
            if XTRACE:
                xlog("tx", f"{OP_NAMES.get(op, op)} -> {fmt_addr(addr)} FAILED {e!r}")
            return
        if XTRACE:
            xlog("tx", f"{OP_NAMES.get(op, op)} -> {fmt_addr(addr)} payload={len(payload)}B"
                       + (f" to={fmt_addr(addr)}" if to else ""))

    def _reack(self, s: Source, pid: int, now: float):
        """Duplicate delivery of a written piece: ACK, at most 1/s per piece."""
        if now - s.last_ack.get(pid, 0.0) > 1.0:
            if len(s.last_ack) > 50000:
                s.last_ack.clear()
            s.last_ack[pid] = now
            self.result_q.put(("ok", s, pid))

    # -- recv thread ----------------------------------------------------

    def _recv_loop(self):
        buf = bytearray(65535)
        mv = memoryview(buf)
        while not self.halt.is_set():
            try:
                n, addr = self.sock.recvfrom_into(buf)
            except socket.timeout:
                continue
            except OSError:
                if self.halt.is_set():
                    return
                continue            # e.g. Windows WSAECONNRESET after ICMP
            now = time.monotonic()
            if XTRACE:
                xlog("rx", f"{n}B from {fmt_addr(addr)} head={hx(buf[:n])}")
            if n >= CTRL_FIXED_SIZE and buf[:4] == CTRL_MAGIC:
                rc = parse_ctrl(mv[:n])
                if rc is not None:
                    self._on_ctrl(rc[0], rc[1], addr, now)
                    continue
            try:
                self._on_data(mv[:n], addr, now)
            except Exception as e:                      # never kill the recv thread
                self.out.err(f"recv error: {e!r}")

    def _on_ctrl(self, op, payload, addr, now):
        if XTRACE:
            xlog("ctrl", f"{OP_NAMES.get(op, op)} from {fmt_addr(addr)} payload={len(payload)}B")
        self.last_rx = now
        if not self.got_first:                  # e.g. DEATH before any data
            self.got_first = True
            self.first_rx_t = self.last_progress = now
        if op == OP_PING and len(payload) == 4:
            self._send(addr, OP_PONG, payload)
        elif op == OP_DEATH:
            self.dead_addrs.add(addr)
        for s in self.sources:
            if addr in s.peers:
                if op == OP_PONG:
                    s.last_act = now                     # PONG counts as activity
                if s.all_written:
                    s.redone = True

    def _note_bad(self, addr):
        c = self.bad_by_addr
        if len(c) > 4096 and addr not in c:
            c.clear()                                    # bound spoofed-source growth
        c[addr] += 1
        if (c[addr] >= 256 and addr not in self.good_addrs
                and addr not in self.forbid_addrs):
            self.forbid_addrs.add(addr)
            self.forbid_q.put(addr)

    def _touch(self, s: Source, addr, now):
        """First-contact binding (Table 2) + revival bookkeeping."""
        if addr not in s.peers:
            s.peers.add(addr)
            if s.slot.ip is None:
                s.slot.ip = addr
            self.peer_srcs.setdefault(addr, set()).add(s)
            self.out.event("peer_bound", source=s.slot.label,
                           peer=f"{addr[0]}:{addr[1]}")
            if DEBUG:
                dlog("peer", f"{fmt_addr(addr)} bound to source {s.slot.label!r} "
                             f"(first datagram that matched one of its pieces)")
        s.last_peer = addr
        s.last_act = now
        if s.dead:
            s.dead = False
            if DEBUG:
                dlog("live", f"{s.slot.label}: data from {fmt_addr(addr)} -> REVIVED")
            self.out.log(f"source {s.slot.label!r} revived")
            self.out.event("source_revived", source=s.slot.label)
        if s.terminal:
            s.terminal = False                           # a peer that did not send DEATH
        if s.all_written:
            s.redone = True

    def _on_data(self, mv, addr, now):
        st = self.st
        st.datagrams += 1
        if self.dead_addrs and addr in self.dead_addrs:
            st.after_death += 1                          # spec I: terminal, no revival
            if now - self.after_death_t.get(addr, 0.0) > 5.0:
                self.after_death_t[addr] = now
                self.out.err(f"warn: data from {addr[0]}:{addr[1]} after its DEATH "
                             f"frame; dropped")
            return
        if self.forbid_addrs and addr in self.forbid_addrs:
            return
        n = len(mv)
        if n < HDR_SIZE:
            st.bad_frame += 1
            return
        dlen = int.from_bytes(mv[36:40], "big")
        if dlen > self.seg or HDR_SIZE + dlen > n:
            st.bad_len += 1
            if XTRACE:
                xlog("data", f"drop: data_len {dlen} vs segment {self.seg} / datagram {n}B "
                             f"(--segment-size mismatch?)")
            self._note_bad(addr)
            return
        crc = zlib.crc32(mv[:40])
        crc = zlib.crc32(mv[44:44 + dlen], crc)
        if crc != int.from_bytes(mv[40:44], "big"):
            st.crc_fail += 1
            if XTRACE:
                xlog("data", f"drop: crc mismatch from {fmt_addr(addr)}")
            return
        self.last_rx = now
        if not self.got_first:
            self.got_first = True
            self.first_rx_t = self.last_progress = now
        h = bytes(mv[:32])
        cur = self.t1.get(h)
        bid = int.from_bytes(mv[32:36], "big")
        if XTRACE:
            xlog("data", f"hash {h[:4].hex()}.. block {bid} len {dlen}: "
                         f"T1 {'MISS' if cur is None else 'hit'}")
        if cur is None:
            self._miss(h, bid, mv, dlen, addr, now)
            return
        # Table 1: the block_id range selects the row; no division by cpp
        if type(cur) is tuple:
            s, pid = cur
            lo = pid * s.cpp
            if not (lo <= bid < lo + s.cpp):
                st.bad_index += 1
                self._note_bad(addr)
                return
            self._accept(s, pid, bid - lo, h, dlen, mv, addr, now)
            return
        match = [(s, pid) for s, pid in cur if pid * s.cpp <= bid < (pid + 1) * s.cpp]
        if not match:
            st.bad_index += 1
            self._note_bad(addr)
            return
        if len(match) > 1:          # same content in several sources: prefer the
            bound = self.peer_srcs.get(addr)        # sources this peer already feeds
            if bound:
                pref = [r for r in match if r[0] in bound]
                if pref:
                    match = pref
        for s, pid in match:
            self._accept(s, pid, bid - pid * s.cpp, h, dlen, mv, addr, now)

    def _accept(self, src, pid, ci, h, dlen, mv, addr, now):
        st = self.st
        if pid >= src.target:
            st.bad_index += 1
            return
        plen = src.piece_len(pid)
        nb = -(-plen // self.seg)
        if ci >= nb:
            st.bad_index += 1
            self._note_bad(addr)
            return
        if dlen != min(self.seg, plen - ci * self.seg):
            st.bad_len += 1
            self._note_bad(addr)
            return
        self.good_addrs.add(addr)
        self._touch(src, addr, now)
        if src.got_first and now - src.last_req_t > self.reply_window:
            # adaptive quiet threshold (RTO-style): learn the sender's OWN cadence.
            # An arrival right after one of our requests is a reply; the gap before
            # it was set by our request interval, and counting it would stretch the
            # threshold and delay the very requests that produce such replies.
            g = now - src.last_data_t
            src.gap_peak = max(g, src.gap_peak * 0.995)
        src.last_data_t = now
        src.got_first = True
        if src.tab4.has(pid):
            st.dup_blocks += 1
            if XTRACE:
                xlog("blk", f"{src.slot.label} piece {pid} chunk {ci}: duplicate (piece already written)")
            self._reack(src, pid, now)
            return
        got = self.t3.get(h)                             # Table 3, keyed by pid too
        if got and got.get((src.idx, pid)):
            st.dup_blocks += 1
            if XTRACE:
                xlog("blk", f"{src.slot.label} piece {pid} chunk {ci}: duplicate (T3)")
            return
        complete = None
        with self.lock:
            pb = src.inflight.get(pid)
            if pb is None:
                if self.alive >= self.max_alive:
                    st.dropped += 1
                    self.last_drop_t = now
                    if XTRACE:
                        xlog("blk", f"{src.slot.label} piece {pid} chunk {ci}: DROPPED, no free "
                                    f"buffer ({self.alive}/{self.max_alive})")
                    return
                pb = PieceBuf(src, pid, nb, self.seg, now, addr)
                src.inflight[pid] = pb
                self.alive += 1
            if ci in pb.arrivals:
                st.dup_blocks += 1
                pb.last_t = now
                if XTRACE:
                    xlog("blk", f"{src.slot.label} piece {pid} chunk {ci}: duplicate in buffer")
                return                                   # duplicate: learned nothing
            off = ci * self.seg
            pb.data[off:off + dlen] = mv[44:44 + dlen]
            pb.arrivals.add(ci)
            pb.last_t = now
            pb.addr = addr
            if len(pb.arrivals) == nb:
                del src.inflight[pid]
                complete = pb
        # Information gain (a never-seen piece or a new chunk): the only thing
        # that resets --exit-after nprogress, and it answers outstanding requests.
        self.last_progress = now
        src.last_info_t = now
        if src.outstanding or src.parked:
            o = src.outstanding.get(pid)
            if o is not None:
                o[1] = 1                                 # a reply: consecutive-miss count restarts
            elif pid in src.parked:
                src.parked.discard(pid)                  # it is moving again
                src.outstanding[pid] = [now, 1]
        st.accepted += 1
        b = pid * src.cpp + ci
        if b > src.max_seen:
            src.max_seen = b
        if XTRACE:
            xlog("blk", f"{src.slot.label} piece {pid} chunk {ci}: NEW "
                        f"({len(pb.arrivals)}/{pb.nb}){' -> complete, to verify' if complete is not None else ''}")
        if complete is not None:
            self.verify_q.put(complete)

    # -- Table 1 miss: pruned (written) pieces, manifest chunks, strangers -

    def _resolve_pruned(self, h, bid, addr, now) -> bool:
        """Spec D lookup order after a Table 1 miss: Table 3, then Table 4.
        A pruned row leaves only (hash, block_id) to go on, so the owner is
        found from the sources' own piece tables: pid = block_id // cpp and
        the hash must match. Without this, a sender that reconnects after its
        pieces were pruned would look like an unknown peer and trigger a
        spurious manifest fetch."""
        cands = []
        rows3 = self.t3.get(h)
        if rows3:
            for (sidx, pid) in list(rows3):
                s = self.by_idx.get(sidx)
                if s is not None and pid * s.cpp <= bid < (pid + 1) * s.cpp:
                    cands.append((s, pid))
        if not cands:
            bound = self.peer_srcs.get(addr) or ()
            for s in list(bound) + [x for x in self.sources if x not in bound]:
                pid = bid // s.cpp
                if pid < s.piece_count and s.ph(pid) == h and s.tab4.has(pid):
                    cands.append((s, pid))
                    if s in bound:
                        break
        if not cands:
            return False
        for s, pid in cands:
            self._touch(s, addr, now)
            self.st.dup_blocks += 1
            self._reack(s, pid, now)
        return True

    def _miss(self, h, bid, mv, dlen, addr, now):
        st = self.st
        f = self.fetch.get(addr)
        if h in MANIFEST_MAGICS:
            self._mf_chunk(addr, f, mv, dlen, now)
            return
        if f is not None and f.chunks is not None and not f.done \
                and bid == 0 and dlen in (0, 4):
            # terminator candidate. Before the manifest is known it is
            # indistinguishable from piece 0's first chunk; the hash check in
            # _try_assemble is what tells them apart.
            f.term_hash = h
            f.total_n = int.from_bytes(mv[44:48], "big") if dlen == 4 else None
            if DEBUG:
                dlog("fetch", f"terminator from {fmt_addr(addr)}: expects "
                              f"{f.total_n if f.total_n else 'unknown'} chunk(s), "
                              f"have {len(f.chunks)}")
            self._try_assemble(addr, f, now)
            return
        if self._resolve_pruned(h, bid, addr, now):
            return
        st.unknown_hash += 1
        if addr in self.peer_srcs or self._free_slot() is None:
            self._note_bad(addr)                        # bound peer: drop
            return
        # unbound peer, unknown hash -> manifest request (rate-limited)
        if f is None:
            if len(self.fetch) >= 64:
                return
            f = self.fetch[addr] = Fetch()
        if f.done:
            return
        if f.phase in ("hard", "forbidden", "rejected"):
            if f.phase == "hard" and now - f.need_t < 1.0:
                return                      # grace: data already in flight
            if now - f.last_forbid >= 1.0:
                f.last_forbid = now
                self._send(addr, OP_FORBIDDEN)
                if f.forbid_t is None:
                    f.forbid_t = now
                    f.phase = "forbidden" if f.phase == "hard" else f.phase
                elif now - f.forbid_t > 2.0:
                    self.fatal_all = True               # peer ignores FORBIDDEN
            return
        if now - f.last_req >= 1.0 and now - f.last_mf >= 2.0:
            if f.first_req < 0:
                f.first_req = now
            f.last_req = now
            if DEBUG:
                dlog("fetch", f"unknown hash from unbound peer {fmt_addr(addr)}: "
                              f"NACK 'manifest'")
            self._send(addr, OP_NACK, NACK_MANIFEST)

    # -- manifest fetch (receiver side) ---------------------------------

    def _mf_chunk(self, addr, f, mv, dlen, now):
        bid = int.from_bytes(mv[32:36], "big")
        if self._free_slot() is None or addr in self.peer_srcs:
            return
        if f is None:
            if len(self.fetch) >= 64:
                return
            f = self.fetch[addr] = Fetch()
        if f.done or f.phase == "rejected" or not (1 <= bid <= MAX_MANIFEST_CHUNKS):
            return
        if f.chunks is None:
            f.chunks = {}
            if DEBUG:
                dlog("fetch", f"first manifest chunk from {fmt_addr(addr)}")
        f.last_mf = now
        if XTRACE:
            xlog("fetch", f"manifest chunk {bid} ({dlen}B) {'dup' if bid in f.chunks else 'new'}")
        if bid not in f.chunks:
            if f.nbytes + dlen > self.max_manifest:
                self.out.err(f"manifest from {addr[0]}:{addr[1]} exceeds "
                             f"--max-manifest; refusing")
                f.phase = "rejected"
                f.chunks = None
                self._send(addr, OP_FORBIDDEN)
                return
            f.chunks[bid] = bytes(mv[44:44 + dlen])
            f.nbytes += dlen
            f.maxid = max(f.maxid, bid)
            self.last_progress = now                  # a new manifest chunk is new information
        if f.term_hash is not None:
            self._try_assemble(addr, f, now)

    def _missing_chunks(self, f):
        n = f.total_n if f.total_n else f.maxid
        return [i for i in range(1, n + 1) if i not in f.chunks]

    def _try_assemble(self, addr, f, now):
        if f.chunks is None or f.done:
            return
        if self._missing_chunks(f):
            return                                       # supervisor asks (MNCK)
        n = f.total_n if f.total_n else f.maxid
        raw = b"".join(f.chunks[i] for i in range(1, n + 1))
        if hashlib.blake2b(raw, digest_size=32).digest() != f.term_hash:
            self.out.log(f"manifest from {addr[0]}:{addr[1]}: hash mismatch; "
                         f"sending 'need manifest'")
            f.chunks, f.nbytes, f.maxid, f.term_hash, f.total_n = None, 0, 0, None, None
            f.phase = "hard"
            f.last_req = f.need_t = now
            self._send(addr, OP_NACK, NACK_NEED)
            return
        slot = self._free_slot()
        try:
            if slot is None:
                raise ValueError("no free --sourceid slot")
            if slot.auto:
                self._name_auto_slot(slot, addr)
            m = parse_manifest_bytes(raw)
            src = self._register(slot, m)
        except Exception as e:
            self.out.err(f"manifest from {addr[0]}:{addr[1]} rejected: {e}")
            f.phase, f.chunks = "rejected", None
            self._send(addr, OP_FORBIDDEN)
            return
        f.done, f.chunks = True, None
        self._touch(src, addr, now)
        slot.ip = addr
        src.last_data_t = now
        self.last_progress = now
        self.st.manifests_fetched += 1
        if self.a.save_manifest:
            p = self.a.save_manifest + (f".{self.nsaved}" if self.nsaved else "")
            self.nsaved += 1
            try:
                with open(p, "wb") as fh:
                    fh.write(raw)
            except OSError as e:
                self.out.err(f"could not save manifest: {e}")
        self.out.log(f"manifest fetched from {addr[0]}:{addr[1]} -> source "
                     f"{slot.label!r} ({src.piece_count} pieces)")
        self.out.event("manifest_fetched", source=slot.label,
                       peer=f"{addr[0]}:{addr[1]}", pieces=src.piece_count,
                       bytes=len(raw))

    def _fetch_tick(self, now):
        for addr, f in list(self.fetch.items()):
            if f.done or f.phase == "rejected":
                continue
            if (f.phase == "polite" and f.first_req > 0
                    and now - f.first_req > self.policy.start):
                f.phase = "hard"                         # escalate
                f.last_req = f.need_t = now
                self._send(addr, OP_NACK, NACK_NEED)
                continue
            if f.chunks:                                  # assembly in progress
                if now - f.last_mf >= 1.0 and now - f.last_creq >= 1.0:
                    f.last_creq = now
                    miss = self._missing_chunks(f)
                    if miss:
                        for i in range(0, min(len(miss), 256), MNCK_MAX_ENTRIES):
                            body = b"".join(MANIFEST_MAGIC + struct.pack(">I", c)
                                            for c in miss[i:i + MNCK_MAX_ENTRIES])
                            self._send(addr, OP_MNCK, body)
                    elif f.term_hash is None and now - f.last_mf >= 3.0:
                        self._send(addr, OP_NACK,
                                   NACK_NEED if f.phase == "hard" else NACK_MANIFEST)
            elif f.first_req > 0 and now - f.last_req >= 2.0 and now - f.last_mf >= 2.0:
                f.last_req = now                          # sender went quiet
                if DEBUG:
                    dlog("fetch", f"manifest not complete yet; asking {fmt_addr(addr)} again")
                self._send(addr, OP_NACK,
                           NACK_NEED if f.phase in ("hard", "forbidden") else NACK_MANIFEST)

    # -- verify workers (spec G) ---------------------------------------

    def _verify_loop(self):
        while True:
            pb = self.verify_q.get()
            if pb is None:
                return
            try:
                self._deliver(pb)
            except Exception as e:
                self.fatal = f"delivery failed for piece {pb.pid}: {e!r}"
                return

    def _targets(self, h, src, pid, plen):
        """Rows that still need this content. With --reuse-buffer every loaded
        (source, pid) sharing the hash; otherwise just the delivering one."""
        if self.a.reuse_buffer:
            cur = self.t1.get(h)
            rows = [] if cur is None else ([cur] if type(cur) is tuple else list(cur))
        else:
            rows = [(src, pid)]
        return [(s, p) for s, p in rows
                if p < s.target and not s.tab4.has(p) and s.piece_len(p) == plen]

    def _deliver(self, pb):
        """One delivery = one buffer: verify, write to every destination that
        needs it, mark, ACK the delivering peer, release the buffer. The
        buffer never outlives this pass."""
        src, pid = pb.src, pb.pid
        plen = src.piece_len(pid)
        view = memoryview(pb.data)[:plen]                # no copy; hashers take buffers
        ok = False
        try:
            ok = src.verifier.check(pid, view)
        except Exception as e:
            self.out.err(f"verify error piece {pid}: {e!r}")
        if not ok:
            with self.lock:
                self.alive -= 1
            with self.stlock:
                self.st.pieces_bad += 1
            if DEBUG:
                dlog("verify", f"{src.slot.label} piece {pid}: HASH MISMATCH (delivery from "
                               f"{fmt_addr(pb.addr)}); NACK")
            self.result_q.put(("bad", src, pid))
            return
        h = src.ph(pid)
        wrote = 0
        if XTRACE:
            tg = self._targets(h, src, pid, plen)
            xlog("verify", f"{src.slot.label} piece {pid}: hash OK; targets "
                           f"{[(t[0].slot.label, t[1]) for t in tg][:8]}")
        try:
            for s2, p2 in self._targets(h, src, pid, plen):
                s2.write_at(p2 * s2.piece_size, view)
                if not s2.tab4.add(p2):
                    continue                              # another worker won the race
                wrote += 1
                if XTRACE:
                    xlog("disk", f"{s2.slot.label} piece {p2}: written ({plen}B at stream offset "
                                 f"{p2 * s2.piece_size})")
                s2.clear_state(p2)
                self._prune(h, s2, p2)
                self._mark_received(h, s2, p2, pb.addr)
                if s2.all_written and s2.done_at is None:
                    s2.done_at = time.monotonic()
                with self.lock:
                    # a stray buffer for this piece (fan-out target, or a late
                    # duplicate that arrived after completion) can never finish
                    other = s2.inflight.pop(p2, None)
                    if other is not None:
                        self.alive -= 1
                if (s2, p2) != (src, pid):
                    with self.stlock:
                        self.st.fanout_writes += 1
        finally:
            with self.lock:
                self.alive -= 1                           # release the buffer
        # unique-delivered bytes: the first successful write of a piece hash, for
        # any source. Only hashes with several rows need the membership check.
        first = wrote > 0
        if first and h in self.dups:
            with self.lock:
                first = h not in self.dup_written
                self.dup_written.add(h)
        with self.stlock:
            self.st.pieces_ok += 1
            self.st.bytes_written += wrote * plen
            if first:
                self.st.unique_bytes += plen
        self.last_progress = time.monotonic()
        self.result_q.put(("ok", src, pid))               # ACK on delivery, not on write

    # -- supervisor -----------------------------------------------------

    def _drain_results(self):
        try:
            item = self.result_q.get(timeout=0.05)
        except queue.Empty:
            return
        while True:
            kind, src, pid = item
            if kind == "ok":
                self.st.acks += 1
                self._send(src.last_peer, OP_ACK, src.ph(pid))
            else:
                src.bad_verify[pid] += 1
                if src.bad_verify[pid] > self.max_retries:
                    # same bytes keep failing the hash: waiting will not fix it
                    src.outstanding.pop(pid, None)
                    src.parked.discard(pid)
                    src.failed.add(pid)
                    self.out.err(f"warn: piece {pid} of {src.slot.label!r} failed "
                                 f"verification {src.bad_verify[pid]} times; giving up "
                                 f"(source changed after the manifest was built?)")
                else:
                    self.st.nacks += 1
                    self._send(src.last_peer, OP_NACK, src.ph(pid))
            try:
                item = self.result_q.get_nowait()
            except queue.Empty:
                return

    def _release_buffers(self, s: Source):
        with self.lock:
            n = len(s.inflight)
            s.inflight.clear()
            self.alive -= n

    def _flush_mnck(self, src, now: float, mult: int, force: bool = False):
        p = src.pending
        if not p:
            return
        x = (min(512, max(32, src.cpp // 64)) if str(self.a.mnck_blocks) == "auto"
             else int(self.a.mnck_blocks))
        if not (force or len(p) >= x or now - src.last_mnck >= self.mnck_y * mult):
            return
        for i in range(0, len(p), MNCK_MAX_ENTRIES):
            body = b"".join(src.ph(b // src.cpp) + struct.pack(">I", b)
                            for b in p[i:i + MNCK_MAX_ENTRIES])
            self._send(src.last_peer, OP_MNCK, body)
            self.st.mncks += 1
        self.st.mnck_blocks += len(p)
        src.pending = []
        src.last_mnck = now
        src.last_req_t = now

    def _send_request(self, src, pid):
        """What to ask for: the missing blocks of a partial piece, or a whole
        piece (NACK by hash when the hash is unambiguous, else block ids)."""
        pb = src.inflight.get(pid)
        if pb is not None and pb.arrivals:
            base = pid * src.cpp
            src.pending.extend(base + i for i in range(pb.nb) if i not in pb.arrivals)
            return
        self.st.hole_reqs += 1
        h = src.ph(pid)
        if self._nrows(h) == 1:
            self._send(src.last_peer, OP_NACK, h)
            self.st.nacks += 1
        else:                                  # shared hash: NACK(hash) is ambiguous
            nb = -(-src.piece_len(pid) // self.seg)
            src.pending.extend(pid * src.cpp + i for i in range(nb))

    def _quiet_after(self, src) -> float:
        """How long a source must be silent before we believe it has nothing
        more to send. Never below --stall; stretched to 2.5x the largest gap the
        sender's own cadence has shown (replies to our requests are excluded), so
        a paced/bursty sender is not mistaken for a finished one."""
        return max(self.stall, 2.5 * src.gap_peak)

    def _request(self, src, pid, now: float, cooldown: float, qt: float,
                 room_ok: bool = True) -> bool:
        """One step of the retry machine: untouched -> active -> parked. True if
        a request went out. A request only counts (attempts++) if it could have
        been answered:
          - a piece that already holds a buffer can always be answered;
          - a buffer-less piece is not re-requested while the source is still
            delivering other traffic (our request is queued behind it), nor
            while this receiver is itself dropping for lack of buffers;
          - first requests are admitted only while free buffers exist."""
        if src.tab4.has(pid) or pid in src.failed or pid in src.parked:
            return False
        o = src.outstanding.get(pid)
        buffered = pid in src.inflight
        if o is None:
            if not buffered and not room_ok:
                if XTRACE:
                    xlog("retry", f"{src.slot.label} piece {pid}: first request deferred, no free buffer")
                return False
            src.outstanding[pid] = [now, 1]                  # untouched -> active
            if XTRACE:
                xlog("retry", f"{src.slot.label} piece {pid}: untouched -> active, request 1/{self.max_retries}"
                              f" ({'partial' if buffered else 'whole piece'})")
        else:
            if now - o[0] < cooldown:
                return False
            if not buffered and (now - src.last_info_t < qt or now - self.last_drop_t < qt):
                if XTRACE:
                    xlog("retry", f"{src.slot.label} piece {pid}: re-request held back, source delivered "
                                  f"{now - src.last_info_t:.1f}s ago (quiet threshold {qt:.1f}s)")
                return False
            if o[1] >= self.max_retries:                     # active -> parked
                src.outstanding.pop(pid, None)
                src.parked.add(pid)
                self.st.parked += 1
                if DEBUG:
                    dlog("retry", f"{src.slot.label} piece {pid}: active -> PARKED after "
                                  f"{o[1]} unanswered requests")
                return False
            o[0] = now
            o[1] += 1
            if XTRACE:
                xlog("retry", f"{src.slot.label} piece {pid}: request {o[1]}/{self.max_retries}")
        self._send_request(src, pid)
        src.last_req_t = now
        return True

    def _last_mile(self, src, now: float) -> bool:
        """Once nothing is untouched or active, give every parked piece one
        final request; whatever is still missing after --stall of silence
        has failed. True while the last-mile pass is in progress."""
        if src.lastmile_t is None:
            if src.parked and src.tab4.n + len(src.parked) + len(src.failed) >= src.target:
                src.lastmile_t = now
                parked = sorted(src.parked)
                src.parked.clear()
                for pid in parked:                           # parked -> active, last attempt
                    src.outstanding[pid] = [now, self.max_retries]
                    self._send_request(src, pid)
                self.out.log(f"source {src.slot.label!r}: last-mile request for "
                             f"{len(parked)} parked piece(s)")
                if DEBUG:
                    dlog("retry", f"{src.slot.label}: nothing untouched/active left; last-mile "
                                  f"request for pieces {parked[:12]}{'...' if len(parked) > 12 else ''}")
                self.out.event("last_mile", source=src.slot.label, pieces=len(parked))
                return True
            return False
        if now - max(src.lastmile_t, src.last_info_t) >= self._quiet_after(src):
            gone = set(src.outstanding) | src.parked
            src.outstanding.clear()
            src.parked.clear()
            src.failed.update(p for p in gone if not src.tab4.has(p))
            self.out.event("source_failed", source=src.slot.label, failed=len(src.failed))
            if DEBUG:
                dlog("retry", f"{src.slot.label}: last-mile expired, FAILED pieces "
                              f"{sorted(src.failed)[:12]}")
        return True

    def _recovery(self, src, now: float):
        """Spec 9.5 + per-piece retry states. A dead source is asked at 1/5 the
        rate (spec I). Detection (what counts as 'missing') only decides when a
        piece first enters the machine; it never fires for a piece the sender
        is plausibly still sending (behind the frontier by --reorder-window, a
        partial piece idle for --stall, or a stream quiet for --stall)."""
        mult = 5 if src.dead else 1
        cooldown = self.cooldown * mult
        if src.last_peer is None:
            return                            # nobody to ask yet
        if self._last_mile(src, now):
            self._flush_mnck(src, now, mult, force=True)
            return
        sent = 0
        qt = self._quiet_after(src)
        with self.lock:
            items = list(src.inflight.values())
        for pb in items:                      # partial piece idle for the quiet threshold
            if src.tab4.has(pb.pid):          # written meanwhile: release the stray buffer
                with self.lock:
                    if src.inflight.get(pb.pid) is pb:
                        del src.inflight[pb.pid]
                        self.alive -= 1
                continue
            if now - pb.last_t >= qt and self._request(src, pb.pid, now, cooldown, qt):
                sent += 1
        self._flush_mnck(src, now, mult)
        # zero-arrival pieces never hold an inflight slot: holes behind the
        # frontier, or (stream quiet: tail loss) every unfinished piece
        stalled = now - src.last_data_t > qt
        hi_pid = src.max_seen // src.cpp
        lag = max(2, self.a.reorder_window // src.cpp)
        end = src.target if stalled else min(src.target, hi_pid - lag)
        while src.low < src.target and src.tab4.has(src.low):
            src.low += 1
        if end > src.low:
            # bounded, rotating scan: a million missing pieces must not be
            # re-inspected on every tick
            p = src.scan_pos if src.low <= src.scan_pos < end else src.low
            wrapped = False
            # flow control: first requests only for as many pieces as free
            # buffers can absorb, so replies are not simply dropped on arrival
            room = (self.max_alive - self.alive
                    - sum(1 for x in src.outstanding if x not in src.inflight))
            for _ in range(4096):
                q = src.tab4.next_unwritten(p, end)
                if q < 0:
                    if wrapped or p == src.low:
                        break
                    p, wrapped = src.low, True
                    continue
                if q not in src.inflight:
                    first = q not in src.outstanding
                    if self._request(src, q, now, cooldown, qt, room > 0):
                        sent += 1
                        room -= 1 if first else 0
                        if sent >= 256 or len(src.pending) > 8192:
                            p = q + 1
                            break
                p = q + 1
            src.scan_pos = p
        if src.pending and stalled:
            self._flush_mnck(src, now, mult, force=True)

    def _liveness(self, s: Source, now: float):
        """Spec I. PING when quiet for T/3 (3 missed pings = T = dead)."""
        T = self.a.source_timeout
        if T <= 0 or not s.peers:
            return
        quiet = now - s.last_act
        due = (now - s.last_ping >= self.ping_cont if self.ping_cont is not None
               else quiet > T / 3 and now - s.last_ping > T / 3)
        if due and s.last_peer is not None:
            s.ping_seq = (s.ping_seq + 1) & 0xFFFFFFFF
            s.last_ping = now
            self.st.pings += 1
            if XTRACE:
                xlog("live", f"{s.slot.label}: quiet {quiet:.1f}s, PING #{s.ping_seq}")
            self._send(s.last_peer, OP_PING, struct.pack(">I", s.ping_seq))
        if quiet > T and not s.dead:
            s.dead = True
            self._release_buffers(s)
            if DEBUG:
                dlog("live", f"{s.slot.label}: silent {quiet:.1f}s > {T:g}s -> DEAD, buffers released")
            self.out.log(f"source {s.slot.label!r} silent for {T:g} s: marked dead "
                         f"(revives on data)")
            self.out.event("source_dead", source=s.slot.label, quiet_s=round(quiet, 1))

    def _tick_source(self, s: Source, now: float):
        if s.complete:
            if s.all_written:
                if s.done_at is None:
                    s.done_at = now
                if not s.notified:                          # start the DONE burst
                    s.notified = True
                    s.done_left, s.next_done = 3, now
                    s.close_files()                         # release the files first, so they can be moved
                    self.out.line(f"done\t{s.slot.label}\t{s.save_root}")
                    self.out.event("source_done", source=s.slot.label, pieces=s.tab4.n, save_root=s.save_root)
                if s.done_left and now >= s.next_done:      # spec 9.6, non-blocking
                    for pr in list(s.peers):
                        self._send(pr, OP_DONE)
                    s.done_left -= 1
                    s.next_done = now + 0.2
                elif s.redone and now - s.last_redone > 0.25:
                    s.redone, s.last_redone = False, now
                    for pr in list(s.peers):
                        self._send(pr, OP_DONE)
            else:
                # Done trying with pieces failed: tell the sender (ufixable issue)
                # instead of leaving it to wait out its own silence timer.
                if not s.notified:
                    s.notified = True
                    s.fatal_left, s.fail_next = 3, now
                    s.close_files()
                    self.out.err(f"error: source {s.slot.label!r}: {len(s.failed)} "
                                 f"piece(s) never arrived after {self.max_retries} "
                                 f"requests each")
                    self.out.line(f"failed\t{s.slot.label}\t{len(s.failed)}")
                    self.out.event("source_gave_up", source=s.slot.label,
                                   failed=len(s.failed), written=s.tab4.n, save_root=s.save_root)
                if s.fatal_left and now >= s.fail_next:
                    for pr in list(s.peers):
                        self._send(pr, OP_NACK, NACK_FATAL)
                    s.fatal_left -= 1
                    s.fail_next = now + 0.2
            return
        if s.terminal:
            return
        if s.peers and s.peers <= self.dead_addrs:           # every peer sent DEATH
            s.terminal = True
            self._release_buffers(s)
            self.out.log(f"source {s.slot.label!r}: peers sent DEATH (terminal)")
            self.out.event("source_terminal", source=s.slot.label)
            return
        self._liveness(s, now)
        self._recovery(s, now)

    def _retire(self, now: float):
        """--delete-completed-sources: free a source after it is 100% done."""
        if self.delete_grace is None:
            return
        for s in list(self.sources):
            if (s.all_written and s.done_at is not None and s.done_left == 0
                    and now - s.done_at > self.delete_grace):
                self.sources.remove(s)
                s.close_files()
                self.retired.append((s.slot.label, s.tab4.n, s.target))
                self.by_idx.pop(s.idx, None)
                for h in [h for h, d in self.t3.items()
                          if any(k[0] == s.idx for k in d)]:
                    d = self.t3[h]
                    for k in [k for k in d if k[0] == s.idx]:
                        del d[k]
                    if not d:
                        del self.t3[h]
                for ps in self.peer_srcs.values():
                    ps.discard(s)
                s.slot.retired = True
                s.slot.src = None
                self.out.log(f"source {s.slot.label!r} retired (memory released)")
                self.out.event("source_retired", source=s.slot.label)

    def _sources_done(self, srcs: list) -> int:
        return sum(1 for s in srcs if s.complete) + len(self.retired)

    def _check_exit(self, now: float, t0: float, srcs: list):
        pol = self.policy
        all_complete = bool(srcs or self.retired) and all(s.complete for s in srcs)
        fin = all_complete and self._sources_done(srcs) >= self.expect       # --expect-sources: wait for N, not just those seen
        completed = fin and all(s.notified and s.done_left == 0 and s.fatal_left == 0
                                for s in srcs)
        if completed:
            if any(not s.all_written for s in srcs):
                return f"pieces failed after {self.max_retries} requests each"
            if self.a.auto_exit:
                return "done"
        if srcs and not all_complete and all(s.complete or s.terminal for s in srcs):
            return "sender gave up (DEATH)"
        if pol.total and now - t0 > pol.total:
            return f"total {pol.total:g} s elapsed"
        if not self.got_first:
            if now - t0 > pol.start:
                return f"nothing received within --start-timeout {pol.start:g} s"
            return None
        # idle:0 turns idle off while receiving, but a finished receiver must still be able to end:
        # after completion fall back to a short linger (it only waits for a lost DONE to be re-asked).
        idle = pol.idle or (DONE_LINGER if completed else 0.0)
        if idle and now - self.last_rx > idle:
            return f"idle {idle:g} s"
        if fin:
            return None
        if pol.nprogress and now - self.last_progress > pol.nprogress:
            return f"nothing new learned for {pol.nprogress:g} s (nprogress)"
        for label, spec, col in (("wire speed (unique delivered)", pol.speed, 1),
                                 ("disk write speed", pol.speed_write, 2)):
            if not spec or now - self.first_rx_t < spec[1]:
                continue
            rate, win = spec
            base = next((x for x in self.samples if x[0] >= now - win), None)
            if base is None or now - base[0] < win * 0.9:
                continue
            cur = (self.st.unique_bytes, self.st.bytes_written)[col - 1]
            got = (cur - base[col]) / (now - base[0])
            if got < rate:
                return f"{label} {got:,.0f} B/s below {rate:,} B/s over {win:g} s"
        return None

    def _sample(self, now: float):
        pol = self.policy
        if now - self.last_sample < 1.0 or not (pol.speed or pol.speed_write):
            return
        self.last_sample = now
        self.samples.append((now, self.st.unique_bytes, self.st.bytes_written))
        keep = max((x[1] for x in (pol.speed, pol.speed_write) if x), default=0) + 2
        while len(self.samples) > 2 and self.samples[0][0] < now - keep:
            self.samples.popleft()

    def _tick(self, now: float):
        if now - self.last_prog < 1.0:
            return
        self.last_prog = now
        if DEBUG and (XTRACE or int(now) % 5 == 0):
            pol = self.policy
            for s_ in list(self.sources):
                (xlog if XTRACE else dlog)(
                    "state", f"{s_.slot.label}: written {s_.tab4.n}/{s_.target} active {len(s_.outstanding)} "
                             f"parked {len(s_.parked)} failed {len(s_.failed)} partial {len(s_.inflight)} "
                             f"| idle {now - self.last_rx:.1f}/{pol.idle:g}s "
                             f"nprogress {now - (self.last_progress or now):.1f}/{pol.nprogress:g}s "
                             f"| buffers {self.alive}/{self.max_alive} dgrams {self.st.datagrams}")
        srcs = list(self.sources)
        done = sum(s.tab4.n for s in srcs) + sum(r[1] for r in self.retired)
        tgt = sum(s.target for s in srcs) + sum(r[2] for r in self.retired)
        st = self.st
        flags = "".join(f" {s.slot.label}:{'DEAD' if s.dead else 'TERM'}"
                        for s in srcs if s.dead or s.terminal)
        npark = sum(len(s.parked) for s in srcs)
        nfail = sum(len(s.failed) for s in srcs)
        if npark or nfail:
            flags += f" parked {npark} failed {nfail}"
        self.out.tick(f"[{100.0 * done / tgt if tgt else 0:5.1f}%] pieces {done:,}/{tgt:,}  "
                      f"sources {self.n_registered}/{len(self.slots)}{flags}  "
                      f"datagrams {st.datagrams:,}  crc_fail {st.crc_fail}  "
                      f"dropped {st.dropped}  inflight {self.alive}")
        self.out.event("progress", pieces_done=done, target=tgt, sources=len(srcs),
                       datagrams=st.datagrams, crc_fail=st.crc_fail, dropped=st.dropped)

    def run(self) -> int:
        a, out = self.a, self.out
        sn = self.sock.getsockname()
        if out.mode != "events":
            print(f"listening {sn[0]}:{sn[1]}", flush=True)
        out.kv("start", {
            "mode": "receiver", "listening": f"{sn[0]}:{sn[1]}", "rcvbuf": self.rcvbuf,
            "slots": [sl.label for sl in self.slots],
            "prebound": [s.slot.label for s in self.sources],
            "segment_size": self.seg, "verify_workers": a.verify_workers,
            "reuse_buffer": a.reuse_buffer, "exit_after": self.policy.describe(),
            "source_timeout": a.source_timeout, "ping": a.ping_interval,
            "expect_sources": self.expect, "open_files": a.open_files,
        })
        if self.rcvbuf < (4 << 20):
            out.log(f"note: SO_RCVBUF is only {self.rcvbuf:,} B (kernel clamp "
                    f"net.core.rmem_max); expect drops at high send rates")
        recv_t = threading.Thread(target=self._recv_loop, name="recv", daemon=True)
        vts = [threading.Thread(target=self._verify_loop, name=f"verify{i}", daemon=True)
               for i in range(a.verify_workers)]
        recv_t.start()
        for t in vts:
            t.start()
        t0 = time.monotonic()
        reason = "?"
        try:
            while True:
                self._drain_results()
                now = time.monotonic()
                if STOP.is_set():
                    reason = "signal"
                    break
                if self.fatal or self.fatal_all:
                    peers = set(self.fetch) | {p for s in self.sources for p in s.peers}
                    for _ in range(3):
                        for pr in peers:
                            self._send(pr, OP_NACK, NACK_FATAL)
                    reason = self.fatal or "peer ignored FORBIDDEN (ufixable issue)"
                    self.fatal = self.fatal or reason
                    break
                while not self.forbid_q.empty():
                    addr = self.forbid_q.get_nowait()
                    for _ in range(3):
                        self._send(addr, OP_FORBIDDEN)
                srcs = list(self.sources)
                if self.forbid_addrs and not any(s.got_first for s in srcs):
                    reason = ("data does not match any loaded manifest "
                              "(wrong manifest or --segment-size?)")
                    break
                self._fetch_tick(now)
                for s in srcs:
                    self._tick_source(s, now)
                self._retire(now)
                self._sample(now)
                why = self._check_exit(now, t0, list(self.sources))
                if why:
                    reason = why
                    if DEBUG:
                        dlog("exit", f"receiver stopping: {why}")
                    break
                self._tick(now)
        finally:
            self.halt.set()
            deadline = time.monotonic() + 3.0
            while self.verify_q.qsize() and time.monotonic() < deadline:
                time.sleep(0.05)
            for _ in vts:
                self.verify_q.put(None)
            for t in vts:
                t.join(2.0)
            recv_t.join(1.0)
            self.sock.close()
            _FILES.close_all()
        el = time.monotonic() - t0
        srcs = list(self.sources)
        s_ = self.st.as_dict()
        s_["elapsed_s"] = round(el, 3)
        s_["MBps"] = round(s_["bytes_written"] / el / 1e6, 1) if el > 0 else 0
        if srcs and not any(s.paths for s in srcs):   # @discard: MBps is the receive rate, nothing went to disk
            s_["bytes_written"] = 0
        s_["sources"] = {s.slot.label: f"{s.tab4.n}/{s.target}"
                         + (f" failed {len(s.failed)}" if s.failed else "") for s in srcs}
        s_["failed"] = sum(len(s.failed) for s in srcs)
        s_["piece_states"] = {s.slot.label: {
            "written": s.tab4.n, "active": len(s.outstanding), "parked": len(s.parked),
            "failed": len(s.failed), "partial": len(s.inflight),
            "quiet_after_s": round(self._quiet_after(s), 2), "gap_peak_s": round(s.gap_peak, 2),
            "stale_active": sum(1 for x in s.outstanding if s.tab4.has(x)),
            "alive": self.alive, "max_alive": self.max_alive,
            "unwritten": [
                (x, s.outstanding.get(x),
                 (len(s.inflight[x].arrivals), s.inflight[x].nb) if x in s.inflight else None)
                for x in range(s.target) if not s.tab4.has(x)][:6],
            "last_req_ago_s": round(time.monotonic() - s.last_req_t, 1),
            "last_info_ago_s": round(time.monotonic() - s.last_info_t, 1),
            "mncks": self.st.mncks, "pending_blocks": len(s.pending),
            "untouched": max(0, s.target - s.tab4.n - len(s.outstanding)
                             - len(s.parked) - len(s.failed))} for s in srcs}
        s_["sources"].update({lab: f"{d}/{t}" for lab, d, t in self.retired})
        s_["pieces_done"] = sum(s.tab4.n for s in srcs) + sum(r[1] for r in self.retired)
        s_["t1_rows"] = len(self.t1)
        s_["t3_hashes"] = len(self.t3)
        s_["exit_reason"] = str(reason)
        out.log("")
        out.kv("summary", s_)
        tgt = sum(s.target for s in srcs) + sum(r[2] for r in self.retired)
        got_n = self._sources_done(srcs)
        ok = (self.n_registered > 0 and s_["pieces_done"] >= tgt and not self.fatal
              and all(s.all_written for s in srcs))
        if got_n < self.expect:                       # a shortfall is reported, it does not fail the run
            msg = f"only {got_n} of {self.expect} expected sources finished ({s_['exit_reason']})"
            out.err(f"warning: {msg}")
            out.event("warning", msg=msg)
        if not ok:
            msg = f"incomplete: {s_['pieces_done']}/{tgt} pieces ({s_['exit_reason']})"
            out.err(f"error: {msg}")
            out.event("error", msg=msg)
        return 0 if ok else 1


# ── help ───────────────────────────────────────────────────────────

_ANSI = {"b": "1", "dim": "2", "red": "31", "green": "32", "yellow": "33",
         "blue": "34", "mag": "35", "cyan": "36", "gray": "90"}
_WARN_ON, _WARN_OFF, _DIM_ON, _DIM_OFF = "\ue000", "\ue001", "\ue002", "\ue003"
_EM_ON, _EM_OFF = "\ue004", "\ue005"
_MARKUP = {_WARN_ON: "1;33", _DIM_ON: "2", _EM_ON: "36"}


class Style:
    def __init__(self, on: bool):
        self.on = on

    def __call__(self, text: str, *names: str) -> str:
        if not self.on or not names:
            return text
        return f"\x1b[{';'.join(_ANSI[n] for n in names)}m{text}\x1b[0m"


def want_color(argv) -> bool:
    mode = "auto"
    for i, a in enumerate(argv):
        if a.startswith("--color="):
            mode = a.split("=", 1)[1]
        elif a == "--color" and i + 1 < len(argv):
            mode = argv[i + 1]
    if mode == "always":
        return True
    if mode == "never" or os.environ.get("NO_COLOR"):
        return False
    return bool(os.environ.get("FORCE_COLOR")) or sys.stdout.isatty()


def _paint(lines, st: Style):
    """Resolve zero-width markup sentinels per line; a style that spans a line
    break is closed at the end of one line and reopened on the next."""
    out, active = [], None
    for ln in lines:
        buf = []
        if active and st.on:
            buf.append(f"\x1b[{_MARKUP[active]}m")
        for ch in ln:
            if ch in (_WARN_ON, _DIM_ON, _EM_ON):
                active = ch
                if st.on:
                    buf.append(f"\x1b[{_MARKUP[ch]}m")
            elif ch in (_WARN_OFF, _DIM_OFF, _EM_OFF):
                active = None
                if st.on:
                    buf.append("\x1b[0m")
            else:
                buf.append(ch)
        if active and st.on:
            buf.append("\x1b[0m")
        out.append("".join(buf))
    return out


def _markup(text: str) -> str:
    """[!text] = warning / must-know, [=text] = a literal token (mode, value)."""
    text = re.sub(r"\[!(.*?)\]", lambda m: _WARN_ON + m.group(1) + _WARN_OFF, text)
    return re.sub(r"\[=(.*?)\]", lambda m: _EM_ON + m.group(1) + _EM_OFF, text)


def _opt_label(act):
    flags = ", ".join(act.option_strings)
    if isinstance(act, argparse.BooleanOptionalAction):
        base = act.option_strings[0]
        flags = base.replace("--", "--[no-]", 1)
    mv = ""
    if act.nargs == 0 or isinstance(act, argparse.BooleanOptionalAction):
        pass
    elif isinstance(act.metavar, tuple):
        mv = " ".join(act.metavar)
    else:
        mv = act.metavar or act.dest.upper()
        if act.nargs in ("+", "*"):
            mv += "..."
        if act.nargs == "?":
            mv = f"[{mv}]"
    return flags, mv


def fmt_size(n: int) -> str:
    for unit, mul in (("TiB", 1 << 40), ("GiB", 1 << 30), ("MiB", 1 << 20), ("KiB", 1 << 10)):
        if n >= mul and n % mul == 0:
            return f"{n // mul}{unit}"
    return f"{n}B" if n >= 1000 else str(n)


def fmt_time(t: float) -> str:
    if t and t < 1:
        return f"{t * 1000:g}ms"
    if t >= 3600 and t % 3600 == 0:
        return f"{t / 3600:g}h"
    if t >= 120 and t % 60 == 0:
        return f"{t / 60:g}m"
    return f"{t:g}s"


def _default_text(act):
    d = act.default
    if d in (None, False, argparse.SUPPRESS, [], ()) or act.nargs == 0 and d is False:
        return ""
    if isinstance(act, argparse.BooleanOptionalAction):
        return "on" if d else "off"
    if act.type is time_arg:
        return fmt_time(d)
    if act.type is size_arg and isinstance(d, int) and d >= 4096:
        return fmt_size(d)
    if isinstance(d, bytes):
        d = d.decode(errors="replace")
    return str(d)


EXAMPLES = [
    ("receiver first: no manifest needed, it is fetched from the sender",
     "udp.py --send=false --save-path ./inbox --listen 9000"),
    ("sender: builds the manifest itself and serves it on request",
     "udp.py --source ~/photos --root ~ --dest 10.0.0.5:9000"),
    ("sender with a prebuilt manifest, paced to 50 MB/s",
     "udp.py --manifest photos.mpk --root ~ --dest 10.0.0.5:9000 --rate 50MB"),
    ("two named sources: one prebound, one filled by fetch",
     "udp.py --send=false --listen 9000 --save-path ./laptop "
     "--sourceid phone --manisource phone.mpk ./phone --sourceid laptop"),
    ("hypervisor style: JSON events, bounded run, bail out when too slow",
     "udp.py --send=false --listen 9000 --save-path ./in --emit events "
     "--exit-after idle:10s --exit-after total:1h --exit-after speed:100KB@30s"),
    ("peer is also on Tailscale and answers from another address",
     "udp.py --manifest photos.mpk --root ~ --dest 192.168.1.20:9000 --allow-reroute"),
    ("see why something is not happening (everything to a file)",
     "udp.py --manifest photos.mpk --root ~ --dest 192.168.1.20:9000 -x 2> trace.log"),
    ("tune liveness: ping every 2 s, declare a source dead after 10 s",
     "udp.py --send=false --listen 9000 --save-path ./in "
     "--source-timeout 10s --ping-interval continuous:2s"),
]

TOPIC_NOTES = {
    "all": "everything",
    "sender": "flags for the sending side",
    "receiver": "sources, buffers, loss recovery",
    "exit": "when a run ends (--exit-after, timeouts)",
    "liveness": "dead / terminal sources, PING",
    "manifest": "building and fetching manifests",
    "engine": "Rust engine, --bin get|compile",
    "debug": "--debug / -x tracing",
    "examples": "copy-paste command lines",
}


def render_help(parser, topic: str, st: Style) -> str:
    width = max(60, min(shutil.get_terminal_size((100, 24)).columns, 110))
    meta = parser._meta
    L = []
    L.append(st("udp.py", "b", "cyan") + "  UDP transfer (one-shot sender / receiver)")
    L.append("")
    L.append(st("usage", "b") + "  " + st("sender", "green", "b") + "    udp.py "
             + st("--manifest", "cyan") + " M | " + st("--source", "cyan") + " DIR.. "
             + st("--root", "cyan") + " DIR " + st("--dest", "cyan") + " HOST:PORT")
    L.append("       " + st("receiver", "blue", "b") + "  udp.py " + st("--send=false", "cyan")
             + " " + st("--listen", "cyan") + " PORT " + st("--save-path", "cyan")
             + " DIR [" + st("--sourceid", "cyan") + " L ..]")
    L.append("")
    L.append(st("legend", "b") + "  " + st("[SENDER]", "green", "b") + " "
             + st("[RECEIVER]", "blue", "b") + " " + st("[BOTH]", "yellow", "b") + " "
             + st("[EXIT]", "red", "b") + " " + st("[LIVE]", "mag", "b") + " "
             + st("[DEBUG]", "mag", "b") + " " + st("[OUT]", "cyan", "b") + "    "
             + st("flag", "cyan", "b") + " " + st("VALUE", "yellow") + " "
             + st("(default)", "gray") + " " + st("must-know", "yellow", "b"))
    L.append(st("sizes", "b") + "  K/M/G/T binary (1K=1024); with B it is decimal (1KB=1000).  "
             + st("durations", "b") + "  100 | 100ms | 30s | 5m | 1h")
    L.append("")

    if topic == "examples":
        shown = []
    else:
        shown = [g for g in parser._action_groups
                 if g.title in meta and (topic == "all" or topic in meta[g.title]["topics"])]
    for g in shown:
        mt = meta[g.title]
        acts = [a for a in g._group_actions if a.help is not argparse.SUPPRESS]
        if not acts:
            continue
        L.append(st(f"[{mt['tag']}]", mt["color"], "b") + " " + st(g.title, "b")
                 + (st("  " + g.description, "gray") if g.description else ""))
        labels = [_opt_label(a) for a in acts]
        col = min(36, max(len(f) + (len(m) + 1 if m else 0) for f, m in labels)) + 2
        for act, (flags, mv) in zip(acts, labels):
            plain = flags + (" " + mv if mv else "")
            colored = st(flags, "cyan", "b") + (" " + st(mv, "yellow") if mv else "")
            helptxt = act.help
            if act.choices and not isinstance(act, argparse.BooleanOptionalAction) \
                    and act.option_strings != ["-h", "--help"]:
                helptxt += f"  one of: {' | '.join(map(str, act.choices))}."
            dflt = _default_text(act)
            text = _markup(helptxt) + (f" {_DIM_ON}(default {dflt}){_DIM_OFF}" if dflt else "")
            inner = width - col - 2
            lines = []                       # "\n" = explicit break; leading spaces indent
            for para in text.split("\n"):
                lead = len(para) - len(para.lstrip(" "))
                lines += textwrap.wrap(para.strip(" "), inner - lead,
                                       initial_indent=" " * lead,
                                       subsequent_indent=" " * (lead + (2 if lead else 0))) or [""]
            lines = lines or [""]
            if len(plain) + 2 <= col:
                first = "  " + colored + " " * (col - len(plain) - 2) + "  "
                rest = lines
            else:
                L.append("  " + colored)
                first, rest = " " * (col + 2), lines
            painted = _paint(rest, st)
            L.append(first + painted[0])
            for ln in painted[1:]:
                L.append(" " * (col + 2) + ln)
        L.append("")

    if topic in ("all", "examples"):
        L.append(st("[EXAMPLES]", "gray", "b"))
        for note, cmd in EXAMPLES:
            L.append("  " + st("# " + note, "gray"))
            for i, ln in enumerate(textwrap.wrap(cmd, width - 4, break_long_words=False,
                                                 break_on_hyphens=False)):
                ln = re.sub(r"(--[a-z][a-z-]*)", lambda m: st(m.group(1), "cyan"), ln)
                if i == 0:
                    ln = ln.replace("udp.py", st("udp.py", "b"), 1)
                L.append(("  " if i == 0 else "      ") + ln)
            L.append("")
    L.append(st("more", "b") + "  udp.py --help " + st("TOPIC", "yellow") + "   "
             + "   ".join(st(t, "green") for t in TOPIC_NOTES))
    return "\n".join(L) + "\n"


class HelpAction(argparse.Action):
    def __init__(self, option_strings, dest=argparse.SUPPRESS, default=argparse.SUPPRESS,
                 help=None):
        super().__init__(option_strings, dest=dest, default=default, nargs="?",
                         metavar="TOPIC", help=help)

    def __call__(self, parser, ns, values, option_string=None):
        topic = (values or "all").lower()
        if topic not in TOPIC_NOTES:
            parser.exit(2, f"udp.py: unknown help topic {topic!r}; one of: "
                           f"{', '.join(TOPIC_NOTES)}\n")
        sys.stdout.write(render_help(parser, topic, Style(want_color(sys.argv))))
        parser.exit()


# ── CLI ────────────────────────────────────────────────────────────

def _on_signal(signum, frame):
    SIGNUM[0] = signum
    STOP.set()


def build_parser():
    p = argparse.ArgumentParser(prog="udp.py", add_help=False,
                                description="UDP transfer.")
    p._meta = {}

    def grp(title, tag, color, topics, desc=""):
        p._meta[title] = {"tag": tag, "color": color, "topics": set(topics.split())}
        return p.add_argument_group(title, desc)

    # ── common ──
    g = grp("Mode and manifest", "BOTH", "yellow", "sender receiver manifest")
    g.add_argument("--send", default="true", metavar="true|false",
                   help="true = sender, false = receiver.")
    g.add_argument("--manifest", metavar="PATH",
                   help="Prebuilt msgpack manifest (made by manifest.py).")
    g.add_argument("--source", nargs="+", action="extend", metavar="PATH",
                   help="Build the manifest in-process from these paths "
                        "(needs manifest.py). Mutually exclusive with --manifest.")
    g.add_argument("--save-manifest", metavar="PATH",
                   help="Sender with --source: write the built manifest. "
                        "Receiver: write every fetched manifest (PATH, PATH.1, ..).")
    g.add_argument("--segment-size", type=int, default=DEFAULT_SEGMENT, metavar="BYTES",
                   help="Payload bytes per datagram. [!Must match on both sides]: "
                        "it is not carried on the wire.")
    g.add_argument("--max-pieces", type=int, metavar="N",
                   help="Only the first N pieces (testing). [!Must match on both sides.]")
    g.add_argument("--support", metavar="MAP",
                   help="manifest.py --support map file, for custom hash algorithms.")
    g.add_argument("--trust-embedded-map", action="store_true",
                   help="Import a manifest's embedded hash map. [!Runs code from the "
                        "peer; leave off.]")

    g = grp("Manifest build (with --source)", "SENDER", "green", "sender manifest")
    g.add_argument("--piece-size", type=size_arg, metavar="SIZE",
                   help="Piece size (default: manifest.py picks).")
    g.add_argument("--hash-alg", default="blake2b", metavar="NAME", help="Hash algorithm.")
    g.add_argument("--key", metavar="HEX",
                   help="Salt as hex, same grammar as manifest.py (default MANIFESTO).")
    g.add_argument("--threads", default="auto", metavar="auto|N", help="Hashing threads.")
    g.add_argument("--no-follow-symlinks", action="store_true", help="Do not follow symlinks.")

    # ── sender ──
    g = grp("Sender: input", "SENDER", "green", "sender")
    g.add_argument("--root", metavar="DIR",
                   help="Directory that CONTAINS the manifest's source folders. "
                        "[!Required for the sender.]")
    g.add_argument("--dest", default=DEFAULT_DEST, metavar="HOST:PORT",
                   help="Receiver address; [v6]:port for IPv6. [!Start the receiver "
                        "first: ICMP refused ends the run.]")
    g.add_argument("--start-delay", type=time_arg, default=0.0, metavar="DUR",
                   help="Wait after building the manifest before sending (time to "
                        "hand the manifest to a receiver that cannot fetch).")
    g.add_argument("--allow-reroute", action="store_true",
                   help="The receiver may answer from a DIFFERENT address than --dest "
                        "(LAN + Tailscale/VPN, multi-homed phone). Uses an unconnected "
                        "socket on 0.0.0.0:<port the OS picked>; NACK/MNCK must echo this "
                        "socket's own address (`to`), other frames must come from the "
                        "peer's port. Costs: no kernel source filter; ICMP refused is "
                        "read from the error queue (Linux only). [!Leave off behind NAT: "
                        "the echoed address will not match.]")
    g.add_argument("--no-ack", action="store_true",
                   help="Fire and drain: no listener, no timer. [!Cannot serve a "
                        "manifest or recover loss.]")

    g = grp("Sender: pacing and retries", "SENDER", "green", "sender")
    g.add_argument("--rate", type=size_arg, metavar="BYTES/S",
                   help="Wire-rate ceiling (e.g. 50MB). With --adapt on (default) the sender starts at 4 MiB/s and finds its "
                        "own rate under this; with --adapt off it is a fixed pace, and unpaced if omitted. "
                        "[!Unpaced, a slow receiver drops most datagrams.]")
    g.add_argument("--adapt", choices=("on", "off"), default="on",
                   help="Adaptive rate: ramp up until resend requests pass --loss-tolerance, then narrow in on the highest clean rate "
                        "(default: on).")
    g.add_argument("--start-rate", type=size_arg, metavar="BYTES/S",
                   help="Rate the adaptive search starts at (default: 80 percent of the cached link speed, else 4 MiB/s).")
    g.add_argument("--loss-tolerance", type=pct_arg, default=3.0, metavar="PCT",
                   help="Resend requests / blocks sent the adaptive rate accepts (default: 3).")
    g.add_argument("--batch-size", type=int, default=DEFAULT_BATCH, metavar="N",
                   help="GSO segments per sendmsg; clamped so one batch fits a 64 KiB "
                        "UDP datagram (52 at the default segment size).")
    g.add_argument("--gso-limit", type=size_arg, default=GSO_LIMIT, metavar="SIZE",
                   help="Memory budget for in-flight GSO buffers (caps worker threads).")
    g.add_argument("--timer", type=time_arg, default=DEFAULT_TIMER, metavar="DUR",
                   help="Give up after this much silence from the receiver.")
    g.add_argument("--done-grace", type=time_arg, default=5.0, metavar="DUR",
                   help="All pieces ACKed but no DONE: treat the run as complete after "
                        "this long (DONE is unacknowledged and can be lost).")

    # ── both sides ──
    g = grp("Retries (both sides)", "BOTH", "yellow", "sender receiver")
    g.add_argument("--max-retries", type=int, default=16, metavar="N",
                   help="Per piece: resends the sender makes (counted per hash) / "
                        "requests the receiver makes before parking the piece. "
                        "Parked pieces get one last-mile request once nothing else is "
                        "outstanding; whatever still has not arrived then FAILS "
                        "(exit code 1). The rest of the transfer always finishes.")

    # ── receiver ──
    g = grp("Receiver: sources", "RECEIVER", "blue", "receiver manifest")
    g.add_argument("--listen", default=DEFAULT_LISTEN, metavar="PORT|HOST:PORT",
                   help="Bind address; a bare port binds 0.0.0.0.")
    g.add_argument("--save-path", metavar="DIR",
                   help="Default save root; used by deferred --sourceid slots "
                        "(each gets DIR/LABEL when there are several). @discard = check every piece, keep nothing "
                        "(link test; quote it in PowerShell).")
    g.add_argument("--sourceid", action="append", metavar="LABEL",
                   help="Declare a source slot. Nth --sourceid pairs with the Nth "
                        "--manisource; extra IDs are deferred slots filled by "
                        "manifest fetch. With none given and no manifest, one slot "
                        "'default' is created.")
    g.add_argument("--manisource", nargs=2, action="append", metavar=("MANIFEST", "ROOT"),
                   help="Preload a manifest and its save root. [!Needs a matching "
                        "--sourceid.]")
    g.add_argument("--max-sources", type=int, default=0, metavar="N",
                   help="Ceiling on sources (default 1; no ceiling with --expect-sources alone). Extra slots are automatic, named "
                        "by the sender's IP when its manifest arrives, and save under --save-path/NAME. 0 = only the "
                        "declared slots.")
    g.add_argument("--expect-sources", type=int, default=0, metavar="N",
                   help="Senders that should show up: --auto-exit waits for N, the other exit rules still apply, and a "
                        "shortfall prints a warning. 0 = end as soon as every source that has appeared is done. Each finished source "
                        "prints `done<TAB>LABEL<TAB>SAVE_ROOT` on stdout (`failed<TAB>LABEL<TAB>COUNT` if it gave up).")
    g.add_argument("--max-manifest", type=size_arg, default=64 << 20, metavar="SIZE",
                   help="Largest manifest accepted from a peer.")
    g.add_argument("--delete-completed-sources", nargs="?", const="30s", metavar="GRACE",
                   help="Free a source this long after it is 100% done (default 30s). "
                        "[!A late resend afterwards looks like a stranger.]")

    g = grp("Receiver: buffers and verification", "RECEIVER", "blue", "receiver")
    g.add_argument("--reuse-buffer", action=argparse.BooleanOptionalAction, default=True,
                   help="One verification, N writes: a verified piece is written to "
                        "every loaded source that needs that content, then its "
                        "buffer is freed. Off: each source verifies its own copy.")
    g.add_argument("--verify-workers", type=int, metavar="N",
                   help="Parallel verifiers (default: CPU count).")
    g.add_argument("--max-inflight", type=size_arg, default=0, metavar="N",
                   help="Partial pieces held in RAM. 0 = only --recv-limit bounds it. [!A low cap makes a fast "
                        "sender's datagrams drop for lack of a buffer; the old default of 64 did exactly that.]")
    g.add_argument("--open-files", type=int, default=64, metavar="N",
                   help="Output files kept open at once; the least recently used are closed. Lower it where "
                        "file handles are scarce.")
    g.add_argument("--recv-limit", type=size_arg, default=RECV_LIMIT, metavar="SIZE",
                   help="Total RAM budget for partial piece buffers (default 64MiB). "
                        "With --reuse-buffer off, this bounds how many pieces can be "
                        "in flight: recv_limit // piece_size.")

    g = grp("Receiver: loss recovery", "RECEIVER", "blue", "receiver")
    g.add_argument("--stall", type=time_arg, default=DEFAULT_STALL, metavar="DUR",
                   help="A partial piece idle this long, or a quiet stream, makes a "
                        "piece eligible for its first request. Also the spacing "
                        "between requests for the same piece, and how long the "
                        "last-mile pass waits before marking pieces failed.")
    g.add_argument("--mnck-blocks", default="auto", metavar="N|auto",
                   help="Send a block request once N are queued (auto: "
                        "max(32, chunks_per_piece/64), at most 512).")
    g.add_argument("--mnck-interval", type=time_arg, default=DEFAULT_MNCK_Y, metavar="DUR",
                   help="...or after this long. Dead sources are asked 5x slower.")
    g.add_argument("--reorder-window", type=size_arg, default=HOLE_LAG_BLOCKS,
                   metavar="BLOCKS",
                   help="A skipped piece only counts as lost once the stream is this "
                        "many blocks past it (tolerates reordering).")

    g = grp("Exit policy", "EXIT", "red", "receiver exit")
    g.add_argument("--exit-after", action="append", metavar="MODE:VALUE",
                   help="Repeatable; the first mode to fire ends the run. 0 disables a mode.\n"
                        "  [=idle:DUR]  no datagram at all (default 5s)\n"
                        "  [=nprogress:DUR]  nothing NEW learned: a new piece, a new block "
                        "or a manifest chunk (default 30s). Duplicates, PING/PONG and "
                        "control frames do not count; a slow steady link does.\n"
                        "  [=total:DUR]  since process start (off)\n"
                        "  [=speed:RATE[@WINDOW]]  unique bytes delivered per second "
                        "(wire speed; fan-out does not multiply it). Off; window 30s.\n"
                        "  [=speed-write:RATE[@WINDOW]]  bytes written to disk per second "
                        "(disk speed; counts every destination). Off; window 30s.\n"
                        "[!Exit code is 0 only if every loaded source finished.]")
    g.add_argument("--start-timeout", type=time_arg, default=DEFAULT_START, metavar="DUR",
                   help="Wait this long for the first datagram. Also: how long a "
                        "manifest request stays polite before 'need manifest'.")
    g.add_argument("--auto-exit", action="store_true",
                   help="Exit as soon as every loaded source is done (skip the "
                        "idle linger).")

    g = grp("Liveness", "LIVE", "mag", "receiver liveness")
    g.add_argument("--source-timeout", type=time_arg, default=30.0, metavar="DUR",
                   help="Silent this long (no data, no PONG): source is dead. Buffers "
                        "are released and requests slow down; any data revives it. "
                        "A DEATH frame is different: terminal, never revived.")
    g.add_argument("--ping-interval", default="adaptive", metavar="MODE",
                   help="adaptive: ping a quiet source every timeout/3. "
                        "continuous:DUR: ping every DUR regardless (diagnostics).")

    g = grp("Debugging", "DEBUG", "mag", "debug sender receiver")
    g.add_argument("--debug", action="store_true",
                   help="Decision log on stderr: sockets and the address chosen, peers "
                        "bound, manifest fetch, retry-state changes, dead/revived "
                        "sources, why a run ended. Timestamps are seconds since start.")
    g.add_argument("-x", "--xtrace", action="store_true",
                   help="Everything, like bash -x (implies --debug): every datagram in and "
                        "out with its head bytes, every socket call and ICMP error, every "
                        "routing and retry decision with the reason it was or was not "
                        "taken, a state line each second. Lines start with [=+]; "
                        "--debug lines with [=D]. [!Very verbose; redirect stderr.]")

    g = grp("Engine", "ENG", "green", "sender receiver engine")
    g.add_argument("--engine", default="auto", choices=["auto", "rust", "python"],
                   help="auto: use the Rust engine when a matching binary is installed and the run is supported, "
                        "else Python. rust: fail instead of falling back. python: never use it.")
    g.add_argument("--engine-path", metavar="FILE",
                   help="Engine binary to use (default: udp-engine-<os>-<arch> next to udp.py; "
                        "env UDP_MANIFEST_ENGINE).")
    g.add_argument("--verify-final", default="full", choices=["full", "engine", "off"],
                   help="Rust engine receiver: how the finished files are re-checked against the manifest. Every piece is always "
                        "hashed on arrival (the Python receiver does only that). full: the engine re-reads everything before it "
                        "sends DONE, then udp.py re-reads it again (two passes, safest, slowest). engine: only the engine's pass. "
                        "off: per-piece checks only.")
    g.add_argument("--bin", choices=["get", "compile"],
                   help="Install the engine next to udp.py and exit. get: download the newest udp-engine-v* release of "
                        "github.com/Imran-Delta/Misc-Tools (SHA-256 checked; a private repo uses a token from env "
                        "GH_TOKEN/GITHUB_TOKEN, `gh auth login` or git's stored https credentials). "
                        "compile: build with cargo from UDP_Rust.")
    g.add_argument("--bin-from", metavar="LINK|PATH",
                   help="With --bin: where to get it. get: GitHub repo URL, https link to the binary (a SHA256SUMS "
                        "file must sit beside it) or a local binary. compile: a repo or crate directory, or a git URL. "
                        "Default: get = the repo above, compile = UDP_Rust next to udp.py.")

    g = grp("Output", "OUT", "cyan", "sender receiver")
    g.add_argument("--emit", default="auto", choices=["auto", "progress", "events", "none"],
                   help="stdout JSON events, or stderr ticker; auto = ticker on a TTY.")
    g.add_argument("--color", default="auto", choices=["auto", "always", "never"],
                   help="Colour in --help and errors (NO_COLOR / FORCE_COLOR honoured).")
    g.add_argument("-h", "--help", action=HelpAction,
                   help="This text; TOPIC narrows it: " + ", ".join(TOPIC_NOTES) + ".")

    g = grp("Accepted and ignored (deferred)", "V2", "gray", "all")
    g.add_argument("--io-workers", default="hdd", metavar="hdd|ssd|nvme|N")
    g.add_argument("--read-cpu-workers", type=int, default=1, metavar="N")
    g.add_argument("--fec", default="off", metavar="off|raptorq|rs")
    for a_ in g._group_actions:
        a_.help = "Reserved; no effect yet."
    return p


# ── Rust engine (UDP_Rust) ────────────────────────────────────
# udp.py stays the entry point: it resolves arguments, builds or loads the manifest, decides Rust or Python, relays the
# engine's JSON events as whatever --emit asked for, and re-verifies the written data against the manifest's full_hash.
# The engine (udp-engine) re-implements the sender and receiver; wire protocol rev must match (ENGINE_PROTOCOL).
ENGINE_KEY = "udp-engine"                          # binary files are <key>-<os>-<arch>; release tags are <key>-v<version>-<run>
ENGINE_REPO = "https://github.com/Imran-Delta/Misc-Tools"   # --bin get reads the newest <key>-v* release of this repo
ENGINE_PROTOCOL = 2          # wire revision, must equal `udp-engine --protocol` "protocol"
ENGINE_CONTRACT = 1          # udp.py <-> engine argument/event contract (UDP_ENGINE_SPEC.md section 7)
ENGINE_START_GRACE = 2.0     # an engine that dies this soon after launch without a `start` event falls back to Python


def _engine_target():
    """'linux-x86_64' etc., or None where no engine is built (the Python path then runs). Android counts as linux."""
    plat = sys.platform
    osn = "windows" if plat.startswith("win") else "linux" if plat.startswith(("linux", "android")) else None
    m = platform.machine().lower()
    arch = ("x86_64" if m in ("x86_64", "amd64") else "aarch64" if m in ("aarch64", "arm64")
            else "arm" if m.startswith("arm") else "x86" if m in ("i386", "i486", "i586", "i686", "x86") else None)
    if struct.calcsize("P") == 4:                       # 32-bit Python on a 64-bit kernel: run the 32-bit engine
        arch = {"x86_64": "x86", "aarch64": "arm"}.get(arch, arch)
    return f"{osn}-{arch}" if osn and arch else None


def _engine_filename():
    t = _engine_target()
    return None if t is None else f"{ENGINE_KEY}-{t}" + (".exe" if t.startswith("windows") else "")


def _engine_legacy_filename():
    """The name binaries had before the rename; still found, never installed."""
    n = _engine_filename()
    return None if n is None else "rsys-udp-" + n[len(ENGINE_KEY) + 1:]


def _engine_dirs():
    here = os.path.dirname(os.path.abspath(__file__))
    return [here, os.path.join(here, "UDP_Rust", "bin")]        # next to udp.py first (also where --bin installs)


_ENGINE_PROBE = {}


_ENGINE_FEATURES: dict = {}     # path -> optional abilities the binary reports in --protocol


def _engine_probe(path):
    """Run `--protocol`; -> (ok, why). A stale or foreign binary must never be used."""
    if path in _ENGINE_PROBE:
        return _ENGINE_PROBE[path]
    try:
        r = subprocess.run([path, "--protocol"], capture_output=True, timeout=10, stdin=subprocess.DEVNULL)
        info = json.loads(r.stdout.decode("utf-8", "replace").strip().splitlines()[-1])
        _ENGINE_FEATURES[path] = info.get("features") or []
        if info.get("protocol") != ENGINE_PROTOCOL or info.get("contract") != ENGINE_CONTRACT:
            res = (False, f"engine speaks protocol {info.get('protocol')}/contract {info.get('contract')}, "
                          f"udp.py needs {ENGINE_PROTOCOL}/{ENGINE_CONTRACT}")
        else:
            res = (True, "")
    except (OSError, ValueError, IndexError, subprocess.SubprocessError) as e:
        res = (False, f"engine does not run here: {e}")
    _ENGINE_PROBE[path] = res
    return res


def _engine_find(a):
    """-> (path or None, why not). The binary is looked up, never downloaded, here (see --bin)."""
    if getattr(a, "engine", "auto") == "python":
        return None, "--engine python"
    explicit = a.engine_path or os.environ.get("UDP_MANIFEST_ENGINE") or os.environ.get("RSYS_UDP_ENGINE")   # RSYS_UDP_ENGINE: the old name, still honoured
    cands = [explicit] if explicit else []
    name = _engine_filename()
    if not explicit:
        if name is None:
            return None, f"no engine is built for {sys.platform}/{platform.machine()}"
        cands = [os.path.join(d, n) for d in _engine_dirs() for n in (name, _engine_legacy_filename())]
    for c in cands:
        if os.path.isfile(c):
            ok, why = _engine_probe(c)
            return (c, "") if ok else (None, why)
    return None, "no engine binary found (" + ", ".join(cands[:1]) + "); install one with --bin get|compile"


def _engine_ineligible(a, manifests):
    """Reasons the Python path must run instead (spec section 7 selection). `manifests` = dicts known up front."""
    why = []
    if a.support:
        why.append("--support (custom hash)")
    if a.trust_embedded_map:
        why.append("--trust-embedded-map")
    for f, v, d in (("--io-workers", a.io_workers, "hdd"), ("--read-cpu-workers", a.read_cpu_workers, 1), ("--fec", a.fec, "off")):
        if v != d:
            why.append(f"{f} (deferred flag)")
    for m in manifests:
        if m.get("hash_alg") != "blake2b":
            why.append(f"hash_alg {m.get('hash_alg')!r}")
        if "hash_map" in m:
            why.append("manifest embeds a hash_map")
    return why


def _engine_pick(a, out, manifests):
    """-> engine path to use, or None for Python. `--engine rust` turns every refusal into an error."""
    path, why = _engine_find(a)
    if path:
        bad = _engine_ineligible(a, manifests)
        if bad:
            path, why = None, "; ".join(bad)
    if path and _discards(a) and "discard" not in _ENGINE_FEATURES.get(path, ()):
        # an older engine would make a real folder called @discard, and a silent Python fallback would skew a speed test
        raise RuntimeError(f"{path} is too old for --save-path {DISCARD}: get a new one (--bin get) or add --engine python")
    if path is None:
        if a.engine == "rust":
            raise RuntimeError(f"--engine rust: {why}")
        if a.engine == "auto" and DEBUG:
            dlog("engine", f"python path: {why}")
    return path


def _tree_verify(m, root):
    """Full re-verification of the written files against the manifest (spec section 7): every piece hash and the
    full_hash, reading the data back from disk. -> (ok, message)."""
    salt = bytes(m["salt"])
    ps, pieces = m["piece_size"], bytes(m["pieces"])
    full = hashlib.blake2b(key=salt, digest_size=64)
    byte_stream = m.get("hash_mode", "byte_stream") == "byte_stream"
    buf = bytearray()
    pid = 0
    for f in m["files"]:
        p = os.path.join(root, _safe_rel(f["path"]))
        try:
            fh = open(p, "rb")
        except OSError as e:
            return False, f"cannot open {p}: {e}"
        with fh:
            left = f["size"]
            while left > 0:
                chunk = fh.read(min(left, 4 << 20))
                if not chunk:
                    return False, f"{p} is shorter than the manifest says"
                left -= len(chunk)
                if byte_stream:
                    full.update(chunk)
                buf += chunk
                while len(buf) >= ps:
                    if hashlib.blake2b(bytes(buf[:ps]), key=salt, digest_size=32).digest() != pieces[pid * 32:pid * 32 + 32]:
                        return False, f"piece {pid} does not match the manifest (file {f['path']})"
                    del buf[:ps]
                    pid += 1
            if os.path.getsize(p) != f["size"]:
                return False, f"{p} is longer than the manifest says"
    if buf:
        if hashlib.blake2b(bytes(buf), key=salt, digest_size=32).digest() != pieces[pid * 32:pid * 32 + 32]:
            return False, f"last piece {pid} does not match the manifest"
        pid += 1
    if pid != m["piece_count"]:
        return False, f"{pid} pieces on disk, manifest has {m['piece_count']}"
    if not byte_stream:
        full.update(pieces)
    fh_ = m.get("full_hash")
    if fh_ is not None and full.digest() != bytes(fh_):
        return False, "full_hash MISMATCH"
    return True, ""


class EngineRun:
    """Runs udp-engine for one udp.py invocation and turns its JSON-line events into udp.py's own output."""

    def __init__(self, path, argv, a, out, sending, mfiles=None):
        self.path, self.argv, self.a, self.out, self.sending = path, argv, a, out, sending
        self.mfiles = dict(mfiles or {})        # source label -> manifest file (prebound, or filled by manifest_fetched)
        self.started = False
        self.verify_bad = []
        self._vt = []
        self._lk = threading.Lock()

    # -- event handling ---------------------------------------------------
    def _tick_sender(self, e):
        # progress = pieces the receiver has ACKed (verified and written); blocks sent also counts every resend
        want = e.get("want") or 0
        acked = e.get("acked", 0)
        if want:
            pct = 100.0 * min(acked, want) / want
            head = f"[{pct:5.1f}%] acked {acked:,}/{want:,} pieces  sent {e.get('blocks_sent', 0):,} blocks  "
        else:   # an older engine without "want": fall back to blocks sent
            tot = e.get("total_blocks") or 0
            sent = e.get("blocks_sent", 0)
            pct = 100.0 * min(sent, tot) / tot if tot else 100
            head = f"[{pct:5.1f}%] sent {sent:,}/{tot:,} blocks  acked {acked:,}  "
        self.out.tick(head + f"resent {e.get('resent', 0):,}  workers {e.get('workers', 0)}")

    def _tick_receiver(self, e):
        done, tgt = e.get("pieces_done", 0), e.get("target", 0)
        flags = "".join(f" {s}:DEAD" for s in e.get("dead", [])) + "".join(f" {s}:TERM" for s in e.get("terminal", []))
        if e.get("parked") or e.get("failed"):
            flags += f" parked {e.get('parked', 0)} failed {e.get('failed', 0)}"
        self.out.tick(f"[{100.0 * done / tgt if tgt else 0:5.1f}%] pieces {done:,}/{tgt:,}  "
                      f"sources {e.get('registered', 0)}/{e.get('slots', 0)}{flags}  datagrams {e.get('datagrams', 0):,}  "
                      f"crc_fail {e.get('crc_fail', 0)}  dropped {e.get('dropped', 0)}  inflight {e.get('inflight', 0)}")

    def _verify_source(self, label, root):
        mf = self.mfiles.get(label)
        try:
            if not mf:
                raise RuntimeError("no manifest file for this source")
            ok, msg = _tree_verify(load_manifest(mf), root)
        except (OSError, ValueError, RuntimeError) as e:
            ok, msg = False, str(e)
        if ok:
            self.out.line(f"done\t{label}\t{root}")
            self.out.event("source_done", source=label, save_root=root, verified=True)
        else:
            with self._lk:
                self.verify_bad.append(label)
            self.out.err(f"error: source {label!r}: final verification failed: {msg}")
            self.out.event("source_failed", source=label, reason=f"final verification: {msg}", save_root=root)
            self.out.line(f"failed\t{label}\t0")

    def _on_event(self, e):
        ev = e.get("ev")
        rest = {k: v for k, v in e.items() if k not in ("ev", "t")}
        if ev == "listening":
            if self.out.mode != "events":
                print(f"listening {e['ip']}:{e['port']}", flush=True)
            self.started = True
        elif ev == "start":
            self.started = True
            self.out.kv("start", rest)
        elif ev == "progress":
            if self.out.mode == "progress":
                (self._tick_sender if self.sending else self._tick_receiver)(e)
            self.out.event("progress", **rest)
        elif ev == "summary":
            if self.sending:
                _LAST_SUMMARY.update(rest)
            self.out.kv("summary", rest)
        elif ev == "log":
            self.out.log(e.get("msg", ""))
        elif ev == "error":
            self.out.event("error", **rest)            # the text itself already arrived on stderr
        elif ev == "manifest_fetched":
            if rest.get("file"):
                self.mfiles[rest["source"]] = rest["file"]
            self.out.event(ev, **rest)
        elif ev == "source_done" and (getattr(self.a, "verify_final", "full") != "full" or _is_discard(rest.get("save_root"))):
            self.out.line(f"done\t{rest['source']}\t{rest['save_root']}")      # no second re-read: switched off, or @discard
            self.out.event(ev, **rest)
        elif ev == "source_done":
            t = threading.Thread(target=self._verify_source, args=(rest["source"], rest["save_root"]), daemon=True)
            t.start()
            self._vt.append(t)
        elif ev == "source_gave_up":
            self.out.line(f"failed\t{rest.get('source')}\t{rest.get('failed', 0)}")
            self.out.event(ev, **rest)
        else:
            self.out.event(ev, **rest)

    def _read_events(self, pipe):
        for raw in pipe:
            line = raw.strip()
            if not line:
                continue
            try:
                e = json.loads(line)
            except ValueError:
                self.out.raw(line)
                continue
            try:
                self._on_event(e)
            except Exception as ex:                   # a relay bug must not kill the transfer
                self.out.raw(f"[engine relay] {type(ex).__name__}: {ex}: {line[:200]}")

    def _read_stderr(self, pipe):
        for raw in pipe:
            self.out.raw(raw.rstrip("\r\n"))

    # -- run --------------------------------------------------------------
    def run(self):
        """-> exit code, or None when the engine could not start (caller falls back to Python)."""
        cmd = [self.path] + self.argv
        if DEBUG:
            dlog("engine", "launch: " + " ".join(cmd))
        try:
            proc = subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                    text=True, encoding="utf-8", errors="replace", bufsize=1)
        except OSError as e:
            self.out.log(f"note: Rust engine could not start ({e}); using the Python path")
            return None
        t0 = time.monotonic()
        threads = [threading.Thread(target=self._read_events, args=(proc.stdout,), daemon=True),
                   threading.Thread(target=self._read_stderr, args=(proc.stderr,), daemon=True)]
        for t in threads:
            t.start()
        stopped = False
        while True:
            try:
                rc = proc.wait(timeout=0.2)
                break
            except subprocess.TimeoutExpired:
                if STOP.is_set() and not stopped:
                    stopped = True
                    try:
                        proc.stdin.close()              # engine stops on stdin EOF (same on Windows and POSIX)
                    except OSError:
                        pass
                    t_stop = time.monotonic()
                if stopped and time.monotonic() - t_stop > 8:
                    proc.kill()
        for t in threads:
            t.join(5)
        for t in self._vt:
            t.join()
        if not self.started and rc != 0 and not STOP.is_set() and time.monotonic() - t0 < ENGINE_START_GRACE:
            self.out.log(f"note: Rust engine exited {rc} before starting; using the Python path")
            return None
        if STOP.is_set():
            return 128 + (SIGNUM[0] or signal.SIGINT)
        if rc == 0 and self.verify_bad:
            return 1
        return rc


def _engine_send_argv(a, manifest_path):
    v = ["--mode", "send", "--manifest", manifest_path, "--root", a.root, "--dest", a.dest,
         "--segment-size", str(a.segment_size), "--batch-size", str(a.batch_size), "--gso-limit", str(a.gso_limit),
         "--timer", f"{a.timer:g}", "--done-grace", f"{a.done_grace:g}", "--max-retries", str(a.max_retries)]
    if a.rate:
        v += ["--rate", str(a.rate)]
    v += ["--adapt", a.adapt, "--loss-tolerance", f"{a.loss_tolerance:g}"]
    if a.start_rate:
        v += ["--start-rate", str(a.start_rate)]
    if a.max_pieces:
        v += ["--max-pieces", str(a.max_pieces)]
    if a.allow_reroute:
        v.append("--allow-reroute")
    if a.no_ack:
        v.append("--no-ack")
    return v + (["--debug"] if DEBUG else []) + (["-x"] if XTRACE else [])


def _engine_recv_argv(a, slots_args, save_manifest):
    v = ["--mode", "recv", "--listen", a.listen, "--segment-size", str(a.segment_size), "--max-retries", str(a.max_retries),
         "--start-timeout", f"{a.start_timeout:g}", "--source-timeout", f"{a.source_timeout:g}",
         "--ping-interval", str(a.ping_interval), "--stall", f"{a.stall:g}", "--mnck-blocks", str(a.mnck_blocks),
         "--mnck-interval", f"{a.mnck_interval:g}", "--reorder-window", str(a.reorder_window),
         "--max-inflight", str(a.max_inflight), "--recv-limit", str(a.recv_limit), "--verify-workers", str(a.verify_workers),
         "--max-manifest", str(a.max_manifest), "--max-sources", str(a.max_sources), "--expect-sources", str(a.expect_sources),
         "--open-files", str(a.open_files), "--save-manifest", save_manifest]
    if a.verify_final in ("full", "engine"):
        v.append("--verify-final")
    if a.save_path:
        v += ["--save-path", a.save_path]
    if not a.reuse_buffer:
        v.append("--no-reuse-buffer")
    if a.auto_exit:
        v.append("--auto-exit")
    for x in a.exit_after or []:
        v += ["--exit-after", x]
    if a.delete_completed_sources:
        v += ["--delete-completed-sources", str(a.delete_completed_sources)]
    return v + slots_args + (["--debug"] if DEBUG else []) + (["-x"] if XTRACE else [])


# ── --bin get|compile: install the engine next to udp.py ────────────

def _bin_install(src_path, dest_dir, out):
    ok, why = _engine_probe(src_path)
    if not ok:
        raise RuntimeError(f"{why}")
    os.makedirs(dest_dir, exist_ok=True)
    dest = os.path.join(dest_dir, _engine_filename())
    shutil.copyfile(src_path, dest + ".new")
    os.chmod(dest + ".new", 0o755)
    os.replace(dest + ".new", dest)
    _ENGINE_PROBE.pop(dest, None)
    out.err(f"installed {dest}")


def _http_get(url, limit=256 << 20):
    import urllib.request
    req = urllib.request.Request(url, headers={"User-Agent": "udp-installer"})
    with urllib.request.urlopen(req, timeout=60) as r:
        data = r.read(limit + 1)
    if len(data) > limit:
        raise RuntimeError("download is larger than the sanity limit")
    return data


def _gh_repo(src):
    m = re.match(r"^(?:https?://github\.com/|git@github\.com:|ssh://git@github\.com/)([^/]+)/([^/]+?)(?:\.git)?/?$", src.strip())
    return (m.group(1), m.group(2)) if m else None


def _gh_token():
    """A GitHub token from what is already on this machine, never asked for or stored: env GH_TOKEN / GITHUB_TOKEN, the gh CLI
    (`gh auth token`), then git's own credential helper for https://github.com (the login `git clone` over https uses).
    An ssh remote has no token, so there only the first two can work. -> (token, where) or (None, '')."""
    for k in ("GH_TOKEN", "GITHUB_TOKEN"):
        if os.environ.get(k, "").strip():
            return os.environ[k].strip(), f"env {k}"
    env = dict(os.environ, GIT_TERMINAL_PROMPT="0", GCM_INTERACTIVE="never")
    try:
        r = subprocess.run(["gh", "auth", "token", "--hostname", "github.com"], capture_output=True, text=True, timeout=10, env=env)
        if r.returncode == 0 and r.stdout.strip():
            return r.stdout.strip(), "gh auth token"
    except (OSError, subprocess.SubprocessError):
        pass
    try:
        r = subprocess.run(["git", "credential", "fill"], input="protocol=https\nhost=github.com\n\n", capture_output=True,
                           text=True, timeout=20, env=env)
        if r.returncode == 0:
            kv = dict(ln.split("=", 1) for ln in r.stdout.splitlines() if "=" in ln)
            if kv.get("password"):
                return kv["password"], "git credential helper"
    except (OSError, subprocess.SubprocessError):
        pass
    return None, ""


def _gh_api_get(url, token, accept, limit):
    """GET from api.github.com with the token. Asset downloads answer with a redirect to another host (object storage): the token
    is NOT forwarded there (it would be rejected, and it is not that host's business), the redirect is followed without it."""
    import urllib.error
    import urllib.request

    class _Stop(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, *x, **k):
            return None

    if not url.startswith("https://api.github.com/"):
        raise RuntimeError("refusing to send the token anywhere but api.github.com")
    req = urllib.request.Request(url, headers={"User-Agent": "udp-installer", "Accept": accept,
                                               "Authorization": f"Bearer {token}", "X-GitHub-Api-Version": "2022-11-28"})
    try:
        with urllib.request.build_opener(_Stop).open(req, timeout=60) as r:
            data = r.read(limit + 1)
    except urllib.error.HTTPError as e:
        loc = e.headers.get("Location") if e.code in (301, 302, 303, 307, 308) else None
        if not loc:
            raise
        data = _http_get(loc, limit)
    if len(data) > limit:
        raise RuntimeError("download is larger than the sanity limit")
    return data


def _release_assets(owner, repo, names, out):
    """Newest release of owner/repo whose tag starts with '<ENGINE_KEY>-v' -> {asset name: bytes}.
    A public repo needs no login. A private one answers 404 without a token, then a token already on this machine is used."""
    import urllib.error
    api = f"https://api.github.com/repos/{owner}/{repo}/releases?per_page=30"
    token = None
    try:
        rels = json.loads(_http_get(api, 4 << 20))
    except urllib.error.HTTPError as e:
        if e.code not in (401, 403, 404):
            raise
        token, where = _gh_token()
        if not token:
            raise RuntimeError(f"HTTP {e.code} from {api}. If {owner}/{repo} is private: set GH_TOKEN, run `gh auth login`, or "
                               "have git store https credentials for github.com (an ssh key cannot be used for this download)")
        out.err(f"HTTP {e.code}: private repo? retrying with the token from {where}")
        try:
            rels = json.loads(_gh_api_get(api, token, "application/vnd.github+json", 4 << 20))
        except urllib.error.HTTPError as e2:
            raise RuntimeError(f"GitHub API answered HTTP {e2.code} using the token from {where}; it needs read access to "
                               f"{owner}/{repo} (classic PAT: repo scope, fine-grained: Contents read)")
    rel = next((r for r in rels if r.get("tag_name", "").startswith(ENGINE_KEY + "-v")
                and not r.get("draft") and not r.get("prerelease")), None)
    if rel is None:
        raise RuntimeError(f"{owner}/{repo} has no release tagged {ENGINE_KEY}-v* yet "
                           f"(Actions > udp-engine > Run workflow publishes one)")
    assets = {x["name"]: x for x in rel.get("assets", [])}
    got = {}
    for n in names:
        if n not in assets:
            raise RuntimeError(f"release {rel['tag_name']} has no asset {n}")
        out.err(f"downloading {n} from release {rel['tag_name']}")
        if token:
            got[n] = _gh_api_get(f"https://api.github.com/repos/{owner}/{repo}/releases/assets/{assets[n]['id']}", token,
                                 "application/octet-stream", 256 << 20)
        else:
            got[n] = _http_get(assets[n]["browser_download_url"])
    return got


def _bin_get(a, out):
    name = _engine_filename()
    if name is None:
        raise RuntimeError(f"no engine is built for {sys.platform}/{platform.machine()}")
    src = a.bin_from or ENGINE_REPO
    dest_dir = _engine_dirs()[0]
    if os.path.isfile(src):                                   # a local binary
        return _bin_install(src, dest_dir, out)
    gh = _gh_repo(src)
    if gh:                                                    # a GitHub repo: newest udp-engine-v* release
        got = _release_assets(gh[0], gh[1], [name, "SHA256SUMS"], out)
        data, sums, fname = got[name], got["SHA256SUMS"].decode("utf-8", "replace"), name
    else:                                                     # a direct https link, SHA256SUMS beside it
        url = src + name if src.endswith("/") else src
        if not url.startswith("https://"):
            raise RuntimeError(f"{url}: only https downloads are accepted")
        sums_url = url.rsplit("/", 1)[0] + "/SHA256SUMS"
        fname = url.rsplit("/", 1)[1]
        out.err(f"downloading {url}")
        data = _http_get(url)
        try:
            sums = _http_get(sums_url, 1 << 20).decode("utf-8", "replace")
        except Exception as e:
            raise RuntimeError(f"cannot read {sums_url} ({e}); refusing an unverified binary")
    want = next((ln.split()[0] for ln in sums.splitlines() if ln.split()[-1:] == [fname]), None)
    if want is None:
        raise RuntimeError(f"SHA256SUMS has no entry for {fname}")
    if hashlib.sha256(data).hexdigest() != want.lower():
        raise RuntimeError("SHA-256 mismatch; download discarded")
    tmp = tempfile.mkdtemp(prefix="udp_bin_")
    try:
        p = os.path.join(tmp, name)
        with open(p, "wb") as fh:
            fh.write(data)
        os.chmod(p, 0o755)
        _bin_install(p, dest_dir, out)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def _bin_compile(a, out):
    here = os.path.dirname(os.path.abspath(__file__))
    src = a.bin_from or os.path.join(here, "UDP_Rust")
    tmp = None
    if src.startswith(("http://", "https://", "git@", "ssh://")) or src.endswith(".git"):
        if not shutil.which("git"):
            raise RuntimeError("git is needed to fetch the sources")
        tmp = tempfile.mkdtemp(prefix="udp_src_")
        out.err(f"cloning {src}")
        subprocess.run(["git", "clone", "--depth", "1", src, tmp], check=True)
        src = tmp
    try:
        if not os.path.isfile(os.path.join(src, "Cargo.toml")):
            sub = os.path.join(src, "UDP_Rust")
            src = sub if os.path.isfile(os.path.join(sub, "Cargo.toml")) else src
        if not os.path.isfile(os.path.join(src, "Cargo.toml")):
            raise RuntimeError(f"no Cargo.toml in {src}; pass --bin-from REPO_OR_CRATE_DIR")
        if not shutil.which("cargo"):
            raise RuntimeError("cargo not found; install Rust (https://rustup.rs) or use --bin get")
        out.err(f"compiling in {src} (cargo build --release)")
        subprocess.run(["cargo", "build", "--release"], cwd=src, check=True)
        exe = os.path.join(src, "target", "release", ENGINE_KEY + (".exe" if sys.platform.startswith("win") else ""))
        _bin_install(exe, _engine_dirs()[0], out)
    finally:
        if tmp:
            shutil.rmtree(tmp, ignore_errors=True)


def _bin_command(a, out):
    try:
        (_bin_get if a.bin == "get" else _bin_compile)(a, out)
    except (RuntimeError, OSError, subprocess.SubprocessError) as e:
        out.err(f"error: --bin {a.bin}: {e}")
        return 1
    return 0


def _resolve(a, out):
    """-> (manifest dict, raw msgpack bytes)."""
    if a.manifest:
        with open(a.manifest, "rb") as fh:
            raw = fh.read()
        return parse_manifest_bytes(raw), raw
    return _build_manifest_subprocess(a, out)


def main(argv) -> int:
    _fix_streams()
    a = build_parser().parse_args(argv[1:])
    global DEBUG, XTRACE
    XTRACE = bool(a.xtrace)
    DEBUG = bool(a.debug or a.xtrace)
    out = Out(a.emit)
    if DEBUG:
        dlog("main", f"udp.py pid={os.getpid()} python={sys.version.split()[0]} "
                     f"platform={sys.platform} cpus={os.cpu_count()} "
                     f"debug={'-x (everything)' if XTRACE else '--debug'}")
        dlog("args", json.dumps({k: v for k, v in vars(a).items() if v not in (None, False)},
                                default=str, sort_keys=True))
    if a.bin:
        return _bin_command(a, out)
    if a.send.lower() not in ("true", "false"):
        out.err(f"error: --send must be 'true' or 'false'; got {a.send!r}")
        return 2
    sending = a.send.lower() == "true"

    for flag, val, dflt in (("--io-workers", a.io_workers, "hdd"),
                            ("--read-cpu-workers", a.read_cpu_workers, 1),
                            ("--fec", a.fec, "off")):
        if val != dflt:
            out.log(f"note: {flag} does nothing yet (deferred), and any non-default value makes --engine auto pick the Python engine")

    try:
        if a.manifest:
            a.manifest = _expand_one_path(a.manifest, "--manifest")
        if a.source:
            a.source = _expand_source_list(a.source)
        if a.root:
            a.root = _expand_one_path(a.root, "--root")
        if a.save_path:
            a.save_path = _expand_one_path(a.save_path, "--save-path")
        if _discards(a):
            out.log(f"save path {DISCARD}: pieces are hash-checked then dropped, nothing is written")
        if a.manisource:
            a.manisource = [[_expand_one_path(x, "--manisource") for x in ms]
                            for ms in a.manisource]
        policy = ExitPolicy(a.exit_after, a.start_timeout)
    except ValueError as e:
        out.err(f"error: {e}")
        return 2

    if a.manifest and a.source:
        out.err("error: --manifest and --source are mutually exclusive")
        return 2
    if a.segment_size < 1 or a.segment_size > 65000:
        out.err("error: --segment-size out of range")
        return 2
    if a.max_retries < 1:
        out.err("error: --max-retries must be >= 1")
        return 2
    if a.max_sources < 0 or a.expect_sources < 0 or a.open_files < 1:
        out.err("error: --max-sources / --expect-sources must be >= 0 and --open-files >= 1")
        return 2

    signal.signal(signal.SIGINT, _on_signal)
    signal.signal(signal.SIGTERM, _on_signal)

    try:
        if sending:
            if not (a.manifest or a.source):
                out.err("error: one of --manifest or --source is required")
                return 2
            if not a.root:
                out.err("error: --root is required for sender mode")
                return 2
            m, raw = _resolve(a, out)
            out.log("manifest ready")
            eng = _engine_pick(a, out, [m])
            lkey = _link_start(a, out)
            if a.start_delay > 0:
                out.log(f"waiting {a.start_delay:g} s before sending")
                if STOP.wait(a.start_delay):
                    return 128 + (SIGNUM[0] or signal.SIGINT)
            if eng:
                mpath, tmpf = a.manifest, None
                if not mpath:
                    fd, tmpf = tempfile.mkstemp(prefix="udp_manifest_", suffix=".mpk")
                    os.write(fd, raw)
                    os.close(fd)
                    mpath = tmpf
                try:
                    rc = EngineRun(eng, _engine_send_argv(a, mpath), a, out, True).run()
                finally:
                    if tmpf:
                        os.unlink(tmpf)
                if rc is not None:
                    _link_finish(lkey, a, out)
                    return rc
            rc = SenderRun(a, m, raw, out).run()
            _link_finish(lkey, a, out)
            return rc

        ids = list(a.sourceid or [])
        manis = list(a.manisource or [])
        if len(manis) > len(ids):
            out.err("error: --manisource without a matching --sourceid "
                    f"({len(manis)} manisource, {len(ids)} sourceid)")
            return 2
        if len(set(ids)) != len(ids):
            out.err("error: duplicate --sourceid")
            return 2
        a.verify_workers = a.verify_workers or max(1, os.cpu_count() or 1)
        slots, prebound = [], []
        if a.manifest or a.source:                    # single implicit source
            if not a.save_path:
                out.err("error: --save-path is required with --manifest/--source")
                return 2
            m, imp_raw = _resolve(a, out)
            sl = Slot("manifest", a.save_path)
            slots.append(sl)
            prebound.append((sl, m))
        for lab, (mp, root) in zip(ids, manis):
            sl = Slot(lab, root)
            slots.append(sl)
            prebound.append((sl, load_manifest(mp)))
        deferred = ids[len(manis):]
        if not deferred and not prebound and not a.max_sources and not a.expect_sources:
            deferred = ["default"]                    # bare receiver: one fetch slot
        if deferred:
            if not a.save_path:
                out.err("error: deferred --sourceid slots need --save-path")
                return 2
            for lab in deferred:                      # shared default path: keep
                sp = (os.path.join(a.save_path, lab)  # fetched trees apart
                      if len(deferred) > 1 else a.save_path)
                slots.append(Slot(lab, sp))
        # --max-sources is a ceiling; --expect-sources only says who should show up. Expect without max (and no named
        # slots) = no ceiling: more slots are added as senders appear.
        if a.max_sources and max(len(slots), a.expect_sources) > a.max_sources:
            out.err(f"error: --max-sources {a.max_sources} is below the named slots or --expect-sources")
            return 2
        a.open_ended = bool(a.expect_sources and not a.max_sources and not ids and not (a.manifest or a.source))
        want = a.expect_sources if a.open_ended else a.max_sources
        if want > len(slots):                         # automatic slots, named when a sender's manifest arrives
            if not a.save_path:
                out.err("error: --max-sources / --expect-sources need --save-path")
                return 2
            for i in range(len(slots) + 1, want + 1):
                slots.append(Slot(f"auto{i}", a.save_path, auto=True))
        if a.expect_sources > len(slots):
            out.err(f"error: --expect-sources {a.expect_sources} is more than the {len(slots)} slot(s)")
            return 2
        eng = _engine_pick(a, out, [m_ for _, m_ in prebound])
        if eng:
            tmpd = tempfile.mkdtemp(prefix="udp_recv_")
            try:
                mfiles, sargs = {}, []
                if a.manifest or a.source:
                    mp = a.manifest
                    if not mp:
                        mp = os.path.join(tmpd, "implicit.mpk")
                        with open(mp, "wb") as fh:
                            fh.write(imp_raw)
                    mfiles["manifest"] = mp
                    sargs += ["--sourceid", "manifest", "--manisource", mp, a.save_path]
                for lab, (mp, root) in zip(ids, manis):
                    mfiles[lab] = mp
                    sargs += ["--sourceid", lab, "--manisource", mp, root]
                for lab in deferred if (a.sourceid and deferred) else []:
                    sargs += ["--sourceid", lab]
                run = EngineRun(eng, _engine_recv_argv(a, sargs, a.save_manifest or os.path.join(tmpd, "fetched.mpk")),
                                a, out, False, mfiles)
                rc = run.run()
            finally:
                shutil.rmtree(tmpd, ignore_errors=True)
            if rc is not None:
                return rc
        _FILES.cap = a.open_files
        return Receiver(slots, prebound, parse_listen(a.listen), a, out, policy).run()
    except (FileNotFoundError, ValueError, RuntimeError, OSError) as e:
        out.err(f"error: {e}")
        return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))
