#!/usr/bin/env python3
# manifest.py
"""
MANIFEST — full implementation per SPEC (LOCKED).

Convert a set of sources (files, directories, or both) into a manifest:
a byte-offset piece list with hashes. Pure content description. No notion
of transfer, peers, or protocol.

Modes:
  --source PATH...         build a manifest (--dest FILE|ram)
  --manisource MANI ROOT   re-hash ROOT and compare it with a manifest
  --torrent TORRENT ROOT   check ROOT against a BitTorrent v1, v2 or hybrid .torrent
The paths given to --manisource and --torrent may be wildcards (glob_expand.py
when it sits beside this file, else the built-in matching).

The manifest is the wire format: peers receive it to learn the piece
layout and how to verify each piece, so a received manifest is
untrusted input. Verification never imports code named by a manifest
unless the caller opts in (see _select_verify_mapping).

Roles:
  reader   — one thread, persistent file handles, sequential, credit-gated
  workers  — pool of N, hash-only, write 32 bytes into slots
  manager  — main thread, consumes piece buffers in order, feeds full hasher

window  — memory bound: how many piece buffers may exist at once.
          Derived from --max-inflight // piece_size. Independent of threads.
threads — CPU bound: how many hashers run concurrently.

Peak memory = window * piece_size, bounded by --max-inflight (default MAX_INFLIGHT_BYTES).
Stdout is the product: the msgpack payload (--dest ram) in build mode,
the verdict line(s) in verify mode. Everything else goes to stderr.
"""

from __future__ import annotations
import argparse
import ast
import concurrent.futures
import glob as _glob
import hashlib
import importlib
import os
import queue
import re
import shutil
import sys
import threading
import time
from dataclasses import dataclass
import mmap
import random
import tempfile
import json

try:
    import msgpack
except ImportError:
    sys.stderr.write(
        "manifest: msgpack required  (pip install msgpack)\n")
    sys.exit(1)


# ── constants ──────────────────────────────────────────────────────

FORMAT_VERSION = "1.0.1"
__version__    = "1.1.0"
MIN_PIECE_SIZE     = 4 * 1024
MAX_PIECE_SIZE     = 8 * 1024 * 1024
TARGET_PIECES      = 1500
MAX_INFLIGHT_BYTES = 128 * 1024 * 1024
PIECE_HASH_SIZE    = 32
FULL_HASH_SIZE     = 64
THREAD_MAX         = 64
THREAD_AUTO_CAP    = 8
HASH_MAP_MAX_BYTES = 2 * 1024 * 1024
DEFAULT_KEY        = b"MANIFESTO"

# ── friendly diagnostics ───────────────────────────────────────────

DIAGNOSTIC_HINTS = {

    # ═══════════════════════════════════════════════════════════════
    # CLI USAGE & ARGUMENT ERRORS (Exit code 2)
    # ═══════════════════════════════════════════════════════════════

    'no_sources': [
        "Houston, we do not have a target.",
        "Trying to start a car without a key?",
        "Ohno, you forgot a source.",
        "Huh, your first time trying to use this?",
        "-_-",
        ":/ I need stuff to chew on!",
        "No food for me?",
    ],
    'missing_dest': [
        "yo? where to??",
        "Where do I look for/save your manifest??",
        "-_-",
        ":// I need a place to write my report!",
    ],
    'mutually_exclusive': [
        "-_-",
        "Look, if you are having a bad day, just drink some water.",
        "Please be aware, I cannot simultaneously check a manifest that has not even been made.",
    ],
    'bad_manisource_syntax': [
        "-_-",
        "For your kind information, manifest is a log book of cargo, I NEED TO KNOW WHERE IT IS!",
        "Check if your keyboard is working.",
        "Check the paths you wrote, something went wrong.",
        "Houston we have aborted due to inconsistency.",
    ],
    'bad_size_format': [
        "Sorry, you only get a fixed syntax.",
        "No freedom of syntax :<",
        "Size value is not proper.",
    ],
    'bad_threads_format': [
        "Either you write a number, or auto. What did you write?",
        "What is this thread value!?!?! It is not properly written.",
    ],
    'threads_out_of_range': [
        "Houston, I have a limit. Please stay within it.",
        "O_O I have eyes on your syntax usage.",
        "Your CPU does not have this many threads.",
    ],
    'bad_key_format': [
        ":/ Unfortunately, something went wrong with hashing.",
        "Hmm, an error. Day is not going good huh.",
    ],
    'diskback_missing_dest': [
        "uh? Where do I put my data on disk?",
        "I need a location to backup my running information, no?",
    ],
    'diskback_bad_dir': [
        "I cannot write, check permissions or availability.",
        "A location that is not available, hopefully your day gets better.",
    ],

    # ═══════════════════════════════════════════════════════════════
    # SOURCE / WALK ERRORS (Exit code 1)
    # ═══════════════════════════════════════════════════════════════

    'source_missing': [
        # TODO: A provided source path or expanded glob doesn't exist.
    ],
    'trailing_slash_on_file': [
        # TODO: A file was passed with a trailing slash (e.g., 'video.mkv/').
    ],
    'duplicate_prefix': [
        # TODO: Two sources map to the same display prefix.
    ],
    'no_common_root': [
        # TODO: Sources span different drives (Windows) so no common parent exists.
    ],
    'permission_denied_dir': [
        # TODO: Warning. A directory was skipped due to PermissionError.
    ],
    'no_files_found': [
        # TODO: The walk completed but found 0 files (e.g., empty dir).
    ],

    # ═══════════════════════════════════════════════════════════════
    # HASHING & MAPPING ERRORS (Exit code 1)
    # ═══════════════════════════════════════════════════════════════

    'alg_not_found': [
        # TODO: The requested hash_alg is not builtin and not in a map file.
    ],
    'map_parse_error': [
        # TODO: A hash_map file has a syntax error (missing '=', etc.).
    ],
    'bad_hasher_object': [
        # TODO: A mapping function returned something without .update() or .digest().
    ],
    'wrong_digest_size': [
        # TODO: The hasher returned the wrong number of bytes (not 32 or 64).
    ],
    'cannot_read_file': [
        # TODO: A file became unreadable between the walk and the read (OSError).
    ],
    'stream_exhausted': [
        # TODO: The stream ran out of bytes before the last piece was filled.
    ],
    'cannot_write_dest': [
        # TODO: The destination file could not be written (disk full, permission).
    ],
    'msgpack_too_big': [
        # TODO: The piece array exceeds the msgpack 4 GiB limit.
    ],

    # ═══════════════════════════════════════════════════════════════
    # VERIFY MODE ERRORS (Exit code 1)
    # ═══════════════════════════════════════════════════════════════

    'verify_cannot_open': [
        # TODO: The manifest file itself cannot be opened.
    ],
    'verify_not_msgpack': [
        # TODO: The file opened but isn't valid msgpack.
    ],
    'verify_not_dict': [
        # TODO: The msgpack unpacked to an array or string instead of a map.
    ],
    'verify_missing_field': [
        # TODO: The manifest is missing a required top-level field.
    ],
    'verify_version_mismatch': [
        # TODO: format_version doesn't match FORMAT_VERSION.
    ],
    'verify_no_sources': [
        # TODO: The manifest has no 'sources' array.
    ],
    'verify_unsafe_prefix': [
        # TODO: A source prefix is absolute or contains '..' (path traversal).
    ],
    'verify_root_missing': [
        # TODO: The ROOT directory provided doesn't exist.
    ],
    'verify_source_missing': [
        # TODO: ROOT exists but doesn't contain the expected source folder.
    ],
    'verify_size_mismatch': [
        # TODO: Total byte size on disk differs from the manifest.
    ],
    'verify_piece_count_mismatch': [
        # TODO: Calculated piece_count differs from the manifest.
    ],
    'verify_file_count_mismatch': [
        # TODO: Number of files on disk differs from the manifest.
    ],
    'verify_path_mismatch': [
        # TODO: A file's path on disk doesn't match the manifest.
    ],
    'verify_file_size_mismatch': [
        # TODO: An individual file's size differs from the manifest.
    ],
    'verify_file_offset_mismatch': [
        # TODO: An individual file's offset differs from the manifest.
    ],
    'verify_bad_embedded_map': [
        # TODO: The manifest's embedded hash_map cannot be parsed.
    ],
    'verify_trust_refused': [
        # TODO: The manifest needs a custom algorithm but --trust-embedded-map is absent.
    ],
    'verify_hash_failed': [
        # TODO: The hashing pipeline threw an exception during verify.
    ],

    # ═══════════════════════════════════════════════════════════════
    # WARNINGS (Non-fatal, stderr)
    # ═══════════════════════════════════════════════════════════════

    'warn_max_inflight_ram': [
        # TODO: --max-inflight is > 50% of physical RAM.
    ],
    'warn_pieces_array_ram': [
        # TODO: piece_count * 32 is > 50% of physical RAM.
    ],
    'warn_workers_idle': [
        # TODO: threads > window, meaning some workers won't have a buffer.
    ],
    'warn_mmap_fallback': [
        # TODO: mmap failed on POSIX and fell back to eager allocation.
    ],
}

# ── terminal colors ────────────────────────────────────────────────

def _stderr_is_tty() -> bool:
    """The live progress bar redraws in place, so it needs a real tty."""
    return hasattr(sys.stderr, 'isatty') and sys.stderr.isatty()


_COLOURS = {'stdout': True, 'stderr': True}


def _stdout_color() -> bool:
    return _COLOURS['stdout']


def _stderr_color() -> bool:
    return _COLOURS['stderr']

class C:
    PURPLE      = "\x1b[38;2;170;0;255m"
    BOLD_PURPLE = "\x1b[1;38;2;170;0;255m"
    WHITE       = "\x1b[38;2;255;255;255m"
    GREY        = "\x1b[38;2;150;150;150m"
    DIM         = "\x1b[2;38;2;120;120;120m"
    GREEN       = "\x1b[1;38;2;0;220;100m"
    ORANGE      = "\x1b[1;38;2;255;165;0m"
    RED         = "\x1b[1;38;2;255;60;60m"
    RESET       = "\x1b[0m"

    @classmethod
    def disable(cls):
        for name in list(vars(cls)):
            if name.isupper() and isinstance(getattr(cls, name), str):
                setattr(cls, name, "")


_C_DEFAULTS = {k: v for k, v in vars(C).items()
               if k.isupper() and isinstance(v, str)}


def _configure_colours(args) -> None:
    """
    Decide colour on/off per stream.

    Precedence, lowest to highest:
      default (on)
        < NO_COLOR / FORCE_COLOR         (env vars)
          < --colours on|off             (both streams)
            < --colours-on/off STREAM    (named stream only)
    Within the last tier, --colours-on wins over --colours-off when both
    name the same stream.
    """
    on = {'stdout': True, 'stderr': True}

    # env vars: FORCE_COLOR beats NO_COLOR
    if os.environ.get('FORCE_COLOR'):
        on['stdout'] = on['stderr'] = True
    elif os.environ.get('NO_COLOR'):
        on['stdout'] = on['stderr'] = False

    # --colours on|off overrides env, if given
    if args.colours == 'on':
        on['stdout'] = on['stderr'] = True
    elif args.colours == 'off':
        on['stdout'] = on['stderr'] = False

    # per-stream flags override --colours
    for s in args.colours_off:
        if s == 'both':
            on['stdout'] = on['stderr'] = False
        else:
            on[s] = False
    for s in args.colours_on:
        if s == 'both':
            on['stdout'] = on['stderr'] = True
        else:
            on[s] = True

    _COLOURS.update(on)
    for k, v in _C_DEFAULTS.items():
        setattr(C, k, v if on['stderr'] else "")

# ── Warning Print Handler ─────────────────────────────────────────────

def _hint(key):
    msgs = DIAGNOSTIC_HINTS.get(key)
    if msgs:
        return random.choice(msgs)
    return None

def _err(msg, hint_key=None):
    sys.stderr.write(f"{C.RED}manifest: {msg}{C.RESET}\n")
    if hint_key:
        h = _hint(hint_key)
        if h:
            sys.stderr.write(f"{C.GREY}manifest: {h}{C.RESET}\n")
    sys.stderr.flush()

def _warn(msg, hint_key=None):
    sys.stderr.write(f"{C.ORANGE}manifest: {msg}{C.RESET}\n")
    if hint_key:
        h = _hint(hint_key)
        if h:
            sys.stderr.write(f"{C.GREY}manifest: {h}{C.RESET}\n")
    sys.stderr.flush()

# ── text conversion ────────────────────────────────────────────────

def _manifest_to_text(manifest):
    """Convert a msgpack manifest dict to a JSON-compatible dict."""
    m = dict(manifest)
    for k in ('salt', 'pieces', 'full_hash'):
        if k in m and isinstance(m[k], bytes):
            m[k] = m[k].hex()
    return json.dumps(m, indent=2)


def _text_to_manifest(text):
    """Convert a JSON text manifest back to a msgpack-compatible dict."""
    m = json.loads(text)
    for k in ('salt', 'pieces', 'full_hash'):
        if k in m and isinstance(m[k], str):
            try:
                m[k] = bytes.fromhex(m[k])
            except ValueError:
                raise ValueError(f"invalid hex in field '{k}'")
    return m

# ── counting semaphore ─────────────────────────────────────────────

class CountingSemaphore:
    """threading.Semaphore that reports live count on every change."""
    def __init__(self, n, on_change=None):
        self._sem  = threading.Semaphore(n)
        self._n    = n
        self._live = 0
        self._peak = 0
        self._lock = threading.Lock()
        self._cb   = on_change

    def acquire(self, timeout=None):
        if timeout is None:
            self._sem.acquire()
            ok = True
        else:
            ok = self._sem.acquire(timeout=timeout)
        if not ok:
            return False
        with self._lock:
            self._live += 1
            if self._live > self._peak:
                self._peak = self._live
            cb, live, n, peak = self._cb, self._live, self._n, self._peak
        if cb:
            cb(live, n, peak)
        return True

    def release(self):
        with self._lock:
            if self._live > 0:
                self._live -= 1
            cb, live, n, peak = self._cb, self._live, self._n, self._peak
        if cb:
            cb(live, n, peak)
        self._sem.release()


# ── buffer bank ────────────────────────────────────────────────────

class BufferBank:
    """
    P slots, slot_size bytes each. Ownership transfers on acquire/release.
    Slot token is the only reference; refcount = 1 by construction.
    """
    def __init__(self, n_slots, slot_size, on_change=None):
        self.n_slots   = n_slots
        self.slot_size = slot_size
        self.on_change = on_change
        self.peak      = 0
        self._free     = queue.Queue()
        for i in range(n_slots):
            self._free.put(i)
        self._lock = threading.Lock()
        self._init_storage()

    def _init_storage(self):
        raise NotImplementedError

    def view(self, slot, length):
        raise NotImplementedError

    def acquire(self, timeout=None):
        try:
            slot = self._free.get(timeout=timeout)
        except queue.Empty:
            return None
        self._note_change()
        return slot

    def release(self, slot):
        self._free.put(slot)
        self._note_change()

    def _note_change(self):
        live = self.n_slots - self._free.qsize()
        with self._lock:
            if live > self.peak:
                self.peak = live
            p = self.peak
        if self.on_change:
            self.on_change(live, self.n_slots, p)

    def close(self):
        pass


class MmapBank(BufferBank):
    """POSIX: one anonymous mmap. Physical pages back lazily on write."""
    def _init_storage(self):
        self._region = mmap.mmap(
            -1, self.n_slots * self.slot_size,
            access=mmap.ACCESS_WRITE)
        self._view = memoryview(self._region)

    def view(self, slot, length):
        off = slot * self.slot_size
        return self._view[off:off + length]

    def close(self):
        try:
            self._view.release()
        except Exception:
            pass
        try:
            self._region.close()
        except Exception:
            pass


class PyBank(BufferBank):
    """Non-POSIX: pre-allocated bytearray pool. One-time memset."""
    def _init_storage(self):
        self._slots = [bytearray(self.slot_size)
                       for _ in range(self.n_slots)]

    def view(self, slot, length):
        return memoryview(self._slots[slot])[:length]


def make_bank(n_slots, slot_size, on_change=None):
    if os.name == 'posix':
        try:
            return MmapBank(n_slots, slot_size, on_change=on_change)
        except Exception as e:
            _warn(f"mmap failed ({type(e).__name__}: {e}); falling back to eager "
                  f"allocation ({n_slots * slot_size / (1024 ** 3):.2f} GiB RSS)",
                  'warn_mmap_fallback')
    return PyBank(n_slots, slot_size, on_change=on_change)
      
# ── 3-line progress ────────────────────────────────────────────────

class Progress:
    N_LINES = 3

    def __init__(self, total_bytes: int, budget_bytes: int = 0,
                 piece_size: int = 0, enabled: bool = True):
        self.total      = total_bytes
        self.done       = 0
        self.budget     = budget_bytes
        self.piece_size = piece_size
        self.enabled    = enabled and total_bytes > 0
        self.lock       = threading.Lock()
        self.t0         = time.monotonic()
        self._last_done = 0
        self._last_t    = self.t0
        self._rate      = 0.0
        self._stop      = threading.Event()
        self._thread    = None
        self._first     = True
        self._file      = ""
        self._live_b    = 0
        self._max_b     = 1
        self._peak_b    = 0

    def add(self, n: int):
        with self.lock:
            self.done += n

    def set_file(self, path: str):
        with self.lock:
            self._file = path

    def set_buffers(self, live: int, cap: int, peak: int):
        with self.lock:
            self._live_b = live
            self._max_b  = cap
            self._peak_b = peak

    def start(self):
        if not self.enabled:
            return
        self._thread = threading.Thread(
            target=self._loop, daemon=True, name="progress")
        self._thread.start()

    def stop(self):
        if not self.enabled:
            return
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=0.5)
        sys.stderr.write(f"\x1b[{self.N_LINES - 1}A")
        for i in range(self.N_LINES):
            sys.stderr.write("\r\x1b[K")
            if i < self.N_LINES - 1:
                sys.stderr.write("\n")
        sys.stderr.write(f"\x1b[{self.N_LINES - 1}A\r\x1b[K")
        sys.stderr.flush()

    def _loop(self):
        while not self._stop.wait(0.12):
            self._render()

    def _render(self):
        """Redraw the three-line progress block in place; the shown rate is smoothed."""
        with self.lock:
            done, cur_f = self.done, self._file
            live_b, max_b, peak_b = self._live_b, self._max_b, self._peak_b

        now = time.monotonic()
        dt = now - self._last_t
        db = done - self._last_done
        if dt > 0 and db > 0:
            inst = db / dt
            self._rate = 0.7 * self._rate + 0.3 * inst if self._rate else inst
        self._last_done = done
        self._last_t    = now

        term_w = shutil.get_terminal_size((80, 24)).columns
        bar_w  = max(8, min(28, term_w - 66))
        frac   = min(1.0, done / self.total) if self.total else 1.0
        filled = int(round(frac * bar_w))
        bar    = "█" * filled + "░" * (bar_w - filled)

        if self._rate > 0 and done < self.total:
            eta = self._fmt_time((self.total - done) / self._rate)
        else:
            eta = "--:--"

        line1 = (
            f"{C.GREY}[{C.RESET}{C.BOLD_PURPLE}{bar}{C.RESET}{C.GREY}]{C.RESET}  "
            f"{C.WHITE}{frac*100:5.1f}%{C.RESET}  "
            f"{C.WHITE}{self._fmt_size(done):>10}{C.RESET}"
            f"{C.GREY}/{C.RESET}"
            f"{C.WHITE}{self._fmt_size(self.total):>10}{C.RESET}   "
            f"{C.BOLD_PURPLE}{self._fmt_rate(self._rate):>12}{C.RESET}   "
            f"{C.GREY}ETA {eta}{C.RESET}"
        )

        file_disp = self._shorten_left(cur_f or "—", max(10, term_w - 12))
        line2 = f"{C.GREY}reading{C.RESET}  {C.WHITE}{file_disp}{C.RESET}"

        ram_live = live_b * self.piece_size
        line3 = (
            f"{C.GREY}buffers{C.RESET}  "
            f"{C.WHITE}{live_b}/{max_b} live{C.RESET}  "
            f"{C.GREY}(peak {peak_b}){C.RESET}   "
            f"{C.GREY}RAM{C.RESET} {C.WHITE}{self._fmt_size(ram_live)}{C.RESET}   "
            f"{C.GREY}budget{C.RESET} {C.WHITE}{self._fmt_size(self.budget)}{C.RESET}"
        )

        out = []
        if self._first:
            self._first = False
        else:
            out.append(f"\x1b[{self.N_LINES - 1}A")
        for i, ln in enumerate((line1, line2, line3)):
            out.append("\r\x1b[K" + ln)
            if i < self.N_LINES - 1:
                out.append("\n")
        sys.stderr.write("".join(out))
        sys.stderr.flush()

    @staticmethod
    def _shorten_left(s, max_len):
        if len(s) <= max_len:
            return s
        if max_len < 5:
            return s[:max_len]
        return "…" + s[-(max_len - 1):]

    @staticmethod
    def _fmt_size(n):
        n = float(n)
        for unit in ('B', 'KiB', 'MiB', 'GiB', 'TiB'):
            if n < 1024:
                return f"{n:.1f} {unit}"
            n /= 1024
        return f"{n:.1f} PiB"

    @staticmethod
    def _fmt_rate(n):
        return Progress._fmt_size(n) + "/s"

    @staticmethod
    def _fmt_time(sec):
        if sec < 0 or sec > 360000:
            return "--:--"
        m, s = divmod(int(sec), 60)
        h, m = divmod(m, 60)
        return f"{h}:{m:02d}:{s:02d}" if h else f"{m:02d}:{s:02d}"


# ── piece size selection ───────────────────────────────────────────

def auto_piece_size(total_size: int) -> int:
    if total_size == 0:
        return MIN_PIECE_SIZE
    raw = -(-total_size // TARGET_PIECES)
    return max(MIN_PIECE_SIZE, min(MAX_PIECE_SIZE, raw))


def compute_window(piece_size: int, piece_count: int,
                   max_inflight: int) -> int:
    """
    Memory-bound: how many piece buffers may exist at once.
    Independent of thread count.
    """
    if piece_count <= 0:
        return 1
    queue_depth = max(1, max_inflight // piece_size)
    return max(1, min(queue_depth, piece_count))


# ── stream layout ──────────────────────────────────────────────────

@dataclass
class FileEntry:
    display: str
    real:    str
    size:    int
    offset:  int


@dataclass
class PieceLayout:
    files:       list
    size:        int
    piece_size:  int
    piece_count: int

    @classmethod
    def build(cls, files, piece_size=None):
        entries, offset = [], 0
        for display, real, size in files:
            entries.append(FileEntry(display, real, size, offset))
            offset += size
        size = offset
        if piece_size is None:
            piece_size = auto_piece_size(size)
        if piece_size <= 0:
            raise ValueError(f"piece_size must be positive: {piece_size}")
    
        # C3 check 2: offset monotonicity
        expected = 0
        for e in entries:
            if e.offset != expected:
                raise RuntimeError(
                    f"internal: offset drift at {e.display!r}: "
                    f"expected {expected}, got {e.offset}")
            expected += e.size
        if size != expected:
            raise RuntimeError(
                f"internal: size drift: layout says {size}, "
                f"sum says {expected}")
    
        piece_count = -(-size // piece_size) if size else 0
        return cls(entries, size, piece_size, piece_count)

    def piece_range(self, i):
        lo = i * self.piece_size
        hi = min(lo + self.piece_size, self.size)
        return lo, hi


# ── size parser ────────────────────────────────────────────────────

_SIZE_UNITS = {
    'k': 1024, 'kb': 1024, 'kib': 1024,
    'm': 1024**2, 'mb': 1024**2, 'mib': 1024**2,
    'g': 1024**3, 'gb': 1024**3, 'gib': 1024**3,
}
_ALLOWED_OPS = (ast.Add, ast.Sub, ast.Mult, ast.Div, ast.FloorDiv)


class _SizeParser(ast.NodeVisitor):
    def visit_Expression(self, node):  return self.visit(node.body)
    def visit_Constant(self, node):
        if isinstance(node.value, (int, float)):
            return node.value
        raise ValueError(f"non-numeric constant: {node.value!r}")
    def visit_Name(self, node):
        u = node.id.lower()
        if u in _SIZE_UNITS:
            return _SIZE_UNITS[u]
        raise ValueError(f"unknown unit: {node.id!r}")
    def visit_BinOp(self, node):
        if not isinstance(node.op, _ALLOWED_OPS):
            raise ValueError(
                f"operator not allowed: {type(node.op).__name__}")
        l, r = self.visit(node.left), self.visit(node.right)
        if isinstance(node.op, ast.Add):      return l + r
        if isinstance(node.op, ast.Sub):      return l - r
        if isinstance(node.op, ast.Mult):     return l * r
        if isinstance(node.op, ast.Div):      return l / r
        if isinstance(node.op, ast.FloorDiv): return l // r
    def visit_UnaryOp(self, node):
        if isinstance(node.op, ast.USub):  return -self.visit(node.operand)
        if isinstance(node.op, ast.UAdd):  return  self.visit(node.operand)
        raise ValueError(f"unary op not allowed: {type(node.op).__name__}")
    def generic_visit(self, node):
        raise ValueError(f"disallowed syntax: {type(node).__name__}")


_SIZE_SUFFIX_RE = re.compile(r'(\d+(?:\.\d+)?)\s*([kKmMgG][iI]?[bB]?)')


def parse_size(s) -> int:
    if isinstance(s, (int, float)):
        return int(s)
    t = str(s).strip()
    if not t:
        raise ValueError("empty size")
    def _sub(m):
        n, unit = m.group(1), m.group(2).lower()
        return f"({n} * {_SIZE_UNITS[unit]})"
    t = _SIZE_SUFFIX_RE.sub(_sub, t)
    try:
        val = _SizeParser().visit(ast.parse(t, mode='eval'))
    except (SyntaxError, ZeroDivisionError):
        raise ValueError(f"invalid size: {s!r}") from None
    if val < 0:
        raise ValueError(f"negative size: {s!r}")
    return int(val)


# ── auto thread detection (big.LITTLE aware) ──────────────────────

def _read_cpu_capacity():
    caps = []
    for path in sorted(_glob.glob(
            '/sys/devices/system/cpu/cpu*/cpu_capacity')):
        try:
            with open(path) as f:
                caps.append(int(f.read().strip()))
        except (OSError, ValueError):
            continue
    return caps if caps else None


def _read_max_freq():
    freqs = []
    for path in sorted(_glob.glob(
            '/sys/devices/system/cpu/cpu*/cpufreq/cpuinfo_max_freq')):
        try:
            with open(path) as f:
                freqs.append(int(f.read().strip()))
        except (OSError, ValueError):
            continue
    return freqs if freqs else None


def _fast_core_count(values, frac=0.7):
    if not values:
        return None
    top = max(values)
    thr = top * frac
    return max(1, sum(1 for v in values if v >= thr))

def _physical_ram_bytes():
    """Best-effort physical RAM size in bytes. None if undetectable."""
    try:
        return os.sysconf('SC_PHYS_PAGES') * os.sysconf('SC_PAGE_SIZE')
    except (ValueError, AttributeError, OSError):
        return None

def detect_auto_threads():
    caps = _read_cpu_capacity()
    if caps:
        n = _fast_core_count(caps)
        if n:
            return min(n, THREAD_AUTO_CAP)
    freqs = _read_max_freq()
    if freqs:
        n = _fast_core_count(freqs)
        if n:
            return min(n, THREAD_AUTO_CAP)
    ncpu = os.cpu_count() or 2
    return max(1, min(ncpu - 1, THREAD_AUTO_CAP))


def parse_threads(s):
    if isinstance(s, int):
        if not (1 <= s <= THREAD_MAX):
            raise ValueError(f"threads out of range: {s}")
        return s
    if s == 'auto':
        return detect_auto_threads()
    n = int(s)
    if not (1 <= n <= THREAD_MAX):
        raise ValueError(f"threads out of range: {n}")
    return n


# ── list splitter (depth-zero comma) ──────────────────────────────

def _split_depth_zero(s: str) -> list:
    out, cur, depth = [], [], 0
    in_str, str_ch = False, None
    i = 0
    while i < len(s):
        c = s[i]
        if in_str:
            if c == '\\' and i + 1 < len(s):
                cur.append(c); cur.append(s[i + 1]); i += 2; continue
            if c == str_ch:
                in_str = False
            cur.append(c)
        elif c in ('"', "'"):
            in_str, str_ch = True, c
            cur.append(c)
        elif c in '([':
            depth += 1; cur.append(c)
        elif c in ')]':
            depth -= 1; cur.append(c)
        elif c == ',' and depth == 0:
            out.append(''.join(cur).strip()); cur = []
        else:
            cur.append(c)
        i += 1
    if cur:
        out.append(''.join(cur).strip())
    return out

def _glob_expand(s: str) -> list:
    """Expand shell-style wildcards. If no match, return literal (so
    the walker can report it as missing)."""
    s = os.path.expanduser(s)
    if not any(c in s for c in '*?['):
        return [s]
    matches = _glob.glob(s)
    return matches if matches else [s]

def _expand_source_list(items):
    out = []
    for item in items:
        s = item.strip()
        if s.startswith('(') and s.endswith(')'):
            inner = s[1:-1].strip()
            if inner:
                for x in _split_depth_zero(inner):
                    if x:
                        out.extend(_glob_expand(x))
        else:
            out.extend(_glob_expand(s))
    return out


def _one_path(spec: str, what: str) -> str:
    """One path for --torrent / --manisource. cmd and PowerShell do not expand wildcards, so it is done here:
    with glob_expand.py when it sits beside this file (an existing name wins over reading [..] as a pattern),
    else with _glob_expand, so manifest.py copied on its own still works."""
    try:
        import glob_expand
    except ImportError:
        found = [spec] if os.path.exists(spec) else _glob_expand(spec)
        if len(found) != 1:
            raise ValueError(f"{what}: wildcard {spec!r} matched {len(found)} entries; need exactly 1")
        return found[0]
    return glob_expand.expand_one(spec, what)


# ── support parser ─────────────────────────────────────────────────

_SUPPORT_IMPORT_RE = re.compile(
    r'lib\.import\s*\[\s*PATH\s*:\s*"([^"]*)"\s*\]'
)


def parse_support(s):
    if s is None:
        return None, None
    s = s.strip()
    if not (s.startswith('(') and s.endswith(')')):
        raise ValueError(f"support must be parenthesized: {s!r}")
    inner = s[1:-1].strip()
    if not inner:
        return [], set()
    map_paths, allow = [], set()
    for item in _split_depth_zero(inner):
        if not item:
            continue
        m = _SUPPORT_IMPORT_RE.fullmatch(item)
        if m:
            map_paths.append(m.group(1))
        else:
            allow.add(item)
    return map_paths, allow


# ── diskback resolver ──────────────────────────────────────────────

def _resolve_diskback(threshold_arg, path_arg, dest_arg, in_verify):
    """
    Returns (threshold_bytes, scratch_dir), or (None, None) if unset.
    path '__dest__' = the directory of --dest (build mode, file dest only).
    Raises ValueError on a bad size or unusable directory.
    """
    if threshold_arg is None and path_arg is None:
        return None, None

    threshold = parse_size(threshold_arg)

    if not in_verify and (dest_arg is None or dest_arg == 'ram'):
        raise ValueError(
            "--hash-diskback needs a file --dest; with --dest ram the "
            "manifest streams to stdout and stays in memory")

    if path_arg == '__dest__':
        if in_verify:
            raise ValueError(
                "--hash-diskback __dest__ is not available in verify mode "
                "(no --dest); give a directory")
        scratch = os.path.dirname(os.path.abspath(dest_arg))
    else:
        scratch = path_arg

    if not os.path.isdir(scratch):
        hint = (" (did you mean the keyword __dest__?)"
                if path_arg.lower() in ('dest', 'manifest', '__dest__')
                else "")
        raise ValueError(
            f"--hash-diskback directory does not exist: {scratch!r}{hint}")
    if not os.access(scratch, os.W_OK):
        raise ValueError(
            f"--hash-diskback directory is not writable: {scratch!r}")
    return threshold, scratch


# ── hasher mapping ─────────────────────────────────────────────────

class Mapping:
    __slots__ = ('name', 'kind', 'call_path', 'decl', 'fn')
    def __init__(self, name, kind, call_path=None, decl=None, fn=None):
        self.name, self.kind = name, kind
        self.call_path, self.decl, self.fn = call_path, decl, fn


def _builtin_blake2b(key, digest_size):
    return hashlib.blake2b(key=key, digest_size=digest_size)


BUILTIN_MAPPINGS = {
    'blake2b': Mapping('blake2b', 'builtin', fn=_builtin_blake2b),
}


def parse_hash_map(text):
    out = {}
    for lineno, raw in enumerate(text.splitlines(), 1):
        line = raw.split('#', 1)[0].strip()
        if not line or line == '---':   # '---' = build_manifest separator
            continue
        if '=' not in line:
            raise ValueError(f"hash_map line {lineno}: no '='")
        name, rest = line.split('=', 1)
        name, rest = name.strip(), rest.strip()
        if ':' not in rest:
            raise ValueError(f"hash_map line {lineno}: no ':'")
        kind, spec = rest.split(':', 1)
        kind, spec = kind.strip(), spec.strip()
        if kind == 'call':
            out[name] = Mapping(name, 'call', call_path=spec)
        elif kind == 'decl':
            fields = {}
            for pair in spec.split(','):
                pair = pair.strip()
                if not pair:
                    continue
                if '=' not in pair:
                    raise ValueError(
                        f"hash_map line {lineno}: bad field {pair!r}")
                k, v = pair.split('=', 1)
                fields[k.strip()] = v.strip()
            for req in ('module', 'class'):
                if req not in fields:
                    raise ValueError(
                        f"hash_map line {lineno}: missing {req!r}")
            out[name] = Mapping(name, 'decl', decl=fields)
        else:
            raise ValueError(f"hash_map line {lineno}: unknown kind {kind!r}")
    return out


def load_hash_maps(map_paths):
    merged, texts = {}, []
    for path in map_paths:
        with open(path, 'rb') as fh:
            raw = fh.read()
        if len(raw) > HASH_MAP_MAX_BYTES:
            raise ValueError(f"hash_map > {HASH_MAP_MAX_BYTES} bytes: {path}")
        text = raw.decode('utf-8')
        texts.append(text)
        for name, mapping in parse_hash_map(text).items():
            merged[name] = mapping
    return merged, texts


def _resolve_dotted(path):
    mod_name, _, attr = path.rpartition('.')
    if not mod_name:
        raise ValueError(f"not a dotted path: {path!r}")
    mod = importlib.import_module(mod_name)
    return getattr(mod, attr)


class _FinalizeAdapter:
    __slots__ = ('_h', '_n')
    def __init__(self, h, n):
        self._h, self._n = h, n
    def update(self, data):  self._h.update(data)
    def digest(self):        return self._h.digest(length=self._n)


def build_hasher(mapping, key, digest_size):
    if mapping.kind == 'builtin':
        return mapping.fn(key=key, digest_size=digest_size)
    if mapping.kind == 'call':
        fn = _resolve_dotted(mapping.call_path)
        h = fn(key=key, digest_size=digest_size)
        if not (hasattr(h, 'update') and hasattr(h, 'digest')):
            raise TypeError(
                f"call mapping {mapping.name!r} did not return a "
                f"hasher with update/digest")
        return h
    if mapping.kind == 'decl':
        d = mapping.decl
        mod = importlib.import_module(d['module'])
        cls = getattr(mod, d['class'])
        kwargs = {}
        kp = d.get('key_param', 'key')
        if kp != 'none':
            kwargs[kp] = key
        size_at = d.get('size_at', 'finalize')
        if size_at == 'construct':
            kwargs['digest_size'] = digest_size
        h = cls(**kwargs)
        return _FinalizeAdapter(h, digest_size) if size_at == 'finalize' else h
    raise ValueError(f"unknown mapping kind: {mapping.kind!r}")


def _parse_key(s):
    if s is None:
        return DEFAULT_KEY
    s = s.strip()
    if s.startswith('0x'):
        s = s[2:]
    if len(s) % 2:
        raise ValueError(f"key hex must be even length: {s!r}")
    return bytes.fromhex(s)


def _resolve_mapping_set(hash_alg, support, map_texts_holder):
    map_paths, allow = parse_support(support)
    available = dict(BUILTIN_MAPPINGS)
    if map_paths:
        user_maps, texts = load_hash_maps(map_paths)
        map_texts_holder.extend(texts)
        available.update(user_maps)
    if allow is not None:
        if not allow and not map_paths:
            available = dict(BUILTIN_MAPPINGS)
        elif allow:
            missing = allow - set(available)
            if missing:
                raise ValueError(
                    f"support names not resolvable: {sorted(missing)}")
            available = {k: v for k, v in available.items() if k in allow}
    if hash_alg not in available:
        raise ValueError(
            f"hash_alg {hash_alg!r} not available; "
            f"supported: {sorted(available)}")
    return available[hash_alg]


def _select_verify_mapping(hash_alg, embedded_map, support=None,
                           trust_embedded=False):
    """
    Choose the hash mapping for verifying a manifest that may come from an
    untrusted peer. Raises ValueError (OSError for an unreadable map file).

    Code is imported only from definitions the VERIFIER controls: builtin
    mappings and local map files named by lib.import[PATH:...] in
    `support`. The manifest's embedded hash_map is inert data unless
    trust_embedded=True, and even then it can never shadow a builtin or a
    local definition. `support` names, if any, restrict the usable set.
    """
    if not isinstance(hash_alg, str) or not hash_alg:
        raise ValueError(f"invalid hash_alg {hash_alg!r}")
    map_paths, allow = parse_support(support)

    available = {}
    if embedded_map and trust_embedded:
        texts = (embedded_map if isinstance(embedded_map, list)
                 else [embedded_map])
        for t in texts:
            available.update(parse_hash_map(t))
    available.update(BUILTIN_MAPPINGS)              # builtin beats embedded
    if map_paths:
        local, _ = load_hash_maps(map_paths)
        available.update(local)                     # local beats everything

    if allow is not None:
        if not allow and not map_paths:
            available = dict(BUILTIN_MAPPINGS)
        elif allow:
            missing = allow - set(available)
            if missing:
                raise ValueError(
                    f"support names not resolvable: {sorted(missing)}")
            available = {k: v for k, v in available.items() if k in allow}

    if hash_alg not in available:
        hint = ""
        if embedded_map and not trust_embedded:
            hint = (" (the manifest embeds a hash_map, but code named by a "
                    "manifest is never imported by default; supply your own "
                    "definition via --support '(lib.import[PATH:\"map.txt\"])'"
                    " or opt in with --trust-embedded-map)")
        raise ValueError(
            f"hash_alg {hash_alg!r} not available; "
            f"available: {sorted(available)}{hint}")
    return available[hash_alg]


# ── source prefix dedup ────────────────────────────────────────────

def _dedup_sources(sources):
    kept, seen = [], []
    for src in sources:
        real = os.path.realpath(src)
        covered = False
        for k in seen:
            kb = k.rstrip('/')
            if real == kb or real.startswith(kb + '/'):
                covered = True
                break
        if not covered:
            kept.append(src)
            seen.append(real)
    return kept

def _common_parent_base(sources):
    """
    Highest common ancestor of the sources' parent directories.
    Sources may carry a trailing slash (directory marker) or not.
    Returns None if no common ancestor exists (Windows cross-drive).
    """
    parents = []
    for src in sources:
        s = src.rstrip('/\\') or os.sep
        parents.append(os.path.dirname(os.path.realpath(s)))
    if not parents:
        return os.sep
    try:
        return os.path.commonpath(parents)
    except ValueError:
        return None

# ── walk ───────────────────────────────────────────────────────────

def walk_sources(sources, follow_symlinks=True):
    """
    Returns (files, skipped, prefixes).
    files: [(display, real, size)] sorted UTF-8 byte-lex.
    skipped: list of PermissionError paths.
    prefixes: the display prefix assigned to each walked source.
    """
    files, visited, skipped = [], set(), []
    prefixes = []

    sources = _dedup_sources(sources)
    sources = sorted(sources, key=lambda s: os.path.realpath(
        s.rstrip('/\\') or os.sep))

    if not sources:
        return files, skipped, prefixes

    base = _common_parent_base(sources)
    if base is None:
        raise ValueError(
            "sources span multiple roots; "
            "cannot determine a common base directory")

    claimed_prefixes = set()
    claimed = set()

    for src in sources:
        is_dir = src.endswith('/') or src.endswith('\\')
        s = src.rstrip('/\\') or os.sep
        real = os.path.realpath(s)

        if real in visited:
            continue
        if not os.path.exists(real):
            raise ValueError(f"source does not exist: {src}")

        prefix = os.path.relpath(real, base)
        if prefix in claimed_prefixes:
            raise ValueError(
                f"two sources map to the same display prefix {prefix!r}; "
                f"rename one or pass a common parent via a distinct path")
        claimed_prefixes.add(prefix)
        prefixes.append(prefix)

        if os.path.isfile(real):
            if is_dir:
                raise ValueError(f"trailing slash on file: {src}")
            visited.add(real)
            files.append((prefix, real, os.path.getsize(real)))
            claimed.add(prefix)
        elif os.path.isdir(real):
            visited.add(real)
            _walk_dir(real, prefix, files, visited, claimed, skipped,
                      follow_symlinks)

    files.sort(key=lambda t: t[0].encode('utf-8'))

    # C3 check 1: no duplicate display paths
    for i in range(1, len(files)):
        if files[i][0] == files[i-1][0]:
            raise RuntimeError(
                f"internal: duplicate display path {files[i][0]!r}")

    return files, skipped, prefixes


def _walk_dir(root_real, prefix, out, visited, claimed, skipped,
              follow_symlinks):
    try:
        entries = sorted(os.scandir(root_real), key=lambda e: e.name)
    except PermissionError:
        skipped.append(root_real)
        return

    for entry in entries:
        is_symlink = entry.is_symlink()
        if is_symlink and not follow_symlinks:
            continue

        child_real = os.path.realpath(entry.path)
        if child_real in visited or not os.path.exists(child_real):
            continue

        if entry.is_file(follow_symlinks=True):
            name    = os.path.basename(child_real)      # empty files are listed too (size 0): the receivers create them
            display = f"{prefix}/{name}"
            if is_symlink and display in claimed:
                display = f"{prefix}/{entry.name}"
            if child_real in visited:
                continue
            visited.add(child_real)
            claimed.add(display)
            out.append((display, child_real, os.path.getsize(child_real)))

        elif entry.is_dir(follow_symlinks=True):
            name    = os.path.basename(child_real)
            display = f"{prefix}/{name}"
            if is_symlink and display in claimed:
                display = f"{prefix}/{entry.name}"
            if child_real in visited:
                continue
            visited.add(child_real)
            claimed.add(display)
            _walk_dir(child_real, display, out, visited, claimed, skipped,
                      follow_symlinks)


# ── persistent sequential piece reader ─────────────────────────────

def persistent_piece_reader(layout, bank, on_file=None, abort=None):
    files = layout.files
    if not files or layout.piece_count == 0:
        return

    f_idx, fh, f_pos = 0, None, 0
    current_real = None
    try:
        for i in range(layout.piece_count):
            lo, hi = layout.piece_range(i)
            want = hi - lo

            while True:
                if abort is not None and abort.is_set():
                    return
                slot = bank.acquire(timeout=0.1)
                if slot is not None:
                    break

            mv = bank.view(slot, want)
            got = 0
            try:
                while got < want:
                    while f_idx < len(files) and f_pos >= files[f_idx].size:
                        if fh is not None:
                            fh.close(); fh = None
                        f_idx += 1; f_pos = 0

                    if f_idx >= len(files):
                        raise RuntimeError(
                            f"stream exhausted at piece {i}, {got}/{want}")

                    f = files[f_idx]
                    if f.size == 0:
                        f_idx += 1
                        continue

                    if fh is None:
                        try:
                            fh = open(f.real, 'rb')
                        except OSError as e:
                            raise RuntimeError(
                                f"cannot read {f.real}: "
                                f"{e.strerror or e}") from None
                        if on_file is not None and f.real != current_real:
                            on_file(f.display)
                            current_real = f.real

                    try:
                        n = fh.readinto(mv[got:])
                    except OSError as e:
                        raise RuntimeError(
                            f"cannot read {f.real}: "
                            f"{e.strerror or e}") from None
                    if n == 0:
                        raise RuntimeError(
                            f"short read from {f.real}: "
                            f"wanted {want - got}, got 0")
                    got   += n
                    f_pos += n
            except Exception:
                bank.release(slot)
                raise

            yield i, slot, mv
    finally:
        if fh is not None:
            fh.close()


# ── disk-backed piece-hash array ───────────────────────────────────

_PIECES_CHUNK = PIECE_HASH_SIZE * 32768          # 1 MiB, multiple of 32
_HAS_PWRITE   = hasattr(os, 'pwrite') and hasattr(os, 'pread')


class _DiskPieces:
    """
    Piece-hash array backed by an anonymous temp file. Slice get/set only.
    Uses pread/pwrite (thread-safe, no shared offset) rather than mmap, so
    it also works on FUSE / shared storage where shared writable mmap can
    fail. The file is unlinked at creation, so a crash cannot leak it.
    """

    def __init__(self, nbytes, directory):
        self._n    = nbytes
        self._lock = threading.Lock()
        self._path = None
        fd, path = tempfile.mkstemp(prefix='manifest_pieces_',
                                    dir=directory)
        self._fd = fd
        try:
            os.unlink(path)
        except OSError:
            self._path = path                    # unlink on close instead
        try:
            os.ftruncate(fd, nbytes)
        except BaseException:
            self.close()
            raise

    def __len__(self):
        return self._n

    def __setitem__(self, sl, data):
        lo = sl.start
        mv = memoryview(data)
        if lo < 0 or lo + len(mv) > self._n:
            raise IndexError("piece array write out of range")
        off = 0
        while off < len(mv):
            if _HAS_PWRITE:
                off += os.pwrite(self._fd, mv[off:], lo + off)
            else:
                with self._lock:
                    os.lseek(self._fd, lo + off, os.SEEK_SET)
                    off += os.write(self._fd, mv[off:])

    def __getitem__(self, sl):
        lo, hi, _ = sl.indices(self._n)
        out = bytearray()
        while lo + len(out) < hi:
            want = hi - lo - len(out)
            if _HAS_PWRITE:
                b = os.pread(self._fd, want, lo + len(out))
            else:
                with self._lock:
                    os.lseek(self._fd, lo + len(out), os.SEEK_SET)
                    b = os.read(self._fd, want)
            if not b:
                raise OSError("piece array: unexpected EOF")
            out += b
        return bytes(out)

    def close(self):
        fd, self._fd = getattr(self, '_fd', None), None
        if fd is not None:
            try:
                os.close(fd)
            except OSError:
                pass
        if self._path is not None:
            try:
                os.unlink(self._path)
            except OSError:
                pass
            self._path = None


def _release(pieces):
    """Free a piece array if it holds resources (bytes/bytearray: no-op)."""
    c = getattr(pieces, 'close', None)
    if c is not None:
        c()


def _first_piece_mismatch(new, old):
    """Index of the first differing piece hash, or -1. Chunked, so a
    disk-backed array is never loaded whole."""
    mn = min(len(new), len(old))
    for base in range(0, mn, _PIECES_CHUNK):
        top = min(base + _PIECES_CHUNK, mn)
        a, b = new[base:top], old[base:top]
        if a != b:
            for j in range(0, len(a), PIECE_HASH_SIZE):
                if a[j:j + PIECE_HASH_SIZE] != b[j:j + PIECE_HASH_SIZE]:
                    return (base + j) // PIECE_HASH_SIZE
    return -1


# ── streaming pipeline ─────────────────────────────────────────────

def hash_stream(layout, mapping, key, hash_mode, threads,
                max_inflight=MAX_INFLIGHT_BYTES, progress=None,
                diskback_threshold=None, diskback_dir=None, trace=False):
    """
    reader thread → work_q → workers → done_q → manager (main).

    Buffer bank (window slots) is the pipeline gate; threads is CPU-only.
    max_workers = min(threads, window, piece_count).

    Returns (pieces, full_hash_bytes, window). pieces is bytes, or a
    _DiskPieces when the array exceeded diskback_threshold; the caller
    must _release() it.
    """
    piece_count = layout.piece_count
    byte_stream = (hash_mode == 'byte_stream')

    if piece_count == 0:
        h = build_hasher(mapping, key, FULL_HASH_SIZE)
        h.update(b"")
        return b"", h.digest(), 1

    window      = compute_window(layout.piece_size, piece_count,
                                 max_inflight)
    max_workers = max(1, min(threads, window, piece_count))

    pieces_bytes = piece_count * PIECE_HASH_SIZE
    use_disk = (diskback_dir is not None
                and diskback_threshold is not None
                and pieces_bytes > diskback_threshold)
    pieces = (_DiskPieces(pieces_bytes, diskback_dir) if use_disk
              else bytearray(pieces_bytes))
    work_q = queue.Queue()
    done_q = queue.Queue() if byte_stream else None
    errors = []
    abort  = threading.Event()

    def _on_change(live, cap, peak):
        if progress is not None:
            progress.set_buffers(live, cap, peak)

    bank = make_bank(window, layout.piece_size, on_change=_on_change)

    def reader_body():
        try:
            cb = progress.set_file if progress is not None else None
            for i, slot, mv in persistent_piece_reader(
                    layout, bank, on_file=cb, abort=abort):
                work_q.put((i, slot, mv))
                if progress is not None:
                    progress.add(mv.nbytes)
        except Exception as e:
            errors.append(e)
            abort.set()
        finally:
            for _ in range(max_workers):
                work_q.put(None)
            if abort.is_set() and byte_stream:
                done_q.put(None)

    def worker_body():
        while True:
            item = work_q.get()
            if item is None:
                return
            i, slot, mv = item
            if abort.is_set():
                bank.release(slot)
                continue
            try:
                h = build_hasher(mapping, key, PIECE_HASH_SIZE)
                h.update(mv)
                d = h.digest()
                if len(d) != PIECE_HASH_SIZE:
                    raise ValueError(
                        f"mapping {mapping.name!r} produced "
                        f"{len(d)}-byte piece digest, "
                        f"expected {PIECE_HASH_SIZE}")
                pieces[i * PIECE_HASH_SIZE:(i + 1) * PIECE_HASH_SIZE] = d
                if trace:
                    sys.stderr.write(f"[trace] worker finished piece {i}\n")
                    sys.stderr.flush()

                if byte_stream:
                    done_q.put((i, slot, mv))
                else:
                    bank.release(slot)
            except Exception as e:
                errors.append(e)
                abort.set()
                bank.release(slot)
                if byte_stream:
                    done_q.put(None)

    reader_thread = threading.Thread(target=reader_body, daemon=True)
    reader_thread.start()

    pool = concurrent.futures.ThreadPoolExecutor(max_workers=max_workers)
    abnormal = False
    full = None
    try:
        futures = [pool.submit(worker_body) for _ in range(max_workers)]

        if byte_stream:
            full_h   = build_hasher(mapping, key, FULL_HASH_SIZE)
            expected = 0
            held     = {}
            while expected < piece_count:
                try:
                    item = done_q.get(timeout=0.5)
                except queue.Empty:
                    if abort.is_set():
                        break
                    continue
                if item is None:
                    break
                i, slot, mv = item
                held[i] = (slot, mv)
                while expected in held:
                    s, b = held.pop(expected)
                    full_h.update(b)
                    bank.release(s)
                    expected += 1
            for f in futures:
                while True:
                    try:
                        f.result(timeout=0.5)
                        break
                    except concurrent.futures.TimeoutError:
                        continue
            if errors:
                raise errors[0]
            full = full_h.digest()
        else:
            for f in futures:
                while True:
                    try:
                        f.result(timeout=0.5)
                        break
                    except concurrent.futures.TimeoutError:
                        continue
            if errors:
                raise errors[0]
            fh = build_hasher(mapping, key, FULL_HASH_SIZE)
            for off in range(0, pieces_bytes, _PIECES_CHUNK):
                fh.update(pieces[off:off + _PIECES_CHUNK])
            full = fh.digest()
    except BaseException:
        abnormal = True
        abort.set()
        for _ in range(max_workers * 2):
            try:
                work_q.put_nowait(None)
            except Exception:
                pass
        if byte_stream:
            try:
                done_q.put_nowait(None)
            except Exception:
                pass
        raise
    finally:
        # disk-backed: wait for workers so none can write to a closed fd
        pool.shutdown(wait=(not abnormal) or use_disk)
        reader_thread.join(timeout=0.5)
        try:
            bank.close()
        except Exception:
            pass
        if abnormal:
            _release(pieces)

    if full is None or len(full) != FULL_HASH_SIZE:
        _release(pieces)
        raise ValueError(
            f"mapping {mapping.name!r} produced "
            f"{'no' if full is None else len(full)}-byte full digest, "
            f"expected {FULL_HASH_SIZE}")

    return (pieces if use_disk else bytes(pieces)), full, window


# ── manifest assembly ──────────────────────────────────────────────

def build_manifest(layout, pieces, full_hash, hash_alg, hash_mode,
                   salt, map_texts, source_prefixes):
    m = {
        "format_version": FORMAT_VERSION,
        "tool_version":   __version__,
        "sources":        list(source_prefixes),
        "files":       [
            {"path": f.display, "size": f.size, "offset": f.offset}
            for f in layout.files
        ],
        "size":        layout.size,
        "hash_alg":    hash_alg,
        "hash_mode":   hash_mode,
        "salt":        salt,
        "piece_size":  layout.piece_size,
        "piece_count": layout.piece_count,
        "pieces":      pieces,
        "full_hash":   full_hash,
    }
    if map_texts:
        m["hash_map"] = "\n---\n".join(map_texts)
    return m

def _bin_header(n):
    """msgpack bin header, same width choice as msgpack.packb."""
    if n < 0x100:
        return b'\xc4' + n.to_bytes(1, 'big')
    if n < 0x10000:
        return b'\xc5' + n.to_bytes(2, 'big')
    if n < 0x100000000:
        return b'\xc6' + n.to_bytes(4, 'big')
    raise ValueError("piece array exceeds msgpack bin32 limit (4 GiB)")


def _write_manifest(fh, manifest):
    """
    msgpack-encode manifest into binary file object fh. Output is
    byte-identical to msgpack.packb(manifest, use_bin_type=True); a
    disk-backed 'pieces' is streamed in chunks instead of loaded whole.
    """
    pieces = manifest.get('pieces')
    if isinstance(pieces, (bytes, bytearray)):
        fh.write(msgpack.packb(manifest, use_bin_type=True))
        return
    pk = msgpack.Packer(use_bin_type=True)
    fh.write(pk.pack_map_header(len(manifest)))
    for k, v in manifest.items():
        fh.write(pk.pack(k))
        if k == 'pieces':
            n = len(v)
            fh.write(_bin_header(n))
            for off in range(0, n, _PIECES_CHUNK):
                fh.write(v[off:off + _PIECES_CHUNK])
        else:
            fh.write(pk.pack(v))


# ── external verify API ────────────────────────────────────────────
#
# Thread-safe: every attribute set in __init__ is read-only after
# construction. Each verify() call allocates a fresh hasher, a fresh
# expected slice, a fresh actual digest. No shared mutable state.

_EMIT_PASS  = "\x1b[1;38;2;0;220;100m"
_EMIT_FAIL  = "\x1b[1;38;2;255;60;60m"
_EMIT_GREY  = "\x1b[38;2;150;150;150m"
_EMIT_RESET = "\x1b[0m"


def _paint(text, code):
    """Wrap text in an ANSI code only when stdout is colour-capable."""
    return f"{code}{text}{_EMIT_RESET}" if _stdout_color() else text


@dataclass
class VerifyResult:
    ok:            bool
    piece_number:  int
    expected:      bytes
    actual:        bytes


class Ext_Piece_Verifier:
    """
    Verify individual pieces against a manifest's piece hash array.

    Parameters
    ----------
    source : str | os.PathLike | bytes | dict
        Manifest path, msgpack bytes, or already-unpacked dict.
    output : 'int' | 'bool' | 'detail'
        Shape of the return value.
          'int'    -> 1 on match, 0 on mismatch       (default)
          'bool'   -> True / False
          'detail' -> VerifyResult(ok, piece_number, expected, actual)
    emit : None | 'stdout' | 'stderr' | 'both'
        Whether to write a line per verify call, and where.
          None      -> no output                      (default)
          'stdout'  -> product stream
          'stderr'  -> diagnostic stream
          'both'    -> both streams
    emit_on : 'fail' | 'all'
        When emit fires.
          'fail' -> only on mismatch                  (default)
          'all'  -> every call
    colours : bool
        Wrap emitted lines in ANSI colours.
          False -> plain text                         (default)
          True  -> PASS green, FAIL red
    support : None | str
        Same grammar as the CLI's --support. The only places hash code
        may come from: builtin mappings plus local map files named with
        lib.import[PATH:"..."]. Names restrict the usable set.
    trust_embedded_map : bool
        The manifest's embedded hash_map is NEVER executed unless True
        (default False): a manifest received from a peer is untrusted,
        and a hash_map can name arbitrary modules to import and call.
        Even when True it cannot shadow a builtin or a local mapping.

    Emitted line format (when emit is set):

        piece=<n> status=PASS|FAIL expected=<hex> actual=<hex>
        status=PASS|FAIL expected=<hex> actual=<hex>

    The 'piece=' field is present when the caller supplied a
    piece_number >= 0; it is omitted when piece_number < 0 (unknown
    index). Remaining field order is fixed. hex is lowercase, 64
    chars (32 bytes). Each line ends with a single '\\n'.

    Verify calls never raise for content mismatch. verify_at() raises
    IndexError if piece_number is outside [0, piece_count).
    """

    _VALID_OUTPUT  = frozenset(('int', 'bool', 'detail'))
    _VALID_EMIT    = frozenset(('stdout', 'stderr', 'both'))
    _VALID_EMIT_ON = frozenset(('fail', 'all'))

    def __init__(self, source,
                 output='int',
                 emit=None,
                 emit_on='fail',
                 colours=False,
                 support=None,
                 trust_embedded_map=False):

        if output not in self._VALID_OUTPUT:
            raise ValueError(
                f"Ext_Piece_Verifier: output must be one of "
                f"{sorted(self._VALID_OUTPUT)}; got {output!r}")
        if emit is not None and emit not in self._VALID_EMIT:
            raise ValueError(
                f"Ext_Piece_Verifier: emit must be None or one of "
                f"{sorted(self._VALID_EMIT)}; got {emit!r}")
        if emit_on not in self._VALID_EMIT_ON:
            raise ValueError(
                f"Ext_Piece_Verifier: emit_on must be one of "
                f"{sorted(self._VALID_EMIT_ON)}; got {emit_on!r}")

        if isinstance(source, dict):
            manifest = source
        elif isinstance(source, (bytes, bytearray, memoryview)):
            manifest = msgpack.unpackb(bytes(source), raw=False)
        elif isinstance(source, (str, os.PathLike)):
            with open(source, 'rb') as fh:
                manifest = msgpack.unpackb(fh.read(), raw=False)
        else:
            raise TypeError(
                f"Ext_Piece_Verifier: source must be path, bytes, "
                f"or dict; got {type(source).__name__}")

        hash_alg = manifest.get('hash_alg')
        if not hash_alg:
            raise ValueError(
                "Ext_Piece_Verifier: manifest missing 'hash_alg'")

        salt = manifest.get('salt') or b""

        if not isinstance(salt, (bytes, bytearray)):
            raise ValueError("Ext_Piece_Verifier: manifest salt is not bytes")

        try:
            self._mapping = _select_verify_mapping(
                hash_alg, manifest.get('hash_map'), support,
                trust_embedded_map)
        except (ValueError, OSError) as e:
            raise ValueError(f"Ext_Piece_Verifier: {e}") from None
        self._key         = bytes(salt)
        self._pieces      = manifest.get('pieces') or b""
        self._piece_count = manifest.get(
            'piece_count', len(self._pieces) // PIECE_HASH_SIZE)

        pc = self._piece_count
        if not isinstance(pc, int) or isinstance(pc, bool) or pc < 0:
            raise ValueError(
                f"Ext_Piece_Verifier: piece_count must be a "
                f"non-negative int; got {pc!r}")
        expected_bytes = pc * PIECE_HASH_SIZE
        if len(self._pieces) < expected_bytes:
            raise ValueError(
                f"Ext_Piece_Verifier: manifest declares piece_count="
                f"{pc} (needs {expected_bytes} bytes of "
                f"pieces) but 'pieces' is {len(self._pieces)} bytes")

        self._output  = output
        self._emit    = emit
        self._emit_on = emit_on
        self._colours = bool(colours)

    def verify(self, expected_hash, piece, piece_number=-1):
        """Verify piece against a caller-supplied expected digest."""
        return self._check(expected_hash, piece, piece_number)

    def verify_at(self, piece_number, piece):
        """
        Look up the expected digest from the manifest's 'pieces' array
        by index, then verify.
        """
        if piece_number < 0 or piece_number >= self._piece_count:
            raise IndexError(
                f"Ext_Piece_Verifier: piece_number {piece_number} "
                f"out of range [0, {self._piece_count})")
        lo = piece_number * PIECE_HASH_SIZE
        hi = lo + PIECE_HASH_SIZE
        expected = bytes(self._pieces[lo:hi])
        return self._check(expected, piece, piece_number)

    def _check(self, expected_hash, piece, piece_number):
        h = build_hasher(self._mapping, self._key, PIECE_HASH_SIZE)
        h.update(piece)
        actual = h.digest()
        ok = (actual == expected_hash)

        if self._emit is not None:
            if self._emit_on == 'all' or not ok:
                self._emit_line(ok, piece_number, expected_hash, actual)

        return self._shape(ok, piece_number, expected_hash, actual)

    def _emit_line(self, ok, piece_number, expected, actual):
        status = 'PASS' if ok else 'FAIL'
        if piece_number >= 0:
            body = (f"piece={piece_number} status={status} "
                    f"expected={expected.hex()} actual={actual.hex()}")
        else:
            body = (f"status={status} "
                    f"expected={expected.hex()} actual={actual.hex()}")
        if self._colours:
            colour = _EMIT_PASS if ok else _EMIT_FAIL
            body = f"{colour}{body}{_EMIT_RESET}"
        line = body + "\n"

        try:
            if self._emit in ('stdout', 'both'):
                sys.stdout.write(line)
                sys.stdout.flush()
            if self._emit in ('stderr', 'both'):
                sys.stderr.write(line)
                sys.stderr.flush()
        except (OSError, ValueError):
            # emit is best-effort; the return value is the product.
            # ValueError: write to a closed stream.
            pass

    def _shape(self, ok, piece_number, expected, actual):
        if self._output == 'int':
            return 1 if ok else 0
        if self._output == 'bool':
            return ok
        return VerifyResult(ok, piece_number, expected, actual)


# ── verify mode ────────────────────────────────────────────────────

def _verify_mode(manifest_path, root, ignore_version,
                 threads_arg, max_inflight_arg, quiet,
                 hash_diskback_arg=None, support=None,
                 trust_embedded_map=False, follow_symlinks=True,
                 trace=False):

    try:
        with open(manifest_path, 'rb') as fh:
            raw = fh.read()
    except OSError as e:
        _err(f"cannot open {manifest_path}: {e.strerror or e}", 'verify_cannot_open')
        return 1

    try:
        manifest = msgpack.unpackb(raw, raw=False)
    except Exception as e:
        _err(f"{manifest_path} is not a valid msgpack manifest: {e}", 'verify_not_msgpack')
        return 1

    if not isinstance(manifest, dict):
        _err(f"{manifest_path} is not a manifest map", 'verify_not_dict')
        return 1

    required = ('files', 'size', 'piece_size', 'piece_count',
                'hash_alg', 'hash_mode', 'salt', 'pieces', 'full_hash')
    for req in required:
        if req not in manifest:
            _err(f"{manifest_path} is missing required field {req!r}", 'verify_missing_field')
            return 1

    fmt_v = manifest.get('format_version')
    if fmt_v is None:
        if not ignore_version:
            _err("manifest has no format_version; pass --ignore-version to proceed", 'verify_version_mismatch')
            return 1
    elif fmt_v != FORMAT_VERSION:
        if not ignore_version:
            _err(f"manifest format_version {fmt_v!r} != tool {FORMAT_VERSION!r}; pass --ignore-version to proceed", 'verify_version_mismatch')
            return 1

    prefixes = manifest.get('sources')
    if prefixes is None:
        prefixes = sorted({f['path'].split('/', 1)[0] for f in manifest['files']})

    if not prefixes:
        _err(f"{manifest_path} contains no sources", 'verify_no_sources')
        return 1

    for prefix in prefixes:
        if (not isinstance(prefix, str) or not prefix
                or os.path.isabs(prefix) or prefix.startswith(('/', '\\'))
                or '..' in prefix.replace('\\', '/').split('/')):
            _err(f"{manifest_path}: unsafe source prefix {prefix!r}", 'verify_unsafe_prefix')
            return 1

    if not os.path.exists(root):
        _err(f"verify: root {root!r} does not exist", 'verify_root_missing')
        return 1

    sources = []
    for prefix in prefixes:
        cand = os.path.join(root, prefix)
        if not os.path.exists(cand):
            alt = os.path.join(os.sep, prefix)
            hint = ""
            if alt != cand and os.path.exists(alt):
                hint = f" (try ROOT={os.sep!r})"
            _err(f"verify: root {root!r} does not contain expected source {prefix!r}{hint}", 'verify_source_missing')
            return 1
        sources.append(cand)

    try:
        files, skipped, _ = walk_sources(sources, follow_symlinks=follow_symlinks)
    except Exception as e:
        _err(f"verify: walk failed: {e}", 'verify_hash_failed')
        return 1

    if skipped:
        _warn(f"verify: skipped {len(skipped)} unreadable directories", 'permission_denied_dir')

    layout = PieceLayout.build(files, manifest['piece_size'])
    if layout.size != manifest['size']:
        _err(f"verify: size mismatch: expected {manifest['size']:,}, found {layout.size:,}", 'verify_size_mismatch')
        return 1
    if layout.piece_count != manifest['piece_count']:
        _err(f"verify: piece_count mismatch: expected {manifest['piece_count']}, found {layout.piece_count}", 'verify_piece_count_mismatch')
        return 1

    mfiles = manifest['files']
    if len(mfiles) != len(layout.files):
        _err(f"verify: file count mismatch: expected {len(mfiles)}, found {len(layout.files)}", 'verify_file_count_mismatch')
        return 1

    for i, (lf, mf) in enumerate(zip(layout.files, mfiles)):
        if lf.display != mf['path']:
            _err(f"verify: file[{i}] path mismatch: expected {mf['path']!r}, found {lf.display!r}", 'verify_path_mismatch')
            return 1
        if lf.size != mf['size']:
            _err(f"verify: file[{i}] {lf.display!r} size mismatch: expected {mf['size']}, found {lf.size}", 'verify_file_size_mismatch')
            return 1
        if lf.offset != mf['offset']:
            _err(f"verify: file[{i}] {lf.display!r} offset mismatch: expected {mf['offset']}, found {lf.offset}", 'verify_file_offset_mismatch')
            return 1

    hash_alg = manifest['hash_alg']
    salt     = manifest.get('salt') or b""
    if not isinstance(salt, (bytes, bytearray)):
        _err("verify: manifest salt is not bytes", 'verify_missing_field')
        return 1

    try:
        mapping = _select_verify_mapping(hash_alg, manifest.get('hash_map'), support, trust_embedded_map)
    except (ValueError, OSError) as e:
        msg = str(e)
        hint = 'map_parse_error' if 'hash_map' in msg else 'verify_trust_refused'
        _err(f"verify: {msg}", hint)
        return 1

    try:
        max_inflight = (parse_size(max_inflight_arg) if max_inflight_arg else MAX_INFLIGHT_BYTES)
    except ValueError as e:
        _err(str(e), 'bad_size_format')
        return 1
    if max_inflight < MIN_PIECE_SIZE:
        _err(f"max_inflight below {MIN_PIECE_SIZE}: {max_inflight}", 'bad_size_format')
        return 1

    _phys = _physical_ram_bytes()
    if _phys is not None and max_inflight > _phys // 2:
        _warn(f"max_inflight {Progress._fmt_size(max_inflight)} exceeds half of physical RAM ({Progress._fmt_size(_phys)}); process may be OOM-killed during the run", 'warn_max_inflight_ram')

    pieces_bytes = layout.piece_count * PIECE_HASH_SIZE
    try:
        diskback_threshold, diskback_dir = _resolve_diskback(
            hash_diskback_arg[0] if hash_diskback_arg else None,
            hash_diskback_arg[1] if hash_diskback_arg else None,
            None, in_verify=True)
    except ValueError as e:
        _err(str(e), 'diskback_bad_dir')
        return 1

    if diskback_dir is not None and pieces_bytes > diskback_threshold:
        _warn(f"piece hashes array will be file-backed ({Progress._fmt_size(pieces_bytes)})")
    elif _phys is not None and pieces_bytes > _phys // 2:
        _warn(f"piece hashes array will be {Progress._fmt_size(pieces_bytes)} ({layout.piece_count:,} x 32 B), exceeds half of physical RAM ({Progress._fmt_size(_phys)})", 'warn_pieces_array_ram')

    try:
        threads_n = parse_threads(threads_arg)
    except ValueError as e:
        msg = str(e)
        hint = 'threads_out_of_range' if 'out of range' in msg else 'bad_threads_format'
        _err(msg, hint)
        return 1

    window = compute_window(layout.piece_size, layout.piece_count or 1, max_inflight)

    def _hdr(label, value):
        sys.stderr.write(f"{C.GREY}{label:<14}{C.RESET}{C.WHITE}{value}{C.RESET}\n")

    if not quiet:
        _hdr("verify",       manifest_path)
        _hdr("root",         root)
        _hdr("files",        f"{len(layout.files):,}")
        _hdr("size",         f"{Progress._fmt_size(layout.size)}  ({layout.size:,} bytes)")
        _hdr("piece_size",   f"{Progress._fmt_size(layout.piece_size)}")
        _hdr("piece_count",  f"{layout.piece_count:,}")
        _hdr("threads",      f"{threads_n}")
        _hdr("window",       f"{window}")
        _hdr("hash_alg",     f"{C.PURPLE}{hash_alg}{C.RESET}{C.WHITE}")
        _hdr("hash_mode",    manifest['hash_mode'])
        _hdr("format",       f"{fmt_v or '(none)'}")
        sys.stderr.write("\n")
        sys.stderr.flush()

    progress = Progress(
        total_bytes=layout.size,
        budget_bytes=window * layout.piece_size,
        piece_size=layout.piece_size,
        enabled=not quiet and _stderr_is_tty(),
    )
    progress.start()

    t0 = time.monotonic()
    try:
        new_pieces, new_full, _ = hash_stream(
            layout, mapping, salt, manifest['hash_mode'], threads_n,
            max_inflight=max_inflight, progress=progress,
            diskback_threshold=diskback_threshold,
            diskback_dir=diskback_dir,
            trace=trace)
    except KeyboardInterrupt:
        progress.stop()
        raise
    except Exception as e:
        progress.stop()
        _err(f"verify: hash failed: {e}", 'verify_hash_failed')
        return 1
    progress.stop()
    dt = time.monotonic() - t0

    if not quiet:
        mib = layout.size / (1024 * 1024)
        rate = mib / dt if dt > 0 else 0
        sys.stderr.write(f"{C.GREY}hashing wall:  {C.WHITE}{dt:.2f} s  ({rate:.1f} MiB/s){C.RESET}\n")

    old_pieces = manifest['pieces']
    old_full   = manifest['full_hash']

    try:
        bad_idx = _first_piece_mismatch(new_pieces, old_pieces)
        pieces_differ = (bad_idx >= 0 or len(new_pieces) != len(old_pieces))
        new_hex = ""
        if bad_idx >= 0:
            lo = bad_idx * PIECE_HASH_SIZE
            new_hex = new_pieces[lo:lo + PIECE_HASH_SIZE].hex()
    finally:
        _release(new_pieces)

    if pieces_differ:
        head = "verify: piece hashes MISMATCH"
        if bad_idx >= 0:
            head += f" at index {bad_idx}"
        out = _paint(head, _EMIT_FAIL) + "\n"
        if bad_idx >= 0:
            lo = bad_idx * PIECE_HASH_SIZE
            hi = lo + PIECE_HASH_SIZE
            out += (
                _paint(f"  manifest: {old_pieces[lo:hi].hex()}", _EMIT_GREY) + "\n"
                + _paint(f"  actual:   {new_hex}", _EMIT_GREY) + "\n")
        sys.stdout.write(out)
        sys.stdout.flush()
        return 1

    if new_full != old_full:
        sys.stdout.write(
            _paint("verify: full_hash MISMATCH", _EMIT_FAIL) + "\n"
            + _paint(f"  manifest: {old_full.hex()}", _EMIT_GREY) + "\n"
            + _paint(f"  actual:   {new_full.hex()}", _EMIT_GREY) + "\n")
        sys.stdout.flush()
        return 1

    sys.stdout.write(_paint("verify: PASS", _EMIT_PASS) + "\n")
    sys.stdout.flush()
    return 0


# ── BitTorrent verification (v2: BEP 52, v1: BEP 3) ───────────────────────────
# Separate from the manifest format: a v2 torrent hashes every file on its own
# (16 KiB SHA-256 leaves, merkle tree padded with zero hashes) and pieces never
# span files, so it cannot be mapped onto one concatenated piece stream.
# The .torrent is untrusted input: bounded bencode, path components checked.

_BT_BLOCK = 16384
_BT_MAX_DEPTH = 32


def _bdecode(data: bytes):
    """Strict bencode decoder (dict keys stay bytes). Raises ValueError."""
    n = len(data)
    pos = 0

    def num(end_ch):
        nonlocal pos
        end = data.find(end_ch, pos)
        if end < 0:
            raise ValueError("unterminated number")
        s = data[pos:end]
        if not re.fullmatch(rb'-?(0|[1-9][0-9]*)', s) or s == b'-0':
            raise ValueError(f"bad number {s[:20]!r}")
        pos = end + 1
        return int(s)

    def parse(depth):
        nonlocal pos
        if depth > _BT_MAX_DEPTH:
            raise ValueError("nesting too deep")
        if pos >= n:
            raise ValueError("unexpected end of data")
        c = data[pos:pos + 1]
        if c == b'i':
            pos += 1
            return num(b'e')
        if c == b'l':
            pos += 1
            out = []
            while data[pos:pos + 1] != b'e':
                out.append(parse(depth + 1))
            pos += 1
            return out
        if c == b'd':
            pos += 1
            out = {}
            while data[pos:pos + 1] != b'e':
                k = parse(depth + 1)
                if not isinstance(k, bytes):
                    raise ValueError("dict key is not a string")
                out[k] = parse(depth + 1)
            pos += 1
            return out
        if c.isdigit():
            ln = num(b':')
            if ln < 0 or pos + ln > n:
                raise ValueError("string runs past the end")
            s = data[pos:pos + ln]
            pos += ln
            return s
        raise ValueError(f"unexpected byte {c!r} at {pos}")

    v = parse(0)
    if pos != n:
        raise ValueError("trailing data after the torrent")
    return v


def _bt_pow2ceil(x: int) -> int:
    return 1 << max(0, (x - 1).bit_length())


def _bt_merkle(hashes, width, zero_leaf):
    """Root of a binary tree over `hashes`, padded with `zero_leaf` up to `width` (a power of two)."""
    layer = list(hashes) + [zero_leaf] * (width - len(hashes))
    while len(layer) > 1:
        layer = [hashlib.sha256(layer[i] + layer[i + 1]).digest() for i in range(0, len(layer), 2)]
    return layer[0]


_BT_Z0 = b'\x00' * 32


def _bt_data_root(data: bytes, width: int) -> bytes:
    leaves = [hashlib.sha256(data[i:i + _BT_BLOCK]).digest() for i in range(0, len(data), _BT_BLOCK)]
    return _bt_merkle(leaves, width, _BT_Z0)


def _bt_safe_part(b: bytes):
    s = b.decode('utf-8', 'surrogateescape')
    if s in ('', '.', '..') or any(ch in s for ch in ('/', '\\', '\0')):
        raise ValueError(f"unsafe path component {s!r}")
    return s


def _bt_walk(node, path, out, depth=0):
    if depth > _BT_MAX_DEPTH:
        raise ValueError("file tree too deep")
    for k, v in node.items():
        if not isinstance(v, dict):
            raise ValueError("file tree entry is not a dict")
        if k == b'':
            out.append((path, v))
        else:
            _bt_walk(v, path + (_bt_safe_part(k),), out, depth + 1)


def _bt_check_file(path, length, proot, layer, piece_len, ex, max_pending, prog):
    """-> (status, detail, bad_piece_indexes). status: OK FAIL MISSING SIZE SHORT NOTFILE."""
    try:
        st = os.stat(path)
    except OSError:
        return 'MISSING', '', []
    if not os.path.isfile(path):
        return 'NOTFILE', '', []
    if st.st_size != length:
        return 'SIZE', f"expected {length:,} bytes, found {st.st_size:,}", []
    if length == 0:
        return 'OK', '', []
    prog.set_file(path)
    piece_blocks = piece_len // _BT_BLOCK
    bad = []
    with open(path, 'rb') as f:
        if length <= piece_len:
            data = f.read(length)
            prog.add(len(data))
            if len(data) != length:
                return 'SHORT', '', []
            width = _bt_pow2ceil(-(-length // _BT_BLOCK))
            return ('OK', '', []) if _bt_data_root(data, width) == proot else ('FAIL', '', [0])
        npieces = -(-length // piece_len)
        pending = []
        def drain_one():
            i, fut = pending.pop(0)
            if fut.result() != layer[i * 32:(i + 1) * 32]:
                bad.append(i)
        for i in range(npieces):
            want = min(piece_len, length - i * piece_len)
            data = f.read(want)
            prog.add(len(data))
            if len(data) != want:
                for _ in range(len(pending)):
                    drain_one()
                return 'SHORT', f"file ended in piece {i}", bad
            pending.append((i, ex.submit(_bt_data_root, data, piece_blocks)))
            prog.set_buffers(len(pending), max_pending, max(prog._peak_b, len(pending)))
            if len(pending) >= max_pending:
                drain_one()
        while pending:
            drain_one()
    return ('OK', '', []) if not bad else ('FAIL', '', bad)


def _bt_budget(max_inflight_arg, piece_len, npieces):
    """--max-inflight for a torrent check -> (bytes, window = pieces that may be in RAM at once). ValueError if bad."""
    max_inflight = parse_size(max_inflight_arg) if max_inflight_arg else MAX_INFLIGHT_BYTES
    if max_inflight < MIN_PIECE_SIZE:
        raise ValueError(f"max_inflight below {MIN_PIECE_SIZE}: {max_inflight}")
    return max_inflight, compute_window(piece_len, npieces, max_inflight)


def _verify_torrent(torrent_path, root, threads_arg, quiet, max_inflight_arg=None):
    """Verify files under ROOT against a .torrent: v2 / hybrid here (BEP 52), v1-only in _verify_torrent_v1."""
    try:
        with open(torrent_path, 'rb') as fh:
            raw = fh.read(64 << 20)
            if fh.read(1):
                _err(f"{torrent_path} is larger than 64 MiB: not a torrent")
                return 1
    except OSError as e:
        _err(f"cannot open {torrent_path}: {e.strerror or e}")
        return 1
    try:
        meta = _bdecode(raw)
        info = meta[b'info']
        if info.get(b'meta version') != 2:               # no v2 data: check the v1 SHA-1 pieces instead
            return _verify_torrent_v1(torrent_path, root, info, threads_arg, quiet, max_inflight_arg)
        piece_len = info[b'piece length']
        if (not isinstance(piece_len, int) or piece_len < _BT_BLOCK
                or piece_len & (piece_len - 1)):
            raise ValueError(f"bad piece length {piece_len!r}")
        name = _bt_safe_part(info[b'name'])
        entries = []
        _bt_walk(info[b'file tree'], (), entries)
        layers = meta.get(b'piece layers', {})
        files = []
        for parts, leaf in entries:
            length = leaf[b'length']
            if not isinstance(length, int) or length < 0:
                raise ValueError("bad file length")
            proot = leaf.get(b'pieces root', b'')
            if length > 0 and len(proot) != 32:
                raise ValueError(f"file {'/'.join(parts)!r}: missing or bad 'pieces root'")
            files.append((parts, length, proot))
        files.sort(key=lambda t: t[0])
    except (KeyError, TypeError, ValueError, AttributeError) as e:
        _err(f"{torrent_path} is not a valid v2 torrent: {e}")
        return 1

    try:
        threads_n = parse_threads(threads_arg)
        max_inflight, window = _bt_budget(max_inflight_arg, piece_len, sum(-(-l // piece_len) for _, l, _ in files))
    except ValueError as e:
        _err(str(e))
        return 2
    workers = min(threads_n, window)

    single = len(files) == 1 and files[0][0] == (name,)
    base = root
    if not single:
        cand = os.path.join(root, name)
        base = cand if os.path.isdir(cand) else root     # ROOT may already be the content folder

    ph = (piece_len // _BT_BLOCK).bit_length() - 1
    zero_piece = _BT_Z0
    for _ in range(ph):
        zero_piece = hashlib.sha256(zero_piece + zero_piece).digest()

    # the torrent must agree with itself before any data is read
    problems = []
    layer_of = {}
    for parts, length, proot in files:
        if length > piece_len:
            layer = layers.get(proot) if isinstance(layers, dict) else None
            npieces = -(-length // piece_len)
            if not isinstance(layer, bytes) or len(layer) != 32 * npieces:
                problems.append((parts, "piece layer missing or the wrong size"))
                continue
            hs = [layer[i:i + 32] for i in range(0, len(layer), 32)]
            if _bt_merkle(hs, _bt_pow2ceil(npieces), zero_piece) != proot:
                problems.append((parts, "piece layer does not hash to 'pieces root' (corrupt torrent)"))
                continue
            layer_of[proot] = layer
    bad_files = {p for p, _ in problems}

    total = sum(l for p, l, _ in files if p not in bad_files)
    if not quiet:
        def _hdr(label, value):
            sys.stderr.write(f"{C.GREY}{label:<14}{C.RESET}{C.WHITE}{value}{C.RESET}\n")
        _hdr("verify", torrent_path)
        _hdr("torrent", f"BitTorrent v2 ({'hybrid' if b'files' in info or b'length' in info else 'pure v2'}), name {name!r}")
        _hdr("root", base)
        _hdr("files", f"{len(files):,}")
        _hdr("size", f"{Progress._fmt_size(total)}  ({total:,} bytes)")
        _hdr("piece_size", Progress._fmt_size(piece_len))
        _hdr("threads", f"{threads_n}")
        _hdr("max_inflight", f"{Progress._fmt_size(max_inflight)}")
        _hdr("window", f"{window}")
        _hdr("workers", f"{workers}")
        _hdr("peak_buffers", f"{Progress._fmt_size(window * piece_len)}")
        _hdr("hash_alg", f"{C.PURPLE}sha256 (merkle, 16 KiB leaves){C.RESET}")

    prog = Progress(total, window * piece_len, piece_len, enabled=not quiet)
    results = []
    t0 = time.monotonic()
    ex = concurrent.futures.ThreadPoolExecutor(max_workers=workers)
    try:
        if not quiet:
            prog.start()
        for parts, length, proot in files:
            if parts in bad_files:
                continue
            fpath = os.path.join(base, name) if single else os.path.join(base, *parts)
            results.append((parts, length, _bt_check_file(
                fpath, length, proot, layer_of.get(proot), piece_len, ex, window, prog)))
    except KeyboardInterrupt:
        ex.shutdown(wait=False, cancel_futures=True)
        if not quiet:
            prog.stop()
        _err("interrupted")
        return 130
    finally:
        ex.shutdown(wait=True, cancel_futures=True)
        if not quiet:
            prog.stop()
    elapsed = time.monotonic() - t0

    return _bt_report(problems, results, len(files), total, elapsed)


def _bt_report(problems, results, nfiles, total, elapsed):
    """Print the bad files and the verdict (v1 and v2). Exit code: 0 only if every file matched."""
    n_ok = 0
    n_bad = len(problems)
    for parts, why in problems:
        sys.stdout.write(f"{C.RED}TORRENT{C.RESET} {'/'.join(parts)}  {why}\n")
    for parts, length, (status, detail, bad) in results:
        if status == 'OK':
            n_ok += 1
            continue
        n_bad += 1
        extra = detail
        if bad:
            shown = ','.join(str(i) for i in bad[:8]) + (f",... (+{len(bad) - 8})" if len(bad) > 8 else '')
            extra = f"{len(bad)} bad piece(s): {shown}"
        sys.stdout.write(f"{C.RED}{status:<7}{C.RESET} {'/'.join(parts)}  {extra}\n")
    sys.stdout.flush()
    verdict = f"{C.GREEN}PASS{C.RESET}" if n_bad == 0 else f"{C.RED}FAIL{C.RESET}"
    rate = total / elapsed / (1 << 20) if elapsed > 0 else 0.0
    sys.stderr.write(f"{C.GREY}result{C.RESET}        {verdict}  {C.WHITE}{n_ok:,} ok, {n_bad:,} bad"
                     f" of {nfiles:,} files  ({elapsed:.1f} s, {rate:,.0f} MiB/s){C.RESET}\n")
    return 0 if n_bad == 0 else 1


def _verify_torrent_v1(torrent_path, root, info, threads_arg, quiet, max_inflight_arg=None):
    """v1 (BEP 3): SHA-1 pieces run across file borders, so a piece that touches a missing or wrong-size file cannot
    be checked, and the good files sharing it are reported UNCHECKED. BEP 47 pad files count as zeros."""
    try:
        piece_len, pieces = info[b'piece length'], info[b'pieces']
        if not isinstance(piece_len, int) or piece_len <= 0 or not isinstance(pieces, bytes) or len(pieces) % 20:
            raise ValueError("bad 'piece length' or 'pieces'")
        name = _bt_safe_part(info[b'name'])
        single = b'files' not in info
        files = []                                      # (parts, length, is_pad), in torrent order
        for ent in ([{b'length': info[b'length'], b'path': [info[b'name']]}] if single else info[b'files']):
            length, parts = ent[b'length'], tuple(_bt_safe_part(x) for x in ent[b'path'])
            if not isinstance(length, int) or length < 0 or not parts:
                raise ValueError("bad file entry")
            files.append((parts, length, b'p' in ent.get(b'attr', b'')))
        if len(pieces) // 20 != -(-sum(l for _, l, _ in files) // piece_len):
            raise ValueError("piece count does not match the file sizes")
    except (KeyError, TypeError, ValueError, AttributeError) as e:
        _err(f"{torrent_path} is not a valid v1 torrent: {e}")
        return 1
    try:
        threads_n = parse_threads(threads_arg)
        max_inflight, window = _bt_budget(max_inflight_arg, piece_len, len(pieces) // 20)
    except ValueError as e:
        _err(str(e))
        return 2
    workers = min(threads_n, window)

    base = root
    if not single:
        cand = os.path.join(root, name)
        base = cand if os.path.isdir(cand) else root     # ROOT may already be the content folder

    paths, status = [], {}                               # status: file index -> (code, detail)
    for i, (parts, length, pad) in enumerate(files):
        path = os.path.join(base, *parts)
        paths.append(path)
        if pad:
            continue
        try:
            st = os.stat(path)
        except OSError:
            status[i] = ('MISSING', '')
            continue
        if not os.path.isfile(path):
            status[i] = ('NOTFILE', '')
        elif st.st_size != length:
            status[i] = ('SIZE', f"expected {length:,} bytes, found {st.st_size:,}")

    total = sum(l for i, (_, l, pad) in enumerate(files) if not pad and i not in status)
    if not quiet:
        def _hdr(label, value):
            sys.stderr.write(f"{C.GREY}{label:<14}{C.RESET}{C.WHITE}{value}{C.RESET}\n")
        _hdr("verify", torrent_path)
        _hdr("torrent", f"BitTorrent v1, name {name!r}")
        _hdr("root", base)
        _hdr("files", f"{sum(not pad for _, _, pad in files):,}")
        _hdr("size", f"{Progress._fmt_size(total)}  ({total:,} bytes)")
        _hdr("piece_size", Progress._fmt_size(piece_len))
        _hdr("threads", f"{threads_n}")
        _hdr("max_inflight", f"{Progress._fmt_size(max_inflight)}")
        _hdr("window", f"{window}")
        _hdr("workers", f"{workers}")
        _hdr("peak_buffers", f"{Progress._fmt_size(window * piece_len)}")
        _hdr("hash_alg", f"{C.PURPLE}sha1 (v1 pieces){C.RESET}")

    bad, unchecked = {}, {}                              # file index -> piece numbers
    buf, touched, poisoned, index = bytearray(), [], False, 0
    pending, peak = [], 0
    prog = Progress(total, window * piece_len, piece_len, enabled=not quiet)
    t0 = time.monotonic()
    ex = concurrent.futures.ThreadPoolExecutor(max_workers=workers)

    def drain_one():
        i, users, fut = pending.pop(0)
        if fut.result() != pieces[i * 20:(i + 1) * 20]:
            for u in users:
                bad.setdefault(u, []).append(i)

    def close_piece():
        nonlocal buf, touched, poisoned, index, peak
        if poisoned:
            for u in touched:
                unchecked.setdefault(u, []).append(index)
        else:
            pending.append((index, touched, ex.submit(lambda d: hashlib.sha1(d).digest(), buf)))
            peak = max(peak, len(pending))
            prog.set_buffers(len(pending), window, peak)
            if len(pending) >= window:                   # the next piece needs a free buffer
                drain_one()
        buf, touched, poisoned, index = bytearray(), [], False, index + 1

    fill = 0                                             # bytes of the current piece accounted for
    try:
        if not quiet:
            prog.start()
        for i, (parts, length, pad) in enumerate(files):
            fh = None
            if not pad and i not in status and length:
                try:
                    fh = open(paths[i], 'rb')
                    prog.set_file(paths[i])
                except OSError as e:
                    status[i] = ('MISSING', e.strerror or str(e))
            left = length
            while left:
                want = min(left, piece_len - fill)
                if not pad:
                    touched.append(i)
                if pad:
                    buf += bytes(want)
                elif fh is None:
                    poisoned = True
                else:
                    data = fh.read(want)
                    prog.add(len(data))
                    buf += data
                    if len(data) != want:                # the file shrank while we read it
                        status[i] = ('SHORT', f"file ended in piece {index}")
                        poisoned = True
                        fh.close()
                        fh = None
                left -= want
                fill += want
                if fill == piece_len:
                    close_piece()
                    fill = 0
            if fh:
                fh.close()
        if fill:
            close_piece()
        while pending:
            drain_one()
    except KeyboardInterrupt:
        ex.shutdown(wait=False, cancel_futures=True)
        _err("interrupted")
        return 130
    finally:
        ex.shutdown(wait=True, cancel_futures=True)
        if not quiet:
            prog.stop()

    results = []
    for i, (parts, length, pad) in enumerate(files):
        if pad:
            continue
        if i in status:
            results.append((parts, length, (*status[i], [])))
        elif i in bad:
            results.append((parts, length, ('FAIL', '', bad[i])))
        elif i in unchecked:
            why = f"{len(unchecked[i])} piece(s) shared with a missing or wrong-size file"
            results.append((parts, length, ('UNCHECKED', why, [])))
        else:
            results.append((parts, length, ('OK', '', [])))
    return _bt_report([], results, len(results), total, time.monotonic() - t0)


def _non_flag(s):
    if s.startswith('-'):
        raise argparse.ArgumentTypeError(
            f"value cannot start with '-': {s!r} "
            f"(missing ROOT?)")
    return s

# ── CLI ────────────────────────────────────────────────────────────

def _main(argv):
    p = argparse.ArgumentParser(
        prog='manifest.py',
        usage=("manifest.py --source PATH... --dest FILE|ram [options]\n"
               "       manifest.py --manisource MANIFEST ROOT [options]\n"
               "       manifest.py --torrent TORRENT ROOT [options]"),
        description=(
            "Build or verify a manifest: a byte-offset piece list with a "
            "hash per piece plus a full hash.\n\n"
            "The manifest is the wire format. A received manifest is "
            "untrusted input (see --trust-embedded-map)."
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "EXAMPLES\n"
            "  Build and verify:\n"
            "    manifest.py --source a.txt b.txt dir/ --dest out.mpk\n"
            "    manifest.py --manisource out.mpk /data\n"
            "\n"
            "  Use RAM for the manifest (pipeable):\n"
            "    manifest.py --source dir/ --dest ram > out.mpk\n"
            "\n"
            "  Spill piece hashes to disk if they exceed 64 MiB:\n"
            "    manifest.py --source dir/ --dest out.mpk \\\n"
            "        --hash-diskback 64MiB __dest__\n"
            "\n"
            "  Dump a binary manifest to JSON, or pack it back:\n"
            "    manifest.py --dump out.mpk --dest out.json\n"
            "    manifest.py --pack out.json --dest out.mpk\n"
            "\n"
            "  Verify with machine-readable output:\n"
            "    manifest.py --manisource out.mpk /data --quiet --colours off\n"
            "\n"
            "SIZES: 4096 | 4K | 4KiB | 4 MiB | '4 * 1024 * 1024'\n"
            "  Units K/M/G; operators + - * / //."
        ),
    )

    g = p.add_argument_group("build")
    g.add_argument('--source', nargs='+', action='extend', default=[],
                   metavar='PATH',
                   help="Files/directories to include. Repeatable. Accepts "
                        "globs, ~, and (a, b, c) lists. Trailing / marks a "
                        "directory. Missing paths are an error.")
    g.add_argument('--dest', default=None, metavar='FILE|ram',
                   help="Output manifest file (overwritten), or 'ram' to write "
                        "to stdout. Required unless --manisource is used.")
    g.add_argument('--piece-size', default=None, metavar='SIZE',
                   help="Piece size (default: total / 1500, clamped 4K..8M).")
    g.add_argument('--hash-alg', default='blake2b', metavar='NAME',
                   help="Hash algorithm (default: blake2b). Custom names require --support.")
    g.add_argument('--hash-mode', default='byte_stream',
                   choices=['byte_stream', 'hash(hash)'],
                   metavar='byte_stream|hash(hash)',
                   help="How full_hash is built (quote 'hash(hash)').")
    g.add_argument('--key', default=None, metavar='HEX',
                   help="Salt for hashing (hex bytes). Default: MANIFESTO.")
    g.add_argument('--no-follow-symlinks', action='store_true',
                   help="Skip symlinks instead of following them.")

    g = p.add_argument_group("verify")
    g.add_argument('--manisource', nargs=2, default=None,
                   type=_non_flag, metavar=('MANIFEST', 'ROOT'),
                   help="Re-hash ROOT and compare against MANIFEST.")
    g.add_argument('--torrent', nargs=2, default=None,
                   type=_non_flag, metavar=('TORRENT', 'ROOT'),
                   help="Verify ROOT against a BitTorrent v1, v2 or hybrid .torrent. "
                        "ROOT contains the torrent's folder (or file). Uses --threads and --quiet.")
    g.add_argument('--ignore-version', action='store_true',
                   help="Skip the format_version check.")
    g.add_argument('--trust-embedded-map', action='store_true',
                   help="Allow the manifest to import custom hash modules. "
                        "DANGEROUS: only use on manifests you trust.")

    g = p.add_argument_group("hashing / resources")
    g.add_argument('--support', default=None, metavar='(...)',
                   help="Load custom hash maps: () | (a,b) | (lib.import[PATH:\"f\"], a)")
    g.add_argument('--threads', default='auto', metavar='N|auto',
                   help="Hashing threads, 1..64 (default: auto, max 8).")
    g.add_argument('--max-inflight', default=None, metavar='SIZE',
                   help="Max memory for piece buffers (default 128MiB).")
    g.add_argument('--hash-diskback', nargs=2, default=None,
                   metavar=('SIZE', 'PATH'),
                   help="Spill piece-hash array to disk if > SIZE. PATH is a "
                        "directory, or __dest__ to use --dest's directory.")

    g = p.add_argument_group("convert")
    g.add_argument('--dump', default=None, metavar='MPK',
                   help="Print a binary .mpk manifest as readable JSON.")
    g.add_argument('--pack', default=None, metavar='TXT',
                   help="Build a binary .mpk from a JSON manifest.")

    g = p.add_argument_group("output / diagnostics")
    g.add_argument('--quiet', action='store_true',
                   help="No header, progress, or timing. Verdict is unaffected.")
    g.add_argument('--x', action='store_true',
                   help="Trace every worker piece to stderr (like bash -x).")
    g.add_argument('--colours', '--colors', choices=['on', 'off'],
                   default=None, metavar='on|off',
                   help="Colour for both streams (default: on). Overrides env vars.")
    g.add_argument('--colours-on', '--colors-on',
                   nargs='+', choices=['stdout', 'stderr', 'both'],
                   default=[], metavar='STREAM',
                   help="Force colour on for specific stream(s).")
    g.add_argument('--colours-off', '--colors-off',
                   nargs='+', choices=['stdout', 'stderr', 'both'],
                   default=[], metavar='STREAM',
                   help="Force colour off for specific stream(s).")
    g.add_argument('--version', action='version',
                   version=f'manifest.py {__version__} (format {FORMAT_VERSION})')

    args = p.parse_args(argv[1:])
    _configure_colours(args)

    if args.dump:
        try:
            with open(args.dump, 'rb') as f:
                m = msgpack.unpackb(f.read(), raw=False)
        except Exception as e:
            _err(f"cannot read manifest {args.dump}: {e}", 'verify_not_msgpack')
            return 1

        text = _manifest_to_text(m)

        if args.dest and args.dest != 'ram':
            with open(args.dest, 'w') as f:
                f.write(text)
            if not args.quiet:
                sys.stderr.write(f"{C.GREY}wrote {C.WHITE}{len(text):,}{C.RESET}{C.GREY} bytes to {C.WHITE}{args.dest}{C.RESET}\n")
        else:
            sys.stdout.write(text + "\n")
        return 0

    if args.pack:
        try:
            with open(args.pack, 'r') as f:
                text = f.read()
            m = _text_to_manifest(text)
        except Exception as e:
            _err(f"cannot read text manifest {args.pack}: {e}", 'verify_not_msgpack')
            return 1

        packed = msgpack.packb(m, use_bin_type=True)

        if not args.dest or args.dest == 'ram':
            sys.stdout.buffer.write(packed)
            sys.stdout.buffer.flush()
        else:
            with open(args.dest, 'wb') as f:
                f.write(packed)
            if not args.quiet:
                sys.stderr.write(f"{C.GREY}wrote {C.WHITE}{len(packed):,}{C.RESET}{C.GREY} bytes to {C.WHITE}{args.dest}{C.RESET}\n")
        return 0

    if args.torrent:
        if args.source or args.manisource:
            _err("--torrent cannot be combined with --source or --manisource", 'mutually_exclusive')
            return 2
        try:
            torrent, root = _one_path(args.torrent[0], "TORRENT"), _one_path(args.torrent[1], "ROOT")
        except ValueError as e:
            _err(str(e))
            return 2
        return _verify_torrent(torrent, root, args.threads, args.quiet, args.max_inflight)

    if args.manisource:
        try:
            args.manisource = [_one_path(args.manisource[0], "MANIFEST"), _one_path(args.manisource[1], "ROOT")]
        except ValueError as e:
            _err(str(e))
            return 2
        if args.source:
            _err("--manisource and --source are mutually exclusive", 'mutually_exclusive')
            return 2
        if any(v.startswith('-') for v in args.manisource):
            _err(f"--manisource expects MANIFEST ROOT; got {args.manisource!r}", 'bad_manisource_syntax')
            return 2
        manifest_path, root = args.manisource
        return _verify_mode(
            manifest_path=manifest_path,
            root=root,
            ignore_version=args.ignore_version,
            threads_arg=args.threads,
            max_inflight_arg=args.max_inflight,
            quiet=args.quiet,
            hash_diskback_arg=args.hash_diskback,
            support=args.support,
            trust_embedded_map=args.trust_embedded_map,
            follow_symlinks=not args.no_follow_symlinks,
            trace=args.x
        )

    if not args.dest:
        _err("--dest is required (or use --manisource for verify mode)", 'missing_dest')
        return 2

    sources = _expand_source_list(args.source)
    if not sources:
        _err("no sources", 'no_sources')
        return 2

    try:
        key = _parse_key(args.key)
    except ValueError as e:
        _err(str(e), 'bad_key_format')
        return 2

    map_texts = []
    try:
        mapping = _resolve_mapping_set(args.hash_alg, args.support, map_texts)
    except ValueError as e:
        msg = str(e)
        hint = 'map_parse_error' if 'hash_map' in msg else 'alg_not_found'
        _err(msg, hint)
        return 2

    try:
        files, skipped, source_prefixes = walk_sources(
            sources, follow_symlinks=not args.no_follow_symlinks)
    except (ValueError, OSError) as e:
        msg = str(e)
        hint = None
        if 'source does not exist' in msg: hint = 'source_missing'
        elif 'trailing slash on file' in msg: hint = 'trailing_slash_on_file'
        elif 'same display prefix' in msg: hint = 'duplicate_prefix'
        elif 'multiple roots' in msg: hint = 'no_common_root'
        _err(msg, hint)
        return 1

    if skipped:
        _warn(f"skipped {len(skipped)} unreadable director{'y' if len(skipped) == 1 else 'ies'} (permission denied)", 'permission_denied_dir')
        for pth in skipped[:5]:
            sys.stderr.write(f"{C.GREY}  {pth}{C.RESET}\n")
        if len(skipped) > 5:
            sys.stderr.write(f"{C.GREY}  ... ({len(skipped) - 5} more){C.RESET}\n")

    if not files:
        _err("no files", 'no_files_found')
        return 1

    try:
        piece_size = parse_size(args.piece_size) if args.piece_size else None
    except ValueError as e:
        _err(str(e), 'bad_size_format')
        return 2
    if piece_size is not None:
        if piece_size < MIN_PIECE_SIZE:
            _err(f"piece_size below {MIN_PIECE_SIZE}: {piece_size}", 'bad_size_format')
            return 2
        if piece_size > MAX_PIECE_SIZE:
            _warn(f"piece_size {piece_size:,} exceeds {MAX_PIECE_SIZE:,}")

    try:
        threads_n = parse_threads(args.threads)
    except ValueError as e:
        msg = str(e)
        hint = 'threads_out_of_range' if 'out of range' in msg else 'bad_threads_format'
        _err(msg, hint)
        return 2

    try:
        max_inflight = (parse_size(args.max_inflight) if args.max_inflight else MAX_INFLIGHT_BYTES)
    except ValueError as e:
        _err(str(e), 'bad_size_format')
        return 2
    if max_inflight < MIN_PIECE_SIZE:
        _err(f"max_inflight below {MIN_PIECE_SIZE}: {max_inflight}", 'bad_size_format')
        return 2

    _phys = _physical_ram_bytes()
    if _phys is not None and max_inflight > _phys // 2:
        _warn(f"max_inflight {Progress._fmt_size(max_inflight)} exceeds half of physical RAM ({Progress._fmt_size(_phys)}); process may be OOM-killed during the run", 'warn_max_inflight_ram')

    layout = PieceLayout.build(files, piece_size)

    pieces_bytes = layout.piece_count * PIECE_HASH_SIZE
    try:
        diskback_threshold, diskback_dir = _resolve_diskback(
            args.hash_diskback[0] if args.hash_diskback else None,
            args.hash_diskback[1] if args.hash_diskback else None,
            args.dest, in_verify=False)
    except ValueError as e:
        msg = str(e)
        hint = 'diskback_missing_dest' if 'needs a file --dest' in msg else 'diskback_bad_dir'
        _err(msg, hint)
        return 2

    if diskback_dir is not None and pieces_bytes > diskback_threshold:
        _warn(f"piece hashes array will be file-backed ({Progress._fmt_size(pieces_bytes)})")
    elif _phys is not None and pieces_bytes > _phys // 2:
        _warn(f"piece hashes array will be {Progress._fmt_size(pieces_bytes)} ({layout.piece_count:,} x 32 B), exceeds half of physical RAM ({Progress._fmt_size(_phys)})", 'warn_pieces_array_ram')

    window = compute_window(layout.piece_size, layout.piece_count or 1, max_inflight)
    max_workers = max(1, min(threads_n, window, layout.piece_count or 1))
    budget = window * layout.piece_size

    if threads_n > window and window < layout.piece_count:
        _warn(f"threads={threads_n} but max_inflight={Progress._fmt_size(max_inflight)} allows window={window}; {threads_n - window} worker(s) will idle", 'warn_workers_idle')

    def _hdr(label, value):
        sys.stderr.write(f"{C.GREY}{label:<14}{C.RESET}{C.WHITE}{value}{C.RESET}\n")

    if not args.quiet:
        _hdr("files",        f"{len(layout.files):,}")
        _hdr("size",         f"{Progress._fmt_size(layout.size)}  ({layout.size:,} bytes)")
        _hdr("piece_size",   f"{Progress._fmt_size(layout.piece_size)}  ({layout.piece_size:,} bytes)")
        _hdr("piece_count",  f"{layout.piece_count:,}")
        _hdr("threads",      f"{threads_n}")
        _hdr("max_inflight", f"{Progress._fmt_size(max_inflight)}")
        _hdr("window",       f"{window}")
        _hdr("workers",      f"{max_workers}")
        _hdr("peak_buffers", f"{Progress._fmt_size(budget)}")
        _hdr("hash_alg",     f"{C.PURPLE}{args.hash_alg}{C.RESET}{C.WHITE}")
        _hdr("hash_mode",    f"{args.hash_mode}")
        _hdr("dest",         f"{args.dest}")
        sys.stderr.write("\n")
        sys.stderr.flush()

    progress = Progress(
        total_bytes=layout.size,
        budget_bytes=budget,
        piece_size=layout.piece_size,
        enabled=not args.quiet and _stderr_is_tty(),
    )
    progress.start()

    t0 = time.monotonic()
    try:
        pieces, full_hash, _win = hash_stream(
            layout, mapping, key, args.hash_mode, threads_n,
            max_inflight=max_inflight,
            progress=progress,
            diskback_threshold=diskback_threshold,
            diskback_dir=diskback_dir,
            trace=args.x
        )
    except KeyboardInterrupt:
        progress.stop()
        raise
    except Exception as e:
        progress.stop()
        msg = str(e)
        hint = None
        if 'cannot read' in msg: hint = 'cannot_read_file'
        elif 'stream exhausted' in msg: hint = 'stream_exhausted'
        elif 'byte piece digest' in msg: hint = 'wrong_digest_size'
        elif 'hash_alg' in msg or 'dotted path' in msg: hint = 'alg_not_found'
        _err(msg, hint)
        return 1
    progress.stop()
    dt = time.monotonic() - t0

    if not args.quiet:
        mib  = layout.size / (1024 * 1024)
        rate = mib / dt if dt > 0 else 0
        sys.stderr.write(f"{C.GREY}hashing wall:  {C.WHITE}{dt:.2f} s  ({rate:.1f} MiB/s){C.RESET}\n")
        sys.stderr.write(f"{C.GREY}full_hash:     {C.GREEN}{full_hash.hex()}{C.RESET}\n")
        sys.stderr.flush()

    manifest = build_manifest(
        layout, pieces, full_hash,
        args.hash_alg, args.hash_mode,
        salt=key, map_texts=map_texts,
        source_prefixes=source_prefixes,
    )

    try:
        if args.dest == 'ram':
            _write_manifest(sys.stdout.buffer, manifest)
            sys.stdout.buffer.flush()
        else:
            with open(args.dest, 'wb') as fh:
                _write_manifest(fh, manifest)
                nbytes = fh.tell()
            if not args.quiet:
                sys.stderr.write(f"{C.GREY}wrote {C.WHITE}{nbytes:,}{C.RESET}{C.GREY} bytes to {C.WHITE}{args.dest}{C.RESET}\n")
                sys.stderr.flush()
    except (OSError, ValueError) as e:
        msg = str(e)
        hint = 'msgpack_too_big' if 'msgpack bin32 limit' in msg else 'cannot_write_dest'
        _err(msg, hint)
        return 1
    finally:
        _release(pieces)

    return 0


if __name__ == '__main__':
    try:
        sys.exit(_main(sys.argv))
    except KeyboardInterrupt:
        sys.stderr.write(f"\n{C.GREY}manifest: interrupted{C.RESET}\n")
        sys.stderr.flush()
        os._exit(130)
