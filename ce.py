#!/usr/bin/env python3
"""
Advanced Archive & Folder-Split Tool

Features
────────
  Archive  : ZIP & 7z creation with volume splitting, encryption, resume,
             logging, checksums, extraction, native 7z.exe integration,
             and dry-run volume preview.
  Split    : OS-merge-friendly folder splitting with multi-threaded copy,
             per-part SHA-256 manifests, resume support, and Windows
             long-path support.
  Level    : Compression level for deflate/LZMA2, either a named preset
             (low, low-medium, medium, medium-high, high) or any exact
             number 1-9.  CLI: -l/--level.  Ignored with -m store.
  Verify   : Validate a split part folder against its checksums.sha256, an archive (all volumes)
             against its .sha256 files, or anything against a SHA256SUMS file; optional integrity
             test of the archive itself (zip / 7z CRCs). create and extract can do it for you (--verify).
  GUI      : Tkinter front-end lives in ce_gui.py.

Volume mode creates standalone .partXXX.7z archives enabling
sequential extract-then-delete to minimise peak disk usage.
"""
import os, sys, re, time, glob, shutil, fnmatch, hashlib
import argparse, logging, zipfile, platform, random, zlib
import threading, getpass, json, subprocess, tempfile, itertools
from collections import deque
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import IO, Callable, List, Optional, Set, Tuple

# ── Optional deps ─────────────────────────────────────────────────────────────
try:
    import py7zr;      HAS_7Z      = True
except ImportError:    HAS_7Z      = False

try:
    import pyminizip;  HAS_MINIZIP = True
except ImportError:    HAS_MINIZIP = False

try:
    import pyzipper;   HAS_AESZIP  = True      # reads AES-encrypted zips, which the standard library cannot
except ImportError:    HAS_AESZIP  = False


# =============================================================================
# Utility
# =============================================================================

def format_size(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024.0:
            return f"{n:.2f} {unit}"
        n /= 1024.0
    return f"{n:.2f} PB"

def format_time(s: float) -> str:
    if s < 60:    return f"{int(s)}s"
    if s < 3600:  return f"{int(s//60)}m {int(s%60)}s"
    return f"{int(s//3600)}h {int((s%3600)//60)}m"

def resolve_path(p: str) -> Optional[str]:
    if not p or not p.strip():
        return None
    p = p.strip()
    if platform.system() == "Windows":
        if ":" in p or p.startswith("\\\\"):
            return os.path.abspath(p)
    else:
        if p.startswith(("/", "~")):
            return os.path.expanduser(p)
    return os.path.abspath(os.path.join(os.getcwd(), p))

def set_low_priority():
    try:
        if platform.system() == "Windows":
            import win32api, win32process, win32con
            pid = win32api.GetCurrentProcessId()
            h   = win32api.OpenProcess(win32con.PROCESS_ALL_ACCESS, True, pid)
            win32process.SetPriorityClass(h, win32con.BELOW_NORMAL_PRIORITY_CLASS)
        else:
            os.nice(10)
    except Exception:
        pass

def human_to_bytes(s: str) -> Optional[int]:
    if not s:
        return None
    s = s.strip().upper()
    m = {"K": 1024, "M": 1024**2, "G": 1024**3, "T": 1024**4}
    if s and s[-1] in m:
        return int(float(s[:-1]) * m[s[-1]])
    try:
        return int(s)
    except ValueError:
        return None

# Compression level: an integer 1-9 (1 = fastest/largest, 9 = slowest/smallest).
# The same number drives zlib/deflate (ZIP) and the LZMA2 preset (7z).
# Names are just shortcuts for common numbers; ANY digit 1-9 is also accepted
# anywhere a level is taken (CLI -l, interactive prompt, GUI dropdown).
# Only applies when method == "deflate"; method "store" ignores it.
LEVELS = {
    "low":         1,
    "low-medium":  3,
    "medium":      5,
    "medium-high": 7,
    "high":        9,
}
DEFAULT_LEVEL = "high"   # matches the previous hard-coded behaviour (9)

def parse_level(value) -> int:
    """Accept a level name ('medium-high') or a digit 1-9. Return int 1-9."""
    s = str(value).strip().lower()
    if s in LEVELS:
        return LEVELS[s]
    if s.isdigit() and 1 <= int(s) <= 9:
        return int(s)
    raise argparse.ArgumentTypeError(
        f"invalid level '{value}' (use {', '.join(LEVELS)} or 1-9)")

def compute_sha256(path: str) -> str:
    h = hashlib.sha256()
    buf = bytearray(1 << 20)
    view = memoryview(buf)
    with open(path, "rb") as f:
        while True:
            n = f.readinto(buf)
            if not n:
                break
            h.update(view[:n])
    return h.hexdigest()

def win_long_path(path: str) -> str:
    """
    Prepend Windows \\?\\ prefix to bypass the 260-char MAX_PATH limit.
    No-op on non-Windows or already-prefixed paths.
    """
    if platform.system() == "Windows" and not path.startswith("\\\\?\\"):
        return "\\\\?\\" + os.path.abspath(path)
    return path

def find_7z_exe() -> Optional[str]:
    """
    Locate 7z.exe (full install, not 7za) in order:
      1. Same directory as this script
      2. System PATH  (shutil.which)
      3. CE_7Z_PATH   environment variable
    Returns the absolute path or None if not found.
    """
    script_dir = os.path.dirname(os.path.abspath(__file__))
    for name in ("7z.exe", "7z"):
        candidate = os.path.join(script_dir, name)
        if os.path.isfile(candidate):
            return candidate
        found = shutil.which(name)
        if found:
            return found
    env = os.environ.get("CE_7Z_PATH", "").strip()
    if env and os.path.isfile(env):
        return env
    return None


# =============================================================================
# File Enumeration
# =============================================================================

def enumerate_files(
    sources: List[str],
    exclude: Optional[List[str]] = None,
) -> Tuple[List[Tuple[str, str]], int, List[Tuple[str, str]]]:
    """Walk sources, return (file_list, total_bytes, skipped_list)."""
    exclude = exclude or []
    files, total, skipped = [], 0, []
    for sp in sources:
        sp = os.path.abspath(sp)
        if os.path.isfile(sp):
            fname = os.path.basename(sp)
            if any(fnmatch.fnmatch(fname, p) for p in exclude):
                continue
            try:
                sz = os.path.getsize(win_long_path(sp))
                total += sz
                files.append((sp, fname))
            except OSError as e:
                skipped.append((sp, str(e)))
        else:
            base = os.path.dirname(sp)
            for root, dirs, fnames in os.walk(win_long_path(sp)):
                dirs[:] = [d for d in dirs
                           if not any(fnmatch.fnmatch(d, p) for p in exclude)]
                for fn in fnames:
                    if any(fnmatch.fnmatch(fn, p) for p in exclude):
                        continue
                    fp = os.path.join(root, fn)
                    try:
                        sz = os.path.getsize(win_long_path(fp))
                        total += sz
                        # Strip \\?\ prefix before storing the clean path
                        fp_clean = (fp[4:] if fp.startswith("\\\\?\\") else fp)
                        files.append((fp_clean, os.path.relpath(fp_clean, base)))
                    except OSError as e:
                        skipped.append((fp, str(e)))
    return files, total, skipped


# =============================================================================
# Size estimation (sampling)
# =============================================================================

def estimate_compressed_size(
    file_list:  List[Tuple[str, str]],
    method:     str,
    sample_mb:  int = 100,
    level:      int = 9,
) -> int:
    if method == "store":
        overhead = sum(76 + len(a.encode()) for _, a in file_list)
        return sum(os.path.getsize(win_long_path(fp)) for fp, _ in file_list) + overhead
    target = sample_mb * 1024 * 1024
    so, sc = 0, 0
    for fp, _ in random.sample(file_list, len(file_list)):
        try:
            fsz = os.path.getsize(win_long_path(fp))
            if fsz == 0:
                continue
            comp = zlib.compressobj(level=level, wbits=-15)
            c = 0
            with open(win_long_path(fp), "rb") as f:
                while True:
                    chunk = f.read(1 << 20)
                    if not chunk:
                        break
                    c += len(comp.compress(chunk))
                    if so + len(chunk) >= target:
                        break
            c += len(comp.flush())
            so += fsz; sc += c
            if so >= target:
                break
        except Exception:
            continue
    ratio      = sc / so if so else 0.4
    total_orig = sum(os.path.getsize(win_long_path(fp)) for fp, _ in file_list)
    overhead   = sum(76 + len(a.encode()) for _, a in file_list)
    return int(total_orig * ratio) + overhead


# =============================================================================
# Progress callback type
# =============================================================================

# Signature: (percent: float, speed_mbs: float, eta_seconds: float)
ProgressCallback = Optional[Callable[[float, float, float], None]]


# =============================================================================
# Progress bar – Archive  (polls output-file size from background thread)
# =============================================================================

class ProgressPrinter:
    """Live progress bar for archive creation."""

    def __init__(self, total_files: int,
                 progress_callback: ProgressCallback = None):
        self.total_files  = total_files
        self.file_index   = 0
        self.archive_path: Optional[str] = None
        self._cb          = progress_callback
        self._running     = False
        self._thread:  Optional[threading.Thread] = None
        self._speed_hist  = deque(maxlen=20)
        self._start       = time.perf_counter()

    def start(self, archive_path: str):
        self.archive_path = archive_path
        self._running     = True
        self._start       = time.perf_counter()
        self._thread      = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def stop(self):
        self._running = False
        if self._thread:
            self._thread.join(timeout=1)
        if not self._cb:
            sys.stdout.write("\n"); sys.stdout.flush()

    def _run(self):
        prev_sz   = 0
        prev_time = time.perf_counter()
        while self._running:
            time.sleep(0.25)
            try:
                if self.archive_path and os.path.exists(self.archive_path):
                    sz  = os.path.getsize(win_long_path(self.archive_path))
                    now = time.perf_counter()
                    if now - prev_time >= 0.5:
                        self._speed_hist.append((sz - prev_sz) / (now - prev_time))
                        prev_sz = sz; prev_time = now
            except Exception:
                pass

            n    = self.total_files
            done = self.file_index
            pct  = done / n * 100 if n else 0
            spd  = sum(self._speed_hist) / len(self._speed_hist) if self._speed_hist else 0
            ela  = time.perf_counter() - self._start
            fps  = done / ela if ela > 0 and done > 0 else 0
            eta  = (n - done) / fps if fps > 0 else 0

            if self._cb:
                self._cb(pct, spd / 1e6, eta)
            else:
                bar = "█" * int(pct // 4) + "-" * (25 - int(pct // 4))
                sys.stdout.write(
                    f"\r|{bar}| {pct:.1f}%  [{spd/1e6:.1f} MB/s disk]"
                    f"  ETA: {format_time(eta)}  ")
                sys.stdout.flush()


# =============================================================================
# Progress bar – Split  (tracks bytes directly via thread-safe counters)
# =============================================================================

class SplitProgressPrinter:
    """Live progress bar for folder splitting (byte-accurate)."""

    def __init__(self, total_bytes: int, total_files: int,
                 progress_callback: ProgressCallback = None):
        self.total_bytes = total_bytes
        self.total_files = total_files
        self.bytes_done  = 0
        self.files_done  = 0
        self._cb         = progress_callback
        self._running    = False
        self._thread: Optional[threading.Thread] = None
        self._speed_hist = deque(maxlen=20)
        self._start      = time.perf_counter()
        self._lock       = threading.Lock()

    def start(self):
        self._running = True
        self._start   = time.perf_counter()
        self._thread  = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def stop(self):
        self._running = False
        if self._thread:
            self._thread.join(timeout=1)
        self._render()                         # final snapshot at 100 %
        if not self._cb:
            sys.stdout.write("\n"); sys.stdout.flush()

    def add_bytes(self, n: int):
        with self._lock:
            self.bytes_done += n

    def finish_file(self, _rel: str = ""):
        with self._lock:
            self.files_done += 1

    def _render(self):
        with self._lock:
            done  = self.bytes_done
            fdone = self.files_done
        pct  = min(done / (self.total_bytes or 1) * 100, 100.0)
        spd  = sum(self._speed_hist) / len(self._speed_hist) if self._speed_hist else 0
        ela  = time.perf_counter() - self._start
        fps  = fdone / ela if ela > 0 and fdone > 0 else 0
        eta  = (self.total_files - fdone) / fps if fps > 0 else 0
        if self._cb:
            self._cb(pct, spd / 1e6, eta)
        else:
            bar = "█" * int(pct // 4) + "-" * (25 - int(pct // 4))
            sys.stdout.write(
                f"\r|{bar}| {pct:.1f}%  [{spd/1e6:.1f} MB/s]"
                f"  {fdone}/{self.total_files} files  ETA: {format_time(eta)}  ")
            sys.stdout.flush()

    def _run(self):
        prev_bytes = 0
        prev_time  = time.perf_counter()
        while self._running:
            time.sleep(0.25)
            now = time.perf_counter()
            with self._lock:
                done = self.bytes_done
            if now - prev_time >= 0.5:
                self._speed_hist.append((done - prev_bytes) / (now - prev_time))
                prev_bytes = done; prev_time = now
            self._render()


# =============================================================================
# Archive Creator
# =============================================================================

class ArchiveCreator:
    def __init__(
        self,
        archive_path:      str,
        fmt:               str,
        method:            str                  = "deflate",
        password:          Optional[str]        = None,
        volume_size:       Optional[int]        = None,
        resume:            bool                 = False,
        log_file:          Optional[str]        = None,
        use_native_7z:     bool                 = False,
        dry_run:           bool                 = False,
        progress_callback: ProgressCallback     = None,
        level:             int                  = 9,
    ):
        self.level         = level
        self.archive_path  = archive_path
        self.fmt           = fmt.lower()
        self.method        = method
        self.password      = password
        self.volume_size   = volume_size
        self.resume        = resume
        self.dry_run       = dry_run
        self.use_native_7z = use_native_7z
        self._cb           = progress_callback
        self.log_file      = log_file or (archive_path + ".log")
        self.logger        = self._setup_logger()
        self.completed: Set[str] = set()
        # Locate 7z.exe once at construction time
        self._7z_exe: Optional[str] = find_7z_exe() if use_native_7z else None
        if resume and os.path.exists(win_long_path(self.log_file)):
            self._load_completed()

    # ── Logger ────────────────────────────────────────────────────────────────
    def _setup_logger(self) -> logging.Logger:
        log = logging.getLogger(f"ACE-{id(self)}")
        log.setLevel(logging.INFO)
        if not self.dry_run:
            try:
                fh = logging.FileHandler(win_long_path(self.log_file))
                fh.setFormatter(
                    logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
                log.addHandler(fh)
            except Exception:
                pass
        return log

    def _load_completed(self):
        try:
            with open(win_long_path(self.log_file)) as f:
                for line in f:
                    if "SUCCESS - Added:" in line:
                        self.completed.add(
                            line.split("SUCCESS - Added:")[-1].strip())
        except Exception:
            pass

    def _checksum(self, path: str):
        sha   = compute_sha256(win_long_path(path))
        cpath = path + ".sha256"
        with open(win_long_path(cpath), "w") as f:
            f.write(f"{sha}  {os.path.basename(path)}\n")
        print(f"  Checksum → {cpath}")

    # ── Volume planning ───────────────────────────────────────────────────────
    def _plan_volumes(
        self, file_list: List[Tuple[str, str]]
    ) -> List[List[Tuple[str, str]]]:
        """Group files into volumes not exceeding self.volume_size."""
        groups: List[List[Tuple[str, str]]] = []
        cur: List[Tuple[str, str]] = []
        cur_sz = 0
        for fp, arc in file_list:
            fsz = os.path.getsize(win_long_path(fp))
            if cur and cur_sz + fsz > self.volume_size:
                groups.append(cur)
                cur, cur_sz = [], 0
            cur.append((fp, arc))
            cur_sz += fsz
        if cur:
            groups.append(cur)
        return groups

    def _print_dry_run_plan(
        self, groups: List[List[Tuple[str, str]]]
    ) -> None:
        base = (self.archive_path[:-3]
                if self.archive_path.endswith(".7z") else self.archive_path)
        print(f"\n{'─'*62}")
        print(f"  DRY RUN  ·  {len(groups)} volume(s) planned"
              f"  ·  limit {format_size(self.volume_size)} each")
        print(f"{'─'*62}")
        for i, group in enumerate(groups, 1):
            part_name = f"{os.path.basename(base)}.part{i:03d}.7z"
            raw_sz    = sum(os.path.getsize(win_long_path(fp)) for fp, _ in group)
            est_sz    = estimate_compressed_size(
                group, self.method, sample_mb=20, level=self.level)
            print(f"\n  Part {i:>3}:  {part_name}")
            print(f"    Files     : {len(group):,}")
            print(f"    Raw size  : {format_size(raw_sz)}")
            print(f"    Est. size : {format_size(est_sz)}")
            for fp, arc in group[:10]:
                flag = (
                    "  ⚠ EXCEEDS LIMIT"
                    if os.path.getsize(win_long_path(fp)) > self.volume_size
                    else ""
                )
                print(f"    · {arc}{flag}")
            if len(group) > 10:
                print(f"    … and {len(group)-10} more")
        print(f"\n{'─'*62}")
        print("  No files written.")
        print(f"{'─'*62}\n")

    # ── Native 7z.exe writer ──────────────────────────────────────────────────
    def _write_7z_native(
        self,
        archive_path: str,
        file_list:    List[Tuple[str, str]],
        pp:           ProgressPrinter,
    ) -> None:
        """
        Use system 7z.exe for maximum throughput (useful in store/no-compress
        mode).  A temp listfile of paths relative to the detected base dir is
        passed to 7z so the archive structure matches enumerate_files arc names.
        Files already in self.completed are filtered out (resume support).
        """
        if not self._7z_exe:
            raise RuntimeError("7z.exe not found; cannot use native mode.")

        remaining = [(fp, arc) for fp, arc in file_list
                     if arc not in self.completed]
        if not remaining:
            print("  All files already completed (resume).")
            return

        # Derive working directory: fp == cwd + sep + arc (normalised)
        fp0, arc0 = remaining[0]
        fp0n, arc0n = os.path.normpath(fp0), os.path.normpath(arc0)
        sep = os.sep
        cwd = (fp0n[:-(len(arc0n) + 1)]
               if fp0n.endswith(sep + arc0n) else os.path.dirname(fp0n))

        fd, listfile = tempfile.mkstemp(suffix=".txt", prefix="ce7z_")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                for fp, _ in remaining:
                    try:
                        rel = os.path.relpath(os.path.normpath(fp), cwd)
                    except ValueError:         # different drive on Windows
                        rel = fp
                    f.write(rel + "\n")

            abs_arch = win_long_path(os.path.abspath(archive_path))
            cmd = [self._7z_exe, "a", "-t7z", "-mx=0", "-mhe=off",
                   "-bso0", "-bse1", "-bsp0"]
            if self.password:
                cmd += [f"-p{self.password}", "-mhe=on"]
            cmd += [abs_arch, f"@{listfile}"]

            print(f"  [native 7z]  {os.path.basename(self._7z_exe)}"
                  f"  {len(remaining)} file(s)  (store) …")
            result = subprocess.run(
                cmd, cwd=cwd,
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                text=True, encoding="utf-8", errors="replace",
            )
            if result.stdout.strip():
                self.logger.warning(f"[7z.exe] {result.stdout.strip()[:500]}")
            if result.returncode not in (0, 1):   # 0=OK, 1=warning
                snippet = result.stdout[-400:] if result.stdout else "(no output)"
                raise RuntimeError(
                    f"7z.exe exited {result.returncode}.\n{snippet}")

            for _, arc in remaining:
                self.completed.add(arc)
                self.logger.info(f"SUCCESS - Added: {arc}")
            # Advance the file counter so ProgressPrinter shows real progress
            pp.file_index = min(pp.file_index + len(remaining), pp.total_files)

        finally:
            try:
                os.unlink(listfile)
            except Exception:
                pass

    # ── py7zr writer ─────────────────────────────────────────────────────────
    def _write_7z(
        self,
        archive_path:   str,
        file_list:      List[Tuple[str, str]],
        total_files:    int,
        global_counter: List[int],
        pp:             ProgressPrinter,
    ):
        if not HAS_7Z:
            sys.exit("py7zr required: pip install py7zr")
        filters = (
            [{"id": py7zr.FILTER_LZMA2, "preset": self.level}]
            if self.method != "store" else [{"id": py7zr.FILTER_COPY}]
        )
        with py7zr.SevenZipFile(
            win_long_path(archive_path), "w",
            password=self.password, filters=filters,
        ) as szf:
            for fp, arc in file_list:
                if arc in self.completed:
                    print(f"\n  Skip (resumed): {arc}")
                    global_counter[0] += 1
                    pp.file_index = global_counter[0]
                    continue
                fsz = os.path.getsize(win_long_path(fp))
                print(f"\n[{global_counter[0]+1}/{total_files}] {arc}"
                      f"  ({format_size(fsz)})")
                szf.write(win_long_path(fp), arc)
                global_counter[0] += 1
                pp.file_index = global_counter[0]
                self.completed.add(arc)
                self.logger.info(f"SUCCESS - Added: {arc}")

    # ── 7z single archive ────────────────────────────────────────────────────
    def _create_7z_single(self, file_list: List[Tuple[str, str]]):
        pp      = ProgressPrinter(len(file_list), self._cb)
        counter = [0]
        pp.start(self.archive_path)
        try:
            use_nat = (self.use_native_7z and self._7z_exe and
                       self.method == "store")
            if use_nat:
                self._write_7z_native(self.archive_path, file_list, pp)
            else:
                if self.use_native_7z and not self._7z_exe:
                    print("[WARN] 7z.exe not found – falling back to py7zr.")
                self._write_7z(self.archive_path, file_list,
                               len(file_list), counter, pp)
        finally:
            pp.stop()
        elapsed = time.perf_counter() - pp._start
        print(f"\n7z done in {format_time(elapsed)}")
        self._checksum(self.archive_path)

    # ── 7z grouped volumes ────────────────────────────────────────────────────
    def _create_7z_volumes(self, file_list: List[Tuple[str, str]]):
        groups  = self._plan_volumes(file_list)
        n_vols  = len(groups)
        total_f = len(file_list)
        base    = (self.archive_path[:-3]
                   if self.archive_path.endswith(".7z") else self.archive_path)
        use_nat = (self.use_native_7z and self._7z_exe and
                   self.method == "store")

        if self.dry_run:
            self._print_dry_run_plan(groups)
            return

        print(f"Volume mode: {n_vols} parts (each ≤ {format_size(self.volume_size)})")
        if use_nat:
            print(f"  Native: {os.path.basename(self._7z_exe)}")
        elif self.use_native_7z and not self._7z_exe:
            print("[WARN] 7z.exe not found – falling back to py7zr.")

        pp      = ProgressPrinter(total_f, self._cb)
        counter = [0]
        start   = time.perf_counter()

        for vi, group in enumerate(groups, 1):
            part_path = f"{base}.part{vi:03d}.7z"
            print(f"\n── Part {vi}/{n_vols}: {os.path.basename(part_path)}"
                  f" ({len(group)} files) ──")
            pp.start(part_path)
            try:
                if use_nat:
                    self._write_7z_native(part_path, group, pp)
                else:
                    self._write_7z(part_path, group, total_f, counter, pp)
            finally:
                pp.stop()
            self._checksum(part_path)

        elapsed = time.perf_counter() - start
        print(f"\nAll {n_vols} volumes done in {format_time(elapsed)}")

    # ── ZIP ───────────────────────────────────────────────────────────────────
    def create_zip(self, file_list: List[Tuple[str, str]], total_size: int):
        if self.volume_size:
            print("[!] ZIP multi-volume not supported – use 7z for splitting.")

        if self.dry_run:
            est = estimate_compressed_size(
                file_list, self.method, level=self.level)
            print(f"\n  Dry run – single ZIP: {len(file_list):,} files,"
                  f" raw {format_size(total_size)}, est. {format_size(est)}")
            print("  No files written.")
            return

        comp = zipfile.ZIP_STORED if self.method == "store" else zipfile.ZIP_DEFLATED
        if self.password:
            if not HAS_MINIZIP:
                sys.exit("ZIP AES encryption needs pyminizip: pip install pyminizip")
            pyminizip.compress_multiple(
                [fp for fp, _ in file_list],
                [a  for _, a  in file_list],
                self.archive_path, self.password,
                self.level if comp == zipfile.ZIP_DEFLATED else 0,
            )
            print(f"Encrypted ZIP → {self.archive_path}")
            return

        processed   = 0
        start       = time.perf_counter()
        speed_hist  = deque(maxlen=20)
        last_bytes  = last_update = 0
        last_time   = start

        with zipfile.ZipFile(
            win_long_path(self.archive_path), "w",
            compression=comp, compresslevel=self.level, allowZip64=True,
        ) as zf:
            for idx, (fp, arc) in enumerate(file_list, 1):
                if arc in self.completed:
                    print(f"\n  Skip (resumed): {arc}")
                    processed += os.path.getsize(win_long_path(fp))
                    continue
                fsz = os.path.getsize(win_long_path(fp))
                print(f"\n[{idx}/{len(file_list)}] {arc}  ({format_size(fsz)})")

                with open(win_long_path(fp), "rb") as src, \
                     zf.open(arc, "w", force_zip64=True) as dst:
                    while True:
                        chunk = src.read(1 << 20)
                        if not chunk:
                            break
                        dst.write(chunk)
                        processed += len(chunk)
                        now = time.perf_counter()
                        if now - last_time >= 0.5:
                            speed_hist.append(
                                (processed - last_bytes) / (now - last_time))
                            last_bytes = processed; last_time = now
                        if now - last_update > 0.1:
                            pct = processed / total_size * 100 if total_size else 100
                            spd = (sum(speed_hist)/len(speed_hist)
                                   if speed_hist else 0)
                            eta = (total_size - processed) / spd if spd else 0
                            if self._cb:
                                self._cb(pct, spd / 1e6, eta)
                            else:
                                bar = ("█"*int(pct//4) + "-"*(25-int(pct//4)))
                                sys.stdout.write(
                                    f"\r|{bar}| {pct:.1f}%"
                                    f"  [{spd/1e6:.1f} MB/s]"
                                    f"  ETA: {format_time(eta)}  ")
                                sys.stdout.flush()
                            last_update = now

                self.completed.add(arc)
                self.logger.info(f"SUCCESS - Added: {arc}")

        sys.stdout.write("\n")
        elapsed = time.perf_counter() - start
        print(f"\nZIP done in {format_time(elapsed)}")
        self._checksum(self.archive_path)
        print("Verifying …")
        with zipfile.ZipFile(win_long_path(self.archive_path)) as zf:
            bad = zf.testzip()
            print("  [✓] OK" if bad is None else f"  [!] CRC error: {bad}")

    # ── public entry ─────────────────────────────────────────────────────────
    def create_7z(self, file_list: List[Tuple[str, str]], total_size: int):
        if self.dry_run and not self.volume_size:
            est = estimate_compressed_size(
                file_list, self.method, level=self.level)
            print(f"\n  Dry run – single 7z: {len(file_list):,} files,"
                  f" raw {format_size(total_size)}, est. {format_size(est)}")
            print("  No files written.")
            return
        if self.volume_size:
            self._create_7z_volumes(file_list)
        else:
            self._create_7z_single(file_list)

    def run(self, file_list: List[Tuple[str, str]], total_size: int):
        set_low_priority()
        if self.fmt == "zip":
            self.create_zip(file_list, total_size)
        elif self.fmt == "7z":
            self.create_7z(file_list, total_size)
        else:
            raise ValueError(f"Unsupported format: {self.fmt}")


# =============================================================================
# Archive Extractor
# =============================================================================

def open_zip(path: str, password: Optional[str] = None):
    """ZipFile opened for reading. With a password: pyzipper if installed (AES and classic encryption),
    else the standard library (classic encryption only)."""
    cls = pyzipper.AESZipFile if (password and HAS_AESZIP) else zipfile.ZipFile
    zf = cls(win_long_path(path), "r")
    if password:
        zf.setpassword(password.encode("utf-8"))
    return zf


def archive_name(name: str, fmt: str) -> str:
    """A name that ends in .zip or .7z is used exactly as given; any other name gets the format's extension."""
    return name if name.lower().endswith((".zip", ".7z")) else f"{name}.{fmt}"


class ArchiveExtractor:
    def __init__(
        self,
        archive_path:   str,
        dest_dir:       str,
        password:       Optional[str] = None,
        delete_volumes: bool          = False,
        delete_log:     bool          = False,
    ):
        self.archive_path   = archive_path
        self.dest_dir       = dest_dir
        self.password       = password
        self.delete_volumes = delete_volumes
        self.delete_log     = delete_log

    def extract(self):
        self._extract()
        if self.delete_log:                    # only reached when the extraction did not raise
            self._delete_log()

    def _extract(self):
        ext  = os.path.splitext(self.archive_path)[1].lower()
        base = os.path.basename(self.archive_path)
        if ext == ".zip":
            self._extract_zip(self.archive_path); return
        if ".part" in base and base.endswith(".7z"):
            self._extract_grouped_volumes(); return
        if ext in (".7z", ".001"):
            self._extract_7z(self.archive_path)
            if self.delete_volumes:
                self._delete_split_volumes()
            return
        raise ValueError(
            "Unsupported format. Use .zip, .7z, .7z.001, or .partXXX.7z")

    def _extract_zip(self, path: str):
        try:
            with open_zip(path, self.password) as zf:
                members = zf.namelist()
                for i, m in enumerate(members, 1):
                    sys.stdout.write(
                        f"\r  Extracting [{i}/{len(members)}] {m[:60]}  ")
                    sys.stdout.flush()
                    zf.extract(m, win_long_path(self.dest_dir))
        except NotImplementedError as exc:
            raise RuntimeError(f"{exc} - this zip is probably AES-encrypted: pip install pyzipper") from exc
        except RuntimeError as exc:
            if "password required" in str(exc):
                raise RuntimeError("this zip is encrypted: give the password (--password)") from exc
            raise
        sys.stdout.write("\n")
        print(f"Extracted ZIP → {self.dest_dir}")

    def _extract_7z(self, path: str):
        if not HAS_7Z:
            sys.exit("py7zr required: pip install py7zr")
        with py7zr.SevenZipFile(
            win_long_path(path), "r", password=self.password
        ) as szf:
            szf.extractall(win_long_path(self.dest_dir))
        print(f"Extracted → {self.dest_dir}")

    def _extract_grouped_volumes(self):
        base = re.sub(r"\.part\d+\.7z$", "", self.archive_path)
        pattern = glob.escape(base) + ".part*.7z"
        parts = sorted(glob.glob(pattern))
        if not parts:
            sys.exit(f"No volumes found matching {base}.part*.7z")
        n = len(parts)
        print(f"Found {n} volume(s).  delete_after_extract={self.delete_volumes}")
        for i, part in enumerate(parts, 1):
            sz = os.path.getsize(win_long_path(part))
            print(f"\n── Extracting part {i}/{n}: "
                  f"{os.path.basename(part)} ({format_size(sz)}) ──")
            self._extract_7z(part)
            if self.delete_volumes:
                os.remove(win_long_path(part))
                if os.path.isfile(win_long_path(part + ".sha256")):
                    os.remove(win_long_path(part + ".sha256"))
                print(f"  Deleted: {part}")
        print(f"\nAll {n} parts extracted → {self.dest_dir}")

    def _delete_split_volumes(self):
        """Delete exactly the archive's own files (the file, or every .NNN volume) and their .sha256. Nothing else."""
        n = 0
        for f in archive_files(self.archive_path):
            for victim in (f, f + ".sha256"):
                if os.path.isfile(win_long_path(victim)):
                    os.remove(win_long_path(victim))
                    n += 1
        print(f"Deleted {n} volume file(s).")

    def _delete_log(self):
        """The log `create` wrote next to the archive: <creation name>.log (creation name = X.7z for X.partNNN.7z)."""
        p = self.archive_path
        base = (_PART_RE.sub("", p) + ".7z") if _PART_RE.search(p) else p[:-4] if _VOL_RE.search(p) else p
        log = base + ".log"
        if os.path.isfile(win_long_path(log)):
            os.remove(win_long_path(log))
            print(f"Deleted log: {log}")
        else:
            print(f"No log to delete ({os.path.basename(log)}).")


# =============================================================================
# Folder Splitter
# =============================================================================

class FolderSplitter:
    """
    Splits a folder into size-limited parts that restore via OS-merge.

    Layout produced
    ───────────────
      MyFolder_part1/
          MyFolder/        ← selected files preserving sub-paths
          checksums.sha256 ← SHA-256 manifest for this part
      MyFolder_part2/
          MyFolder/
          checksums.sha256

    Paste all _partN folders to the same destination, OS merges MyFolder,
    original structure is fully restored.

    Packing  : First-Fit Decreasing (near-optimal bin-packing)
    Copy     : Multi-threaded (configurable workers)
    Resume   : JSONL log – already-copied files are skipped on re-run
    Checksums: Per-part SHA-256 manifest (verified by FolderVerifier)
    Paths    : win_long_path() applied throughout
    """

    def __init__(
        self,
        source:            str,
        max_bytes:         int,
        output_dir:        Optional[str]    = None,
        resume:            bool             = False,
        threads:           int              = 2,
        checksums:         bool             = True,
        progress_callback: ProgressCallback = None,
    ):
        self.source       = os.path.abspath(source)
        self.max_bytes    = max_bytes
        self.output_dir   = (os.path.abspath(output_dir)
                             if output_dir else os.path.dirname(self.source))
        self.resume       = resume
        self.threads      = max(1, threads)
        self.checksums    = checksums
        self._cb          = progress_callback
        self.folder_name  = os.path.basename(self.source)
        self._log_path    = os.path.join(
            self.output_dir, f"{self.folder_name}_splitlog.jsonl")
        self._done: Set[Tuple[int, str]] = set()   # (part_idx, rel)
        self._log_lock = threading.Lock()
        self._log_fh:  Optional[IO] = None
        if resume:
            self._load_log()

    # ── Resume log ────────────────────────────────────────────────────────────
    def _load_log(self):
        if not os.path.exists(win_long_path(self._log_path)):
            return
        try:
            with open(win_long_path(self._log_path), encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if line:
                        e = json.loads(line)
                        self._done.add((e["part"], e["rel"]))
            if self._done:
                print(f"  Resume: {len(self._done)} file(s) already copied"
                      f" – will skip.")
        except Exception as exc:
            print(f"  [WARN] Could not load resume log: {exc}")

    def _open_log(self):
        mode        = "a" if self.resume else "w"
        self._log_fh = open(win_long_path(self._log_path), mode, encoding="utf-8")

    def _close_log(self):
        if self._log_fh:
            self._log_fh.close()
            self._log_fh = None

    def _log_entry(self, part_idx: int, rel: str):
        with self._log_lock:
            if self._log_fh:
                self._log_fh.write(
                    json.dumps({"part": part_idx, "rel": rel}) + "\n")
                self._log_fh.flush()
        self._done.add((part_idx, rel))

    # ── File collection ───────────────────────────────────────────────────────
    def _collect(self) -> List[Tuple[str, int]]:
        """Return [(rel_path, size_bytes), …] for every file under source."""
        files: List[Tuple[str, int]] = []
        for root, _dirs, fnames in os.walk(win_long_path(self.source)):
            for fn in fnames:
                fp = os.path.join(root, fn)
                try:
                    sz       = os.path.getsize(win_long_path(fp))
                    fp_clean = fp[4:] if fp.startswith("\\\\?\\") else fp
                    rel      = os.path.relpath(fp_clean, self.source)
                    files.append((rel, sz))
                except OSError as exc:
                    print(f"  [WARN] Cannot stat '{fp}': {exc}  — skipping.")
        return files

    # ── Bin-packing (First-Fit Decreasing) ────────────────────────────────────
    def _assign_parts(
        self, files: List[Tuple[str, int]]
    ) -> List[Tuple[int, List[str]]]:
        sorted_files = sorted(files, key=lambda x: x[1], reverse=True)
        parts: List[Tuple[int, List[str]]] = []
        for rel, size in sorted_files:
            if size > self.max_bytes:
                print(f"  [WARN] '{rel}' ({format_size(size)}) exceeds the"
                      f" part limit ({format_size(self.max_bytes)})"
                      f" — placing alone.")
                parts.append((size, [rel]))
                continue
            placed = False
            for i, (used, pf) in enumerate(parts):
                if used + size <= self.max_bytes:
                    parts[i] = (used + size, pf + [rel])
                    placed = True
                    break
            if not placed:
                parts.append((size, [rel]))
        return parts

    # ── Single-file copy worker ───────────────────────────────────────────────
    def _copy_file(
        self, src: str, dst: str, rel: str, pp: SplitProgressPrinter,
    ) -> None:
        dst_dir = os.path.dirname(win_long_path(dst))
        if dst_dir:
            os.makedirs(dst_dir, exist_ok=True)
        with open(win_long_path(src), "rb") as sf, \
             open(win_long_path(dst), "wb") as df:
            while True:
                chunk = sf.read(1 << 20)
                if not chunk:
                    break
                df.write(chunk)
                pp.add_bytes(len(chunk))
        shutil.copystat(win_long_path(src), win_long_path(dst))
        pp.finish_file(rel)

    # ── Per-part checksum manifest ────────────────────────────────────────────
    def _compute_part_checksums(self, part_idx: int) -> str:
        inner_root    = os.path.join(
            self.output_dir,
            f"{self.folder_name}_part{part_idx}",
            self.folder_name)
        manifest_path = os.path.join(
            self.output_dir,
            f"{self.folder_name}_part{part_idx}",
            "checksums.sha256")

        all_files: List[Tuple[str, str]] = []
        for root, _, fnames in os.walk(win_long_path(inner_root)):
            for fn in fnames:
                fp       = os.path.join(root, fn)
                fp_clean = fp[4:] if fp.startswith("\\\\?\\") else fp
                rel      = os.path.relpath(fp_clean, inner_root).replace(
                    os.sep, "/")
                all_files.append((rel, fp))

        print(f"\n  Checksums part {part_idx}"
              f" ({len(all_files)} files) …", end="", flush=True)

        def hash_one(item: Tuple[str, str]) -> Tuple[str, str]:
            rel, fp = item
            return rel, compute_sha256(win_long_path(fp))

        with ThreadPoolExecutor(max_workers=self.threads) as ex:
            results = sorted(ex.map(hash_one, all_files), key=lambda x: x[0])

        with open(win_long_path(manifest_path), "w", encoding="utf-8") as f:
            for rel, sha in results:
                f.write(f"{sha}  {rel}\n")

        print(f"  → {manifest_path}")
        return manifest_path

    # ── Main run ──────────────────────────────────────────────────────────────
    def run(self, dry_run: bool = False) -> None:
        set_low_priority()
        print(f"\n{'─'*58}")
        print(f"  Source  : {self.source}")
        print(f"  Max size: {format_size(self.max_bytes)} per part")
        print(f"  Output  : {self.output_dir}")
        print(f"  Threads : {self.threads}"
              f"  |  Checksums: {self.checksums}"
              f"  |  Resume: {self.resume}")
        if dry_run:
            print("  Mode    : DRY RUN  (no files copied)")
        print(f"{'─'*58}\n")

        print("Scanning …")
        files = self._collect()
        if not files:
            print("  No files found."); return

        size_map    = {rel: sz for rel, sz in files}
        total_bytes = sum(sz for _, sz in files)
        total_files = len(files)
        print(f"  Files : {total_files:,}")
        print(f"  Total : {format_size(total_bytes)}\n")

        parts   = self._assign_parts(files)
        n_parts = len(parts)

        print(f"Plan: {n_parts} part(s)\n")
        for i, (used, pfiles) in enumerate(parts, 1):
            part_out = os.path.join(
                self.output_dir, f"{self.folder_name}_part{i}")
            print(f"  Part {i:>2}: {format_size(used):>12}  |"
                  f"  {len(pfiles):>6,} files  →  {part_out}")
        print()

        if dry_run:
            print("Dry run complete. No files were copied.")
            return

        os.makedirs(win_long_path(self.output_dir), exist_ok=True)
        self._open_log()
        pp    = SplitProgressPrinter(total_bytes, total_files, self._cb)
        start = time.perf_counter()
        pp.start()

        try:
            for i, (used, pfiles) in enumerate(parts, 1):
                part_root = os.path.join(
                    self.output_dir,
                    f"{self.folder_name}_part{i}",
                    self.folder_name)

                if not self._cb:
                    sys.stdout.write("\n")
                print(f"── Part {i}/{n_parts}:"
                      f"  {format_size(used)}  |  {len(pfiles):,} files ──")

                with ThreadPoolExecutor(max_workers=self.threads) as ex:
                    future_map = {}
                    for rel in pfiles:
                        if self.resume and (i, rel) in self._done:
                            # Already done – credit bytes to progress bar
                            pp.add_bytes(size_map.get(rel, 0))
                            pp.finish_file(rel)
                            continue
                        src = os.path.join(self.source, rel)
                        dst = os.path.join(part_root, rel)
                        fut = ex.submit(self._copy_file, src, dst, rel, pp)
                        future_map[fut] = (i, rel)

                    for fut in as_completed(future_map):
                        part_idx, rel = future_map[fut]
                        exc = fut.exception()
                        if exc:
                            print(f"\n  [ERROR] '{rel}': {exc}")
                        else:
                            self._log_entry(part_idx, rel)

                if self.checksums:
                    self._compute_part_checksums(i)

        finally:
            pp.stop()
            self._close_log()

        elapsed = time.perf_counter() - start
        print(f"\nFolder split done in {format_time(elapsed)}")
        print(f"  {n_parts} part(s) created in: {self.output_dir}")
        print("\n  Restore: paste all part folders to the same destination")
        print("  and let the OS merge the inner folders.")


# =============================================================================
# SHA-256 verification: sums files, archives, integrity test
# =============================================================================

_SUM_GNU = re.compile(r"^([0-9a-fA-F]{64}) [ *](.+)$")             # sha256sum:  <hex>  name   or   <hex> *name
_SUM_BSD = re.compile(r"^SHA256 \((.+)\) = ([0-9a-fA-F]{64})$")    # sha256sum --tag, openssl dgst
_PART_RE = re.compile(r"\.part\d+\.7z$", re.I)
_VOL_RE  = re.compile(r"\.\d{3}$")


def parse_sums(path: str) -> Tuple[List[Tuple[str, str]], int]:
    """Entries [(hex, name)] of a sha256sum-style file, and the number of non-empty lines that could not be read.
    Blank lines and # comments are ignored; a BOM (PowerShell's Out-File) is dropped."""
    entries: List[Tuple[str, str]] = []
    bad = 0
    with open(win_long_path(path), encoding="utf-8-sig", errors="replace") as f:
        for raw in f:
            ln = raw.rstrip("\r\n")
            if not ln.strip() or ln.lstrip().startswith("#"):
                continue
            m = _SUM_GNU.match(ln)
            if m:
                entries.append((m.group(1).lower(), m.group(2)))
                continue
            m = _SUM_BSD.match(ln)
            if m:
                entries.append((m.group(2).lower(), m.group(1)))
                continue
            bad += 1
    return entries, bad


def check_entries(entries: List[Tuple[str, str]], root: str) -> Tuple[int, int, int]:
    """Hash every (expected, name) under root. Prints only the problems. Returns (passed, failed, missing)."""
    passed = failed = missing = 0
    for expected, name in entries:
        fp = win_long_path(os.path.join(root, name.replace("/", os.sep)))
        if not os.path.isfile(fp):
            print(f"  [MISSING]  {name}")
            missing += 1
            continue
        try:
            size = os.path.getsize(fp)
            if size >= 64 * 1024 * 1024:
                print(f"  Hashing {os.path.basename(name)} ({format_size(size)}) …")
            actual = compute_sha256(fp)
        except OSError as exc:
            print(f"  [FAIL]     {name}: {exc}")
            failed += 1
            continue
        if actual == expected.lower():
            passed += 1
        else:
            print(f"  [FAIL]     {name}")
            print(f"    Expected : {expected.lower()}")
            print(f"    Got      : {actual}")
            failed += 1
    return passed, failed, missing


def _report(passed: int, failed: int, missing: int, bad: int = 0) -> bool:
    ok = not (failed or missing or bad)
    extra = f"  |  {bad} unreadable line(s)" if bad else ""
    print(f"\n  [{'✓' if ok else '✗'}]  {passed} OK  |  {failed} failed  |  {missing} missing{extra}")
    return ok


def verify_sums_file(sums_path: str, root: Optional[str] = None) -> bool:
    """Check every file named in a sha256sum-style file. root defaults to the folder of the sums file."""
    entries, bad = parse_sums(sums_path)
    if not entries:
        print(f"  [!] No checksum entries in: {sums_path}")
        return False
    root = root or os.path.dirname(os.path.abspath(sums_path))
    print(f"  Checking {len(entries)} file(s) …")
    return _report(*check_entries(entries, root), bad)


def _volume_pattern(path: str) -> Optional[str]:
    """Glob of all volumes when `path` names a volume set (a part, a .001, or the creation name X.7z whose volumes are
    X.part001.7z ...); None when it is a single file."""
    if _PART_RE.search(path):
        return glob.escape(_PART_RE.sub("", path)) + ".part*.7z"
    if _VOL_RE.search(path):
        return glob.escape(path[:-4]) + ".[0-9][0-9][0-9]"
    if not os.path.isfile(win_long_path(path)) and path.lower().endswith(".7z"):
        return glob.escape(path[:-3]) + ".part*.7z"
    return None


def archive_files(path: str) -> List[str]:
    """The file(s) of an archive: itself, or every volume of a split set."""
    pat = _volume_pattern(path)
    if pat:
        return sorted(glob.glob(pat))
    return [path] if os.path.isfile(win_long_path(path)) else []


def missing_volumes(path: str, files: List[str]) -> List[str]:
    """Volumes that should exist but do not: a gap in the numbering, or a volume whose .sha256 is still there."""
    pat = _volume_pattern(path)
    if not pat:
        return []
    have = {os.path.basename(f) for f in files}
    seen = have | {os.path.basename(f)[:-len(".sha256")] for f in glob.glob(pat + ".sha256")}
    nums = {}
    for n in seen:
        m = re.search(r"\.part(\d+)\.7z$", n, re.I) or re.search(r"\.(\d{3})$", n)
        if m:
            nums[int(m.group(1))] = n
    out = sorted(n for n in seen if n not in have)
    out += [f"volume number {k}" for k in range(1, max(nums, default=0) + 1) if k not in nums]
    return out


def _damage_errors() -> tuple:
    """Exceptions that mean the archive itself is damaged."""
    errs: tuple = (zipfile.BadZipFile,)
    if HAS_7Z:
        errs += (py7zr.Bad7zFile, py7zr.exceptions.CrcError)
    return errs


def test_archive(fp: str, password: Optional[str] = None) -> Optional[bool]:
    """Integrity test of one archive file (the CRC of every member). True = good, False = damaged,
    None = could not be tested (the reason is printed)."""
    low = fp.lower()
    try:
        if low.endswith(".zip"):
            with open_zip(fp, password) as zf:
                bad = zf.testzip()
            if bad:
                print(f"  [FAIL]     integrity: first damaged member: {bad}")
                return False
            print("    integrity OK (CRC of every member)")
            return True
        if low.endswith(".7z") and HAS_7Z:
            with py7zr.SevenZipFile(win_long_path(fp), "r", password=password) as z:
                try:
                    from py7zr.io import NullIOFactory
                except ImportError:                      # old py7zr: only the pack-stream CRCs, which most archives lack
                    res = z.test()
                    if res is None:
                        print("    [!] this py7zr cannot test member CRCs (upgrade py7zr)")
                    return res
                z.extract(factory=NullIOFactory())       # decompresses every member; a CRC mismatch raises CrcError
            print("    integrity OK (every member decompressed, CRC matched)")
            return True
    except _damage_errors() as exc:
        print(f"  [FAIL]     integrity: {exc.__class__.__name__}: {exc}")
        return False
    except Exception as exc:                  # wrong password, unsupported method, unreadable file: not "damaged"
        print(f"    [!] could not test ({exc.__class__.__name__}: {exc})")
        return None
    exe = find_7z_exe() if low.endswith((".7z", ".001")) else None
    if not exe:
        print("    [!] cannot test this archive here (needs py7zr, or 7z.exe for .001 volumes)")
        return None
    cmd = [exe, "t", fp, "-y"] + ([f"-p{password}"] if password else [])
    r = subprocess.run(cmd, capture_output=True, text=True, errors="replace")
    if r.returncode == 0:
        print("    integrity OK (7z t)")
        return True
    tail = " | ".join((r.stdout + r.stderr).strip().splitlines()[-3:])
    print(f"  [FAIL]     integrity (7z t, exit {r.returncode}): {tail}")
    return False


def verify_archive(path: str, sums: Optional[str] = None, test: bool = False,
                   password: Optional[str] = None) -> bool:
    """SHA-256 of an archive (every volume of a split one) against its <file>.sha256, or against the entry for
    its file name in `sums` (a SHA256SUMS file). test=True adds the integrity test."""
    files = archive_files(path)
    if not files:
        print(f"  [!] Archive not found: {path}")
        return False
    listed = None
    if sums:
        entries, _ = parse_sums(sums)
        listed = {os.path.basename(n.replace("\\", "/")): h for h, n in entries}
        if not listed:
            print(f"  [!] No checksum entries in: {sums}")
            return False
    gone = missing_volumes(path, files)
    for g in gone:
        print(f"  [✗] {g}\n      [!] missing")
    ok_count = 0
    for fp in files:
        name = os.path.basename(fp)
        if listed is not None:
            exp = listed.get(name)
            if exp is None:
                print(f"  [✗] {name}\n      [!] not listed in {os.path.basename(sums)}")
                continue
        else:
            side = fp + ".sha256"
            if not os.path.isfile(win_long_path(side)):
                print(f"  [✗] {name}\n      [!] no {name}.sha256 next to it")
                continue
            side_entries, _ = parse_sums(side)
            exp = next((h for h, n in side_entries if os.path.basename(n.replace("\\", "/")) == name), None)
            if exp is None:
                print(f"  [✗] {name}\n      [!] {name}.sha256 does not name this file")
                continue
        _, failed, missing = check_entries([(exp, name)], os.path.dirname(os.path.abspath(fp)))
        good = not (failed or missing)
        print(f"  [{'✓' if good else '✗'}] {name}")
        if good and test and test_archive(fp, password) is False:
            good = False
        ok_count += good
    if len(files) > 1 or gone:
        print(f"\n  {ok_count} of {len(files) + len(gone)} volume(s) verified")
    return ok_count == len(files) and not gone


# =============================================================================
# Folder Verifier
# =============================================================================

class FolderVerifier:
    """
    Reads checksums.sha256 from a split part folder and verifies every file.

    Manifest format (standard sha256sum):
        <64-hex-chars>  <relative/path/to/file>
    Paths in the manifest are relative to the inner content folder.
    """

    def __init__(self, part_folder: str):
        self.part_folder = os.path.abspath(part_folder)

    def verify(self) -> bool:
        manifest = win_long_path(
            os.path.join(self.part_folder, "checksums.sha256"))
        if not os.path.exists(manifest):
            print(f"  [!] No checksums.sha256 found in: {self.part_folder}")
            return False

        # Locate the inner folder (content directory inside the part folder)
        try:
            inner_candidates = [
                p for p in os.listdir(win_long_path(self.part_folder))
                if os.path.isdir(
                    win_long_path(os.path.join(self.part_folder, p)))
            ]
        except OSError:
            inner_candidates = []
        inner_root = (
            os.path.join(self.part_folder, inner_candidates[0])
            if len(inner_candidates) == 1 else self.part_folder
        )

        entries, bad = parse_sums(manifest)
        print(f"  Checking {len(entries)} file(s) …")
        return _report(*check_entries(entries, inner_root), bad)


# =============================================================================
# Interactive menus
# =============================================================================

def interactive_create():
    print("\n─── Create Archive ───")
    print("1. Single path")
    print("2. Multiple paths")
    ch = input("Select: ").strip()

    sources = []
    if ch == "1":
        p = resolve_path(input("Path: "))
        if p and os.path.exists(p):
            sources.append(p)
        else:
            print("Path not found."); return
    else:
        print("Enter paths (type ** to finish):")
        while True:
            p = input("> ").strip()
            if p == "**": break
            rp = resolve_path(p)
            if rp and os.path.exists(rp):
                sources.append(rp)
            else:
                print("  Not found, skipping.")
    if not sources:
        print("No valid sources."); return

    fmt = input("\nFormat (zip/7z, default 7z): ").strip().lower() or "7z"
    if fmt not in ("zip", "7z"):
        print("Invalid – using 7z."); fmt = "7z"

    print("\nCompression:")
    print("1. Deflate (compressed)")
    print("2. Store   (no compression, faster)")
    method = "store" if input("Select (1/2, default 1): ").strip() == "2" else "deflate"

    level = parse_level(DEFAULT_LEVEL)
    if method == "deflate":
        print(f"\nLevel: {', '.join(LEVELS)}  (or 1-9)")
        while True:
            raw = input(f"Select (default {DEFAULT_LEVEL}): ").strip() or DEFAULT_LEVEL
            try:
                level = parse_level(raw); break
            except argparse.ArgumentTypeError as exc:
                print(f"  {exc}")

    # ── Native 7z detection ───────────────────────────────────────────────────
    use_native = False
    if fmt == "7z" and method == "store":
        exe = find_7z_exe()
        if exe:
            ans = input(
                f"\n7z.exe found at '{exe}'\n"
                f"Use it for maximum speed? (y/n, default y): "
            ).strip().lower()
            use_native = (ans != "n")
        else:
            print("  (7z.exe not found – using py7zr)")

    vol_str     = input("\nVolume size (e.g. 4G, 700M) or blank for single file: ").strip()
    volume_size = human_to_bytes(vol_str) if vol_str else None

    excl_str = input("Exclude patterns (e.g. *.tmp *.log) or blank: ").strip()
    exclude  = excl_str.split() if excl_str else []

    password = None
    if input("Encrypt? (y/n): ").strip().lower() == "y":
        password = getpass.getpass("Password: ")
        if password != getpass.getpass("Confirm: "):
            print("Mismatch."); return

    print("\nAnalysing …")
    file_list, total_size, skipped = enumerate_files(sources, exclude)
    if skipped:
        print(f"[!] Skipped {len(skipped)} files (permission errors).")
    if not file_list:
        print("No files found."); return

    print("Estimating …")
    est   = estimate_compressed_size(file_list, method, level=level)
    est_t = total_size / (70e6 if method=="store" else 12e6) + len(file_list)*0.01

    print(f"\n{'─'*42}")
    print(f"Files:           {len(file_list):,}")
    print(f"Original size:   {format_size(total_size)}")
    print(f"Est. archive:    {format_size(est)}")
    print(f"Est. time:       ~{format_time(est_t)}")
    if volume_size:
        nv = (total_size + volume_size - 1) // volume_size
        print(f"Est. volumes:    ~{nv} × {format_size(volume_size)}")
    print("─"*42)

    # ── Optional dry-run volume preview ──────────────────────────────────────
    if fmt == "7z" and volume_size:
        if input("Show dry-run volume plan? (y/n, default n): ").strip().lower() == "y":
            src_name    = os.path.basename(sources[0].rstrip(os.sep))
            placeholder = os.path.join("<preview>", src_name + ".7z")
            ArchiveCreator(
                placeholder, "7z", method, None, volume_size,
                False, None, use_native, dry_run=True, level=level,
            ).run(file_list, total_size)
            if input("Proceed with actual run? (y/n): ").strip().lower() != "y":
                return
    elif input("Proceed? (y/n): ").strip().lower() != "y":
        return

    out_dir = resolve_path(input("\nOutput directory: "))
    if not out_dir:
        print("Invalid directory."); return
    os.makedirs(win_long_path(out_dir), exist_ok=True)

    default_name = (os.path.basename(sources[0].rstrip(os.sep))
                    + (".zip" if fmt=="zip" else ".7z"))
    typed        = input(f"Filename (default: {default_name}): ").strip()
    name         = archive_name(typed, fmt) if typed else default_name
    archive_path = os.path.join(out_dir, name)

    log_file = archive_path + ".log"
    resume   = False
    if os.path.exists(win_long_path(log_file)):
        resume = input("Log found. Resume? (y/n): ").strip().lower() == "y"

    ArchiveCreator(
        archive_path, fmt, method, password, volume_size, resume, log_file,
        use_native_7z=use_native, level=level,
    ).run(file_list, total_size)


def interactive_extract():
    archive = resolve_path(input("Archive path (.zip / .7z / .part001.7z): "))
    if not archive or not os.path.exists(win_long_path(archive)):
        print(f"File not found: {archive}"); return

    dest = input("Extract to (blank = same folder): ").strip()
    dest = resolve_path(dest) if dest else os.path.dirname(archive)
    os.makedirs(win_long_path(dest), exist_ok=True)

    password = None
    if input("Encrypted? (y/n): ").strip().lower() == "y":
        password = getpass.getpass("Password: ")

    del_vol = (input("Delete each volume after extracting? (y/n): ")
               .strip().lower() == "y")

    ArchiveExtractor(archive, dest, password, del_vol).extract()


def interactive_split():
    print("\n─── Folder Split ───")
    print("1. Single folder")
    print("2. Multiple folders")
    ch = input("Select: ").strip()

    sources = []
    if ch == "1":
        p = resolve_path(input("Folder path: "))
        if p and os.path.isdir(p):
            sources.append(p)
        else:
            print("Not found or not a directory."); return
    else:
        print("Enter folder paths (type ** to finish):")
        while True:
            raw = input("> ").strip()
            if raw == "**": break
            rp = resolve_path(raw)
            if rp and os.path.isdir(rp):
                sources.append(rp)
                print(f"  Added: {rp}")
            else:
                print("  Not found — skipping.")
    if not sources:
        print("No valid source folders."); return

    size_str  = input("\nMax size per part (e.g. 25G, 700M): ").strip()
    max_bytes = human_to_bytes(size_str)
    if not max_bytes:
        print("Invalid size."); return

    out_raw   = input("Output directory (blank = next to each source): ").strip()
    out_dir   = resolve_path(out_raw) if out_raw else None

    t_raw     = input("Copy threads (default 2): ").strip()
    threads   = int(t_raw) if t_raw.isdigit() else 2

    resume    = input("Resume previous split? (y/n, default n): ").strip().lower() == "y"

    chk_ans   = input("Generate per-part checksums? (y/n, default y): ").strip().lower()
    checksums = (chk_ans != "n")

    dry_run   = input("Dry run? (y/n, default n): ").strip().lower() == "y"

    for idx, src in enumerate(sources, 1):
        if len(sources) > 1:
            print(f"\n{'═'*58}")
            print(f"  [{idx}/{len(sources)}]  {src}")
            print(f"{'═'*58}")
        dest = out_dir if out_dir else os.path.dirname(os.path.abspath(src))
        FolderSplitter(
            src, max_bytes, dest,
            resume=resume, threads=threads, checksums=checksums,
        ).run(dry_run=dry_run)

    if len(sources) > 1:
        print(f"\n{'═'*58}")
        print(f"  All {len(sources)} folder(s) processed.")
        print(f"{'═'*58}")


def interactive_verify():
    print("\n─── Verify Split Part(s) ───")
    print("1. Single part folder")
    print("2. Multiple part folders")
    ch = input("Select: ").strip()

    folders = []
    if ch == "1":
        p = resolve_path(input("Part folder path: "))
        if p and os.path.isdir(p):
            folders.append(p)
        else:
            print("Not a valid directory."); return
    else:
        print("Enter part folder paths (type ** to finish):")
        while True:
            raw = input("> ").strip()
            if raw == "**": break
            rp = resolve_path(raw)
            if rp and os.path.isdir(rp):
                folders.append(rp)
            else:
                print("  Not found — skipping.")
    if not folders:
        print("No valid folders."); return

    all_ok = True
    for folder in folders:
        print(f"\nVerifying: {folder}")
        if not FolderVerifier(folder).verify():
            all_ok = False

    if len(folders) > 1:
        print(f"\n{'═'*42}")
        print(f"  {'All passed ✓' if all_ok else 'Some FAILED ✗'}"
              f"  ({len(folders)} parts)")
        print(f"{'═'*42}")


def interactive_mode():
    print(f"\n─── Archive & Split Tool  │  {platform.system()} ───")
    print("1. Create archive")
    print("2. Extract archive")
    print("3. Split folder")
    print("4. Verify split part")
    ch = input("\nSelect: ").strip()
    if   ch == "1": interactive_create()
    elif ch == "2": interactive_extract()
    elif ch == "3": interactive_split()
    elif ch == "4": interactive_verify()
    else:           print("Invalid choice.")


# =============================================================================
# CLI command handlers
#
# Extracted from what used to be main()'s own inline dispatch body so that
# ce_gui.pyw can call the SAME functions the CLI calls, instead of each tab
# separately re-implementing "validate inputs, build the engine object, run
# it, report the result" - previously the GUI instantiated ArchiveCreator /
# FolderSplitter etc directly, duplicating logic that lived a second time
# in main(). Behaviour is unchanged from the original inline code with one
# necessary difference: sys.exit(msg) is now print(msg); return 1 - these
# are called from a GUI worker thread as well as from main(), and
# sys.exit() there would tear down the whole app rather than just report
# an error in the console pane.
# =============================================================================

def cmd_create(args: argparse.Namespace,
                progress_callback: ProgressCallback = None,
                confirm_proceed: Optional[Callable[[str], bool]] = None) -> int:
    sources = [resolve_path(p) for p in args.source]
    sources = [p for p in sources if p and os.path.exists(p)]
    if not sources:
        print("No valid source paths.")
        return 1

    if args.use_native_7z and not find_7z_exe():
        print("--use-native-7z specified but 7z.exe was not found.\n"
              "Place 7z.exe next to ce.py or set CE_7Z_PATH.")
        return 1

    out_dir      = resolve_path(args.output)
    os.makedirs(win_long_path(out_dir), exist_ok=True)
    if args.name:
        name = archive_name(args.name, args.format)
        ext  = os.path.splitext(name)[1].lower()
        if ext in (".zip", ".7z") and ext[1:] != args.format:
            print(f"Name ends in {ext} but the format is {args.format}: "
                  f"use -f {ext[1:]} or a different name.")
            return 1
    else:
        name = os.path.basename(sources[0].rstrip(os.sep)) + "." + args.format
    archive_path = os.path.join(out_dir, name)
    volume_size  = human_to_bytes(args.volume) if args.volume else None
    exclude      = args.exclude or []

    print("Analysing …")
    file_list, total_size, skipped = enumerate_files(sources, exclude)
    if skipped:
        print(f"Skipped {len(skipped)} files.")
    if not file_list:
        print("No files to archive.")
        return 1

    level = parse_level(getattr(args, "level", DEFAULT_LEVEL))
    est   = estimate_compressed_size(
        file_list, args.method, args.sample_size, level)
    est_t = (total_size / (70e6 if args.method == "store" else 12e6)
             + len(file_list) * 0.01)
    print(f"Files: {len(file_list):,}  |  "
          f"Original: {format_size(total_size)}  |  "
          f"Est. archive: {format_size(est)}  |  "
          f"Est. time: ~{format_time(est_t)}")
    if volume_size:
        print(f"Est. volumes: "
              f"~{(total_size+volume_size-1)//volume_size}"
              f" × {format_size(volume_size)}")

    creator = ArchiveCreator(
        archive_path, args.format, args.method, args.password,
        volume_size, args.resume, args.log,
        use_native_7z=args.use_native_7z,
        dry_run=args.dry_run,
        progress_callback=progress_callback,
        level=level,
    )
    if args.dry_run:
        creator.run(file_list, total_size)
        return 0

    if not args.yes:
        proceed = (confirm_proceed("Proceed?") if confirm_proceed
                   else input("Proceed? (y/n): ").lower() == "y")
        if not proceed:
            return 0
    creator.run(file_list, total_size)
    if getattr(args, "verify", False):
        print("\nVerifying the new archive …")
        if not verify_archive(archive_path, test=True, password=args.password):
            print("Verification FAILED.")
            return 1
    return 0


def cmd_extract(args: argparse.Namespace) -> int:
    archive = resolve_path(args.archive)
    if getattr(args, "verify", False):
        print("Verifying before extraction …")
        sums = resolve_path(args.sums) if getattr(args, "sums", None) else None
        if not verify_archive(archive, sums):
            print("Verification failed: nothing was extracted.")
            return 1
    dest    = (resolve_path(args.output)
               if args.output else os.path.dirname(archive))
    os.makedirs(win_long_path(dest), exist_ok=True)
    try:
        ArchiveExtractor(archive, dest, args.password, args.delete_volumes,
                         getattr(args, "delete_log", False)).extract()
    except SystemExit as exc:
        # ArchiveExtractor.extract() itself calls sys.exit(msg) on a couple
        # of fatal conditions (missing py7zr, no volumes found) - fine when
        # this is the whole process, not fine from a GUI thread.
        if exc.code not in (None, 0):
            print(exc.code)
        return 1
    except Exception as exc:
        print(f"Extraction failed: {exc}")
        return 1
    return 0


def cmd_split(args: argparse.Namespace,
              progress_callback: ProgressCallback = None,
              confirm_proceed: Optional[Callable[[str], bool]] = None) -> int:
    """The split command; returns the exit code. confirm_proceed, if given, replaces the y/n prompt."""
    sources = [resolve_path(p) for p in args.source]
    sources = [p for p in sources if p and os.path.isdir(p)]
    if not sources:
        print("No valid source directories.")
        return 1

    max_bytes = human_to_bytes(args.size)
    if not max_bytes:
        print(f"Invalid size: '{args.size}'")
        return 1

    out_dir   = resolve_path(args.output) if args.output else None
    checksums = not args.no_checksums

    if not args.dry_run and not args.yes:
        msg = (f"Split {len(sources)} folder(s) into"
               f" ≤ {format_size(max_bytes)} parts"
               f"  (threads={args.threads},"
               f" resume={args.resume},"
               f" checksums={checksums}).")
        print(msg)
        proceed = (confirm_proceed(msg) if confirm_proceed
                   else input("Proceed? (y/n): ").strip().lower() == "y")
        if not proceed:
            return 0

    for idx, src in enumerate(sources, 1):
        if len(sources) > 1:
            print(f"\n{'═'*58}")
            print(f"  [{idx}/{len(sources)}]  {src}")
            print(f"{'═'*58}")
        dest = out_dir if out_dir else os.path.dirname(os.path.abspath(src))
        FolderSplitter(
            src, max_bytes, dest,
            resume=args.resume,
            threads=args.threads,
            checksums=checksums,
            progress_callback=progress_callback,
        ).run(dry_run=args.dry_run)
    return 0


def cmd_verify(args: argparse.Namespace) -> int:
    """--folder: split part folders (checksums.sha256). --archive: archives and all their volumes, against their
    .sha256 files or against --sums. --sums alone: every file named in a SHA256SUMS file, under --root.
    (getattr throughout: the GUI builds this namespace itself.)"""
    folder_args  = getattr(args, "folder", None) or []
    archive_args = getattr(args, "archive", None) or []
    sums = resolve_path(args.sums) if getattr(args, "sums", None) else None
    test, pw = getattr(args, "test", False), getattr(args, "password", None)
    if not (folder_args or archive_args or sums):
        print("Nothing to verify: give --folder, --archive or --sums.")
        return 1
    if sums and not os.path.isfile(sums):
        print(f"Sums file not found: {sums}")
        return 1
    results: List[bool] = []
    folders = [p for p in (resolve_path(f) for f in folder_args) if p and os.path.isdir(p)]
    if folder_args and not folders:
        print("No valid part folders.")
        results.append(False)
    for folder in folders:
        print(f"\nVerifying: {folder}")
        results.append(FolderVerifier(folder).verify())
    for a in archive_args:
        ra = resolve_path(a)
        print(f"\nVerifying archive: {ra}")
        results.append(verify_archive(ra, sums, test, pw))
    if sums and not archive_args:
        print(f"\nVerifying: {sums}")
        root = resolve_path(args.root) if getattr(args, "root", None) else None
        results.append(verify_sums_file(sums, root))
    all_ok = all(results)
    if len(results) > 1:
        print(f"\n{'═'*42}")
        print(f"  {'All passed ✓' if all_ok else 'Some FAILED ✗'}  ({len(results)} checks)")
        print(f"{'═'*42}")
    return 0 if all_ok else 1


# =============================================================================
# CLI
# =============================================================================

def main():
    if len(sys.argv) == 1:
        interactive_mode()
        return

    parser = argparse.ArgumentParser(
        description="Advanced Archive & Folder-Split Tool – ZIP / 7z / folder",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples
────────
  Create split 7z with native 7z.exe (store, max speed):
    ce.py create -s "B:\\Data" -o "F:\\Backup" -f 7z -m store -v 4G --use-native-7z -y

  Exact level (1-9) or named preset for deflate / LZMA2:
    ce.py create -s "B:\\Data" -o "F:\\Backup" -l 6
    ce.py create -s "B:\\Data" -o "F:\\Backup" -l medium-high

  Dry-run volume plan before committing:
    ce.py create -s "B:\\Data" -o "F:\\Backup" -v 4G --dry-run

  Extract grouped volumes, delete each after:
    ce.py extract --archive "F:\\Backup\\Data.part001.7z" -o "D:\\Out" --delete-volumes

  Verify an archive (all volumes) against its .sha256 files, plus an integrity test:
    ce.py verify --archive "F:\\Backup\\Data.part001.7z" --test
  Verify files against a SHA256SUMS file (sha256sum -c style):
    ce.py verify --sums SHA256SUMS --root "D:\\Downloads"
  Create and check the result, or extract only if the archive matches its checksum:
    ce.py create -s "B:\\Data" -o "F:\\Backup" -f zip -y --verify
    ce.py extract --archive "F:\\Backup\\Data.zip" -o "D:\\Out" --verify

  Split into 25 GB parts (4 threads, resume, checksums):
    ce.py split -s "D:\\BigFolder" --size 25G -o "E:\\Out" --threads 4 --resume

  Split multiple folders, dry run:
    ce.py split -s "D:\\A" "D:\\B" --size 4G --dry-run

  Verify all parts:
    ce.py verify --folder "E:\\Out\\BigFolder_part1" "E:\\Out\\BigFolder_part2"
""")

    sub = parser.add_subparsers(dest="command")

    # ── create ────────────────────────────────────────────────────────────────
    cp = sub.add_parser("create", help="Create a ZIP or 7z archive")
    cp.add_argument("-s", "--source",      nargs="+", required=True)
    cp.add_argument("-o", "--output",      required=True)
    cp.add_argument("-n", "--name",
                    help="Archive file name. Used exactly as given if it ends in .zip or .7z, "
                         "otherwise the format's extension is added")
    cp.add_argument("-f", "--format",      choices=["zip","7z"], default="7z")
    cp.add_argument("-m", "--method",      choices=["deflate","store"],
                    default="deflate")
    cp.add_argument("-l", "--level",       type=parse_level,
                    default=DEFAULT_LEVEL, metavar="LEVEL",
                    help="Compression level for deflate: "
                         + ", ".join(LEVELS) + " or 1-9 "
                         f"(default: {DEFAULT_LEVEL}; ignored with -m store)")
    cp.add_argument("-v", "--volume",      help="Volume size e.g. 4G")
    cp.add_argument("--password")
    cp.add_argument("--exclude",           nargs="+")
    cp.add_argument("--resume",            action="store_true")
    cp.add_argument("--log")
    cp.add_argument("--dry-run",           action="store_true",
                    help="Show plan/estimate, do not write files")
    cp.add_argument("--use-native-7z",     action="store_true",
                    help="Use 7z.exe for store mode (max throughput)")
    cp.add_argument("-y","--yes",          action="store_true")
    cp.add_argument("--sample-size",       type=int, default=100)
    cp.add_argument("--verify",            action="store_true",
                    help="After creating: re-read every file against its .sha256 and run the integrity test")

    # ── extract ───────────────────────────────────────────────────────────────
    ep = sub.add_parser("extract", help="Extract a ZIP or 7z archive")
    ep.add_argument("--archive",           required=True)
    ep.add_argument("-o","--output")
    ep.add_argument("--password")
    ep.add_argument("--delete-volumes",    action="store_true",
                    help="After a successful extraction delete the archive's own file(s) and their .sha256; nothing else")
    ep.add_argument("--delete-log",        action="store_true",
                    help="After a successful extraction delete the <archive>.log that create wrote")
    ep.add_argument("--verify",            action="store_true",
                    help="Check SHA-256 of the archive (all volumes) first; extract nothing if it does not match")
    ep.add_argument("--sums", metavar="FILE",
                    help="With --verify: use this SHA256SUMS file instead of the .sha256 next to the archive")

    # ── split ─────────────────────────────────────────────────────────────────
    sp = sub.add_parser("split",
        help="Split folder(s) into OS-merge-friendly size-limited parts")
    sp.add_argument("-s", "--source",      nargs="+", required=True,
                    help="Source folder(s) to split")
    sp.add_argument("--size",              required=True,
                    help="Max part size, e.g. 25G, 700M, 1.5T")
    sp.add_argument("-o", "--output",
                    help="Output directory (default: next to each source)")
    sp.add_argument("--threads",           type=int, default=2,
                    help="Parallel copy threads (default: 2)")
    sp.add_argument("--resume",            action="store_true",
                    help="Skip files already copied in a previous run")
    sp.add_argument("--no-checksums",      action="store_true",
                    help="Skip SHA-256 manifest generation")
    sp.add_argument("--dry-run",           action="store_true")
    sp.add_argument("-y","--yes",          action="store_true")

    # ── verify ────────────────────────────────────────────────────────────────
    vp = sub.add_parser("verify",
        help="Verify split part folders, archives (.sha256) or a SHA256SUMS file")
    vp.add_argument("--folder",            nargs="+",
                    help="Split part folder(s): checked against their checksums.sha256")
    vp.add_argument("--archive",           nargs="+",
                    help="Archive(s) and all their volumes: checked against the .sha256 next to each file")
    vp.add_argument("--sums",              metavar="FILE",
                    help="A SHA256SUMS file (sha256sum -c style): with --archive it replaces the .sha256 files, "
                         "alone it checks every file it names")
    vp.add_argument("--root",              help="Folder the names in --sums are relative to (default: the folder of FILE)")
    vp.add_argument("--test",              action="store_true", help="With --archive: also run the integrity test (CRC of every member)")
    vp.add_argument("--password",          help="For --test on encrypted archives")

    args = parser.parse_args()

    if args.command == "create":
        sys.exit(cmd_create(args))
    elif args.command == "extract":
        sys.exit(cmd_extract(args))
    elif args.command == "split":
        sys.exit(cmd_split(args))
    elif args.command == "verify":
        sys.exit(cmd_verify(args))
    else:
        interactive_mode()


if __name__ == "__main__":
    main()
