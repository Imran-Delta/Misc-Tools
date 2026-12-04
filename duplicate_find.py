#!/usr/bin/env python3
"""
duplicate_find.py - find duplicate files under one or more folders, biggest wins first. READ-ONLY: it never changes, moves or deletes anything.

    python duplicate_find.py ROOT [ROOT...] [--min-size 1M] [-x PATTERN]... [--exclude-file FILE]
                             [--top N] [--json FILE] [--csv FILE] [--cache FILE] [-q]

How it decides (cheap checks first, so big disks stay fast):
  1. same size                                   (no file is read)
  2. same SHA-256 of first 64 KiB + last 64 KiB  (reads 128 KiB per candidate)
  3. same SHA-256 of the whole file              (only for what is still equal)
Files that are the same file (hardlinks, or reached through two overlapping ROOTs) count once: deleting one of them frees nothing.
Symlinks are not followed. Empty files are ignored. Files that cannot be read are counted and listed at the end, never fatal.

Output: groups sorted by reclaimable space (size x (copies - 1)), largest first, then a total. --top N shows only the N biggest groups.
  --json FILE   all groups as JSON      --csv FILE   one row per file: group,sha256,size,path
  --cache FILE  remember full hashes (key: path + size + modified time) so a second run only reads what changed

Exclusions (repeat -x, and/or one pattern per line in --exclude-file; '#' starts a comment):
  no '/' in the pattern   matched against every part of the path:   node_modules   *.tmp   .git
  '/' in the pattern      matched against the path relative to its ROOT: cache/*   backup/2020
A matching folder is not entered at all. No default excludes: a duplicate finder should not guess what you consider junk.
"""
import argparse
import csv
import hashlib
import json
import os
import sys
import tempfile
from fnmatch import fnmatch

EDGE = 65536          # bytes read from the start and from the end for the partial hash
CHUNK = 1 << 20


def parse_size(text: str) -> int:
    """'500', '64K', '1.5M', '2G', '1T' (1024-based, case-insensitive) -> bytes."""
    t = text.strip().upper().rstrip("B")
    mult = {"K": 1 << 10, "M": 1 << 20, "G": 1 << 30, "T": 1 << 40}
    try:
        if t and t[-1] in mult:
            return int(float(t[:-1]) * mult[t[-1]])
        return int(t)
    except ValueError:
        raise argparse.ArgumentTypeError(f"not a size: {text!r} (examples: 500, 64K, 1.5M, 2G)")


def human(n: float) -> str:
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if n < 1024 or unit == "TiB":
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.2f} {unit}"
        n /= 1024


def excluded(rel: str, patterns) -> bool:
    """rel = path relative to its root, '/'-separated."""
    parts = rel.split("/")
    for pat in patterns:
        if "/" in pat:
            if fnmatch(rel, pat):
                return True
        elif any(fnmatch(p, pat) for p in parts):
            return True
    return False


def say(quiet: bool, msg: str, end="\n"):
    if not quiet:
        print(msg, end=end, file=sys.stderr, flush=True)


# --------------------------------------------------------------------------- scan

def scan(roots, patterns, min_size, quiet):
    """-> (by_size {size: [path]}, skipped_unreadable [(path, err)], hardlinked_away int)"""
    by_size, bad = {}, []
    seen_ids, seen_paths = set(), set()
    linked = 0
    count = 0
    for root in roots:
        for dirpath, dirs, names in os.walk(root, onerror=lambda e: bad.append((e.filename, str(e)))):
            rel_dir = os.path.relpath(dirpath, root).replace(os.sep, "/")
            prefix = "" if rel_dir == "." else rel_dir + "/"
            dirs[:] = sorted(d for d in dirs
                             if not excluded(prefix + d, patterns) and not os.path.islink(os.path.join(dirpath, d)))
            for n in sorted(names):
                if excluded(prefix + n, patterns):
                    continue
                full = os.path.join(dirpath, n)
                try:
                    if os.path.islink(full):
                        continue
                    st = os.stat(full)
                except OSError as e:
                    bad.append((full, str(e)))
                    continue
                if not os.path.isfile(full) or st.st_size < min_size or st.st_size == 0:
                    continue
                ab = os.path.abspath(full)
                if ab in seen_paths:
                    continue
                seen_paths.add(ab)
                if st.st_ino:                       # 0 = filesystem gives no ids: no hardlink detection
                    key = (st.st_dev, st.st_ino)
                    if key in seen_ids:
                        linked += 1
                        continue
                    seen_ids.add(key)
                by_size.setdefault(st.st_size, []).append(full)
                count += 1
                if count % 500 == 0:
                    say(quiet, f"\r  scanning … {count} files", end="")
    say(quiet, f"\r  scanned {count} candidate files" + " " * 20)
    return by_size, bad, linked


# --------------------------------------------------------------------------- hashing

def partial_hash(path: str, size: int) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        h.update(f.read(EDGE))
        if size > 2 * EDGE:
            f.seek(-EDGE, os.SEEK_END)
            h.update(f.read(EDGE))
    return h.hexdigest()


def full_hash(path: str) -> str:
    h = hashlib.sha256()
    buf = bytearray(CHUNK)
    view = memoryview(buf)
    with open(path, "rb", buffering=0) as f:
        while True:
            n = f.readinto(buf)
            if not n:
                break
            h.update(view[:n])
    return h.hexdigest()


class Cache:
    """path -> [size, mtime_ns, sha256]; an entry counts only if size and mtime still match."""

    def __init__(self, path):
        self.path, self.old, self.new = path, {}, {}
        if path and os.path.isfile(path):
            try:
                with open(path, encoding="utf-8") as f:
                    data = json.load(f)
                if isinstance(data, dict):
                    self.old = data
            except (OSError, ValueError):
                print(f"warning: cache {path} is unreadable, starting with an empty one", file=sys.stderr)

    def get(self, full: str, size: int, mtime: int):
        e = self.old.get(os.path.abspath(full))
        if isinstance(e, list) and len(e) == 3 and e[0] == size and e[1] == mtime:
            return e[2]
        return None

    def put(self, full: str, size: int, mtime: int, digest: str):
        self.new[os.path.abspath(full)] = [size, mtime, digest]

    def save(self):
        if not self.path:
            return
        try:
            d = os.path.dirname(os.path.abspath(self.path))
            fd, tmp = tempfile.mkstemp(dir=d, prefix=".dupcache_")
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(self.new, f)
            os.replace(tmp, self.path)
        except OSError as e:
            print(f"warning: cache not saved: {e}", file=sys.stderr)


def find_duplicates(by_size, cache: Cache, quiet):
    """-> (groups [(size, sha, [paths])], unreadable [(path, err)])"""
    bad, groups = [], []
    cands = [(s, p) for s, ps in by_size.items() if len(ps) > 1 for p in ps]
    done = 0
    total = len(cands)

    def tick():
        nonlocal done
        done += 1
        if done % 25 == 0 or done == total:
            say(quiet, f"\r  hashing … {done}/{total}", end="")

    for size in sorted(by_size, reverse=True):
        paths = by_size[size]
        if len(paths) < 2:
            continue
        # step 2: partial hash
        part = {}
        for p in paths:
            try:
                part.setdefault(partial_hash(p, size), []).append(p)
            except OSError as e:
                bad.append((p, str(e)))
            tick()
        # step 3: full hash, only for partial-hash twins
        for twins in part.values():
            if len(twins) < 2:
                continue
            full = {}
            for p in twins:
                try:
                    mt = os.stat(p).st_mtime_ns
                    d = cache.get(p, size, mt)
                    if d is None:
                        d = full_hash(p)
                    cache.put(p, size, mt, d)
                    full.setdefault(d, []).append(p)
                except OSError as e:
                    bad.append((p, str(e)))
            for d, ps in full.items():
                if len(ps) > 1:
                    groups.append((size, d, sorted(ps)))
    say(quiet, "\r" + " " * 40 + "\r", end="")
    groups.sort(key=lambda g: (-(g[0] * (len(g[2]) - 1)), g[1]))
    return groups, bad


# --------------------------------------------------------------------------- output

def main() -> int:
    ap = argparse.ArgumentParser(description="Find duplicate files (read-only), biggest reclaimable space first.")
    ap.add_argument("roots", nargs="+", metavar="ROOT", help="folder(s) to scan")
    ap.add_argument("--min-size", type=parse_size, default=1, metavar="SIZE",
                    help="ignore files smaller than SIZE (e.g. 64K, 1M; default 1 byte)")
    ap.add_argument("-x", "--exclude", action="append", default=[], metavar="PATTERN",
                    help="exclude a name, glob or relative path (repeatable)")
    ap.add_argument("--exclude-file", metavar="FILE", help="read exclude patterns from FILE, one per line")
    ap.add_argument("--top", type=int, default=0, metavar="N", help="show only the N biggest groups (default: all)")
    ap.add_argument("--json", metavar="FILE", help="write all groups as JSON")
    ap.add_argument("--csv", metavar="FILE", help="write one row per file: group,sha256,size,path")
    ap.add_argument("--cache", metavar="FILE", help="remember full hashes between runs (path + size + mtime)")
    ap.add_argument("-q", "--quiet", action="store_true", help="no progress on stderr")
    a = ap.parse_args()

    for r in a.roots:
        if not os.path.isdir(r):
            print(f"error: not a folder: {r}", file=sys.stderr)
            return 2
    patterns = list(a.exclude)
    if a.exclude_file:
        try:
            with open(a.exclude_file, encoding="utf-8") as f:
                for line in f:
                    line = line.split("#", 1)[0].strip()
                    if line:
                        patterns.append(line)
        except OSError as e:
            print(f"error: cannot read {a.exclude_file}: {e}", file=sys.stderr)
            return 2
    patterns = [p.replace("\\", "/").strip("/") for p in patterns]
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")

    by_size, bad_scan, linked = scan(a.roots, patterns, a.min_size, a.quiet)
    cache = Cache(a.cache)
    groups, bad_hash = find_duplicates(by_size, cache, a.quiet)
    cache.save()

    total_reclaim = sum(s * (len(ps) - 1) for s, _, ps in groups)
    shown = groups[:a.top] if a.top > 0 else groups
    for i, (size, digest, ps) in enumerate(shown, 1):
        print(f"[{i}] {len(ps)} copies x {human(size)}  ->  {human(size * (len(ps) - 1))} reclaimable   sha256 {digest[:16]}…")
        for p in ps:
            print(f"      {p}")
    if not groups:
        print("No duplicates found.")
    else:
        extra = f" (showing the {len(shown)} biggest)" if len(shown) < len(groups) else ""
        print(f"\n{len(groups)} duplicate group(s){extra}; {sum(len(ps) for _, _, ps in groups)} files; "
              f"{human(total_reclaim)} reclaimable.")
    if linked:
        print(f"{linked} file(s) skipped because they are hardlinks of a file already counted.")

    if a.json:
        data = [{"size": s, "sha256": d, "copies": len(ps), "reclaimable": s * (len(ps) - 1), "files": ps}
                for s, d, ps in groups]
        with open(a.json, "w", encoding="utf-8", newline="\n") as f:
            json.dump(data, f, indent=2, ensure_ascii=False)
    if a.csv:
        with open(a.csv, "w", encoding="utf-8", newline="") as f:
            w = csv.writer(f)
            w.writerow(["group", "sha256", "size", "path"])
            for i, (s, d, ps) in enumerate(groups, 1):
                for p in ps:
                    w.writerow([i, d, s, p])

    bad = bad_scan + bad_hash
    if bad:
        print(f"\n{len(bad)} item(s) could not be read:", file=sys.stderr)
        for p, e in bad[:20]:
            print(f"  {p}: {e}", file=sys.stderr)
        if len(bad) > 20:
            print(f"  … and {len(bad) - 20} more", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
