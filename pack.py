#!/usr/bin/env python3
"""
pack.py - pack a folder into ONE self-extracting Python file.

    python pack.py DIR [-o OUT.py] [-x PATTERN]... [--exclude-file FILE] [--no-default-excludes] [--max-file-mb N]

OUT.py (default: <DIR name>_bundle.py) needs nothing but the Python standard library; this file is not needed to unpack it.
Run it where the files should appear:

    python OUT.py [DEST] [--force] [--list] [--check]

  DEST      folder to extract into (default: current folder)
  --force   overwrite files that already exist (default: existing files are left alone, only missing ones are written)
  --list    show what is inside, write nothing
  --check   verify the payload's SHA-256, write nothing
The payload is a zip, base64-coded, with its SHA-256 stored next to it; it is checked before anything is written. Member names that
would land outside DEST (absolute paths, '..') are refused before anything is written.

Exclusions (repeat -x, and/or one pattern per line in --exclude-file; '#' starts a comment):
  no '/' in the pattern   matched against every part of the path:   venv   *.pyc   data_backup
  '/' in the pattern      matched against the path relative to DIR: logs/*   cfg/local.toml
A matching folder is not entered at all. Default excludes (--no-default-excludes turns them off): .git  .venv  venv  __pycache__
The output file itself is always left out. --max-file-mb N skips any single file bigger than N MiB (default: no limit).
"""
import argparse
import base64
import hashlib
import io
import os
import sys
import zipfile
from fnmatch import fnmatch

DEFAULT_EXCLUDES = (".git", ".venv", "venv", "__pycache__")

# The extractor that is written into every bundle. @@NAME@@, @@SHA@@, @@COUNT@@, @@SIZE@@, @@DATA@@ are filled in by pack.py.
_TEMPLATE = r'''#!/usr/bin/env python3
"""
Self-extracting bundle of "@@NAME@@": @@COUNT@@ files, @@SIZE@@ bytes unpacked. Made by pack.py. Standard library only.

    python <this file> [DEST] [--force] [--list] [--check]

Default: write into the current folder, leave files that already exist alone. --force overwrites them.
"""
import argparse
import base64
import hashlib
import io
import os
import shutil
import stat
import sys
import zipfile

SHA256 = "@@SHA@@"
ZIP_DATA = """
@@DATA@@
"""


def payload() -> bytes:
    raw = base64.b64decode("".join(ZIP_DATA.split()))
    if hashlib.sha256(raw).hexdigest() != SHA256:
        sys.exit("error: the payload is damaged (SHA-256 does not match). Nothing was written.")
    return raw


def target_of(dest: str, name: str) -> str:
    n = name.replace("\\", "/")
    root = os.path.abspath(dest)
    bad = n.startswith("/") or ".." in n.split("/") or (len(n) > 1 and n[1] == ":")
    target = os.path.abspath(os.path.join(root, *n.split("/")))
    try:
        inside = os.path.commonpath([root, target]) == root
    except ValueError:
        inside = False
    if bad or not inside:
        sys.exit(f"error: refusing member {name!r}: it would be written outside {dest!r}. Nothing was written.")
    return target


def main() -> int:
    ap = argparse.ArgumentParser(description="Extract the files packed into this bundle.")
    ap.add_argument("dest", nargs="?", default=".", help="folder to extract into (default: current folder)")
    ap.add_argument("--force", action="store_true", help="overwrite files that already exist")
    ap.add_argument("--list", action="store_true", help="list the contents, write nothing")
    ap.add_argument("--check", action="store_true", help="verify the payload, write nothing")
    a = ap.parse_args()

    z = zipfile.ZipFile(io.BytesIO(payload()))
    items = [(i, target_of(a.dest, i.filename)) for i in z.infolist() if not i.is_dir()]
    if a.check:
        print(f"ok: {len(items)} files, SHA-256 matches")
        return 0
    if a.list:
        for i, _ in items:
            print(f"{i.file_size:>12}  {i.filename}")
        return 0
    wrote = skipped = failed = 0
    for i, t in items:
        if os.path.exists(t) and not a.force:
            skipped += 1
            continue
        try:
            os.makedirs(os.path.dirname(t), exist_ok=True)
            with z.open(i) as s, open(t, "wb") as d:
                shutil.copyfileobj(s, d)
            x = (i.external_attr >> 16) & 0o111          # keep the executable bits only
            if x and os.name == "posix":
                os.chmod(t, stat.S_IMODE(os.stat(t).st_mode) | x)
            wrote += 1
        except OSError as e:
            failed += 1
            print(f"error: {i.filename}: {e}", file=sys.stderr)
    print(f"wrote {wrote}, left {skipped} existing alone, {failed} failed" + ("" if a.force or not skipped else " (--force overwrites)"))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
'''


def excluded(rel: str, patterns) -> bool:
    """rel = path relative to the packed folder, '/'-separated."""
    parts = rel.split("/")
    for pat in patterns:
        if "/" in pat:
            if fnmatch(rel, pat):
                return True
        elif any(fnmatch(p, pat) for p in parts):
            return True
    return False


def collect(root: str, patterns, out_abs: str, max_bytes: int):
    """(files, too_big): files = [(relative '/' path, full path)] sorted; folders that match an exclude are never entered."""
    files, too_big = [], []
    for dirpath, dirs, names in os.walk(root):
        rel_dir = os.path.relpath(dirpath, root).replace(os.sep, "/")
        prefix = "" if rel_dir == "." else rel_dir + "/"
        dirs[:] = sorted(d for d in dirs if not excluded(prefix + d, patterns))
        for n in sorted(names):
            full = os.path.join(dirpath, n)
            rel = prefix + n
            if excluded(rel, patterns) or os.path.abspath(full) == out_abs:
                continue
            size = os.path.getsize(full)
            if max_bytes and size > max_bytes:
                too_big.append((rel, size))
            else:
                files.append((rel, full))
    return files, too_big


def build(files, name: str) -> tuple[str, int, int, str]:
    """-> (bundle source, unpacked bytes, zip bytes, sha256 of the zip)"""
    buf = io.BytesIO()
    total = 0
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED, compresslevel=9, strict_timestamps=False) as z:
        for rel, full in files:
            z.write(full, rel)
            total += os.path.getsize(full)
    raw = buf.getvalue()
    sha = hashlib.sha256(raw).hexdigest()
    b64 = base64.b64encode(raw).decode("ascii")
    data = "\n".join(b64[i:i + 100] for i in range(0, len(b64), 100))
    src = (_TEMPLATE.replace("@@NAME@@", name.replace('"', "'")).replace("@@SHA@@", sha)
           .replace("@@COUNT@@", str(len(files))).replace("@@SIZE@@", str(total)).replace("@@DATA@@", data))
    return src, total, len(raw), sha


def main() -> int:
    ap = argparse.ArgumentParser(description="Pack a folder into one self-extracting Python file.")
    ap.add_argument("dir", help="folder to pack")
    ap.add_argument("-o", "--output", metavar="OUT.py", help="bundle to write (default: <DIR name>_bundle.py)")
    ap.add_argument("-x", "--exclude", action="append", default=[], metavar="PATTERN",
                    help="exclude a name, glob or relative path (repeatable)")
    ap.add_argument("--exclude-file", metavar="FILE", help="read exclude patterns from FILE, one per line")
    ap.add_argument("--no-default-excludes", action="store_true", help="also pack " + ", ".join(DEFAULT_EXCLUDES))
    ap.add_argument("--max-file-mb", type=float, default=0, metavar="N", help="skip files bigger than N MiB (default: no limit)")
    a = ap.parse_args()

    if not os.path.isdir(a.dir):
        print(f"error: not a folder: {a.dir}", file=sys.stderr)
        return 2
    root = os.path.abspath(a.dir)
    name = os.path.basename(root) or "bundle"
    out = a.output or f"{name}_bundle.py"
    patterns = [] if a.no_default_excludes else list(DEFAULT_EXCLUDES)
    patterns += a.exclude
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

    files, too_big = collect(root, patterns, os.path.abspath(out), int(a.max_file_mb * 1048576))
    for rel, size in too_big:
        print(f"skipped (over --max-file-mb): {rel} ({size / 1048576:.1f} MiB)")
    if not files:
        print("error: nothing to pack (everything excluded?)", file=sys.stderr)
        return 1
    src, total, zipped, sha = build(files, name)
    with open(out, "w", encoding="utf-8", newline="\n") as f:
        f.write(src)
    print(f"{out}: {len(files)} files, {total / 1048576:.2f} MiB -> {zipped / 1048576:.2f} MiB zipped, "
          f"{len(src.encode()) / 1048576:.2f} MiB as text, payload sha256 {sha[:16]}...")
    return 0


if __name__ == "__main__":
    sys.exit(main())
