#!/usr/bin/env python3
"""glob_expand.py - wildcard expansion for programs that get no shell (cmd and PowerShell do not expand * ? [..] for programs,
and an interactive prompt never gets a shell at all).  Stdlib only, one file: import it, run it, or copy-paste it.

    import glob_expand as gx
    gx.expand("~/Pictures/*.jpg", kind="file")             -> ['/home/me/Pictures/a.jpg', ...]
    gx.expand_all(["(a*.txt, b/**/*.log)", "x.bin"])        -> (paths, unmatched)   # paths unique, in spec order
    gx.expand_one("out/run-*", what="--dest")               -> exactly one path (ValueError when it names several)

    stdio:  python glob_expand.py [-f|-d] [-a] [-l] [-0] [--exact] [--flat] [SPEC ...]
            no SPEC -> one spec per line from stdin (NUL-separated with -0). One path per line out (NUL-terminated with -0).
            exit 0 = every spec matched, 1 = some did not (they are listed on stderr), 2 = bad usage.

What one spec understands (the rules the three earlier copies in message.py / manifest.py / udp.py each had part of):
    ~  $VAR ${VAR} (and %VAR% on Windows)      "quoted" or 'quoted' as a whole
    * ? [abc] [a-z] [!x]                        ** crosses folders (turn off with recursive=False)
    (a, b, c)                                   a list; commas inside [..] {..} (..) or quotes do not split
Rules:
    - A path that exists exactly as typed wins over wildcard reading ('a[1].txt' is that file, not a pattern).
    - Nothing matched and the name is case-sensitive here (Linux, Termux): retried ignoring case. Windows is case-blind already.
    - Matches of one spec are sorted; specs keep the order they were given; the same file is never returned twice.
    - Backslash is the Windows separator, so there is no escape character; use the exact-name rule above for odd names.
"""
import glob as _glob
import os
import sys

_MAGIC = frozenset("*?[")
_CASE_BLIND = os.path.normcase("A") == "a"                       # True on Windows
_KIND = {"any": os.path.exists, "file": os.path.isfile, "dir": os.path.isdir}


def has_magic(s: str) -> bool:
    return any(c in _MAGIC for c in s)


def _clean(spec: str) -> str:
    """Strip blanks and one pair of outer quotes, then ~ and variables."""
    s = spec.strip()
    if len(s) >= 2 and s[0] == s[-1] and s[0] in "\"'":
        s = s[1:-1]
    return os.path.expandvars(os.path.expanduser(s))


def _forgiving(pat: str) -> str:
    """Case-insensitive twin of a glob pattern: every letter outside [...] becomes [xX]; sets are copied as they are."""
    out, i, n = [], 0, len(pat)
    while i < n:
        ch = pat[i]
        if ch == "[":
            j = i + 1
            if j < n and pat[j] == "!": j += 1
            if j < n and pat[j] == "]": j += 1                     # a ']' first in a set is a literal
            k = pat.find("]", j)
            if k == -1:                                            # no closing bracket: glob treats '[' as a literal
                out.append(pat[i:]); break
            out.append(pat[i:k + 1]); i = k + 1
            continue
        out.append(f"[{ch.lower()}{ch.upper()}]" if ch.lower() != ch.upper() else ch)
        i += 1
    return "".join(out)


def _split_top(s: str) -> list:
    """Split on commas that are not inside ( [ { ) ] } or a quoted item. A quote only opens at the start of an item (it's.txt is fine)."""
    out, cur, depth, quote, fresh = [], [], 0, "", True
    for c in s:
        if quote:
            cur.append(c)
            if c == quote: quote = ""
        elif c in "\"'" and fresh:
            quote = c; cur.append(c); fresh = False
        elif c in "([{":
            depth += 1; cur.append(c); fresh = False
        elif c in ")]}":
            depth = max(0, depth - 1); cur.append(c); fresh = False
        elif c == "," and depth == 0:
            out.append("".join(cur)); cur = []; fresh = True
        else:
            cur.append(c)
            if not c.isspace(): fresh = False
    out.append("".join(cur))
    return [x.strip() for x in out if x.strip()]


def split_list(spec: str) -> list:
    """'(a, b, c)' -> ['a', 'b', 'c']; anything else -> [spec]. Only a whole-string pair counts: '(a)*(b)' is one pattern."""
    s = spec.strip()
    if len(s) < 2 or s[0] != "(" or s[-1] != ")":
        return [spec]
    depth = 0
    for i, c in enumerate(s):
        if c == "(": depth += 1
        elif c == ")":
            depth -= 1
            if depth == 0 and i != len(s) - 1: return [spec]       # the first '(' closed early
    return _split_top(s[1:-1]) if depth == 0 else [spec]


def _hit(pat: str, ok, recursive: bool) -> list:
    return sorted(m for m in _glob.glob(pat, recursive=recursive) if ok(m))


def expand(spec: str, kind: str = "any", recursive: bool = True, absolute: bool = False,
           literal: bool = False, nocase: bool = True) -> list:
    """One spec (no list syntax) -> the existing paths it names. kind: 'any' | 'file' | 'dir'.
    absolute: return absolute, normalised paths. literal: nothing matched -> [the cleaned spec itself] (so the caller can report it
    as missing or create it). nocase: allow the case-insensitive retry described above."""
    ok = _KIND[kind]
    p = _clean(spec)
    if not p:
        return []
    if os.path.exists(p) and ok(p):                                # exact name wins over wildcard reading
        found = [p]
    else:
        found = _hit(p, ok, recursive)
        if not found and nocase and not _CASE_BLIND and any(c.isalpha() for c in p):
            found = _hit(_forgiving(p), ok, recursive)
    if not found:
        return [p] if literal else []
    return [os.path.abspath(m) for m in found] if absolute else found


def expand_all(specs, kind: str = "any", recursive: bool = True, absolute: bool = False, nocase: bool = True) -> tuple:
    """Several specs (each may be a '(a, b)' list) -> (paths, unmatched). paths: unique, in spec order. unmatched: the items that named nothing."""
    paths, unmatched, seen = [], [], set()
    for spec in ([specs] if isinstance(specs, str) else specs):
        whole = _clean(spec)
        items = [spec] if (whole and os.path.exists(whole)) else split_list(spec)    # an existing '(odd) name' beats list syntax
        for item in items:
            got = expand(item, kind, recursive, absolute, False, nocase)
            if not got:
                unmatched.append(item.strip())
            for m in got:
                key = os.path.normcase(os.path.abspath(m))
                if key not in seen:
                    seen.add(key); paths.append(m)
    return paths, unmatched


def expand_one(spec: str, what: str = "path", kind: str = "any", must_exist: bool = False, **kw) -> str:
    """A spec that must name exactly one thing (a destination, a root). Several matches -> ValueError. No match -> the cleaned spec
    (the target may not exist yet) unless must_exist, then FileNotFoundError."""
    got = expand(spec, kind=kind, **kw)
    if len(got) > 1:
        raise ValueError(f"{what}: wildcard {spec!r} matched {len(got)} entries; need exactly 1")
    if got:
        return got[0]
    if must_exist:
        raise FileNotFoundError(f"{what}: nothing matches {spec!r}")
    return _clean(spec)


# ── stdio ────────────────────────────────────────────────────────────────
def main(argv=None) -> int:
    import argparse
    for s in (sys.stdout, sys.stderr, sys.stdin):                  # Windows pipes default to a legacy code page
        try: s.reconfigure(encoding="utf-8", errors="replace")
        except Exception: pass
    ap = argparse.ArgumentParser(prog="glob_expand", description="Expand wildcard specs the way a shell would, on any OS.")
    ap.add_argument("specs", nargs="*", help="specs; with none, read them from stdin (one per line)")
    g = ap.add_mutually_exclusive_group()
    g.add_argument("-f", "--files", action="store_true", help="regular files only")
    g.add_argument("-d", "--dirs", action="store_true", help="directories only")
    ap.add_argument("-a", "--abs", action="store_true", help="absolute paths")
    ap.add_argument("-l", "--literal", action="store_true", help="print an unmatched spec as it is (still exit 1)")
    ap.add_argument("-0", "--null", action="store_true", help="NUL-separated input and output")
    ap.add_argument("--exact", action="store_true", help="no case-insensitive retry")
    ap.add_argument("--flat", action="store_true", help="** does not cross folders")
    try:
        a = ap.parse_args(argv)
    except SystemExit as e:
        return 2 if e.code else 0
    specs = a.specs
    if not specs:
        if sys.stdin is None or sys.stdin.isatty():
            ap.print_usage(sys.stderr); return 2
        data = sys.stdin.read()
        specs = [x for x in (data.split("\0") if a.null else data.splitlines()) if x.strip()]
    kind = "file" if a.files else "dir" if a.dirs else "any"
    paths, unmatched = expand_all(specs, kind, not a.flat, a.abs, not a.exact)
    if a.literal:
        paths += [_clean(u) for u in unmatched]
    end = "\0" if a.null else "\n"
    sys.stdout.write("".join(p + end for p in paths))
    sys.stdout.flush()
    for u in unmatched:
        print(f"glob_expand: nothing matches {u!r}", file=sys.stderr)
    return 1 if unmatched else 0


if __name__ == "__main__":
    sys.exit(main())
