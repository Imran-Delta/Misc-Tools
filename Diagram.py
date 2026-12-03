#!/usr/bin/env python3
"""
Diagram.py - Mermaid graph of how the Python files under a folder import each other.

    python Diagram.py [ROOT] [-x PATTERN]... [--exclude-file FILE] [--no-default-excludes] [-o FILE]

One node per .py/.pyw file, one arrow per import between files found under ROOT.
Prints a Mermaid `flowchart LR` to stdout, or to FILE with -o.

Exclusions: repeat -x / --exclude, and/or put one pattern per line in --exclude-file ('#' starts a comment).
  no '/' in the pattern   matched against every part of the path:   venv   *.pyc   test_*.py
  '/' in the pattern      matched against the path relative to ROOT: bot_data/temp_chem.py   Tools/*
A matching folder is not entered at all. Patterns are globs (*, ?, [abc]); matching follows the OS case rules.
Default excludes (--no-default-excludes turns them off): .git  .venv  venv  __pycache__
"""
import argparse
import ast
import os
import re
import sys
from fnmatch import fnmatch
from pathlib import Path

DEFAULT_EXCLUDES = (".git", ".venv", "venv", "__pycache__")
SUFFIXES = (".py", ".pyw")


def excluded(rel: str, patterns) -> bool:
    """rel = path relative to the root, '/'-separated."""
    parts = rel.split("/")
    for pat in patterns:
        if "/" in pat:
            if fnmatch(rel, pat):
                return True
        elif any(fnmatch(p, pat) for p in parts):
            return True
    return False


def find_sources(root: Path, patterns) -> list[Path]:
    """Relative paths of every source file under root, skipping excluded folders without entering them."""
    found: list[Path] = []
    for dirpath, dirs, files in os.walk(root):
        rel_dir = Path(dirpath).relative_to(root).as_posix()
        prefix = "" if rel_dir == "." else rel_dir + "/"
        dirs[:] = sorted(d for d in dirs if not excluded(prefix + d, patterns))
        for f in sorted(files):
            if f.endswith(SUFFIXES) and not excluded(prefix + f, patterns):
                found.append(Path(prefix + f))
    return found


def safe_id(rel: Path) -> str:
    return "n_" + re.sub(r"\W", "_", "_".join(rel.with_suffix("").parts))


def imports_of(path: Path) -> list[str]:
    """Module names imported by one file. A file that does not parse is reported and treated as importing nothing."""
    try:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    except (SyntaxError, UnicodeDecodeError, OSError) as e:
        print(f"warning: {path}: {e.__class__.__name__}: {e}", file=sys.stderr)
        return []
    out: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            out.extend(a.name for a in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            out.append(node.module)
    return out


def build(root: Path, patterns) -> str:
    files = find_sources(root, patterns)
    mod_map = {".".join(p.with_suffix("").parts): p for p in files}
    edges: set[tuple[Path, Path]] = set()
    for p in files:
        for t in imports_of(root / p):
            for mod, target in mod_map.items():
                if target != p and (t == mod or t.startswith(mod + ".") or mod.endswith("." + t)):
                    edges.add((p, target))
    lines = ["flowchart LR"]
    lines += [f'    {safe_id(p)}["{p.as_posix()}"]' for p in files]
    lines += [f"    {safe_id(a)} --> {safe_id(b)}" for a, b in sorted(edges)]
    return "\n".join(lines) + "\n"


def main() -> int:
    ap = argparse.ArgumentParser(description="Mermaid import graph of the Python files under a folder.")
    ap.add_argument("root", nargs="?", default=".", help="folder to scan (default: current folder)")
    ap.add_argument("-x", "--exclude", action="append", default=[], metavar="PATTERN",
                    help="exclude a name, glob or relative path (repeatable)")
    ap.add_argument("--exclude-file", metavar="FILE", help="read exclude patterns from FILE, one per line")
    ap.add_argument("--no-default-excludes", action="store_true", help="also scan " + ", ".join(DEFAULT_EXCLUDES))
    ap.add_argument("-o", "--output", metavar="FILE", help="write the diagram to FILE instead of stdout")
    a = ap.parse_args()

    root = Path(a.root)
    if not root.is_dir():
        print(f"error: not a folder: {root}", file=sys.stderr)
        return 2
    patterns = [] if a.no_default_excludes else list(DEFAULT_EXCLUDES)
    patterns += a.exclude
    if a.exclude_file:
        try:
            for line in Path(a.exclude_file).read_text(encoding="utf-8").splitlines():
                line = line.split("#", 1)[0].strip()
                if line:
                    patterns.append(line)
        except OSError as e:
            print(f"error: cannot read {a.exclude_file}: {e}", file=sys.stderr)
            return 2
    patterns = [p.replace("\\", "/").strip("/") for p in patterns]

    text = build(root, patterns)
    if a.output:
        Path(a.output).write_text(text, encoding="utf-8", newline="\n")
    else:
        if hasattr(sys.stdout, "reconfigure"):
            sys.stdout.reconfigure(encoding="utf-8")
        sys.stdout.write(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
