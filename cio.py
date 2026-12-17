#!/usr/bin/env python3
"""
cio.py - batch file jobs from ONE text file.  Engine + CLI.  (GUI: cio.pyw)  Standard library only.

    python cio.py check FILE          read the file, show every problem, change nothing
    python cio.py plan  FILE          what would happen: files, sizes, conflicts, destructive counts, order
    python cio.py run   FILE          plan, ask before destructive work, run
    python cio.py init  [FILE]        write a commented starter project
    python cio.py ops                 operations and their options
        --set NAME=VALUE (repeat)   --row N (repeat)   --dry-run   --resume   --yes   --workers N   --json   -q   -v

A project file is plain text.  A line with ` => ` (outside quotes) is a ROW: `SOURCE [actions] [options] => DEST`.
Every other line is CONTROL.  `#` starts a comment.

    Bkp = I:\\Backups                                  # variable, used as $Bkp
    skip *.pyc  __pycache__  .git                     # never select these
    default do = copy preserve                        # rows that name no action do this
    default conflict = skip                           # skip | overwrite | rename | newer | ask
    default on-error = continue                       # continue | stop
    default elevate = fail                            # fail | auto (retry permission failures elevated: UAC / sudo)
    workers 4        log backup.cio.jsonl

    C:\\Projects\\*.log  move preserve verify ; run 'notify.cmd'  else run 'alert.cmd'  =>  $Bkp/logs
    D:\\Photos\\*                                                                       =>  $Bkp/photos
    D:\\Docs\\**\\*.pdf   exclude=*draft*                                                =>        (empty = same as the row above)
    C:\\tmp\\*.tmp       delete

Quotes: 'single' is literal (Windows paths, regex); "double" expands $Var and %ENV% and knows \\" and \\\\.
Exit codes: 0 all ok, 1 some files failed, 2 usage/parse/plan error, 3 cancelled or stopped by on-error=stop.
Library: project = load(path_or_text, overrides); plan = make_plan(project); result = run(plan, opts, on_event, cancel).
"""
from __future__ import annotations

import argparse
import errno
import fnmatch
import hashlib
import json
import os
import platform
import re
import shlex
import shutil
import stat
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from dataclasses import dataclass, field
from typing import Callable, Dict, List, Optional, Tuple

# --------------------------------------------------------------------------- vocabulary

# op -> (needs a destination, allowed options)
OPS: Dict[str, Tuple[bool, set]] = {
    "copy":     (True,  {"preserve", "conflict", "flat", "verify"}),
    "move":     (True,  {"preserve", "conflict", "flat", "verify"}),
    "hardlink": (True,  {"conflict", "flat", "fallback"}),
    "symlink":  (True,  {"conflict", "flat"}),
    "delete":   (False, set()),
    "verify":   (True,  {"sha256", "mtime", "flat"}),
    "rename":   (False, {"pattern", "replacement", "conflict"}),
    "sync":     (True,  {"mirror", "compare", "preserve"}),
    "hash":     (False, {"algorithm", "output"}),
}
OP_HELP = {
    "copy": "copy files/folders into DEST (keeps the structure below the pattern's base folder)",
    "move": "copy, then delete the source only after the copy checked out; same volume = rename",
    "hardlink": "hard link into DEST",
    "symlink": "symbolic link into DEST",
    "delete": "permanent delete (no recycle bin: it cannot be guaranteed)",
    "verify": "read-only: compare source with DEST (missing, size; sha256 / mtime on request)",
    "rename": "rename in place by regex (pattern= replacement=)",
    "sync": "one-way mirror into DEST; mirror deletes extra files in DEST",
    "hash": "checksums; output=FILE writes standard SHA256SUMS lines",
}
FLAG_OPTS = {"preserve", "flat", "verify", "mirror", "sha256", "mtime"}
VALUE_OPTS = {"conflict", "fallback", "compare", "pattern", "replacement", "algorithm", "output"}
ROW_FLAGS = {"required", "serial"}
ROW_VALUES = {"exclude", "depth", "hidden", "elevate", "on-error"}
CONFLICTS = ("skip", "overwrite", "rename", "newer", "ask")
RESERVED = ("skip", "default", "workers", "log")
DEFAULTS = {"do": None, "conflict": "skip", "on-error": "continue", "elevate": "fail"}
MTIME_TOLERANCE = 2.0          # seconds (FAT stores 2 s resolution)


class CioError(Exception):
    pass


class ParseError(CioError):
    def __init__(self, msg, line=0):
        super().__init__(f"line {line}: {msg}" if line else msg)
        self.msg, self.line = msg, line


class ProjectError(CioError):
    def __init__(self, errors):
        self.errors = errors
        super().__init__("\n".join(str(e) for e in errors))


class PlanError(CioError):
    pass


class OpError(CioError):
    """A file operation failed in an expected way (message is shown to the user)."""


# --------------------------------------------------------------------------- data

@dataclass
class Step:
    kind: str                      # "op" | "run"
    name: str = ""
    opts: dict = field(default_factory=dict)
    try_: bool = False
    cmd: str = ""
    shell: bool = False

    def sig(self):
        return [self.kind, self.name, sorted(self.opts.items()), self.try_, self.cmd, self.shell]


@dataclass
class Row:
    index: int                     # 1-based among rows
    line: int                      # line in the file
    source: str
    steps: List[Step]
    exclude: List[str] = field(default_factory=list)
    depth: int = 0
    hidden: bool = True
    required: bool = False
    serial: bool = False
    elevate: Optional[str] = None
    on_error: Optional[str] = None
    dest_mode: str = "none"        # "path" | "same" | "none"
    dest: Optional[str] = None     # filled for "path"; for "same" filled from the row above
    dest_exists: bool = False
    else_cmd: str = ""
    else_shell: bool = False

    @property
    def needs_dest(self):
        return any(s.kind == "op" and OPS[s.name][0] for s in self.steps)


@dataclass
class Project:
    path: Optional[str]
    base_dir: str
    variables: Dict[str, Tuple[str, str]] = field(default_factory=dict)   # name -> (text, kind)
    skip: List[str] = field(default_factory=list)
    defaults: dict = field(default_factory=lambda: dict(DEFAULTS))
    workers: int = 4
    log: Optional[str] = None
    rows: List[Row] = field(default_factory=list)
    errors: List[ParseError] = field(default_factory=list)


# --------------------------------------------------------------------------- tokenizer

@dataclass
class Tok:
    kind: str                      # w word | s single | d double | o key=quoted | ; separator
    text: str
    key: str = ""
    vkind: str = "w"


def _quoted(s: str, i: int, line: int):
    """s[i] is a quote. -> (text, index after the closing quote, 's' | 'd')."""
    q = s[i]
    if q == "'":
        j = s.find("'", i + 1)
        if j < 0:
            raise ParseError("unterminated ' quote", line)
        return s[i + 1:j], j + 1, "s"
    out, j = [], i + 1
    while j < len(s):
        c = s[j]
        if c == "\\" and j + 1 < len(s) and s[j + 1] in '"\\':
            out.append(s[j + 1]); j += 2; continue
        if c == '"':
            return "".join(out), j + 1, "d"
        out.append(c); j += 1
    raise ParseError('unterminated " quote', line)


def _outside(line: str):
    """Yield the indexes of characters outside quotes. A quote opens only at the start of a word or after '=' / ';'."""
    i, n = 0, len(line)
    while i < n:
        ch = line[i]
        prev = line[i - 1] if i else " "
        if ch in "'\"" and (prev.isspace() or prev in "=;"):
            q = ch
            i += 1
            while i < n and line[i] != q:
                i += 2 if (q == '"' and line[i] == "\\" and i + 1 < n and line[i + 1] in '"\\') else 1
            i += 1
            continue
        yield i
        i += 1


def strip_comment(line: str) -> str:
    for i in _outside(line):
        if line[i] == "#" and (i == 0 or line[i - 1].isspace()):
            return line[:i]
    return line


def split_arrow(line: str):
    """-> (left, dest_text) or (line, None). The arrow is ` => ` outside quotes."""
    out = set(_outside(line))
    for i in sorted(out):
        if line[i] == "=" and i + 1 in out and line[i + 1] == ">" and (i == 0 or line[i - 1].isspace()) \
                and (i + 2 >= len(line) or line[i + 2].isspace()):
            return line[:i], line[i + 2:]
    return line, None


def tokenize(s: str, line: int) -> List[Tok]:
    toks, i, n = [], 0, len(s)
    while i < n:
        c = s[i]
        if c.isspace():
            i += 1; continue
        if c == ";":
            toks.append(Tok(";", ";")); i += 1; continue
        if c in "'\"":
            text, i, kind = _quoted(s, i, line)
            toks.append(Tok(kind, text)); continue
        j = i
        while j < n and not s[j].isspace() and s[j] != ";":
            if s[j] == "=" and j > i and j + 1 < n and s[j + 1] in "'\"":
                text, j2, kind = _quoted(s, j + 1, line)
                toks.append(Tok("o", text, key=s[i:j], vkind=kind))
                i = j2
                break
            j += 1
        else:
            toks.append(Tok("w", s[i:j])); i = j
    return toks


# --------------------------------------------------------------------------- variables

_VAR = re.compile(r"\$\$|\$\{(\w+)\}|\$(\w+)|%(\w+)%")


def expand(proj: Project, text: str, line: int, depth: int = 0) -> str:
    if depth > 10:
        raise ParseError("variables refer to each other in a loop", line)

    def sub(m):
        if m.group(0) == "$$":
            return "$"
        name = m.group(1) or m.group(2)
        if name:
            if name not in proj.variables:
                raise ParseError(f"undefined variable ${name}", line)
            val, kind = proj.variables[name]
            return val if kind == "s" else expand(proj, val, line, depth + 1)
        env = m.group(3)
        return os.environ.get(env, m.group(0))
    return _VAR.sub(sub, text)


def _val(proj, tok_text, kind, line):
    return tok_text if kind == "s" else expand(proj, tok_text, line)


# --------------------------------------------------------------------------- parser

_ASSIGN = re.compile(r"^([A-Za-z_]\w*)\s*=(?!>)\s*(.*)$")


def _is_control(s: str) -> bool:
    """True for `Name = value`, `skip ...`, `default ...`, `workers N`, `log PATH` (s: comment-stripped, trimmed)."""
    m = _ASSIGN.match(s)
    word = s.split(None, 1)[0]
    return bool((m and m.group(1) not in RESERVED) or (word in RESERVED and (len(s) == len(word) or s[len(word)].isspace())))


def _parse_value(raw: str, line: int):
    """control value text -> (text, kind). A fully quoted value is unwrapped."""
    raw = raw.strip()
    if raw[:1] in ("'", '"'):
        text, j, kind = _quoted(raw, 0, line)
        if raw[j:].strip():
            raise ParseError("unexpected text after the closing quote", line)
        return text, kind
    return raw, "w"


def _check_choice(name, val, choices, line):
    if val not in choices:
        raise ParseError(f"{name} must be one of {', '.join(choices)} (got '{val}')", line)
    return val


def _parse_steps(proj: Project, toks: List[Tok], line: int, row_level: bool):
    """-> (steps, row_opts, loose_opts, else_cmd, else_shell). Row options are only collected when row_level."""
    steps: List[Step] = []
    row_opts: dict = {"exclude": []}
    loose: dict = {}
    cur: Optional[Step] = None
    pending_try = False
    else_cmd, else_shell = "", False
    i = 0

    def close():
        nonlocal cur
        cur = None

    def read_run(i):
        shell = False
        if i < len(toks) and toks[i].kind == "w" and toks[i].text == "shell":
            shell = True; i += 1
        if i >= len(toks) or toks[i].kind not in ("w", "s", "d"):
            raise ParseError("run needs a command, e.g.  run 'notify.cmd'", line)
        return _val(proj, toks[i].text, toks[i].kind, line), shell, i + 1

    while i < len(toks):
        t = toks[i]
        if t.kind == ";":
            if pending_try:
                raise ParseError("'try' must be followed by an action", line)
            close(); i += 1; continue
        if t.kind in ("s", "d"):
            raise ParseError(f"unexpected quoted text '{t.text}' (options are key=value)", line)
        if t.kind == "w":
            w = t.text
            if w == "try" and cur is None:
                pending_try = True; i += 1; continue
            if w == "else" and row_level and not pending_try:
                if i + 1 >= len(toks) or toks[i + 1].text != "run":
                    raise ParseError("'else' must be followed by  run 'command'", line)
                else_cmd, else_shell, i = read_run(i + 2)
                close()
                continue
            if cur is None and w == "run":
                cmd, shell, i = read_run(i + 1)
                steps.append(Step("run", "run", cmd=cmd, shell=shell, try_=pending_try))
                pending_try = False
                continue
            if cur is None and w in OPS:
                cur = Step("op", w, try_=pending_try)
                pending_try = False
                steps.append(cur)
                i += 1; continue
            if pending_try:
                raise ParseError("'try' must be followed by an action", line)
            if w in ROW_FLAGS:
                if not row_level:
                    raise ParseError(f"'{w}' belongs on a row, not in 'default do'", line)
                row_opts[w] = True; i += 1; continue
            if w in FLAG_OPTS:
                (cur.opts if cur else loose)[w] = True; i += 1; continue
            if "=" in w and w.index("=") > 0:
                k, v = w.split("=", 1)
                v = expand(proj, v, line)
                t = Tok("o", v, key=k, vkind="s")      # already expanded
            else:
                near = [o for o in list(OPS) + sorted(FLAG_OPTS | ROW_FLAGS) if o.startswith(w[:2])][:3]
                hint = f" (did you mean {', '.join(near)}?)" if near else ""
                raise ParseError(f"unknown word '{w}'{hint}", line)
        # key=value (plain or quoted value)
        k, v = t.key, (t.text if t.vkind == "s" else expand(proj, t.text, line)) if t.key and t.kind == "o" and t.vkind != "w" else t.text
        if k in ROW_VALUES:
            if not row_level:
                raise ParseError(f"'{k}=' belongs on a row, not in 'default do'", line)
            if k == "exclude":
                row_opts["exclude"].append(v)
            else:
                row_opts[k] = v
        elif k in VALUE_OPTS:
            (cur.opts if cur else loose)[k] = v
        else:
            raise ParseError(f"unknown option '{k}='", line)
        i += 1
    if pending_try:
        raise ParseError("'try' must be followed by an action", line)
    return steps, row_opts, loose, else_cmd, else_shell


def _validate_step(step: Step, line: int):
    if step.kind != "op":
        return
    allowed = OPS[step.name][1]
    for k, v in step.opts.items():
        if k not in allowed:
            valid = ", ".join(sorted(allowed)) or "none"
            raise ParseError(f"'{step.name}' has no option '{k}' (valid: {valid})", line)
        if k == "conflict":
            _check_choice("conflict", v, CONFLICTS, line)
        elif k == "fallback":
            _check_choice("fallback", v, ("copy",), line)
        elif k == "compare":
            _check_choice("compare", v, ("sha256", "size"), line)
        elif k == "algorithm":
            _check_choice("algorithm", v, ("sha256", "sha512", "sha1", "md5"), line)
    if step.name == "rename":
        if "pattern" not in step.opts:
            raise ParseError("rename needs pattern=  (and usually replacement=)", line)
        try:
            re.compile(step.opts["pattern"])
        except re.error as e:
            raise ParseError(f"rename pattern is not a valid regex: {e}", line)


def parse(text: str, base_dir: str = ".", path: Optional[str] = None, overrides: Optional[dict] = None) -> Project:
    """Parse project text. Problems are collected in project.errors (call raise_errors to raise)."""
    proj = Project(path=path, base_dir=os.path.abspath(base_dir))
    rows_src: List[Tuple[int, str, Optional[str]]] = []     # (line no, left, dest_text or None)
    ctl: List[Tuple[int, str]] = []
    for no, raw in enumerate(text.splitlines(), 1):
        if raw.startswith("\ufeff"):
            raw = raw[1:]
        try:
            line = strip_comment(raw).rstrip()
        except ParseError as e:
            proj.errors.append(ParseError(e.msg, no)); continue
        if not line.strip():
            continue
        left, dest = split_arrow(line)
        if dest is not None:
            rows_src.append((no, left.strip(), dest))
            continue
        s = line.strip()
        if _is_control(s):
            ctl.append((no, s))
        else:
            rows_src.append((no, s, None))

    # ---- control first: variables may be used before they are defined
    for no, s in ctl:
        try:
            m = _ASSIGN.match(s)
            if m and m.group(1) not in RESERVED:
                proj.variables[m.group(1)] = _parse_value(m.group(2), no)
        except ParseError as e:
            proj.errors.append(ParseError(e.msg, no))
    for k, v in (overrides or {}).items():
        proj.variables[k] = (v, "s")
    for no, s in ctl:
        m = _ASSIGN.match(s)
        if m and m.group(1) not in RESERVED:
            continue
        try:
            word, _, rest = s.partition(" ")
            rest = rest.strip()
            if word == "skip":
                proj.skip += [_val(proj, t.text, t.kind, no) for t in tokenize(rest, no) if t.kind in ("w", "s", "d")]
            elif word == "workers":
                if not rest.isdigit() or int(rest) < 1:
                    raise ParseError("workers needs a number, e.g.  workers 4", no)
                proj.workers = int(rest)
            elif word == "log":
                v, k = _parse_value(rest, no)
                proj.log = v if k == "s" else expand(proj, v, no)
            elif word == "default":
                dm = re.match(r"^([\w-]+)\s*=\s*(.*)$", rest)
                if not dm:
                    raise ParseError("default needs  default NAME = VALUE", no)
                key, val = dm.group(1), dm.group(2).strip()
                if key == "do":
                    steps, ro, loose, _, _ = _parse_steps(proj, tokenize(val, no), no, row_level=False)
                    if loose or not steps:
                        raise ParseError("default do needs at least one action, e.g.  default do = copy preserve", no)
                    for st in steps:
                        _validate_step(st, no)
                    proj.defaults["do"] = steps
                elif key == "conflict":
                    proj.defaults["conflict"] = _check_choice("conflict", val, CONFLICTS, no)
                elif key == "on-error":
                    proj.defaults["on-error"] = _check_choice("on-error", val, ("continue", "stop"), no)
                elif key == "elevate":
                    proj.defaults["elevate"] = _check_choice("elevate", val, ("fail", "auto"), no)
                else:
                    raise ParseError(f"unknown default '{key}' (do, conflict, on-error, elevate)", no)
        except ParseError as e:
            proj.errors.append(ParseError(e.msg, no))

    # ---- rows
    last_dest: Optional[str] = None
    for idx, (no, left, dest_text) in enumerate(rows_src, 1):
        try:
            row = _parse_row(proj, idx, no, left, dest_text)
            if row.needs_dest:
                if row.dest_mode == "same":
                    if last_dest is None:
                        raise ParseError("no destination, and no row above has one", no)
                    row.dest = last_dest
                else:
                    last_dest = row.dest
            elif row.dest_mode == "path":
                raise ParseError("this row's actions take no destination (delete, rename, hash); remove the part after =>", no)
            proj.rows.append(row)
        except ParseError as e:
            proj.errors.append(ParseError(e.msg, no))
            proj.rows.append(Row(idx, no, left, []))      # keep numbering stable; it will not run
            proj.rows[-1].dest_mode = "broken"
    return proj


def _parse_row(proj: Project, idx: int, no: int, left: str, dest_text: Optional[str]) -> Row:
    toks = tokenize(left, no)
    if not toks or toks[0].kind not in ("w", "s", "d"):
        raise ParseError("row has no source", no)
    source = _val(proj, toks[0].text, toks[0].kind, no)
    steps, ro, loose, else_cmd, else_shell = _parse_steps(proj, toks[1:], no, row_level=True)
    if not steps:
        default = proj.defaults["do"]
        if not default:
            raise ParseError("row names no action and there is no 'default do'", no)
        steps = [Step(s.kind, s.name, dict(s.opts), s.try_, s.cmd, s.shell) for s in default]
        for s in steps:
            if s.kind == "op":
                s.opts.update({k: v for k, v in loose.items() if k in OPS[s.name][1]})
        for k in loose:
            if not any(s.kind == "op" and k in OPS[s.name][1] for s in steps):
                raise ParseError(f"option '{k}' does not fit the default action", no)
    elif loose:
        raise ParseError(f"option '{next(iter(loose))}' comes before any action", no)
    for s in steps:
        _validate_step(s, no)
    row = Row(idx, no, source, steps, exclude=ro["exclude"], else_cmd=else_cmd, else_shell=else_shell)
    row.required, row.serial = bool(ro.get("required")), bool(ro.get("serial"))
    if "depth" in ro:
        if not ro["depth"].isdigit() or int(ro["depth"]) < 1:
            raise ParseError("depth must be a number >= 1", no)
        row.depth = int(ro["depth"])
    if "hidden" in ro:
        row.hidden = _check_choice("hidden", ro["hidden"], ("yes", "no"), no) == "yes"
    if "elevate" in ro:
        row.elevate = _check_choice("elevate", ro["elevate"], ("fail", "auto"), no)
    if "on-error" in ro:
        row.on_error = _check_choice("on-error", ro["on-error"], ("continue", "stop"), no)
    # ---- destination half
    d = (dest_text or "").strip()
    if not d or d == '"':
        row.dest_mode = "same" if row.needs_dest else "none"
    else:
        dt = tokenize(d, no)
        if not dt or dt[0].kind not in ("w", "s", "d") or len(dt) > 2:
            raise ParseError("destination is one path (quote it if it has spaces), optionally followed by 'exists'", no)
        if len(dt) == 2:
            if dt[1].kind != "w" or dt[1].text != "exists":
                raise ParseError(f"unexpected '{dt[1].text}' after the destination (only 'exists' is allowed)", no)
            row.dest_exists = True
        row.dest = _val(proj, dt[0].text, dt[0].kind, no)
        row.dest_mode = "path"
    return row


def load(src: str, overrides: Optional[dict] = None) -> Project:
    """src = path of a .cio file, or the project text itself. Raises ProjectError listing every problem."""
    if "\n" not in src and os.path.isfile(src):
        with open(src, encoding="utf-8-sig") as f:
            text = f.read()
        proj = parse(text, os.path.dirname(os.path.abspath(src)), os.path.abspath(src), overrides)
    else:
        proj = parse(src, os.getcwd(), None, overrides)
    if proj.errors:
        raise ProjectError(proj.errors)
    return proj


# --------------------------------------------------------------------------- layout (used by the GUI editors)

def quote_path(p: str) -> str:
    """A path as one word of a project line: bare when safe, 'single' (literal) otherwise, "double" if it holds a '."""
    if p and re.fullmatch(r"[^\s'\";#$%=]+", p):
        return p
    if "'" not in p:
        return "'" + p + "'"
    return '"' + p.replace("\\", "\\\\").replace('"', '\\"').replace("$", "$$") + '"'


def split_layout(text: str):
    """Project text -> (control_lines, rows). rows = [(left, dest)]; a comment or blank line after the first row is
    kept in place as (line, ''). A comment at the end of a row line travels with its dest."""
    ctl: List[str] = []
    rows: List[Tuple[str, str]] = []
    for n, raw in enumerate(text.splitlines()):
        if n == 0:
            raw = raw.lstrip("\ufeff")
        raw = raw.rstrip()
        try:
            nc = strip_comment(raw)
        except ParseError:
            nc = raw
        com = raw[len(nc):].strip()
        s = nc.strip()
        if not s:
            (rows if rows else ctl).append((raw, "") if rows else raw)
        elif _is_control(s) and split_arrow(nc)[1] is None:
            ctl.append(raw)
        else:
            left, dest = split_arrow(nc)
            d = (dest or "").strip()
            rows.append((left.strip(), (d + "  " + com).strip() if com else d))
    while ctl and not ctl[-1].strip():
        ctl.pop()
    return ctl, rows


def compose(ctl: List[str], rows: List[Tuple[str, str]]):
    """Editor content -> (project text, {row index (0-based): file line (1-based)}). Control first, then rows."""
    out = [c.rstrip() for c in ctl]
    while out and not out[-1]:
        out.pop()
    if out and rows:
        out.append("")
    where = {}
    for i, (left, dest) in enumerate(rows):
        left, d = left.rstrip(), dest.strip()
        if not left.strip() and not d:
            out.append("")
            continue
        if left.lstrip().startswith("#") and not d:
            out.append(left)
            continue
        try:
            body = strip_comment(left).rstrip()
        except ParseError:
            body = left
        tail = left[len(body):].strip() if body != left else ""
        out.append((body + " =>" + (" " + d if d else "")) + ("  " + tail if tail else ""))
        where[i] = len(out)
    return "\n".join(out) + "\n", where


# --------------------------------------------------------------------------- selecting files

@dataclass
class Entry:
    src: str
    rel: str                # '/'-separated, relative to the base folder
    is_dir: bool = False
    size: int = 0


def _wild(s: str) -> bool:
    return any(c in s for c in "*?[")


def excluded(rel: str, patterns) -> bool:
    parts = rel.split("/")
    for pat in patterns:
        pat = pat.replace("\\", "/").strip("/")
        if not pat:
            continue
        if "/" in pat:
            if fnmatch.fnmatch(rel, pat):
                return True
        elif any(fnmatch.fnmatch(p, pat) for p in parts):
            return True
    return False


def _is_hidden(name: str, full: str) -> bool:
    if name.startswith("."):
        return True
    if os.name == "nt":
        try:
            return bool(os.stat(full).st_file_attributes & stat.FILE_ATTRIBUTE_HIDDEN)
        except OSError:
            return False
    return False


class _Collector:
    def __init__(self, base: str, row: Row, skip: List[str]):
        self.base, self.row = base, row
        self.patterns = list(skip) + list(row.exclude)
        self.entries: Dict[str, Entry] = {}

    def rel(self, full: str) -> str:
        return os.path.relpath(full, self.base).replace(os.sep, "/")

    def allowed(self, full: str, name: str) -> bool:
        rel = self.rel(full)
        if self.patterns and excluded(rel, self.patterns):
            return False
        if not self.row.hidden and _is_hidden(name, full):
            return False
        if self.row.depth and len(rel.split("/")) > self.row.depth:
            return False
        return True

    def add_file(self, full: str):
        try:
            size = os.stat(full).st_size
        except OSError:
            size = 0
        self.entries.setdefault(full, Entry(full, self.rel(full), False, size))

    def add_tree(self, top: str):
        """A matched folder: the folder itself and everything below it."""
        self.entries.setdefault(top, Entry(top, self.rel(top), True))
        for dirpath, dirs, files in os.walk(top):
            dirs[:] = sorted(d for d in dirs if self.allowed(os.path.join(dirpath, d), d))
            for d in dirs:
                full = os.path.join(dirpath, d)
                self.entries.setdefault(full, Entry(full, self.rel(full), True))
            for f in sorted(files):
                full = os.path.join(dirpath, f)
                if self.allowed(full, f):
                    self.add_file(full)

    def add_match(self, full: str, name: str):
        if not self.allowed(full, name):
            return
        if os.path.isdir(full) and not os.path.islink(full):
            self.add_tree(full)
        else:
            self.add_file(full)

    def match(self, dirpath: str, rest: List[str]):
        part, last = rest[0], len(rest) == 1
        if part == "**":
            if last:
                rest = ["**", "*"]
            else:
                self.match(dirpath, rest[1:])
            try:
                subs = sorted(e.name for e in os.scandir(dirpath) if e.is_dir(follow_symlinks=False))
            except OSError:
                return
            for d in subs:
                full = os.path.join(dirpath, d)
                if self.allowed(full, d):
                    self.match(full, rest)
            return
        try:
            names = sorted(e.name for e in os.scandir(dirpath))
        except OSError:
            return
        for n in names:
            if not fnmatch.fnmatch(n, part):
                continue
            full = os.path.join(dirpath, n)
            if last:
                self.add_match(full, n)
            elif os.path.isdir(full):
                self.match(full, rest[1:])


def collect_entries(proj: Project, row: Row) -> Tuple[str, List[Entry]]:
    """-> (base folder, entries). Files first (sorted), then folders deepest-first (so deletes and cleanups work)."""
    pat = os.path.normpath(os.path.join(proj.base_dir, row.source))
    drive, tail = os.path.splitdrive(pat)
    anchor = drive + (os.sep if tail.startswith(os.sep) else "")
    parts = [p for p in tail.split(os.sep) if p]
    k = next((i for i, p in enumerate(parts) if _wild(p)), None)
    if k is None:
        base = os.path.dirname(pat) or os.sep
        col = _Collector(base, row, proj.skip)
        if os.path.lexists(pat):
            col.add_match(pat, os.path.basename(pat))
    else:
        base = os.path.join(anchor, *parts[:k]) if parts[:k] else (anchor or os.getcwd())
        col = _Collector(base, row, proj.skip)
        if os.path.isdir(base):
            col.match(base, parts[k:])
    files = sorted((e for e in col.entries.values() if not e.is_dir), key=lambda e: e.rel)
    dirs = sorted((e for e in col.entries.values() if e.is_dir), key=lambda e: (-e.rel.count("/"), e.rel))
    return base, files + dirs


# --------------------------------------------------------------------------- planning

@dataclass
class RowPlan:
    row: Row
    base: str = ""
    entries: List[Entry] = field(default_factory=list)
    files: int = 0
    bytes: int = 0
    dest_dir: Optional[str] = None
    conflicts: int = 0
    extras: List[str] = field(default_factory=list)        # sync mirror: files in DEST that the source no longer has
    destructive: Dict[str, int] = field(default_factory=dict)
    reads: List[str] = field(default_factory=list)
    writes: List[str] = field(default_factory=list)
    deps: List[int] = field(default_factory=list)          # indexes (Row.index) this row waits for
    batch: int = 1
    elevate: str = "fail"
    on_error: str = "continue"
    conflict: str = "skip"
    errors: List[str] = field(default_factory=list)
    warnings: List[str] = field(default_factory=list)


@dataclass
class Plan:
    project: Project
    rows: List[RowPlan]
    errors: List[str] = field(default_factory=list)
    warnings: List[str] = field(default_factory=list)

    @property
    def files(self):
        return sum(r.files for r in self.rows)

    @property
    def bytes(self):
        return sum(r.bytes for r in self.rows)

    def destructive_total(self):
        return sum(sum(r.destructive.values()) for r in self.rows)


def _norm(p: str) -> str:
    return os.path.normcase(os.path.abspath(p))


def _overlap(a: str, b: str) -> bool:
    a, b = _norm(a), _norm(b)
    return a == b or a.startswith(b.rstrip(os.sep) + os.sep) or b.startswith(a.rstrip(os.sep) + os.sep)


def dest_path(dest_dir: str, rel: str, flat: bool) -> str:
    return os.path.join(dest_dir, rel.split("/")[-1] if flat else os.path.join(*rel.split("/")))


def make_plan(proj: Project, rows: Optional[List[int]] = None, interactive: bool = False) -> Plan:
    """Expand every row (globbing only; nothing is written) and work out conflicts, destructive counts and order."""
    plan = Plan(proj, [])
    chosen = [r for r in proj.rows if rows is None or r.index in rows]
    for row in chosen:
        rp = RowPlan(row, elevate=row.elevate or proj.defaults["elevate"], on_error=row.on_error or proj.defaults["on-error"])
        plan.rows.append(rp)
        if row.dest_mode == "broken":
            rp.errors.append("row has a syntax problem (see check)")
            continue
        ops = [s for s in row.steps if s.kind == "op"]
        rp.conflict = next((s.opts["conflict"] for s in ops if "conflict" in s.opts), proj.defaults["conflict"])
        if rp.conflict == "ask" and not interactive:
            rp.errors.append("conflict=ask needs someone to answer; run it interactively or choose skip/overwrite/rename/newer")
        rp.base, rp.entries = collect_entries(proj, row)
        rp.files = sum(1 for e in rp.entries if not e.is_dir)
        rp.bytes = sum(e.size for e in rp.entries)
        if not rp.entries:
            (rp.errors if row.required else rp.warnings).append(f"nothing matches {row.source}")
        if row.needs_dest:
            rp.dest_dir = os.path.abspath(os.path.join(proj.base_dir, row.dest))
            if os.path.exists(rp.dest_dir) and not os.path.isdir(rp.dest_dir):
                rp.errors.append(f"destination is a file, not a folder: {rp.dest_dir}")
            elif row.dest_exists and not os.path.isdir(rp.dest_dir):
                rp.errors.append(f"destination must exist (it was marked 'exists'): {rp.dest_dir}")
        # read / write sets (conservative: a row's sources count as the pattern's base folder)
        src_root = os.path.dirname(rp.base) if (os.path.isfile(os.path.join(proj.base_dir, row.source)) and not _wild(row.source)) else rp.base
        rp.reads = [rp.base]
        destructive_src = any(s.name in ("move", "delete", "rename") for s in ops)
        if rp.dest_dir:
            rp.writes.append(rp.dest_dir)
        if destructive_src:
            rp.writes.append(rp.base)
        for s in ops:
            if s.name == "hash" and s.opts.get("output"):
                rp.writes.append(os.path.abspath(os.path.join(proj.base_dir, s.opts["output"])))
        # counts
        d = rp.destructive
        n_move = sum(1 for s in ops if s.name == "move") and rp.files
        n_del = sum(1 for s in ops if s.name == "delete") and rp.files
        if n_move:
            d["move"] = n_move
        if n_del:
            d["delete"] = n_del
        if rp.dest_dir:
            flat_of = {s.name: s.opts.get("flat") for s in ops}
            for e in rp.entries:
                if e.is_dir:
                    continue
                for s in ops:
                    if s.name in ("copy", "move", "hardlink", "symlink") and os.path.lexists(dest_path(rp.dest_dir, e.rel, bool(s.opts.get("flat")))):
                        rp.conflicts += 1
                        break
            if rp.conflict == "overwrite" and rp.conflicts:
                d["overwrite"] = rp.conflicts
        for s in ops:
            if s.name == "sync" and s.opts.get("mirror") and rp.dest_dir and os.path.isdir(rp.dest_dir):
                keep = {os.path.normcase(os.path.normpath(dest_path(rp.dest_dir, e.rel, False))) for e in rp.entries}
                for dirpath, _, files in os.walk(rp.dest_dir):
                    for f in files:
                        full = os.path.join(dirpath, f)
                        if os.path.normcase(os.path.normpath(full)) not in keep:
                            rp.extras.append(full)
                if rp.extras:
                    d["mirror delete"] = len(rp.extras)
        if not any(s.kind == "run" for s in row.steps) or True:
            pass
    # ---- order: a row waits for an earlier row when they touch the same place and one of them writes
    for j, b in enumerate(plan.rows):
        for a in plan.rows[:j]:
            conflict = b.row.serial or a.row.serial
            if not conflict:
                conflict = any(_overlap(w, r) for w in a.writes for r in b.reads + b.writes) or \
                           any(_overlap(w, r) for w in b.writes for r in a.reads)
            if conflict:
                b.deps.append(a.row.index)
        b.batch = 1 + max((next(x.batch for x in plan.rows if x.row.index == i) for i in b.deps), default=0)
    for rp in plan.rows:
        plan.errors += [f"row {rp.row.index} (line {rp.row.line}): {m}" for m in rp.errors]
        plan.warnings += [f"row {rp.row.index} (line {rp.row.line}): {m}" for m in rp.warnings]
    return plan


def human(n: float) -> str:
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if n < 1024 or unit == "TiB":
            return f"{int(n)} B" if unit == "B" else f"{n:.2f} {unit}"
        n /= 1024


def describe_row(row: Row) -> str:
    out = []
    for s in row.steps:
        if s.kind == "run":
            out.append(("try " if s.try_ else "") + "run " + s.cmd)
        else:
            o = " ".join((k if v is True else f"{k}={v}") for k, v in s.opts.items())
            out.append(("try " if s.try_ else "") + s.name + (" " + o if o else ""))
    return " ; ".join(out)


def format_plan(plan: Plan) -> str:
    L = [f"Plan: {len(plan.rows)} row(s), {plan.files} file(s), {human(plan.bytes)}"]
    for rp in plan.rows:
        r = rp.row
        tag = f"  [{', '.join(f'{k} {v}' for k, v in rp.destructive.items())}]" if rp.destructive else ""
        L.append(f" row {r.index:>3} (line {r.line})  {describe_row(r)}")
        L.append(f"          {r.source}  =>  {rp.dest_dir or '-'}")
        L.append(f"          files {rp.files}  size {human(rp.bytes)}  conflicts {rp.conflicts}  batch {rp.batch}"
                 + (f"  waits for {', '.join(map(str, rp.deps))}" if rp.deps else "") + tag)
    for w in plan.warnings:
        L.append(f" warning: {w}")
    for e in plan.errors:
        L.append(f" ERROR: {e}")
    if plan.destructive_total():
        L.append(f" destructive actions: {plan.destructive_total()}")
    return "\n".join(L)


# --------------------------------------------------------------------------- file primitives

def sha(path: str, algo: str = "sha256") -> str:
    h = hashlib.new(algo)
    buf = bytearray(1 << 20)
    view = memoryview(buf)
    with open(path, "rb", buffering=0) as f:
        while True:
            n = f.readinto(buf)
            if not n:
                break
            h.update(view[:n])
    return h.hexdigest()


def _free_name(path: str) -> str:
    root, ext = os.path.splitext(path)
    n = 1
    while os.path.lexists(f"{root} ({n}){ext}"):
        n += 1
    return f"{root} ({n}){ext}"


_NOWIN = {"creationflags": 0x08000000} if os.name == "nt" else {}      # CREATE_NO_WINDOW


def _is_perm(e: BaseException) -> bool:
    return isinstance(e, PermissionError) or getattr(e, "winerror", None) == 5 or getattr(e, "errno", None) in (errno.EACCES, errno.EPERM)


def _is_admin() -> bool:
    try:
        if os.name == "nt":
            import ctypes
            return bool(ctypes.windll.shell32.IsUserAnAdmin())
        return os.geteuid() == 0
    except Exception:
        return False


def _copy_file(src: str, dest: str, preserve: bool, verify: bool, always_stat: bool = False):
    os.makedirs(os.path.dirname(dest) or ".", exist_ok=True)
    tmp = dest + ".cio-part"
    try:
        shutil.copyfile(src, tmp)
        if preserve or always_stat:
            shutil.copystat(src, tmp)
        if os.path.getsize(src) != os.path.getsize(tmp):
            raise OpError("size differs after copy")
        if verify and sha(src) != sha(tmp):
            raise OpError("verify failed: the copy differs from the source")
        os.replace(tmp, dest)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


@dataclass
class RowCtx:
    dest_dir: Optional[str]
    conflict: str
    project_dir: str
    hash_lines: List[str] = field(default_factory=list)


class Engine:
    """Runs file operations. Shared by the real run and by the elevated helper."""

    def __init__(self, dry_run=False, ask=None, log=None, stop: Optional[threading.Event] = None):
        self.dry_run, self.ask, self.log = dry_run, ask, log or (lambda m: None)
        self.stop = stop or threading.Event()
        self._ask_lock = threading.Lock()

    # ---- conflicts
    def resolve(self, src: str, dest: str, mode: str) -> Optional[str]:
        """-> the path to write, or None to skip."""
        if not os.path.lexists(dest):
            return dest
        if mode == "skip":
            return None
        if mode == "overwrite":
            return dest
        if mode == "rename":
            return _free_name(dest)
        if mode == "newer":
            return dest if os.stat(src).st_mtime > os.stat(dest).st_mtime + MTIME_TOLERANCE else None
        if mode == "ask":
            if not self.ask:
                raise OpError("destination exists and nobody can be asked (conflict=ask)")
            with self._ask_lock:
                ans = self.ask(src, dest)
            if ans == "cancel":
                self.stop.set()
                raise OpError("cancelled while asking about a conflict")
            return {"overwrite": dest, "rename": _free_name(dest)}.get(ans)
        raise OpError(f"unknown conflict mode {mode}")

    # ---- one chain for one file. Returns (state, message, next step index, current src, current rel)
    def chain(self, rc: RowCtx, steps: List[Step], src: str, rel: str, is_dir: bool, start: int = 0,
              stop_at=None, env_extra=None, allow_defer=False):
        """state: ok | warn | failed | skipped | deferred | cancelled. next index = where a caller continues."""
        state, notes = "ok", []
        idx = start
        while idx < len(steps):
            if self.stop.is_set():
                return "cancelled", "cancelled", idx, src, rel
            st = steps[idx]
            if stop_at and stop_at(st):
                return state, "; ".join(notes), idx, src, rel
            try:
                if st.kind == "run":
                    self.run_command(st.cmd, st.shell, rc, src, rel, env_extra)
                    res = "ok"
                else:
                    res, msg, src, rel = self.do_op(st, rc, src, rel, is_dir)
                    if msg:
                        notes.append(msg)
            except BaseException as e:                         # noqa: BLE001 - every failure becomes a file result
                if isinstance(e, (KeyboardInterrupt, SystemExit)):
                    raise
                if allow_defer and _is_perm(e):
                    return "deferred", f"permission denied: {e}", idx, src, rel
                msg = e.args[0] if isinstance(e, OpError) else f"{e.__class__.__name__}: {e}"
                if st.try_:
                    state = "warn"
                    notes.append(f"{st.name}: {msg} (try)")
                    idx += 1
                    continue
                return "failed", f"{st.name}: {msg}", idx, src, rel
            if res == "skipped":
                return "skipped", "; ".join(notes), idx, src, rel
            idx += 1
        return state, "; ".join(notes), idx, src, rel

    # ---- operations
    def do_op(self, st: Step, rc: RowCtx, src: str, rel: str, is_dir: bool):
        """-> (ok|skipped, message, new src, new rel). Raises on failure."""
        name, o = st.name, st.opts
        conflict = o.get("conflict", rc.conflict)
        flat = bool(o.get("flat"))
        dest = dest_path(rc.dest_dir, rel, flat) if rc.dest_dir and OPS[name][0] else None
        dry = self.dry_run
        if name == "hash":
            if is_dir:
                return "ok", "", src, rel
            algo = o.get("algorithm", "sha256")
            if dry:
                self.log(f"  [dry-run] hash {rel}")
                return "ok", "", src, rel
            digest = sha(src, algo)
            if o.get("output"):
                rc.hash_lines.append(f"{digest}  {rel}")
            else:
                self.log(f"  {digest}  {rel}")
            return "ok", "", src, rel
        if name == "delete":
            if dry:
                self.log(f"  [dry-run] delete {src}")
                return "ok", "", src, rel
            if is_dir:
                try:
                    os.rmdir(src)
                except OSError as e:
                    if _is_perm(e):
                        raise
                    return "skipped", "folder not empty, left in place", src, rel
            else:
                os.unlink(src)
            return "ok", "", src, rel
        if name == "rename":
            if is_dir:
                return "skipped", "", src, rel
            folder, fname = os.path.split(src)
            new, n = re.subn(o["pattern"], o.get("replacement", ""), fname)
            if not n or new == fname:
                return "skipped", "name unchanged", src, rel
            if not new or os.sep in new or "/" in new:
                raise OpError(f"new name is not a valid file name: {new!r}")
            target = self.resolve(src, os.path.join(folder, new), conflict)
            if target is None:
                return "skipped", f"{new} exists", src, rel
            if dry:
                self.log(f"  [dry-run] rename {fname} -> {os.path.basename(target)}")
            else:
                os.replace(src, target)
            return "ok", "", target, "/".join(rel.split("/")[:-1] + [os.path.basename(target)])
        # ---- destination operations
        if is_dir:
            if name in ("verify",):
                return "ok", "", src, rel
            if name == "move":
                if dry:
                    return "ok", "", src, rel
                try:
                    os.rmdir(src)
                except OSError as e:
                    if _is_perm(e):
                        raise
                    pass
                return "ok", "", src, rel
            if name in ("copy", "sync", "hardlink", "symlink"):
                if not dry:
                    os.makedirs(dest, exist_ok=True)
                return "ok", "", src, rel
        if name == "verify":
            if not os.path.isfile(dest):
                raise OpError(f"missing in destination: {rel}")
            if os.path.getsize(src) != os.path.getsize(dest):
                raise OpError(f"size differs: {rel}")
            if o.get("mtime") and abs(os.stat(src).st_mtime - os.stat(dest).st_mtime) > MTIME_TOLERANCE:
                raise OpError(f"modified time differs: {rel}")
            if o.get("sha256") and sha(src) != sha(dest):
                raise OpError(f"content differs: {rel}")
            return "ok", "", src, rel
        if name == "sync":
            if os.path.isfile(dest):
                same = os.path.getsize(src) == os.path.getsize(dest) and \
                    abs(os.stat(src).st_mtime - os.stat(dest).st_mtime) <= MTIME_TOLERANCE
                if o.get("compare") == "sha256" and os.path.getsize(src) == os.path.getsize(dest):
                    same = sha(src) == sha(dest)
                if same:
                    return "skipped", "unchanged", src, rel
            if dry:
                self.log(f"  [dry-run] sync {rel}")
                return "ok", "", src, rel
            _copy_file(src, dest, True, False, always_stat=True)
            return "ok", "", src, rel
        target = self.resolve(src, dest, conflict)
        if target is None:
            return "skipped", "destination exists", src, rel
        if dry:
            self.log(f"  [dry-run] {name} {src} -> {target}")
            return "ok", "", (target if name == "move" else src), rel
        os.makedirs(os.path.dirname(target) or ".", exist_ok=True)
        if os.path.lexists(target) and name in ("hardlink", "symlink"):
            os.unlink(target)
        if name == "copy":
            _copy_file(src, target, bool(o.get("preserve")), bool(o.get("verify")))
            return "ok", "", src, rel
        if name == "move":
            try:
                os.replace(src, target)
            except OSError as e:
                if e.errno != errno.EXDEV:
                    raise
                _copy_file(src, target, bool(o.get("preserve")), bool(o.get("verify")), always_stat=True)
                os.unlink(src)
            return "ok", "", target, rel
        if name == "hardlink":
            try:
                os.link(src, target)
            except OSError as e:
                if e.errno == errno.EXDEV and o.get("fallback") == "copy":
                    _copy_file(src, target, True, False)
                    return "ok", "copied (different volume)", src, rel
                raise
            return "ok", "", src, rel
        if name == "symlink":
            os.symlink(os.path.abspath(src), target)
            return "ok", "", src, rel
        raise OpError(f"operation {name} is not implemented")

    # ---- external commands
    def run_command(self, cmd: str, shell: bool, rc: RowCtx, src: str, rel: str, env_extra):
        if self.dry_run:
            self.log(f"  [dry-run] run {cmd}")
            return
        env = os.environ.copy()
        env.update({"CIO_SOURCE": src, "CIO_RELATIVE": rel, "CIO_DEST": rc.dest_dir or ""})
        env.update(env_extra or {})
        argv = cmd if (shell or os.name == "nt") else shlex.split(cmd)
        try:
            r = subprocess.run(argv, shell=shell, cwd=rc.project_dir, env=env, stdin=subprocess.DEVNULL,
                               stdout=subprocess.PIPE, stderr=subprocess.STDOUT, **_NOWIN)
        except (OSError, ValueError) as e:
            raise OpError(f"cannot start command: {e}")
        out = r.stdout.decode("utf-8", "replace").strip()
        if out:
            self.log("  | " + out[-2000:].replace("\n", "\n  | "))
        if r.returncode != 0:
            raise OpError(f"command exited with {r.returncode}")


# --------------------------------------------------------------------------- running

@dataclass
class RunOptions:
    dry_run: bool = False
    resume: bool = False
    workers: Optional[int] = None
    ask: Optional[Callable[[str, str], str]] = None       # (src, dest) -> overwrite | skip | rename | cancel


@dataclass
class RowResult:
    index: int
    ok: int = 0
    warn: int = 0
    failed: int = 0
    skipped: int = 0
    mirrored: int = 0
    bytes: int = 0
    failures: List[Tuple[str, str]] = field(default_factory=list)


@dataclass
class Result:
    rows: List[RowResult]
    cancelled: bool = False
    stopped: bool = False
    seconds: float = 0.0

    def total(self, k):
        return sum(getattr(r, k) for r in self.rows)

    def exit_code(self) -> int:
        if self.cancelled or self.stopped:
            return 3
        return 1 if self.total("failed") else 0


def _sig(rp: RowPlan) -> str:
    blob = json.dumps([[s.sig() for s in rp.row.steps], rp.dest_dir, rp.row.else_cmd], sort_keys=True)
    return hashlib.sha1(blob.encode()).hexdigest()[:16]


class _Runner:
    def __init__(self, plan: Plan, opts: RunOptions, on_event, cancel: Optional[threading.Event]):
        self.plan, self.opts = plan, opts
        self.on_event = on_event or (lambda e: None)
        self.cancel = cancel or threading.Event()
        self.stop = threading.Event()               # set by cancel, or by on-error=stop
        self.stopped_by_error = False
        self.lock = threading.Lock()
        self.results = {rp.row.index: RowResult(rp.row.index) for rp in plan.rows}
        self.deferred: List[tuple] = []
        self.done_keys: Dict[str, Tuple[int, int]] = {}
        self.log_fh = None
        self.engine = Engine(opts.dry_run, opts.ask, self.log, self.stop)
        proj = plan.project
        self.log_path = None if opts.dry_run else (os.path.abspath(os.path.join(proj.base_dir, proj.log)) if proj.log else
                                                   (proj.path + ".jsonl" if proj.path else None))

    # ---- events
    def emit(self, **ev):
        with self.lock:
            self.on_event(ev)

    def log(self, msg):
        self.emit(type="log", msg=msg)

    # ---- resume log
    def open_log(self):
        if not self.log_path:
            return
        if self.opts.resume and os.path.isfile(self.log_path):
            with open(self.log_path, encoding="utf-8") as f:
                for ln in f:
                    try:
                        d = json.loads(ln)
                        self.done_keys[d["k"]] = (d["size"], d["mtime"])
                    except (ValueError, KeyError):
                        pass
        try:
            self.log_fh = open(self.log_path, "a" if self.opts.resume else "w", encoding="utf-8")
        except OSError as e:
            self.log(f"warning: cannot write the resume log {self.log_path}: {e}")

    def key_of(self, rp: RowPlan, e: Entry) -> str:
        return hashlib.sha1(f"{e.src}\0{_sig(rp)}".encode()).hexdigest()

    def was_done(self, rp, e, st) -> bool:
        return self.done_keys.get(self.key_of(rp, e)) == (st.st_size, st.st_mtime_ns)

    def record(self, rp, e):
        if not self.log_fh:
            return
        try:
            st = os.stat(e.src) if os.path.exists(e.src) else None
        except OSError:
            st = None
        # after a move the source is gone: remember the size/mtime it had when selected
        size, mt = (st.st_size, st.st_mtime_ns) if st else (e.size, 0)
        with self.lock:
            self.log_fh.write(json.dumps({"k": self.key_of(rp, e), "size": size, "mtime": mt}) + "\n")
            self.log_fh.flush()

    # ---- run
    def go(self) -> Result:
        t0 = time.time()
        plan = self.plan
        self.open_log()
        workers = max(1, self.opts.workers or plan.project.workers)
        done: set = set()
        running: Dict = {}
        pending = list(plan.rows)
        with ThreadPoolExecutor(max_workers=workers) as pool:
            while pending or running:
                if self.cancel.is_set():
                    self.stop.set()
                if not self.stop.is_set():
                    for rp in list(pending):
                        if all(d in done or d not in self.results for d in rp.deps) and len(running) < workers:
                            pending.remove(rp)
                            running[pool.submit(self.run_row, rp)] = rp
                else:
                    pending.clear()
                if running:
                    fin, _ = wait(list(running), timeout=0.1, return_when=FIRST_COMPLETED)
                    for f in fin:
                        rp = running.pop(f)
                        exc = f.exception()
                        if exc:
                            self.log(f"row {rp.row.index}: internal error: {exc!r}")
                            self.results[rp.row.index].failed += 1
                        done.add(rp.row.index)
                elif pending:
                    time.sleep(0.01)
        if self.deferred and not self.stop.is_set():
            self.run_deferred()
        if self.log_fh:
            self.log_fh.close()
        res = Result([self.results[rp.row.index] for rp in plan.rows], cancelled=self.cancel.is_set(),
                     stopped=self.stopped_by_error, seconds=time.time() - t0)
        self.emit(type="done", ok=res.total("ok"), warn=res.total("warn"), failed=res.total("failed"),
                  skipped=res.total("skipped"), cancelled=res.cancelled, stopped=res.stopped, seconds=res.seconds)
        return res

    def count(self, rp: RowPlan, e: Entry, state: str, msg: str):
        r = self.results[rp.row.index]
        with self.lock:
            if state == "ok":
                r.ok += 1
            elif state == "warn":
                r.warn += 1
            elif state == "skipped":
                r.skipped += 1
            elif state == "failed":
                r.failed += 1
                r.failures.append((e.rel, msg))
            if state in ("ok", "warn") and not e.is_dir:
                r.bytes += e.size
        self.emit(type="file", row=rp.row.index, path=e.rel, status=state, msg=msg)

    def finish_file(self, rp, rc, e, state, msg, src, rel, nxt):
        """Common end of a file: handlers, counters, resume log."""
        row = rp.row
        if state == "failed" and row.else_cmd:
            try:
                self.engine.run_command(row.else_cmd, row.else_shell, rc, src, rel,
                                        {"CIO_STATUS": "failed", "CIO_ERROR": msg, "CIO_ROW": str(row.index)})
            except BaseException as ex:               # noqa: BLE001
                msg += f" (else-command failed: {ex})"
        self.count(rp, e, state, msg)
        if state == "ok" and not e.is_dir:
            self.record(rp, e)
        if state == "failed" and rp.on_error == "stop" and not self.stop.is_set():
            self.stopped_by_error = True
            self.stop.set()
            self.log(f"row {row.index}: stopping (on-error=stop)")

    def run_row(self, rp: RowPlan):
        row = rp.row
        self.emit(type="row_start", row=row.index, files=rp.files, bytes=rp.bytes)
        rc = RowCtx(rp.dest_dir, rp.conflict, rp.project_dir if hasattr(rp, "project_dir") else self.plan.project.base_dir)
        can_defer = rp.elevate == "auto" and not _is_admin() and not self.opts.dry_run
        for e in rp.entries:
            if self.cancel.is_set():
                self.stop.set()
            if self.stop.is_set():
                break
            if self.opts.resume and not e.is_dir:
                try:
                    if self.was_done(rp, e, os.stat(e.src)):
                        self.count(rp, e, "skipped", "already done (resume)")
                        continue
                except OSError:
                    pass
            env = {"CIO_ROW": str(row.index), "CIO_STATUS": "ok", "CIO_ERROR": ""}
            state, msg, nxt, src, rel = self.engine.chain(rc, row.steps, e.src, e.rel, e.is_dir, env_extra=env, allow_defer=can_defer)
            if state == "cancelled":
                break
            if state == "deferred":
                with self.lock:
                    self.deferred.append((rp, rc, e, nxt))
                continue
            self.finish_file(rp, rc, e, state, msg, src, rel, nxt)
        self.finish_row(rp, rc)

    def finish_row(self, rp, rc):
        row, r = rp.row, self.results[rp.row.index]
        for s in row.steps:
            if s.kind == "op" and s.name == "hash" and s.opts.get("output") and rc.hash_lines and not self.opts.dry_run:
                out = os.path.abspath(os.path.join(self.plan.project.base_dir, s.opts["output"]))
                try:
                    os.makedirs(os.path.dirname(out) or ".", exist_ok=True)
                    tmp = out + ".cio-part"
                    with open(tmp, "w", encoding="utf-8", newline="\n") as f:
                        f.write("\n".join(sorted(rc.hash_lines, key=lambda x: x.split("  ", 1)[1])) + "\n")
                    os.replace(tmp, out)
                    self.log(f"row {row.index}: wrote {len(rc.hash_lines)} checksum(s) to {out}")
                except OSError as e:
                    r.failed += 1
                    r.failures.append((out, f"cannot write checksum file: {e}"))
            if s.kind == "op" and s.name == "sync" and s.opts.get("mirror") and rp.extras:
                if self.stop.is_set() or r.failed:
                    self.log(f"row {row.index}: mirror cleanup skipped ({'stopped' if self.stop.is_set() else 'this row had failures'})")
                else:
                    for p in rp.extras:
                        if self.opts.dry_run:
                            self.log(f"  [dry-run] delete extra {p}")
                            continue
                        try:
                            os.unlink(p)
                            r.mirrored += 1
                        except OSError as e:
                            r.failed += 1
                            r.failures.append((p, f"cannot delete extra file: {e}"))
        self.emit(type="row_done", row=row.index, ok=r.ok, warn=r.warn, failed=r.failed, skipped=r.skipped,
                  mirrored=r.mirrored, deferred=sum(1 for d in self.deferred if d[0] is rp))

    # ---- elevation: ONE prompt for everything that hit a permission error
    def run_deferred(self):
        items = []
        for n, (rp, rc, e, idx) in enumerate(self.deferred):
            steps = []
            for s in rp.row.steps[idx:]:
                if s.kind == "run" or s.name == "hash":
                    break
                steps.append({"name": s.name, "opts": s.opts, "try": s.try_})
            items.append({"n": n, "steps": steps, "src": e.src, "rel": e.rel, "dir": e.is_dir, "dest_dir": rp.dest_dir,
                          "conflict": rp.conflict, "project_dir": rc.project_dir})
        self.log(f"{len(items)} file(s) were refused for lack of permission; asking once for elevation …")
        tmp = tempfile.mkdtemp(prefix="cio_elev_")
        results = {}
        try:
            inp, outp = os.path.join(tmp, "in.json"), os.path.join(tmp, "out.json")
            with open(inp, "w", encoding="utf-8") as f:
                json.dump(items, f)
            try:
                _launch_elevated(inp, outp)
                with open(outp, encoding="utf-8") as f:
                    results = {d["n"]: d for d in json.load(f)}
            except (CioError, OSError, ValueError) as ex:
                self.log(f"elevation failed: {ex}")
        finally:
            shutil.rmtree(tmp, ignore_errors=True)
        for n, (rp, rc, e, idx) in enumerate(self.deferred):
            d = results.get(n)
            if not d:
                self.count(rp, e, "failed", "permission denied (elevation was refused or failed)")
                continue
            state, msg, src, rel = d["state"], d["msg"], d["src"], d["rel"]
            nxt = idx + d["done"]
            if state in ("ok", "warn") and nxt < len(rp.row.steps):          # remaining run/hash steps, not elevated
                st2, m2, _, src, rel = self.engine.chain(rc, rp.row.steps, src, rel, e.is_dir, start=nxt,
                                                         env_extra={"CIO_ROW": str(rp.row.index)})
                state, msg = (st2 if st2 != "ok" or state == "ok" else state), "; ".join(x for x in (msg, m2) if x)
            self.finish_file(rp, rc, e, state, msg, src, rel, nxt)
            self.emit(type="row_update", row=rp.row.index)


def run(plan: Plan, opts: Optional[RunOptions] = None, on_event=None, cancel: Optional[threading.Event] = None) -> Result:
    """Run a plan. on_event(dict) gets row_start / file / row_done / row_update / log / done events (from worker threads)."""
    if plan.errors:
        raise PlanError("the plan has errors:\n  " + "\n  ".join(plan.errors))
    return _Runner(plan, opts or RunOptions(), on_event, cancel).go()


# --------------------------------------------------------------------------- elevation helper

def _launch_elevated(in_path: str, out_path: str):
    argv = [sys.executable, os.path.abspath(__file__), "--elevated-apply", in_path, out_path]
    if os.name == "nt":
        quoted = ",".join("'" + a.replace("'", "''") + "'" for a in argv[1:])
        cmd = ["powershell", "-NoProfile", "-Command",
               f"Start-Process -FilePath '{argv[0]}' -ArgumentList {quoted} -Verb RunAs -Wait -WindowStyle Hidden"]
    elif _is_admin():
        cmd = argv
    elif sys.stdin is not None and sys.stdin.isatty() and shutil.which("sudo"):
        cmd = ["sudo"] + argv
    elif shutil.which("pkexec"):
        cmd = ["pkexec"] + argv
    else:
        raise CioError("no way to elevate here (needs sudo in a terminal, pkexec, or UAC on Windows)")
    r = subprocess.run(cmd, stdin=None if cmd[0] == "sudo" else subprocess.DEVNULL, capture_output=cmd[0] != "sudo", **_NOWIN)
    if not os.path.isfile(out_path):
        raise CioError(f"the elevated helper left no result (exit {r.returncode}); the request was probably declined")


def elevated_apply(in_path: str, out_path: str) -> int:
    """Hidden mode: runs the file operations that were refused, with the rights this process was started with."""
    with open(in_path, encoding="utf-8") as f:
        items = json.load(f)
    eng = Engine()
    out = []
    for it in items:
        steps = [Step("op", s["name"], s["opts"], s["try"]) for s in it["steps"]]
        rc = RowCtx(it["dest_dir"], it["conflict"], it["project_dir"])
        state, msg, nxt, src, rel = eng.chain(rc, steps, it["src"], it["rel"], it["dir"])
        out.append({"n": it["n"], "state": state, "msg": msg, "done": nxt, "src": src, "rel": rel})
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(out, f)
    return 0


# --------------------------------------------------------------------------- CLI

STARTER = r"""# CIO project. Rows are  SOURCE [actions] [options]  =>  DEST   (one line each)
# Everything else is control. Run:  python cio.py plan THIS_FILE   then   python cio.py run THIS_FILE

Dst = ~/cio-demo                       # a variable; use it as $Dst
skip *.tmp  __pycache__  .git          # never select these
default do = copy preserve             # a row without an action does this
default conflict = skip                # skip | overwrite | rename | newer | ask
default on-error = continue            # continue | stop
default elevate = fail                 # fail | auto  (retry permission failures elevated)
workers 4

# copy a folder's contents:
./photos/*                      => $Dst/photos
# move logs after verifying them, with an external step:
./logs/*.log   move verify ; try run 'echo moved'   => $Dst/logs
# an empty destination means: same as the row above
./docs/**/*.pdf  exclude=*draft*  =>
# a row that needs no destination:
./scratch/*.bak   delete
"""


def _event_printer(args, quiet: bool):
    lock = threading.Lock()

    def pr(ev):
        with lock:
            if args.json:
                print(json.dumps(ev), flush=True)
                return
            t = ev["type"]
            if t == "row_start" and not quiet:
                print(f"row {ev['row']}: {ev['files']} file(s), {human(ev['bytes'])}", flush=True)
            elif t == "file":
                if ev["status"] in ("failed", "warn") or (args.verbose and not quiet):
                    print(f"  [{ev['status']}] row {ev['row']} {ev['path']}" + (f": {ev['msg']}" if ev["msg"] else ""), flush=True)
            elif t == "row_done" and not quiet:
                print(f"row {ev['row']} done: ok {ev['ok']}, warnings {ev['warn']}, failed {ev['failed']}, skipped {ev['skipped']}"
                      + (f", extras deleted {ev['mirrored']}" if ev["mirrored"] else ""), flush=True)
            elif t == "log" and not quiet:
                print(ev["msg"], flush=True)
    return pr


def _terminal_ask(src, dest):
    while True:
        a = input(f"\n{dest}\n  already exists (source {src}).  [o]verwrite  [s]kip  [r]ename  [a]bort > ").strip().lower()[:1]
        if a in ("o", "s", "r", "a"):
            return {"o": "overwrite", "s": "skip", "r": "rename", "a": "cancel"}[a]


def main(argv=None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    # hidden entry: this script relaunched with elevation, to redo the operations that were refused
    if len(argv) == 3 and argv[0] == "--elevated-apply":
        return elevated_apply(argv[1], argv[2])
    ap = argparse.ArgumentParser(prog="cio.py", description="Batch file jobs from one text file.",
                                 epilog="Rows:  SOURCE [actions] [options] => DEST.  See the top of cio.py for the format.")
    sub = ap.add_subparsers(dest="cmd", required=True)

    def common(p, run=False):
        p.add_argument("file", help="project file (.cio)")
        p.add_argument("--set", action="append", default=[], metavar="NAME=VALUE", help="override a variable")
        p.add_argument("--row", action="append", type=int, default=[], metavar="N", help="only this row (repeatable)")
        if run:
            p.add_argument("--dry-run", action="store_true", help="show what would happen, change nothing")
            p.add_argument("--resume", action="store_true", help="skip files the resume log marks as done")
            p.add_argument("--yes", action="store_true", help="do not ask before destructive work")
            p.add_argument("--workers", type=int, help="rows that may run at once")
            p.add_argument("--json", action="store_true", help="one JSON event per line")
            p.add_argument("-q", "--quiet", action="store_true", help="only failures and the final line")
            p.add_argument("-v", "--verbose", action="store_true", help="print every file")
    common(sub.add_parser("check", help="read the file and show every problem"))
    common(sub.add_parser("plan", help="show what would happen"))
    common(sub.add_parser("run", help="plan, confirm, run"), run=True)
    sub.add_parser("init", help="write a commented starter project").add_argument("file", nargs="?", default="project.cio")
    sub.add_parser("ops", help="operations and options")
    a = ap.parse_args(argv)
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")

    if a.cmd == "ops":
        for n, (needs, opts) in OPS.items():
            print(f"{n:<9} {'=> DEST' if needs else '       '}  {OP_HELP[n]}")
            if opts:
                print(f"{'':<9} options: {', '.join(sorted(opts))}")
        print("\nrow options: exclude=GLOB depth=N hidden=yes|no required serial elevate=fail|auto on-error=continue|stop")
        print("steps: 'try ACTION' (a failure is only a warning), 'run [shell] CMD', and  else run CMD  once for a failed file")
        return 0
    if a.cmd == "init":
        if os.path.exists(a.file):
            print(f"error: {a.file} exists; not overwriting", file=sys.stderr)
            return 2
        with open(a.file, "w", encoding="utf-8", newline="\n") as f:
            f.write(STARTER)
        print(f"wrote {a.file}")
        return 0
    try:
        ov = {}
        for kv in a.set:
            if "=" not in kv:
                print(f"error: --set needs NAME=VALUE (got {kv})", file=sys.stderr)
                return 2
            k, v = kv.split("=", 1)
            ov[k] = v
        proj = load(a.file, ov)
    except ProjectError as e:
        for err in e.errors:
            print(f"error: {a.file}: {err}", file=sys.stderr)
        return 2
    except OSError as e:
        print(f"error: {e}", file=sys.stderr)
        return 2
    if a.cmd == "check":
        print(f"{a.file}: ok ({len(proj.rows)} row(s), {len(proj.variables)} variable(s))")
        return 0
    interactive = a.cmd == "run" and sys.stdin is not None and sys.stdin.isatty() and not a.json
    plan = make_plan(proj, a.row or None, interactive=interactive)
    if a.cmd == "plan" or not getattr(a, "json", False):
        print(format_plan(plan))
    if plan.errors:
        return 2
    if a.cmd == "plan":
        return 0
    if plan.destructive_total() and not a.yes and not a.dry_run:
        if not (sys.stdin is not None and sys.stdin.isatty()):
            print("error: destructive actions need confirmation; run in a terminal or pass --yes", file=sys.stderr)
            return 2
        if input("\nProceed? [y/N] ").strip().lower() not in ("y", "yes"):
            print("not run")
            return 3
    cancel = threading.Event()
    opts = RunOptions(a.dry_run, a.resume, a.workers, _terminal_ask if interactive else None)
    try:
        res = run(plan, opts, _event_printer(a, a.quiet), cancel)
    except KeyboardInterrupt:
        cancel.set()
        print("\ninterrupted: finishing the files in flight …", file=sys.stderr)
        return 3
    except PlanError as e:
        print(f"error: {e}", file=sys.stderr)
        return 2
    if not a.json:
        print(f"\nDone in {res.seconds:.1f}s: ok {res.total('ok')}, warnings {res.total('warn')}, failed {res.total('failed')}, "
              f"skipped {res.total('skipped')}" + (" (stopped)" if res.stopped else " (cancelled)" if res.cancelled else ""))
    return res.exit_code()


if __name__ == "__main__":
    sys.exit(main())
