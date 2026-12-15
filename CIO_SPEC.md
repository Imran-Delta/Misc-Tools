# CIO v3 specification

Move and copy **a lot** with **the least typing**, everything on one screen, no tabs. Old v1 files do not load. Implemented by `cio.py` (engine + CLI) and `cio.pyw` (GUI); tests in `tests/test_cio.py`.

## 1. Pieces

| Piece | Role |
|---|---|
| `cio.py` | Engine + CLI. Importable, standard library only. |
| `cio.pyw` | GUI. Thin: it calls `parse`, `make_plan`, `run` and the layout helpers. Shared `gui_theme.py` / `gui.json`; runs without them in fixed Tokyo Night. |
| `*.cio` | One plain UTF-8 text file. The GUI loads and saves it; the CLI runs it; hand editing works. |

## 2. The idea

**Control | Source | Dest.** A job is one **row**. In the file a row is **one line**: `SOURCE ... => DEST`. The GUI shows the left half in the Source pane and the right half in the Dest pane, locked together, so the two halves cannot be paired wrongly (the v1 problem).

## 3. File format

```
# backup.cio
Bkp   = I:\Backups
Media = 'D:\Media Library'
skip *.pyc  __pycache__  .git
default do = copy preserve
default conflict = skip
default elevate = fail

C:\Projects\*.log   move preserve verify ; run 'notify.cmd'  else run 'alert.cmd'  =>  $Bkp/logs
D:\Photos\*                                                                       =>  $Media/Photos
D:\Docs\**\*.pdf    exclude=*draft*                                               =>
C:\tmp\*.tmp        delete
```

- A line with ` => ` outside quotes is a **row**; `>` cannot occur in Windows paths, so the arrow is unambiguous. Every other line is **control** (or a row without `=>`, which is a row with an empty Dest). `#` starts a comment (preceded by a space or at line start, outside quotes). One line = one row; no continuation lines (a backslash is a path character).
- **Quotes**: `'single'` is literal (Windows paths, regex). `"double"` expands `$Var` and `%ENV%` and knows `\"` and `\\`. Unquoted words hold no spaces, quotes or `;`. A quote opens only at the start of a word or after `=` / `;`, so `it's.txt` is a plain word.
- **Variables**: `Name = value`; use `$Name`, `${Name}`, `$$` for a literal `$`. `%NAME%` reads the OS environment. A single-quoted value is literal. Control is read first, so a variable may be defined after use. `--set Name=value` overrides.
- A path may start with a variable; `/` and `\` both work; relative paths are relative to the project file (the GUI uses the working directory until the file is saved).

## 4. Control lines

| Line | Meaning |
|---|---|
| `Name = value` | variable |
| `skip PATTERN...` | never select matching names (no `/` = any path part; with `/` = relative to the row's base folder) |
| `default do = ACTIONS` | what a row does when it names no action (most rows are just `path => dest`) |
| `default conflict = skip\|overwrite\|rename\|newer\|ask` | default `skip` |
| `default on-error = continue\|stop` | default `continue` |
| `default elevate = fail\|auto` | default `fail` (see 8) |
| `workers N` | rows that may run at once (default 4) |
| `log PATH` | resume log (default `<project file>.jsonl`; none for an unsaved GUI project) |

## 5. Source half of a row

`PATTERN [ACTIONS] [OPTIONS]`

- **PATTERN**: first token. `*` `?` `[..]` `**`. A matched folder copies recursively (no `**` needed), empty folders included.
- **ACTIONS** are separated by `;`. None given = `default do`.
- **Row options** (anywhere on the row): `exclude=GLOB` (repeatable) `depth=N` `hidden=yes|no` `required` (zero matches = error; default = warning) `serial` (runs alone, a full barrier) `elevate=fail|auto` `on-error=continue|stop`.
- **Action options** bind to the action before them (7). An option before any action applies to the actions of `default do`.

## 6. Dest half of a row

| Dest | Meaning |
|---|---|
| `PATH` / `$Var/sub` | destination folder, created when missing. A *file* in the way = plan error |
| empty (or `"`) | same as the nearest row above that has a destination. For `delete` / `rename` / `hash` (no destination) it means none |
| `PATH exists` | must already exist; not created |

A destination on a row whose actions take none is an error; so is an empty Dest with no row above. Both are caught by Check.

## 7. Operations

The structure below the pattern's base folder is kept unless `flat`.

| Op | Does | Options |
|---|---|---|
| `copy` | file or folder into Dest. Written to `name.cio-part`, size-checked, then renamed into place, so no half file is ever left | `preserve` `conflict=` `flat` `verify` |
| `move` | copy, then delete the source **only after the copy checked out** (size; SHA-256 with `verify`). Same volume = atomic rename. Emptied source folders are removed | as copy |
| `hardlink` | hard link in Dest | `conflict=` `flat` `fallback=copy` (cross-device only when asked) |
| `symlink` | symbolic link in Dest | `conflict=` `flat` |
| `delete` | **permanent** delete (no recycle bin: it cannot be guaranteed) | none |
| `verify` | read-only compare Source with Dest. Default: exists + same size | `sha256` (content) `mtime` `flat` |
| `rename` | rename in place by regex | `pattern=` `replacement=` (`\1`) `conflict=` |
| `sync` | one-way mirror into Dest; unchanged = same size and mtime (2 s tolerance) | `mirror` (delete extras) `compare=sha256` `preserve` |
| `hash` | checksums. `output=FILE` writes `SHA256SUMS` lines (`<hex>  relative/path`) that `sha256sum -c` and `ce.py verify --sums` accept; none = log | `algorithm=sha256\|sha512\|sha1\|md5` `output=` |

`conflict=ask` needs someone to answer (GUI dialog with "same answer for the rest", or terminal); a headless run rejects it at plan time. `mirror` never deletes when the row had failures or was stopped.

## 8. Running

**Per file**: actions run in order; the first failure ends that file (`failed`). `try ACTION` turns a failure into a warning and goes on. `run 'cmd'` is an action (exit 0 = ok). `else run 'cmd'` runs once for a failed file. A file ends `ok`, `ok with warnings`, `failed`, or `skipped`.

**External commands** are split like a shell would and started **without** a shell (`run shell 'cmd'` for one). Names reach the command only through the environment, never pasted into the text: `CIO_SOURCE` `CIO_RELATIVE` `CIO_DEST` `CIO_ROW` `CIO_STATUS` `CIO_ERROR`.

**Order and parallelism (automatic)**: a row has a *read set* (its sources) and a *write set* (its Dest, plus its sources for move/delete/rename, plus a hash output). A row waits for an earlier row when it writes something that row reads or writes, or reads something that row writes. Read/read never waits. Overlap is by path (`Back` does not overlap `Backup2`). Unlinked rows run in parallel (`workers`); files inside one row run one after another. `serial` waits for everything before it and holds back everything after it.

**Elevation**: a permission failure (UAC / sudo) is a failure unless elevation is `auto` (`default elevate = auto`, or `elevate=auto` on the row; the row wins). With `auto`, every permission-refused file is collected and the whole set is retried **once** in one elevated helper (Windows: UAC prompt; Linux: `sudo` in a terminal, else `pkexec`), only for the file operations up to the first `run` / `hash`; the remaining steps run normally afterwards. A declined prompt fails those files. Planning, globbing and `run` commands are never elevated.

**Plan** (globbing only, nothing written): per row files, bytes, resolved Dest, conflicts that will happen, destructive counts (move, delete, overwrite, mirror delete), and the batch it runs in.

**Resume log**: one JSON line per **ok** file (key = source + actions + Dest, size, mtime). `--resume` skips unchanged ok files; failed or changed files run again. Dry runs write nothing.

## 9. Engine interface

```
project = cio.load(path_or_text, overrides)       # raises ProjectError listing every problem (cio.parse: collects them)
plan    = cio.make_plan(project, rows, interactive)  # globbing only
result  = cio.run(plan, RunOptions(dry_run, resume, workers, ask), on_event, cancel)   # cancel: threading.Event
```
`on_event(dict)` (from worker threads): `row_start`, `file`, `row_done`, `row_update`, `log`, `done`. Editor helpers: `split_layout`, `compose`, `quote_path`.

```
cio.py check FILE | plan FILE | run FILE | init [FILE] | ops
   --set NAME=VALUE  --row N (repeatable)  --dry-run  --resume  --yes  --workers N  --json  -q  -v
```
Exit: 0 all ok, 1 some files failed, 2 usage/parse/plan error, 3 cancelled or stopped by `on-error=stop`. `run` summarises destructive work and asks (terminal) or needs `--yes`.

## 10. GUI (`cio.pyw`), no tabs

```
+--------------------------------------------------------------------------------+
| Open Save Save as | Check Plan Run> Stop | [ ]Dry run [ ]Resume | Add files ... |
+---------------+---------------------------------------+------------------------+
| CONTROL       |  #  | SOURCE  what + how              | DEST                   |
| text          |  1 ✓| 'C:\P\*.log' move preserve ...  | $Bkp/logs              |
| RESOLVED      |  2 ✓| D:\Photos\*                     | $Media/Photos          |
| $Bkp = ...    |  3  | D:\Docs\**\*.pdf exclude=...    |                        |
+---------------+---------------------------------------+------------------------+
| CONSOLE (resizable): the plan, then the live log. One pane.                    |
+--------------------------------------------------------------------------------+
```
- **Source and Dest are two text panes locked by row**: one scrollbar, shared row numbers (comment and blank lines have none), the current row highlighted in all three. Enter adds a row to both (at column 0 of a non-empty row the pair moves down together); pasting many lines makes many rows; a delete that would merge rows is refused while the other pane has text there (use **Delete row**). Tab goes Source → Dest → next row. Undo/redo (Ctrl+Z / Ctrl+Y) restores both panes.
- **Helpers**: *Add files / Add folder* (one quoted row each), *Insert op ▾* (template at the end of the row), *Browse dest* (sets the row's Dest), resolved variables (click to insert `$Name`).
- **Check** marks bad lines red and lists them; **Plan** prints the plan; **Run** plans, summarises destructive work, asks, runs; the gutter shows `▶ ✓ ! ✗ ·` per row; **Stop** finishes the files in flight. Editing is locked while running.
- Saving writes control lines first, a blank line, then the rows; comments between rows stay in place; an end-of-line comment travels with its Dest. A file with control lines between rows loads fine and is only reordered on save.
- Settings and themes are the shared ones (`gui.json`, gear panel).

## 11. Decisions that shaped v3

| Question | Decision |
|---|---|
| Elevation | `default elevate = fail\|auto`, row `elevate=`; fails unless `auto`; one prompt for the whole batch |
| Zero matches | warning; `required` makes it an error |
| `delete` | permanent only (no `trash`: cannot be guaranteed) |
| Empty Dest | same as the row above (none for delete/rename/hash) |
| Verify | existence + size by default; `sha256`, `mtime` on request |
| Pane alignment | locked text widgets (tested); grid-of-rows stays the fallback if they ever prove fragile |

## 12. Removed from v1, and why

| v1 | v3 | Reason |
|---|---|---|
| Source and Dest panes paired by line position; subpath typed twice | one row, `=>` | one deleted line shifted every pairing after it |
| `VAR=`, `STR=`, glob at definition | `Name = value` | two kinds of variable for little use |
| `create` + `create_skip/rename/fail` | Dest is created | one rule instead of three |
| `skip` op, `&&` `\|\|`, `$e` | stop at first failure, `try`, `run`, `else run` | the state machine needed three corrections in v1 |
| `NOPARALLEL` string prefixes | automatic read/write overlap + `serial` | prefix text matched `C:\Back` against `C:\Backup2` |
| `fail=true` | `try` | says what it does |
| `verify_after`, `checksum`, `delete_extras` | `verify`, `sha256`, `mirror` | synonyms |
| `recursive`, `depth`, `include_hidden`, `exclude` read from the first action only | row options | apply to the whole row |
| TOML project, backslash continuation | `.cio` text, one line per row | simpler; backslash clashes with Windows paths |
| per-action `sudo` / `UAC` | `elevate` (default / row) | one prompt, decided per row |
