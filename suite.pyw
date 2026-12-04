#!/usr/bin/env python3
"""
suite.pyw - one launcher for the Tools in this folder (replaces suite.pyw + launcher.py).

    python suite.pyw            window with one tile per tool        (gear: themes, "Shuffle theme on every suite start")
    python suite.pyw --text     numbered menu in the terminal        (automatic when tkinter or a display is missing, e.g. Termux)
    python suite.pyw --list     show every tool and whether it can be launched

Rules
  * The tool list is explicit (TOOLS below). Nothing is discovered by scanning the folder.
  * A file is launched only if it exists AND has a main entry: a top-level `def main` (or `_main`) plus an
    `if __name__ == "__main__":` guard. Anything else is shown greyed out with the reason, and is never run.
  * Tools are started with the interpreter running this file (sys.executable), so no `python` on PATH is needed (uv venv, Termux, ...).
  * GUI tools open in their own process: a crash in one cannot take the suite or another tool down. If one dies with an error,
    the suite shows its message. CLI tools open a small run window: type the arguments, see the output.

Theme: with gui_theme.py next to this file the suite uses the shared look and settings (gui.json). Without it, a plain look.
"""
import argparse
import ast
import os
import queue
import shlex
import subprocess
import sys
import threading

try:
    import tkinter as tk
    from tkinter import filedialog, messagebox, ttk
except ImportError:                     # Termux and friends: the text menu still works
    tk = None
try:
    import gui_theme
except ImportError:
    gui_theme = None

HERE = os.path.dirname(os.path.abspath(__file__))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

# (file, title, description, kind, args for the text menu)   kind: "gui" opens as is, "cli" needs arguments
TOOLS = [
    ("ce_gui.pyw", "Archive & Split", "Create / extract zip and 7z, split big folders, verify SHA-256.", "gui", []),
    ("cio.pyw", "Complex I/O", "Declarative batch copy / move / sync / hash with a Control / Source / Dest editor.", "gui", []),
    ("pinger.pyw", "Ping Monitor", "Live PING + GET probes for a list of URLs.", "gui", ["--cli"]),
    ("ce.py", "CE (command line)", "Archive, extract, split and verify from the terminal.", "cli", None),
    ("cio.py", "CIO (command line)", "Run, validate and init CIO project files.", "cli", None),
    ("duplicate_find.py", "Duplicate finder", "Read-only: duplicate files, biggest reclaimable space first.", "cli", None),
    ("Diagram.py", "Import diagram", "Mermaid graph of how the Python files in a folder import each other.", "cli", None),
    ("pack.py", "Pack folder", "Pack a folder into one self-extracting Python file.", "cli", None),
    ("music.py", "Music pipeline", "Download YouTube audio/video with thumbnails embedded.", "cli", None),
    ("udp.py", "UDP transfer", "Send or receive files over UDP (sender / receiver). Try --help, --help receiver, --help examples.", "cli", None),
    ("manifest.py", "Manifest", "Describe files and folders as a byte-offset piece list with hashes; verify against one.", "cli", None),
    ("glob_expand.py", "Glob expand", "Expand wildcard specs the way a shell would, on any OS (also usable as an import).", "cli", None),
]


# ----------------------------------------------------------------- eligibility

def has_main(path: str):
    """(ok, reason). ok only for a readable, parsable file with a top-level def main/_main AND an `if __name__ == "__main__"` guard."""
    try:
        with open(path, encoding="utf-8") as f:
            tree = ast.parse(f.read(), filename=path)
    except (OSError, SyntaxError, UnicodeDecodeError) as e:
        return False, f"cannot read: {e.__class__.__name__}"
    has_def = any(isinstance(n, ast.FunctionDef) and n.name in ("main", "_main") for n in tree.body)

    def guard(n):
        if not (isinstance(n, ast.If) and isinstance(n.test, ast.Compare) and len(n.test.comparators) == 1):
            return False
        names = [n.test.left, n.test.comparators[0]]
        return (any(isinstance(x, ast.Name) and x.id == "__name__" for x in names)
                and any(isinstance(x, ast.Constant) and x.value == "__main__" for x in names))
    if not has_def:
        return False, "no main()"
    if not any(guard(n) for n in tree.body):
        return False, 'no  if __name__ == "__main__"  guard'
    return True, ""


def status(tool):
    """-> (path, ok, reason)"""
    path = os.path.join(HERE, tool[0])
    if not os.path.isfile(path):
        return path, False, "not found next to suite.pyw"
    ok, why = has_main(path)
    return path, ok, why


def gui_exe():
    """pythonw.exe on Windows (no console window for GUI tools), else the running interpreter."""
    exe = sys.executable
    if os.name == "nt" and exe.lower().endswith("python.exe"):
        w = exe[:-10] + "pythonw.exe"
        if os.path.isfile(w):
            return w
    return exe


def split_args(text: str):
    if os.name == "nt":                                   # keep backslashes in Windows paths
        return [a[1:-1] if len(a) > 1 and a[0] == a[-1] and a[0] in "\"'" else a for a in shlex.split(text, posix=False)]
    return shlex.split(text)


# ----------------------------------------------------------------- text menu

def text_menu(tk_ok: bool) -> int:
    rows = [(t, *status(t)) for t in TOOLS]
    while True:
        print("\n--- Tools ---")
        for i, (t, path, ok, why) in enumerate(rows, 1):
            needs_tk = t[3] == "gui" and not tk_ok and t[4] is None
            note = "" if ok and not needs_tk else f"   [{why or 'needs tkinter'}]"
            print(f"{i:2}. {t[1]:<20} {t[0]}{note}")
        print(" 0. Exit")
        try:
            pick = input("\nNumber: ").strip()
        except (EOFError, KeyboardInterrupt):
            print()
            return 0
        if pick in ("0", "q", ""):
            return 0
        if not pick.isdigit() or not 1 <= int(pick) <= len(rows):
            print("Not a number from the list.")
            continue
        t, path, ok, why = rows[int(pick) - 1]
        if not ok:
            print(f"Not launched: {why}.")
            continue
        if t[3] == "gui":
            if t[4] is None and not tk_ok:
                print("This tool needs tkinter, which is not available here.")
                continue
            args = list(t[4]) if not tk_ok else []
        else:
            try:
                args = split_args(input("Arguments (empty = none, --help for help): "))
            except (ValueError, EOFError):
                print("Could not read the arguments.")
                continue
        print(f"\n>>> {t[0]} {' '.join(args)}\n")
        try:
            subprocess.run([sys.executable, path, *args], cwd=os.getcwd())
        except KeyboardInterrupt:
            print("\n(interrupted)")
        except OSError as e:
            print(f"Could not start: {e}")


# ----------------------------------------------------------------- window

_Q = queue.Queue()          # worker threads post (fn, args) here; the main loop runs them


def post(fn, *args):
    _Q.put((fn, args))


class RunWindow:
    """CLI tool: arguments in, output out."""

    def __init__(self, app, tool, path):
        self.app, self.tool, self.path, self.proc = app, tool, path, None
        TH = app.TH
        self.top = tk.Toplevel(app)
        self.top.title(f"{tool[1]}  -  {tool[0]}")
        self.top.geometry("820x520")
        self.top.minsize(520, 320)
        self.args, self.cwd = tk.StringVar(), tk.StringVar(value=os.getcwd())
        if TH:
            TH.reg(self.top, bg="bg")
            lab = lambda p, t: TH.label(p, t, "muted")
            ent = lambda p, v: TH.entry(p, v, width=40)
            btn = lambda p, t, c, k="normal": TH.button(p, t, c, k)
            row = lambda: TH.frame(self.top)
        else:
            lab = lambda p, t: tk.Label(p, text=t, anchor="w")
            ent = lambda p, v: ttk.Entry(p, textvariable=v)
            btn = lambda p, t, c, k="normal": ttk.Button(p, text=t, command=c)
            row = lambda: tk.Frame(self.top)
        r1 = row(); r1.pack(fill="x", padx=12, pady=(10, 3))
        lab(r1, "Arguments:").pack(side="left")
        e = ent(r1, self.args); e.pack(side="left", fill="x", expand=True, padx=6)
        e.bind("<Return>", lambda _e: self.run())
        e.focus_set()
        self.b_run = btn(r1, "▶ Run", self.run, "accent"); self.b_run.pack(side="left", padx=2)
        btn(r1, "--help", lambda: self.run("--help")).pack(side="left", padx=2)
        self.b_stop = btn(r1, "Stop", self.stop, "danger"); self.b_stop.pack(side="left", padx=2)
        r2 = row(); r2.pack(fill="x", padx=12, pady=3)
        lab(r2, "Run in folder:").pack(side="left")
        ent(r2, self.cwd).pack(side="left", fill="x", expand=True, padx=6)
        btn(r2, "Browse…", self.browse).pack(side="left")
        self.out = TH.console(self.top) if TH else _PlainOut(self.top)
        self.out.frame.pack(fill="both", expand=True, padx=12, pady=(6, 12))
        self.top.protocol("WM_DELETE_WINDOW", self.close)

    def browse(self):
        d = filedialog.askdirectory(initialdir=self.cwd.get() or None)
        if d:
            self.cwd.set(d)

    def run(self, override=None):
        if self.proc and self.proc.poll() is None:
            return
        try:
            args = [override] if override else split_args(self.args.get())
        except ValueError as e:
            self.out.write(f"Cannot read the arguments: {e}\n")
            return
        cwd = self.cwd.get().strip() or os.getcwd()
        if not os.path.isdir(cwd):
            self.out.write(f"Not a folder: {cwd}\n")
            return
        self.out.write(f"\n$ {self.tool[0]} {' '.join(args)}\n")
        env = dict(os.environ, PYTHONIOENCODING="utf-8", PYTHONUNBUFFERED="1")
        try:
            self.proc = subprocess.Popen([sys.executable, "-u", self.path, *args], cwd=cwd, env=env, stdin=subprocess.DEVNULL,
                                         stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        except OSError as e:
            self.out.write(f"Could not start: {e}\n")
            return
        threading.Thread(target=self._pump, args=(self.proc,), daemon=True).start()

    def _pump(self, proc):
        dec = __import__("codecs").getincrementaldecoder("utf-8")("replace")
        while True:
            chunk = proc.stdout.read1(4096)
            if not chunk:
                break
            self.out.write(dec.decode(chunk))
        self.out.write(f"\n[exit code {proc.wait()}]\n")

    def stop(self):
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()

    def close(self):
        self.stop()
        self.top.destroy()


class _PlainOut:
    """Output pane for the no-theme fallback (thread-safe through the main-loop queue)."""

    def __init__(self, parent):
        self.frame = tk.Frame(parent)
        self.t = tk.Text(self.frame, state="disabled", wrap="word", height=10)
        sb = ttk.Scrollbar(self.frame, command=self.t.yview)
        self.t.configure(yscrollcommand=sb.set)
        sb.pack(side="right", fill="y")
        self.t.pack(side="left", fill="both", expand=True)

    def write(self, s):
        post(self._add, s)

    def _add(self, s):
        self.t.configure(state="normal")
        for i, part in enumerate(s.replace("\r\n", "\n").split("\r")):
            if i:
                self.t.delete("end-1c linestart", "end-1c")
            self.t.insert("end", part)
        self.t.see("end")
        self.t.configure(state="disabled")


class SuiteApp(tk.Tk if tk else object):
    def __init__(self):
        super().__init__()
        if gui_theme:
            gui_theme.shuffle_on_start()                  # when the setting is on: a new theme for this start
        self.TH = gui_theme.Theme(self) if gui_theme else None
        self.title("Tools")
        self.geometry("580x680")
        self.minsize(460, 360)
        self.rows = [(t, *status(t)) for t in TOOLS]
        self._build()
        self._drain()

    def _drain(self):
        try:
            while True:
                fn, args = _Q.get_nowait()
                try:
                    fn(*args)
                except tk.TclError:
                    pass
        except queue.Empty:
            pass
        self.after(30, self._drain)

    def _build(self):
        TH = self.TH
        if TH:
            head = TH.frame(self, bg="surface")
            title = TH.label(head, "  Tools", bg="surface", font=TH.font_bold)
        else:
            head = tk.Frame(self)
            title = tk.Label(head, text="  Tools", font=("TkDefaultFont", 11, "bold"))
        head.pack(fill="x")
        title.pack(side="left", padx=10, pady=10)
        if TH:
            panel = TH.settings_panel(self)
            TH.settings_button(head, panel).pack(side="right", padx=8, pady=6)
            TH.frame(self, bg="border", height=1).pack(fill="x")
            TH.label(self, f"  {HERE}", "dim", font=TH.font_sm).pack(side="bottom", fill="x", pady=4)
        body = TH.scrolled(self, self._tiles) if TH else self._tiles(self)
        body.pack(fill="both", expand=True)

    def _tiles(self, parent):
        TH = self.TH
        box = TH.frame(parent) if TH else tk.Frame(parent)
        for t, path, ok, why in self.rows:
            card = TH.frame(box, bg="surface", edge="border") if TH else tk.Frame(box, relief="groove", bd=1)
            card.pack(fill="x", padx=16, pady=6)
            inner = TH.frame(card, bg="surface") if TH else tk.Frame(card)
            inner.pack(fill="x", padx=12, pady=8)
            text = TH.frame(inner, bg="surface") if TH else tk.Frame(inner)
            text.pack(side="left", fill="x", expand=True)
            sub = t[2] if ok else f"{t[2]}\nNot available: {why}"
            if TH:
                TH.label(text, t[1], bg="surface", font=TH.font_bold).pack(anchor="w")
                TH.label(text, sub, "muted" if ok else "warning", bg="surface", font=TH.font_sm,
                         wraplength=360, justify="left").pack(anchor="w", pady=(2, 0))
            else:
                tk.Label(text, text=t[1], font=("TkDefaultFont", 10, "bold")).pack(anchor="w")
                tk.Label(text, text=sub, wraplength=360, justify="left").pack(anchor="w")
            label = "Open  →" if t[3] == "gui" else "Run…"
            cmd = lambda t=t, p=path: self.start(t, p)
            if TH:
                b = TH.button(inner, label, cmd, "accent" if ok else "normal")
                if not ok:
                    TH.set_enabled(b, False)
            else:
                b = ttk.Button(inner, text=label, command=cmd, state="normal" if ok else "disabled")
            b.pack(side="right", padx=(8, 0))
        return box

    def start(self, tool, path):
        ok, why = has_main(path) if os.path.isfile(path) else (False, "not found")
        if not ok:                                   # re-checked at click time: the file may have changed since the window opened
            messagebox.showerror("Not launched", f"{tool[0]}: {why}.")
            return
        if tool[3] == "cli":
            RunWindow(self, tool, path)
            return
        try:
            p = subprocess.Popen([gui_exe(), path], cwd=HERE, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                 stderr=subprocess.PIPE)
        except OSError as e:
            messagebox.showerror("Launch failed", f"Could not start {tool[0]}:\n{e}")
            return

        def watch():
            err = p.communicate()[1].decode("utf-8", "replace").strip()
            if p.returncode and p.returncode > 0:       # negative = killed by a signal (not an error of the tool)
                post(messagebox.showerror, f"{tool[1]} stopped (exit code {p.returncode})", err[-1500:] or "No error text.")
        threading.Thread(target=watch, daemon=True).start()


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Launcher for the Tools in this folder.")
    ap.add_argument("--text", action="store_true", help="terminal menu instead of a window")
    ap.add_argument("--list", action="store_true", help="list the tools and whether they can be launched")
    a = ap.parse_args(argv)
    if a.list:
        for t in TOOLS:
            _, ok, why = status(t)
            print(f"{t[0]:<20} {'ok' if ok else 'NOT LAUNCHABLE: ' + why}")
        return 0
    if a.text or tk is None:
        return text_menu(tk is not None)
    try:
        app = SuiteApp()
    except tk.TclError as e:                           # no display (ssh, headless)
        print(f"No window available ({e}); using the text menu.", file=sys.stderr)
        return text_menu(False)
    app.mainloop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
