#!/usr/bin/env python3
"""
cio.pyw  -  Tkinter front-end for cio.py (batch file jobs).  No tabs: everything is on one screen.

Run:  python cio.pyw [project.cio]      (cio.py must be next to it; gui_theme.py too for the themes and the settings panel)

  CONTROL | SOURCE | DEST      One job = one row. Source and Dest are two panes locked together: same row numbers, one
                               scrollbar, Enter adds a row to both, a row that still has a destination cannot be merged
                               away by accident. In the file a row is ONE line:  SOURCE ... => DEST
  Output (the pane below)      the plan first, then the live log. Drag the bar above it to resize.

  Check  reads the file and marks bad lines.            Plan  shows what would happen (nothing is changed).
  Run    plans, asks before destructive work, runs.     Stop  finishes the files in flight and stops.
  Dry run: do everything except change files.           Resume: skip files an earlier run finished.
  Add files / Add folder   one quoted row each.         Insert op   a template at the end of the current row.
  Browse   sets the Dest of the current row.            Tab: Source -> Dest -> next row.   Ctrl+Z / Ctrl+Y undo / redo.
  Click a resolved variable (bottom left) to insert $Name where you were typing.
Keys: Ctrl+S save, Ctrl+O open, F6 check, F7 plan, F5 run.
View settings (the gear): themes, density, console font; saved in gui.json, shared with the other Tools GUIs.
Without gui_theme.py it still runs, in fixed Tokyo Night and without the settings panel.
"""
import collections
import contextlib
import os
import queue
import sys
import threading
import time
import tkinter as tk
from tkinter import filedialog, messagebox, ttk
from tkinter import font as tkfont
from types import SimpleNamespace

_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)
try:
    import cio
except ImportError:
    sys.exit("cio.py not found. Place cio.pyw in the same folder as cio.py.")
try:
    import gui_theme
except ImportError:
    gui_theme = None


# =============================================================================
# Fallback look: used only when gui_theme.py is not next to this file
# =============================================================================

_TOKYO = {"bg": "#1a1b26", "surface": "#24283b", "surface2": "#2a2e42", "surface3": "#32374d", "border": "#3b4261",
          "fg": "#c0caf5", "muted": "#9aa5ce", "dim": "#565f89", "accent": "#7aa2f7", "accent_dark": "#4a6fd8",
          "accent_darker": "#3b59a8", "success": "#9ece6a", "warning": "#e0af68", "error": "#f7768e",
          "console_bg": "#16161e", "console_fg": "#a9b1d6", "highlight": "#2d3561"}
_KINDS = {"normal": "fg", "muted": "muted", "dim": "dim", "accent": "accent", "success": "success", "warning": "warning",
          "error": "error"}
_BTN = {"normal": ("surface2", "fg", "border", "surface"), "accent": ("accent", "bg", "accent_dark", "accent_darker"),
        "danger": ("surface2", "error", "border", "surface")}


class _MiniConsole:
    """Plain read-only log pane (the real one, with colours and buttons, is in gui_theme.py)."""
    encoding = "utf-8"

    def __init__(self, th, parent):
        self.q = queue.Queue()
        self.frame = tk.Frame(parent, bg=th.C["bg"])
        self.text = tk.Text(self.frame, height=8, state="disabled", font=th.font_mono, bg=th.C["console_bg"],
                            fg=th.C["console_fg"], relief="flat", padx=8, pady=6, wrap="word")
        vsb = ttk.Scrollbar(self.frame, command=self.text.yview)
        self.text.configure(yscrollcommand=vsb.set)
        vsb.pack(side="right", fill="y")
        self.text.pack(side="left", fill="both", expand=True)
        self._pump()

    def write(self, s):
        if s:
            self.q.put(str(s))
        return len(s) if s else 0

    def flush(self): pass
    def isatty(self): return False

    def clear(self):
        self.text.configure(state="normal"); self.text.delete("1.0", "end"); self.text.configure(state="disabled")

    def _pump(self):
        try:
            chunks = []
            while True:
                try:
                    chunks.append(self.q.get_nowait())
                except queue.Empty:
                    break
            if chunks:
                t = self.text
                t.configure(state="normal")
                t.insert("end", "".join(chunks))
                t.see("end")
                t.configure(state="disabled")
            self.text.after(40, self._pump)
        except tk.TclError:
            pass


class _MiniTheme:
    """The part of gui_theme.Theme this window uses, in fixed Tokyo Night."""

    def __init__(self, root):
        self.root, self.C = root, dict(_TOKYO)
        face = "Segoe UI" if os.name == "nt" else "TkDefaultFont"
        mono = "Consolas" if os.name == "nt" else "TkFixedFont"
        self.font = tkfont.Font(root=root, family=face, size=10)
        self.font_bold = tkfont.Font(root=root, family=face, size=10, weight="bold")
        self.font_sm = tkfont.Font(root=root, family=face, size=9)
        self.font_mono = tkfont.Font(root=root, family=mono, size=10)
        C, s = self.C, ttk.Style(root)
        s.theme_use("clam")
        s.configure(".", background=C["bg"], foreground=C["fg"], fieldbackground=C["surface2"], troughcolor=C["surface"],
                    bordercolor=C["border"], relief="flat", font=self.font)
        s.configure("TPanedwindow", background=C["bg"])
        s.configure("Sash", background=C["border"], sashthickness=6, gripcount=0)
        for o in ("Vertical", "Horizontal"):
            s.configure(f"{o}.TScrollbar", background=C["surface2"], troughcolor=C["surface"], arrowcolor=C["muted"])
        root.configure(bg=C["bg"])

    def reg(self, w, **tokens):
        for opt, tok in tokens.items():
            w.configure(**{opt: self.C[tok]})
        return w

    def on_change(self, fn): pass
    def settings_panel(self, host): return None
    def settings_button(self, parent, panel, **kw): return None
    def console(self, parent, **kw): return _MiniConsole(self, parent)

    def frame(self, parent, bg="bg", edge=None, **kw):
        return self.reg(tk.Frame(parent, **kw), bg=bg)

    def label(self, parent, text="", kind="normal", bg="bg", font=None, **kw):
        kw.setdefault("anchor", "w")
        return self.reg(tk.Label(parent, text=text, font=font or self.font, **kw), bg=bg, fg=_KINDS[kind])

    def button(self, parent, text, command=None, kind="normal", **kw):
        bg, fg, hover, press = _BTN[kind]
        kw.setdefault("padx", 12)
        kw.setdefault("pady", 5)
        b = tk.Button(parent, text=text, command=command, relief="flat", bd=0, highlightthickness=0, cursor="hand2",
                      font=self.font_bold if kind == "accent" else self.font, **kw)
        self.reg(b, bg=bg, fg=fg, activebackground=press, activeforeground=fg, disabledforeground="dim")
        b.bind("<Enter>", lambda e: str(b["state"]) == "normal" and b.configure(bg=self.C[hover]))
        b.bind("<Leave>", lambda e: str(b["state"]) == "normal" and b.configure(bg=self.C[bg]))
        return b

    def set_enabled(self, b, on):
        b.configure(state="normal" if on else "disabled", cursor="hand2" if on else "")

    def text(self, parent, height=4, width=40, console=False, **kw):
        kw.setdefault("wrap", "word")
        t = tk.Text(parent, height=height, width=width, relief="flat", bd=0, highlightthickness=1, padx=6, pady=4,
                    font=self.font_mono if console else self.font, **kw)
        return self.reg(t, bg="console_bg" if console else "surface2", fg="console_fg" if console else "fg",
                        insertbackground="fg", selectbackground="highlight", selectforeground="fg",
                        highlightbackground="border", highlightcolor="accent")

    def check(self, parent, text, variable, command=None, bg="bg"):
        c = tk.Checkbutton(parent, text=text, variable=variable, command=command, font=self.font, anchor="w", relief="flat",
                           bd=0, highlightthickness=0, cursor="hand2")
        return self.reg(c, bg=bg, fg="fg", activebackground=bg, activeforeground="fg", selectcolor="surface2")


# Worker threads never touch tkinter: they _post() a call, and the main loop runs it.
_UIQ = queue.Queue()


def _post(fn, *args):
    _UIQ.put((fn, args))


# =============================================================================
# The window
# =============================================================================

TEMPLATES = {          # appended to the end of the current Source row
    "copy": "copy preserve", "move": "move preserve verify", "hardlink": "hardlink", "symlink": "symlink",
    "delete": "delete", "verify": "verify sha256", "rename": "rename pattern='' replacement=''",
    "sync": "sync mirror", "hash": "hash output='SHA256SUMS'",
    "try ...": "; try verify", "run ...": "; run 'command'",
}
SYM = {"run": "▶", "ok": "✓", "fail": "✗", "warn": "!", "skip": "·"}
STARTER_CTL = ["# Rows are  SOURCE [actions] [options]  =>  DEST  (Source left, Dest right)",
               "default do = copy preserve", "default conflict = skip", "default elevate = fail"]
MAX_UNDO = 100


class CioApp(tk.Tk):
    def __init__(self, path=None):
        super().__init__()
        self.title("CIO  ·  Batch file jobs")
        self.geometry("1280x820")
        self.minsize(900, 560)
        self.TH = gui_theme.Theme(self) if gui_theme else _MiniTheme(self)
        self.C = self.TH.C
        self.path = None
        self._free = False                    # True while the program itself edits the panes
        self._raw = {}                        # pane -> name of its original Tcl command
        self._undo, self._redo, self._last_snap = [], [], 0.0
        self._state = {}                      # gui row (0-based) -> status key
        self._events = collections.deque()
        self._cancel = None
        self._running = False
        self._ask_all = None
        self._gjob = self._vjob = None
        self._target = None
        self._varnames = []
        self._shown_fail = 0
        self._build()
        self.TH.on_change(lambda th: self._retag())
        self._retag()
        self._drain()
        self.after(1000, self._title_tick)
        if path:
            self.open_file(path)
        else:
            self._set_content(STARTER_CTL, [("", "")])
        self._saved = self.compose()[0]

    # ------------------------------------------------------------------ layout
    def _build(self):
        TH, C = self.TH, self.C
        header = TH.frame(self, bg="surface", height=42)
        header.pack(fill="x")
        header.pack_propagate(False)
        TH.label(header, "  CIO  ·  Batch file jobs", bg="surface", font=TH.font_bold).pack(side="left", padx=12, pady=8)
        self.panel = TH.settings_panel(self)
        gear = TH.settings_button(header, self.panel) if self.panel else None
        if gear:
            gear.pack(side="right", padx=8, pady=6)
        self.fname = TH.label(header, "", "dim", bg="surface", font=TH.font_sm)
        self.fname.pack(side="right", padx=8)

        bar = TH.frame(self, bg="surface2")
        bar.pack(fill="x")
        self.btn = {}

        def b(text, cmd, kind="normal", key=None):
            w = TH.button(bar, text, cmd, kind, padx=10, pady=4)
            w.pack(side="left", padx=(6, 0), pady=6)
            self.btn[key or text] = w
            return w

        def gap():
            TH.frame(bar, bg="border", width=1).pack(side="left", fill="y", padx=(10, 4), pady=8)
        b("Open", self.open_dialog); b("Save", self.save); b("Save as", self.save_as)
        gap()
        b("Check", self.check); b("Plan", self.plan_only); b("Run ▶", self.run_clicked, "accent", "Run")
        b("Stop", self.stop, "danger")
        TH.set_enabled(self.btn["Stop"], False) if hasattr(TH, "set_enabled") else None
        self.dry, self.resume = tk.BooleanVar(), tk.BooleanVar()
        TH.check(bar, "Dry run", self.dry, bg="surface2").pack(side="left", padx=(10, 0))
        TH.check(bar, "Resume", self.resume, bg="surface2").pack(side="left", padx=(6, 0))
        gap()
        b("Add files", self.add_files); b("Add folder", self.add_folder)
        self.opmenu = tk.Menu(self, tearoff=0)
        TH.reg(self.opmenu, bg="surface2", fg="fg", activebackground="accent", activeforeground="bg")
        for name, tpl in TEMPLATES.items():
            self.opmenu.add_command(label=name, command=lambda t=tpl: self.insert_op(t))
        b("Insert op ▾", self._op_popup, key="op")
        b("Browse dest", self.browse_dest)
        b("Delete row", self.delete_rows)

        status = TH.frame(self, bg="surface", height=22)
        status.pack(fill="x", side="bottom")
        status.pack_propagate(False)
        self.status = tk.StringVar(value="Ready.")
        TH.reg(tk.Label(status, textvariable=self.status, font=TH.font_sm, anchor="w"), bg="surface", fg="dim").pack(
            side="left", padx=8, fill="x", expand=True)

        pw = ttk.PanedWindow(self, orient="vertical")
        pw.pack(fill="both", expand=True)
        top = ttk.PanedWindow(pw, orient="horizontal")
        self._build_control(top)
        self._build_rows(top)
        self.console = TH.console(pw)
        pw.add(top, weight=3)
        pw.add(self.console.frame, weight=2)
        self.after(150, lambda: pw.sashpos(0, int(self.winfo_height() * 0.60)))
        self.protocol("WM_DELETE_WINDOW", self._on_close)
        for seq, fn in (("<Control-s>", self.save), ("<Control-o>", self.open_dialog), ("<F5>", self.run_clicked),
                        ("<F6>", self.check), ("<F7>", self.plan_only)):
            self.bind(seq, lambda e, f=fn: f())

    def _head(self, parent, text):
        row = self.TH.frame(parent, bg="surface")
        row.pack(fill="x")
        self.TH.label(row, "  " + text, "dim", bg="surface", font=self.TH.font_bold).pack(side="left", pady=4)
        return row

    def _build_control(self, top):
        TH = self.TH
        f = TH.frame(top)
        self._head(f, "CONTROL  variables, skip, default …")
        self.vars = TH.text(f, height=6, console=True, wrap="none", state="disabled", cursor="hand2")
        self.vars.pack(side="bottom", fill="x")
        TH.label(f, "  RESOLVED  (click to insert)", "dim", bg="surface", font=TH.font_sm).pack(side="bottom", fill="x")
        self.ctl = TH.text(f, height=10, console=True, wrap="none", undo=False)
        self.ctl.pack(fill="both", expand=True)
        self.ctl.bind("<KeyPress>", lambda e: self._snap(), add="+")
        self.ctl.bind("<KeyRelease>", lambda e: self._sched_vars(), add="+")
        self.vars.bind("<Button-1>", self._var_click)
        top.add(f, weight=1)

    def _build_rows(self, top):
        TH = self.TH
        f = TH.frame(top)
        f.columnconfigure(1, weight=1)
        f.rowconfigure(0, weight=1)
        # gutter
        g = TH.frame(f)
        g.grid(row=0, column=0, sticky="ns")
        self._head(g, "#   ")
        self.gut = TH.text(g, height=10, width=7, console=True, wrap="none", cursor="arrow", state="disabled",
                           takefocus=0)
        TH.reg(self.gut, bg="surface", fg="dim")
        self.gut.pack(fill="y", expand=True)
        self.gut_spacer = TH.frame(g, bg="bg", height=15)
        self.gut_spacer.pack(fill="x")
        # source | dest side by side (draggable)
        ph = ttk.PanedWindow(f, orient="horizontal")
        ph.grid(row=0, column=1, sticky="nsew")
        self.src, sf = self._row_pane(ph, "SOURCE  what + how")
        self.dst, df = self._row_pane(ph, "DEST  where to")
        ph.add(sf, weight=3)
        ph.add(df, weight=2)
        self.vsb = ttk.Scrollbar(f, orient="vertical", command=self._vscroll)
        self.vsb.grid(row=0, column=2, sticky="ns")
        for w in (self.src, self.dst, self.gut):
            w.configure(yscrollcommand=lambda a, b, w=w: self._on_yscroll(w, a, b))
        for w in (self.src, self.dst):
            self._lock_rows(w)
            w.bind("<Tab>", lambda e, w=w: self._tab(w, False))
            w.bind("<Shift-Tab>", lambda e, w=w: self._tab(w, True))
            w.bind("<ISO_Left_Tab>", lambda e, w=w: self._tab(w, True))
            w.bind("<KeyRelease>", self._hilite, add="+")
            w.bind("<ButtonRelease-1>", self._hilite, add="+")
            w.bind("<FocusIn>", lambda e, w=w: (setattr(self, "_target", w), self._hilite()), add="+")
        for w in (self.src, self.dst, self.ctl):
            w.bind("<Control-z>", lambda e: self._do_undo(False) or "break")
            w.bind("<Control-y>", lambda e: self._do_undo(True) or "break")
            w.bind("<Control-Z>", lambda e: self._do_undo(True) or "break")
        self.ctl.bind("<FocusIn>", lambda e: setattr(self, "_target", self.ctl), add="+")
        self.after(200, lambda: self.gut_spacer.configure(height=self.src_hsb.winfo_reqheight()))
        top.add(f, weight=4)

    def _row_pane(self, parent, title):
        TH = self.TH
        f = TH.frame(parent)
        self._head(f, title)
        t = TH.text(f, height=10, console=True, wrap="none", undo=False)
        hsb = ttk.Scrollbar(f, orient="horizontal", command=t.xview)
        t.configure(xscrollcommand=hsb.set)
        hsb.pack(side="bottom", fill="x")
        t.pack(fill="both", expand=True)
        if title.startswith("SOURCE"):
            self.src_hsb = hsb
        return t, f

    def _retag(self):
        C = self.C
        for w in (self.src, self.dst, self.ctl):
            w.tag_configure("bad", foreground=C["error"], underline=True)
            w.tag_configure("cur", background=C["highlight"])
            w.tag_raise("sel")
        self.gut.tag_configure("cur", background=C["highlight"])
        for key, tok in (("ok", "success"), ("fail", "error"), ("warn", "warning"), ("run", "accent"), ("skip", "dim")):
            self.gut.tag_configure(key, foreground=C[tok])
        self.gut.tag_configure("num", foreground=C["dim"])
        self.vars.tag_configure("name", foreground=C["accent"])

    # ------------------------------------------------------------------ locked rows
    @contextlib.contextmanager
    def free(self):
        old, self._free = self._free, True
        try:
            yield
        finally:
            self._free = old

    def _lock_rows(self, w):
        """Replace the pane's Tcl command so every insert/delete is mirrored in the other pane (rows stay paired)."""
        wid = str(w)
        orig = wid + "_raw"
        w.tk.call("rename", wid, orig)
        self._raw[w] = orig
        w.tk.createcommand(wid, lambda *a: self._rows_cmd(w, a))

    def _other(self, w):
        return self.dst if w is self.src else self.src

    def _rows_cmd(self, w, args):
        orig = self._raw[w]
        call = lambda *a: w.tk.call(orig, *a)
        if self._free or args[0] not in ("insert", "delete"):
            return call(*args)
        o = self._other(w)
        oraw = lambda *a: o.tk.call(self._raw[o], *a)
        idx = lambda ix: str(call("index", ix))
        end = idx("end-1c")
        norm = lambda ix: end if call("compare", idx(ix), ">", end) else idx(ix)
        if args[0] == "insert":
            k = sum(str(c).count("\n") for c in args[2::2])
            if not k:
                self._edited(False)
                return call(*args)
            L, col = (int(x) for x in norm(args[1]).split("."))
            shift = col == 0 and str(call("get", f"{L}.0", f"{L}.end")) != ""
            self._edited(True)
            res = call(*args)
            oraw("insert", f"{L}.0" if shift else f"{L}.end", "\n" * k)
            return res
        # delete (possibly several ranges)
        rest = args[3:]
        if rest:
            self._rows_cmd(w, args[:3])
            return self._rows_cmd(w, ("delete",) + tuple(rest))
        i1 = norm(args[1])
        i2 = norm(args[2]) if len(args) > 2 else idx(f"{i1}+1c")
        if call("compare", i2, ">", end):
            i2 = end
        if call("compare", i1, ">=", i2):
            return ""
        k = str(call("get", i1, i2)).count("\n")
        if not k:
            self._edited(False)
            return call(*args)
        L1 = int(str(i1).split(".")[0])
        for r in range(L1 + 1, L1 + k + 1):
            if str(oraw("get", f"{r}.0", f"{r}.end")):
                self.bell()
                self.status.set("That would merge rows, and the other pane still has text on one of them. "
                                "Clear it first, or use Delete row.")
                return ""
        self._edited(True)
        res = call("delete", i1, i2)
        oraw("delete", f"{L1}.end", f"{L1 + k}.end")
        return res

    def _edited(self, structural):
        self._snap(structural)
        if self._state:
            self._state.clear()
        self._sched_gutter()

    def _tab(self, w, back):
        row = int(w.index("insert").split(".")[0])
        n = int(self.src.index("end-1c").split(".")[0])
        if w is self.src and not back:
            tgt, r = self.dst, row
        elif w is self.dst and back:
            tgt, r = self.src, row
        elif w is self.dst:
            if row >= n:
                with self.free():
                    for p in (self.src, self.dst):
                        p.insert("end-1c", "\n")
                self._sched_gutter()
            tgt, r = self.src, row + 1
        else:
            tgt, r = self.dst, max(1, row - 1)
        tgt.focus_set()
        tgt.mark_set("insert", f"{r}.end")
        tgt.see("insert")
        return "break"

    def _hilite(self, e=None):
        w = self.focus_get()
        if w not in (self.src, self.dst):
            return
        L = w.index("insert").split(".")[0]
        for t in (self.src, self.dst, self.gut):
            t.tag_remove("cur", "1.0", "end")
            t.tag_add("cur", f"{L}.0", f"{L}.0 lineend+1c")

    # ------------------------------------------------------------------ scrolling (src, dst and gutter move together)
    def _vscroll(self, *a):
        for w in (self.src, self.dst, self.gut):
            w.yview(*a)

    def _on_yscroll(self, origin, first, last):
        self.vsb.set(first, last)
        top = origin.index("@0,0").split(".")[0]
        for w in (self.src, self.dst, self.gut):
            if w is not origin and w.index("@0,0").split(".")[0] != top:
                w.yview_moveto(first)

    # ------------------------------------------------------------------ content <-> file
    def _lines(self, w):
        return w.get("1.0", "end-1c").split("\n")

    def compose(self):
        ctl = self._lines(self.ctl)
        rows = list(zip(self._lines(self.src), self._lines(self.dst)))
        return cio.compose(ctl, rows)

    def _set_content(self, ctl, rows):
        rows = rows or [("", "")]
        with self.free():
            for w, txt in ((self.ctl, "\n".join(ctl)), (self.src, "\n".join(r[0] for r in rows)),
                           (self.dst, "\n".join(r[1] for r in rows))):
                w.configure(state="normal")
                w.delete("1.0", "end")
                w.insert("1.0", txt)
                w.tag_remove("bad", "1.0", "end")
        self._state.clear()
        self._undo.clear()
        self._redo.clear()
        self._refresh_gutter()
        self._refresh_vars()

    def _base_dir(self):
        return os.path.dirname(self.path) if self.path else os.getcwd()

    def open_file(self, path):
        try:
            with open(path, encoding="utf-8-sig") as f:
                ctl, rows = cio.split_layout(f.read())
        except OSError as e:
            messagebox.showerror("Open", str(e))
            return False
        self.path = os.path.abspath(path)
        self._set_content(ctl, rows)
        self._saved = self.compose()[0]
        self.status.set(f"Opened {self.path}")
        return True

    def _dirty(self):
        return self.compose()[0] != self._saved

    def _ask_save(self):
        """True when it is fine to go on (saved, or the user chose not to)."""
        if not self._dirty():
            return True
        a = messagebox.askyesnocancel("Unsaved changes", "Save the changes to this project first?")
        if a is None:
            return False
        return self.save() if a else True

    def open_dialog(self):
        if self._running or not self._ask_save():
            return
        p = filedialog.askopenfilename(filetypes=[("CIO project", "*.cio"), ("Text", "*.txt"), ("All", "*.*")])
        if p:
            self.open_file(p)

    def save(self):
        if not self.path:
            return self.save_as()
        text = self.compose()[0]
        try:
            tmp = self.path + ".part"
            with open(tmp, "w", encoding="utf-8", newline="\n") as f:
                f.write(text)
            os.replace(tmp, self.path)
        except OSError as e:
            messagebox.showerror("Save", str(e))
            return False
        self._saved = text
        self.status.set(f"Saved {self.path}")
        return True

    def save_as(self):
        p = filedialog.asksaveasfilename(defaultextension=".cio", filetypes=[("CIO project", "*.cio"), ("All", "*.*")])
        if not p:
            return False
        self.path = os.path.abspath(p)
        return self.save()

    def _title_tick(self):
        try:
            name = os.path.basename(self.path) if self.path else "untitled"
            self.title(("• " if self._dirty() else "") + name + "  ·  CIO")
            self.fname.configure(text=self.path or "not saved yet (relative paths use " + os.getcwd() + ")")
            self.after(1000, self._title_tick)
        except tk.TclError:
            pass

    def _on_close(self):
        if self._running and not messagebox.askyesno("Running", "A run is in progress. Stop it and close?"):
            return
        if self._cancel:
            self._cancel.set()
        if self._ask_save():
            self.destroy()

    # ------------------------------------------------------------------ undo / redo (whole-editor snapshots)
    def _state_now(self):
        return tuple(w.get("1.0", "end-1c") for w in (self.ctl, self.src, self.dst))

    def _snap(self, force=False):
        now = time.time()
        if self._free or self._running:
            return
        if force or now - self._last_snap > 0.7:
            cur = self._state_now()
            if not self._undo or self._undo[-1] != cur:
                self._undo.append(cur)
                del self._undo[:-MAX_UNDO]
                self._redo.clear()
        self._last_snap = now

    def _do_undo(self, redo):
        if self._running:
            return
        a, b = (self._redo, self._undo) if redo else (self._undo, self._redo)
        cur = self._state_now()
        while a and a[-1] == cur:
            a.pop()
        if not a:
            return
        st = a.pop()
        b.append(cur)
        with self.free():
            for w, txt in zip((self.ctl, self.src, self.dst), st):
                w.delete("1.0", "end")
                w.insert("1.0", txt)
        self._sched_gutter()
        self._sched_vars()

    # ------------------------------------------------------------------ gutter and resolved variables
    def _sched_gutter(self):
        if self._gjob is None:
            self._gjob = self.after(40, self._refresh_gutter)

    def _refresh_gutter(self):
        self._gjob = None
        left, right = self._lines(self.src), self._lines(self.dst)
        out = [f"{num:>4} {SYM.get(self._state.get(i), ' ')}" for i, num in enumerate(self._numbers(left, right))]
        g = self.gut
        g.configure(state="normal")
        g.delete("1.0", "end")
        g.insert("1.0", "\n".join(out))
        for i, key in self._state.items():
            g.tag_add(key, f"{i + 1}.5", f"{i + 1}.6")
        g.tag_add("num", "1.0", "end")
        for key in SYM:
            g.tag_raise(key)
        g.configure(state="disabled")
        g.yview_moveto(self.src.yview()[0])
        self._hilite()

    @staticmethod
    def _numbers(left, right):
        """Row numbers as the plan counts them: comment and blank lines have none."""
        out, n = [], 0
        for l, d in zip(left, right):
            ls = l.strip()
            if (not ls and not d.strip()) or (ls.startswith("#") and not d.strip()):
                out.append("")
            else:
                n += 1
                out.append(str(n))
        return out

    def _sched_vars(self):
        if self._vjob is None:
            self._vjob = self.after(400, self._refresh_vars)

    def _refresh_vars(self):
        self._vjob = None
        try:
            proj = cio.parse("\n".join(self._lines(self.ctl)), self._base_dir())
        except Exception:                                     # noqa: BLE001 - a half-typed line must never break the window
            return
        self._varnames = list(proj.variables)
        v = self.vars
        v.configure(state="normal")
        v.delete("1.0", "end")
        for i, name in enumerate(self._varnames):
            val, kind = proj.variables[name]
            try:
                shown = val if kind == "s" else cio.expand(proj, val, 0)
            except cio.ParseError as e:
                shown = f"⚠ {e.msg}"
            v.insert("end", f"${name}", "name")
            v.insert("end", f" = {shown}" + ("\n" if i < len(self._varnames) - 1 else ""))
        v.configure(state="disabled")

    def _var_click(self, e):
        i = int(self.vars.index(f"@{e.x},{e.y}").split(".")[0]) - 1
        if 0 <= i < len(self._varnames):
            w = self._target or self.src
            w.focus_set()
            w.insert("insert", "$" + self._varnames[i])
        return "break"

    # ------------------------------------------------------------------ helpers (buttons)
    def _row_now(self):
        w = self.focus_get()
        w = w if w in (self.src, self.dst) else (self._target if self._target in (self.src, self.dst) else self.src)
        return w, int(w.index("insert").split(".")[0])

    def _append_rows(self, lefts):
        if not lefts:
            return
        src, dst = self._lines(self.src), self._lines(self.dst)
        with self.free():
            if src[-1].strip() == "" and dst[-1].strip() == "":
                src.pop(), dst.pop()
            for p in lefts:
                src.append(p)
                dst.append("")
            for w, lines in ((self.src, src), (self.dst, dst)):
                w.delete("1.0", "end")
                w.insert("1.0", "\n".join(lines))
        self._snap(True)
        self._sched_gutter()
        self.src.see("end")

    def add_files(self):
        ps = filedialog.askopenfilenames(title="Add files (one row each)")
        self._append_rows([cio.quote_path(os.path.normpath(p)) for p in ps])

    def add_folder(self):
        p = filedialog.askdirectory(title="Add folder (copies recursively)")
        if p:
            self._append_rows([cio.quote_path(os.path.normpath(p))])

    def browse_dest(self):
        p = filedialog.askdirectory(title="Destination folder for the current row")
        if not p:
            return
        _, r = self._row_now()
        self._snap(True)
        with self.free():
            self.dst.delete(f"{r}.0", f"{r}.end")
            self.dst.insert(f"{r}.0", cio.quote_path(os.path.normpath(p)))
        self._sched_gutter()

    def _op_popup(self):
        b = self.btn["op"]
        self.opmenu.tk_popup(b.winfo_rootx(), b.winfo_rooty() + b.winfo_height())

    def insert_op(self, tpl):
        _, r = self._row_now()
        cur = self.src.get(f"{r}.0", f"{r}.end").rstrip()
        self._snap(True)
        with self.free():
            self.src.delete(f"{r}.0", f"{r}.end")
            if not cur:
                self.src.insert(f"{r}.0", "PATH " + tpl)
            else:
                self.src.insert(f"{r}.0", cur + ("" if tpl.startswith(";") else " ") + tpl)
        self.src.focus_set()
        if not cur:
            self.src.tag_remove("sel", "1.0", "end")
            self.src.tag_add("sel", f"{r}.0", f"{r}.4")
            self.src.mark_set("insert", f"{r}.4")
        else:
            self.src.mark_set("insert", f"{r}.end")
        self._sched_gutter()

    def delete_rows(self):
        n = int(self.src.index("end-1c").split(".")[0])
        a = b = None
        for w in (self.src, self.dst):
            try:
                a = int(w.index("sel.first").split(".")[0])
                b = int(w.index("sel.last").split(".")[0])
                break
            except tk.TclError:
                continue
        if a is None:
            a = b = self._row_now()[1]
        self._snap(True)
        with self.free():
            for w in (self.src, self.dst):
                if b - a + 1 >= n:
                    w.delete("1.0", "end")
                elif b < n:
                    w.delete(f"{a}.0", f"{b + 1}.0")
                else:
                    w.delete(f"{a - 1}.end", f"{b}.end")
        self._sched_gutter()
        self.status.set(f"Deleted {b - a + 1} row(s). Ctrl+Z undoes it.")

    # ------------------------------------------------------------------ check / plan / run
    def _out(self, text):
        self.console.write(text if text.endswith("\n") else text + "\n")

    def _mark_bad(self, errors, where):
        inv = {line: row for row, line in where.items()}
        nctl = len(self._lines(self.ctl))
        for w in (self.src, self.ctl):
            w.tag_remove("bad", "1.0", "end")
        for e in errors:
            if e.line in inv:
                r = inv[e.line] + 1
                self.src.tag_add("bad", f"{r}.0", f"{r}.end")
            elif 0 < e.line <= nctl:
                self.ctl.tag_add("bad", f"{e.line}.0", f"{e.line}.end")

    def _prepare(self):
        """Compose and parse the project. -> Project, or None after showing the problems."""
        text, where = self.compose()
        proj = cio.parse(text, self._base_dir(), self.path)
        self._where = where
        self._mark_bad(proj.errors, where)
        if proj.errors:
            inv = {line: row for row, line in where.items()}
            self._out(f"── {len(proj.errors)} problem(s) ──")
            for e in proj.errors:
                if e.line in inv:
                    nums = self._numbers(self._lines(self.src), self._lines(self.dst))
                    where_txt = f"row {nums[inv[e.line]]}"
                else:
                    where_txt = f"Control line {e.line}"
                self._out(f"  ✗ {where_txt}: {e.msg}")
            self.status.set(f"{len(proj.errors)} problem(s), marked in red: {proj.errors[0].msg}")
            return None
        return proj

    def check(self):
        if self._running:
            return
        proj = self._prepare()
        if proj:
            self._out(f"✓ Check: {len(proj.rows)} row(s), {len(proj.variables)} variable(s), no problems.")
            self.status.set("Check passed.")

    def plan_only(self):
        self._start_plan(False)

    def run_clicked(self):
        self._start_plan(True)

    def _busy(self, on):
        self._running = on
        for k, w in self.btn.items():
            if hasattr(self.TH, "set_enabled"):
                self.TH.set_enabled(w, (k == "Stop") == on if k == "Stop" else not on)
            else:
                w.configure(state="normal" if ((k == "Stop") == on if k == "Stop" else not on) else "disabled")
        for w in (self.ctl, self.src, self.dst):
            w.configure(state="disabled" if on else "normal")

    def _start_plan(self, run_after):
        if self._running:
            return
        proj = self._prepare()
        if not proj:
            return
        self._busy(True)
        self.status.set("Planning …")
        self._out("── plan ──")

        def work():
            try:
                plan = cio.make_plan(proj, interactive=True)
            except Exception as e:                            # noqa: BLE001
                _post(self._failed, f"Planning failed: {e}")
                return
            _post(self._plan_done, plan, run_after)
        threading.Thread(target=work, daemon=True).start()

    def _failed(self, msg):
        self._out("✗ " + msg)
        self.status.set(msg)
        self._busy(False)

    def _gui_row(self, cio_row):
        inv = {line: row for row, line in self._where.items()}
        return inv.get(cio_row.line)

    def _plan_done(self, plan, run_after):
        self._plan = plan
        self._out(cio.format_plan(plan))
        self._state.clear()
        for rp in plan.rows:
            g = self._gui_row(rp.row)
            if g is not None and rp.errors:
                self._state[g] = "fail"
            elif g is not None and rp.warnings:
                self._state[g] = "warn"
        self._sched_gutter()
        if not run_after:
            self._busy(False)
            self.status.set(f"Plan: {plan.files} file(s), {cio.human(plan.bytes)}"
                            + (f", {len(plan.errors)} error(s)" if plan.errors else "") + ".")
            return
        if plan.errors:
            self._failed("The plan has errors; fix them first (rows marked ✗).")
            return
        dry = self.dry.get()
        kinds = collections.Counter()
        for rp in plan.rows:
            for k, n in rp.destructive.items():
                kinds[k] += n
        if kinds and not dry:
            lines = "\n".join(f"  • {k}: {n} file(s)" for k, n in kinds.items())
            if not messagebox.askyesno("Run", f"This run will:\n{lines}\n\nGo ahead?", icon="warning"):
                self._out("Not run.")
                self._failed("Cancelled before running.")
                return
        self._start_run(plan, dry)

    def _start_run(self, plan, dry):
        self._state.clear()
        self._ask_all = None
        self._shown_fail = 0
        self._cancel = threading.Event()
        opts = cio.RunOptions(dry, self.resume.get(), None, self._ask_from_worker)
        cancel = self._cancel
        self._out(f"── {'dry run' if dry else 'run'} ──")
        self.status.set("Running … (Stop finishes the files in flight)")

        def work():
            try:
                res = cio.run(plan, opts, self._events.append, cancel)
            except BaseException as e:                        # noqa: BLE001 - SystemExit too: the window must not hang
                _post(self._failed, f"Run failed: {e}")
                return
            _post(self._run_done, plan, res)
        threading.Thread(target=work, daemon=True).start()

    def stop(self):
        if self._cancel and self._running:
            self._cancel.set()
            self.status.set("Stopping after the files in flight …")

    # ---- events from the worker (drained a slice at a time so a huge run cannot freeze the window)
    def _drain(self):
        try:
            for _ in range(60):
                try:
                    fn, args = _UIQ.get_nowait()
                except queue.Empty:
                    break
                try:
                    fn(*args)
                except tk.TclError:
                    pass
            for _ in range(500):
                try:
                    ev = self._events.popleft()
                except IndexError:
                    break
                self._on_event(ev)
            self.after(30, self._drain)
        except tk.TclError:
            pass

    def _on_event(self, ev):
        t = ev["type"]
        plan = getattr(self, "_plan", None)
        rows = {rp.row.index: rp.row for rp in plan.rows} if plan else {}
        g = self._gui_row(rows[ev["row"]]) if "row" in ev and ev["row"] in rows else None
        if t == "row_start" and g is not None:
            self._state[g] = "run"
            self._sched_gutter()
        elif t == "file" and ev["status"] in ("failed", "warn"):
            if self._shown_fail < 200:
                self._out(f"  [{ev['status']}] row {ev['row']} {ev['path']}" + (f": {ev['msg']}" if ev["msg"] else ""))
            elif self._shown_fail == 200:
                self._out("  … more problems are not listed here; the totals are at the end")
            self._shown_fail += 1
        elif t == "row_done":
            if g is not None:
                self._state[g] = "fail" if ev["failed"] else "warn" if ev["warn"] else "ok" if ev["ok"] else "skip"
                self._sched_gutter()
            self._out(f"row {ev['row']} done: ok {ev['ok']}, warnings {ev['warn']}, failed {ev['failed']}, "
                      f"skipped {ev['skipped']}" + (f", extras deleted {ev['mirrored']}" if ev["mirrored"] else ""))
        elif t == "log":
            self._out(ev["msg"])

    def _run_done(self, plan, res):
        while self._events:                                   # whatever is still queued comes before the summary
            self._on_event(self._events.popleft())
        for rr in res.rows:
            rp = next((p for p in plan.rows if p.row.index == rr.index), None)
            g = self._gui_row(rp.row) if rp else None
            if g is not None:
                self._state[g] = "fail" if rr.failed else "warn" if rr.warn else "ok" if rr.ok else "skip"
        self._sched_gutter()
        tail = " (stopped by on-error=stop)" if res.stopped else " (cancelled)" if res.cancelled else ""
        msg = (f"Done in {res.seconds:.1f}s: ok {res.total('ok')}, warnings {res.total('warn')}, "
               f"failed {res.total('failed')}, skipped {res.total('skipped')}{tail}")
        self._out("\n" + msg)
        self.status.set(msg)
        self._busy(False)

    # ---- conflict=ask: the worker waits while the window asks
    def _ask_from_worker(self, src, dest):
        if self._ask_all:
            return self._ask_all
        box, done = {}, threading.Event()
        _post(self._ask_dialog, src, dest, box, done)
        done.wait()
        return box.get("ans", "cancel")

    def _ask_dialog(self, src, dest, box, done):
        TH = self.TH
        win = tk.Toplevel(self)
        win.title("File exists")
        win.transient(self)
        TH.reg(win, bg="bg")
        TH.label(win, f"Already exists:\n{dest}\n\nSource:\n{src}", bg="bg", justify="left", wraplength=560).pack(
            padx=16, pady=(14, 8), anchor="w")
        every = tk.BooleanVar()
        TH.check(win, "Same answer for the rest of this run", every).pack(padx=16, anchor="w")
        row = TH.frame(win)
        row.pack(padx=16, pady=12, anchor="e")

        def pick(ans):
            box["ans"] = ans
            if every.get() and ans != "cancel":
                self._ask_all = ans
            win.destroy()
        for text, ans, kind in (("Overwrite", "overwrite", "normal"), ("Skip", "skip", "normal"),
                                ("Keep both (rename)", "rename", "normal"), ("Abort run", "cancel", "danger")):
            TH.button(row, text, lambda a=ans: pick(a), kind).pack(side="left", padx=4)
        win.protocol("WM_DELETE_WINDOW", lambda: pick("cancel"))
        win.grab_set()
        win.wait_window()
        done.set()


def main():
    app = CioApp(sys.argv[1] if len(sys.argv) > 1 else None)
    app.mainloop()


if __name__ == "__main__":
    main()
