#!/usr/bin/env python3
"""
ce_gui.pyw  -  Tkinter front-end for ce.py (dark edition)

Run:  python ce_gui.pyw      (ce.py must be next to it; gui_theme.py next to it too for the themes and the settings panel)

Tabs
  Create   zip / 7z with all options, optional verify after creating
  Extract  any supported format, optional SHA-256 check first, optional delete of the archive / its log afterwards
  Split    multi-threaded folder splitter with checksums
  Verify   split part folders, archives (every volume, optional integrity test) and SHA256SUMS files

The console under the tabs is a pane: drag the bar above it to make it taller. print() and errors from ce.py land in it.
View settings (the gear): six themes, density, console font. Saved in gui.json, shared with the other Tools GUIs.
Without gui_theme.py it still runs, in fixed Tokyo Night and without the settings panel.
"""
import argparse
import os
import queue
import sys
import threading
import tkinter as tk
from tkinter import filedialog, messagebox, ttk
from tkinter import font as tkfont
from types import SimpleNamespace

# -- ce.py and gui_theme.py live next to this file
_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)
try:
    import ce
except ImportError:
    sys.exit("ce.py not found. Place ce_gui.pyw in the same folder as ce.py.")
try:
    import gui_theme
except ImportError:
    gui_theme = None


# =============================================================================
# Fallback look: used only when gui_theme.py is not next to this file
# =============================================================================

_TOKYO = {"bg": "#1a1b26", "surface": "#24283b", "surface2": "#2a2e42", "surface3": "#32374d", "border": "#3b4261",
          "fg": "#c0caf5", "muted": "#9aa5ce", "dim": "#565f89", "accent": "#7aa2f7", "accent_dark": "#4a6fd8",
          "success": "#9ece6a", "warning": "#e0af68", "error": "#f7768e", "console_bg": "#16161e",
          "console_fg": "#a9b1d6", "highlight": "#2d3561"}
_TOKYO["fg_muted"], _TOKYO["fg_dim"] = _TOKYO["muted"], _TOKYO["dim"]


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
                for i, part in enumerate("".join(chunks).replace("\r\n", "\n").split("\r")):
                    if i:
                        t.delete("end-1c linestart", "end-1c")      # a bare \r rewrites the line (progress)
                    t.insert("end", part)
                t.see("end")
                t.configure(state="disabled")
            self.text.after(40, self._pump)
        except tk.TclError:
            pass


class _MiniTheme:
    """Same small interface as gui_theme.Theme, fixed Tokyo Night, no settings panel, no scrolling pages."""

    def __init__(self, root):
        self.root, self.C = root, dict(_TOKYO)
        face = "Segoe UI" if os.name == "nt" else "TkDefaultFont"
        mono = "Consolas" if os.name == "nt" else "TkFixedFont"
        self.font = tkfont.Font(root=root, family=face, size=10)
        self.font_bold = tkfont.Font(root=root, family=face, size=10, weight="bold")
        self.font_sm = tkfont.Font(root=root, family=face, size=9)
        self.font_mono = tkfont.Font(root=root, family=mono, size=10)
        self.W = SimpleNamespace(Label=tk.Label, Frame=tk.Frame, Entry=tk.Entry, Text=tk.Text)
        C, s = self.C, ttk.Style(root)
        s.theme_use("clam")
        s.configure(".", background=C["bg"], foreground=C["fg"], fieldbackground=C["surface2"], troughcolor=C["surface"],
                    selectbackground=C["accent"], selectforeground=C["bg"], insertcolor=C["fg"], bordercolor=C["border"],
                    relief="flat", font=self.font)
        s.configure("TButton", background=C["surface2"], padding=[8, 4])
        s.map("TButton", background=[("active", C["surface3"]), ("pressed", C["border"])])
        s.configure("Accent.TButton", background=C["accent"], foreground=C["bg"], font=self.font_bold, padding=[14, 6])
        s.map("Accent.TButton", background=[("active", C["accent_dark"])])
        for w in ("TEntry", "TSpinbox"):
            s.configure(w, fieldbackground=C["surface2"], arrowcolor=C["muted"], padding=5)
        s.configure("TCombobox", fieldbackground=C["surface2"], arrowcolor=C["muted"], padding=5)
        s.map("TCombobox", fieldbackground=[("readonly", C["surface2"])], foreground=[("readonly", C["fg"])])
        s.configure("TCheckbutton", background=C["bg"])
        s.map("TCheckbutton", background=[("active", C["bg"])],
              indicatorcolor=[("selected", C["accent"]), ("!selected", C["surface2"])])
        s.configure("TNotebook", background=C["bg"], borderwidth=0)
        s.configure("TNotebook.Tab", background=C["surface"], foreground=C["muted"], padding=[16, 7])
        s.map("TNotebook.Tab", background=[("selected", C["bg"])], foreground=[("selected", C["accent"])])
        s.configure("Horizontal.TProgressbar", troughcolor=C["surface2"], background=C["accent"], thickness=8)
        s.configure("TPanedwindow", background=C["bg"])
        s.configure("Sash", background=C["border"], sashthickness=6, gripcount=0)
        s.configure("Vertical.TScrollbar", background=C["surface2"], troughcolor=C["surface"], arrowcolor=C["muted"])
        root.configure(bg=C["bg"])

    def reg(self, w, **tokens):
        for opt, tok in tokens.items():
            w.configure(**{opt: self.C[tok]})
        return w

    def settings_panel(self, host): return None
    def settings_button(self, parent, panel): return None
    def scrolled(self, parent, factory): return factory(parent)
    def console(self, parent): return _MiniConsole(self, parent)


# Worker threads never touch tkinter: they _post() a call, and the main loop runs it (see CEApp._drain).
_UIQ = queue.Queue()


def _post(fn, *args):
    _UIQ.put((fn, args))


def _why(exc):
    """Readable text for an exception; SystemExit('msg') carries the message, SystemExit(1) does not."""
    if isinstance(exc, SystemExit):
        return exc.code if isinstance(exc.code, str) and exc.code else "stopped (exit code %s)" % exc.code
    return exc


TH = C = W = F = F_BOLD = F_SM = F_MONO = None


def _boot_theme(root):
    """Create the theme once the Tk root exists; the tab code below reads these module globals when it builds."""
    global TH, C, W, F, F_BOLD, F_SM, F_MONO
    TH = gui_theme.Theme(root) if gui_theme else _MiniTheme(root)
    C, W = TH.C, TH.W
    F, F_BOLD, F_SM, F_MONO = TH.font, TH.font_bold, TH.font_sm, TH.font_mono


# =============================================================================
# Shared UI helpers
# =============================================================================

def _section(parent, text: str):
    """Visually distinct section header with left accent bar."""
    outer = W.Frame(parent, bg=C["bg"])
    outer.pack(fill="x", padx=12, pady=(12, 4))
    W.Frame(outer, bg=C["accent"], width=3).pack(side="left", fill="y")
    W.Label(outer,
             text=f"  {text.upper()}",
             bg=C["bg"],
             fg=C["fg_dim"],
             font=F_BOLD).pack(side="left", pady=2)
    return outer


def _sep(parent):
    """Thin horizontal separator line."""
    W.Frame(parent, bg=C["border"], height=1).pack(fill="x", padx=12, pady=2)


def _field_row(parent, label: str, var, width=40, browse=None, show=None):
    """Labelled entry row with optional browse button."""
    row = W.Frame(parent, bg=C["bg"])
    row.pack(fill="x", padx=12, pady=3)

    W.Label(row, text=label, bg=C["bg"], fg=C["fg_muted"],
             font=F, width=18, anchor="w").pack(side="left")

    entry_kw = dict(
        textvariable=var, width=width,
        bg=C["surface2"], fg=C["fg"],
        insertbackground=C["fg"],
        relief="flat",
        highlightthickness=1,
        highlightbackground=C["border"],
        highlightcolor=C["accent"],
        font=F,
    )
    if show:
        entry_kw["show"] = show
    ent = W.Entry(row, **entry_kw)
    ent.pack(side="left", padx=(4, 4), ipady=3)

    if browse == "file":
        ttk.Button(row, text="Browse…",
                   command=lambda: _pick_file(var)).pack(side="left")
    elif browse == "dir":
        ttk.Button(row, text="Browse…",
                   command=lambda: _pick_dir(var)).pack(side="left")
    return row


def _text_box(parent, height=3, width=42):
    """Dark-styled multi-line text input."""
    t = W.Text(parent, height=height, width=width,
                bg=C["surface2"], fg=C["fg"],
                insertbackground=C["fg"],
                selectbackground=C["highlight"],
                selectforeground=C["fg"],
                relief="flat",
                highlightthickness=1,
                highlightbackground=C["border"],
                highlightcolor=C["accent"],
                font=F, padx=6, pady=4)
    return t


def _check(parent, label: str, var):
    ttk.Checkbutton(parent, text=label, variable=var).pack(side="left", padx=6)


def _pick_file(var, filetypes=None):
    p = filedialog.askopenfilename(filetypes=filetypes or [("All files", "*.*")])
    if p: var.set(p)


def _pick_dir(var):
    p = filedialog.askdirectory()
    if p: var.set(p)


def _status_label(parent, var):
    """Status label that changes color based on content."""
    lbl = W.Label(parent, textvariable=var,
                   bg=C["bg"], fg=C["fg_muted"],
                   font=F_SM, anchor="w")
    lbl.pack(anchor="w", padx=12, pady=(2, 0))

    def _refresh(*_):
        txt = var.get()
        if "✓" in txt or "Done" in txt or "passed" in txt:
            TH.reg(lbl, fg="success")
        elif "Error" in txt or "FAILED" in txt or "✗" in txt:
            TH.reg(lbl, fg="error")
        elif "Running" in txt or "…" in txt or "%" in txt:
            TH.reg(lbl, fg="warning")
        else:
            TH.reg(lbl, fg="muted")

    var.trace_add("write", _refresh)
    return lbl


# =============================================================================
# Tab: Create Archive
# =============================================================================

class CreateTab(ttk.Frame):
    def __init__(self, parent):
        super().__init__(parent)
        self.configure(style="TFrame")
        self._build()

    def _build(self):
        # ── Sources ──────────────────────────────────────────────────────────
        _section(self, "Source")
        sf = W.Frame(self, bg=C["bg"])
        sf.pack(fill="x", padx=12, pady=3)
        W.Label(sf, text="Source path(s):", bg=C["bg"], fg=C["fg_muted"],
                 font=F, width=18, anchor="w").pack(side="left")

        self.source_box = _text_box(sf, height=3, width=42)
        self.source_box.pack(side="left", padx=(4, 4))

        bf = W.Frame(sf, bg=C["bg"])
        bf.pack(side="left")
        ttk.Button(bf, text="Add File…",  command=self._add_file).pack(fill="x", pady=1)
        ttk.Button(bf, text="Add Folder…",command=self._add_folder).pack(fill="x", pady=1)
        ttk.Button(bf, text="Clear",
                   command=lambda: self.source_box.delete("1.0","end")).pack(fill="x", pady=1)

        # ── Output ───────────────────────────────────────────────────────────
        _section(self, "Output")
        self.out_var  = tk.StringVar()
        self.name_var = tk.StringVar()
        _field_row(self, "Output directory:", self.out_var, browse="dir")
        _field_row(self, "Filename (optional):", self.name_var)
        W.Label(self, text="  A name ending in .zip or .7z is used exactly as typed; otherwise the format's extension is added",
                 bg=C["bg"], fg=C["fg_dim"], font=F_SM).pack(anchor="w", padx=12)

        # ── Options ──────────────────────────────────────────────────────────
        _section(self, "Options")
        row1 = W.Frame(self, bg=C["bg"]); row1.pack(fill="x", padx=12, pady=3)
        W.Label(row1, text="Format:", bg=C["bg"], fg=C["fg_muted"],
                 font=F, width=18).pack(side="left")
        self.fmt_var = tk.StringVar(value="7z")
        ttk.Combobox(row1, textvariable=self.fmt_var,
                     values=["7z","zip"], width=6, state="readonly").pack(side="left", padx=4)
        W.Label(row1, text="  Compression:", bg=C["bg"], fg=C["fg_muted"],
                 font=F, width=14).pack(side="left")
        self.method_var = tk.StringVar(value="deflate")
        method_cb = ttk.Combobox(row1, textvariable=self.method_var,
                     values=["deflate","store"], width=8, state="readonly")
        method_cb.pack(side="left", padx=4)

        # Every level 1-9 is selectable. Named presets are marked, e.g.
        # "7  Medium-High  [medium-high]"; unnamed ones look like "6  [6]".
        # The text in brackets is exactly what the CLI accepts for -l/--level.
        names = {v: k for k, v in ce.LEVELS.items()}
        self._level_labels = {}
        for n in range(1, 10):
            cli = names.get(n, str(n))
            label = (f"{n}  {cli.title()}  [{cli}]" if n in names
                     else f"{n}  [{n}]")
            self._level_labels[label] = cli
        W.Label(row1, text="  Level:", bg=C["bg"], fg=C["fg_muted"],
                 font=F).pack(side="left")
        default_label = next(l for l, c in self._level_labels.items()
                             if ce.parse_level(c) == ce.parse_level(ce.DEFAULT_LEVEL))
        self.level_var = tk.StringVar(value=default_label)
        self.level_cb = ttk.Combobox(
            row1, textvariable=self.level_var,
            values=list(self._level_labels), width=24, state="readonly")
        self.level_cb.pack(side="left", padx=4)

        # Level has no effect in store mode, so grey it out there.
        def _sync_level(*_):
            self.level_cb.config(
                state="disabled" if self.method_var.get() == "store" else "readonly")
        method_cb.bind("<<ComboboxSelected>>", _sync_level)

        row2 = W.Frame(self, bg=C["bg"]); row2.pack(fill="x", padx=12, pady=3)
        W.Label(row2, text="Volume size:", bg=C["bg"], fg=C["fg_muted"],
                 font=F, width=18).pack(side="left")
        self.vol_var = tk.StringVar()
        W.Entry(row2, textvariable=self.vol_var, width=8,
                 bg=C["surface2"], fg=C["fg"], insertbackground=C["fg"],
                 relief="flat", highlightthickness=1,
                 highlightbackground=C["border"], highlightcolor=C["accent"],
                 font=F).pack(side="left", padx=4, ipady=3)
        W.Label(row2, text="(e.g. 4G  ·  blank = single file)",
                 bg=C["bg"], fg=C["fg_dim"], font=F_SM).pack(side="left")

        self.pw_var = tk.StringVar()
        _field_row(self, "Password:", self.pw_var, width=18, show="*")

        row4 = W.Frame(self, bg=C["bg"]); row4.pack(fill="x", padx=12, pady=3)
        W.Label(row4, text="Exclude:", bg=C["bg"], fg=C["fg_muted"],
                 font=F, width=18).pack(side="left")
        self.excl_var = tk.StringVar()
        W.Entry(row4, textvariable=self.excl_var, width=28,
                 bg=C["surface2"], fg=C["fg"], insertbackground=C["fg"],
                 relief="flat", highlightthickness=1,
                 highlightbackground=C["border"], highlightcolor=C["accent"],
                 font=F).pack(side="left", padx=4, ipady=3)
        W.Label(row4, text="(space-separated, e.g. *.tmp)",
                 bg=C["bg"], fg=C["fg_dim"], font=F_SM).pack(side="left")

        chk = W.Frame(self, bg=C["bg"]); chk.pack(fill="x", padx=12, pady=4)
        self.dry_var    = tk.BooleanVar()
        self.resume_var = tk.BooleanVar()
        self.native_var = tk.BooleanVar()
        _check(chk, "Dry run",       self.dry_var)
        _check(chk, "Resume",        self.resume_var)
        _check(chk, "Native 7z.exe", self.native_var)
        self.verify_var = tk.BooleanVar()
        _check(chk, "Verify after create", self.verify_var)

        # ── Progress ─────────────────────────────────────────────────────────
        _sep(self)
        self.prog_var = tk.DoubleVar()
        ttk.Progressbar(self, variable=self.prog_var, maximum=100,
                        style="Accent.Horizontal.TProgressbar"
                        ).pack(fill="x", padx=12, pady=6)
        self.status_var = tk.StringVar(value="Ready")
        _status_label(self, self.status_var)

        ttk.Button(self, text="▶   Create Archive",
                   style="Accent.TButton",
                   command=self._start).pack(pady=10)

    def _add_file(self):
        p = filedialog.askopenfilename()
        if p: self.source_box.insert("end", p + "\n")

    def _add_folder(self):
        p = filedialog.askdirectory()
        if p: self.source_box.insert("end", p + "\n")

    def _start(self):
        raw     = self.source_box.get("1.0","end").strip().splitlines()
        sources = [s.strip() for s in raw if s.strip() and os.path.exists(s.strip())]
        if not sources:
            messagebox.showerror("Error", "No valid source paths."); return
        out_dir = self.out_var.get().strip()
        if not out_dir:
            messagebox.showerror("Error", "Output directory is required."); return
        if self.native_var.get() and not ce.find_7z_exe():
            messagebox.showerror("Error",
                "7z.exe not found.\nPlace 7z.exe next to ce.py or set CE_7Z_PATH."); return

        # Read every tk.Variable HERE, on the main thread, and hand the
        # background thread a finished, plain-Python argparse.Namespace -
        # tkinter variable access from a worker thread is not reliably
        # safe (confirmed firsthand while building cio_gui.pyw: it can
        # raise "main thread is not in main loop").
        vol_str = self.vol_var.get().strip()
        args = argparse.Namespace(
            source=sources, output=out_dir,
            name=self.name_var.get().strip() or None,
            format=self.fmt_var.get(), method=self.method_var.get(),
            level=self._level_labels[self.level_var.get()],
            volume=vol_str or None, password=self.pw_var.get() or None,
            exclude=self.excl_var.get().split() or None,
            resume=self.resume_var.get(), log=None,
            dry_run=self.dry_var.get(), use_native_7z=self.native_var.get(),
            yes=True,  # the Start button is already the confirmation step
            sample_size=100, verify=self.verify_var.get(),
        )
        self.prog_var.set(0)
        self.status_var.set("Running …")
        threading.Thread(target=self._run, args=(args,), daemon=True).start()

    def _run(self, args):
        def cb(pct, spd, eta):
            _post(self._update_progress, pct, spd, eta)

        try:
            code = ce.cmd_create(args, progress_callback=cb)
            if code == 0:
                _post(self.status_var.set, "Done ✓")
                _post(self.prog_var.set, 100)
            else:
                _post(self.status_var.set, "Failed")
                _post(messagebox.showerror, "Error",
                           "Archive creation failed - see Output console for details.")
        except (Exception, SystemExit) as exc:      # ce.py exits with sys.exit(msg) on fatal errors
            exc = _why(exc)
            _post(self.status_var.set, f"Error: {exc}")
            _post(messagebox.showerror, "Error", str(exc))

    def _update_progress(self, pct, spd, eta):
        self.prog_var.set(pct)
        self.status_var.set(f"{pct:.1f}%   {spd:.1f} MB/s   ETA {ce.format_time(eta)}")


# =============================================================================
# Tab: Extract Archive
# =============================================================================

class ExtractTab(ttk.Frame):
    def __init__(self, parent):
        super().__init__(parent)
        self._build()

    def _build(self):
        _section(self, "Archive")
        self.arc_var = tk.StringVar()
        _field_row(self, "Archive file:", self.arc_var, browse="file")

        _section(self, "Output")
        self.out_var = tk.StringVar()
        _field_row(self, "Extract to:", self.out_var, browse="dir")

        _section(self, "Options")
        self.pw_var = tk.StringVar()
        _field_row(self, "Password:", self.pw_var, width=18, show="*")

        self.sums_var = tk.StringVar()
        _field_row(self, "Sums file:", self.sums_var, browse="file")
        W.Label(self, text="  Only used with 'Verify first'. Blank = the .sha256 next to each archive file",
                 bg=C["bg"], fg=C["fg_dim"], font=F_SM).pack(anchor="w", padx=12)

        chk = W.Frame(self, bg=C["bg"]); chk.pack(fill="x", padx=12, pady=4)
        self.ver_var = tk.BooleanVar()
        self.del_var = tk.BooleanVar()
        self.log_var = tk.BooleanVar()
        _check(chk, "Verify SHA-256 first", self.ver_var)
        _check(chk, "Delete the archive after", self.del_var)
        _check(chk, "Delete its log", self.log_var)

        _sep(self)
        self.status_var = tk.StringVar(value="Ready")
        _status_label(self, self.status_var)

        ttk.Button(self, text="▶   Extract",
                   style="Accent.TButton",
                   command=self._start).pack(pady=10)

    def _start(self):
        arc = self.arc_var.get().strip()
        if not arc or not os.path.exists(ce.win_long_path(arc)):
            messagebox.showerror("Error", "Archive file not found."); return
        out = self.out_var.get().strip() or os.path.dirname(arc)
        args = argparse.Namespace(archive=arc, output=out,
                                   password=self.pw_var.get() or None,
                                   delete_volumes=self.del_var.get(),
                                   verify=self.ver_var.get(),
                                   sums=self.sums_var.get().strip() or None,
                                   delete_log=self.log_var.get())
        self.status_var.set("Extracting …")
        threading.Thread(target=self._run, args=(args,), daemon=True).start()

    def _run(self, args):
        try:
            code = ce.cmd_extract(args)
            if code == 0:
                _post(self.status_var.set, "Done ✓")
            else:
                _post(self.status_var.set, "Failed")
                _post(messagebox.showerror, "Error",
                           "Extraction failed - see Output console for details.")
        except (Exception, SystemExit) as exc:      # ce.py exits with sys.exit(msg) on fatal errors
            exc = _why(exc)
            _post(self.status_var.set, f"Error: {exc}")
            _post(messagebox.showerror, "Error", str(exc))


# =============================================================================
# Tab: Split Folder
# =============================================================================

class SplitTab(ttk.Frame):
    def __init__(self, parent):
        super().__init__(parent)
        self._build()

    def _build(self):
        _section(self, "Source Folder(s)")
        sf = W.Frame(self, bg=C["bg"]); sf.pack(fill="x", padx=12, pady=3)
        W.Label(sf, text="Folders:", bg=C["bg"], fg=C["fg_muted"],
                 font=F, width=18, anchor="w").pack(side="left")
        self.src_box = _text_box(sf, height=3, width=42)
        self.src_box.pack(side="left", padx=(4, 4))
        bf = W.Frame(sf, bg=C["bg"]); bf.pack(side="left")
        ttk.Button(bf, text="Add Folder…", command=self._add_folder).pack(fill="x", pady=1)
        ttk.Button(bf, text="Clear",
                   command=lambda: self.src_box.delete("1.0","end")).pack(fill="x", pady=1)

        _section(self, "Output")
        self.out_var = tk.StringVar()
        _field_row(self, "Output directory:", self.out_var, browse="dir")
        W.Label(self, text="  Leave blank to place parts next to each source folder",
                 bg=C["bg"], fg=C["fg_dim"], font=F_SM).pack(anchor="w", padx=12)

        _section(self, "Options")
        row1 = W.Frame(self, bg=C["bg"]); row1.pack(fill="x", padx=12, pady=3)
        W.Label(row1, text="Max part size:", bg=C["bg"], fg=C["fg_muted"],
                 font=F, width=16).pack(side="left")
        self.size_var = tk.StringVar(value="25G")
        W.Entry(row1, textvariable=self.size_var, width=8,
                 bg=C["surface2"], fg=C["fg"], insertbackground=C["fg"],
                 relief="flat", highlightthickness=1,
                 highlightbackground=C["border"], highlightcolor=C["accent"],
                 font=F).pack(side="left", padx=4, ipady=3)
        W.Label(row1, text="  Threads:", bg=C["bg"], fg=C["fg_muted"], font=F).pack(side="left")
        self.threads_var = tk.IntVar(value=2)
        ttk.Spinbox(row1, from_=1, to=16, textvariable=self.threads_var, width=4).pack(
            side="left", padx=4)

        chk = W.Frame(self, bg=C["bg"]); chk.pack(fill="x", padx=12, pady=4)
        self.dry_var = tk.BooleanVar()
        self.res_var = tk.BooleanVar()
        self.chk_var = tk.BooleanVar(value=True)
        _check(chk, "Dry run",          self.dry_var)
        _check(chk, "Resume",           self.res_var)
        _check(chk, "SHA-256 checksums", self.chk_var)

        _sep(self)
        self.prog_var   = tk.DoubleVar()
        self.status_var = tk.StringVar(value="Ready")
        ttk.Progressbar(self, variable=self.prog_var, maximum=100,
                        style="Accent.Horizontal.TProgressbar"
                        ).pack(fill="x", padx=12, pady=6)
        _status_label(self, self.status_var)
        ttk.Button(self, text="▶   Start Split",
                   style="Accent.TButton",
                   command=self._start).pack(pady=10)

    def _add_folder(self):
        p = filedialog.askdirectory()
        if p: self.src_box.insert("end", p + "\n")

    def _start(self):
        raw     = self.src_box.get("1.0","end").strip().splitlines()
        sources = [s.strip() for s in raw if s.strip() and os.path.isdir(s.strip())]
        if not sources:
            messagebox.showerror("Error", "No valid source folders."); return
        size_str  = self.size_var.get().strip()
        max_bytes = ce.human_to_bytes(size_str)
        if not max_bytes:
            messagebox.showerror("Error", f"Invalid size: {size_str}"); return

        # Read every remaining tk.Variable HERE (main thread); _run() below
        # only ever touches plain Python values plus _post().
        out_dir      = self.out_var.get().strip() or None
        threads      = self.threads_var.get()
        resume       = self.res_var.get()
        no_checksums = not self.chk_var.get()
        dry_run      = self.dry_var.get()

        self.prog_var.set(0)
        self.status_var.set("Running …")
        threading.Thread(
            target=self._run,
            args=(sources, size_str, out_dir, threads, resume, no_checksums, dry_run),
            daemon=True,
        ).start()

    def _run(self, sources, size_str, out_dir, threads, resume, no_checksums, dry_run):
        n = len(sources)
        try:
            for i, src in enumerate(sources, 1):
                if n > 1:
                    _post(self.status_var.set,
                               f"[{i}/{n}] {os.path.basename(src)} …")

                def cb(pct, spd, eta, _i=i, _n=n):
                    global_pct = ((_i - 1) * 100 + pct) / _n
                    _post(self._update, global_pct, spd, eta)

                args = argparse.Namespace(
                    source=[src], size=size_str, output=out_dir,
                    threads=threads, resume=resume,
                    no_checksums=no_checksums, dry_run=dry_run,
                    yes=True,  # the Start button is already the confirmation step
                )
                code = ce.cmd_split(args, progress_callback=cb)
                if code != 0:
                    _post(self.status_var.set, "Failed")
                    _post(messagebox.showerror, "Error",
                               f"Split failed for {src} - see Output console.")
                    return

            _post(self.prog_var.set, 100)
            _post(self.status_var.set, "Done ✓")
        except (Exception, SystemExit) as exc:      # ce.py exits with sys.exit(msg) on fatal errors
            exc = _why(exc)
            _post(self.status_var.set, f"Error: {exc}")
            _post(messagebox.showerror, "Error", str(exc))

    def _update(self, pct, spd, eta):
        self.prog_var.set(pct)
        self.status_var.set(f"{pct:.1f}%   {spd:.1f} MB/s   ETA {ce.format_time(eta)}")


# =============================================================================
# Tab: Verify Part
# =============================================================================

class VerifyTab(ttk.Frame):
    def __init__(self, parent):
        super().__init__(parent)
        self._build()

    def _box_row(self, label, height, add_text, add_cmd):
        row = W.Frame(self, bg=C["bg"]); row.pack(fill="x", padx=12, pady=3)
        W.Label(row, text=label, bg=C["bg"], fg=C["fg_muted"], font=F, width=18, anchor="w").pack(side="left")
        box = _text_box(row, height=height, width=42)
        box.pack(side="left", padx=(4, 4))
        bf = W.Frame(row, bg=C["bg"]); bf.pack(side="left")
        ttk.Button(bf, text=add_text, command=lambda: add_cmd(box)).pack(fill="x", pady=1)
        ttk.Button(bf, text="Clear", command=lambda: box.delete("1.0", "end")).pack(fill="x", pady=1)
        return box

    def _build(self):
        _section(self, "Part Folder(s)")
        self.folder_box = self._box_row("Part folders:", 3, "Add Folder…", self._add_folder)

        _section(self, "Archive(s)")
        self.archive_box = self._box_row("Archives:", 3, "Add Archive…", self._add_archive)
        W.Label(self, text="  Every volume of a split archive is checked against its .sha256 file",
                 bg=C["bg"], fg=C["fg_dim"], font=F_SM).pack(anchor="w", padx=12)

        _section(self, "SHA256SUMS file")
        self.sums_var = tk.StringVar()
        self.root_var = tk.StringVar()
        _field_row(self, "Sums file:", self.sums_var, browse="file")
        _field_row(self, "Files are in:", self.root_var, browse="dir")
        W.Label(self, text="  With archives above it replaces their .sha256 files; alone it checks every file it lists. "
                            "Blank folder = the sums file's own",
                 bg=C["bg"], fg=C["fg_dim"], font=F_SM).pack(anchor="w", padx=12)

        _section(self, "Options")
        chk = W.Frame(self, bg=C["bg"]); chk.pack(fill="x", padx=12, pady=4)
        self.test_var = tk.BooleanVar()
        _check(chk, "Integrity test of the archives (CRC of every member)", self.test_var)
        self.pw_var = tk.StringVar()
        _field_row(self, "Password:", self.pw_var, width=18, show="*")

        _sep(self)
        self.status_var = tk.StringVar(value="Ready")
        _status_label(self, self.status_var)
        ttk.Button(self, text="▶   Verify", style="Accent.TButton", command=self._start).pack(pady=10)

    def _add_folder(self, box):
        p = filedialog.askdirectory()
        if p: box.insert("end", p + "\n")

    def _add_archive(self, box):
        for p in filedialog.askopenfilenames():
            box.insert("end", p + "\n")

    def _start(self):
        def lines(box):
            return [s.strip() for s in box.get("1.0", "end").splitlines() if s.strip()]
        folders, archives = lines(self.folder_box), lines(self.archive_box)
        sums, root = self.sums_var.get().strip(), self.root_var.get().strip()
        if not (folders or archives or sums):
            messagebox.showerror("Error", "Give part folders, archives or a sums file."); return
        bad = [f for f in folders if not os.path.isdir(f)] + [a for a in archives if not ce.archive_files(a)]
        if sums and not os.path.isfile(sums):
            bad.append(sums)
        if bad:
            messagebox.showerror("Error", "Not found:\n" + "\n".join(bad[:8])); return
        # every tk.Variable is read here, on the main thread
        args = argparse.Namespace(folder=folders or None, archive=archives or None, sums=sums or None,
                                  root=root or None, test=self.test_var.get(),
                                  password=self.pw_var.get() or None)
        self.status_var.set("Verifying …")
        threading.Thread(target=self._run, args=(args,), daemon=True).start()

    def _run(self, args):
        try:
            code = ce.cmd_verify(args)
            msg = "All passed ✓" if code == 0 else "Some checks FAILED ✗"
            _post(self.status_var.set, msg)
            _post((messagebox.showinfo if code == 0 else messagebox.showwarning), "Verify", msg)
        except (Exception, SystemExit) as exc:      # ce.py exits with sys.exit(msg) on fatal errors
            exc = _why(exc)
            _post(self.status_var.set, f"Error: {exc}")
            _post(messagebox.showerror, "Error", str(exc))


# =============================================================================
# Main window
# =============================================================================

class CEApp(tk.Tk):
    def __init__(self):
        super().__init__()
        self.title("CE  ·  Archive & Split Tool")
        self.geometry("900x880")
        self.minsize(720, 560)
        _boot_theme(self)
        self._build()
        self._drain()

    def _drain(self):
        try:
            while True:
                fn, args = _UIQ.get_nowait()
                try:
                    fn(*args)
                except tk.TclError:
                    pass
        except queue.Empty:
            pass
        self.after(30, self._drain)

    def _build(self):
        header = W.Frame(self, bg=C["surface"], height=42)
        header.pack(fill="x")
        header.pack_propagate(False)
        W.Label(header, text="  CE  ·  Archive & Split Tool", bg=C["surface"], fg=C["fg"],
                 font=F_BOLD).pack(side="left", padx=12, pady=8)
        self.panel = TH.settings_panel(self)
        gear = TH.settings_button(header, self.panel) if self.panel else None
        if gear:
            gear.pack(side="right", padx=8, pady=6)
        W.Label(header, text="ce.py", bg=C["surface"], fg=C["fg_dim"], font=F_SM).pack(side="right", padx=8)
        W.Frame(self, bg=C["border"], height=1).pack(fill="x")

        status_bar = W.Frame(self, bg=C["surface"], height=22)
        status_bar.pack(fill="x", side="bottom")
        status_bar.pack_propagate(False)
        W.Label(status_bar, text="  Drag the bar between the tabs and the console to resize it",
                 bg=C["surface"], fg=C["fg_dim"], font=F_SM).pack(side="left")

        # tabs on top, console below: the sash between them is draggable
        pw = ttk.PanedWindow(self, orient="vertical")
        pw.pack(fill="both", expand=True)
        top = ttk.Frame(pw)
        nb = ttk.Notebook(top)
        nb.pack(fill="both", expand=True)
        self.tabs = {}

        def make(cls):
            def build(parent):
                self.tabs[cls.__name__] = cls(parent)
                return self.tabs[cls.__name__]
            return build
        for cls, title in ((CreateTab, "Create"), (ExtractTab, "Extract"), (SplitTab, "Split"), (VerifyTab, "Verify")):
            nb.add(TH.scrolled(nb, make(cls)), text=f"  {title}  ")
        self.console = TH.console(pw)
        pw.add(top, weight=3)
        pw.add(self.console.frame, weight=2)

        def place_sash():
            try:
                pw.sashpos(0, int(self.winfo_height() * 0.58))
            except tk.TclError:
                pass
        self.after(150, place_sash)

        # print() and errors go to the console (thread-safe)
        self._out, self._err = sys.stdout, sys.stderr
        sys.stdout = sys.stderr = self.console
        self.protocol("WM_DELETE_WINDOW", self._on_close)

    def _on_close(self):
        sys.stdout, sys.stderr = self._out, self._err
        self.destroy()


# =============================================================================
# Entry point
# =============================================================================

def main():
    app = CEApp()
    app.mainloop()


if __name__ == "__main__":
    main()
