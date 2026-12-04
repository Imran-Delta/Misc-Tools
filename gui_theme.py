"""
gui_theme.py - the shared look, settings panel and console of the Tools GUIs (ce_gui, cio, suite). Standard library only.

    import gui_theme
    th = gui_theme.Theme(root)                 # applies the saved look to root
    panel = th.settings_panel(root)            # slide-in panel from the right, all themes and view options
    th.settings_button(bar, panel)             # the gear button that opens it
    con = th.console(parent); con.write("..")  # themed, resizable-by-the-caller, thread-safe console

Settings live in ONE json file, gui.json, next to this module, shared by every GUI that imports it:
    theme         the theme you picked (the default)
    shuffle_on    suite picks a new random theme every time it starts
    shuffle       theme chosen by the last shuffle; "" = none. If it names a known theme it wins over `theme`
    density       "comfortable" | "compact" (font size and padding)
    console_font  console font size, 8..20
The file is optional: missing, unreadable or read-only folder -> built-in defaults, nothing breaks. Keys this module does not know are kept.
Palettes follow the project's dark-mode guide (bg < surface < surface2 < surface3, off-white text, one accent) and are the same six as the
rsys status page.
"""
import json
import os
import queue
import random
import re
import tempfile
import tkinter as tk
from types import SimpleNamespace
from tkinter import filedialog, ttk
from tkinter import font as tkfont

SETTINGS_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "gui.json")

# id, label, bg, surface, surface2, surface3, border, fg, muted, dim, accent, accent_dark, success, warning, error
_RAW = (
    ('tokyo',     'Tokyo Night',    '#1a1b26', '#24283b', '#2a2e42', '#32374d', '#3b4261', '#c0caf5', '#9aa5ce', '#565f89', '#7aa2f7', '#4a6fd8', '#9ece6a', '#e0af68', '#f7768e'),
    ('cinematic', 'Cinematic Dark', '#0e0e0e', '#181818', '#222222', '#2a2a2a', '#303030', '#e0e0e0', '#888888', '#5a5a5a', '#d4a853', '#b48a38', '#62b87a', '#e08a4a', '#d95f5f'),
    ('dracula',   'Dracula',        '#282a36', '#313344', '#3a3c4e', '#44475a', '#44475a', '#f8f8f2', '#9aa5d6', '#6272a4', '#bd93f9', '#9a6fe0', '#50fa7b', '#ffb86c', '#ff5555'),
    ('nord',      'Nord',           '#2e3440', '#3b4252', '#434c5e', '#4c566a', '#4c566a', '#eceff4', '#d8dee9', '#7b88a1', '#88c0d0', '#6ba3b5', '#a3be8c', '#ebcb8b', '#bf616a'),
    ('monokai',   'Monokai Pro',    '#2d2a2e', '#38353a', '#403d41', '#4a474b', '#4f4b51', '#fcfcfa', '#c1c0c0', '#6b6971', '#a9dc76', '#8ac05a', '#a9dc76', '#ffd866', '#ff6188'),
    ('carbon',    'Minimal Carbon', '#161616', '#1f1f1f', '#282828', '#303030', '#393939', '#f4f4f4', '#a8a8a8', '#6f6f6f', '#4589ff', '#0f62fe', '#42be65', '#f1c21b', '#fa4d56'),
)
_NAMES = ('bg', 'surface', 'surface2', 'surface3', 'border', 'fg', 'muted', 'dim', 'accent', 'accent_dark', 'success', 'warning', 'error')
PALETTES = {r[0]: {'label': r[1], **dict(zip(_NAMES, r[2:]))} for r in _RAW}

DEFAULTS = {"theme": "tokyo", "shuffle_on": False, "shuffle": "", "density": "comfortable", "console_font": 10}
DENSITIES = ("comfortable", "compact")


def _mix(a: str, b: str, t: float) -> str:
    """a moved toward b by t (0..1); colours as #rrggbb."""
    x, y = [int(a[i:i + 2], 16) for i in (1, 3, 5)], [int(b[i:i + 2], 16) for i in (1, 3, 5)]
    return '#' + ''.join(f'{round(p + (q - p) * t):02x}' for p, q in zip(x, y))


def colors(theme_id: str) -> dict:
    """Every colour token of one theme (the six palette tokens plus the ones derived from them)."""
    p = dict(PALETTES.get(theme_id) or PALETTES[DEFAULTS["theme"]])
    p.pop('label', None)
    p['accent_darker'] = _mix(p['accent_dark'], '#000000', 0.18)
    p['console_bg'] = _mix(p['bg'], '#000000', 0.25)
    p['console_fg'] = _mix(p['fg'], p['muted'], 0.5)
    p['highlight'] = _mix(p['bg'], p['accent'], 0.30)
    p['fg_muted'], p['fg_dim'] = p['muted'], p['dim']         # the dark-mode guide's names
    return p


# ─── settings file ───────────────────────────────────────────────────────
def load_settings(path: str = SETTINGS_FILE) -> dict:
    s = dict(DEFAULTS)
    try:
        with open(path, encoding="utf-8") as f:
            raw = json.load(f)
    except (OSError, ValueError):
        raw = {}
    if not isinstance(raw, dict):
        raw = {}
    s.update({k: v for k, v in raw.items() if k not in DEFAULTS})        # keep keys of other tools
    if raw.get("theme") in PALETTES:
        s["theme"] = raw["theme"]
    s["shuffle_on"] = raw.get("shuffle_on") is True
    s["shuffle"] = raw["shuffle"] if isinstance(raw.get("shuffle"), str) else ""
    if raw.get("density") in DENSITIES:
        s["density"] = raw["density"]
    cf = raw.get("console_font")
    if isinstance(cf, int) and not isinstance(cf, bool):
        s["console_font"] = max(8, min(20, cf))
    return s


def save_settings(s: dict, path: str = SETTINGS_FILE) -> bool:
    """Atomic write. False (and nothing changed) when the folder is not writable."""
    tmp = None
    try:
        fd, tmp = tempfile.mkstemp(dir=os.path.dirname(path) or ".", prefix=".gui_", suffix=".tmp")
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(s, f, indent=2)
            f.write("\n")
        os.replace(tmp, path)
        return True
    except OSError:
        if tmp:
            try:
                os.unlink(tmp)
            except OSError:
                pass
        return False


def update_settings(changes: dict, path: str = SETTINGS_FILE) -> dict:
    """Re-read the file, apply only `changes`, write it back: another running GUI's changes are not overwritten."""
    cur = load_settings(path)
    cur.update(changes)
    save_settings(cur, path)
    return cur


def effective_theme(s: dict) -> str:
    """The rule: `shuffle` if it names a known theme, else `theme`."""
    sh = s.get("shuffle")
    return sh if isinstance(sh, str) and sh in PALETTES else s.get("theme", DEFAULTS["theme"])


def shuffle_on_start(path: str = SETTINGS_FILE) -> dict:
    """Called once by suite at start: when shuffle_on, pick a random theme other than the current one and store it in `shuffle`."""
    s = load_settings(path)
    if s["shuffle_on"]:
        s = update_settings({"shuffle": random.choice([k for k in PALETTES if k != effective_theme(s)])}, path)
    return s


# ─── the theme ───────────────────────────────────────────────────────────
_TEXT_KINDS = {"normal": "fg", "muted": "muted", "dim": "dim", "accent": "accent", "success": "success", "warning": "warning", "error": "error"}
_BUTTONS = {  # kind: (bg, fg, hover bg, press bg)
    "normal": ("surface2", "fg", "border", "surface"),
    "accent": ("accent", "bg", "accent_dark", "accent_darker"),
    "danger": ("surface2", "error", "border", "surface"),
}


class Tok(str):
    """A colour string that remembers which token it came from, so older code can keep writing bg=C["bg"] and
    still be repainted on a theme change (see Theme.W)."""
    token = ""

    def __new__(cls, value, token=""):
        o = super().__new__(cls, value)
        o.token = token
        return o


class Theme:
    def __init__(self, root: tk.Misc, path: str = SETTINGS_FILE, settings: dict = None):
        self.root, self.path = root, path
        self.s = settings if settings is not None else load_settings(path)
        self.id = ""
        self._reg: dict = {}          # widget -> {option: colour token}
        self._cbs: list = []
        self._selected: set = set()   # buttons shown as "selected"
        self._base: dict = {}         # button -> (bg token, fg token) when not selected
        fams = set(tkfont.families(root))
        pick = lambda *c: next((f for f in c if f in fams), c[-1])
        face = pick("Segoe UI", "Ubuntu", "Noto Sans", "DejaVu Sans", "TkDefaultFont")
        mono = pick("Cascadia Mono", "Consolas", "Ubuntu Mono", "DejaVu Sans Mono", "Liberation Mono", "TkFixedFont")
        self.font = tkfont.Font(root=root, family=face, size=10)
        self.font_bold = tkfont.Font(root=root, family=face, size=10, weight="bold")
        self.font_sm = tkfont.Font(root=root, family=face, size=9)
        self.font_mono = tkfont.Font(root=root, family=mono, size=10)
        ttk.Style(root).theme_use("clam")                  # first: theme_use after configure would reset the styles
        self.C: dict = {}                                  # updated in place on every theme change: `C = th.C` stays live
        self._set_colors()                                 # reg() paints at once, so the colours must exist before it
        self.W = SimpleNamespace(**{n: self.wrap(getattr(tk, n)) for n in
                                    ("Label", "Frame", "Entry", "Text", "Button", "Checkbutton", "Canvas", "Listbox")})
        self.reg(root, bg="bg")
        self.apply()

    # -- state
    def apply(self):
        """Recolour everything from self.s (ttk through styles, raw tk widgets through the registry)."""
        self._set_colors()
        base = 10 if self.s["density"] == "comfortable" else 9
        for f, d in ((self.font, 0), (self.font_bold, 0), (self.font_sm, -1)):
            f.configure(size=base + d)
        self.font_mono.configure(size=self.s["console_font"])
        self._style()
        for w, tokens in list(self._reg.items()):
            self._paint(w, tokens)
        for cb in list(self._cbs):
            cb(self)

    def _set_colors(self):
        self.id = effective_theme(self.s)
        self.C.clear()
        self.C.update({k: Tok(v, k) for k, v in colors(self.id).items()})

    def wrap(self, cls):
        """tk widget class whose colour options given as Tok values (bg=C["bg"]) are registered for repainting."""
        def make(parent=None, *a, **kw):
            w = cls(parent, *a, **kw)
            toks = {o: v.token for o, v in kw.items() if isinstance(v, Tok)}
            if toks:
                self._reg.setdefault(w, {}).update(toks)
            return w
        return make

    def scrolled(self, parent, factory):
        """A vertically scrollable page: factory(canvas) builds the content; returns the widget to add to the notebook."""
        return ScrollFrame(self, parent, factory).frame

    def set(self, **changes):
        """Change settings: saved to the shared file (best effort), applied at once."""
        self.s.update(changes)
        update_settings(changes, self.path)
        self.apply()

    def on_change(self, fn):
        self._cbs.append(fn)

    # -- registry of raw tk widgets
    def reg(self, w, **tokens):
        """Remember `option=colour token` pairs for a raw tk widget; they are repainted on every theme change."""
        self._reg.setdefault(w, {}).update(tokens)
        self._paint(w, tokens)
        return w

    def _paint(self, w, tokens):
        try:
            if not w.winfo_exists():
                self._reg.pop(w, None)
                return
        except tk.TclError:
            self._reg.pop(w, None)
            return
        for opt, tok in tokens.items():
            try:
                w.configure(**{opt: self.C[tok]})
            except tk.TclError:
                pass

    # -- ttk styles (the dark-mode guide's setup)
    def _style(self):
        C, s = self.C, ttk.Style(self.root)
        pad = (10, 5) if self.s["density"] == "comfortable" else (6, 3)
        s.configure(".", background=C["bg"], foreground=C["fg"], fieldbackground=C["surface2"], selectbackground=C["accent"],
                    selectforeground=C["bg"], insertcolor=C["fg"], bordercolor=C["border"], troughcolor=C["surface"],
                    relief="flat", font=self.font)
        s.configure("TFrame", background=C["bg"])
        s.configure("TLabel", background=C["bg"], foreground=C["fg"])
        s.configure("Muted.TLabel", foreground=C["muted"], font=self.font_sm)
        s.configure("Head.TLabel", foreground=C["muted"], font=self.font_bold)
        for w in ("TCheckbutton", "TRadiobutton"):
            s.configure(w, background=C["bg"], foreground=C["fg"], indicatorcolor=C["surface2"])
            s.map(w, background=[("active", C["bg"])], foreground=[("disabled", C["dim"])],
                  indicatorcolor=[("selected", C["accent"]), ("!selected", C["surface2"])])
        for w in ("TEntry", "TSpinbox"):
            s.configure(w, fieldbackground=C["surface2"], foreground=C["fg"], padding=5, bordercolor=C["border"],
                        lightcolor=C["border"], darkcolor=C["border"], insertcolor=C["fg"])
            s.map(w, bordercolor=[("focus", C["accent"])], lightcolor=[("focus", C["accent"])], darkcolor=[("focus", C["accent"])],
                  fieldbackground=[("focus", C["surface3"]), ("disabled", C["surface"])], foreground=[("disabled", C["dim"])])
        s.configure("TCombobox", fieldbackground=C["surface2"], background=C["surface2"], foreground=C["fg"], arrowcolor=C["muted"],
                    bordercolor=C["border"], lightcolor=C["border"], darkcolor=C["border"], padding=4)
        s.map("TCombobox", fieldbackground=[("readonly", C["surface2"]), ("focus", C["surface3"])],
              foreground=[("readonly", C["fg"]), ("disabled", C["dim"])], selectbackground=[("readonly", C["surface2"])],
              selectforeground=[("readonly", C["fg"])], bordercolor=[("focus", C["accent"])], background=[("active", C["surface3"])])
        self.root.option_add("*TCombobox*Listbox.background", C["surface2"])
        self.root.option_add("*TCombobox*Listbox.foreground", C["fg"])
        self.root.option_add("*TCombobox*Listbox.selectBackground", C["accent"])
        self.root.option_add("*TCombobox*Listbox.selectForeground", C["bg"])
        s.configure("TButton", background=C["surface2"], foreground=C["fg"], padding=pad, bordercolor=C["border"],
                    lightcolor=C["surface2"], darkcolor=C["surface2"], focuscolor=C["accent"])
        s.map("TButton", background=[("pressed", C["surface"]), ("active", C["border"])], foreground=[("disabled", C["dim"])])
        s.configure("Accent.TButton", background=C["accent"], foreground=C["bg"], lightcolor=C["accent"], darkcolor=C["accent"],
                    bordercolor=C["accent"], font=self.font_bold)
        s.map("Accent.TButton", background=[("pressed", C["accent_darker"]), ("active", C["accent_dark"])], foreground=[("disabled", C["dim"])])
        s.configure("TNotebook", background=C["bg"], borderwidth=0, tabmargins=(0, 0, 0, 0), bordercolor=C["border"],
                    lightcolor=C["border"], darkcolor=C["border"])
        s.configure("TNotebook.Tab", background=C["surface"], foreground=C["muted"], padding=(14, pad[1] + 2), borderwidth=0,
                    bordercolor=C["border"], lightcolor=C["border"], darkcolor=C["border"])
        s.map("TNotebook.Tab", background=[("selected", C["bg"])], foreground=[("selected", C["accent"])])
        s.configure("TPanedwindow", background=C["bg"])
        s.configure("Sash", background=C["border"], sashthickness=6, gripcount=0)
        s.configure("TSeparator", background=C["border"])
        s.configure("TLabelframe", background=C["bg"], bordercolor=C["border"])
        s.configure("TLabelframe.Label", background=C["bg"], foreground=C["muted"], font=self.font_bold)
        s.configure("Horizontal.TProgressbar", troughcolor=C["surface2"], background=C["accent"], bordercolor=C["border"],
                    lightcolor=C["accent"], darkcolor=C["accent"], thickness=8)
        s.configure("Horizontal.TScale", background=C["accent"], troughcolor=C["surface2"], bordercolor=C["border"],
                    lightcolor=C["accent"], darkcolor=C["accent"], sliderrelief="flat")
        for o in ("Vertical", "Horizontal"):
            s.configure(f"{o}.TScrollbar", background=C["surface2"], troughcolor=C["surface"], bordercolor=C["surface"],
                        arrowcolor=C["muted"], lightcolor=C["surface2"], darkcolor=C["surface2"], gripcount=0)
            s.map(f"{o}.TScrollbar", background=[("active", C["surface3"]), ("pressed", C["border"])])
        s.configure("Treeview", background=C["surface2"], fieldbackground=C["surface2"], foreground=C["fg"], bordercolor=C["border"],
                    rowheight=int(self.font.metrics("linespace") * 1.5))
        s.map("Treeview", background=[("selected", C["accent"])], foreground=[("selected", C["bg"])])
        s.configure("Treeview.Heading", background=C["surface"], foreground=C["muted"], font=self.font_bold, relief="flat")
        s.map("Treeview.Heading", background=[("active", C["surface3"])])

    # -- widget factories (raw tk widgets, registered so a theme change repaints them)
    def frame(self, parent, bg="bg", edge=None, **kw):
        w = tk.Frame(parent, **kw)
        if edge:
            w.configure(highlightthickness=1)
            return self.reg(w, bg=bg, highlightbackground=edge, highlightcolor=edge)
        return self.reg(w, bg=bg)

    def label(self, parent, text="", kind="normal", bg="bg", font=None, **kw):
        kw.setdefault("anchor", "w")
        return self.reg(tk.Label(parent, text=text, font=font or self.font, **kw), bg=bg, fg=_TEXT_KINDS[kind])

    def section(self, parent, text, bg="bg"):
        """Section header with the left accent bar."""
        row = self.frame(parent, bg=bg)
        self.frame(row, bg="accent", width=3).pack(side="left", fill="y")
        self.label(row, "  " + text.upper(), "dim", bg=bg, font=self.font_bold).pack(side="left", pady=2)
        return row

    def button(self, parent, text, command=None, kind="normal", **kw):
        bg, fg, hover, press = _BUTTONS[kind]
        kw.setdefault("padx", 12)
        kw.setdefault("pady", 5)
        b = tk.Button(parent, text=text, command=command, relief="flat", bd=0, highlightthickness=0, cursor="hand2",
                      font=self.font_bold if kind == "accent" else self.font, **kw)
        self._base[b] = (bg, fg)
        self.reg(b, bg=bg, fg=fg, activebackground=press, activeforeground=fg, disabledforeground="dim")

        def paint(tok):
            if str(b["state"]) == "normal" and b not in self._selected:
                b.configure(bg=self.C[tok])
        b.bind("<Enter>", lambda e: paint(hover))
        b.bind("<Leave>", lambda e: paint(bg))
        b.bind("<ButtonPress-1>", lambda e: paint(press))
        b.bind("<ButtonRelease-1>", lambda e: paint(hover))
        return b

    def set_selected(self, b, on: bool):
        """Segmented-control look: accent text on the base colour."""
        (self._selected.add if on else self._selected.discard)(b)
        bg, fg = ("bg", "accent") if on else self._base[b]
        self.reg(b, bg=bg, fg=fg, activeforeground=fg)

    def set_enabled(self, b, on: bool):
        b.configure(state="normal" if on else "disabled", cursor="hand2" if on else "")

    def entry(self, parent, textvariable=None, width=30, **kw):
        e = tk.Entry(parent, textvariable=textvariable, width=width, relief="flat", bd=0, highlightthickness=1, font=self.font, **kw)
        return self.reg(e, bg="surface2", fg="fg", insertbackground="fg", selectbackground="highlight", selectforeground="fg",
                        highlightbackground="border", highlightcolor="accent", disabledbackground="surface",
                        disabledforeground="dim", readonlybackground="surface")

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

    def console(self, parent, **kw):
        return Console(self, parent, **kw)

    def settings_panel(self, host):
        return SettingsPanel(self, host)

    def settings_button(self, parent, panel, **kw):
        return self.button(parent, "⚙ View", panel.toggle, **kw)


class ScrollFrame:
    """Vertical scroll container. The wheel scrolls it while the pointer is over it (not over a text box)."""

    def __init__(self, th: Theme, parent, factory, height: int = 430):
        self.frame = th.frame(parent)
        cv = tk.Canvas(self.frame, highlightthickness=0, bd=0, height=height)
        th.reg(cv, bg="bg")
        vsb = ttk.Scrollbar(self.frame, orient="vertical", command=cv.yview)
        cv.configure(yscrollcommand=vsb.set)
        vsb.pack(side="right", fill="y")
        cv.pack(side="left", fill="both", expand=True)
        self.inner = factory(cv)
        win = cv.create_window(0, 0, window=self.inner, anchor="nw")
        cv.bind("<Configure>", lambda e: cv.itemconfigure(win, width=e.width))
        self.inner.bind("<Configure>", lambda e: cv.configure(scrollregion=cv.bbox("all")))

        def wheel(e):
            try:
                w = cv.winfo_containing(*cv.winfo_pointerxy())
            except (tk.TclError, KeyError):
                return
            if w is None or isinstance(w, tk.Text) or not str(w).startswith(str(self.frame)):
                return
            box = cv.bbox("all")
            if box and box[3] > cv.winfo_height():
                cv.yview_scroll(-1 if (getattr(e, "delta", 0) > 0 or e.num == 4) else 1, "units")
        for ev in ("<MouseWheel>", "<Button-4>", "<Button-5>"):
            cv.bind_all(ev, wheel, add="+")


# ─── console ─────────────────────────────────────────────────────────────
_ERR = re.compile(r"(?i)\b(error|failed|failure|fatal|traceback|exception|mismatch|corrupt)\b|✗|✘")
_WARN = re.compile(r"(?i)\[!\]|\b(warning|warn|skipped|missing)\b")
_OK = re.compile(r"(?i)✓|✔|\b(done|passed|complete|completed|verified|ok)\b")


class Console:
    """A read-only log pane. write() may be called from any thread, so it can stand in for sys.stdout (write/flush/isatty).
    Lines are coloured by content with the semantic colours (error, warning, success); a bare \\r rewrites the last line (progress)."""
    encoding = "utf-8"

    def __init__(self, th: Theme, parent, max_lines: int = 20000):
        self.th, self.max_lines, self.q = th, max_lines, queue.Queue()
        self.frame = th.frame(parent)
        bar = th.frame(self.frame, bg="surface")
        bar.pack(fill="x")
        th.label(bar, "  CONSOLE", "dim", bg="surface", font=th.font_bold).pack(side="left", pady=4)
        self.auto, self.wrap = tk.BooleanVar(value=True), tk.BooleanVar(value=True)
        for text, cmd in (("Save", self.save), ("Copy", self.copy), ("Clear", self.clear)):
            th.button(bar, text, cmd, padx=8, pady=1).pack(side="right", padx=(0, 4), pady=3)
        th.check(bar, "Wrap", self.wrap, self._wrap, bg="surface").pack(side="right", padx=6)
        th.check(bar, "Autoscroll", self.auto, bg="surface").pack(side="right", padx=6)
        body = th.frame(self.frame)
        body.pack(fill="both", expand=True)
        body.rowconfigure(0, weight=1)
        body.columnconfigure(0, weight=1)
        self.text = th.text(body, height=6, width=40, console=True, state="disabled")
        self.vsb = ttk.Scrollbar(body, orient="vertical", command=self.text.yview)
        self.hsb = ttk.Scrollbar(body, orient="horizontal", command=self.text.xview)
        self.text.configure(yscrollcommand=self.vsb.set, xscrollcommand=self.hsb.set)
        self.text.grid(row=0, column=0, sticky="nsew")
        self.vsb.grid(row=0, column=1, sticky="ns")
        th.on_change(self._tags)
        self._tags(th)
        self._pump()

    def _tags(self, th):
        for tag, tok in (("err", "error"), ("warn", "warning"), ("ok", "success")):
            self.text.tag_configure(tag, foreground=th.C[tok])

    def _wrap(self):
        on = self.wrap.get()
        self.text.configure(wrap="word" if on else "none")
        if on:
            self.hsb.grid_remove()
        else:
            self.hsb.grid(row=1, column=0, sticky="ew")

    # file-like
    def write(self, s):
        if s:
            self.q.put(str(s))
        return len(s) if s else 0

    def flush(self):
        pass

    def isatty(self):
        return False

    def writable(self):
        return True

    def _pump(self):
        try:
            if not self.text.winfo_exists():
                return
            chunks, size = [], 0
            while size < 200000:
                try:
                    c = self.q.get_nowait()
                except queue.Empty:
                    break
                chunks.append(c)
                size += len(c)
            if chunks:
                self._insert("".join(chunks))
            self.text.after(40, self._pump)
        except tk.TclError:
            pass

    def _insert(self, data: str):
        t = self.text
        t.configure(state="normal")
        for i, part in enumerate(data.replace("\r\n", "\n").split("\r")):
            if i:
                t.delete("end-1c linestart", "end-1c")           # a bare \r: rewrite the current line
            for j, piece in enumerate(part.split("\n")):
                if j:
                    t.insert("end", "\n")
                if piece:
                    tag = "err" if _ERR.search(piece) else "warn" if _WARN.search(piece) else "ok" if _OK.search(piece) else ()
                    t.insert("end", piece, tag)
        extra = int(t.index("end-1c").split(".")[0]) - self.max_lines
        if extra > 0:
            t.delete("1.0", f"{extra + 1}.0")
        t.configure(state="disabled")
        if self.auto.get():
            t.see("end")

    def clear(self):
        self.text.configure(state="normal")
        self.text.delete("1.0", "end")
        self.text.configure(state="disabled")

    def get(self) -> str:
        return self.text.get("1.0", "end-1c")

    def copy(self):
        try:
            s = self.text.get("sel.first", "sel.last")
        except tk.TclError:
            s = self.get()
        self.frame.clipboard_clear()
        self.frame.clipboard_append(s)

    def save(self):
        p = filedialog.asksaveasfilename(defaultextension=".log", filetypes=[("Log", "*.log"), ("Text", "*.txt"), ("All", "*.*")])
        if p:
            with open(p, "w", encoding="utf-8", newline="\n") as f:
                f.write(self.get())


# ─── settings panel ──────────────────────────────────────────────────────
class SettingsPanel:
    """Slides in from the right edge of `host` (place()d over it). Escape or the close button hides it."""
    WIDTH = 340

    def __init__(self, th: Theme, host):
        self.th, self.host, self.cards, self.dens = th, host, {}, {}
        self.shuf = tk.BooleanVar(value=th.s["shuffle_on"])
        p = self.panel = th.frame(host, bg="surface", edge="border")
        hd = th.frame(p, bg="surface")
        hd.pack(fill="x", padx=16, pady=(12, 4))
        th.label(hd, "View settings", bg="surface", font=th.font_bold).pack(side="left")
        th.button(hd, "✕", lambda: self.toggle(False), padx=8, pady=2).pack(side="right")
        body = th.frame(p, bg="surface")
        body.pack(fill="both", expand=True, padx=16)

        th.label(body, "THEME", "muted", bg="surface", font=th.font_sm).pack(fill="x", pady=(14, 6))
        grid = th.frame(body, bg="surface")
        grid.pack(fill="x")
        grid.columnconfigure((0, 1), weight=1, uniform="t")
        for i, (pid, pal) in enumerate(PALETTES.items()):
            card = th.frame(grid, bg="surface2", edge="border", cursor="hand2")
            card.grid(row=i // 2, column=i % 2, sticky="ew", padx=3, pady=3)
            name = th.label(card, pal["label"], bg="surface2", cursor="hand2")
            name.pack(fill="x", padx=8, pady=(6, 2))
            sw = tk.Frame(card, bg=pal["surface2"], cursor="hand2")
            sw.pack(anchor="w", padx=8, pady=(0, 7))
            for tok in ("bg", "surface", "accent", "success"):
                tk.Frame(sw, bg=pal[tok], width=14, height=14, cursor="hand2",
                         highlightthickness=1, highlightbackground=pal["border"]).pack(side="left", padx=(0, 4))
            self.cards[pid] = (card, name)
            for w in (card, name, sw, *sw.winfo_children()):
                w.bind("<Button-1>", lambda e, k=pid: self._pick(k))

        th.check(body, "Shuffle theme on every suite start", self.shuf, self._shuffle, bg="surface").pack(fill="x", pady=(10, 0))
        th.label(body, "The shuffled theme is shared by all the GUIs. Picking a theme yourself ends it.", "dim", bg="surface",
                 font=th.font_sm, wraplength=self.WIDTH - 40, justify="left").pack(fill="x", pady=(2, 0))

        th.label(body, "DENSITY", "muted", bg="surface", font=th.font_sm).pack(fill="x", pady=(18, 6))
        seg = th.frame(body, bg="surface", edge="border")
        seg.pack(fill="x")
        for d in DENSITIES:
            b = th.button(seg, d.capitalize(), lambda k=d: th.set(density=k))
            b.pack(side="left", fill="x", expand=True)
            self.dens[d] = b

        th.label(body, "CONSOLE FONT", "muted", bg="surface", font=th.font_sm).pack(fill="x", pady=(18, 6))
        row = th.frame(body, bg="surface")
        row.pack(fill="x")
        self.val = th.label(row, "", "accent", bg="surface", font=th.font_bold, width=6, anchor="e")
        self.val.pack(side="right")
        self.scale = ttk.Scale(row, from_=8, to=20, command=self._font)
        self.scale.pack(side="left", fill="x", expand=True, padx=(0, 10))
        self.scale.bind("<ButtonRelease-1>", lambda e: th.set(console_font=th.s["console_font"]))

        th.button(body, "Reset to defaults", self._reset).pack(anchor="w", pady=(22, 4))
        th.label(body, "Saved in gui.json, shared by the Tools GUIs.", "dim", bg="surface", font=th.font_sm).pack(fill="x")
        th.on_change(lambda _t: self._refresh())
        self._refresh()

    def _pick(self, pid):
        self.th.set(theme=pid, shuffle="")

    def _shuffle(self):
        on = self.shuf.get()
        self.th.set(shuffle_on=on, **({} if on else {"shuffle": ""}))

    def _font(self, v):
        n = round(float(v))
        self.th.s["console_font"] = n
        self.th.font_mono.configure(size=n)
        self.val.configure(text=f"{n} pt")

    def _reset(self):
        self.th.set(**DEFAULTS)

    def _refresh(self):
        th = self.th
        for pid, (card, name) in self.cards.items():
            on = pid == th.id
            th.reg(card, highlightbackground="accent" if on else "border")
            th.reg(name, fg="accent" if on else "fg")
        for d, b in self.dens.items():
            th.set_selected(b, d == th.s["density"])
        self.shuf.set(th.s["shuffle_on"])
        self.scale.set(th.s["console_font"])
        self.val.configure(text=f"{th.s['console_font']} pt")

    def toggle(self, show=None):
        shown = bool(self.panel.winfo_ismapped())
        show = (not shown) if show is None else show
        if show:
            self.panel.place(relx=1.0, rely=0.0, anchor="ne", relheight=1.0, width=self.WIDTH)
            self.panel.lift()
            self.host.bind("<Escape>", lambda e: self.toggle(False), add="+")
        else:
            self.panel.place_forget()
