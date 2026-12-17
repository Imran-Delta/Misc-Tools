#!/usr/bin/env python3
"""
pinger.pyw — System Delta Ping Monitor
════════════════════════════════════════
Every URL gets TWO probes per round, run in parallel:

    PING  — aiohttp HEAD → GET fallback.  Health probe.
    GET   — curl full GET (-o /dev/null).  Real fetch, real byte count.

Loops forever until Ctrl+C (CLI) or window close (GUI).

Config
──────
GRID_COLUMNS     How many URL cells per line (CLI) / per row (GUI).
                 1 = full detail per URL, 2+ = compact multi-column.
DEFAULT_BATCH    0 = all URLs at once in one batch.  N = strict batches of N.
DEFAULT_TIMEOUT  Per-request timeout (seconds) applied to both probes.
DEFAULT_INTERVAL Gap between rounds (seconds).

CLI
───
    pinger.pyw --cli                         all at once, full detail, loops
    pinger.pyw --cli -c 5                   batches of 5, full detail, loops
    pinger.pyw --cli --errc                  show raw codes (200/403) instead of OK/4XX
    pinger.pyw --raw                         NDJSON output, no colour, no redraw, loops
    pinger.pyw --raw | jq .                  machine-consumable stream

CLI never emits new lines per result — it repaints a fixed block in place
using ANSI cursor movement.  --raw emits one JSON line per result.
"""

import argparse
import asyncio
import json
import os
import queue
import re
import shutil
import sys
import threading
import time
from dataclasses import dataclass, field
from typing import Optional, List, Dict

try:
    import aiohttp
except ImportError:
    _msg = "aiohttp is required.  pip install aiohttp"
    try:
        import tkinter as _tk, tkinter.messagebox as _mb
        _r = _tk.Tk(); _r.withdraw(); _mb.showerror("Missing dependency", _msg); _r.destroy()
    except Exception:
        print(_msg, file=sys.stderr)
    sys.exit(1)

try:
    import tkinter as tk
    _TK_AVAILABLE = True
except ImportError:
    tk = None
    _TK_AVAILABLE = False

# ─── In-file config ───────────────────────────────────────────────────────
GRID_COLUMNS = 3                # set to 2/3/4 for multi-column layout
DEFAULT_BATCH    = 15           # 0 = all URLs in one batch
DEFAULT_TIMEOUT  = 5.0
DEFAULT_INTERVAL = 10.0

URLS: List[str] = [
    # --- Hyperscalers: AWS (~26% share) ---
    "https://aws.amazon.com",
    "https://www.amazon.com",
    "https://www.twitch.tv",

    # --- Hyperscalers: Microsoft Azure (~19% share) ---
    "https://azure.microsoft.com",
    "https://www.microsoft.com",
    "https://www.linkedin.com",
    "https://github.com",

    # --- Hyperscalers: Google Cloud (~16% share) ---
    "https://cloud.google.com",
    "https://www.google.com",

    # --- Other major & regional cloud providers ---
    "https://www.oracle.com/cloud/",
    "https://www.tiktok.com",
    "https://www.alibabacloud.com",
    "https://www.alibaba.com",
    "https://www.ibm.com/cloud",
    "https://www.salesforce.com",
    "https://cloud.tencent.com",
    "https://www.huaweicloud.com",
    "https://cloud.baidu.com",
    "https://www.ctyun.cn",
    "https://www.ovhcloud.com",
    "https://www.scaleway.com",
    "https://www.hetzner.com",
    "https://www.ionos.com",
    "https://www.ncloud.com",
    "https://www.ktcloud.com",
    "https://www.samsungsds.com",
    "https://www.ntt.com",
    "https://www.fujitsu.com",
    "https://www.sakura.ad.jp",

    # --- AI-native neoclouds ---
    "https://www.coreweave.com",
    "https://nebius.com",
    "https://crusoe.ai",
    "https://lambdalabs.com",
    "https://www.nscale.com",
    "https://www.fluidstack.io",
    "https://iren.com",
    "https://www.together.ai",
    "https://www.vultr.com",
    "https://www.anthropic.com",
    "https://www.openai.com",
    "https://x.ai",
    "https://www.databricks.com",
    "https://www.snowflake.com",
    "https://huggingface.co",

    # --- CDN, edge & independent IaaS ---
    "https://www.cloudflare.com",
    "https://www.akamai.com",
    "https://www.fastly.com",
    "https://www.bunny.net",
    "https://www.gcore.com",
    "https://www.keycdn.com",
    "https://www.digitalocean.com",
    "https://www.linode.com",
    "https://www.liquidweb.com",
    "https://vercel.com",
    "https://www.netlify.com",
    "https://www.equinix.com",
    "https://www.digitalrealty.com",
    "https://www.cyrusone.com",
    "https://www.rackspace.com",

    # --- Major customers: consumer & media ---
    "https://www.youtube.com",
    "https://www.netflix.com",
    "https://www.reddit.com",
    "https://discord.com",
    "https://www.spotify.com",
    "https://www.zoom.us",
    "https://slack.com",
    "https://www.shopify.com",
    "https://en.wikipedia.org",
    "https://www.bbc.com",
    "https://www.nytimes.com",

    # --- Major customers: developer & tech ecosystem ---
    "https://www.python.org",
    "https://stackoverflow.com",
    "https://www.docker.com",
    "https://kubernetes.io",
    "https://www.npmjs.com",
    "https://www.postgresql.org",
    "https://www.mongodb.com",
    "https://redis.io",
    "https://www.elastic.co",
    "https://www.jetbrains.com",
]

_UA         = "SystemDelta-PingMonitor/1.0"
_CURL_PATH  = shutil.which("curl")
_NULL_DEV   = "NUL" if os.name == "nt" else "/dev/null"
_ANSI_RE    = re.compile(r'\x1b\[[0-9;]*m')


def _strip_ansi(s: str) -> str:
    return _ANSI_RE.sub("", s)

# Windows + Python 3.13/3.14 emit noisy deallocator warnings ("unclosed
# transport" / "I/O operation on closed pipe" / "handle is invalid") when
# Proactor transports are GC'd after the loop closes.  Cosmetic only —
# filter them so they don't pollute the terminal.
if os.name == "nt" and hasattr(sys, "unraisablehook"):
    def _quiet_unraisable(unraisable):
        exc = unraisable.exc_value
        if isinstance(exc, (ValueError, OSError)):
            msg = str(exc).lower()
            if ("closed pipe" in msg
                    or "handle is invalid" in msg
                    or "unclosed transport" in msg):
                return
        sys.__unraisablehook__(unraisable)
    sys.unraisablehook = _quiet_unraisable

# ─── CLI palette — mirrors DesignTheoryFormatter in main.py ───────────────
class CLR:
    PURPLE    = "\x1b[38;2;170;0;255m"
    BOLD_PURP = "\x1b[1;38;2;170;0;255m"
    WHITE     = "\x1b[38;2;255;255;255m"
    GREY      = "\x1b[38;2;150;150;150m"
    GREEN     = "\x1b[1;38;2;80;220;120m"
    ORANGE    = "\x1b[1;38;2;255;165;0m"
    RED       = "\x1b[1;38;2;255;0;0m"
    RESET     = "\x1b[0m"
    HIDE      = "\x1b[?25l"
    SHOW      = "\x1b[?25h"

_CLR_FROM_PALETTE = {
    "success":  CLR.GREEN,
    "warning":  CLR.ORANGE,
    "error":    CLR.RED,
    "accent":   CLR.PURPLE,
    "fg_muted": CLR.GREY,
    "fg":       CLR.WHITE,
}

# GUI Design

# ─── Custom Canvas scrollbar (full colour control) ────────────────────────
if _TK_AVAILABLE:
    class CustomScrollbar(tk.Canvas):
        """
        Canvas-drawn vertical scrollbar with full colour control.
        Same interface as ttk.Scrollbar: ``set(first, last)`` for the
        owner to call, ``command=`` for the owner's yview.
        """

        def __init__(self, parent, palette, width=10, command=None, **kw):
            super().__init__(parent, width=width, bg=palette["bg"], bd=0,
                             highlightthickness=0, takefocus=0, **kw)
            self._C = palette
            self._command = command
            self._first = 0.0
            self._last  = 1.0
            self._drag_offset = None
            self._hover = False

            self._track = self.create_rectangle(0, 0, 0, 0, outline="", fill="")
            self._thumb = self.create_rectangle(0, 0, 0, 0, outline="", fill="")

            self.bind("<Configure>",       self._redraw)
            self.bind("<Button-1>",        self._on_press)
            self.bind("<B1-Motion>",       self._on_drag)
            self.bind("<ButtonRelease-1>", self._on_release)
            self.bind("<Enter>",           lambda e: self._set_hover(True))
            self.bind("<Leave>",           lambda e: self._set_hover(False))

        # ── Public API ────────────────────────────────────────────────
        def set(self, first, last):
            """Called by tk.Canvas via yscrollcommand whenever scroll changes."""
            self._first = float(first)
            self._last  = float(last)
            self._redraw()

        # ── Internals ─────────────────────────────────────────────────
        def _set_hover(self, on):
            self._hover = on
            self._redraw()

        def _geom(self):
            """Return (w, h, thumb_y, thumb_h) or None if fully visible."""
            h = max(1, self.winfo_height())
            w = max(1, self.winfo_width())
            span = self._last - self._first
            if span >= 1.0 or span <= 0.0:
                return None
            th = max(24, span * h)                # min thumb height
            ty = min(self._first * h, h - th)
            return w, h, ty, th

        def _redraw(self, *_):
            w = max(1, self.winfo_width())
            h = max(1, self.winfo_height())

            # Track — invisible against bg, but here in case you want a rail
            self.coords(self._track, 1, 0, w - 1, h)
            self.itemconfig(self._track, fill=self._C["bg"])

            g = self._geom()
            if not g:
                self.coords(self._thumb, 0, 0, 0, 0)
                return

            _, _, ty, th = g
            pad = 2
            self.coords(self._thumb, pad, ty + pad, w - pad, ty + th - pad)
            self.itemconfig(
                self._thumb,
                fill=self._C["surface3"] if self._hover else self._C["surface2"],
            )

        def _on_press(self, e):
            g = self._geom()
            if not g:
                return
            _, _, ty, th = g
            if ty <= e.y <= ty + th:
                self._drag_offset = e.y - ty          # grab thumb
            else:
                self._drag_offset = th / 2            # jump-to-click
                self._jump_to(e.y)

        def _on_drag(self, e):
            if self._drag_offset is None:
                return
            self._jump_to(e.y)

        def _on_release(self, _):
            self._drag_offset = None

        def _jump_to(self, y):
            if not self._command:
                return
            g = self._geom()
            if not g:
                return
            _, h, _, th = g
            span = h - th
            if span <= 0:
                return
            first = max(0.0, min(1.0, (y - self._drag_offset) / span))
            first = min(first, 1.0 - (self._last - self._first))
            self._command("moveto", first)
else:
    CustomScrollbar = None

# ─── GUI palette — Tokyo Night ─────────────────────────────────────────────
C = {
    "bg":          "#1a1b26", "surface":     "#24283b",
    "surface2":    "#2a2e42", "surface3":    "#32374d",
    "border":      "#3b4261", "fg":          "#c0caf5",
    "fg_muted":    "#9aa5ce", "fg_dim":      "#565f89",
    "accent":      "#7aa2f7", "accent_dark": "#4a6fd8",
    "success":     "#9ece6a", "warning":     "#e0af68",
    "error":       "#f7768e",
}

_FACE = "Segoe UI" if os.name == "nt" else "SF Pro" if sys.platform == "darwin" else "Ubuntu"
_MONO = "Consolas" if os.name == "nt" else "SF Mono" if sys.platform == "darwin" else "Ubuntu Mono"


# ─── Result type ──────────────────────────────────────────────────────────
@dataclass
class PingResult:
    url:          str
    # Ping side (aiohttp HEAD → GET)
    ping_status:  Optional[int] = None
    ping_latency: float = 0.0
    ping_ok:      bool = False
    ping_error:   Optional[str] = None
    # Get side (curl full GET)
    get_status:   Optional[int] = None
    get_latency:  float = 0.0
    get_ok:       bool = False
    get_error:    Optional[str] = None
    get_size:     int = 0


def _classify(ok: bool, code: Optional[int], errc: bool = False):
    """
    Return (icon, colour_attr, label).

    errc=False → summarised class  (OK / 3XX / 4XX / 5XX / ERR)
    errc=True  → raw HTTP code     (200 / 301 / 403 / 502 / ERR)

    ✗ is reserved exclusively for no-response / timeout / unreachable.
    Everything that returned *something* — including 5xx and oddball codes —
    gets ! (orange).
    """
    if code is None:
        return ("✗", "error", "ERR")            # unreachable → stays red
    if errc:
        if 200 <= code < 300:  return ("✓", "success", str(code))
        if 300 <= code < 400:  return ("→", "accent",  str(code))
        if 400 <= code < 500:  return ("!", "warning", str(code))
        if 500 <= code < 600:  return ("!", "warning", str(code))   # ✗ → !
        return ("?", "fg_muted", str(code))
    if 200 <= code < 300:  return ("✓", "success", "OK")
    if 300 <= code < 400:  return ("→", "accent",  "3XX")
    if 400 <= code < 500:  return ("!", "warning", "4XX")
    if 500 <= code < 600:  return ("!", "warning", "5XX")           # ✗ → !
    return ("!", "warning", "ERR")                                   # ✗ → !


def _batch_label(batch: int, total: int) -> str:
    if batch <= 0 or batch >= total:
        return "all"
    return str(batch)


def _truncate(s: str, n: int) -> str:
    return s if len(s) <= n else s[:n - 3] + "..."


# ─── Ping (aiohttp HEAD → GET fallback) ───────────────────────────────────
async def _ping_url(session, url: str, timeout: float) -> PingResult:
    start = time.perf_counter()
    to = aiohttp.ClientTimeout(total=timeout)
    try:
        async with session.head(url, timeout=to, allow_redirects=True) as resp:
            latency = (time.perf_counter() - start) * 1000
            code = resp.status
            if 200 <= code < 400:
                return PingResult(url, ping_status=code, ping_latency=latency, ping_ok=True)
            if code < 500 and code != 405:
                return PingResult(url, ping_status=code, ping_latency=latency, ping_ok=False)
    except Exception:
        pass
    try:
        async with session.get(url, timeout=to, allow_redirects=True) as resp:
            latency = (time.perf_counter() - start) * 1000
            code = resp.status
            return PingResult(url, ping_status=code, ping_latency=latency,
                              ping_ok=(200 <= code < 400))
    except Exception as exc:
        latency = (time.perf_counter() - start) * 1000
        return PingResult(url, ping_status=None, ping_latency=latency,
                          ping_ok=False, ping_error=str(exc)[:80])


# ─── Get (curl subprocess) ────────────────────────────────────────────────
async def _curl_get(url: str, timeout: float) -> tuple:
    """
    Full GET via curl.  Returns (status, latency_ms, ok, error, size_bytes).
    """
    try:
        proc = await asyncio.create_subprocess_exec(
            _CURL_PATH,
            "-sS", "-L", "-o", _NULL_DEV,
            "-w", "%{http_code} %{time_total} %{size_download}",
            "--max-time", f"{timeout}",
            "--user-agent", _UA,
            url,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
    except FileNotFoundError:
        return (None, 0.0, False, "curl not found", 0)
    except Exception as e:
        return (None, 0.0, False, str(e)[:80], 0)

    try:
        out, err = await asyncio.wait_for(proc.communicate(), timeout=timeout + 3)
    except asyncio.TimeoutError:
        try:
            proc.kill()
            await proc.wait()
        except Exception:
            pass
        return (None, 0.0, False, "subprocess timeout", 0)

    out_str = out.decode("utf-8", "replace").strip()
    err_str = err.decode("utf-8", "replace").strip()[:120]
    parts   = out_str.split()

    if len(parts) >= 3:
        code_str, t_str, size_str = parts[0], parts[1], parts[2]
        code    = int(code_str) if code_str.isdigit() and code_str != "000" else None
        latency = float(t_str) * 1000 if t_str else 0.0
        size    = int(size_str) if size_str.isdigit() else 0
        ok      = code is not None and 200 <= code < 400
        return (code, latency, ok, None if ok else (err_str or None), size)

    return (None, 0.0, False, err_str or "empty curl response", 0)


async def _aiohttp_get(session, url: str, timeout: float) -> tuple:
    """Fallback when curl is unavailable — same return contract as _curl_get."""
    to = aiohttp.ClientTimeout(total=timeout)
    start = time.perf_counter()
    try:
        async with session.get(url, timeout=to, allow_redirects=True) as resp:
            data = await resp.read()
            latency = (time.perf_counter() - start) * 1000
            code = resp.status
            return (code, latency, 200 <= code < 400, None, len(data))
    except Exception as e:
        latency = (time.perf_counter() - start) * 1000
        return (None, latency, False, str(e)[:80], 0)


# ─── Combined probe (ping + get in parallel) ──────────────────────────────
async def _probe_url(session, url: str, timeout: float) -> PingResult:
    ping_task = asyncio.create_task(_ping_url(session, url, timeout))
    if _CURL_PATH:
        get_task = asyncio.create_task(_curl_get(url, timeout))
    else:
        get_task = asyncio.create_task(_aiohttp_get(session, url, timeout))

    ping_r = await ping_task
    gs, gl, gok, gerr, gsize = await get_task

    ping_r.get_status  = gs
    ping_r.get_latency = gl
    ping_r.get_ok      = gok
    ping_r.get_error   = gerr
    ping_r.get_size    = gsize
    return ping_r


# ─── Batch runner ─────────────────────────────────────────────────────────
async def run_pings(urls, batch_size, on_result, timeout):
    """
    Strict batches.
      batch_size <= 0 or >= len(urls)  → one giant batch (all at once).
      batch_size  N                    → fire N, await all N, next N, ...
    """
    if batch_size <= 0 or batch_size >= len(urls):
        batches = [list(urls)]
    else:
        batches = [list(urls[i:i + batch_size])
                   for i in range(0, len(urls), batch_size)]

    connector = aiohttp.TCPConnector(
            limit=0, ssl=False,
            force_close=True,            # no keep-alive — nothing to linger
            enable_cleanup_closed=True,  # actively reap closed transports
        )
    headers   = {"User-Agent": _UA}
    async with aiohttp.ClientSession(connector=connector, headers=headers) as session:
        async def _one(u):
            on_result(await _probe_url(session, u, timeout))
        for batch in batches:
            await asyncio.gather(*(_one(u) for u in batch))


# ─── Windows console helpers ──────────────────────────────────────────────
def _enable_ansi_windows():
    if sys.platform != "win32":
        return
    try:
        import ctypes
        k = ctypes.windll.kernel32
        h = k.GetStdHandle(-11)
        mode = ctypes.c_uint32()
        if k.GetConsoleMode(h, ctypes.byref(mode)):
            k.SetConsoleMode(h, mode.value | 0x0004)
    except Exception:
        pass


def _ensure_stdout() -> bool:
    if sys.stdout is not None and hasattr(sys.stdout, "write"):
        return True
    if sys.platform == "win32":
        try:
            import ctypes
            if ctypes.windll.kernel32.AllocConsole():
                sys.stdout = open("CONOUT$", "w", encoding="utf-8", buffering=1)
                sys.stderr = open("CONOUT$", "w", encoding="utf-8", buffering=1)
                sys.stdin  = open("CONIN$",  "r", encoding="utf-8")
                return True
        except Exception:
            pass
    return False


# ─── CLI runner — multi-line, in-place ANSI redraw ────────────────────────
class CLIRunner:
    def __init__(self, urls, batch_size, timeout, interval, errc, grid_columns):
        self.urls         = urls
        self.batch_size   = batch_size
        self.timeout      = timeout
        self.interval     = interval
        self.errc         = errc
        self.grid_columns = max(1, min(grid_columns, len(urls)))

        self.results: Dict[str, PingResult] = {}

        self._round_done = set()
        self._round_ok   = 0
        self._round_err  = 0
        self._ping_lats: List[float] = []
        self._get_lats:  List[float] = []

        self._prev_count     = 0
        self._first          = True
        self._start_time     = 0.0
        self._finish_time    = 0.0
        self._cooldown_until = 0.0
        self._state          = "idle"
        self.round_num       = 0

    # ── Latency formatter ─────────────────────────────────────────────
    def _fmt_lat(self, lat):
        if not lat:
            return (CLR.GREY, "---")
        col = CLR.GREEN if lat < 200 else (CLR.WHITE if lat < 800 else CLR.ORANGE)
        return (col, f"{lat:.0f}ms")

    # ── Single cell ───────────────────────────────────────────────────
    def _format_cell(self, url: str) -> str:
        display = url.replace("https://", "").replace("http://", "")
        r = self.results.get(url)
        grid = self.grid_columns > 1
        url_w = 18 if grid else 35
        display = _truncate(display, url_w)
        url_col = f"{CLR.WHITE}{display:<{url_w}}{CLR.RESET}"

        if r is None:
            if grid:
                return (
                    f"  {CLR.GREY}○{CLR.RESET} {url_col}  "
                    f"{CLR.GREY}{'---':>5}{CLR.RESET}  "
                    f"{CLR.GREY}{'---':>5}{CLR.RESET}"
                )
            return (
                f"  {CLR.GREY}○{CLR.RESET}  {url_col}  "
                f"{CLR.GREY}{'pend':<5}{CLR.RESET}  "
                f"{CLR.GREY}{'---':>7}{CLR.RESET}  "
                f"{CLR.GREY}│{CLR.RESET}  "
                f"{CLR.GREY}{'pend':<5}{CLR.RESET}  "
                f"{CLR.GREY}{'---':>7}{CLR.RESET}"
            )

        p_icon, p_attr, p_lbl = _classify(r.ping_ok, r.ping_status, self.errc)
        g_icon, g_attr, g_lbl = _classify(r.get_ok,  r.get_status,  self.errc)
        p_col = _CLR_FROM_PALETTE[p_attr]
        g_col = _CLR_FROM_PALETTE[g_attr]

        p_lat_col, p_lat = self._fmt_lat(r.ping_latency)
        g_lat_col, g_lat = self._fmt_lat(r.get_latency)

        if grid:
            return (
                f"  {p_col}{p_icon}{CLR.RESET} {url_col}  "
                f"{p_col}{p_lbl:>5}{CLR.RESET}  "
                f"{g_col}{g_lbl:>5}{CLR.RESET}"
            )
        return (
            f"  {p_col}{p_icon}{CLR.RESET}  {url_col}  "
            f"{p_col}{p_lbl:<5}{CLR.RESET}  "
            f"{p_lat_col}{p_lat:>7}{CLR.RESET}  "
            f"{CLR.GREY}│{CLR.RESET}  "
            f"{g_col}{g_lbl:<5}{CLR.RESET}  "
            f"{g_lat_col}{g_lat:>7}{CLR.RESET}"
        )

    # ── Summary ───────────────────────────────────────────────────────
    def _build_summary(self) -> str:
        total = len(self.urls)
        done  = len(self._round_done)
        ok    = self._round_ok
        err   = self._round_err
        avg_p = sum(self._ping_lats) / len(self._ping_lats) if self._ping_lats else 0.0
        avg_g = sum(self._get_lats)  / len(self._get_lats)  if self._get_lats  else 0.0
        bw    = 24

        if self._state == "running":
            fill    = int(bw * done / total) if total else 0
            bar     = "█" * fill + "░" * (bw - fill)
            bar_col = CLR.BOLD_PURP
            state   = f"{CLR.BOLD_PURP}⟳ round {self.round_num}{CLR.RESET}"
            timer   = f"  {CLR.GREY}{time.time() - self._start_time:.1f}s{CLR.RESET}"
        elif self._state == "cooldown":
            bar     = "█" * bw
            bar_col = CLR.GREEN if err == 0 else CLR.ORANGE
            remaining = max(0.0, self._cooldown_until - time.time())
            state   = f"{CLR.GREY}⏱ next in {remaining:4.1f}s{CLR.RESET}"
            timer   = f"  {CLR.GREY}took {self._finish_time - self._start_time:.1f}s{CLR.RESET}"
        else:
            bar, bar_col = "░" * bw, CLR.GREY
            state, timer = f"{CLR.GREY}idle{CLR.RESET}", ""

        return (
            f"  {CLR.GREY}│{CLR.RESET} "
            f"{bar_col}{bar}{CLR.RESET} "
            f"{CLR.WHITE}{done:>2}/{total}{CLR.RESET}  "
            f"{CLR.GREEN}✓ {ok:>2}{CLR.RESET}  "
            f"{CLR.RED}✗ {err:>2}{CLR.RESET}  "
            f"{CLR.GREY}ping {avg_p:>4.0f}ms{CLR.RESET}  "
            f"{CLR.GREY}get {avg_g:>4.0f}ms{CLR.RESET}  "
            f"{state}{timer}"
        )

    # ── Layout + in-place redraw ─────────────────────────────────────
    def _build_lines(self) -> List[str]:
        cells = [self._format_cell(u) for u in self.urls]
        if self.grid_columns == 1:
            lines = cells
        else:
            cw = max((len(_strip_ansi(c)) for c in cells), default=0)
            lines = []
            for i in range(0, len(cells), self.grid_columns):
                row = cells[i:i + self.grid_columns]
                padded = []
                for j, c in enumerate(row):
                    if j < len(row) - 1:
                        pad = cw - len(_strip_ansi(c))
                        padded.append(c + " " * (pad + 2))
                    else:
                        padded.append(c)
                lines.append("".join(padded))
        lines.append(self._build_summary())
        return lines

    def _draw(self):
        lines = self._build_lines()
        buf: List[str] = []
        if self._first:
            self._first = False
        else:
            buf.append(f"\x1b[{self._prev_count}A")
        for line in lines:
            buf.append("\x1b[2K")
            buf.append(line)
            buf.append("\n")
        sys.stdout.write("".join(buf))
        sys.stdout.flush()
        self._prev_count = len(lines)

    # ── Result callback ───────────────────────────────────────────────
    def _on_result(self, r: PingResult):
        self.results[r.url] = r
        self._round_done.add(r.url)
        if r.ping_latency:
            self._ping_lats.append(r.ping_latency)
        if r.get_latency:
            self._get_lats.append(r.get_latency)
        if r.ping_ok and r.get_ok:
            self._round_ok += 1
        else:
            self._round_err += 1
        self._draw()

    # ── Round + loop ──────────────────────────────────────────────────
    async def _one_round(self):
        self.round_num += 1
        self._round_done = set()
        self._round_ok = self._round_err = 0
        self._ping_lats = self._get_lats = []
        self._state      = "running"
        self._start_time = time.time()
        self._draw()
        await run_pings(self.urls, self.batch_size, self._on_result, self.timeout)
        self._finish_time    = time.time()
        self._state          = "cooldown"
        self._cooldown_until = time.time() + self.interval
        self._draw()

    async def _main_loop(self):
        while True:
            await self._one_round()
            while time.time() < self._cooldown_until:
                self._draw()
                await asyncio.sleep(0.5)

    def run(self):
        bl = _batch_label(self.batch_size, len(self.urls))
        get_src = "curl" if _CURL_PATH else "aiohttp (curl not found)"
        sys.stdout.write(
            f"\n  {CLR.BOLD_PURP}⟡ SYSTEM DELTA{CLR.RESET} "
            f"{CLR.PURPLE}—{CLR.RESET} {CLR.WHITE}PING MONITOR{CLR.RESET}  "
            f"{CLR.GREY}(ctrl+c to exit){CLR.RESET}\n"
        )
        sys.stdout.write(f"  {CLR.GREY}{'─' * 74}{CLR.RESET}\n")
        sys.stdout.write(
            f"  {CLR.GREY}URLs:{CLR.RESET} {CLR.WHITE}{len(self.urls)}{CLR.RESET}    "
            f"{CLR.GREY}Batch:{CLR.RESET} {CLR.WHITE}{bl}{CLR.RESET}    "
            f"{CLR.GREY}Grid:{CLR.RESET} {CLR.WHITE}{self.grid_columns}{CLR.RESET}    "
            f"{CLR.GREY}Timeout:{CLR.RESET} {CLR.WHITE}{self.timeout:.0f}s{CLR.RESET}    "
            f"{CLR.GREY}Gap:{CLR.RESET} {CLR.WHITE}{self.interval:.0f}s{CLR.RESET}    "
            f"{CLR.GREY}GET:{CLR.RESET} {CLR.WHITE}{get_src}{CLR.RESET}\n"
        )
        if self.errc:
            sys.stdout.write(f"  {CLR.GREY}Mode:{CLR.RESET} {CLR.WHITE}--errc (raw HTTP codes){CLR.RESET}\n")
        sys.stdout.write(f"  {CLR.GREY}{'─' * 74}{CLR.RESET}\n\n")
        sys.stdout.flush()

        sys.stdout.write(CLR.HIDE)
        sys.stdout.flush()
        try:
            asyncio.run(self._main_loop())
        finally:
            sys.stdout.write(CLR.SHOW + "\n")
            sys.stdout.flush()


def run_cli(batch_size, timeout, interval, errc, grid_columns):
    _enable_ansi_windows()
    try:
        CLIRunner(URLS, batch_size, timeout, interval, errc, grid_columns).run()
    except KeyboardInterrupt:
        sys.stdout.write(CLR.SHOW + "\n  Interrupted.\n\n")
        sys.stdout.flush()


# ─── Raw NDJSON runner ────────────────────────────────────────────────────
class RawRunner:
    def __init__(self, urls, batch_size, timeout, interval):
        self.urls       = urls
        self.batch_size = batch_size
        self.timeout    = timeout
        self.interval   = interval
        self.round_num  = 0

    async def _one_round(self):
        """One round of probes: a JSON line per result, then a summary line."""
        self.round_num += 1
        results = []

        def _emit(r: PingResult):
            results.append(r)
            print(json.dumps({
                "type": "result",
                "round": self.round_num,
                "url": r.url,
                "ping": {
                    "ok": r.ping_ok,
                    "status": r.ping_status,
                    "latency_ms": round(r.ping_latency, 1),
                    "error": r.ping_error,
                },
                "get": {
                    "ok": r.get_ok,
                    "status": r.get_status,
                    "latency_ms": round(r.get_latency, 1),
                    "size_bytes": r.get_size,
                    "error": r.get_error,
                },
            }), flush=True)

        start = time.time()
        await run_pings(self.urls, self.batch_size, _emit, self.timeout)
        elapsed = time.time() - start

        p_ok  = sum(1 for r in results if r.ping_ok)
        p_err = len(results) - p_ok
        g_ok  = sum(1 for r in results if r.get_ok)
        g_err = len(results) - g_ok
        p_lats = [r.ping_latency for r in results if r.ping_latency]
        g_lats = [r.get_latency  for r in results if r.get_latency]

        print(json.dumps({
            "type": "summary",
            "round": self.round_num,
            "ping_ok": p_ok,
            "ping_err": p_err,
            "get_ok": g_ok,
            "get_err": g_err,
            "avg_ping_ms": round(sum(p_lats) / len(p_lats), 1) if p_lats else None,
            "avg_get_ms":  round(sum(g_lats) / len(g_lats),  1) if g_lats else None,
            "elapsed_s": round(elapsed, 2),
        }), flush=True)

    async def _main_loop(self):
        while True:
            await self._one_round()
            await asyncio.sleep(self.interval)

    def run(self):
        print(json.dumps({
            "type": "init",
            "urls": self.urls,
            "batch": self.batch_size if self.batch_size > 0 else "all",
            "timeout_s": self.timeout,
            "interval_s": self.interval,
            "get_source": "curl" if _CURL_PATH else "aiohttp",
        }), flush=True)
        try:
            asyncio.run(self._main_loop())
        except KeyboardInterrupt:
            pass


def run_raw(batch_size, timeout, interval):
    _enable_ansi_windows()
    RawRunner(URLS, batch_size, timeout, interval).run()


# ─── GUI ──────────────────────────────────────────────────────────────────
class PingGUI:
    def __init__(self, root, batch_size, timeout, interval, errc, grid_columns):
        self.root         = root
        self.batch_size   = batch_size
        self.timeout      = timeout
        self.interval     = interval
        self.errc         = errc
        self.grid_columns = max(1, min(grid_columns, len(URLS)))

        self.results: Dict[str, PingResult] = {}
        self.result_q: "queue.Queue[Optional[PingResult]]" = queue.Queue()
        self.rows: Dict[str, dict] = {}

        self._running    = False
        self._auto       = True
        self._closing    = False
        self._after_id:  Optional[str] = None
        self._countdown_end = 0.0
        self._round_num  = 0

        self._build_ui()
        self.root.after(120, self._start_ping)

    # ── UI construction ──────────────────────────────────────────────
    def _build_ui(self):
        import tkinter as tk
        from tkinter import ttk

        self.root.title("System Delta — Ping Monitor")
        self.root.configure(bg=C["bg"])
        self.root.geometry("1080x820")
        self.root.minsize(680, 500)
        self.root.protocol("WM_DELETE_WINDOW", self._on_close)
        self.root.bind("<Escape>", lambda e: self._on_close())

        bl      = _batch_label(self.batch_size, len(URLS))
        get_src = "curl" if _CURL_PATH else "aiohttp"

        header = tk.Frame(self.root, bg=C["bg"])
        header.pack(fill="x", padx=22, pady=(18, 6))
        tk.Label(header, text="⟡ SYSTEM DELTA", bg=C["bg"], fg=C["accent"],
                 font=(_FACE, 9, "bold")).pack(anchor="w")
        tk.Label(header, text="PING MONITOR", bg=C["bg"], fg=C["fg"],
                 font=(_FACE, 20, "bold")).pack(anchor="w")
        tk.Label(
            header,
            text=(f"{len(URLS)} endpoints   ·   batch {bl}"
                  f"   ·   grid {self.grid_columns}"
                  f"   ·   timeout {self.timeout:.0f}s"
                  f"   ·   gap {self.interval:.0f}s"
                  f"   ·   GET: {get_src}"
                  + ("   ·   --errc" if self.errc else "")),
            bg=C["bg"], fg=C["fg_dim"], font=(_FACE, 9),
        ).pack(anchor="w", pady=(2, 0))

        tk.Frame(self.root, bg=C["border"], height=1).pack(fill="x", padx=22, pady=(10, 8))

        ctrl = tk.Frame(self.root, bg=C["bg"])
        ctrl.pack(fill="x", padx=22, pady=(0, 8))

        self.pause_btn = tk.Button(
            ctrl, text="⏸  Pause", command=self._toggle_pause,
            bg=C["surface2"], fg=C["fg"],
            activebackground=C["border"], activeforeground=C["fg"],
            relief="flat", bd=0, highlightthickness=0,
            font=(_FACE, 10, "bold"), padx=16, pady=6, cursor="hand2",
        )
        self.pause_btn.pack(side="left")
        self.pause_btn.bind("<Enter>", lambda e: self.pause_btn.config(bg=C["border"]))
        self.pause_btn.bind("<Leave>", lambda e: self.pause_btn.config(bg=C["surface2"]))

        self.status_lbl = tk.Label(
            ctrl, text="Initialising…", bg=C["bg"], fg=C["fg_muted"], font=(_FACE, 9),
        )
        self.status_lbl.pack(side="left", padx=14)

        outer = tk.Frame(self.root, bg=C["bg"])
        outer.pack(fill="both", expand=True, padx=22, pady=(0, 8))

        self.canvas = tk.Canvas(outer, bg=C["bg"], bd=0, highlightthickness=0)
        scrollbar = CustomScrollbar(outer, C, width=10,
                                    command=self.canvas.yview)
        self.rows_frame = tk.Frame(self.canvas, bg=C["bg"])
        self._rows_window = self.canvas.create_window((0, 0), window=self.rows_frame, anchor="nw")
        self.rows_frame.bind(
            "<Configure>",
            lambda e: self.canvas.configure(scrollregion=self.canvas.bbox("all")),
        )
        self.canvas.bind(
            "<Configure>",
            lambda e: self.canvas.itemconfig(self._rows_window, width=e.width),
        )
        self.canvas.configure(yscrollcommand=scrollbar.set)
        self.canvas.pack(side="left", fill="both", expand=True)
        scrollbar.pack(side="right", fill="y")
        self.canvas.bind_all("<MouseWheel>",
                             lambda e: self.canvas.yview_scroll(int(-e.delta / 120), "units"))

        footer = tk.Frame(self.root, bg=C["bg"])
        footer.pack(fill="x", padx=22, pady=(0, 16))
        self.footer_lbl = tk.Label(
            footer, text="", bg=C["bg"], fg=C["fg_muted"],
            font=(_FACE, 9), anchor="w",
        )
        self.footer_lbl.pack(side="left", fill="x", expand=True)

    # ── Row builder (grid-aware) ─────────────────────────────────────
    def _build_row(self, url: str, row_idx: int, col_idx: int):
        import tkinter as tk

        grid = self.grid_columns > 1
        url_w = 18 if grid else 40

        row = tk.Frame(self.rows_frame, bg=C["surface"], height=32)
        if grid:
            row.grid(row=row_idx, column=col_idx, sticky="nsew", padx=2, pady=1)
        else:
            row.grid(row=row_idx, column=0, sticky="ew", padx=2, pady=1)
        row.pack_propagate(False)

        display = _truncate(url.replace("https://", "").replace("http://", ""), url_w)

        icon = tk.Label(row, text="○", bg=C["surface"], fg=C["fg_dim"],
                        font=(_FACE, 11), width=2)
        icon.pack(side="left", padx=(8, 2))

        url_lbl = tk.Label(row, text=display, bg=C["surface"], fg=C["fg"],
                           font=(_FACE, 9), anchor="w")
        url_lbl.pack(side="left", padx=(0, 6))

        p_status = tk.Label(row, text="---", bg=C["surface"], fg=C["fg_dim"],
                            font=(_FACE, 9, "bold"), width=5, anchor="w")
        p_status.pack(side="left")

        p_lat = tk.Label(row, text="---", bg=C["surface"], fg=C["fg_dim"],
                         font=(_MONO, 9), width=7, anchor="e")
        p_lat.pack(side="left", padx=(0, 4))

        if not grid:
            tk.Label(row, text="│", bg=C["surface"], fg=C["border"],
                     font=(_FACE, 9)).pack(side="left", padx=4)

        g_status = tk.Label(row, text="---", bg=C["surface"], fg=C["fg_dim"],
                            font=(_FACE, 9, "bold"), width=5, anchor="w")
        g_status.pack(side="left")

        g_lat = tk.Label(row, text="---", bg=C["surface"], fg=C["fg_dim"],
                         font=(_MONO, 9), width=7, anchor="e")
        g_lat.pack(side="left", padx=(0, 8))

        self.rows[url] = {
            "icon": icon, "url": url_lbl,
            "p_status": p_status, "p_lat": p_lat,
            "g_status": g_status, "g_lat": g_lat,
        }

    # ── Round start ──────────────────────────────────────────────────
    def _start_ping(self):
        if self._running or self._closing:
            return
        self._running = True
        self._round_num += 1

        if self._after_id is not None:
            try: self.root.after_cancel(self._after_id)
            except Exception: pass
            self._after_id = None

        self.results.clear()
        self.result_q = queue.Queue()

        for w in self.rows_frame.winfo_children():
            w.destroy()
        self.rows.clear()

        # Configure grid columns
        for c in range(self.grid_columns):
            self.rows_frame.grid_columnconfigure(c, weight=1, uniform="cell")

        for i, url in enumerate(URLS):
            row_idx, col_idx = divmod(i, self.grid_columns)
            self._build_row(url, row_idx, col_idx)

        self.status_lbl.config(text=f"⟳ Round {self._round_num} — scanning…",
                               fg=C["warning"])
        self.footer_lbl.config(text=f"0 / {len(URLS)}")
        self.canvas.yview_moveto(0)

        threading.Thread(target=self._run_async, daemon=True,
                         name="ping-worker").start()
        self.root.after(40, self._poll)

    def _run_async(self):
        try:
            asyncio.run(run_pings(URLS, self.batch_size,
                                  self.result_q.put, self.timeout))
        finally:
            self.result_q.put(None)

    # ── Apply a result ───────────────────────────────────────────────
    def _apply(self, r: PingResult):
        row = self.rows.get(r.url)
        if not row:
            return

        p_icon, p_attr, p_lbl = _classify(r.ping_ok, r.ping_status, self.errc)
        g_icon, g_attr, g_lbl = _classify(r.get_ok,  r.get_status,  self.errc)
        p_col = C[p_attr]
        g_col = C[g_attr]

        # Icon reflects worst of the two
        if not r.ping_ok or not r.get_ok:
            icon_txt, icon_col = ("✗" if (r.ping_status is None or r.get_status is None)
                                   else "!"), C["error" if (r.ping_status is None
                                                            or r.get_status is None)
                                                   else "warning"]
        else:
            icon_txt, icon_col = "✓", C["success"]
        row["icon"].config(text=icon_txt, fg=icon_col)

        row["p_status"].config(text=p_lbl, fg=p_col)
        row["g_status"].config(text=g_lbl, fg=g_col)

        def _lat(lat):
            if not lat:
                return "---", C["fg_dim"]
            col = C["success"] if lat < 200 else (C["fg"] if lat < 800 else C["warning"])
            return f"{lat:.0f}ms", col

        p_txt, p_lcol = _lat(r.ping_latency)
        g_txt, g_lcol = _lat(r.get_latency)
        row["p_lat"].config(text=p_txt, fg=p_lcol)
        row["g_lat"].config(text=g_txt, fg=g_lcol)

        self.results[r.url] = r

    # ── Poll queue ───────────────────────────────────────────────────
    def _poll(self):
        finished = False
        try:
            while True:
                item = self.result_q.get_nowait()
                if item is None:
                    finished = True
                    break
                self._apply(item)
        except queue.Empty:
            pass

        done  = len(self.results)
        total = len(URLS)
        ok    = sum(1 for r in self.results.values() if r.ping_ok and r.get_ok)
        bad   = done - ok
        self.footer_lbl.config(
            text=f"{done} / {total}  endpoints  ·  ✓ {ok} healthy  ·  ✗ {bad} degraded"
        )

        if finished or done >= total:
            self._on_done(ok, bad)
        elif self._running and not self._closing:
            self.root.after(40, self._poll)

    def _on_done(self, ok, bad):
        self._running = False
        self.status_lbl.config(
            text=f"✓ Round {self._round_num} complete — {ok} healthy, {bad} degraded",
            fg=C["success"] if bad == 0 else C["warning"],
        )
        if self._auto and not self._closing:
            self._countdown_end = time.time() + self.interval
            self._tick_countdown(ok, bad)

    def _tick_countdown(self, ok, bad):
        if self._closing or not self._auto or self._running:
            return
        remaining = self._countdown_end - time.time()
        if remaining <= 0:
            self._start_ping()
            return
        self.status_lbl.config(
            text=(f"✓ Round {self._round_num} — {ok} healthy, {bad} degraded"
                  f"   ·   next scan in {remaining:4.1f}s"),
            fg=C["success"] if bad == 0 else C["warning"],
        )
        self._after_id = self.root.after(250,
                                        lambda: self._tick_countdown(ok, bad))

    def _toggle_pause(self):
        if self._auto:
            self._auto = False
            if self._after_id is not None:
                try: self.root.after_cancel(self._after_id)
                except Exception: pass
                self._after_id = None
            self.pause_btn.config(text="▶  Resume")
            if not self._running:
                self.status_lbl.config(text="Paused", fg=C["fg_muted"])
        else:
            self._auto = True
            self.pause_btn.config(text="⏸  Pause")
            if not self._running:
                self._start_ping()

    def _on_close(self):
        self._closing = True
        if self._after_id is not None:
            try: self.root.after_cancel(self._after_id)
            except Exception: pass
        self.root.destroy()


def run_gui(batch_size, timeout, interval, errc, grid_columns):
    try:
        import tkinter as tk
    except ImportError:
        print("tkinter not available.  Use --cli.", file=sys.stderr)
        sys.exit(1)
    try:
        root = tk.Tk()
    except Exception as e:
        print(f"GUI unavailable ({e}).  Use --cli.", file=sys.stderr)
        sys.exit(1)
    PingGUI(root, batch_size, timeout, interval, errc, grid_columns)
    root.mainloop()


# ─── Entry point ──────────────────────────────────────────────────────────
def _main():
    p = argparse.ArgumentParser(description="System Delta Ping Monitor")
    p.add_argument("--cli", action="store_true", help="Terminal mode (in-place redraw)")
    p.add_argument("--raw", action="store_true",
                   help="NDJSON output — no ANSI, no redraw.  Machine-consumable.")
    p.add_argument("-c", "--concurrency", type=int, default=DEFAULT_BATCH,
                   help=f"Batch size.  0 = all URLs at once (default {DEFAULT_BATCH})")
    p.add_argument("-t", "--timeout", type=float, default=DEFAULT_TIMEOUT,
                   help=f"Per-request timeout seconds (default {DEFAULT_TIMEOUT})")
    p.add_argument("-i", "--interval", type=float, default=DEFAULT_INTERVAL,
                   help=f"Seconds between rounds (default {DEFAULT_INTERVAL})")
    p.add_argument("--errc", action="store_true",
                   help="Show raw HTTP codes (200/403/502) instead of OK/4XX/5XX labels")
    p.add_argument("-g", "--grid", type=int, default=GRID_COLUMNS,
                   help=f"URL cells per line / per row (default {GRID_COLUMNS})")
    args = p.parse_args()

    if args.raw:
        run_raw(args.concurrency, args.timeout, args.interval)
    elif args.cli:
        if not _ensure_stdout():
            run_gui(args.concurrency, args.timeout, args.interval,
                    args.errc, args.grid)
        else:
            run_cli(args.concurrency, args.timeout, args.interval,
                    args.errc, args.grid)
    else:
        run_gui(args.concurrency, args.timeout, args.interval,
                args.errc, args.grid)


if __name__ == "__main__":
    try:
        _main()
    except KeyboardInterrupt:
        sys.exit(130)
    except Exception as exc:
        try:
            import tkinter as _tk, tkinter.messagebox as _mb
            _r = _tk.Tk(); _r.withdraw()
            _mb.showerror("Ping Monitor Error", repr(exc))
            _r.destroy()
        except Exception:
            print(f"Fatal: {exc}", file=sys.stderr)
        sys.exit(1)