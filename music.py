#!/usr/bin/env python3
"""
music.py — unified YouTube music pipeline.

Functions:
  download [url_or_query]     Download video (auto-embeds thumb), or search.
  download-thumb              Auto-scan for thumbs. Use --override=<p> or
                              --override:<p> [urls] for pattern override.
  embed-thumb                 Mux sidecar .jpgs into containers.
  search [query]              Interactive YouTube search.

Run `python music.py --help` for the full surface.
"""

__version__ = "1.0.1"

import os
import re
import sys
import json
import time
import shutil
import argparse
import subprocess
import urllib.request
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor, as_completed

# ═══════════════════════════════════════════════════════════════════
# CONFIG
# ═══════════════════════════════════════════════════════════════════
MEDIA_EXT    = {".mp4", ".m4a", ".mp3", ".webm", ".mkv", ".flac", ".ogg", ".opus"}
COVER_EXTS   = [".jpg", ".jpeg", ".png", ".webp"]
COVER_NAMES  = ["cover", "folder", "album", "front"]
JPEG_MAGIC   = b"\xff\xd8\xff"
UA           = "Mozilla/5.0 (Termux music.py)"
HTTP_TIMEOUT = 30
YT_SEARCH_TO = 120
THUMB_URLS = [
    "https://i.ytimg.com/vi/{}/maxresdefault.jpg",
    "https://i.ytimg.com/vi/{}/sddefault.jpg",
    "https://i.ytimg.com/vi/{}/hqdefault.jpg",
]
VIDEO_FORMAT = "bv*[height<=1080][ext=mp4]+ba[ext=m4a]/bv*[height<=1080]+ba/b[height<=1080]/b"
SEARCH_N     = 10

CACHE_NAME = ".music_covers.cache.json"

TRACE = False
DEBUG = False

# ═══════════════════════════════════════════════════════════════════
# STYLE
# ═══════════════════════════════════════════════════════════════════
class C:
    G="\033[92m"; Y="\033[93m"; R="\033[91m"; B="\033[94m"; D="\033[90m"
    BOLD="\033[1m"; X="\033[0m"
OHNO = "\033[3;32m"   # italic + green

def log(msg="", color=""):
    print(f"{color}{msg}{C.X}", flush=True)

def dbg(msg):
    if DEBUG:
        print(f"{C.D}[dbg] {msg}{C.X}", file=sys.stderr, flush=True)

def trace_cmd(cmd):
    if TRACE:
        print(f"{C.B}+ {' '.join(str(c) for c in cmd)}{C.X}",
              file=sys.stderr, flush=True)


# ═══════════════════════════════════════════════════════════════════
# SHELL HELPER
# ═══════════════════════════════════════════════════════════════════
def run_cmd(cmd, **kwargs):
    trace_cmd(cmd)
    r = subprocess.run(cmd, **kwargs)
    if DEBUG:
        out = getattr(r, "stdout", None)
        err = getattr(r, "stderr", None)
        if out: dbg(f"stdout: {str(out)[:300]}")
        if err: dbg(f"stderr: {str(err)[:300]}")
    return r


# ═══════════════════════════════════════════════════════════════════
# LOW-LEVEL UTILS
# ═══════════════════════════════════════════════════════════════════
def ensure_jpeg(path):
    """Return `path` if it's genuinely JPEG, else transcode in place."""
    try:
        with open(path, "rb") as f:
            if f.read(3) == JPEG_MAGIC:
                return path
    except OSError:
        return path

    tmp = path + ".jpegconv.jpg"
    r = run_cmd(
        ["ffmpeg", "-y", "-hide_banner", "-loglevel", "error",
         "-i", path, "-q:v", "2", tmp],
        capture_output=True,
    )
    if r.returncode == 0 and os.path.exists(tmp) and os.path.getsize(tmp) > 512:
        os.replace(tmp, path)
        return path
    if os.path.exists(tmp):
        try: os.remove(tmp)
        except OSError: pass
    return path


def parse_yt_id(s):
    """Extract 11-char video ID from URL or raw ID. None on fail."""
    if not s: return None
    s = s.strip()
    if re.fullmatch(r"[A-Za-z0-9_-]{11}", s):
        return s
    for pat in (
        r"youtu\.be/([A-Za-z0-9_-]{11})",
        r"youtube\.com/(?:watch\?v=|shorts/|embed/|v/)([A-Za-z0-9_-]{11})",
        r"[?&]v=([A-Za-z0-9_-]{11})",
    ):
        m = re.search(pat, s)
        if m: return m.group(1)
    return None


def http_download(url, dst):
    """Download url → dst atomically. True on success."""
    try:
        if TRACE:
            print(f"{C.B}+ GET {url}{C.X}", file=sys.stderr, flush=True)
        req = urllib.request.Request(url, headers={"User-Agent": UA})
        part = dst + ".part"
        with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT) as r, open(part, "wb") as f:
            shutil.copyfileobj(r, f)
        if os.path.getsize(part) < 512:
            os.remove(part); return False
        os.replace(part, dst)
        return True
    except Exception as e:
        dbg(f"http_download {url}: {e}")
        if os.path.exists(dst + ".part"):
            try: os.remove(dst + ".part")
            except OSError: pass
        return False


def yt_thumb_by_id(vid, dst):
    """Try all i.ytimg.com URLs; True on first success."""
    for tmpl in THUMB_URLS:
        url = tmpl.format(vid)
        if http_download(url, dst):
            ensure_jpeg(dst)
            return True
    return False


def has_attached_pic(fp):
    try:
        r = run_cmd(
            ["ffprobe", "-v", "quiet", "-print_format", "json", "-show_streams", fp],
            capture_output=True, text=True, timeout=30,
        )
        if r.returncode != 0: return False
        data = json.loads(r.stdout or "{}")
        return any(s.get("disposition", {}).get("attached_pic") == 1
                   for s in data.get("streams", []))
    except Exception:
        return False


def similarity(a, b):
    from difflib import SequenceMatcher
    return SequenceMatcher(None, a.lower(), b.lower()).ratio()


# ═══════════════════════════════════════════════════════════════════
# PATTERN ENGINE
#   \|   OR-neutral
#   \/   negate right
#   /\   negate left
#   =    grep positives | grep -v negatives
#   :    grep -v negatives | grep positives
# ═══════════════════════════════════════════════════════════════════
def parse_pattern(s):
    """Return (positives, negatives) as lists of regex strings."""
    if not s:
        return [], []

    ops = []
    i = 0
    while i < len(s):
        if s[i] == "\\" and i + 1 < len(s) and s[i + 1] in "/|":
            ops.append((i, s[i:i+2]))
            i += 2
        elif s[i] == "/" and i + 1 < len(s) and s[i + 1] == "\\":
            ops.append((i, "/\\"))
            i += 2
        else:
            i += 1

    if not ops:
        return [s], []

    terms = []
    prev = 0
    for pos, _op in ops:
        terms.append(s[prev:pos])
        prev = pos + 2
    terms.append(s[prev:])

    positives, negatives = [], []
    for i, term in enumerate(terms):
        term = term.strip()
        if not term: continue
        neg = False
        if i > 0 and ops[i-1][1] == "\\/":
            neg = True
        if i < len(ops) and ops[i][1] == "/\\":
            neg = True
        (negatives if neg else positives).append(term)

    return positives, negatives


def compile_pattern(positives, negatives):
    try:
        pos_rx = [re.compile(p, re.IGNORECASE) for p in positives]
        neg_rx = [re.compile(n, re.IGNORECASE) for n in negatives]
    except re.error as e:
        raise ValueError(f"bad regex in pattern: {e}")
    return pos_rx, neg_rx


def matches(name, pos_rx, neg_rx):
    if pos_rx and not any(r.search(name) for r in pos_rx):
        return False
    if neg_rx and any(r.search(name) for r in neg_rx):
        return False
    return True


# ═══════════════════════════════════════════════════════════════════
# CACHE
# ═══════════════════════════════════════════════════════════════════
def load_cache(root):
    p = os.path.join(root, CACHE_NAME)
    if os.path.exists(p):
        try:
            with open(p) as f: return json.load(f)
        except Exception:
            return {}
    return {}


def save_cache(root, cache):
    p = os.path.join(root, CACHE_NAME)
    tmp = p + ".tmp"
    try:
        with open(tmp, "w") as f: json.dump(cache, f, indent=2)
        os.replace(tmp, p)
    except Exception as e:
        log(f"  [WARN] cache save failed: {e}", C.Y)


# ═══════════════════════════════════════════════════════════════════
# DEPS
# ═══════════════════════════════════════════════════════════════════
def check_deps():
    missing = [b for b in ("yt-dlp", "ffmpeg", "ffprobe") if not shutil.which(b)]
    if not missing:
        return True

    log(f"{C.Y}[!] Missing: {', '.join(missing)}{C.X}")
    try:
        ans = input(f"{C.B}Install now? [Y/n] {C.X}").strip().lower()
    except EOFError:
        ans = "y"
    if ans and ans != "y":
        return False

    if "yt-dlp" in missing:
        if subprocess.run(
            [sys.executable, "-m", "pip", "--version"],
            capture_output=True,
        ).returncode == 0:
            run_cmd([sys.executable, "-m", "pip", "install", "-U", "yt-dlp"])
        else:
            run_cmd(["uv", "pip", "install", "-U", "--python", sys.executable, "yt-dlp"])
    if "ffmpeg" in missing or "ffprobe" in missing:
        if shutil.which("pkg"):                                   # Termux, no sudo
            run_cmd(["pkg", "install", "-y", "ffmpeg"])
        else:
            for pm, args in (
                ("pacman", ["-S", "--noconfirm", "ffmpeg"]),
                ("apt",    ["install", "-y", "ffmpeg"]),
                ("dnf",    ["install", "-y", "ffmpeg"]),
            ):
                if not shutil.which(pm):
                    continue
                r = subprocess.run([pm, *args])
                if r.returncode != 0:
                    subprocess.run(["sudo", pm, *args])           # Ctrl+C aborts
                break
            else:
                if shutil.which("winget"):                       # Windows
                    r = subprocess.run([
                        "winget", "install", "ffmpeg",
                        "--accept-package-agreements",
                        "--accept-source-agreements",
                    ])
                    if r.returncode == 0:
                        log("[+] ffmpeg installed via winget")
                        # optionally, you may want to return True here
                    else:
                        log(f"[!] winget failed with code {r.returncode}", C.R)
                else:
                    log("[!] no package manager; install ffmpeg manually", C.R)
                    return False

    still = [b for b in ("yt-dlp", "ffmpeg", "ffprobe") if not shutil.which(b)]
    if still:
        log(f"{C.R}[!] still missing: {', '.join(still)}{C.X}")
        return False
    log(f"{C.G}[+] deps OK{C.X}")
    return True


# ═══════════════════════════════════════════════════════════════════
# SEARCH BACKEND
# ═══════════════════════════════════════════════════════════════════
def search_backend(query, n=SEARCH_N):
    """Return (results, None) or (None, error_str)."""
    dbg(f"search_backend query={query!r} n={n}")
    try:
        r = run_cmd(
            ["yt-dlp", "--skip-download", "--no-warnings",
             "--flat-playlist",
             "--print", "%(id)s\t%(title)s",
             f"ytsearch{n}:{query}"],
            capture_output=True, text=True, timeout=YT_SEARCH_TO,
        )
    except FileNotFoundError:
        return None, "yt-dlp not in PATH"
    except subprocess.TimeoutExpired:
        return None, "search timeout"
    except Exception as e:
        return None, f"{type(e).__name__}: {e}"

    if r.returncode != 0:
        err = (r.stderr or "").strip().splitlines()
        return None, (err[-1] if err else "yt-dlp failed")[:200]
    if not r.stdout.strip():
        return None, "no results"

    results = []
    for line in r.stdout.strip().splitlines():
        parts = line.split("\t")
        if len(parts) >= 2 and parts[0]:
            results.append({"id": parts[0], "title": parts[1]})
    return (results, None) if results else (None, "no results")


# ═══════════════════════════════════════════════════════════════════
# SEARCH FUNCTION (interactive)
# ═══════════════════════════════════════════════════════════════════
def interactive_search(query=None):
    """Returns picked result dict, or None on cancel/empty."""
    if query is None:
        try:
            query = input(f"{C.B}search YouTube: {C.X}").strip()
        except (EOFError, KeyboardInterrupt):
            print()
            return None
    query = query.strip()
    if not query:
        print(f"{OHNO}ohno, nothing has been given to me to crunch on.{C.X}")
        return None

    log(f"[*] searching: {query}", C.B)
    results, err = search_backend(query)
    if err:
        log(f"[!] {err}", C.R); return None

    while True:
        for i, r in enumerate(results, 1):
            print(f"  {C.B}{i}{C.X}. {r['title']}")
        try:
            choice = input(f"[1-{len(results)}] pick  [s] again  [q] quit: ").strip().lower()
        except (EOFError, KeyboardInterrupt):
            print(); return None
        if choice in ("q", ""):
            return None
        if choice == "s":
            return interactive_search(None)
        try:
            n = int(choice)
            if 1 <= n <= len(results):
                return results[n-1]
        except ValueError:
            pass
        log("invalid pick", C.Y)


def confirm(prompt):
    try:
        ans = input(f"{C.B}{prompt} [Y/n] {C.X}").strip().lower()
    except (EOFError, KeyboardInterrupt):
        print(); return False
    return not ans or ans == "y"


# ═══════════════════════════════════════════════════════════════════
# ACTION: download (video, auto-embed thumb)
# ═══════════════════════════════════════════════════════════════════
def download_video(url, root, dry=False):
    out_tmpl = os.path.join(root, "%(title)s.%(ext)s")
    cmd = [
        "yt-dlp", "--no-playlist", "--no-warnings",
        "-f", VIDEO_FORMAT,
        "--merge-output-format", "mp4",
        "--embed-thumbnail", "--convert-thumbnails", "jpg",
        "-o", out_tmpl, url,
    ]
    if dry:
        log(f"{C.B}would run:{C.X} {' '.join(cmd)}")
        return True
    r = run_cmd(cmd)
    return r.returncode == 0


def action_download(root, positional, mods):
    dry = mods["dry"]
    arg = positional[0] if positional else None

    if arg and parse_yt_id(arg):
        log(f"[*] downloading video: {arg}", C.B)
        ok = download_video(arg, root, dry=dry)
        log(f"{C.G}done{C.X}" if ok else f"{C.R}failed{C.X}")
        return 0 if ok else 2

    if not arg:
        if not confirm("no URL given. search YouTube instead?"):
            return 0
        pick = interactive_search(None)
    else:
        pick = interactive_search(arg)

    if not pick:
        return 0

    url = f"https://youtu.be/{pick['id']}"
    log(f"[*] picked: {pick['title']}", C.G)
    log(f"[*] downloading video: {url}", C.B)
    ok = download_video(url, root, dry=dry)
    return 0 if ok else 2


# ═══════════════════════════════════════════════════════════════════
# ACTION: download-thumb
# ═══════════════════════════════════════════════════════════════════
def _thumb_fetch_one(fp, root, cache, force_fetch, dry, source_url=None):
    """Return (status, name, score, msg). source_url=None → auto search."""
    p = Path(fp)
    basename = p.name
    stem = p.stem
    sidecar = str(p.with_suffix(".jpg"))

    if os.path.exists(sidecar) and not force_fetch and not source_url:
        return ("skip", basename, "", "sidecar exists")

    if source_url:
        vid = parse_yt_id(source_url)
        if not vid:
            return ("fail", basename, "", f"bad URL: {source_url}")
        if dry:
            return ("dryrun", basename, "", f"would fetch thumb {vid}")
        if yt_thumb_by_id(vid, sidecar):
            return ("done", basename, "", f"override ← {vid}")
        return ("fail", basename, "", "download failed")

    # Auto path
    entry = cache.get(basename)
    if entry and not force_fetch and entry.get("id"):
        vid = entry["id"]
        title = entry.get("title", "")
        score = entry.get("score", 0)
        if dry:
            return ("dryrun", basename, f"{score:.2f}", f"cached → {title}")
        if yt_thumb_by_id(vid, sidecar):
            return ("done", basename, f"{score:.2f}", f"← {title}")
        return ("fail", basename, f"{score:.2f}", "thumb download failed")

    results, err = search_backend(stem, n=1)
    if err or not results:
        return ("miss", basename, "", err or "no result")

    r = results[0]
    score = similarity(stem, r["title"])
    cache[basename] = {
        "id": r["id"], "title": r["title"],
        "score": round(score, 3),
        "fetched_at": int(time.time()),
    }
    if dry:
        return ("dryrun", basename, f"{score:.2f}", f"→ {r['title']}")

    if yt_thumb_by_id(r["id"], sidecar):
        tag = "done" if score >= 0.75 else "lowconf"
        return (tag, basename, f"{score:.2f}", f"← {r['title']}")
    return ("fail", basename, f"{score:.2f}", "download failed")


def _scan_media(root):
    return [str(p) for p in Path(root).rglob("*")
            if p.is_file() and p.suffix.lower() in MEDIA_EXT]


def action_download_thumb(root, positional, mods):
    dry = mods["dry"]
    force_fetch = mods["force_fetch"]
    jobs = mods.get("jobs") or 3
    override = mods.get("override")  # (colon_bool, expr) or None
    url_arg = positional[0] if positional else None

    # ── Override mode ─────────────────────────────────────────────
    if override is not None:
        colon, expr = override
        if not expr:
            log("[!] empty --override pattern", C.R); return 1

        try:
            pos, neg = parse_pattern(expr)
            pos_rx, neg_rx = compile_pattern(pos, neg)
        except ValueError as e:
            log(f"[!] {e}", C.R); return 1

        if colon:
            pos_rx, neg_rx = neg_rx, pos_rx

        files = sorted(_scan_media(root))
        matched = [f for f in files if matches(os.path.basename(f), pos_rx, neg_rx)]

        dbg(f"pattern pos={pos} neg={neg} colon={colon}")
        log(f"[*] pattern matches {len(matched)} file(s):", C.B)
        for i, f in enumerate(matched, 1):
            log(f"  {i}. {os.path.basename(f)}", C.D)

        if not url_arg:
            return 0  # preview only

        urls = [u.strip() for u in url_arg.split(",") if u.strip()]
        if len(urls) == 1:
            urls = urls * len(matched)
        elif len(urls) < len(matched):
            log(f"[!] {len(matched)} files, {len(urls)} URLs — applying first {len(urls)}",
                C.Y)
        elif len(urls) > len(matched):
            log(f"[!] more URLs than files ({len(urls)} > {len(matched)})", C.R)
            return 1

        ok = 0
        for f, u in zip(matched, urls):
            status, name, _info, msg = _thumb_fetch_one(
                f, root, {}, True, dry, source_url=u)
            tag = {"done": f"{C.G}✔{C.X}", "dryrun": f"{C.B}~{C.X}",
                   "fail": f"{C.R}✘{C.X}"}.get(status, status)
            log(f"  {tag} {name}  ({msg})")
            if status in ("done", "dryrun"): ok += 1
        log(f"\n{C.G}done: {ok}/{len(matched)}{C.X}")
        return 0 if ok == len(matched) else 2

    # ── Auto mode ─────────────────────────────────────────────────
    files = _scan_media(root)
    if not files:
        log("[!] no media files", C.Y); return 0

    cache = load_cache(root)
    log(f"[*] {len(files)} files  jobs={jobs}  force_fetch={force_fetch}  dry={dry}", C.B)

    counts = {"done":0, "lowconf":0, "skip":0, "miss":0, "fail":0, "dryrun":0}
    low = []
    with ThreadPoolExecutor(max_workers=jobs) as ex:
        futs = {ex.submit(_thumb_fetch_one, fp, root, cache, force_fetch, dry): fp
                for fp in files}
        for i, fut in enumerate(as_completed(futs), 1):
            status, name, info, msg = fut.result()
            counts[status] = counts.get(status, 0) + 1
            tag = {"done":f"{C.G}✔{C.X}", "lowconf":f"{C.Y}⚠{C.X}",
                   "skip":f"{C.D}·{C.X}", "miss":f"{C.R}✘{C.X}",
                   "fail":f"{C.R}!{C.X}", "dryrun":f"{C.B}~{C.X}"}[status]
            extra = f"[{info}] " if info else ""
            log(f"[{i}/{len(files)}] {tag} {extra}{name}  {msg}")
            if status == "lowconf": low.append((name, info, msg))

    if not dry: save_cache(root, cache)

    log("")
    log("── SUMMARY ─────────────────", C.B)
    log(f"  matched        : {counts['done']}",    C.G)
    log(f"  low-confidence : {counts['lowconf']}", C.Y)
    log(f"  skipped        : {counts['skip']}",    C.D)
    log(f"  no result      : {counts['miss']}",    C.R)
    log(f"  failed         : {counts['fail']}",    C.R)
    if dry: log(f"  dry-run        : {counts['dryrun']}", C.B)
    if low:
        log(f"\n{C.Y}[!] {len(low)} low-confidence — verify:{C.X}")
        for n, s, m in low:
            log(f"    [{s}] {n}\n           {m}", C.D)
    return 0


# ═══════════════════════════════════════════════════════════════════
# ACTION: embed-thumb
# ═══════════════════════════════════════════════════════════════════
def _find_cover(fp, fallback):
    p = Path(fp)
    stem = p.stem
    for ext in COVER_EXTS:
        cand = p.parent / (stem + ext)
        if cand.exists(): return str(cand)
    for name in COVER_NAMES:
        for ext in COVER_EXTS:
            cand = p.parent / (name + ext)
            if cand.exists(): return str(cand)
    if fallback and os.path.exists(fallback): return fallback
    return None


def _embed_cover(src, cover, dst, container):
    if container == "mp4":
        cmd = [
            "ffmpeg", "-y", "-hide_banner", "-loglevel", "error",
            "-i", src, "-i", cover,
            "-map", "0", "-map", "1",
            "-c", "copy", "-c:v:1", "mjpeg",
            "-disposition:v:1", "attached_pic",
            "-metadata:s:v:1", "title=Album cover",
            "-metadata:s:v:1", "comment=Cover (front)",
            "-f", "mp4", dst,
        ]
    else:
        cmd = [
            "ffmpeg", "-y", "-hide_banner", "-loglevel", "error",
            "-i", src, "-i", cover,
            "-map", "0:a", "-map", "1:v",
            "-c", "copy", "-id3v2_version", "3",
            "-metadata:s:v", "title=Album cover",
            "-metadata:s:v", "comment=Cover (front)",
            dst,
        ]
    try:
        r = run_cmd(cmd, capture_output=True, text=True, timeout=300)
    except subprocess.TimeoutExpired:
        return False, "ffmpeg timeout"
    if r.returncode != 0:
        lines = (r.stderr or "").strip().splitlines()
        return False, (lines[-1][:200] if lines else "ffmpeg failed")
    return True, "ok"


def _embed_one(fp, fallback, force, dry):
    p = Path(fp)
    name = p.name
    container = "mp3" if p.suffix.lower() == ".mp3" else "mp4"

    if not force and has_attached_pic(fp):
        return ("skip", name, "already has cover")
    cover = _find_cover(fp, fallback)
    if not cover:
        return ("nocover", name, "no cover")
    if dry:
        return ("dryrun", name, f"would embed {os.path.basename(cover)}")

    cover = ensure_jpeg(cover)
    tmp = str(p.parent / (p.stem + ".tmp" + p.suffix))
    try:
        ok, msg = _embed_cover(fp, cover, tmp, container)
        if not ok:
            if os.path.exists(tmp):
                try: os.remove(tmp)
                except OSError: pass
            return ("fail", name, msg)
        try:
            st = os.stat(fp)
            os.utime(tmp, (st.st_atime, st.st_mtime))
            shutil.copymode(fp, tmp)
        except OSError:
            pass
        os.replace(tmp, fp)
        return ("done", name, f"embedded {os.path.basename(cover)}")
    except Exception as e:
        if os.path.exists(tmp):
            try: os.remove(tmp)
            except OSError: pass
        return ("fail", name, f"{type(e).__name__}: {e}")


def action_embed_thumb(root, positional, mods):
    dry = mods["dry"]
    force = mods["force"]
    fallback = mods.get("fallback")
    jobs = mods.get("jobs") or 2

    files = _scan_media(root)
    if not files:
        log("[!] no media files", C.Y); return 0

    log(f"[*] {len(files)} files  jobs={jobs}  force={force}  dry={dry}", C.B)
    counts = {"done":0, "skip":0, "nocover":0, "fail":0, "dryrun":0}
    with ThreadPoolExecutor(max_workers=jobs) as ex:
        futs = {ex.submit(_embed_one, fp, fallback, force, dry): fp for fp in files}
        for i, fut in enumerate(as_completed(futs), 1):
            status, name, msg = fut.result()
            counts[status] = counts.get(status, 0) + 1
            tag = {"done":f"{C.G}✔{C.X}", "skip":f"{C.D}·{C.X}",
                   "nocover":f"{C.Y}?{C.X}", "fail":f"{C.R}✘{C.X}",
                   "dryrun":f"{C.B}~{C.X}"}[status]
            log(f"[{i}/{len(files)}] {tag} {name}  ({msg})")

    log("")
    log("── SUMMARY ─────────────────", C.B)
    log(f"  embedded : {counts['done']}",    C.G)
    log(f"  skipped  : {counts['skip']}",    C.D)
    log(f"  no cover : {counts['nocover']}", C.Y)
    log(f"  failed   : {counts['fail']}",    C.R)
    if dry: log(f"  dry-run  : {counts['dryrun']}", C.B)
    return 0


# ═══════════════════════════════════════════════════════════════════
# ACTION: search (standalone)
# ═══════════════════════════════════════════════════════════════════
def action_search(root, positional, mods):
    dry = mods["dry"]
    query = positional[0] if positional else None

    pick = interactive_search(query)
    if not pick:
        return 0

    log(f"[*] picked: {pick['title']} [{pick['id']}]", C.G)
    print()
    print("  1. download video  (thumb auto-embedded)")
    print("  2. download thumbnail  (save as sidecar for a file pattern)")
    print("  [q] cancel")
    try:
        choice = input("> ").strip().lower()
    except (EOFError, KeyboardInterrupt):
        print(); return 0

    url = f"https://youtu.be/{pick['id']}"

    if choice == "1":
        ok = download_video(url, root, dry=dry)
        return 0 if ok else 2

    if choice == "2":
        try:
            pattern = input("file pattern (blank = save loose as video title): ").strip()
        except (EOFError, KeyboardInterrupt):
            print(); return 0

        if not pattern:
            # Loose save
            safe = re.sub(r"[\\/:*?\"<>|]", "_", pick["title"])[:120]
            dst = os.path.join(root, safe + ".jpg")
            if dry:
                log(f"{C.B}would save {dst}{C.X}"); return 0
            if yt_thumb_by_id(pick["id"], dst):
                log(f"{C.G}saved {dst}{C.X}"); return 0
            log(f"{C.R}download failed{C.X}"); return 2

        try:
            pos, neg = parse_pattern(pattern)
            pos_rx, neg_rx = compile_pattern(pos, neg)
        except ValueError as e:
            log(f"[!] {e}", C.R); return 1

        files = sorted(_scan_media(root))
        matched = [f for f in files if matches(os.path.basename(f), pos_rx, neg_rx)]
        log(f"[*] pattern matches {len(matched)} file(s)", C.B)

        if dry:
            for f in matched:
                log(f"  would write sidecar for {os.path.basename(f)}", C.B)
            return 0

        ok = 0
        for f in matched:
            sidecar = str(Path(f).with_suffix(".jpg"))
            if yt_thumb_by_id(pick["id"], sidecar):
                log(f"  {C.G}✔{C.X} {os.path.basename(sidecar)}"); ok += 1
            else:
                log(f"  {C.R}✘{C.X} {os.path.basename(f)}")
        log(f"\n{C.G}done: {ok}/{len(matched)}{C.X}")
        return 0 if ok == len(matched) else 2

    return 0


# ═══════════════════════════════════════════════════════════════════
# USAGE / HELP
# ═══════════════════════════════════════════════════════════════════
FUNCTIONS = {"download", "download-thumb", "embed-thumb", "search"}

HELP_TEXT = f"""{C.BOLD}music.py{C.X} {__version__} — unified YouTube music pipeline

{C.BOLD}USAGE{C.X}
  python music.py <root> <function> [args...] [modifiers]
  python music.py --help
  python music.py --version

  <root>      Path to scan. Pass "" for current working directory.

{C.BOLD}FUNCTIONS{C.X}
  download [url_or_query]
      With URL      → yt-dlp downloads video (<=1080p mp4),
                      thumbnail auto-embedded.
      With text     → interactive YouTube search, then download.
      No arg        → Y/N gate, then interactive search.

  download-thumb
      Auto-scan root for media files, ytsearch1 per file,
      save thumbnail as <basename>.jpg sidecar.
      With --override=<pattern> [urls] → pattern-based override mode.

  embed-thumb
      Mux sidecar .jpgs into media containers as attached_pic streams.

  search [query]
      Interactive YouTube picker, then submenu:
        1) download video   2) download thumbnail (as sidecar)

{C.BOLD}MODIFIERS{C.X}
  --dry                  Print only. No writes, no downloads.
  --force                (embed-thumb)     Re-embed even if attached_pic exists.
  --force-fetch          (download-thumb)  Re-download sidecars even if present.
  --fallback PATH        (embed-thumb)     Global cover if no sidecar found.
  -j N                   Parallel workers (default 3 for fetch, 2 for embed).
  --debug                Verbose internals.
  -x                     Trace subprocess + HTTP calls.
  --skip-deps            Skip yt-dlp/ffmpeg dependency check.

{C.BOLD}OVERRIDE MODE{C.X}   (only for download-thumb)
  --override=PATTERN              Preview sorted matches, exit.
  --override=PATTERN  "URL"       All matches get this thumbnail.
  --override=PATTERN  "U1,U2"     Positional map to sorted matches.
  --override:PATTERN ...          Same, but negated (grep -v semantics).

  Pattern language (case-insensitive):
    A\\|B          A OR B
    A\\/B          A but NOT B
    A/\\B          NOT A but B
    A\\|B\\/C      (A OR B) but NOT C
    terms may contain regex: ^ $ . * [ ] etc.

{C.BOLD}EXAMPLES{C.X}
  # Download video
  python music.py /sdcard/Music download "https://youtu.be/qq-RGFyaq0U"
  python music.py /sdcard/Music download "funk sereno"

  # Thumbnails
  python music.py /sdcard/Music download-thumb
  python music.py /sdcard/Music download-thumb --force-fetch -j 4
  python music.py /sdcard/Music download-thumb --override="Vindata"
  python music.py /sdcard/Music download-thumb --override="Vindata" "https://youtu.be/xxx"
  python music.py /sdcard/Music download-thumb --override:"SERENO" "https://youtu.be/xxx"

  # Embed
  python music.py /sdcard/Music embed-thumb
  python music.py /sdcard/Music embed-thumb --force

  # Search standalone
  python music.py /sdcard/Music search "funk sereno"

{C.BOLD}FILES CREATED IN ROOT{C.X}
  {CACHE_NAME}   ytsearch result cache (keyed by filename)

{C.BOLD}NOTES{C.X}
  - download auto-embeds thumbs. No sidecar written.
  - download-thumb writes sidecars. Never embeds.
  - embed-thumb is a separate explicit step.
  - Non-JPEG bytes (WebP, PNG) are transcoded in place everywhere.
  - Video format: b[height<=1080][ext=mp4] (flat, no separate mux).
"""


def print_help():
    print(HELP_TEXT)


def usage():
    log(f"{C.BOLD}Usage:{C.X} python music.py <root> <function> [args] [modifiers]")
    log(f"  python music.py --help")
    log(f"  functions: {', '.join(sorted(FUNCTIONS))}")
    log(f"  root: \"\" for cwd")
    log(f"  modifiers: --dry --force --force-fetch --fallback PATH -j N --debug -x")


# ═══════════════════════════════════════════════════════════════════
# ARG PARSING
# ═══════════════════════════════════════════════════════════════════
def parse_args(rest):
    mods = {"dry": False, "force": False, "force_fetch": False,
            "debug": False, "trace": False, "jobs": None,
            "fallback": None, "override": None, "skip_deps": False}
    positional = []
    i = 0
    while i < len(rest):
        a = rest[i]
        if a == "--dry": mods["dry"] = True
        elif a == "--force": mods["force"] = True
        elif a == "--force-fetch": mods["force_fetch"] = True
        elif a == "--debug": mods["debug"] = True
        elif a == "-x": mods["trace"] = True
        elif a == "--skip-deps": mods["skip_deps"] = True
        elif a == "-j" and i + 1 < len(rest):
            i += 1
            try: mods["jobs"] = int(rest[i])
            except ValueError: pass
        elif a == "--fallback" and i + 1 < len(rest):
            i += 1
            mods["fallback"] = rest[i]
        elif a.startswith("--override="):
            mods["override"] = (False, a[11:])
        elif a.startswith("--override:"):
            mods["override"] = (True, a[11:])
        else:
            positional.append(a)
        i += 1
    return mods, positional


# ═══════════════════════════════════════════════════════════════════
# MAIN
# ═══════════════════════════════════════════════════════════════════
def main():
    global TRACE, DEBUG
    argv = sys.argv[1:]

    # ── Top-level flags that don't need root/function ─────────────
    if not argv or argv[0] in ("-h", "--help", "help"):
        print_help()
        return 0 if argv else 1
    if argv[0] in ("-V", "--version", "version"):
        print(f"music.py {__version__}")
        return 0

    if len(argv) < 2:
        usage(); return 1

    root = argv[0] or os.getcwd()
    func = argv[1]
    rest = argv[2:]

    if func not in FUNCTIONS:
        log(f"[!] unknown function: {func}", C.R)
        usage(); return 1
    if not os.path.isdir(root):
        log(f"[!] root not a directory: {root}", C.R); return 1

    mods, positional = parse_args(rest)
    TRACE = mods["trace"]
    DEBUG = mods["debug"]

    if not mods["skip_deps"]:
        if not check_deps():
            return 1

    if func == "download":
        return action_download(root, positional, mods)
    if func == "download-thumb":
        return action_download_thumb(root, positional, mods)
    if func == "embed-thumb":
        return action_embed_thumb(root, positional, mods)
    if func == "search":
        return action_search(root, positional, mods)
    return 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        print(f"\n{C.Y}^C aborted{C.X}", file=sys.stderr)
        sys.exit(130)

