#!/usr/bin/env python3
"""
सेक्सी सहाय — Video Bot  (Telethon / MTProto edition)

Owner-only Telegram bot: send a video link in DM, the bot downloads the video
and posts it (no caption by default) to your channel.

* Uploads up to ~2 GB (MTProto, not the 50 MB Bot-API limit)
* Direct links, page links (yt-dlp), and a built-in page scraper fallback
* Live download / convert / upload progress with speed + ETA
* Queue, pause/resume, cancel, auto-retry, crash recovery
* Duplicate detection by URL and by file fingerprint
* Everything is in this one file.
"""
from __future__ import annotations

import asyncio
import csv
import hashlib
import html
import ipaddress
import json
import logging
import os
import re
import shutil
import signal
import sqlite3
import sys
import threading
import time
from datetime import datetime
from urllib.parse import parse_qsl, unquote, urlencode, urljoin, urlparse, urlunparse

import aiohttp
from aiohttp import web
from dotenv import load_dotenv
from telethon import Button, TelegramClient, errors, events
from telethon.tl.types import DocumentAttributeVideo

load_dotenv()

# ============================================================ configuration
def env_int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)))
    except ValueError:
        return default


BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
API_ID = env_int("API_ID", 0)
API_HASH = os.getenv("API_HASH", "").strip()
OWNER_ID = env_int("OWNER_ID", 8215455394)
DEFAULT_CHANNEL = os.getenv("CHANNEL_ID", "@indiansexvedioss").strip()

DATA_DIR = os.getenv("DATA_DIR", "./data")
DL_DIR = os.path.join(DATA_DIR, "downloads")
DB_PATH = os.path.join(DATA_DIR, "bot.db")
SESSION_PATH = os.path.join(DATA_DIR, "bot")
COOKIES_PATH = os.path.join(DATA_DIR, "cookies.txt")

MAX_FILE_MB = env_int("MAX_FILE_MB", 1990)
MAX_BYTES = MAX_FILE_MB * 1024 * 1024
MAX_CONCURRENT = max(1, env_int("MAX_CONCURRENT", 1))
MAX_RETRIES = max(1, env_int("MAX_RETRIES", 3))
QUEUE_MAX = max(1, env_int("QUEUE_MAX", 200))
PROGRESS_INTERVAL = max(2, env_int("PROGRESS_INTERVAL", 3))
REMUX_SKIP_BYTES = 1200 * 1024 * 1024  # skip faststart remux for huge ready mp4s

PORT = env_int("PORT", 0)  # Render web services set this
SELF_URL = os.getenv("RENDER_EXTERNAL_URL", "").rstrip("/")

BOT_NAME = "सेक्सी सहाय"
START_TIME = time.time()
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/124.0 Safari/537.36")
VIDEO_EXT = {".mp4", ".mkv", ".webm", ".mov", ".m4v", ".avi", ".ts", ".flv", ".wmv", ".3gp"}
BAD_EXT = {".jpg", ".jpeg", ".png", ".gif", ".webp", ".svg", ".js", ".css", ".html", ".php", ".vtt", ".srt"}
URL_RE = re.compile(r"https?://[^\s<>\"']+", re.I)

logging.basicConfig(format="%(asctime)s [%(levelname)s] %(name)s: %(message)s", level=logging.INFO)
log = logging.getLogger("bot")
logging.getLogger("telethon").setLevel(logging.WARNING)

# runtime globals (created in main())
client: TelegramClient = None  # type: ignore
QUEUE: asyncio.Queue = None  # type: ignore
RUN: asyncio.Event = None  # type: ignore
db: "DB" = None  # type: ignore
JOBS: dict[int, "Job"] = {}
CH_CACHE: dict[str, object] = {}


# ================================================================== helpers
class BotError(Exception):
    def __init__(self, msg: str, fatal: bool = False):
        super().__init__(msg)
        self.fatal = fatal


class Duplicate(Exception):
    def __init__(self, row):
        super().__init__("duplicate")
        self.row = row


def esc(s) -> str:
    return html.escape(str(s), quote=False)


def trunc(s, n: int) -> str:
    s = str(s)
    return s if len(s) <= n else s[: n - 1] + "…"


def human(n) -> str:
    n = float(n or 0)
    if n < 1024:
        return f"{int(n)} B"
    for u in ("KB", "MB", "GB"):
        n /= 1024
        if n < 1024:
            return f"{n:.1f} {u}"
    return f"{n / 1024:.1f} TB"


def fmt_time(s) -> str:
    if s is None or s != s or s < 0:
        return "--:--"
    s = int(s)
    h, r = divmod(s, 3600)
    m, sec = divmod(r, 60)
    return f"{h}:{m:02d}:{sec:02d}" if h else f"{m:02d}:{sec:02d}"


def bar(p: float, w: int = 14) -> str:
    f = max(0, min(w, int(round(w * p / 100))))
    return "▰" * f + "▱" * (w - f)


def ts(t) -> str:
    return datetime.fromtimestamp(float(t)).strftime("%d %b %H:%M") if t else "-"


_TRACK = re.compile(r"^(utm_|fbclid|gclid|ref$|ref_)", re.I)


def normalize_url(url: str) -> str:
    p = urlparse(url.strip())
    q = [(k, v) for k, v in parse_qsl(p.query, keep_blank_values=True) if not _TRACK.match(k)]
    path = p.path.rstrip("/") or "/"
    return urlunparse((p.scheme.lower(), p.netloc.lower(), path, "", urlencode(q), ""))


def url_hash(url: str) -> str:
    return hashlib.sha256(normalize_url(url).encode()).hexdigest()


def validate_url(url: str) -> str | None:
    p = urlparse(url)
    if p.scheme not in ("http", "https") or not p.hostname:
        return "URL must start with http:// or https://"
    host = p.hostname.lower()
    if host == "localhost" or host.endswith((".local", ".internal")):
        return "Local addresses are blocked."
    try:
        ip = ipaddress.ip_address(host)
        if ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_reserved:
            return "Private IP addresses are blocked."
    except ValueError:
        pass
    return None


def safe_name(title: str) -> str:
    s = re.sub(r"[^\w\- ]+", "", title or "", flags=re.UNICODE).strip()
    return (s[:60] or "video").strip()


def fingerprint(path: str) -> str:
    size = os.path.getsize(path)
    h = hashlib.sha256(str(size).encode())
    with open(path, "rb") as f:
        h.update(f.read(1 << 20))
        if size > (2 << 20):
            f.seek(-(1 << 20), 2)
            h.update(f.read(1 << 20))
    return h.hexdigest()


def clean_partial(workdir: str):
    """Remove leftovers (dl.*) so a retry / fallback never resumes a corrupt file."""
    try:
        for n in os.listdir(workdir):
            if n.startswith("dl."):
                try:
                    os.remove(os.path.join(workdir, n))
                except OSError:
                    pass
    except OSError:
        pass


def check_disk(needed: int = 0):
    free = shutil.disk_usage(DL_DIR).free
    need = int(needed * 2.2) + 100 * 1024 * 1024 if needed else 500 * 1024 * 1024
    if free < need:
        raise BotError(f"Not enough disk space (free {human(free)}, need ~{human(need)}). "
                       f"Use /cleanup or enlarge the Render disk.", fatal=True)


def post_link(ent, post_id) -> str | None:
    if not post_id:
        return None
    uname = getattr(ent, "username", None)
    if uname:
        return f"https://t.me/{uname}/{post_id}"
    cid = getattr(ent, "id", None)
    return f"https://t.me/c/{cid}/{post_id}" if cid else None


# ================================================================ database
class DB:
    def __init__(self, path: str):
        self.con = sqlite3.connect(path, check_same_thread=False)
        self.con.row_factory = sqlite3.Row
        self.lock = threading.Lock()
        with self.lock:
            self.con.execute("PRAGMA journal_mode=WAL")
            self.con.executescript("""
                CREATE TABLE IF NOT EXISTS jobs(
                    id INTEGER PRIMARY KEY AUTOINCREMENT, url TEXT, status TEXT,
                    attempts INTEGER DEFAULT 0, error TEXT, force INTEGER DEFAULT 0,
                    chat_id INTEGER, msg_id INTEGER, title TEXT, size INTEGER,
                    post_id INTEGER, created_at REAL, finished_at REAL);
                CREATE TABLE IF NOT EXISTS videos(
                    url_hash TEXT PRIMARY KEY, url TEXT, job_id INTEGER, post_id INTEGER,
                    channel TEXT, size INTEGER, fp TEXT, title TEXT, duration REAL,
                    created_at REAL);
                CREATE INDEX IF NOT EXISTS idx_fp ON videos(fp);
                CREATE TABLE IF NOT EXISTS kv(key TEXT PRIMARY KEY, value TEXT);
                CREATE TABLE IF NOT EXISTS stats(key TEXT PRIMARY KEY, value INTEGER DEFAULT 0);
                CREATE TABLE IF NOT EXISTS saves(
                    id INTEGER PRIMARY KEY AUTOINCREMENT, url TEXT, url_hash TEXT UNIQUE,
                    title TEXT, status TEXT DEFAULT 'saved', created_at REAL, sent_at REAL,
                    job_id INTEGER);
            """)
            self.con.commit()

    def q(self, sql: str, args=()):
        with self.lock:
            cur = self.con.execute(sql, args)
            rows = cur.fetchall()
            self.con.commit()
            return rows

    def one(self, sql: str, args=()):
        rows = self.q(sql, args)
        return rows[0] if rows else None

    def x(self, sql: str, args=()) -> int:
        with self.lock:
            cur = self.con.execute(sql, args)
            self.con.commit()
            return cur.lastrowid


def S(key: str, default: str = "") -> str:
    r = db.one("SELECT value FROM kv WHERE key=?", (key,))
    return r["value"] if r else default


def set_S(key: str, value: str):
    db.x("INSERT OR REPLACE INTO kv(key,value) VALUES(?,?)", (key, value))


def bump(key: str, n: int = 1):
    db.x("INSERT OR IGNORE INTO stats(key,value) VALUES(?,0)", (key,))
    db.x("UPDATE stats SET value=value+? WHERE key=?", (n, key))


def stat(key: str) -> int:
    r = db.one("SELECT value FROM stats WHERE key=?", (key,))
    return int(r["value"]) if r else 0


# ====================================================================== jobs
class Prog:
    def __init__(self):
        self.stage = "queued"
        self.unit = "bytes"
        self.done = 0.0
        self.total = 0.0
        self.speed = 0.0
        self.eta = None
        self.title = ""

    def begin(self, stage: str, unit: str = "bytes", total: float = 0):
        self.stage, self.unit = stage, unit
        self.done, self.total, self.speed, self.eta = 0.0, total, 0.0, None

    @property
    def pct(self) -> float:
        return max(0.0, min(100.0, self.done / self.total * 100)) if self.total else 0.0


class Job:
    def __init__(self, jid: int, url: str, chat_id: int, msg_id: int, force: bool = False):
        self.id, self.url, self.chat_id, self.msg_id, self.force = jid, url, chat_id, msg_id, force
        self.status = "queued"
        self.attempts = 0
        self.cancel = False
        self.task: asyncio.Task | None = None
        self.prog = Prog()
        self.started = time.monotonic()
        self.title = ""
        self.size = 0
        self.post_id = None
        self.error = ""


def db_job(job: Job, finished: bool = False):
    db.x("UPDATE jobs SET status=?,attempts=?,error=?,force=?,title=?,size=?,post_id=?,"
         "finished_at=COALESCE(?,finished_at) WHERE id=?",
         (job.status, job.attempts, job.error, int(job.force), job.title, job.size,
          job.post_id, time.time() if finished else None, job.id))


def get_job(jid: int) -> Job | None:
    j = JOBS.get(jid)
    if j:
        return j
    r = db.one("SELECT * FROM jobs WHERE id=?", (jid,))
    if not r:
        return None
    j = Job(r["id"], r["url"], r["chat_id"], r["msg_id"], bool(r["force"]))
    j.status, j.attempts, j.title = r["status"], r["attempts"] or 0, r["title"] or ""
    j.post_id, j.size, j.error = r["post_id"], r["size"] or 0, r["error"] or ""
    JOBS[jid] = j
    return j


def prune_jobs():
    if len(JOBS) > 300:
        done = sorted(j.id for j in JOBS.values()
                      if j.status in ("done", "failed", "cancelled", "duplicate"))
        for jid in done[: len(JOBS) - 250]:
            JOBS.pop(jid, None)


def queued_jobs() -> list[Job]:
    return sorted((j for j in JOBS.values() if j.status == "queued" and not j.cancel),
                  key=lambda j: j.id)


def active_jobs() -> list[Job]:
    return sorted((j for j in JOBS.values() if j.status in ("running", "retrying")),
                  key=lambda j: j.id)


# ============================================================ message editing
async def safe_edit(chat_id: int, msg_id: int, text: str, buttons=None):
    try:
        await client.edit_message(chat_id, msg_id, text, buttons=buttons,
                                  parse_mode="html", link_preview=False)
    except errors.MessageNotModifiedError:
        pass
    except errors.FloodWaitError as e:
        log.warning("edit flood wait %ss (skipped)", e.seconds)
    except Exception as e:  # message deleted, etc.
        log.debug("edit failed: %s", e)


async def set_status(job: Job, text: str, buttons=None):
    await safe_edit(job.chat_id, job.msg_id, text, buttons)


STAGE_LABEL = {
    "queued": "⏳ QUEUED", "resolve": "🔎 RESOLVING LINK", "download": "⬇️ DOWNLOADING",
    "process": "🛠 PREPARING VIDEO", "upload": "⬆️ UPLOADING",
}


def render_progress(job: Job) -> str:
    p = job.prog
    L = [f"<b>{STAGE_LABEL.get(p.stage, p.stage)}</b>   <code>#{job.id}</code>"]
    title = p.title or job.title
    if title:
        L.append(f"🎞 <i>{esc(trunc(title, 46))}</i>")
    L.append("")
    if p.total > 0:
        L.append(f"<code>{bar(p.pct)}</code>  <b>{p.pct:.1f}%</b>")
        if p.unit == "bytes":
            L.append(f"📦 <code>{human(p.done)} / {human(p.total)}</code>")
        else:
            L.append(f"🕒 <code>{fmt_time(p.done)} / {fmt_time(p.total)}</code>")
    elif p.stage == "download":
        L.append(f"📦 <code>{human(p.done)}</code>  (size unknown)")
    else:
        L.append(f"<code>{bar(0)}</code>  …")
    if p.speed > 0:
        sp = f"{human(p.speed)}/s" if p.unit == "bytes" else f"{p.speed:.1f}× realtime"
        L.append(f"⚡ <code>{sp}</code>   ⏳ ETA <code>{fmt_time(p.eta)}</code>")
    L.append(f"⏱ <code>{fmt_time(time.monotonic() - job.started)}</code>   "
             f"🔁 Try {job.attempts}/{MAX_RETRIES}")
    return "\n".join(L)


def cancel_btn(job: Job):
    return [[Button.inline("❌ Cancel", f"cancel:{job.id}")]]


async def ticker_loop(job: Job):
    last_done, last_t = 0.0, time.monotonic()
    while True:
        await asyncio.sleep(PROGRESS_INTERVAL)
        p, now = job.prog, time.monotonic()
        dt, delta = now - last_t, p.done - last_done
        inst = delta / dt if dt > 0 and delta >= 0 else 0.0
        p.speed = inst if p.speed == 0 else 0.6 * p.speed + 0.4 * inst
        last_done, last_t = p.done, now
        p.eta = (p.total - p.done) / p.speed if p.speed > 0 and p.total > 0 else None
        await set_status(job, render_progress(job), cancel_btn(job))


# =========================================================== channel access
def parse_channel(s: str):
    s = s.strip()
    m = re.match(r"(?:https?://)?t\.me/([A-Za-z0-9_]+)", s)
    if m:
        s = "@" + m.group(1)
    if re.fullmatch(r"-?\d+", s):
        return int(s)
    return s if s.startswith("@") else "@" + s


async def get_channel():
    raw = S("channel", DEFAULT_CHANNEL)
    ent = CH_CACHE.get(raw)
    if ent:
        return ent
    try:
        ent = await client.get_entity(parse_channel(raw))
    except Exception as e:
        raise BotError(f"Cannot access channel {raw}: {e}. Is the bot an admin there?", fatal=True)
    CH_CACHE[raw] = ent
    return ent


# ================================================================== download
def _ext_from(url: str, ctype: str = "") -> str:
    ext = os.path.splitext(urlparse(url).path.lower())[1]
    if ext in VIDEO_EXT:
        return ext
    for k, v in (("webm", ".webm"), ("matroska", ".mkv"), ("quicktime", ".mov"), ("mp4", ".mp4")):
        if k in ctype:
            return v
    return ".mp4"


async def dl_direct(job: Job, url: str, workdir: str, referer: str | None = None):
    prog = job.prog
    clean_partial(workdir)
    prog.begin("download")
    headers = {"User-Agent": UA, "Accept": "*/*"}
    if referer:
        rp = urlparse(referer)
        headers["Referer"] = referer
        headers["Origin"] = f"{rp.scheme}://{rp.netloc}"
    timeout = aiohttp.ClientTimeout(total=None, sock_connect=30, sock_read=90)
    path = ""
    try:
        async with aiohttp.ClientSession(timeout=timeout, headers=headers) as s:
            async with s.get(url, allow_redirects=True) as r:
                if r.status not in (200, 206):
                    raise BotError(f"HTTP {r.status}")
                ctype = r.headers.get("Content-Type", "").lower()
                if any(k in ctype for k in ("text/", "json", "mpegurl", "xml")):
                    raise BotError(f"Server returned '{ctype.split(';')[0]}', not a video file")
                total = int(r.headers.get("Content-Length") or 0)
                if total > MAX_BYTES:
                    raise BotError(f"File too large ({human(total)} > {MAX_FILE_MB} MB)", fatal=True)
                check_disk(total)
                path = os.path.join(workdir, "dl" + _ext_from(str(r.url), ctype))
                prog.total = float(total)
                prog.title = job.title or os.path.basename(urlparse(url).path) or "video"
                done = 0
                with open(path, "wb") as f:
                    async for chunk in r.content.iter_chunked(1 << 20):
                        await asyncio.to_thread(f.write, chunk)
                        done += len(chunk)
                        prog.done = float(done)
                        if done > MAX_BYTES:
                            raise BotError(f"File exceeds {MAX_FILE_MB} MB limit", fatal=True)
    except (aiohttp.ClientError, asyncio.TimeoutError) as e:
        raise BotError(f"Download error: {e or type(e).__name__}")
    if not os.path.exists(path) or os.path.getsize(path) < 10_000:
        raise BotError("Downloaded file is too small — not a real video")
    return path, prog.title


def ytdlp_impersonation() -> dict:
    """Browser impersonation (needs curl-cffi) to pass basic Cloudflare checks."""
    try:
        import curl_cffi  # noqa: F401
        from yt_dlp.networking.impersonate import ImpersonateTarget
    except Exception:
        return {}
    return {"impersonate": ImpersonateTarget("chrome"),
            "extractor_args": {"generic": {"impersonate": [""]}}}


async def dl_ytdlp(job: Job, url: str, workdir: str, referer: str | None = None):
    import yt_dlp  # imported lazily so /updateytdlp takes effect after restart
    prog = job.prog
    clean_partial(workdir)
    prog.begin("resolve")
    q = S("quality", "best")
    if q == "best":
        fmt = "bv*+ba/b"
    else:
        fmt = f"bv*[height<={q}]+ba/b[height<={q}]/b"

    def hook(d):
        if job.cancel:
            raise yt_dlp.utils.DownloadCancelled()
        if d.get("status") == "downloading":
            prog.stage, prog.unit = "download", "bytes"
            prog.done = float(d.get("downloaded_bytes") or 0)
            prog.total = float(d.get("total_bytes") or d.get("total_bytes_estimate") or 0)
            t = (d.get("info_dict") or {}).get("title")
            if t:
                prog.title = t

    headers = {"User-Agent": UA}
    if referer:
        headers["Referer"] = referer
    opts = {
        "outtmpl": os.path.join(workdir, "dl.%(ext)s"),
        "format": fmt,
        "format_sort": ["vcodec:h264", "res", "acodec:aac"],
        "merge_output_format": "mp4",
        "noplaylist": True,
        "playlist_items": "1",
        "quiet": True,
        "no_warnings": True,
        "progress_hooks": [hook],
        "retries": 5,
        "fragment_retries": 5,
        "concurrent_fragment_downloads": 4,
        "max_filesize": MAX_BYTES,
        "http_headers": headers,
    }
    if os.path.exists(COOKIES_PATH):
        opts["cookiefile"] = COOKIES_PATH
    opts.update(ytdlp_impersonation())

    def run():
        with yt_dlp.YoutubeDL(opts) as ydl:
            info = ydl.extract_info(url, download=True)
            if info and info.get("entries"):
                info = next((e for e in info["entries"] if e), info)
            rd = (info or {}).get("requested_downloads")
            path = rd[0]["filepath"] if rd else ydl.prepare_filename(info)
            return path, (info or {}).get("title") or ""

    try:
        path, title = await asyncio.to_thread(run)
    except asyncio.CancelledError:
        raise
    except Exception as e:
        if job.cancel:
            raise asyncio.CancelledError()
        msg = re.sub(r"\x1b\[[0-9;]*m", "", str(e)).replace("ERROR: ", "")
        raise BotError(f"yt-dlp: {trunc(msg, 250)}")
    if not os.path.exists(path):
        raise BotError("yt-dlp finished but produced no file (maybe over the size limit)")
    if os.path.getsize(path) > MAX_BYTES:
        raise BotError(f"File too large ({human(os.path.getsize(path))})", fatal=True)
    return path, title


_CAND_PATTERNS = [
    (re.compile(r'<meta[^>]+property=["\']og:video(?::url|:secure_url)?["\'][^>]*content=["\']([^"\']+)', re.I), True),
    (re.compile(r'<meta[^>]+content=["\']([^"\']+)["\'][^>]+property=["\']og:video', re.I), True),
    (re.compile(r'<(?:source|video)[^>]+src=["\']([^"\']+)["\']', re.I), True),
    (re.compile(r'"contentUrl"\s*:\s*"([^"]+)"', re.I), True),
    (re.compile(r'(?:file|src|source|video_url|videoUrl|video_src|mp4|hls|url)["\']?\s*[:=]\s*["\']'
                r'([^"\']+\.(?:mp4|m3u8|webm|mov)[^"\']*)["\']', re.I), False),
    (re.compile(r'https?:(?:\\?/){2}[^\s"\'<>\\]+?\.(?:mp4|m3u8|webm|mov)(?:\?[^\s"\'<>]*)?', re.I), False),
]
_BAD_HINT = re.compile(r"preview|trailer|teaser|thumb|sprite|promo|/ads?/|banner", re.I)


def extract_candidates(page: str, base: str) -> list[str]:
    found: list[str] = []
    for rx, loose in _CAND_PATTERNS:
        for m in rx.finditer(page):
            u = m.group(1) if m.lastindex else m.group(0)
            u = html.unescape(u.replace("\\/", "/").replace("\\u0026", "&").replace("\\u002F", "/"))
            u = urljoin(base, u.strip())
            pu = urlparse(u)
            if pu.scheme not in ("http", "https"):
                continue
            ext = os.path.splitext(pu.path.lower())[1]
            if ext in BAD_EXT:
                continue
            if not loose and ext not in VIDEO_EXT and ext != ".m3u8":
                continue
            if u not in found:
                found.append(u)

    def score(u: str):
        low = u.lower()
        res = re.search(r"(\d{3,4})p", low)
        return (1 if _BAD_HINT.search(low) else 0,
                0 if ".mp4" in low else 1 if ".m3u8" not in low else 2,
                -(int(res.group(1)) if res else 0))
    return sorted(found, key=score)


async def _get_page_cffi(url: str, referer: str | None = None) -> str:
    try:
        from curl_cffi.requests import AsyncSession
    except Exception:
        return ""
    try:
        async with AsyncSession(impersonate="chrome", timeout=30) as cs:
            r = await cs.get(url, headers={"Referer": referer} if referer else None, allow_redirects=True)
            return r.text[:4_000_000] if r.status_code == 200 else ""
    except Exception as e:
        log.info("curl_cffi fetch failed: %s", e)
        return ""


async def _get_page(session: aiohttp.ClientSession, url: str, referer: str | None = None) -> str:
    h = {"Referer": referer} if referer else {}
    status, text = 0, ""
    try:
        async with session.get(url, headers=h, allow_redirects=True) as r:
            status = r.status
            data = b""
            async for chunk in r.content.iter_chunked(65536):
                data += chunk
                if len(data) > 4_000_000:
                    break
        text = data.decode("utf-8", errors="ignore")
    except Exception as e:
        log.info("aiohttp page fetch failed: %s", e)
    if status in (403, 429, 503) or not text or "Just a moment" in text[:4000]:
        alt = await _get_page_cffi(url, referer)
        if alt:
            return alt
    return text


async def scrape_candidates(url: str) -> list[str]:
    timeout = aiohttp.ClientTimeout(total=45)
    try:
        async with aiohttp.ClientSession(timeout=timeout, headers={"User-Agent": UA}) as s:
            page = await _get_page(s, url)
            cands = extract_candidates(page, url)
            if not cands:  # try embedded players one level deep
                frames = re.findall(r'<iframe[^>]+src=["\']([^"\']+)["\']', page, re.I)
                for fr in frames[:3]:
                    fu = urljoin(url, html.unescape(fr))
                    if urlparse(fu).scheme not in ("http", "https"):
                        continue
                    try:
                        sub = await _get_page(s, fu, referer=url)
                        cands += [c for c in extract_candidates(sub, fu) if c not in cands]
                    except Exception:
                        continue
            return cands
    except Exception as e:
        log.info("scrape failed for %s: %s", url, e)
        return []


async def fetch_video(job: Job, workdir: str):
    url, prog, seen = job.url, job.prog, []
    ext = os.path.splitext(urlparse(url).path.lower())[1]
    if ext in VIDEO_EXT:
        try:
            return await dl_direct(job, url, workdir)
        except BotError as e:
            if e.fatal:
                raise
            seen.append(str(e))
    try:
        return await dl_ytdlp(job, url, workdir)
    except BotError as e:
        if e.fatal:
            raise
        seen.append(str(e))
    prog.begin("resolve")
    prog.title = "Scanning page for video…"
    cands = await scrape_candidates(url)
    if not cands:
        raise BotError("No downloadable video found on that page. " + " | ".join(seen))
    for c in cands[:6]:
        try:
            if ".m3u8" in c.lower():
                return await dl_ytdlp(job, c, workdir, referer=url)
            return await dl_direct(job, c, workdir, referer=url)
        except BotError as e:
            if e.fatal:
                raise
            seen.append(f"{trunc(c, 50)}: {e}")
    raise BotError("All sources failed: " + " | ".join(seen[-3:]))


# ================================================================ processing
async def ffprobe(path: str) -> dict:
    proc = await asyncio.create_subprocess_exec(
        "ffprobe", "-v", "error", "-print_format", "json", "-show_format", "-show_streams", path,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
    out, _ = await proc.communicate()
    try:
        data = json.loads(out or b"{}")
    except ValueError:
        data = {}
    streams = data.get("streams", [])
    v = next((s for s in streams if s.get("codec_type") == "video"), None)
    a = next((s for s in streams if s.get("codec_type") == "audio"), None)
    dur = float((data.get("format") or {}).get("duration") or (v or {}).get("duration") or 0)
    return {
        "has_video": v is not None, "duration": dur,
        "width": int((v or {}).get("width") or 0), "height": int((v or {}).get("height") or 0),
        "vcodec": (v or {}).get("codec_name"), "acodec": (a or {}).get("codec_name") if a else None,
    }


async def run_ffmpeg(job: Job, args: list[str], duration: float):
    prog = job.prog
    prog.begin("process", "sec", duration)
    cmd = ["ffmpeg", "-y", "-hide_banner", "-loglevel", "error", "-progress", "pipe:1", "-nostats"] + args
    proc = await asyncio.create_subprocess_exec(
        *cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)

    async def reader():
        async for raw in proc.stdout:
            line = raw.decode(errors="ignore").strip()
            if line.startswith(("out_time_us=", "out_time_ms=")):
                try:
                    prog.done = int(line.split("=", 1)[1]) / 1e6
                except ValueError:
                    pass

    rt = asyncio.create_task(reader())
    try:
        err = await proc.stderr.read()
        rc = await proc.wait()
    except asyncio.CancelledError:
        proc.kill()
        raise
    finally:
        rt.cancel()
    if rc != 0:
        raise BotError(f"ffmpeg failed: {trunc(err.decode(errors='ignore').strip(), 250)}")


async def prepare_media(job: Job, path: str, workdir: str):
    meta = await ffprobe(path)
    if not meta["has_video"]:
        raise BotError("File has no video stream", fatal=True)
    v_ok = meta["vcodec"] in ("h264", "hevc")
    a_ok = meta["acodec"] in (None, "aac", "mp3")
    size = os.path.getsize(path)
    outdir = os.path.join(workdir, "final")
    os.makedirs(outdir, exist_ok=True)
    out = os.path.join(outdir, safe_name(job.title or job.prog.title) + ".mp4")

    if path.lower().endswith(".mp4") and v_ok and a_ok and size > REMUX_SKIP_BYTES:
        os.replace(path, out)  # already fine and very large: don't copy again
    else:
        args = ["-i", path, "-map", "0:v:0", "-map", "0:a:0?", "-sn", "-dn"]
        if v_ok:
            args += ["-c:v", "copy"] + (["-tag:v", "hvc1"] if meta["vcodec"] == "hevc" else [])
        else:
            args += ["-c:v", "libx264", "-preset", "veryfast", "-crf", "23", "-pix_fmt", "yuv420p"]
        args += ["-c:a", "copy"] if a_ok else ["-c:a", "aac", "-b:a", "128k"]
        args += ["-movflags", "+faststart", out]
        await run_ffmpeg(job, args, meta["duration"])
        try:
            os.remove(path)
        except OSError:
            pass

    thumb = os.path.join(workdir, "thumb.jpg")
    ss = max(1.0, meta["duration"] * 0.1) if meta["duration"] > 5 else 0
    proc = await asyncio.create_subprocess_exec(
        "ffmpeg", "-y", "-loglevel", "error", "-ss", str(ss), "-i", out, "-frames:v", "1",
        "-vf", "scale=320:-2", "-q:v", "5", thumb,
        stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL)
    await proc.wait()
    if not (os.path.exists(thumb) and 0 < os.path.getsize(thumb) < 200_000):
        thumb = None
    return out, meta, thumb


# =================================================================== upload
async def upload(job: Job, ent, path: str, meta: dict, thumb):
    prog = job.prog
    caption = S("caption", "") or None
    as_doc = S("as_doc", "0") == "1"
    size = os.path.getsize(path)
    prog.begin("upload", "bytes", size)

    def cb(sent, total):
        prog.done, prog.total = float(sent), float(total or size)

    attrs = None if as_doc else [DocumentAttributeVideo(
        duration=int(meta["duration"]), w=meta["width"], h=meta["height"], supports_streaming=True)]
    for _ in range(4):
        try:
            return await client.send_file(
                ent, path, caption=caption, force_document=as_doc, attributes=attrs,
                thumb=thumb, supports_streaming=not as_doc, progress_callback=cb)
        except errors.FloodWaitError as e:
            log.warning("upload flood wait %ss", e.seconds)
            await asyncio.sleep(e.seconds + 1)
        except (errors.ChatWriteForbiddenError, errors.ChatAdminRequiredError,
                errors.ChannelPrivateError, errors.UserBannedInChannelError) as e:
            raise BotError(f"Bot cannot post to the channel: {type(e).__name__}. "
                           f"Make it an admin with 'Post messages'.", fatal=True)
    raise BotError("Too many flood waits from Telegram, try again later")


async def try_cached_repost(job: Job, ent):
    row = db.one("SELECT * FROM videos WHERE url_hash=?", (url_hash(job.url),))
    if not (job.force and row):
        return None
    try:
        m = await client.get_messages(ent, ids=row["post_id"])
        if m and m.media:
            new = await client.send_file(ent, m.media, caption=S("caption", "") or None)
            bump("reposts")
            return {"post_id": new.id, "size": row["size"] or 0, "duration": row["duration"] or 0,
                    "w": 0, "h": 0, "cached": True, "title": row["title"] or ""}
    except Exception as e:
        log.info("cached repost failed (%s), downloading again", e)
    return None


async def pipeline(job: Job) -> dict:
    ent = await get_channel()
    cached = await try_cached_repost(job, ent)
    if cached:
        return cached
    prog = job.prog
    workdir = os.path.join(DL_DIR, f"job_{job.id}")
    shutil.rmtree(workdir, ignore_errors=True)
    os.makedirs(workdir, exist_ok=True)
    try:
        path, title = await fetch_video(job, workdir)
        job.title = title or job.title or "video"
        prog.title = job.title
        size = os.path.getsize(path)
        if size > MAX_BYTES:
            raise BotError(f"File too large ({human(size)} > {MAX_FILE_MB} MB)", fatal=True)
        fp = await asyncio.to_thread(fingerprint, path)
        if not job.force:
            dup = db.one("SELECT * FROM videos WHERE fp=?", (fp,))
            if dup:
                db.x("INSERT OR IGNORE INTO videos(url_hash,url,job_id,post_id,channel,size,fp,title,"
                     "duration,created_at) VALUES(?,?,?,?,?,?,?,?,?,?)",
                     (url_hash(job.url), job.url, job.id, dup["post_id"], dup["channel"],
                      dup["size"], fp, dup["title"], dup["duration"], time.time()))
                raise Duplicate(dup)
        final, meta, thumb = await prepare_media(job, path, workdir)
        job.size = os.path.getsize(final)
        msg = await upload(job, ent, final, meta, thumb)
        db.x("INSERT OR REPLACE INTO videos(url_hash,url,job_id,post_id,channel,size,fp,title,duration,"
             "created_at) VALUES(?,?,?,?,?,?,?,?,?,?)",
             (url_hash(job.url), job.url, job.id, msg.id, S("channel", DEFAULT_CHANNEL),
              job.size, fp, job.title, meta["duration"], time.time()))
        bump("posted")
        bump("bytes", job.size)
        return {"post_id": msg.id, "size": job.size, "duration": meta["duration"],
                "w": meta["width"], "h": meta["height"], "cached": False, "title": job.title}
    finally:
        await asyncio.to_thread(shutil.rmtree, workdir, True)


# ============================================================== job running
async def finish_ok(job: Job, res: dict):
    job.status, job.post_id, job.error = "done", res["post_id"], ""
    job.size = res.get("size") or job.size
    db_job(job, True)
    try:
        link = post_link(await get_channel(), job.post_id)
    except Exception:
        link = None
    mark_sent(job)
    L = [f"✅ <b>{'Reposted from cache' if res.get('cached') else 'Posted to channel'}</b>   <code>#{job.id}</code>"]
    if res.get("title"):
        L.append(f"🎞 <i>{esc(trunc(res['title'], 50))}</i>")
    info = [human(res["size"])] if res.get("size") else []
    if res.get("duration"):
        info.append(fmt_time(res["duration"]))
    if res.get("w"):
        info.append(f"{res['w']}×{res['h']}")
    if info:
        L.append("📦 " + " · ".join(info))
    L.append(f"⏱ Total <code>{fmt_time(time.monotonic() - job.started)}</code>")
    row = []
    if link:
        row.append(Button.url("🔗 Open post", link))
    row.append(Button.inline("🗑 Delete post", f"del:{job.id}"))
    await set_status(job, "\n".join(L), [row])
    if S("notify", "1") == "1":
        try:
            await client.send_message(job.chat_id, f"✅ #{job.id} posted" + (f" · {link}" if link else ""),
                                      link_preview=False)
        except Exception:
            pass


async def finish_fail(job: Job, err: str):
    job.status, job.error = "failed", err
    db_job(job, True)
    bump("errors")
    await set_status(job, f"❌ <b>Failed</b>   <code>#{job.id}</code>\n"
                          f"<code>{esc(trunc(err, 500))}</code>\n\n🔗 <code>{esc(trunc(job.url, 90))}</code>",
                     [[Button.inline("🔁 Retry", f"retry:{job.id}"),
                       Button.inline("🧹 Dismiss", f"dismiss:{job.id}")]])


async def finish_dup(job: Job, row):
    job.status = "duplicate"
    db_job(job, True)
    bump("duplicates")
    mark_sent(job)
    try:
        ent = await get_channel()
        link = post_link(ent, row["post_id"])
    except Exception:
        link = None
    btn = [Button.inline("📌 Post anyway", f"force:{job.id}")]
    if link:
        btn.append(Button.url("🔗 Original", link))
    await set_status(job, f"♻️ <b>Duplicate</b>   <code>#{job.id}</code>\n"
                          f"Already posted on <b>{ts(row['created_at'])}</b>"
                          f"{' · ' + esc(trunc(row['title'], 40)) if row['title'] else ''}", [btn])


async def finish_cancel(job: Job):
    job.status = "cancelled"
    db_job(job, True)
    bump("cancelled")
    await set_status(job, f"🚫 <b>Cancelled</b>   <code>#{job.id}</code>",
                     [[Button.inline("🔁 Retry", f"retry:{job.id}"),
                       Button.inline("🧹 Dismiss", f"dismiss:{job.id}")]])


async def run_job(job: Job):
    job.status = "running"
    job.started = time.monotonic()
    db_job(job)
    while True:
        job.attempts += 1
        job.prog = Prog()
        db_job(job)
        ticker = asyncio.create_task(ticker_loop(job))
        outcome = None
        try:
            outcome = ("ok", await pipeline(job))
        except asyncio.CancelledError:
            if not job.cancel:
                raise
            outcome = ("cancel", None)
        except Duplicate as d:
            outcome = ("dup", d.row)
        except BotError as e:
            outcome = ("err", e)
        except Exception as e:
            log.exception("job %s crashed", job.id)
            outcome = ("err", BotError(f"Unexpected: {type(e).__name__}: {e}"))
        finally:
            ticker.cancel()
            await asyncio.gather(ticker, return_exceptions=True)
        kind, val = outcome
        if kind == "ok":
            return await finish_ok(job, val)
        if kind == "dup":
            return await finish_dup(job, val)
        if kind == "cancel":
            return await finish_cancel(job)
        if val.fatal or job.attempts >= MAX_RETRIES:
            return await finish_fail(job, str(val))
        delay = min(90, 10 * job.attempts)
        job.status = "retrying"
        await set_status(job, f"⚠️ <b>Attempt {job.attempts}/{MAX_RETRIES} failed</b>   <code>#{job.id}</code>\n"
                              f"<code>{esc(trunc(str(val), 300))}</code>\n🔁 Retrying in {delay}s…", cancel_btn(job))
        await asyncio.sleep(delay)
        job.status = "running"


async def worker(n: int):
    while True:
        jid = await QUEUE.get()
        try:
            job = JOBS.get(jid)
            if not job or job.cancel or job.status != "queued":
                continue
            await RUN.wait()
            if job.cancel:
                continue
            job.task = asyncio.create_task(run_job(job))
            try:
                await job.task
            except asyncio.CancelledError:
                if not job.cancel:
                    raise
                if job.status != "cancelled":
                    await finish_cancel(job)
            except Exception:
                log.exception("worker %s: job %s", n, jid)
            delay = int(S("delay", "0") or 0)
            if delay:
                await asyncio.sleep(delay)
        finally:
            QUEUE.task_done()
            prune_jobs()


async def enqueue(url: str, chat_id: int, force: bool = False):
    url = url.rstrip(".,);]")
    err = validate_url(url)
    if err:
        await client.send_message(chat_id, f"❌ {esc(err)}\n<code>{esc(trunc(url, 80))}</code>",
                                  parse_mode="html")
        return None
    nu = normalize_url(url)
    if not force:
        for j in JOBS.values():
            if j.status in ("queued", "running", "retrying") and normalize_url(j.url) == nu:
                await client.send_message(chat_id, f"⏳ Already in queue as <code>#{j.id}</code>.",
                                          parse_mode="html")
                return j
    if len(queued_jobs()) >= QUEUE_MAX:
        await client.send_message(chat_id, f"⏳ Queue is full ({QUEUE_MAX}). Try later.")
        return None
    msg = await client.send_message(chat_id, "⏳ Queued…")
    jid = db.x("INSERT INTO jobs(url,status,force,chat_id,msg_id,created_at) VALUES(?,?,?,?,?,?)",
               (url, "queued", int(force), chat_id, msg.id, time.time()))
    job = Job(jid, url, chat_id, msg.id, force)
    JOBS[jid] = job
    if not force:
        row = db.one("SELECT * FROM videos WHERE url_hash=?", (url_hash(url),))
        if row:
            await finish_dup(job, row)
            return job
    pos = len(queued_jobs())
    await QUEUE.put(jid)
    await set_status(job, f"⏳ <b>Queued</b>   <code>#{jid}</code>\nPosition: {pos}\n"
                          f"<code>{esc(trunc(url, 80))}</code>", cancel_btn(job))
    return job


async def requeue(job: Job, force: bool | None = None):
    job.cancel, job.attempts, job.error, job.status = False, 0, "", "queued"
    if force is not None:
        job.force = force
    db_job(job)
    JOBS[job.id] = job
    await QUEUE.put(job.id)
    await set_status(job, f"⏳ <b>Re-queued</b>   <code>#{job.id}</code>\n"
                          f"<code>{esc(trunc(job.url, 80))}</code>", cancel_btn(job))


async def cancel_job(job: Job):
    job.cancel = True
    if job.status == "queued":
        await finish_cancel(job)
    elif job.task and not job.task.done():
        job.task.cancel()


# ==================================================================== views
def menu_buttons():
    paused = S("paused", "0") == "1"
    ns, _ = saves_counts()
    return [
        [Button.inline(f"💾 Saves ({ns})", "sv:l:s:0"), Button.inline("📋 Queue", "v:queue")],
        [Button.inline("📊 Stats", "v:stats"), Button.inline("⚙️ Settings", "v:settings")],
        [Button.inline("▶️ Resume" if paused else "⏸ Pause", "act:resume" if paused else "act:pause"),
         Button.inline("🧪 Test channel", "act:test")],
        [Button.inline("📜 History", "v:history"), Button.inline("⚠️ Errors", "v:errors")],
        [Button.inline("❓ Help", "v:help")],
    ]


BACK = [[Button.inline("⬅ Menu", "v:menu")]]


def view_menu():
    paused = " · ⏸ <b>PAUSED</b>" if S("paused", "0") == "1" else ""
    return (f"👋 <b>{BOT_NAME}</b> is ready{paused}\n\n"
            f"📢 Channel: <code>{esc(S('channel', DEFAULT_CHANNEL))}</code>\n"
            f"Links you send are <b>{'saved to 💾 Saves' if S('mode', 'save') == 'save' else 'posted right away'}</b>"
            f" (change in ⚙️ Settings).\n"
            f"Send a video file and I will post it too.", menu_buttons())


def view_stats():
    up = int(time.time() - START_TIME)
    free = shutil.disk_usage(DATA_DIR).free
    return (f"📈 <b>Stats</b>\n"
            f"✅ Posted: <code>{stat('posted')}</code>   ♻️ Reposts: <code>{stat('reposts')}</code>\n"
            f"🔁 Duplicates caught: <code>{stat('duplicates')}</code>\n"
            f"❌ Errors: <code>{stat('errors')}</code>   🚫 Cancelled: <code>{stat('cancelled')}</code>\n"
            f"📤 Uploaded total: <code>{human(stat('bytes'))}</code>\n"
            f"📋 Queued: <code>{len(queued_jobs())}</code>   ⚙️ Active: <code>{len(active_jobs())}</code>\n"
            f"💾 Disk free: <code>{human(free)}</code>\n"
            f"🕒 Uptime: <code>{up // 86400}d {(up % 86400) // 3600}h {(up % 3600) // 60}m</code>",
            [[Button.inline("🔄 Refresh", "v:stats"), Button.inline("⬅ Menu", "v:menu")]])


def view_queue():
    act, q = active_jobs(), queued_jobs()
    paused = " · ⏸ PAUSED" if S("paused", "0") == "1" else ""
    L = [f"📋 <b>Queue</b>{paused}   ({len(q)} waiting · {len(act)} active)"]
    for j in act:
        L.append(f"▶️ <code>#{j.id}</code> {j.prog.stage} {j.prog.pct:.0f}% — {esc(trunc(j.title or j.url, 40))}")
    for j in q[:12]:
        L.append(f"⏳ <code>#{j.id}</code> {esc(trunc(j.url, 50))}")
    if len(q) > 12:
        L.append(f"… and {len(q) - 12} more")
    if not act and not q:
        L.append("<i>empty</i>")
    btns, row = [], []
    for j in (act + q)[:9]:
        row.append(Button.inline(f"❌ #{j.id}", f"cancel:{j.id}"))
        if len(row) == 3:
            btns.append(row)
            row = []
    if row:
        btns.append(row)
    btns.append([Button.inline("🗑 Clear waiting", "act:clear"), Button.inline("🔄 Refresh", "v:queue")])
    btns.append([Button.inline("⬅ Menu", "v:menu")])
    return "\n".join(L), btns


def view_settings():
    q, as_doc, d = S("quality", "best"), S("as_doc", "0") == "1", S("delay", "0")
    n, mode, bk = S("notify", "1") == "1", S("mode", "save"), S("autobackup", "1") == "1"
    mark = lambda ok, t: ("✅ " if ok else "") + t  # noqa: E731
    cap = S("caption", "")
    text = (f"⚙️ <b>Settings</b>\n"
            f"📢 Channel: <code>{esc(S('channel', DEFAULT_CHANNEL))}</code>\n"
            f"📝 Caption: <code>{esc(trunc(cap, 40)) if cap else 'none'}</code>  (/caption)\n"
            f"🔗 /link: <b>{'saves the link' if mode == 'save' else 'posts right away'}</b>\n"
            f"🎚 Max quality · 📤 send as · ⏳ gap between posts · 🔔 notify · 💾 auto-backup")
    btns = [
        [Button.inline(mark(mode == "save", "💾 Links: save"), "set:m:save"),
         Button.inline(mark(mode == "send", "📤 Links: send now"), "set:m:send")],
        [Button.inline(mark(q == x, "Best" if x == "best" else f"{x}p"), f"set:q:{x}")
         for x in ("best", "1080", "720", "480", "360")],
        [Button.inline(mark(not as_doc, "🎬 Video"), "set:as:0"), Button.inline(mark(as_doc, "📁 File"), "set:as:1")],
        [Button.inline(mark(d == str(x), f"{x}s"), f"set:d:{x}") for x in (0, 10, 30, 60)],
        [Button.inline(mark(n, "🔔 Notify on"), "set:n:1"), Button.inline(mark(not n, "🔕 Off"), "set:n:0")],
        [Button.inline(mark(bk, "💾 Auto-backup on"), "set:b:1"), Button.inline(mark(not bk, "Off"), "set:b:0")],
        [Button.inline("⬅ Menu", "v:menu")],
    ]
    return text, btns


async def view_history(n: int = 10):
    rows = db.q("SELECT * FROM videos ORDER BY created_at DESC LIMIT ?", (n,))
    try:
        ent = await get_channel()
    except Exception:
        ent = None
    L = [f"📜 <b>Last {len(rows)} posts</b>"]
    for r in rows:
        link = post_link(ent, r["post_id"]) if ent else None
        t = esc(trunc(r["title"] or r["url"], 34))
        L.append(f"• {ts(r['created_at'])} · {human(r['size'])} · "
                 + (f'<a href="{link}">{t}</a>' if link else t))
    if not rows:
        L.append("<i>nothing yet</i>")
    return "\n".join(L), BACK


def view_errors(n: int = 8):
    rows = db.q("SELECT * FROM jobs WHERE status='failed' ORDER BY id DESC LIMIT ?", (n,))
    L = ["⚠️ <b>Recent failures</b>"]
    btns = []
    for r in rows:
        L.append(f"• <code>#{r['id']}</code> {esc(trunc(r['url'], 45))}\n   <i>{esc(trunc(r['error'] or '', 120))}</i>")
    if rows:
        btns.append([Button.inline("🔁 Retry all failed", "act:retryall")])
    if not rows:
        L.append("<i>none 🎉</i>")
    btns.append([Button.inline("⬅ Menu", "v:menu")])
    return "\n".join(L), btns


HELP = """<b>Just send a link</b> (several = one per line). Or use:

<b>Saving &amp; posting</b>
/link &lt;url&gt; – save link(s) for later (default)
/saves – saved list: tap one → Send / Back / Delete
/send &lt;url&gt; – post right now
/save · /unsave &lt;id&gt; · /mode save|send · /backup
/force &lt;url&gt; – post even if duplicate
/info &lt;url&gt; – check a link without downloading
Send a video file – I post it to the channel

<b>Queue</b>
/queue · /status – show queue
/cancel &lt;id&gt; · /cancelall · /clearqueue
/pause · /resume
/retry &lt;id&gt; · /retryfailed

<b>History</b>
/history [n] · /find &lt;text&gt; · /errors
/forget &lt;url&gt; – allow re-posting a URL
/delpost &lt;id&gt; – delete a post from channel
/export – history as CSV

<b>Channel &amp; settings</b>
/testchannel · /channel · /setchannel &lt;@name&gt;
/settings · /quality · /caption · /sendas · /delay · /notify

<b>System</b>
/stats · /disk · /cleanup · /ping · /id
/cookies · /updateytdlp · /restart"""


def view_help():
    return HELP, BACK


async def send_view(event, view):
    text, btns = view
    if isinstance(event, events.CallbackQuery.Event):
        try:
            await event.edit(text, buttons=btns, parse_mode="html", link_preview=False)
        except errors.MessageNotModifiedError:
            pass
    else:
        await event.respond(text, buttons=btns, parse_mode="html", link_preview=False)


async def build_view(name: str):
    if name == "history":
        return await view_history()
    return {"menu": view_menu, "stats": view_stats, "queue": view_queue, "settings": view_settings,
            "errors": view_errors, "help": view_help}.get(name, view_menu)()


async def channel_test() -> str:
    L = ["🧪 <b>Channel test</b>"]
    raw = S("channel", DEFAULT_CHANNEL)
    L.append(f"Target: <code>{esc(raw)}</code>")
    CH_CACHE.pop(raw, None)
    try:
        ent = await get_channel()
        L.append(f"✅ Found: <b>{esc(getattr(ent, 'title', raw))}</b>")
    except BotError as e:
        L.append(f"❌ {esc(e)}")
        return "\n".join(L)
    try:
        me = await client.get_me()
        perm = await client.get_permissions(ent, me)
        L.append("✅ Bot is admin" if perm.is_admin else "❌ Bot is NOT admin")
        if perm.is_admin and getattr(perm, "post_messages", True) is False:
            L.append("❌ Missing 'Post messages' right")
    except Exception as e:
        L.append(f"⚠️ Could not read permissions: {esc(trunc(e, 80))}")
    try:
        m = await client.send_message(ent, "🧪 test")
        await client.delete_messages(ent, m.id)
        L.append("✅ Test post sent and deleted — all good!")
    except Exception as e:
        L.append(f"❌ Cannot post: {esc(trunc(e, 120))}")
    return "\n".join(L)


# ==================================================================== saves
SAVES_PAGE = 8
SAVES_MAX = 1000
STATE = {"dirty": 0.0}


def mark_dirty():
    STATE["dirty"] = time.time()


def slug_title(url: str) -> str:
    """Readable title from the URL itself (used instantly, replaced by the page title later)."""
    p = urlparse(url)
    segs = [unquote(x) for x in p.path.split("/") if x]
    segs = [x for x in segs if not x.isdigit()]
    name = os.path.splitext(segs[-1])[0] if segs else (p.hostname or "video")
    name = re.sub(r"[-_+.]+", " ", name).strip()
    return name[:80].capitalize() if name else (p.hostname or "video")


async def fetch_title(url: str) -> str:
    try:
        timeout = aiohttp.ClientTimeout(total=25)
        async with aiohttp.ClientSession(timeout=timeout, headers={"User-Agent": UA}) as sess:
            page = await _get_page(sess, url)
        m = (re.search(r'<meta[^>]+property=["\']og:title["\'][^>]*content=["\']([^"\']+)', page, re.I)
             or re.search(r"<title[^>]*>([^<]+)</title>", page, re.I))
        if m:
            t = re.sub(r"\s+", " ", html.unescape(m.group(1))).strip()
            if t and not re.search(r"just a moment|attention required|access denied|403|404", t, re.I):
                return t[:120]
    except Exception as e:
        log.debug("fetch_title failed: %s", e)
    return ""


async def fill_titles(ids: list[int]):
    for sid in ids:
        row = db.one("SELECT * FROM saves WHERE id=?", (sid,))
        if not row:
            continue
        t = await fetch_title(row["url"])
        if t:
            db.x("UPDATE saves SET title=? WHERE id=?", (t, sid))
            mark_dirty()


def mark_sent(job: Job):
    db.x("UPDATE saves SET status='sent', sent_at=?, job_id=? WHERE url_hash=?",
         (time.time(), job.id, url_hash(job.url)))
    mark_dirty()


def saves_counts() -> tuple[int, int]:
    d = {r["status"]: r["c"] for r in db.q("SELECT status, COUNT(*) c FROM saves GROUP BY status")}
    return d.get("saved", 0), d.get("sent", 0)


def item_page(row) -> int:
    n = db.one("SELECT COUNT(*) c FROM saves WHERE status=? AND id>?", (row["status"], row["id"]))["c"]
    return n // SAVES_PAGE


def view_saves(code: str = "s", page: int = 0):
    st = "saved" if code == "s" else "sent"
    ns, nd = saves_counts()
    total = ns if st == "saved" else nd
    pages = max(1, (total + SAVES_PAGE - 1) // SAVES_PAGE)
    page = max(0, min(page, pages - 1))
    rows = db.q("SELECT * FROM saves WHERE status=? ORDER BY id DESC LIMIT ? OFFSET ?",
                (st, SAVES_PAGE, page * SAVES_PAGE))
    if st == "saved":
        head = f"💾 <b>Saved videos</b> · {ns}"
        hint = "Tap a video to open it." if rows else "Nothing saved yet. Send me a link with /link."
    else:
        head = f"✅ <b>Already sent</b> · {nd}"
        hint = "Tap one to send it again or delete it." if rows else "Nothing sent from your saves yet."
    text = f"{head}\n<i>{hint}</i>" + (f"\nPage {page + 1}/{pages}" if pages > 1 else "")
    btns = [[Button.inline(("✅ " if st == "saved" else "• ") + f"Saved ({ns})", "sv:l:s:0"),
             Button.inline(("✅ " if st == "sent" else "• ") + f"Sent ({nd})", "sv:l:d:0")]]
    icon = "📥" if st == "saved" else "✅"
    for r in rows:
        btns.append([Button.inline(f"{icon} {trunc(r['title'] or slug_title(r['url']), 42)}", f"sv:o:{r['id']}")])
    if pages > 1:
        nav = []
        if page > 0:
            nav.append(Button.inline("⬅ Prev", f"sv:l:{code}:{page - 1}"))
        nav.append(Button.inline(f"{page + 1}/{pages}", "noop:0"))
        if page < pages - 1:
            nav.append(Button.inline("Next ➡", f"sv:l:{code}:{page + 1}"))
        btns.append(nav)
    if rows:
        if st == "saved":
            btns.append([Button.inline(f"📤 Send all ({ns})", "sv:sa"), Button.inline("🗑 Clear all", "sv:da:s")])
        else:
            btns.append([Button.inline("🗑 Clear sent list", "sv:da:d")])
    btns.append([Button.inline("⬅ Menu", "v:menu")])
    return text, btns


def view_save_item(row):
    code = "s" if row["status"] == "saved" else "d"
    posted = db.one("SELECT * FROM videos WHERE url_hash=?", (row["url_hash"],))
    L = [f"💾 <b>Saved #{row['id']}</b>" + ("  ✅ sent" if row["status"] == "sent" else ""),
         f"🎞 <i>{esc(trunc(row['title'] or slug_title(row['url']), 90))}</i>",
         f"🔗 <code>{esc(trunc(row['url'], 120))}</code>",
         f"📅 Saved {ts(row['created_at'])}"]
    if row["status"] == "sent" and row["sent_at"]:
        L.append(f"✅ Sent {ts(row['sent_at'])}")
    elif posted:
        L.append(f"⚠️ Already posted to the channel on {ts(posted['created_at'])}")
    btns = [[Button.inline("📤 Send" if row["status"] == "saved" else "📤 Send again", f"sv:s:{row['id']}"),
             Button.inline("⬅ Back", f"sv:l:{code}:{item_page(row)}"),
             Button.inline("🗑 Delete", f"sv:x:{row['id']}")]]
    return "\n".join(L), btns


async def save_links(event, urls: list[str]):
    seen: set[str] = set()
    uniq = [u.rstrip(".,);]") for u in urls]
    uniq = [u for u in uniq if not (u in seen or seen.add(u))]
    new, already, bad, warn = [], [], 0, 0
    for u in uniq[:100]:
        if validate_url(u):
            bad += 1
            continue
        h = url_hash(u)
        row = db.one("SELECT * FROM saves WHERE url_hash=?", (h,))
        if row:
            if row["status"] == "sent":
                db.x("UPDATE saves SET status='saved' WHERE id=?", (row["id"],))
            already.append(row["id"])
            continue
        if db.one("SELECT COUNT(*) c FROM saves")["c"] >= SAVES_MAX:
            await reply(event, f"💾 Saves list is full ({SAVES_MAX}). Delete some first.")
            break
        sid = db.x("INSERT INTO saves(url,url_hash,title,status,created_at) VALUES(?,?,?,?,?)",
                   (u, h, slug_title(u), "saved", time.time()))
        new.append(sid)
        if db.one("SELECT 1 FROM videos WHERE url_hash=?", (h,)):
            warn += 1
    if new or already:
        mark_dirty()
    if len(new) == 1 and not already and not bad:
        row = db.one("SELECT * FROM saves WHERE id=?", (new[0],))
        extra = "\n⚠️ This link was already posted to the channel before." if warn else ""
        await reply(event, f"💾 <b>Saved</b> <code>#{new[0]}</code>\n🎞 <i>{esc(trunc(row['title'], 80))}</i>{extra}\n"
                           f"Open the list with /saves",
                    [[Button.inline("📤 Send now", f"sv:s:{new[0]}"), Button.inline("💾 My saves", "sv:l:s:0")]])
    elif len(already) == 1 and not new and not bad:
        await reply(event, f"💾 Already saved as <code>#{already[0]}</code>.",
                    [[Button.inline("📂 Open", f"sv:o:{already[0]}"), Button.inline("💾 My saves", "sv:l:s:0")]])
    else:
        parts = [f"💾 <b>{len(new)}</b> saved"]
        if already:
            parts.append(f"{len(already)} already saved")
        if bad:
            parts.append(f"{bad} invalid")
        if warn:
            parts.append(f"{warn} already posted before")
        await reply(event, " · ".join(parts), [[Button.inline("💾 My saves", "sv:l:s:0")]])
    if new:
        asyncio.create_task(fill_titles(new))


async def route_links(event, urls: list[str]):
    if S("mode", "save") == "save":
        await save_links(event, urls)
    else:
        await handle_links(event, urls)


def saves_export() -> list[dict]:
    return [dict(r) for r in db.q(
        "SELECT url, title, status, created_at, sent_at FROM saves ORDER BY id")]


def import_saves(path: str) -> tuple[int, int]:
    with open(path, encoding="utf-8") as f:
        data = json.load(f)
    if not isinstance(data, list):
        raise ValueError("expected a list")
    added = skipped = 0
    for it in data:
        url = (it.get("url") or "").strip() if isinstance(it, dict) else ""
        if not url or validate_url(url):
            skipped += 1
            continue
        h = url_hash(url)
        if db.one("SELECT 1 FROM saves WHERE url_hash=?", (h,)):
            skipped += 1
            continue
        st = it.get("status") if it.get("status") in ("saved", "sent") else "saved"
        db.x("INSERT INTO saves(url,url_hash,title,status,created_at,sent_at) VALUES(?,?,?,?,?,?)",
             (url, h, str(it.get("title") or slug_title(url))[:200], st,
              float(it.get("created_at") or time.time()), it.get("sent_at")))
        added += 1
    mark_dirty()
    return added, skipped


async def send_backup(manual: bool = False):
    rows = saves_export()
    if not rows and not manual:
        return  # never overwrite a good backup with an empty one
    path = os.path.join(DATA_DIR, "saves.json")
    with open(path, "w", encoding="utf-8") as f:
        json.dump(rows, f, ensure_ascii=False, indent=1)
    await client.send_file(OWNER_ID, path, silent=not manual,
                           caption=f"💾 Backup · {len(rows)} saved link(s)\n"
                                   f"Send this file back to the bot to restore it after a restart.")


async def backup_loop():
    """Free Render has no persistent disk: silently DM a backup file 2 min after the list changes."""
    while True:
        await asyncio.sleep(30)
        try:
            d = STATE["dirty"]
            if d and time.time() - d > 120 and S("autobackup", "1") == "1":
                STATE["dirty"] = 0.0
                await send_backup(manual=False)
        except Exception as e:
            log.info("auto-backup failed: %s", e)


async def on_saves_callback(event, rest: str):
    parts = rest.split(":")
    act = parts[0]
    get = lambda i: db.one("SELECT * FROM saves WHERE id=?", (int(i),))  # noqa: E731
    if act == "l":
        await event.answer()
        return await send_view(event, view_saves(parts[1], int(parts[2])))
    if act == "o":
        row = get(parts[1])
        if not row:
            await event.answer("Not found")
            return await send_view(event, view_saves("s", 0))
        await event.answer()
        return await send_view(event, view_save_item(row))
    if act == "s":
        row = get(parts[1])
        if not row:
            return await event.answer("Not found")
        job = await enqueue(row["url"], event.chat_id)
        if not job:
            return await event.answer("⚠️ Couldn't queue it (invalid link or queue full)", alert=True)
        dup = job.status == "duplicate"
        await event.answer("♻️ Already posted" if dup else "📤 Queued")
        code = "s" if row["status"] == "saved" else "d"
        text = ("♻️ <b>Already posted earlier</b> — see the message below." if dup else
                f"📤 <b>Sending</b> <code>#{job.id}</code>\nWatch the progress in the message below.")
        return await send_view(event, (text, [[Button.inline("⬅ Back", f"sv:l:{code}:{item_page(row)}")]]))
    if act == "x":
        row = get(parts[1])
        code, page = ("s" if row["status"] == "saved" else "d", item_page(row)) if row else ("s", 0)
        if row:
            db.x("DELETE FROM saves WHERE id=?", (row["id"],))
            mark_dirty()
        await event.answer("🗑 Deleted")
        return await send_view(event, view_saves(code, page))
    if act == "sa":
        n = saves_counts()[0]
        if not n:
            return await event.answer("Nothing to send")
        await event.answer()
        return await send_view(event, (
            f"📤 Send <b>all {min(n, 50)}</b> saved video(s) now?\n<i>They join the queue one by one"
            f"{' (first 50)' if n > 50 else ''}.</i>",
            [[Button.inline("✅ Yes, send", "sv:saok"), Button.inline("↩️ Cancel", "sv:l:s:0")]]))
    if act == "saok":
        rows = db.q("SELECT * FROM saves WHERE status='saved' ORDER BY id LIMIT 50")
        await event.answer(f"📤 Queuing {len(rows)}…")
        for r in rows:
            await enqueue(r["url"], event.chat_id)
            await asyncio.sleep(0.2)
        return await send_view(event, view_saves("s", 0))
    if act == "da":
        code = parts[1]
        await event.answer()
        what = "all saved videos" if code == "s" else "the sent list"
        return await send_view(event, (
            f"🗑 Delete <b>{what}</b>? This cannot be undone.",
            [[Button.inline("✅ Yes, delete", f"sv:daok:{code}"), Button.inline("↩️ Cancel", f"sv:l:{code}:0")]]))
    if act == "daok":
        code = parts[1]
        db.x("DELETE FROM saves WHERE status=?", ("saved" if code == "s" else "sent",))
        mark_dirty()
        await event.answer("🗑 Cleared")
        return await send_view(event, view_saves(code, 0))
    await event.answer()


# ================================================================== commands
COMMANDS: dict = {}


def command(*names):
    def deco(fn):
        for n in names:
            COMMANDS[n] = fn
        return fn
    return deco


async def reply(event, text: str, buttons=None):
    await event.respond(text, parse_mode="html", buttons=buttons, link_preview=False)


async def handle_links(event, urls: list[str], force: bool = False):
    seen = set()
    uniq = [u for u in urls if not (u in seen or seen.add(u))]
    if len(uniq) > 50:
        await reply(event, "Only the first 50 links were taken.")
    for u in uniq[:50]:
        await enqueue(u, event.chat_id, force)
        await asyncio.sleep(0.2)


@command("start", "menu")
async def c_menu(event, arg):
    await send_view(event, view_menu())


@command("help")
async def c_help(event, arg):
    await send_view(event, view_help())


@command("link", "l")
async def c_link(event, arg):
    urls = URL_RE.findall(arg)
    if not urls:
        return await reply(event, "Usage: <code>/link &lt;url&gt;</code>")
    await route_links(event, urls)


@command("force")
async def c_force(event, arg):
    urls = URL_RE.findall(arg)
    if not urls:
        return await reply(event, "Usage: <code>/force &lt;url&gt;</code>")
    await handle_links(event, urls, force=True)


@command("queue", "status", "q")
async def c_queue(event, arg):
    await send_view(event, view_queue())


@command("cancel")
async def c_cancel(event, arg):
    if not arg.strip().isdigit():
        return await reply(event, "Usage: <code>/cancel &lt;job id&gt;</code>")
    job = get_job(int(arg))
    if not job or job.status not in ("queued", "running", "retrying"):
        return await reply(event, "No such active job.")
    await cancel_job(job)
    await reply(event, f"🚫 Cancelling <code>#{job.id}</code>…")


@command("cancelall")
async def c_cancelall(event, arg):
    jobs = queued_jobs() + active_jobs()
    for j in jobs:
        await cancel_job(j)
    await reply(event, f"🚫 Cancelled {len(jobs)} job(s).")


@command("clearqueue")
async def c_clear(event, arg):
    jobs = queued_jobs()
    for j in jobs:
        await cancel_job(j)
    await reply(event, f"🗑 Cleared {len(jobs)} waiting job(s).")


@command("pause")
async def c_pause(event, arg):
    RUN.clear()
    set_S("paused", "1")
    await reply(event, "⏸ Paused. Running jobs finish; waiting jobs hold. /resume to continue.")


@command("resume")
async def c_resume(event, arg):
    RUN.set()
    set_S("paused", "0")
    await reply(event, "▶️ Resumed.")


@command("retry")
async def c_retry(event, arg):
    if not arg.strip().isdigit():
        return await reply(event, "Usage: <code>/retry &lt;job id&gt;</code>")
    job = get_job(int(arg))
    if not job or job.status in ("queued", "running", "retrying"):
        return await reply(event, "No such finished job.")
    await requeue(job)


@command("retryfailed")
async def c_retryfailed(event, arg):
    n = await retry_all_failed()
    await reply(event, f"🔁 Re-queued {n} failed job(s).")


async def retry_all_failed() -> int:
    rows = db.q("SELECT id FROM jobs WHERE status='failed' ORDER BY id LIMIT 50")
    n = 0
    for r in rows:
        j = get_job(r["id"])
        if j and j.status == "failed":
            await requeue(j)
            n += 1
    return n


@command("history", "h")
async def c_history(event, arg):
    n = int(arg) if arg.strip().isdigit() else 10
    await send_view(event, await view_history(min(n, 30)))


@command("errors")
async def c_errors(event, arg):
    await send_view(event, view_errors())


@command("find")
async def c_find(event, arg):
    if not arg.strip():
        return await reply(event, "Usage: <code>/find &lt;text or url part&gt;</code>")
    like = f"%{arg.strip()}%"
    rows = db.q("SELECT * FROM videos WHERE url LIKE ? OR title LIKE ? ORDER BY created_at DESC LIMIT 10",
                (like, like))
    try:
        ent = await get_channel()
    except Exception:
        ent = None
    L = [f"🔎 <b>{len(rows)} match(es)</b>"]
    for r in rows:
        link = post_link(ent, r["post_id"]) if ent else None
        t = esc(trunc(r["title"] or r["url"], 40))
        L.append(f"• {ts(r['created_at'])} · " + (f'<a href="{link}">{t}</a>' if link else t))
    await reply(event, "\n".join(L))


@command("forget")
async def c_forget(event, arg):
    urls = URL_RE.findall(arg)
    if not urls:
        return await reply(event, "Usage: <code>/forget &lt;url&gt;</code>")
    db.x("DELETE FROM videos WHERE url_hash=?", (url_hash(urls[0]),))
    await reply(event, "🧽 Forgotten — that URL can be posted again.")


@command("delpost")
async def c_delpost(event, arg):
    if not arg.strip().isdigit():
        return await reply(event, "Usage: <code>/delpost &lt;job id&gt;</code>")
    await delete_post(event, int(arg))


async def delete_post(event, jid: int):
    job = get_job(jid)
    if not job or not job.post_id:
        return await reply(event, "That job has no posted message.")
    try:
        ent = await get_channel()
        await client.delete_messages(ent, job.post_id)
        db.x("DELETE FROM videos WHERE job_id=? OR post_id=?", (jid, job.post_id))
        job.post_id = None
        db_job(job)
        await reply(event, f"🗑 Deleted the post of <code>#{jid}</code> from the channel.")
    except Exception as e:
        await reply(event, f"❌ Could not delete: {esc(trunc(e, 150))}")


@command("export")
async def c_export(event, arg):
    path = os.path.join(DATA_DIR, "history.csv")
    rows = db.q("SELECT * FROM videos ORDER BY created_at")
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["date", "title", "url", "post_id", "size_bytes", "duration_s"])
        for r in rows:
            w.writerow([datetime.fromtimestamp(r["created_at"]).isoformat(), r["title"], r["url"],
                        r["post_id"], r["size"], r["duration"]])
    await client.send_file(event.chat_id, path, caption=f"📤 {len(rows)} posts")


@command("testchannel", "test")
async def c_test(event, arg):
    m = await event.respond("🧪 Testing…")
    await m.edit(await channel_test(), parse_mode="html")


@command("channel")
async def c_channel(event, arg):
    await reply(event, f"📢 Current channel: <code>{esc(S('channel', DEFAULT_CHANNEL))}</code>\n"
                       f"Change: <code>/setchannel @name</code>")


@command("setchannel")
async def c_setchannel(event, arg):
    if not arg.strip():
        return await reply(event, "Usage: <code>/setchannel @channelname</code> (bot must be admin)")
    old = S("channel", DEFAULT_CHANNEL)
    set_S("channel", arg.strip())
    CH_CACHE.clear()
    m = await event.respond("🧪 Checking new channel…")
    text = await channel_test()
    if "all good" not in text:
        set_S("channel", old)
        CH_CACHE.clear()
        text += f"\n\n↩️ Reverted to <code>{esc(old)}</code>"
    await m.edit(text, parse_mode="html")


@command("settings")
async def c_settings(event, arg):
    await send_view(event, view_settings())


@command("quality")
async def c_quality(event, arg):
    a = arg.strip().lower().rstrip("p")
    if a not in ("best", "1080", "720", "480", "360", "240"):
        return await reply(event, "Usage: <code>/quality best|1080|720|480|360|240</code>")
    set_S("quality", a)
    await reply(event, f"🎚 Max quality for page links: <b>{a}</b>")


@command("caption")
async def c_caption(event, arg):
    if arg.strip().lower() in ("", "off", "none", "clear"):
        set_S("caption", "")
        return await reply(event, "📝 Caption: <b>none</b> (posts have no caption)")
    set_S("caption", arg.strip()[:900])
    await reply(event, "📝 Caption set. Use <code>/caption off</code> to remove.")


@command("sendas")
async def c_sendas(event, arg):
    a = arg.strip().lower()
    if a not in ("video", "file"):
        return await reply(event, "Usage: <code>/sendas video|file</code>")
    set_S("as_doc", "1" if a == "file" else "0")
    await reply(event, f"📤 Sending as <b>{a}</b>")


@command("delay")
async def c_delay(event, arg):
    if not arg.strip().isdigit() or int(arg) > 3600:
        return await reply(event, "Usage: <code>/delay &lt;seconds 0-3600&gt;</code> (gap between posts)")
    set_S("delay", str(int(arg)))
    await reply(event, f"⏳ Gap between posts: <b>{int(arg)}s</b>")


@command("notify")
async def c_notify(event, arg):
    on = arg.strip().lower() not in ("off", "0", "no")
    set_S("notify", "1" if on else "0")
    await reply(event, "🔔 Notifications " + ("on" if on else "off"))


@command("stats")
async def c_stats(event, arg):
    await send_view(event, view_stats())


@command("disk")
async def c_disk(event, arg):
    u = shutil.disk_usage(DATA_DIR)
    used = 0
    for root, _, files in os.walk(DL_DIR):
        for f in files:
            try:
                used += os.path.getsize(os.path.join(root, f))
            except OSError:
                pass
    await reply(event, f"💾 <b>Disk</b>\nTotal <code>{human(u.total)}</code> · Free <code>{human(u.free)}</code>\n"
                       f"Temp downloads: <code>{human(used)}</code>")


@command("cleanup")
async def c_cleanup(event, arg):
    keep = {f"job_{j.id}" for j in active_jobs()}
    n = 0
    for name in os.listdir(DL_DIR):
        if name not in keep:
            shutil.rmtree(os.path.join(DL_DIR, name), ignore_errors=True)
            n += 1
    await reply(event, f"🧹 Removed {n} leftover folder(s).")


@command("ping")
async def c_ping(event, arg):
    t = time.perf_counter()
    m = await event.respond("🏓 …")
    await m.edit(f"🏓 Pong · <code>{(time.perf_counter() - t) * 1000:.0f} ms</code>", parse_mode="html")


@command("id")
async def c_id(event, arg):
    await reply(event, f"🆔 You: <code>{event.sender_id}</code>\nChat: <code>{event.chat_id}</code>")


@command("info")
async def c_info(event, arg):
    urls = URL_RE.findall(arg)
    if not urls:
        return await reply(event, "Usage: <code>/info &lt;url&gt;</code>")
    url = urls[0]
    m = await event.respond("🔎 Checking…")

    def run():
        import yt_dlp
        o = {"quiet": True, "no_warnings": True, "noplaylist": True,
             "playlist_items": "1", "http_headers": {"User-Agent": UA}}
        o.update(ytdlp_impersonation())
        with yt_dlp.YoutubeDL(o) as ydl:
            return ydl.extract_info(url, download=False)

    try:
        info = await asyncio.to_thread(run)
        if info and info.get("entries"):
            info = next((e for e in info["entries"] if e), info)
        size = info.get("filesize") or info.get("filesize_approx") or 0
        text = (f"✅ <b>Link works (yt-dlp)</b>\n🎞 {esc(trunc(info.get('title') or '?', 60))}\n"
                f"⏱ {fmt_time(info.get('duration'))} · 🎬 {info.get('height') or '?'}p · "
                f"📦 {human(size) if size else 'size unknown'}\n🌐 {esc(info.get('extractor_key') or '?')}")
    except Exception as e:
        cands = await scrape_candidates(url)
        if cands:
            text = (f"✅ <b>Page scan found {len(cands)} video source(s)</b>\n"
                    f"<code>{esc(trunc(cands[0], 120))}</code>\n<i>yt-dlp alone said: {esc(trunc(e, 100))}</i>")
        else:
            text = f"❌ <b>Nothing downloadable found.</b>\n<code>{esc(trunc(e, 200))}</code>"
    await m.edit(text, parse_mode="html")


@command("cookies")
async def c_cookies(event, arg):
    if arg.strip().lower() == "clear":
        try:
            os.remove(COOKIES_PATH)
        except OSError:
            pass
        return await reply(event, "🍪 cookies.txt removed.")
    have = os.path.exists(COOKIES_PATH)
    await reply(event, f"🍪 cookies.txt: <b>{'installed' if have else 'not set'}</b>\n"
                       f"To use login cookies for a site, send me a file named <code>cookies.txt</code> "
                       f"(Netscape format). <code>/cookies clear</code> removes it.")


@command("updateytdlp")
async def c_update(event, arg):
    m = await event.respond("⬆️ Updating yt-dlp…")
    proc = await asyncio.create_subprocess_exec(
        sys.executable, "-m", "pip", "install", "-U", "--no-cache-dir", "yt-dlp[default,curl-cffi]",
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT)
    out, _ = await proc.communicate()
    await m.edit(f"<pre>{esc(out.decode(errors='ignore')[-500:])}</pre>\n🔄 Restarting…", parse_mode="html")
    await asyncio.sleep(1)
    os._exit(0)  # Render restarts the worker automatically; unfinished jobs are recovered


@command("restart")
async def c_restart(event, arg):
    await reply(event, "🔄 Restarting… unfinished jobs resume automatically.")
    await asyncio.sleep(1)
    os._exit(0)


@command("save")
async def c_save(event, arg):
    urls = URL_RE.findall(arg)
    if not urls:
        return await reply(event, "Usage: <code>/save &lt;url&gt;</code>  (or just /link)")
    await save_links(event, urls)


@command("send", "now")
async def c_send(event, arg):
    urls = URL_RE.findall(arg)
    if not urls:
        return await reply(event, "Usage: <code>/send &lt;url&gt;</code> — posts right away")
    await handle_links(event, urls)


@command("saves", "saved")
async def c_saves(event, arg):
    q = arg.strip()
    if not q:
        return await send_view(event, view_saves("s", 0))
    like = f"%{q}%"
    rows = db.q("SELECT * FROM saves WHERE title LIKE ? OR url LIKE ? ORDER BY id DESC LIMIT 12", (like, like))
    btns = [[Button.inline(f"{'📥' if r['status'] == 'saved' else '✅'} {trunc(r['title'] or slug_title(r['url']), 42)}",
                           f"sv:o:{r['id']}")] for r in rows]
    btns.append([Button.inline("💾 All saves", "sv:l:s:0")])
    await reply(event, f"🔎 <b>{len(rows)}</b> saved match(es) for <code>{esc(trunc(q, 30))}</code>", btns)


@command("unsave")
async def c_unsave(event, arg):
    if not arg.strip().isdigit():
        return await reply(event, "Usage: <code>/unsave &lt;id&gt;</code>")
    db.x("DELETE FROM saves WHERE id=?", (int(arg),))
    mark_dirty()
    await reply(event, f"🗑 Removed saved <code>#{int(arg)}</code> (if it existed).")


@command("mode")
async def c_mode(event, arg):
    a = arg.strip().lower()
    if a not in ("save", "send"):
        now = "<b>saved for later</b>" if S("mode", "save") == "save" else "<b>posted right away</b>"
        return await reply(event, f"🔗 /link currently: {now}\n"
                                  f"<code>/mode save</code> — /link saves for later\n"
                                  f"<code>/mode send</code> — /link posts right away")
    set_S("mode", a)
    await reply(event, "💾 /link now <b>saves</b> links for later (see /saves)." if a == "save"
                else "📤 /link now <b>posts right away</b>.")


@command("backup")
async def c_backup(event, arg):
    await send_backup(manual=True)


# =================================================================== handlers
async def on_message(event):
    try:
        msg = event.message
        text = (event.raw_text or "").strip()
        if msg.file and msg.file.name == "cookies.txt":
            await msg.download_media(COOKIES_PATH)
            return await reply(event, "🍪 cookies.txt saved. It will be used for page links.")
        if msg.file and (msg.file.name or "").lower().endswith(".json"):
            path = await msg.download_media(os.path.join(DATA_DIR, "import.json"))
            try:
                added, skipped = import_saves(path)
            except Exception as e:
                return await reply(event, f"❌ Not a valid saves backup: <code>{esc(trunc(e, 120))}</code>")
            return await reply(event, f"♻️ Restored <b>{added}</b> saved link(s) ({skipped} skipped).",
                               [[Button.inline("💾 Open saves", "sv:l:s:0")]])
        if msg.video or (msg.document and (msg.file.mime_type or "").startswith("video/")):
            ent = await get_channel()
            m = await client.send_file(ent, msg.media, caption=S("caption", "") or None)
            bump("posted")
            link = post_link(ent, m.id)
            return await reply(event, "✅ Posted your file to the channel." + (f"\n{link}" if link else ""))
        if text.startswith("/"):
            head, _, arg = text.partition(" ")
            if "\n" in head:
                head, _, rest = text.partition("\n")
                arg = rest
            cmd = head[1:].split("@")[0].lower()
            fn = COMMANDS.get(cmd)
            if not fn:
                return await reply(event, "Unknown command. Try /help")
            return await fn(event, arg.strip())
        urls = URL_RE.findall(text)
        if urls:
            return await route_links(event, urls)
        await reply(event, "Send me a video link, or /help")
    except Exception as e:
        log.exception("handler error")
        try:
            await reply(event, f"⚠️ Error: <code>{esc(trunc(f'{type(e).__name__}: {e}', 300))}</code>")
        except Exception:
            pass


async def on_callback(event):
    try:
        data = event.data.decode()
        kind, _, rest = data.partition(":")
        if kind == "sv":
            return await on_saves_callback(event, rest)
        if kind == "noop":
            return await event.answer()
        if kind == "v":
            await event.answer()
            return await send_view(event, await build_view(rest))
        if kind == "act":
            if rest == "test":
                await event.answer("Testing…")
                await event.edit(await channel_test(), buttons=BACK, parse_mode="html")
            elif rest in ("pause", "resume"):
                (RUN.clear if rest == "pause" else RUN.set)()
                set_S("paused", "1" if rest == "pause" else "0")
                await event.answer("Paused" if rest == "pause" else "Resumed")
                await send_view(event, view_menu())
            elif rest == "clear":
                jobs = queued_jobs()
                for j in jobs:
                    await cancel_job(j)
                await event.answer(f"Cleared {len(jobs)}")
                await send_view(event, view_queue())
            elif rest == "retryall":
                n = await retry_all_failed()
                await event.answer(f"Re-queued {n}")
                await send_view(event, view_errors())
            return
        if kind == "set":
            what, _, val = rest.partition(":")
            key = {"q": "quality", "as": "as_doc", "d": "delay", "n": "notify",
                   "m": "mode", "b": "autobackup"}.get(what)
            if key:
                set_S(key, val)
            await event.answer("Saved")
            return await send_view(event, view_settings())
        jid = int(rest) if rest.isdigit() else 0
        job = get_job(jid) if jid else None
        if kind == "cancel":
            if job and job.status in ("queued", "running", "retrying"):
                await event.answer("Cancelling…")
                await cancel_job(job)
                if event.message_id != job.msg_id:
                    await send_view(event, view_queue())
            else:
                await event.answer("Not active", alert=False)
        elif kind == "retry" and job:
            await event.answer("Re-queued")
            await requeue(job)
        elif kind == "force" and job:
            await event.answer("Posting anyway")
            await requeue(job, force=True)
        elif kind == "dismiss":
            await event.answer()
            await event.delete()
        elif kind == "del" and job:
            await event.answer()
            await event.edit(f"🗑 Delete the channel post of <code>#{job.id}</code>?", parse_mode="html",
                             buttons=[[Button.inline("✅ Yes, delete", f"delok:{job.id}"),
                                       Button.inline("↩️ No", "v:menu")]])
        elif kind == "delok" and job:
            await event.answer("Deleting…")
            await delete_post(event, job.id)
        else:
            await event.answer()
    except Exception as e:
        log.exception("callback error")
        try:
            await event.answer(f"Error: {trunc(e, 150)}", alert=True)
        except Exception:
            pass


# ======================================================================= main
async def recover_jobs() -> int:
    rows = db.q("SELECT * FROM jobs WHERE status IN ('queued','running','retrying') ORDER BY id")
    for r in rows:
        job = get_job(r["id"])
        job.status, job.attempts = "queued", 0
        db_job(job)
        await QUEUE.put(job.id)
        await set_status(job, f"♻️ <b>Recovered after restart</b>   <code>#{job.id}</code>", cancel_btn(job))
    return len(rows)


async def keepalive():
    """Free Render web services sleep after 15 min without inbound HTTP."""
    while True:
        await asyncio.sleep(540)
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=20)) as s:
                async with s.get(SELF_URL + "/health") as r:
                    await r.read()
        except Exception as e:
            log.debug("keepalive ping failed: %s", e)


async def start_web():
    if not PORT:
        return

    async def ok(_request):
        return web.Response(text="ok")

    app = web.Application()
    app.router.add_get("/", ok)
    app.router.add_get("/health", ok)
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "0.0.0.0", PORT).start()
    log.info("Health server listening on :%s", PORT)
    if SELF_URL:
        asyncio.create_task(keepalive())


async def main():
    global client, QUEUE, RUN, db
    if not (BOT_TOKEN and API_ID and API_HASH):
        log.error("Missing BOT_TOKEN / API_ID / API_HASH. Get API_ID + API_HASH at https://my.telegram.org")
        sys.exit(1)
    await start_web()
    os.makedirs(DL_DIR, exist_ok=True)
    for name in os.listdir(DL_DIR):  # leftovers from a crash
        shutil.rmtree(os.path.join(DL_DIR, name), ignore_errors=True)
    db = DB(DB_PATH)
    QUEUE, RUN = asyncio.Queue(), asyncio.Event()
    if S("paused", "0") != "1":
        RUN.set()

    client = TelegramClient(SESSION_PATH, API_ID, API_HASH, connection_retries=10, retry_delay=3)
    await client.start(bot_token=BOT_TOKEN)
    me = await client.get_me()
    # Owner only: every other sender is silently ignored.
    client.add_event_handler(on_message, events.NewMessage(
        incoming=True, from_users=OWNER_ID, func=lambda e: e.is_private))
    client.add_event_handler(on_callback, events.CallbackQuery(func=lambda e: e.sender_id == OWNER_ID))

    for i in range(MAX_CONCURRENT):
        asyncio.create_task(worker(i))
    asyncio.create_task(backup_loop())
    recovered = await recover_jobs()
    loop = asyncio.get_running_loop()
    try:
        loop.add_signal_handler(signal.SIGTERM, lambda: asyncio.ensure_future(client.disconnect()))
    except NotImplementedError:
        pass
    log.info("Online as @%s · owner=%s · channel=%s · max file %s MB",
             me.username, OWNER_ID, DEFAULT_CHANNEL, MAX_FILE_MB)
    try:
        await client.send_message(
            OWNER_ID, f"🟢 <b>{BOT_NAME}</b> online\n📢 <code>{esc(S('channel', DEFAULT_CHANNEL))}</code>"
                      f" · max {MAX_FILE_MB} MB" + (f"\n♻️ Recovered {recovered} job(s)" if recovered else "")
                      + f"\n💾 Saved videos: {saves_counts()[0]}"
                      + "\nSend /testchannel to verify channel access.", parse_mode="html")
    except Exception as e:
        log.info("could not DM owner yet (press /start in the bot once): %s", e)
    await client.run_until_disconnected()


if __name__ == "__main__":
    asyncio.run(main())
