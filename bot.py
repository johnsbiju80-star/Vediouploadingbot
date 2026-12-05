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

try:  # paid-media (Telegram Stars) needs a recent Telethon
    from telethon import functions, types, utils
    PAID_OK = hasattr(types, "InputMediaPaidMedia")
except ImportError:  # pragma: no cover
    functions = types = utils = None
    PAID_OK = False
import random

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


DEFAULT_FREE_CAPTION = "🎬 {title}\n📺 {quality} · ⏱ {duration}"
DEFAULT_STAR_CAPTION = "🔒 Unlock 4K Ultra HD Premium Video\n💎 {title}\n⭐ {price} Stars to unlock"
PLACEHOLDERS = "{title}  {quality}  {duration}  {size}  {price}"


def quality_label(h) -> str:
    h = int(h or 0)
    if h >= 2000:
        return "4K Ultra HD"
    if h >= 1000:
        return "Full HD"
    if h >= 700:
        return "HD"
    return "HD" if not h else "SD"


def render_caption(kind: str, title: str, duration=0, height=0, size=0, price=0) -> str | None:
    """kind = 'free' | 'star'. Returns None when the caption is switched off."""
    key, default = ("star_caption", DEFAULT_STAR_CAPTION) if kind == "star" else ("caption", DEFAULT_FREE_CAPTION)
    tpl = S_opt(key)
    tpl = default if tpl is None else tpl
    if tpl.strip().lower() in ("", "off", "none"):
        return None
    vals = {"title": title or "Video", "quality": quality_label(height),
            "duration": fmt_time(duration) if duration else "", "size": human(size) if size else "",
            "price": str(price or ""), "stars": str(price or "")}
    for k, v in vals.items():
        tpl = tpl.replace("{" + k + "}", v)
    return tpl.strip()[:1000] or None


def default_price() -> int:
    try:
        return max(1, min(10000, int(S("price", "50"))))
    except ValueError:
        return 50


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
                CREATE TABLE IF NOT EXISTS previews(
                    job_id INTEGER PRIMARY KEY, url TEXT, fp TEXT, title TEXT, size INTEGER,
                    duration REAL, w INTEGER, h INTEGER, chat_id INTEGER, dm_msg_id INTEGER,
                    status TEXT DEFAULT 'pending', created_at REAL);
                CREATE TABLE IF NOT EXISTS paid_posts(
                    post_id INTEGER PRIMARY KEY, job_id INTEGER, price INTEGER, title TEXT,
                    url TEXT, created_at REAL);
                CREATE TABLE IF NOT EXISTS purchases(
                    id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER, payload TEXT,
                    name TEXT, created_at REAL);
            """)
            for col in ("preview INTEGER", "stars INTEGER"):
                try:
                    self.con.execute("ALTER TABLE jobs ADD COLUMN " + col)
                except sqlite3.OperationalError:
                    pass  # column already exists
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

    def xr(self, sql: str, args=()) -> int:
        """Execute and return the number of rows changed."""
        with self.lock:
            cur = self.con.execute(sql, args)
            self.con.commit()
            return cur.rowcount


def S(key: str, default: str = "") -> str:
    r = db.one("SELECT value FROM kv WHERE key=?", (key,))
    return r["value"] if r else default


BACKUP_KEYS = ("caption", "star_caption", "price", "post_stars", "mode", "preview", "quality",
               "as_doc", "delay", "notify", "autobackup", "channel")


def S_opt(key: str):
    """Like S() but returns None when the key was never set."""
    r = db.one("SELECT value FROM kv WHERE key=?", (key,))
    return r["value"] if r else None


def set_S(key: str, value: str):
    db.x("INSERT OR REPLACE INTO kv(key,value) VALUES(?,?)", (key, value))
    if key in BACKUP_KEYS:
        mark_dirty()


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
        self.preview: bool | None = None  # None = follow the Settings toggle
        self.stars: int | None = None     # None = free post
        self.work_time = 0.0


def db_job(job: Job, finished: bool = False):
    db.x("UPDATE jobs SET status=?,attempts=?,error=?,force=?,title=?,size=?,post_id=?,preview=?,stars=?,"
         "finished_at=COALESCE(?,finished_at) WHERE id=?",
         (job.status, job.attempts, job.error, int(job.force), job.title, job.size,
          job.post_id, None if job.preview is None else int(job.preview), job.stars,
          time.time() if finished else None, job.id))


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
    j.preview = None if r["preview"] is None else bool(r["preview"])
    j.stars = r["stars"]
    JOBS[jid] = j
    return j


def prune_jobs():
    if len(JOBS) > 300:
        done = sorted(j.id for j in JOBS.values()
                      if j.status in ("done", "failed", "cancelled", "duplicate", "discarded"))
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
async def upload(job: Job, ent, path: str, meta: dict, thumb, preview_caption: str | None = None,
                 buttons=None, force_video: bool = False, silent: bool = False):
    prog = job.prog
    caption = preview_caption or render_caption(
        "free", job.title, meta["duration"], meta["height"], os.path.getsize(path))
    as_doc = S("as_doc", "0") == "1" and not force_video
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
                thumb=thumb, supports_streaming=not as_doc, progress_callback=cb,
                buttons=buttons, parse_mode="html" if preview_caption else None, silent=silent)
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
            new = await client.send_file(ent, m.media, caption=render_caption(
                "free", row["title"] or "", row["duration"] or 0, 0, row["size"] or 0))
            bump("reposts")
            return {"post_id": new.id, "size": row["size"] or 0, "duration": row["duration"] or 0,
                    "w": 0, "h": 0, "cached": True, "title": row["title"] or ""}
    except Exception as e:
        log.info("cached repost failed (%s), downloading again", e)
    return None


async def send_preview(job: Job, path: str, meta: dict, thumb, fp: str) -> dict:
    """Upload the finished video to the OWNER's chat first; the channel post reuses it (no 2nd upload)."""
    info = [human(job.size), fmt_time(meta["duration"])]
    if meta["width"]:
        info.append(f"{meta['width']}×{meta['height']}")
    cap = (f"👁 <b>Preview</b>   <code>#{job.id}</code>\n🎞 <i>{esc(trunc(job.title, 60))}</i>\n"
           f"📦 {' · '.join(info)}\n\nPost it free, or sell it for ⭐ Stars?")
    msg = await upload(job, job.chat_id, path, meta, thumb, preview_caption=cap,
                       buttons=preview_buttons(job.id), force_video=True)
    db.x("INSERT OR REPLACE INTO previews(job_id,url,fp,title,size,duration,w,h,chat_id,dm_msg_id,"
         "status,created_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
         (job.id, job.url, fp, job.title, job.size, meta["duration"], meta["width"], meta["height"],
          job.chat_id, msg.id, "pending", time.time()))
    return {"preview": True, "size": job.size, "title": job.title}


async def finish_review(job: Job):
    job.status = "review"
    job.work_time = time.monotonic() - job.started
    db_job(job)
    await set_status(job, f"👁 <b>Preview ready</b>   <code>#{job.id}</code>\n"
                          f"Watch the video below, then tap <b>✅ Post free</b>, <b>⭐ Post for Stars</b> or <b>🗑 Discard</b>.",
                     [[Button.inline("🗑 Discard", f"pv:no:{job.id}")]])


def preview_buttons(jid: int):
    return [[Button.inline("✅ Post free", f"pv:ok:{jid}"), Button.inline("⭐ Post for Stars", f"pv:st:{jid}")],
            [Button.inline("🗑 Discard", f"pv:no:{jid}")]]


def price_buttons(jid: int):
    d = default_price()
    rows = [[Button.inline(f"⭐ {d}  (default)", f"pv:sp:{jid}:{d}")]]
    presets = [x for x in (10, 25, 50, 100, 250, 500) if x != d]
    for i in range(0, len(presets), 3):
        rows.append([Button.inline(f"⭐ {x}", f"pv:sp:{jid}:{x}") for x in presets[i:i + 3]])
    rows.append([Button.inline("✏️ Custom price", f"pv:cu:{jid}"), Button.inline("⬅ Back", f"pv:bk:{jid}")])
    return rows


def record_post(jid, url, post_id, size, fp, title, duration, price=None):
    db.x("INSERT OR REPLACE INTO videos(url_hash,url,job_id,post_id,channel,size,fp,title,duration,"
         "created_at) VALUES(?,?,?,?,?,?,?,?,?,?)",
         (url_hash(url), url, jid, post_id, S("channel", DEFAULT_CHANNEL), size, fp, title, duration, time.time()))
    if price and post_id:
        db.x("INSERT OR REPLACE INTO paid_posts(post_id,job_id,price,title,url,created_at) VALUES(?,?,?,?,?,?)",
             (post_id, jid, price, title, url, time.time()))
        bump("paid_posts")
    bump("posted")
    bump("bytes", size or 0)
    mark_dirty()


def find_msg_id(res):
    for u in getattr(res, "updates", None) or []:
        i = getattr(getattr(u, "message", None), "id", None)
        if i:
            return i
    return getattr(res, "id", None)


async def post_paid(ent, dm_msg, price: int, caption: str | None, jid: int):
    """Post the already-uploaded video (a message in the owner's chat) as a Stars-locked paid post."""
    if not PAID_OK:
        raise BotError("Paid posts need a newer Telethon. Redeploy the bot (it installs the latest) and retry.",
                       fatal=True)
    if not (dm_msg.media and getattr(dm_msg.media, "document", None) and dm_msg.video):
        raise BotError("Paid posts need a video upload (not a file).", fatal=True)
    inner = types.InputMediaDocument(id=utils.get_input_document(dm_msg.media.document))
    try:
        media = types.InputMediaPaidMedia(stars_amount=price, extended_media=[inner], payload=f"p{jid}")
    except TypeError:  # older layer without 'payload'
        media = types.InputMediaPaidMedia(stars_amount=price, extended_media=[inner])
    try:
        peer = await client.get_input_entity(ent)
        res = await client(functions.messages.SendMediaRequest(
            peer=peer, media=media, message=caption or "", random_id=random.randrange(1 << 62)))
    except errors.RPCError as e:
        raise BotError(f"Telegram refused the paid post: {type(e).__name__}. Is the channel allowed to "
                       f"sell paid media, and is the bot an admin with 'Post messages'?", fatal=True)
    return find_msg_id(res)


async def post_paid_direct(job: Job, ent, path: str, meta: dict, thumb, fp: str, price: int) -> dict:
    """Upload once to the owner's chat (silently), turn it into a paid channel post, remove the copy."""
    dm = await upload(job, job.chat_id, path, meta, thumb, force_video=True, silent=True)
    mid = await post_paid(ent, dm, price, render_caption(
        "star", job.title, meta["duration"], meta["height"], job.size, price), job.id)
    try:
        await client.delete_messages(job.chat_id, dm.id)
    except Exception:
        pass
    record_post(job.id, job.url, mid, job.size, fp, job.title, meta["duration"], price)
    return {"post_id": mid, "size": job.size, "duration": meta["duration"], "w": meta["width"],
            "h": meta["height"], "cached": False, "title": job.title, "stars": price}


async def post_from_preview(jid: int, price: int | None) -> bool:
    """Approve a preview: free (price=None) or paid. Reuses the upload already in the owner's chat."""
    pv = db.one("SELECT * FROM previews WHERE job_id=?", (jid,))
    if not pv:
        raise BotError("Preview not found.")
    if not db.xr("UPDATE previews SET status='posting' WHERE job_id=? AND status='pending'", (jid,)):
        return False
    try:
        ent = await get_channel()
        m = await client.get_messages(pv["chat_id"], ids=pv["dm_msg_id"])
        if not m or not m.media:
            raise BotError("The preview message is gone. Send the link again.")
        if price:
            mid = await post_paid(ent, m, price, render_caption(
                "star", pv["title"], pv["duration"] or 0, pv["h"] or 0, pv["size"] or 0, price), jid)
        else:
            mid = (await client.send_file(ent, m.media, caption=render_caption(
                "free", pv["title"], pv["duration"] or 0, pv["h"] or 0, pv["size"] or 0))).id
    except Exception:
        db.x("UPDATE previews SET status='pending' WHERE job_id=?", (jid,))
        raise
    record_post(jid, pv["url"], mid, pv["size"], pv["fp"], pv["title"], pv["duration"], price)
    db.x("UPDATE previews SET status='posted' WHERE job_id=?", (jid,))
    job = get_job(jid)
    res = {"post_id": mid, "size": pv["size"], "duration": pv["duration"], "w": pv["w"], "h": pv["h"],
           "cached": False, "title": pv["title"], "stars": price}
    if job:
        await finish_ok(job, res)
    try:
        link = post_link(await get_channel(), mid)
    except Exception:
        link = None
    row = ([Button.url("🔗 Open post", link)] if link else []) + [Button.inline("🗑 Delete post", f"del:{jid}")]
    await safe_edit(pv["chat_id"], pv["dm_msg_id"],
                    f"✅ <b>Posted{f' for ⭐ {price} Stars' if price else ' free'}</b>   <code>#{jid}</code>", [row])
    return True


async def on_preview_callback(event, rest: str):
    parts = rest.split(":")
    act, jid = parts[0], int(parts[1] or 0)
    pv = db.one("SELECT * FROM previews WHERE job_id=?", (jid,))
    if not pv:
        return await event.answer("Preview not found.", alert=True)
    if act == "no":
        if not db.xr("UPDATE previews SET status='discarded' WHERE job_id=? AND status='pending'", (jid,)):
            return await event.answer("Already handled.")
        job = get_job(jid)
        if job:
            job.status = "discarded"
            db_job(job, True)
            await set_status(job, f"🗑 <b>Discarded</b>   <code>#{jid}</code>",
                             [[Button.inline("🔁 Try again", f"retry:{jid}"),
                               Button.inline("🧹 Dismiss", f"dismiss:{jid}")]])
        await event.answer("Discarded")
        try:
            await event.delete()
        except Exception:
            pass
        return
    if pv["status"] != "pending":
        return await event.answer("Already posted or in progress.")
    if act == "st":
        await event.answer()
        return await client.edit_message(pv["chat_id"], pv["dm_msg_id"], buttons=price_buttons(jid))
    if act == "bk":
        await event.answer()
        return await client.edit_message(pv["chat_id"], pv["dm_msg_id"], buttons=preview_buttons(jid))
    if act == "cu":
        STATE["await_price"] = (jid, time.time())
        await event.answer()
        return await reply(event, "✏️ Send the price in Stars as a number (1–10000), e.g. <code>75</code>")
    if act in ("ok", "sp"):
        price = None
        if act == "sp":
            price = int(parts[2])
            if not 1 <= price <= 10000:
                return await event.answer("Price must be 1–10000", alert=True)
        await event.answer("📤 Posting…")
        try:
            await post_from_preview(jid, price)
        except Exception as e:
            await reply(event, f"❌ Could not post: <code>{esc(trunc(e, 250))}</code>")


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
        stars = job.stars if job.stars is not None else (default_price() if S("post_stars", "0") == "1" else None)
        if job.preview is not None:
            want_preview = job.preview
        elif job.stars is not None:
            want_preview = False
        else:
            want_preview = S("preview", "1") == "1"
        if want_preview:
            return await send_preview(job, final, meta, thumb, fp)
        if stars:
            return await post_paid_direct(job, ent, final, meta, thumb, fp, stars)
        msg = await upload(job, ent, final, meta, thumb)
        record_post(job.id, job.url, msg.id, job.size, fp, job.title, meta["duration"])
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
    head = ("Reposted from cache" if res.get("cached") else
            f"Posted for ⭐ {res['stars']} Stars" if res.get("stars") else "Posted to channel")
    L = [f"✅ <b>{head}</b>   <code>#{job.id}</code>"]
    if res.get("title"):
        L.append(f"🎞 <i>{esc(trunc(res['title'], 50))}</i>")
    info = [human(res["size"])] if res.get("size") else []
    if res.get("duration"):
        info.append(fmt_time(res["duration"]))
    if res.get("w"):
        info.append(f"{res['w']}×{res['h']}")
    if info:
        L.append("📦 " + " · ".join(info))
    L.append(f"⏱ Total <code>{fmt_time(job.work_time or (time.monotonic() - job.started))}</code>")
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
            if val.get("preview"):
                return await finish_review(job)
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


async def enqueue(url: str, chat_id: int, force: bool = False, preview: bool | None = None,
                  stars: int | None = None):
    url = url.rstrip(".,);]")
    err = validate_url(url)
    if err:
        await client.send_message(chat_id, f"❌ {esc(err)}\n<code>{esc(trunc(url, 80))}</code>",
                                  parse_mode="html")
        return None
    nu = normalize_url(url)
    if not force:
        for j in JOBS.values():
            if j.status in ("queued", "running", "retrying", "review") and normalize_url(j.url) == nu:
                await client.send_message(chat_id, f"⏳ Already in queue as <code>#{j.id}</code>.",
                                          parse_mode="html")
                return j
    if len(queued_jobs()) >= QUEUE_MAX:
        await client.send_message(chat_id, f"⏳ Queue is full ({QUEUE_MAX}). Try later.")
        return None
    msg = await client.send_message(chat_id, "⏳ Queued…")
    jid = db.x("INSERT INTO jobs(url,status,force,chat_id,msg_id,created_at,preview,stars) VALUES(?,?,?,?,?,?,?,?)",
               (url, "queued", int(force), chat_id, msg.id, time.time(),
                None if preview is None else int(preview), stars))
    job = Job(jid, url, chat_id, msg.id, force)
    job.preview, job.stars = preview, stars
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
        [Button.inline("⭐ Star sales", "v:stars"), Button.inline("📜 History", "v:history")],
        [Button.inline("⚠️ Errors", "v:errors"), Button.inline("❓ Help", "v:help")],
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
            f"👁 Awaiting approval: <code>{db.one('SELECT COUNT(*) c FROM previews WHERE status=?', ('pending',))['c']}</code>\n"
            f"💾 Disk free: <code>{human(free)}</code>\n"
            f"🕒 Uptime: <code>{up // 86400}d {(up % 86400) // 3600}h {(up % 3600) // 60}m</code>",
            [[Button.inline("🔄 Refresh", "v:stats"), Button.inline("⬅ Menu", "v:menu")]])


def view_queue():
    act, q = active_jobs(), queued_jobs()
    paused = " · ⏸ PAUSED" if S("paused", "0") == "1" else ""
    L = [f"📋 <b>Queue</b>{paused}   ({len(q)} waiting · {len(act)} active)"]
    pend = db.one("SELECT COUNT(*) c FROM previews WHERE status='pending'")["c"]
    if pend:
        L.append(f"👁 {pend} preview(s) waiting for your approval (scroll up to the video)")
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
    pv = S("preview", "1") == "1"
    ps = S("post_stars", "0") == "1"
    mark = lambda ok, t: ("✅ " if ok else "") + t  # noqa: E731
    text = (f"⚙️ <b>Settings</b>\n"
            f"📢 Channel: <code>{esc(S('channel', DEFAULT_CHANNEL))}</code>\n"
            f"📝 Captions: /captions   ⭐ Default price: <b>{default_price()}</b> (/price)\n"
            f"⭐ Post as: <b>{'Stars (paid)' if ps else 'free'}</b> by default\n"
            f"🔗 /link: <b>{'saves the link' if mode == 'save' else 'posts right away'}</b>\n"
            f"👁 Preview before posting: <b>{'on' if pv else 'off'}</b>\n"
            f"🎚 Max quality · 📤 send as · ⏳ gap between posts · 🔔 notify · 💾 auto-backup")
    btns = [
        [Button.inline(mark(mode == "save", "💾 Links: save"), "set:m:save"),
         Button.inline(mark(mode == "send", "📤 Links: send now"), "set:m:send")],
        [Button.inline(mark(pv, "👁 Preview: on"), "set:pv:1"), Button.inline(mark(not pv, "Off"), "set:pv:0")],
        [Button.inline(mark(not ps, "🆓 Default: free"), "set:ps:0"),
         Button.inline(mark(ps, f"⭐ Default: {default_price()} Stars"), "set:ps:1")],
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
/send &lt;url&gt; – post right now (with preview if enabled)
/preview &lt;url&gt; – download, then watch it here before posting
/direct &lt;url&gt; – post without a preview
/save · /unsave &lt;id&gt; · /mode save|send · /backup
/force &lt;url&gt; – post even if duplicate
/info &lt;url&gt; – check a link without downloading
Send a video file – I post it to the channel

<b>Queue</b>
/queue · /status – show queue
/cancel &lt;id&gt; · /cancelall · /clearqueue
/pause · /resume
/retry &lt;id&gt; · /retryfailed

<b>Stars &amp; captions</b>
/sendstar [price] &lt;url&gt; – post straight away as a ⭐ paid post
/starinfo – sales, buyers and Stars balance
/price &lt;n&gt; · /starmode on|off – default price / paid by default
/caption · /starcaption · /captions – caption templates

<b>Backup</b>
/uploadsavedfile – restore from a backup file
/backup – send me a backup now
/selftest – test posting to DM and channel

<b>History</b>
/history [n] · /find &lt;text&gt; · /errors
/forget &lt;url&gt; – allow re-posting a URL
/delpost &lt;id&gt; – delete a post from channel
/export – history as CSV

<b>Channel &amp; settings</b>
/testchannel · /channel · /setchannel &lt;@name&gt;
/settings · /quality · /sendas · /delay · /notify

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
    if name == "stars":
        return await view_starinfo()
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
             Button.inline("🗑 Delete", f"sv:x:{row['id']}")],
            [Button.inline("👁 Preview first", f"sv:p:{row['id']}"),
             Button.inline("⚡ Direct", f"sv:f:{row['id']}"),
             Button.inline(f"⭐ {default_price()}", f"sv:t:{row['id']}")]]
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


def backup_data() -> dict:
    return {
        "version": 2, "saved_at": time.time(),
        "saves": saves_export(),
        "settings": {k: S_opt(k) for k in BACKUP_KEYS if S_opt(k) is not None},
        "posted": [dict(r) for r in db.q(
            "SELECT url,post_id,title,size,fp,duration,created_at,channel FROM videos "
            "ORDER BY created_at DESC LIMIT 3000")],
        "paid_posts": [dict(r) for r in db.q("SELECT post_id,job_id,price,title,url,created_at FROM paid_posts")],
    }


def import_backup(path: str) -> dict:
    """Understands: v2 backup (dict), v1 backup (list), or any text/JSON that contains links."""
    with open(path, encoding="utf-8", errors="ignore") as f:
        raw = f.read()
    try:
        data = json.loads(raw)
    except ValueError:
        urls = URL_RE.findall(raw)
        if not urls:
            raise ValueError("no saved links found in that file")
        data = [{"url": u} for u in urls]
    if isinstance(data, list):
        saves, extra = data, {}
    elif isinstance(data, dict):
        saves, extra = data.get("saves") or [], data
    else:
        raise ValueError("unknown backup format")
    res = {"added": 0, "skipped": 0, "posted": 0, "settings": 0, "paid": 0}
    for it in saves:
        if isinstance(it, str):
            it = {"url": it}
        url = (it.get("url") or "").strip() if isinstance(it, dict) else ""
        if not url or validate_url(url):
            res["skipped"] += 1
            continue
        h = url_hash(url)
        if db.one("SELECT 1 FROM saves WHERE url_hash=?", (h,)):
            res["skipped"] += 1
            continue
        st = it.get("status") if it.get("status") in ("saved", "sent") else "saved"
        db.x("INSERT INTO saves(url,url_hash,title,status,created_at,sent_at) VALUES(?,?,?,?,?,?)",
             (url, h, str(it.get("title") or slug_title(url))[:200], st,
              float(it.get("created_at") or time.time()), it.get("sent_at")))
        res["added"] += 1
    for it in extra.get("posted") or []:
        url = (it.get("url") or "") if isinstance(it, dict) else ""
        if url and not validate_url(url):
            db.x("INSERT OR IGNORE INTO videos(url_hash,url,job_id,post_id,channel,size,fp,title,duration,"
                 "created_at) VALUES(?,?,?,?,?,?,?,?,?,?)",
                 (url_hash(url), url, None, it.get("post_id"), it.get("channel"), it.get("size"),
                  it.get("fp"), it.get("title"), it.get("duration"), it.get("created_at") or time.time()))
            res["posted"] += 1
    for it in extra.get("paid_posts") or []:
        if isinstance(it, dict) and it.get("post_id"):
            db.x("INSERT OR IGNORE INTO paid_posts(post_id,job_id,price,title,url,created_at) VALUES(?,?,?,?,?,?)",
                 (it["post_id"], it.get("job_id"), it.get("price") or 0, it.get("title"), it.get("url"),
                  it.get("created_at") or time.time()))
            res["paid"] += 1
    for k, v in (extra.get("settings") or {}).items():
        if k in BACKUP_KEYS and isinstance(v, str):
            db.x("INSERT OR REPLACE INTO kv(key,value) VALUES(?,?)", (k, v))
            res["settings"] += 1
    mark_dirty()
    return res


def restore_text(res: dict) -> str:
    return (f"♻️ <b>Restored</b>\n💾 Saved links: <b>+{res['added']}</b> ({res['skipped']} skipped)\n"
            f"📜 Posted history: +{res['posted']} (for duplicate detection)\n"
            f"⭐ Paid posts: +{res['paid']}\n⚙️ Settings: {res['settings']}")


async def send_backup(manual: bool = False):
    data = backup_data()
    n = len(data["saves"])
    if not (n or data["posted"] or data["paid_posts"]) and not manual:
        return  # never overwrite a good backup with an empty one
    path = os.path.join(DATA_DIR, "saves.json")
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=1)
    m = await client.send_file(
        OWNER_ID, path, silent=not manual,
        caption=f"💾 Backup · {n} saved link(s) · {len(data['posted'])} posted · settings\n"
                f"After a restart the bot restores the pinned backup by itself, or use /uploadsavedfile.")
    try:  # pinned copy = what the bot auto-restores from after a restart
        await client.unpin_message(OWNER_ID)
        await client.pin_message(OWNER_ID, m, notify=False)
    except Exception as e:
        log.info("could not pin backup: %s", e)


async def try_auto_restore(event):
    """First owner message after a restart: if the database is empty, restore the pinned backup."""
    if STATE.get("restore_tried"):
        return
    STATE["restore_tried"] = True
    if functions is None:
        return
    empty = (db.one("SELECT COUNT(*) c FROM saves")["c"] == 0 and db.one("SELECT COUNT(*) c FROM videos")["c"] == 0)
    if not empty:
        return
    try:
        full = await client(functions.users.GetFullUserRequest(await event.get_input_sender()))
        pid = getattr(full.full_user, "pinned_msg_id", None)
        if not pid:
            return
        m = await client.get_messages(event.chat_id, ids=pid)
        if not (m and m.file and (m.file.name or "").lower().endswith(".json")):
            return
        path = await m.download_media(os.path.join(DATA_DIR, "auto_restore.json"))
        res = import_backup(path)
        await reply(event, "🔁 <b>Auto-restore from your pinned backup</b>\n" + restore_text(res),
                    [[Button.inline("💾 Open saves", "sv:l:s:0")]])
    except Exception as e:
        log.info("auto-restore skipped: %s", e)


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
    if act in ("s", "p", "f", "t"):
        row = get(parts[1])
        if not row:
            return await event.answer("Not found")
        job = await enqueue(row["url"], event.chat_id,
                            preview={"s": None, "p": True, "f": False, "t": False}[act],
                            stars=default_price() if act == "t" else None)
        if not job:
            return await event.answer("⚠️ Couldn't queue it (invalid link or queue full)", alert=True)
        dup = job.status == "duplicate"
        await event.answer("♻️ Already posted" if dup else "📤 Queued")
        code = "s" if row["status"] == "saved" else "d"
        text = ("♻️ <b>Already posted earlier</b> — see the message below." if dup else
                f"📤 <b>{'Preparing preview' if job.preview or (job.preview is None and S('preview', '1') == '1') else 'Sending'}"
                f"</b> <code>#{job.id}</code>\nWatch the progress in the message below.")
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


async def handle_links(event, urls: list[str], force: bool = False, preview: bool | None = None,
                       stars: int | None = None):
    seen = set()
    uniq = [u for u in urls if not (u in seen or seen.add(u))]
    if len(uniq) > 50:
        await reply(event, "Only the first 50 links were taken.")
    for u in uniq[:50]:
        await enqueue(u, event.chat_id, force, preview, stars)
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


def _caption_view() -> str:
    free = render_caption("free", "Sample video title", 125, 1080, 150 * 1024 * 1024)
    star = render_caption("star", "Sample video title", 125, 2160, 150 * 1024 * 1024, default_price())
    return (f"📝 <b>Captions</b>\n\n<b>Free posts</b> (/caption):\n<code>{esc(free) if free else 'none'}</code>\n\n"
            f"<b>⭐ Paid posts</b> (/starcaption):\n<code>{esc(star) if star else 'none'}</code>\n\n"
            f"Placeholders: <code>{esc(PLACEHOLDERS)}</code>\n"
            f"Examples:\n<code>/starcaption 🔒 Unlock 4K Ultra HD Premium Video — {{price}} Stars</code>\n"
            f"<code>/caption off</code> · <code>/caption reset</code>")


async def _set_caption(event, key: str, arg: str, label: str):
    a = arg.strip()
    if not a:
        return await reply(event, _caption_view())
    if a.lower() in ("off", "none", "clear"):
        set_S(key, "off")
        return await reply(event, f"📝 {label} caption: <b>off</b>")
    if a.lower() == "reset":
        db.x("DELETE FROM kv WHERE key=?", (key,))
        mark_dirty()
        return await reply(event, f"📝 {label} caption reset to the default.\n\n" + _caption_view())
    set_S(key, a[:900])
    await reply(event, f"✅ {label} caption saved.\n\n" + _caption_view())


@command("caption")
async def c_caption(event, arg):
    await _set_caption(event, "caption", arg, "Free-post")


@command("starcaption", "starcap")
async def c_starcaption(event, arg):
    await _set_caption(event, "star_caption", arg, "⭐ Paid-post")


@command("captions")
async def c_captions(event, arg):
    await reply(event, _caption_view())


@command("price")
async def c_price(event, arg):
    a = arg.strip()
    if not a:
        return await reply(event, f"⭐ Default price: <b>{default_price()}</b> Stars\nChange: <code>/price 75</code>")
    if not a.isdigit() or not 1 <= int(a) <= 10000:
        return await reply(event, "Price must be a number from 1 to 10000.")
    set_S("price", a)
    await reply(event, f"⭐ Default price set to <b>{int(a)}</b> Stars.")


@command("starmode")
async def c_starmode(event, arg):
    a = arg.strip().lower()
    if a not in ("on", "off"):
        cur = "paid (Stars)" if S("post_stars", "0") == "1" else "free"
        return await reply(event, f"Default posting is <b>{cur}</b>.\n<code>/starmode on</code> · <code>/starmode off</code>")
    set_S("post_stars", "1" if a == "on" else "0")
    await reply(event, "⭐ Every post will be a <b>paid post</b> by default." if a == "on"
                else "🆓 Posts are <b>free</b> by default.")


@command("sendstar", "stars")
async def c_sendstar(event, arg):
    urls = URL_RE.findall(arg)
    if not urls:
        return await reply(event, "Usage: <code>/sendstar [price] &lt;url&gt;</code>  e.g. <code>/sendstar 75 https://…</code>")
    m = re.search(r"(?<![\w/.])(\d{1,5})(?![\w/.])", URL_RE.sub(" ", arg))
    price = int(m.group(1)) if m else default_price()
    if not 1 <= price <= 10000:
        return await reply(event, "Price must be 1–10000.")
    await reply(event, f"⭐ Posting as a paid post for <b>{price}</b> Stars (no preview).")
    await handle_links(event, urls, preview=False, stars=price)


@command("uploadsavedfile", "restore")
async def c_uploadsavedfile(event, arg):
    STATE["await_json"] = time.time()
    await reply(event, "📥 <b>Send me the backup file now</b>\n"
                       "Upload the <code>saves.json</code> I gave you (a <code>.txt</code> file with links works too).\n"
                       "I will bring back your saved list, your posted history (duplicate detection) and your settings.")


@command("selftest")
async def c_selftest(event, arg):
    m = await event.respond("🧪 Self-test starting…")
    L = ["🧪 <b>Self-test</b>"]

    async def show():
        await m.edit("\n".join(L), parse_mode="html")

    path = os.path.join(DATA_DIR, "selftest.mp4")
    meta, ent, dm, ch = None, None, None, None
    try:
        proc = await asyncio.create_subprocess_exec(
            "ffmpeg", "-y", "-loglevel", "error", "-f", "lavfi", "-i", "testsrc=duration=3:size=320x240:rate=15",
            "-f", "lavfi", "-i", "sine=frequency=440:duration=3", "-c:v", "libx264", "-pix_fmt", "yuv420p",
            "-c:a", "aac", "-movflags", "+faststart", path,
            stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.PIPE)
        _, err = await proc.communicate()
        if proc.returncode:
            raise RuntimeError(err.decode(errors="ignore")[-200:])
        meta = await ffprobe(path)
        L.append(f"✅ ffmpeg works ({meta['width']}×{meta['height']}, {meta['duration']:.0f}s test clip)")
    except Exception as e:
        L.append(f"❌ ffmpeg: {esc(trunc(e, 150))}")
    await show()
    job = Job(0, "selftest", event.chat_id, 0)
    job.title = "Self-test video"
    if meta:
        try:
            dm = await upload(job, event.chat_id, path, meta, None, preview_caption="🧪 <b>Self-test</b> — this is the "
                              "same upload used for previews", buttons=[[Button.inline("OK", "noop:0")]], force_video=True)
            L.append("✅ Video upload to YOU works (check your chat for the test clip)")
        except Exception as e:
            L.append(f"❌ Upload to your chat failed: <code>{esc(trunc(f'{type(e).__name__}: {e}', 200))}</code>")
        await show()
        try:
            ent = await get_channel()
            ch = await upload(job, ent, path, meta, None, force_video=True)
            L.append(f"✅ Posting to the channel works ({esc(getattr(ent, 'title', S('channel', DEFAULT_CHANNEL)))})")
            try:
                await client.delete_messages(ent, ch.id)
                L.append("✅ Test post removed from the channel again")
            except Exception as e:
                L.append(f"⚠️ Posted but could not delete the test: {esc(trunc(e, 100))}")
        except Exception as e:
            L.append(f"❌ Posting to the channel failed: <code>{esc(trunc(f'{type(e).__name__}: {e}', 200))}</code>")
        await show()
    try:
        from telethon import __version__ as tv
    except Exception:
        tv = "?"
    L.append(f"{'✅' if PAID_OK else '❌'} ⭐ Paid posts supported (Telethon {tv})")
    try:
        import yt_dlp
        try:
            import curl_cffi  # noqa: F401
            cf = "with Cloudflare browser mode"
        except Exception:
            cf = "WITHOUT curl-cffi"
        L.append(f"✅ yt-dlp {yt_dlp.version.__version__} {cf}")
    except Exception as e:
        L.append(f"❌ yt-dlp: {esc(trunc(e, 80))}")
    L.append(f"💾 Disk free: {human(shutil.disk_usage(DATA_DIR).free)} · max file {MAX_FILE_MB} MB")
    await show()
    try:
        os.remove(path)
    except OSError:
        pass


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


@command("preview", "pv")
async def c_preview(event, arg):
    urls = URL_RE.findall(arg)
    if not urls:
        return await reply(event, "Usage: <code>/preview &lt;url&gt;</code> — downloads it and shows it here first")
    await handle_links(event, urls, preview=True)


@command("direct")
async def c_direct(event, arg):
    urls = URL_RE.findall(arg)
    if not urls:
        return await reply(event, "Usage: <code>/direct &lt;url&gt;</code> — posts without a preview")
    await handle_links(event, urls, preview=False)


# ================================================================ stars report
def stars_amount(x) -> int:
    v = getattr(x, "stars", x)
    v = getattr(v, "amount", v)
    try:
        return int(v)
    except Exception:
        return 0


def tx_user(tx):
    return getattr(getattr(getattr(tx, "peer", None), "peer", None), "user_id", None)


def user_label(u, uid) -> str:
    if u is None:
        return f"User {uid}" if uid else "Anonymous"
    name = " ".join(x for x in (getattr(u, "first_name", None), getattr(u, "last_name", None)) if x) or f"User {uid}"
    un = getattr(u, "username", None)
    return name + (f" @{un}" if un else "")


async def fetch_star_data():
    ent = await get_channel()
    peer = await client.get_input_entity(ent)
    status, txs, users, off = None, [], {}, ""
    for _ in range(30):
        r = None
        for kw in ({"inbound": True, "limit": 100}, {"limit": 100}, {"inbound": True}, {}):
            try:
                r = await client(functions.payments.GetStarsTransactionsRequest(peer=peer, offset=off, **kw))
                break
            except TypeError:
                continue
        if r is None:
            raise RuntimeError("this Telethon version cannot read Stars transactions")
        status = status or r
        for u in getattr(r, "users", None) or []:
            users[u.id] = u
        txs += list(getattr(r, "history", None) or [])
        off = getattr(r, "next_offset", None)
        if not off:
            break
    return status, txs, users


async def view_starinfo():
    paid = db.q("SELECT * FROM paid_posts ORDER BY created_at DESC")
    by_post = {r["post_id"]: r for r in paid}
    L = ["⭐ <b>Star sales</b>", f"🔒 Paid posts: <b>{len(paid)}</b> · default price ⭐ {default_price()}"]
    if not PAID_OK:
        L.append("⚠️ This Telethon version has no paid-post support. Redeploy to update it.")
    else:
        try:
            status, txs, users = await fetch_star_data()
            bal = stars_amount(getattr(status, "balance", 0))
            sales = []
            for tx in txs:
                amt = stars_amount(tx)
                mid = getattr(tx, "msg_id", None)
                if amt <= 0 or getattr(tx, "refund", False):
                    continue
                if getattr(tx, "extended_media", None) or mid in by_post:
                    sales.append((tx_user(tx), mid, amt))
            buyers, per = {}, {}
            for uid, mid, amt in sales:
                b = buyers.setdefault(uid, [0, 0])
                b[0] += 1
                b[1] += amt
                v = per.setdefault(mid, [0, 0])
                v[0] += 1
                v[1] += amt
            L.append(f"💰 Channel balance: <b>{bal}</b> ⭐")
            L.append(f"🛒 Purchases: <b>{len(sales)}</b> · 👥 Buyers: <b>{len(buyers)}</b> · "
                     f"Earned: <b>{sum(x[2] for x in sales)}</b> ⭐")
            if sales:
                L.append("\n<b>👥 Top buyers</b>")
                for uid, (n, st) in sorted(buyers.items(), key=lambda kv: -kv[1][1])[:10]:
                    L.append(f"• {esc(user_label(users.get(uid), uid))} — {n} video(s) · {st} ⭐")
                L.append("\n<b>🎞 Best sellers</b>")
                for mid, (n, st) in sorted(per.items(), key=lambda kv: -kv[1][1])[:8]:
                    r = by_post.get(mid)
                    L.append(f"• {esc(trunc((r['title'] if r else None) or 'Video', 34))} — {n} buyer(s) · {st} ⭐")
            else:
                L.append("<i>No purchases yet.</i>")
        except Exception as e:
            L.append(f"\nℹ️ Telegram did not let the bot read this channel's Stars transactions "
                     f"(<code>{esc(trunc(f'{type(e).__name__}: {e}', 120))}</code>).\n"
                     f"Open your channel in Telegram → <b>Statistics</b> / <b>Balance</b> → <b>Transactions</b> "
                     f"to see who bought.")
    pur = db.one("SELECT COUNT(*) c, COUNT(DISTINCT user_id) u FROM purchases")
    if pur["c"]:
        L.append(f"\n🔔 <b>Live purchase alerts</b>: {pur['c']} sale(s) · {pur['u']} buyer(s)")
        for r in db.q("SELECT * FROM purchases ORDER BY id DESC LIMIT 5"):
            L.append(f"• {esc(r['name'])} · {ts(r['created_at'])}")
    if paid:
        L.append("\n<b>🔒 Latest paid posts</b>")
        for r in paid[:5]:
            L.append(f"• {esc(trunc(r['title'] or 'Video', 34))} — ⭐ {r['price']}")
    return trunc("\n".join(L), 3900), [[Button.inline("🔄 Refresh", "v:stars"), Button.inline("⬅ Menu", "v:menu")]]


async def on_raw_purchase(update):
    """Live alert when Telegram tells the bot that someone unlocked a paid post."""
    try:
        uid = update.user_id
        payload = getattr(update, "payload", "") or ""
        name = f"User {uid}"
        try:
            name = user_label(await client.get_entity(uid), uid)
        except Exception:
            pass
        db.x("INSERT INTO purchases(user_id,payload,name,created_at) VALUES(?,?,?,?)",
             (uid, payload, name, time.time()))
        title = ""
        if payload.startswith("p") and payload[1:].isdigit():
            r = db.one("SELECT title, price FROM paid_posts WHERE job_id=?", (int(payload[1:]),))
            if r:
                title = f" “{r['title']}” (⭐ {r['price']})"
        await client.send_message(OWNER_ID, f"⭐ <b>New purchase!</b>\n{esc(name)} unlocked{esc(title)}",
                                  parse_mode="html")
    except Exception:
        log.exception("purchase alert failed")


@command("starinfo", "starsales")
async def c_starinfo(event, arg):
    m = await event.respond("⭐ Checking Telegram…")
    text, btns = await view_starinfo()
    await m.edit(text, buttons=btns, parse_mode="html", link_preview=False)


# =================================================================== handlers
async def on_message(event):
    try:
        msg = event.message
        text = (event.raw_text or "").strip()
        await try_auto_restore(event)
        aw = STATE.get("await_price")
        if aw and text:
            STATE.pop("await_price", None)
            if text.isdigit() and time.time() - aw[1] < 600:
                price = int(text)
                if not 1 <= price <= 10000:
                    return await reply(event, "Price must be 1–10000. Tap ⭐ Post for Stars again.")
                await reply(event, f"📤 Posting for ⭐ <b>{price}</b> Stars…")
                try:
                    await post_from_preview(aw[0], price)
                except Exception as e:
                    await reply(event, f"❌ Could not post: <code>{esc(trunc(e, 250))}</code>")
                return
        if msg.file and msg.file.name == "cookies.txt":
            await msg.download_media(COOKIES_PATH)
            return await reply(event, "🍪 cookies.txt saved. It will be used for page links.")
        fname = (msg.file.name or "").lower() if msg.file else ""
        if fname.endswith((".json", ".txt")):
            path = await msg.download_media(os.path.join(DATA_DIR, "import" + os.path.splitext(fname)[1]))
            STATE.pop("await_json", None)
            try:
                res = import_backup(path)
            except Exception as e:
                return await reply(event, f"❌ I could not read that file: <code>{esc(trunc(e, 150))}</code>\n"
                                          f"Send the <code>saves.json</code> backup the bot gave you.")
            return await reply(event, restore_text(res), [[Button.inline("💾 Open saves", "sv:l:s:0")]])
        if msg.video or (msg.document and (msg.file.mime_type or "").startswith("video/")):
            ent = await get_channel()
            f = msg.file
            m = await client.send_file(ent, msg.media, caption=render_caption(
                "free", os.path.splitext(f.name or "Video")[0], f.duration or 0, f.height or 0, f.size or 0))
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
        if kind == "pv":
            return await on_preview_callback(event, rest)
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
                   "m": "mode", "b": "autobackup", "pv": "preview",
                   "ps": "post_stars"}.get(what)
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
    if PAID_OK and hasattr(types, "UpdateBotPurchasedPaidMedia"):
        client.add_event_handler(on_raw_purchase, events.Raw(types.UpdateBotPurchasedPaidMedia))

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
                      + ("\n♻️ Empty after a restart? Send me any message and I restore your pinned backup."
                         if saves_counts() == (0, 0) else "")
                      + "\nSend /testchannel to verify channel access.", parse_mode="html")
    except Exception as e:
        log.info("could not DM owner yet (press /start in the bot once): %s", e)
    await client.run_until_disconnected()


if __name__ == "__main__":
    asyncio.run(main())
