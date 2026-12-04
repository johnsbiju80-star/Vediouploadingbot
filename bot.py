"""
सेक्सी सहाय — Video Downloader Bot
Single-file bot: config + DB + download + upload + queue + handlers.
Owner-only, direct-URL-only, auto-compress for 50-100 MB files.
"""
import asyncio
import hashlib
import logging
import os
import sqlite3
import subprocess
import tempfile
import time
from datetime import datetime
from urllib.parse import urlparse

import aiohttp
import aiofiles
from dotenv import load_dotenv
from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.constants import ChatAction, ParseMode
from telegram.ext import (
    Application, CallbackQueryHandler, CommandHandler, ContextTypes,
)

load_dotenv()
logging.basicConfig(
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    level=logging.INFO,
)
log = logging.getLogger("bot")

# ------------------------------------------------------------------ config
BOT_TOKEN       = os.getenv("BOT_TOKEN")
OWNER_ID        = int(os.getenv("OWNER_ID", "8215455394"))
OWNER_USERNAME  = os.getenv("OWNER_USERNAME", "ItsMeKingdom").lstrip("@")
CHANNEL_ID      = os.getenv("CHANNEL_ID", "@indiansexvedioss")
MAX_CONCURRENT  = int(os.getenv("MAX_CONCURRENT", "2"))
QUEUE_MAX       = int(os.getenv("QUEUE_MAX", "50"))
MAX_INPUT_MB    = int(os.getenv("MAX_INPUT_MB", "200"))   # biggest file we accept
COMPRESS_TARGET_MB = 45                                    # target after compress
TELEGRAM_LIMIT  = 50 * 1024 * 1024
DOWNLOAD_DIR    = tempfile.gettempdir()
DB_PATH         = os.getenv("DB_PATH", "bot.db")
ALLOWED_EXT     = {".mp4", ".mkv", ".webm", ".mov", ".m4v"}
START_TIME      = time.time()

def is_owner(uid: int, uname: str | None) -> bool:
    return uid == OWNER_ID or (uname and uname.lower() == OWNER_USERNAME.lower())

# ------------------------------------------------------------------ database
def init_db():
    con = sqlite3.connect(DB_PATH)
    con.executescript("""
        CREATE TABLE IF NOT EXISTS videos (
            url_hash TEXT PRIMARY KEY, url TEXT, file_id TEXT,
            size INTEGER, created_at TEXT
        );
        CREATE TABLE IF NOT EXISTS stats (key TEXT PRIMARY KEY, value INTEGER);
    """)
    con.commit(); con.close()

def _h(url: str) -> str:
    return hashlib.sha256(url.encode()).hexdigest()

def db_get(url: str):
    con = sqlite3.connect(DB_PATH)
    row = con.execute("SELECT file_id FROM videos WHERE url_hash=?", (_h(url),)).fetchone()
    con.close(); return row[0] if row else None

def db_save(url: str, file_id: str, size: int):
    con = sqlite3.connect(DB_PATH)
    con.execute(
        "INSERT OR REPLACE INTO videos VALUES (?,?,?,?,?)",
        (_h(url), url, file_id, size, datetime.utcnow().isoformat()),
    )
    con.commit(); con.close()

def bump(key: str, n: int = 1):
    con = sqlite3.connect(DB_PATH)
    con.execute("INSERT OR IGNORE INTO stats VALUES (?,0)", (key,))
    con.execute("UPDATE stats SET value=value+? WHERE key=?", (n, key))
    con.commit(); con.close()

def stats() -> dict:
    con = sqlite3.connect(DB_PATH)
    d = dict(con.execute("SELECT key,value FROM stats").fetchall())
    con.close(); return d

# ------------------------------------------------------------------ queue
class Job:
    __slots__ = ("id", "user_id", "url", "status", "msg")
    def __init__(self, jid, uid, url, msg):
        self.id, self.user_id, self.url, self.status, self.msg = jid, uid, url, "queued", msg

QUEUE: "asyncio.Queue[Job]" = asyncio.Queue(maxsize=QUEUE_MAX)
ACTIVE: dict[int, Job] = {}
_NEXT_ID = 0

def next_id() -> int:
    global _NEXT_ID
    _NEXT_ID += 1
    return _NEXT_ID

# ------------------------------------------------------------------ helpers
def validate_url(url: str) -> str | None:
    """Returns error string or None if OK."""
    if not url.startswith(("http://", "https://")):
        return "❌ URL must start with http:// or https://"
    ext = os.path.splitext(urlparse(url).path.lower())[1]
    if ext not in ALLOWED_EXT:
        return (f"❌ Not a direct video URL (got `{ext or 'no ext'}`).\n"
                f"Allowed: {', '.join(sorted(ALLOWED_EXT))}")
    return None

def bar(pct: float, width: int = 18) -> str:
    f = max(0, min(width, int(width * pct / 100)))
    return "`" + "█" * f + "░" * (width - f) + f"` {pct:5.1f}%"

def human(n: int) -> str:
    for u in ("B", "KB", "MB", "GB"):
        if n < 1024: return f"{n:.1f} {u}"
        n /= 1024
    return f"{n:.1f} TB"

async def edit(msg, text: str, kb=None):
    try:
        await msg.edit_text(text, parse_mode=ParseMode.MARKDOWN, reply_markup=kb)
    except Exception:
        pass

async def throttled_edit(msg, text_fn, state: dict, interval: float = 3.0):
    """Telegram rate-limits edits — only edit every `interval` seconds."""
    now = time.monotonic()
    if now - state.get("last", 0) >= interval:
        state["last"] = now
        await edit(msg, text_fn())

# ------------------------------------------------------------------ download
class Errors(Exception): pass

async def download(url: str, msg, progress_state: dict) -> str:
    ext = os.path.splitext(urlparse(url).path.lower())[1] or ".mp4"
    path = os.path.join(DOWNLOAD_DIR, f"dl_{abs(hash(url))}{ext}")
    headers = {"User-Agent": "Mozilla/5.0"}
    timeout = aiohttp.ClientTimeout(total=None, sock_read=120)

    async with aiohttp.ClientSession(timeout=timeout, headers=headers) as s:
        try:
            async with s.get(url, allow_redirects=True) as r:
                if r.status != 200:
                    raise Errors(f"HTTP {r.status}")
                total = int(r.headers.get("Content-Length", 0))
                if total > MAX_INPUT_MB * 1024 * 1024:
                    raise Errors(f"File too large ({total/1024/1024:.0f} MB > {MAX_INPUT_MB} MB)")

                done = 0
                async with aiofiles.open(path, "wb") as f:
                    async for chunk in r.content.iter_chunked(256 * 1024):
                        await f.write(chunk); done += len(chunk)
                        pct = (done / total * 100) if total else 0
                        async def txt(done=done, total=total, pct=pct):
                            return (f"⬇️ *Downloading*\n{bar(pct)}\n"
                                    f"`{human(done)} / {human(total) if total else '?'}`")
                        await throttled_edit(msg, txt, progress_state)
        except aiohttp.ClientError as e:
            raise Errors(f"Download error: {e}")

    return path

# ------------------------------------------------------------------ compress
async def compress_if_needed(path: str, size: int, msg, state: dict) -> str:
    if size <= TELEGRAM_LIMIT:
        return path
    await edit(msg, f"🗜 File is {human(size)} — compressing to under "
                    f"{COMPRESS_TARGET_MB} MB...")
    out = path.rsplit(".", 1)[0] + "_c.mp4"
    target_kbps = int(COMPRESS_TARGET_MB * 8 * 1024 * 0.92)  # bitrate budget
    cmd = [
        "ffmpeg", "-y", "-i", path,
        "-b:v", f"{target_kbps}k", "-maxrate", f"{target_kbps}k",
        "-bufsize", f"{target_kbps*2}k",
        "-preset", "veryfast", "-c:v", "libx264", "-c:a", "aac", "-b:a", "96k",
        out,
    ]
    proc = await asyncio.create_subprocess_exec(
        *cmd, stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.PIPE,
    )
    _, err = await proc.communicate()
    if proc.returncode != 0 or not os.path.exists(out):
        raise Errors(f"ffmpeg failed: {err.decode()[-200:]}")
    new_size = os.path.getsize(out)
    if new_size > TELEGRAM_LIMIT:
        raise Errors(f"Even compressed it's {human(new_size)} — still > 50 MB")
    os.remove(path)
    return out

# ------------------------------------------------------------------ upload
async def upload(ctx: ContextTypes.DEFAULT_TYPE, path: str, msg, state: dict) -> str:
    size = os.path.getsize(path)
    await edit(msg, f"⬆️ *Uploading*\n{bar(0)}\n`{human(size)}`")
    try:
        with open(path, "rb") as f:
            sent = await ctx.bot.send_video(
                chat_id=CHANNEL_ID, video=f, caption=None,
                supports_streaming=True,
                read_timeout=600, write_timeout=600, connect_timeout=60,
            )
    except Exception as e:
        raise Errors(f"Upload failed: {e}")
    return sent.video.file_id

# ------------------------------------------------------------------ worker
async def worker(app: Application):
    sem = asyncio.Semaphore(MAX_CONCURRENT)

    async def run(job: Job):
        async with sem:
            ACTIVE[job.id] = job
            state: dict = {}
            path = None
            try:
                job.status = "downloading"
                path = await download(job.url, job.msg, state)

                job.status = "compressing"
                path = await compress_if_needed(path, os.path.getsize(path), job.msg, state)

                job.status = "uploading"
                file_id = await upload(app, path, job.msg, state)

                db_save(job.url, file_id, os.path.getsize(path))
                bump("downloads")
                job.status = "done"
                await edit(job.msg, "✅ *Done.* Posted to channel.")
            except Errors as e:
                bump("errors")
                job.status = "error"
                await edit(job.msg, f"❌ {e}")
            except Exception as e:
                log.exception("worker error")
                bump("errors")
                job.status = "error"
                await edit(job.msg, f"❌ Unexpected: {e}")
            finally:
                ACTIVE.pop(job.id, None)
                if path and os.path.exists(path):
                    try: os.remove(path)
                    except OSError: pass

    while True:
        job = await QUEUE.get()
        asyncio.create_task(run(job))

# ------------------------------------------------------------------ handlers
def owner_only(fn):
    async def wrapper(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
        u = update.effective_user
        if not is_owner(u.id, u.username):
            if update.effective_message:
                await update.effective_message.reply_text("🚫 Owner only.")
            return
        return await fn(update, ctx)
    return wrapper

@owner_only
async def cmd_start(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("📊 Stats", callback_data="stats"),
         InlineKeyboardButton("📋 Queue", callback_data="queue")],
        [InlineKeyboardButton("🧪 Test Channel", callback_data="testch"),
         InlineKeyboardButton("❓ Help", callback_data="help")],
    ])
    await update.message.reply_text(
        "👋 *सेक्सी सहाय* ready.\n\n"
        f"Channel: `{CHANNEL_ID}`\n"
        "Send `/link <direct-video-url>`\n\n"
        "Direct URL = ends in `.mp4`, `.mkv`, `.webm`, `.mov`.\n"
        "Files >50 MB are auto-compressed to fit.",
        parse_mode=ParseMode.MARKDOWN, reply_markup=kb,
    )

@owner_only
async def cmd_link(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not ctx.args:
        await update.message.reply_text("Usage: `/link <url>`", parse_mode=ParseMode.MARKDOWN)
        return
    url = ctx.args[0].strip()
    err = validate_url(url)
    if err:
        await update.message.reply_text(err)
        return

    fid = db_get(url)
    if fid:
        m = await update.message.reply_text("♻️ Cached — reposting...")
        try:
            await ctx.bot.send_video(chat_id=CHANNEL_ID, video=fid)
            bump("reposts")
            await m.edit_text("✅ Reposted from cache.")
        except Exception as e:
            await m.edit_text(f"⚠️ Repost failed: {e}")
        return

    if QUEUE.full():
        await update.message.reply_text("⏳ Queue full.")
        return
    msg = await update.message.reply_text("⏳ Queued...")
    job = Job(next_id(), update.effective_user.id, url, msg)
    await QUEUE.put(job)
    await edit(msg, f"✅ Job `#{job.id}` queued (pos {QUEUE.qsize()}).")

@owner_only
async def cmd_status(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    a = "\n".join(f"• `#{j.id}` {j.status}" for j in ACTIVE.values()) or "_none_"
    await update.message.reply_text(
        f"📊 *Status*\nQueue: `{QUEUE.qsize()}`\nActive:\n{a}",
        parse_mode=ParseMode.MARKDOWN,
    )

@owner_only
async def cmd_stats(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    s = stats()
    up = int(time.time() - START_TIME)
    await update.message.reply_text(
        f"📈 *Stats*\n"
        f"Downloads: `{s.get('downloads',0)}`\n"
        f"Reposts: `{s.get('reposts',0)}`\n"
        f"Errors: `{s.get('errors',0)}`\n"
        f"Uptime: `{up//3600}h {(up%3600)//60}m`",
        parse_mode=ParseMode.MARKDOWN,
    )

@owner_only
async def cmd_testchannel(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    try:
        m = await ctx.bot.send_message(CHANNEL_ID, "🧪 Channel test — bot is connected.")
        await update.message.reply_text(f"✅ OK (msg_id {m.message_id})")
        try: await m.delete()
        except Exception: pass
    except Exception as e:
        await update.message.reply_text(f"❌ Cannot post: {e}")

@owner_only
async def cmd_help(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "*Commands*\n"
        "`/link <url>` — queue a direct video URL\n"
        "`/status` — queue + active jobs\n"
        "`/stats` — counters + uptime\n"
        "`/testchannel` — verify channel access\n"
        "`/help` — this",
        parse_mode=ParseMode.MARKDOWN,
    )

async def on_button(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    u = update.effective_user
    if not is_owner(u.id, u.username):
        return
    if q.data == "stats":   await cmd_stats(update, ctx)
    if q.data == "queue":   await cmd_status(update, ctx)
    if q.data == "testch":  await cmd_testchannel(update, ctx)
    if q.data == "help":    await cmd_help(update, ctx)

# ------------------------------------------------------------------ main
async def post_init(app: Application):
    init_db()
    asyncio.create_task(worker(app))
    log.info("Bot started. Owner=%s Channel=%s", OWNER_ID, CHANNEL_ID)

def main():
    app = Application.builder().token(BOT_TOKEN).post_init(post_init).build()
    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler("link", cmd_link))
    app.add_handler(CommandHandler("status", cmd_status))
    app.add_handler(CommandHandler("stats", cmd_stats))
    app.add_handler(CommandHandler("testchannel", cmd_testchannel))
    app.add_handler(CommandHandler("help", cmd_help))
    app.add_handler(CallbackQueryHandler(on_button))
    log.info("Polling...")
    app.run_polling(allowed_updates=Update.ALL_TYPES, drop_pending_updates=True)

if __name__ == "__main__":
    main()
