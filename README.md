# सेक्सी सहाय — Video Bot

Owner-only Telegram bot. Send a video link in DM → bot downloads it → posts the
video (no caption) to your public channel. Uploads up to ~2 GB.

## 1. Get 3 secrets
| Name | Where |
|---|---|
| `BOT_TOKEN` | @BotFather → your bot |
| `API_ID`, `API_HASH` | https://my.telegram.org → *API development tools* (needed for the 2 GB uploads) |

## 2. Channel
Add the bot to **@indiansexvedioss** as **admin** with *Post messages*.

## 3. GitHub
Upload these files to the **root** of your repo (exact names):
`bot.py`, `requirements.txt`, `Dockerfile`, `render.yaml`, `README.md`, `.gitignore`, `.env.example`

## 4. Render
1. Render → **New → Blueprint** → pick the repo.
2. Fill the 3 secrets: `BOT_TOKEN`, `API_ID`, `API_HASH`.
3. Deploy. Logs should show `Online as @yourbot`.
4. Open the bot, send `/start`, then `/testchannel`.

> Free plan: runs as a free web service (health server + self-ping keeps it awake). Data is temporary: history/queue reset on each deploy or restart.

## Saves (new)
`/link <url>` now **saves** the link instead of posting it (change with `/mode send`).
* `/saves` opens the list. Tap a video → **📤 Send · ⬅ Back · 🗑 Delete**.
* Tabs for *Saved* and *Sent*, pages of 8, **Send all**, **Clear all**, search with `/saves text`.
* `/send <url>` posts right away. `/save`, `/unsave <id>`, `/backup` also exist.
* Free Render forgets data on restart, so the bot silently DMs you a `saves.json`
  backup 2 min after the list changes. **Send that file back to the bot to restore it.**

## Preview before posting (new)
With **👁 Preview** on (⚙️ Settings), the bot downloads the video, uploads it to **your DM**
with **✅ Post to channel / 🗑 Discard** buttons, and only posts when you approve.
The channel post reuses the same upload, so nothing is uploaded twice.
`/preview <url>` forces a preview, `/direct <url>` skips it. In 💾 Saves you also get
**👁 Preview first** and **⚡ Post directly** buttons.

## Stars, captions, backups (new)
* **Captions:** every post has one. `/caption` (free) and `/starcaption` (paid) with placeholders
  `{title} {quality} {duration} {size} {price}`. `/captions` shows both with examples.
* **Paid posts:** on a preview tap **⭐ Post for Stars** and pick a price (or Custom).
  `/price 75` sets the default, `/sendstar 75 <url>` posts straight as paid, `/starmode on` = paid by default.
  Stars go to the **channel's** balance; withdraw in Telegram (channel → Balance).
* **/starinfo:** channel balance, purchases, buyers (names + counts) and best sellers.
  Telegram may refuse to show buyers to bots; then the report says so and live purchase alerts are used.
* **/uploadsavedfile:** send the backup file back and the bot restores saved links, posted history
  (duplicate detection), paid posts and settings. The bot also pins every backup in your DM and
  **restores it automatically** when you message it after a restart.
* **/selftest:** checks ffmpeg, upload to your chat, posting to the channel, paid-post support.

## Using it
Just paste a link (or many links, one per line). Direct file links, and page
links like `https://www.chayakasa.com/videos/…` are both accepted: the bot uses
yt-dlp first, then its own page scanner as a fallback. Use `/info <url>` to
check a link without downloading.

Run `/help` in the bot for every command. Highlights:
`/queue` `/pause` `/resume` `/cancel` `/retry` `/retryfailed` `/history`
`/find` `/forget` `/delpost` `/export` `/setchannel` `/quality` `/caption`
`/sendas` `/delay` `/disk` `/cleanup` `/updateytdlp` `/restart`

## Limits
* Max file: 1990 MB (Telegram's bot limit is 2 GB). Change with `MAX_FILE_MB`.
* Videos that are not H.264/HEVC are converted (slow on a small CPU).
* Duplicate detection: same URL **or** same file content.

## Local / Termux test
```bash
pkg install python ffmpeg
pip install -r requirements.txt
cp .env.example .env   # fill in values
python bot.py
```
