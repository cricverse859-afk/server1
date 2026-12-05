import os
import re
import hashlib
import json
import mimetypes
import shutil
import hmac
from html import escape as html_escape
import logging
import urllib.parse
import asyncio
import contextvars
import math
import time
from collections import OrderedDict
from contextlib import asynccontextmanager

import aiohttp

import uvicorn
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import StreamingResponse, HTMLResponse, Response
from fastapi.middleware.cors import CORSMiddleware
from pyrogram import Client
from pyrogram.errors import FloodWait
from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.error import RetryAfter
from telegram.ext import (
    Application,
    CommandHandler,
    MessageHandler,
    filters,
    ContextTypes,
)

# ── ENV CONFIG ────────────────────────────────────────

BOT_TOKEN        = os.getenv("BOT_TOKEN", "")
API_ID           = int(os.getenv("API_ID", "0"))
API_HASH         = os.getenv("API_HASH", "")
STORAGE_CHANNEL  = int(os.getenv("STORAGE_CHANNEL", "0"))
SECRET_KEY       = os.getenv("SECRET_KEY", "mysecretkey123")
BASE_URL         = os.getenv("BASE_URL", "http://localhost:8000")
PORT             = int(os.getenv("PORT", 8000))
ALLOWED_USERS    = os.getenv("ALLOWED_USERS", "")
FIREBASE_URL     = os.getenv("FIREBASE_URL", "")  # e.g. https://animeverse-9eada-default-rtdb.firebaseio.com
SERVER_NAME      = os.getenv("SERVER_NAME", "Player")  # Firebase mein server field ki value
ORIGIN_URL       = os.getenv("ORIGIN_URL", "")  # tunnel ka current URL (workflow khud set karta hai)

logging.basicConfig(format="%(asctime)s - %(levelname)s - %(message)s", level=logging.INFO)
logger = logging.getLogger(__name__)

if SECRET_KEY in ("", "mysecretkey123"):
    logger.warning("SECRET_KEY set nahi hai ya default hai! GitHub Secrets mein apna lamba random SECRET_KEY daalo.")
if not ALLOWED_USERS.strip():
    logger.warning("ALLOWED_USERS khaali hai — bot sabke liye khula hai!")

# Single global Pyrogram Client instance — Yeh Bot aur Server dono ke liye ek hi rahega
pyro = Client(
    "stream_session",
    api_id=API_ID,
    api_hash=API_HASH,
    bot_token=BOT_TOKEN,
    in_memory=True,
    no_updates=True,
    sleep_threshold=60,
    max_concurrent_transmissions=int(os.getenv("PYRO_TRANSMISSIONS", "12")),  # parallel download/upload speed. Low-RAM host par 4 karo
)

# MESSAGE CACHE (bounded — low-RAM ke liye purane entries auto-evict honge)
message_cache: OrderedDict = OrderedDict()
MESSAGE_CACHE_LIMIT = 50  # max 50 messages cache mein
MESSAGE_CACHE_TTL = 1800  # 30 min baad entry dobara fetch hogi (file_reference expire hone se bachne ke liye)

# ── IN-MEMORY USER SETUP STORE ────────────────────────
user_setup: dict = {}

# ── RUNTIME STATE ─────────────────────────────────────
bot_app = None
uv_server = None
handover = None
user_locks: dict = {}    # uid -> asyncio.Lock (episode flow ko ek user ke liye serial rakhta hai)

def user_lock(uid: int) -> asyncio.Lock:
    lk = user_locks.get(uid)
    if lk is None:
        lk = user_locks[uid] = asyncio.Lock()
    return lk

# ── QUALITY BUFFER ─────────────────────────────────────
quality_buffer: dict = {}
QUALITY_COUNT = 3  # 480p, 720p, 1080p

def quality_sort_key(q: str) -> int:
    m = re.match(r"(\d+)", q or "")
    return int(m.group(1)) if m else 0

def assign_qualities(videos: list) -> dict:
    sorted_vids = sorted(enumerate(videos), key=lambda x: x[1]["size"])
    quality_names = ["480p", "720p", "1080p"]
    if len(sorted_vids) == 2:
        quality_names = ["480p", "1080p"]
    result = {}
    for i, (orig_idx, _) in enumerate(sorted_vids):
        result[orig_idx] = quality_names[i] if i < len(quality_names) else f"quality{i}"
    return result

# ── HELPERS WITH ANIMEVERSE BRANDING & LOCK ───────────

def is_allowed(user_id):
    if not ALLOWED_USERS.strip():
        return True
    return str(user_id) in [u.strip() for u in ALLOWED_USERS.split(",")]

def generate_code(msg_id, filename):
    raw = f"{SECRET_KEY}:animeverse:{msg_id}:{filename}"
    return hashlib.md5(raw.encode()).hexdigest()[:24]

def make_stream_link(msg_id, filename):
    safe = urllib.parse.quote(filename)
    code = generate_code(msg_id, filename)
    return f"{BASE_URL}/animeverse/dl/{msg_id}/{safe}?code={code}"

def make_download_link(msg_id, filename):
    safe = urllib.parse.quote(filename)
    code = generate_code(msg_id, filename)
    return f"{BASE_URL}/animeverse/dl/{msg_id}/{safe}?code={code}&dl=1"

def make_embed_link(msg_id, filename):
    safe = urllib.parse.quote(filename)
    code = generate_code(msg_id, filename)
    return f"{BASE_URL}/animeverse/watch/{msg_id}/{safe}?code={code}"

def verify_code(msg_id, filename, code):
    return hmac.compare_digest(generate_code(msg_id, filename), code or "")

# ── FIREBASE STATE SAVE / LOAD ─────────────────────────

async def publish_origin():
    """Tunnel ka current address Firebase mein likhta hai taaki Worker usko padh sake."""
    if not (FIREBASE_URL and ORIGIN_URL):
        return
    try:
        async with aiohttp.ClientSession() as session:
            async with session.put(
                f"{FIREBASE_URL.rstrip('/')}/stream_origin.json",
                json={"url": ORIGIN_URL.rstrip("/"), "time": int(time.time())},
            ) as resp:
                logger.info(f"Origin publish status: {resp.status}")
    except Exception as e:
        logger.error(f"publish_origin error: {e}")

_save_lock = asyncio.Lock()
_save_dirty = False

async def save_state_to_firebase():
    """Coalesced save: kai handlers ek saath bulayen to bhi ek hi PUT chalta hai (aur order galat nahi hota)."""
    global _save_dirty
    if not FIREBASE_URL:
        return
    _save_dirty = True
    if _save_lock.locked():
        return              # jo save chal raha hai wo dirty flag dekh kar dobara likh dega
    async with _save_lock:
        while _save_dirty:
            _save_dirty = False
            await _save_state_once()

async def _save_state_once():
    try:
        db_url = FIREBASE_URL.rstrip("/")
        setup_data = {str(k): v for k, v in user_setup.items()}
        buffer_data = {
            str(uid): {str(ep): vids for ep, vids in eps.items()}
            for uid, eps in quality_buffer.items()
        }
        payload = {
            "user_setup": setup_data,
            "quality_buffer": buffer_data,
            "abyss_jobs": abyss_mgr.serialize(),
        }
        timeout = aiohttp.ClientTimeout(total=20)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.put(f"{db_url}/bot_state.json", json=payload) as resp:
                if resp.status == 200:
                    logger.info("State Firebase mein save ho gaya.")
                else:
                    logger.warning(f"State save failed: {resp.status}")
    except Exception as e:
        logger.error(f"save_state_to_firebase error: {e}")

async def load_state_from_firebase():
    if not FIREBASE_URL:
        return
    try:
        db_url = FIREBASE_URL.rstrip("/")
        timeout = aiohttp.ClientTimeout(total=20)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.get(f"{db_url}/bot_state.json") as resp:
                if resp.status != 200:
                    return
                data = await resp.json()
                if not data:
                    return
                for k, v in data.get("user_setup", {}).items():
                    user_setup[int(k)] = v
                for uid_str, eps in data.get("quality_buffer", {}).items():
                    uid = int(uid_str)
                    quality_buffer[uid] = {int(ep): vids for ep, vids in eps.items()}
                global _saved_abyss_jobs
                _saved_abyss_jobs = data.get("abyss_jobs") or []
                logger.info(f"State load ho gaya. Users: {len(user_setup)}, Buffers: {len(quality_buffer)}")
    except Exception as e:
        logger.error(f"load_state_from_firebase error: {e}")

def extract_episode(text: str):
    if not text:
        return None
    t = text.upper()
    ep_num = None
    se_match = re.search(r'S\d{1,2}\s*E(\d{1,3})', t)
    if se_match:
        return int(se_match.group(1))
    ep_match = re.search(r'\bEP(?:ISODE)?\s*[-:→►\s]*\s*(\d{1,3})\b', t)
    if ep_match:
        ep_num = int(ep_match.group(1))
    if ep_num is None:
        e_match = re.search(r'\bE(\d{1,3})\b', t)
        if e_match:
            ep_num = int(e_match.group(1))
    if ep_num is None:
        cleaned = re.sub(r'\bS\d{1,2}\b', '', t)
        nums = re.findall(r'\b(\d{1,2})\b', cleaned)
        if nums:
            ep_num = int(nums[0])
    return ep_num

def extract_quality(text: str):
    if not text:
        return None
    q_match = re.search(r'\b(1080[Pp]|720[Pp]|480[Pp])\b', text)
    if q_match:
        val = q_match.group(1).lower()
        return val
    return None

async def copy_with_floodwait(context, chat_id, from_chat_id, message_id, max_retries=10):
    for attempt in range(max_retries):
        try:
            return await context.bot.copy_message(
                chat_id=chat_id,
                from_chat_id=from_chat_id,
                message_id=message_id,
            )
        except RetryAfter as e:
            ra = e.retry_after
            wait_s = ra.total_seconds() if hasattr(ra, "total_seconds") else ra
            logger.warning(f"FloodWait: {wait_s}s wait kar raha hoon (attempt {attempt+1})")
            await asyncio.sleep(wait_s + 1)
    raise RuntimeError("Max retries exceeded for copy_message (FloodWait loop).")

async def save_to_firebase_with_retry(slug, season, ep_num, stream_link, quality=None, download_link=None, max_retries=3):
    for attempt in range(max_retries):
        if await save_to_firebase(slug, season, ep_num, stream_link, quality, download_link):
            return True
        await asyncio.sleep(2 * (attempt + 1))
    return False

def get_extension(filename: str, fallback: str = "mp4") -> str:
    if filename and "." in filename:
        return filename.rsplit(".", 1)[-1].lower()
    return fallback

async def save_to_firebase(slug: str, season: str, ep_num: int, stream_link: str, quality: str = None, download_link: str = None) -> bool:
    try:
        from datetime import datetime, timezone
        ep_key     = f"E{ep_num}"
        db_url     = FIREBASE_URL.rstrip("/")
        now_ts     = int(time.time())
        season_num = int(re.sub(r'[^\d]', '', season) or "1")
        date_str   = datetime.now(timezone.utc).strftime("%Y-%m-%d")

        if quality:
            ep_path = f"anime_links/{slug}/{season}/{ep_key}/{quality}"
        else:
            ep_path = f"anime_links/{slug}/{season}/{ep_key}"

        url1 = f"{db_url}/{ep_path}.json"
        payload1 = {
            "link"  : stream_link,
            "server": SERVER_NAME,
            "time"  : now_ts,
        }
        if download_link:
            payload1["dl_link"] = download_link

        async with aiohttp.ClientSession() as session:
            async with session.put(url1, json=payload1) as resp:
                if resp.status == 200:
                    logger.info(f"Firebase saved: {ep_path}")
                else:
                    text = await resp.text()
                    logger.error(f"Firebase error {resp.status}: {text}")
                    return False

            if quality is None or quality == "1080p":
                url2 = f"{db_url}/added_today/{date_str}/{slug}.json"
                payload2 = {
                    "e"        : ep_num,
                    "s"        : season_num,
                    "timestamp": now_ts,
                }
                async with session.put(url2, json=payload2) as resp:
                    if resp.status == 200:
                        logger.info(f"added_today saved: {date_str}/{slug} S{season_num}E{ep_num}")
                    else:
                        text = await resp.text()
                        logger.warning(f"added_today failed {resp.status}: {text}")
        return True
    except Exception as e:
        logger.error(f"Firebase save error: {e}")
        return False

# ── ZIP (FULL SEASON) SUPPORT ─────────────────────────
# Setup ke baad agar .zip file bheji jaye to wo episode ki tarah nahi, balki
# poore season ke ZIP ki tarah treat hoti hai aur Firebase me
# zip_links/{slug}/{season}/{quality} par save hoti hai (player.html yahi padhta hai).

def is_zip_file(msg, raw_name: str) -> bool:
    if not msg.document:
        return False
    mime = (getattr(msg.document, "mime_type", "") or "").lower()
    name = (raw_name or "").lower()
    return name.endswith(".zip") or mime in ("application/zip", "application/x-zip-compressed")

def extract_zip_quality(*texts):
    for t in texts:
        if not t:
            continue
        m = re.search(r'(?<!\d)(1080|720|480)\s*[pP](?![a-zA-Z0-9])', t)
        if m:
            return f"{m.group(1)}p"
    return None

def fmt_dur(sec) -> str:
    if sec is None or sec != sec or sec < 0:
        return "calculating…"
    sec = int(sec)
    h, r = divmod(sec, 3600)
    m, s = divmod(r, 60)
    if h:
        return f"{h}h {m:02d}m"
    if m:
        return f"{m}m {s:02d}s"
    return f"{s}s"

def human_size(num_bytes: int) -> str:
    if not num_bytes:
        return ""
    gb = num_bytes / (1024 ** 3)
    if gb >= 1:
        return f"{gb:.1f} GB"
    return f"{num_bytes / (1024 ** 2):.0f} MB"

_QUALITY_STRIP_RE = re.compile(r'(?<!\d)(1080|720|480)\s*[pP](?![a-zA-Z0-9])')
_RANGE_RE = re.compile(
    r'(?<![\w.])(?:EP(?:ISODES?)?|E)?\s*[-:.]?\s*(\d{1,4})\s*'
    r'(?:-|–|—|→|~|to|se|TO|SE)\s*'
    r'(?:EP(?:ISODES?)?|E)?\s*[-:.]?\s*(\d{1,4})(?![\w])',
    re.IGNORECASE,
)

def extract_ep_range(*texts):
    """Caption/filename/link-text se episode range nikalta hai.
    '1-12', 'EP 1-12', 'E1-E12', 'ep1 to ep12', '13 se 24' -> (1, 12)
    Range nahi mili to None (poora season ZIP maana jayega)."""
    for t in texts:
        if not t:
            continue
        cleaned = _QUALITY_STRIP_RE.sub(" ", t)
        cleaned = re.sub(r'https?://\S+', " ", cleaned)
        m = _RANGE_RE.search(cleaned)
        if not m:
            continue
        a, b = int(m.group(1)), int(m.group(2))
        if a > b:
            a, b = b, a
        if a == 0 and b == 0:
            continue
        return a, b
    return None

async def save_zip_to_firebase(slug: str, season: str, quality: str, download_link: str,
                               size_text: str = "", ep_range=None) -> bool:
    """ep_range=(start, end) ho to:
         zip_links/{slug}/{season}/{quality}/parts/{start}-{end}
       warna (purana tareeka, poora season):
         zip_links/{slug}/{season}/{quality}
    """
    if not FIREBASE_URL:
        logger.error("FIREBASE_URL set nahi hai, ZIP save nahi ho sakta.")
        return False
    try:
        db_url = FIREBASE_URL.rstrip("/")
        payload = {
            "link"  : download_link,
            "server": SERVER_NAME,
            "time"  : int(time.time()),
        }
        if size_text:
            payload["size"] = size_text
        if ep_range:
            start, end = ep_range
            path = f"zip_links/{slug}/{season}/{quality}/parts/{start}-{end}"
            payload.update({"start": start, "end": end, "label": (f"EP {start}" if start == end else f"EP {start} - {end}")})
        else:
            path = f"zip_links/{slug}/{season}/{quality}"
        async with aiohttp.ClientSession() as session:
            # PATCH use kiya taaki full-season save karne par parts delete na hon
            async with session.patch(f"{db_url}/{path}.json", json=payload) as resp:
                if resp.status == 200:
                    logger.info(f"Firebase ZIP saved: {path}")
                    return True
                text = await resp.text()
                logger.error(f"Firebase ZIP error {resp.status}: {text}")
                return False
    except Exception as e:
        logger.error(f"Firebase ZIP save error: {e}")
        return False

async def handle_zip_upload(msg, context, setup: dict, file_obj, raw_name: str):
    quality = extract_zip_quality(msg.caption or "", raw_name)
    ep_range = extract_ep_range(msg.caption or "", raw_name)
    if not quality:
        await msg.reply_text(
            "⚠️ *ZIP ki quality nahi mili!*\n\n"
            "ZIP dobara bhejo aur caption me quality aur episodes likho, jaise:\n"
            "`720p EP 1-12`  (1080p / 720p / 480p)",
            parse_mode="Markdown",
        )
        return

    processing = await msg.reply_text("⏳ ZIP process ho raha hai...")
    try:
        forwarded = await copy_with_floodwait(context, chat_id=STORAGE_CHANNEL, from_chat_id=msg.chat_id, message_id=msg.message_id)
        storage_msg_id = forwarded.message_id

        range_tag = f"-EP{ep_range[0]}-{ep_range[1]}" if ep_range else ""
        filename = f"{setup['slug']}-{setup['season']}{range_tag}-ZIP-{quality}.zip"
        download_link = make_download_link(storage_msg_id, filename)
        size_text = human_size(file_obj.file_size or 0)

        saved = await save_zip_to_firebase(setup["slug"], setup["season"], quality, download_link, size_text, ep_range)
        await processing.delete()

        status = "✅ Firebase me save ho gaya" if saved else "⚠️ Firebase save fail — link manually daalna padega"
        await msg.reply_text(
            f"📦 *ZIP Secured!*\n\n"
            f"🎌 *Anime:* `{setup['slug']}`\n"
            f"📺 *Season:* `{setup['season']}`\n"
            f"🎞️ *Quality:* `{quality}`\n"
            f"🔢 *Episodes:* `{f'{ep_range[0]} - {ep_range[1]}' if ep_range else 'Full Season (range nahi di)'}`\n"
            f"💾 *Size:* {size_text or 'unknown'}\n"
            f"⬇️ *Download:* `{download_link}`\n\n{status}",
            parse_mode="Markdown",
        )
    except Exception as e:
        logger.error(f"handle_zip_upload error: {e}")
        try:
            await processing.delete()
        except Exception:
            pass
        await msg.reply_text("❌ ZIP process karte waqt error aaya, dobara try karo.")

# ── DIRECT LINK (R2 etc.) → ZIP SAVE ──────────────────
# Setup ke baad koi direct download link text me bhejo, quality link ke end me
# (ya link ke baad) likhi ho:
#   https://pub-xxxx.r2.dev/aot-s1-720p.zip
#   https://pub-xxxx.r2.dev/aot-s1.zip 720p
# Ek message me kai lines (alag-alag quality) bhi bhej sakte ho.

URL_RE = re.compile(r'https?://\S+')

def extract_link_quality(url: str, extra_text: str = ""):
    # 1) link ke baad/pehle likha hua text  2) link ke andar  3) link ke bilkul end me sirf number (720)
    q = extract_zip_quality(extra_text, url)
    if q:
        return q
    m = re.search(r'(?<!\d)(1080|720|480)[pP]?\s*$', (url + " " + extra_text).strip())
    return f"{m.group(1)}p" if m else None

async def fetch_remote_size(url: str) -> int:
    try:
        timeout = aiohttp.ClientTimeout(total=6)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.head(url, allow_redirects=True) as resp:
                if resp.status == 200:
                    return int(resp.headers.get("Content-Length", "0") or 0)
    except Exception:
        pass
    return 0

async def handle_text_link(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_allowed(update.effective_user.id):
        return
    msg = update.message
    text = msg.text or ""
    if not URL_RE.search(text):
        return  # normal text — ignore

    # purana stream/download link (.../<msg_id>/<filename>?code=..) -> naya working link
    if await convert_old_links(msg, text, skip_zip=True):   # .zip links purane ZIP-save flow me jaate hain
        return

    setup = user_setup.get(update.effective_user.id)
    if not setup:
        await msg.reply_text("⚠️ Pehle `/setup <anime-slug> <season>` karo, phir link bhejo.", parse_mode="Markdown")
        return

    done, failed = [], []
    for line in text.splitlines():
        m = URL_RE.search(line)
        if not m:
            continue
        url = m.group(0).strip().rstrip(".,;)")
        extra = (line[:m.start()] + " " + line[m.end():]).strip()
        quality = extract_link_quality(url, extra)
        if not quality:
            failed.append(f"{url} — quality nahi mili")
            continue
        ep_range = extract_ep_range(extra)
        size_text = human_size(await fetch_remote_size(url))
        saved = await save_zip_to_firebase(setup["slug"], setup["season"], quality, url, size_text, ep_range)
        if saved:
            rtxt = f" EP {ep_range[0]}-{ep_range[1]}" if ep_range else " (full)"
            done.append(f"{quality}{rtxt}" + (f" ({size_text})" if size_text else ""))
        else:
            failed.append(f"{quality} — Firebase save fail")
 
    if not done and not failed:
        return
    lines = [f"📦 ZIP link save — {setup['slug']} {setup['season']}"]
    if done:
        lines.append("✅ Saved: " + ", ".join(done))
    if failed:
        lines.append("⚠️ Problem:\n" + "\n".join(failed))
        lines.append("\nFormat: <link> 720p EP 1-12")
    await msg.reply_text("\n".join(lines), disable_web_page_preview=True)

# ── ZIP: ab sirf SAVE ka logic yahan hai ─────────────
# ZIP BANANE ka kaam (videos ko ZIP me pack karna, parts me todna, upload) Rare bot me shift ho gaya hai
# (uska /zip command). Yahan sirf ready ZIP file / direct ZIP link aane par quality + EP range padh kar
# storage me rakhna aur Firebase me save karna bacha hai (handle_zip_upload / handle_text_link).

import autorestart
import abyss
try:
    import tgdl
except Exception as _e:        # pool na ho to purana stream_media raasta chalega
    tgdl = None
    logging.getLogger(__name__).warning(f"tgdl import fail: {_e!r}")

# ── ABYSS (1080p upload) ──────────────────────────────
abyss_mgr = abyss.AbyssManager(
    get_bot=lambda: bot_app.bot if bot_app else None,
    get_pyro=lambda: pyro,
    storage_channel=STORAGE_CHANNEL,
    firebase_url=FIREBASE_URL,
    save_state=lambda: save_state_to_firebase(),
)
_saved_abyss_jobs: list = []     # Firebase se load hui pending queue (lifespan me resume hoti hai)

async def abyss_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_allowed(update.effective_user.id):
        return
    await update.message.reply_text(abyss_mgr.dashboard())

async def abyss_cancel_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_allowed(update.effective_user.id):
        return
    if not context.args:
        await update.message.reply_text("Use: /abyss_cancel <id>   (id /abyss me dikhti hai)")
        return
    ok = await abyss_mgr.cancel(context.args[0])
    await update.message.reply_text("🚫 Cancel kar diya." if ok else "❌ Is id ka job nahi mila.")

async def enqueue_abyss_1080p(msg, setup: dict, ep_num: int, vid: dict):
    """Sirf 1080p wali video Abyss queue me daalta hai (non-blocking)."""
    if not abyss.ENABLED:
        return
    job = abyss.Job(uid=msg.from_user.id, chat_id=msg.chat_id, slug=setup["slug"], season=setup["season"],
                    ep=ep_num, sid=vid["sid"], ext=vid["ext"], size=vid["size"], reply_to=msg.message_id)
    await abyss_mgr.add(job)

async def status_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_allowed(update.effective_user.id):
        return
    lines = ["🤖 BOT STATUS", "━━━━━━━━━━━━━━━━━━━━━━"]
    if handover:
        lines.append(f"⏱ Uptime: {fmt_dur(handover.uptime())}")
        if handover.began:
            lines.append("♻️ Auto-restart (handover) chal raha hai…")
        else:
            lines.append(f"♻️ Agla auto-restart: {fmt_dur(handover.seconds_to_restart())} baad (GitHub limit se pehle)")
    else:
        lines.append("♻️ Auto-restart: band (GitHub Actions par hi chalta hai)")
    lines.append("━━━━━━━━━━━━━━━━━━━━━━")
    await update.message.reply_text("\n".join(lines))

async def restartnow_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    if not ALLOWED_USERS.strip() or not is_allowed(uid):
        return
    if not handover:
        await update.message.reply_text("ℹ️ Auto-restart sirf GitHub Actions par chalta hai.")
        return
    if handover.began:
        await update.message.reply_text("♻️ Handover pehle se chal raha hai.")
        return
    await update.message.reply_text("♻️ Handover shuru: naya run line me lag raha hai, bot kuch der me naye run par shift hoga.")
    asyncio.create_task(handover.begin("manual /restartnow"))


# ── BOT HANDLERS ──────────────────────────────────────
 
async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_allowed(update.effective_user.id):
        await update.message.reply_text("⛔ Unauthorized.")
        return
    await update.message.reply_text(
        "👋 *AnimeVerse Storage Bot*\n\n"
        "📌 *Setup karo:*\n`/setup <anime-slug> <season>`\n"
        "_Example: /setup attack-on-titan 1_\n\n"
        "Phir video forward karo — caption mein episode number hona chahiye.\n"
        "Bot automatically filename aur secured links banayega! 🚀\n\n"
        "☁️ *Abyss:* teeno quality aane par 1080p apne aap Abyss par upload hoti hai (live progress). "
        "`/abyss` = queue dekho, `/abyss_cancel <id>` = rokho.\n\n"
        "📦 *ZIP save karna:*\n"
        "`/setup <anime-slug> <season>` ke baad ready ZIP file bhejo (caption me quality + episodes, jaise `720p EP 1-12`)\n"
        "ya direct ZIP link bhejo (`<link> 720p EP 1-12`). Bot storage me daal kar link Firebase me save kar dega.\n"
        "_ZIP banane ka kaam ab Rare bot (`/zip`) karta hai — uska ZIP yahan forward kar do._",
        parse_mode="Markdown",
    )

async def setup_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_allowed(update.effective_user.id):
        return
    args = context.args
    if len(args) < 2:
        await update.message.reply_text("❌ *Usage:* `/setup <anime-slug> <season-number>`\n\n", parse_mode="Markdown")
        return
    slug = args[0].lower().strip()
    raw_season = args[1].strip()
    if raw_season.isdigit():
        season = f"S{raw_season}"
    else:
        season = raw_season.upper()
 
    uid = update.effective_user.id
    user_setup[uid] = {"slug": slug, "season": season}
    await save_state_to_firebase()
    await update.message.reply_text(
        f"✅ *Setup Saved for AnimeVerse!*\n\n🎌 *Anime Slug:* `{slug}`\n📺 *Season:* `{season}`",
        parse_mode="Markdown",
    )

async def clear_setup_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_allowed(update.effective_user.id):
        return
    uid = update.effective_user.id
    user_setup.pop(uid, None)
    quality_buffer.pop(uid, None)
    await save_state_to_firebase()
    await update.message.reply_text("🗑️ Setup clear ho gaya.", parse_mode="Markdown")

async def current_setup_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_allowed(update.effective_user.id):
        return
    setup = user_setup.get(update.effective_user.id)
    if not setup:
        await update.message.reply_text("⚠️ Koi setup nahi hai.", parse_mode="Markdown")
        return
    await update.message.reply_text(f"📋 *Current Setup:*\n🎌 *Anime:* `{setup['slug']}`\n📺 *Season:* `{setup['season']}`", parse_mode="Markdown")

# ── VIDEO DETAILS (sirf info batata hai, kuch change/convert nahi karta) ──
VIDEO_INFO = os.getenv("VIDEO_INFO", "1") != "0"   # 0 = details band
_probe_lock = asyncio.Semaphore(1)                 # ek time pe ek hi ffprobe
 
CODEC_NAMES = {
    "h264": "H.264", "hevc": "H.265 (HEVC)", "av1": "AV1", "vp9": "VP9", "vp8": "VP8",
    "mpeg4": "MPEG-4", "mpeg2video": "MPEG-2", "vc1": "VC-1",
    "aac": "AAC", "mp3": "MP3", "ac3": "AC3", "eac3": "E-AC3", "dts": "DTS",
    "flac": "FLAC", "opus": "Opus", "vorbis": "Vorbis", "truehd": "TrueHD",
    "ass": "ASS", "subrip": "SRT", "webvtt": "VTT", "mov_text": "mov_text", "hdmv_pgs_subtitle": "PGS",
}

def _md(text) -> str:
    """Markdown tootne wale characters hata do."""
    return re.sub(r"[_*`\[\]]", " ", str(text))

def _mmss(sec: float) -> str:
    sec = max(0, int(sec))
    h_, rem = divmod(sec, 3600)
    m, s_ = divmod(rem, 60)
    return f"{h_}:{m:02d}:{s_:02d}" if h_ else f"{m:02d}:{s_:02d}"

def _channels(n: int) -> str:
    return {1: "mono", 2: "stereo", 6: "5.1", 8: "7.1"}.get(n, f"{n}ch" if n else "")

async def get_video_details(storage_msg_id: int, ext: str):
    """Storage mein padi video ki details ffprobe se nikalta hai (poori file download nahi hoti).
    Kuch bhi fail ho to None return karta hai — bot ka baaki kaam nahi rukta."""
    if not VIDEO_INFO or not shutil.which("ffprobe"):
        return None
    probe_name = f"probe.{ext}"
    code = generate_code(storage_msg_id, probe_name)
    url = f"http://127.0.0.1:{PORT}/animeverse/dl/{storage_msg_id}/{urllib.parse.quote(probe_name)}?code={code}"
    try:
        async with _probe_lock:
            proc = await asyncio.create_subprocess_exec(
                "ffprobe", "-v", "error", "-probesize", "8M", "-analyzeduration", "8M",
                "-print_format", "json", "-show_format", "-show_streams", url,
                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            )
            try:
                out, err = await asyncio.wait_for(proc.communicate(), 60)
            except asyncio.TimeoutError:
                proc.kill()
                logger.error(f"ffprobe timeout for msg {storage_msg_id}")
                return None
        if proc.returncode != 0:
            logger.error(f"ffprobe failed for msg {storage_msg_id}: {err.decode(errors='ignore')[-200:]}")
            return None
        info = json.loads(out.decode() or "{}")
    except Exception as e:
        logger.error(f"get_video_details error: {e}")
        return None
 
    streams = info.get("streams") or []
    fmt = info.get("format") or {}
    vs = [x for x in streams if x.get("codec_type") == "video" and not (x.get("disposition") or {}).get("attached_pic")]
    aus = [x for x in streams if x.get("codec_type") == "audio"]
    subs = [x for x in streams if x.get("codec_type") == "subtitle"]
    if not vs:
        return None
    v = vs[0]
 
    names = (fmt.get("format_name") or "").split(",")
    container = "MP4" if "mp4" in names else ("MKV / WebM" if "matroska" in names else (names[0].upper() or "?"))
    try:
        duration = float(fmt.get("duration") or v.get("duration") or 0)
    except ValueError:
        duration = 0.0
    try:
        bitrate = int(fmt.get("bit_rate") or 0)
    except ValueError:
        bitrate = 0
    fps = 0.0
    try:
        n, d = (v.get("r_frame_rate") or "0/1").split("/")
        fps = float(n) / float(d) if float(d) else 0.0
    except Exception:
        pass
 
    vcodec = (v.get("codec_name") or "").lower()
    pix = (v.get("pix_fmt") or "").lower()
    m = re.search(r"p(\d{2})(?:le|be)", pix)
    depth = int(m.group(1)) if m else int(v.get("bits_per_raw_sample") or 8)
 
    audios = []
    for a in aus:
        audios.append({
            "codec": (a.get("codec_name") or "").lower(),
            "ch": int(a.get("channels") or 0),
            "lang": (a.get("tags") or {}).get("language", ""),
        })
 
    # Browser mein chalegi ya nahi
    issues = []
    if not (vcodec == "h264" and pix in ("yuv420p", "yuvj420p")):
        issues.append(f"video {CODEC_NAMES.get(vcodec, vcodec.upper())}" + (f" {depth}-bit" if depth > 8 else ""))
    if audios and audios[0]["codec"] not in ("aac", "mp3"):
        issues.append(f"audio {CODEC_NAMES.get(audios[0]['codec'], audios[0]['codec'].upper())}")
    if "mp4" not in names:
        issues.append(f"container {container}")
 
    return {
        "ext": ext, "container": container, "duration": duration, "bitrate": bitrate,
        "width": int(v.get("width") or 0), "height": int(v.get("height") or 0), "fps": fps,
        "vcodec": vcodec, "vprofile": v.get("profile") or "", "depth": depth,
        "audios": audios, "subs": [{"codec": (x.get("codec_name") or "").lower(), "lang": (x.get("tags") or {}).get("language", "")} for x in subs],
        "issues": issues,
    }

def format_details(d: dict, header: str = "📋 *Video Details*") -> str:
    """Poori details (Markdown). header=None ho to heading nahi lagti (report ke liye)."""
    if not d:
        return ""
    vname = CODEC_NAMES.get(d["vcodec"], d["vcodec"].upper())
    L = [header] if header else []
    L.append(f"📄 Extension: `.{_md(d['ext'])}`")
    L.append(f"📦 Container: {_md(d['container'])}")
    if d["duration"]:
        L.append(f"⏱ Duration: {_mmss(d['duration'])}")
    if d["width"]:
        L.append(f"📐 Resolution: {d['width']}x{d['height']}" + (f" @ {d['fps']:.2f} fps" if d["fps"] else ""))
    vline = vname + (f" · {_md(d['vprofile'])}" if d["vprofile"] else "") + (f" · {d['depth']}-bit" if d["depth"] > 8 else "")
    L.append(f"🎞 Video: {vline}")
    if d["audios"]:
        L.append(f"🔊 Audio ({len(d['audios'])} track):")
        for i, a in enumerate(d["audios"], 1):
            parts = [CODEC_NAMES.get(a["codec"], a["codec"].upper()), _channels(a["ch"]), _md(a["lang"])]
            L.append(f"   {i}. " + " · ".join(x for x in parts if x))
    else:
        L.append("🔊 Audio: nahi hai")
    if d["subs"]:
        kinds = ", ".join(CODEC_NAMES.get(x["codec"], x["codec"].upper()) for x in d["subs"][:6])
        L.append(f"💬 Subtitles ({len(d['subs'])}): {kinds}")
    if d["bitrate"]:
        L.append(f"📊 Bitrate: {d['bitrate'] / 1_000_000:.1f} Mbps")
    if d["issues"]:
        L.append("⚠️ Browser mein shayad na chale: " + ", ".join(_md(x) for x in d["issues"]))
    else:
        L.append("✅ Browser mein chalegi (H.264 + AAC + MP4)")
    return "\n".join(L)

async def send_episode_report(msg, setup: dict, ep_num, items: list):
    """3 quality ke links dene ke BAAD ek report: teeno files ki details ek message mein."""
    if not VIDEO_INFO or not shutil.which("ffprobe"):
        return
    wait = None
    try:
        wait = await msg.reply_text("📊 Teeno files ki report taiyar ho rahi hai...")
        blocks, marks, got_any = [], [], False
        for it in sorted(items, key=lambda x: quality_sort_key(x["quality"]), reverse=True):
            d = await get_video_details(it["sid"], it["ext"])
            head = f"🎬 *{it['quality']}* — {it['size_mb']} MB"
            if d:
                got_any = True
                blocks.append(head + "\n" + format_details(d, header=None))
                marks.append(f"{it['quality']} {'⚠️' if d['issues'] else '✅'}")
            else:
                blocks.append(head + "\n⚠️ Details nahi mil saki")
                marks.append(f"{it['quality']} ❔")
        if not got_any:
            await wait.delete()
            return
        text = (f"📊 *Episode Report*\n🎌 `{setup['slug']}` · Season {setup['season']} · Episode {ep_num}\n\n"
                + "\n\n".join(blocks)
                + "\n\n📌 *Summary:* " + "  |  ".join(marks)
                + "\n(✅ browser mein chalegi, ⚠️ shayad na chale)")
        if len(text) <= 4000:
            await wait.edit_text(text, parse_mode="Markdown")
        else:
            await wait.delete()
            for i in range(0, len(text), 3900):
                await msg.reply_text(text[i:i + 3900], parse_mode="Markdown")
    except Exception as e:
        logger.error(f"send_episode_report error: {e}")
        if wait:
            try:
                await wait.delete()
            except Exception:
                pass

async def send_details(msg, storage_msg_id: int, ext: str):
    """Links dene ke BAAD alag message mein details bhejta hai (links kabhi ruk'te nahi)."""
    try:
        text = format_details(await get_video_details(storage_msg_id, ext))
        if text:
            await msg.reply_text(text, parse_mode="Markdown")
    except Exception as e:
        logger.error(f"send_details error: {e}")

async def _handle_episode_media(update, context, setup: dict, file_obj, raw_name: str, ep_num: int):
    msg = update.message
    uid = update.effective_user.id
    ext = get_extension(raw_name, fallback="mp4" if (msg.video or msg.video_note) else "mkv")
    file_size = file_obj.file_size or 0
    processing = await msg.reply_text("⏳ Processing for AnimeVerse...")
    try:
        forwarded = await copy_with_floodwait(context, chat_id=STORAGE_CHANNEL, from_chat_id=msg.chat_id, message_id=msg.message_id)
        storage_msg_id = forwarded.message_id
        asyncio.create_task(prewarm_video(storage_msg_id))
 
        if uid not in quality_buffer:
            quality_buffer[uid] = {}
        if ep_num not in quality_buffer[uid]:
            quality_buffer[uid][ep_num] = []
 
        quality_buffer[uid][ep_num].append({"size": file_size, "sid": storage_msg_id, "ext": ext})
        await save_state_to_firebase()
        collected = len(quality_buffer[uid][ep_num])
        await processing.delete()
 
        if collected < QUALITY_COUNT:
            await msg.reply_text(f"✅ *Video {collected}/{QUALITY_COUNT} mila!*", parse_mode="Markdown")
            return
 
        videos = quality_buffer[uid][ep_num]
        quality_map = assign_qualities(videos)
        results = []
 
        for i, vid in enumerate(videos):
            quality = quality_map[i]
            filename = f"{setup['slug']}-{setup['season']}-E{ep_num}-{quality}.{vid['ext']}"
            stream_link = make_stream_link(vid["sid"], filename)
            download_link = make_download_link(vid["sid"], filename)
            embed_link = make_embed_link(vid["sid"], filename)
 
            fb_saved = await save_to_firebase_with_retry(setup["slug"], setup["season"], ep_num, stream_link, quality, download_link)
            results.append({"quality": quality, "sid": vid["sid"], "ext": vid["ext"], "link": stream_link, "dl_link": download_link, "embed_link": embed_link, "size_mb": round(vid["size"] / (1024*1024), 2), "saved": fb_saved})
 
        del quality_buffer[uid][ep_num]
        await save_state_to_firebase()
 
        quality_lines = "\n".join([
            f"  *{r['quality']}* — {r['size_mb']} MB\n  ▶️ Stream: `{r['link']}`\n  🖼️ Embed: `{r['embed_link']}`\n  ⬇️ Download: `{r['dl_link']}`"
            for r in sorted(results, key=lambda x: quality_sort_key(x["quality"]), reverse=True)
        ])
        await msg.reply_text(f"🎉 *Teeno Quality Secured & Saved!*\n\n🎌 *Anime:* `{setup['slug']}`\n{quality_lines}", parse_mode="Markdown")
        for i, vid in enumerate(videos):                 # sirf 1080p -> Abyss (alag queue, links ko nahi rokta)
            if quality_map[i] == "1080p":
                await enqueue_abyss_1080p(msg, setup, ep_num, vid)
        await send_episode_report(msg, setup, ep_num, results)  # teeno ki details ek report mein
    except Exception as e:
        logger.error(f"handle_media error: {e}")
        try:
            await processing.delete()
        except Exception:
            pass
        await msg.reply_text("❌ Process karte waqt error aaya, dobara try karo.")

async def handle_media(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_allowed(update.effective_user.id):
        return
    msg = update.message
    uid = update.effective_user.id
    file_obj = None
    raw_name = ""
 
    if msg.video:
        file_obj = msg.video
        raw_name = msg.video.file_name or ""
    elif msg.document:
        file_obj = msg.document
        raw_name = msg.document.file_name or ""
    elif msg.audio:
        file_obj = msg.audio
        raw_name = msg.audio.file_name or ""
    elif msg.video_note:
        file_obj = msg.video_note
        raw_name = ""
    else:
        return
 
    caption_text = msg.caption or ""
    ep_num = extract_episode(caption_text)
    if ep_num is None and raw_name:
        ep_num = extract_episode(raw_name)
 
    setup = user_setup.get(uid)
    if setup:
        # ZIP file (poora season) — episode flow se alag handle hota hai
        if is_zip_file(msg, raw_name):
            await handle_zip_upload(msg, context, setup, file_obj, raw_name)
            return
        if ep_num is None:
            await msg.reply_text("⚠️ *Episode number nahi mila!*", parse_mode="Markdown")
            return
        async with user_lock(uid):      # ek user ke episode/quality collect serial (concurrent updates me race na ho)
            await _handle_episode_media(update, context, setup, file_obj, raw_name, ep_num)
    else:
        filename = raw_name or f"video_{file_obj.file_unique_id}.mp4"
        processing = await msg.reply_text("⏳ Processing...")
        try:
            forwarded = await copy_with_floodwait(context, chat_id=STORAGE_CHANNEL, from_chat_id=msg.chat_id, message_id=msg.message_id)
            storage_msg_id = forwarded.message_id
            asyncio.create_task(prewarm_video(storage_msg_id))
            stream_link = make_stream_link(storage_msg_id, filename)
            download_link = make_download_link(storage_msg_id, filename)
            embed_link = make_embed_link(storage_msg_id, filename)
            await processing.delete()
            await msg.reply_text(
                f"▶️ *Stream Link:*\n`{stream_link}`\n\n🖼️ *Embed Link:*\n`{embed_link}`\n\n⬇️ *Download Link:*\n`{download_link}`",
                parse_mode="Markdown",
                reply_markup=InlineKeyboardMarkup([
                    [InlineKeyboardButton("▶️ Stream", url=stream_link)],
                    [InlineKeyboardButton("🖼️ Embed", url=embed_link)],
                    [InlineKeyboardButton("⬇️ Download", url=download_link)],
                ]),
            )
            await send_details(msg, storage_msg_id, get_extension(filename, fallback="mp4"))
        except Exception as e:
            logger.error(f"handle_media error: {e}")
            try:
                await processing.delete()
            except Exception:
                pass
            await msg.reply_text("❌ Process karte waqt error aaya, dobara try karo.")

async def get_link_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_allowed(update.effective_user.id):
        return
    args = context.args
    if len(args) < 2:
        return
    try:
        msg_id = int(args[0])
        filename = " ".join(args[1:])
        link = make_stream_link(msg_id, filename)
        embed_link = make_embed_link(msg_id, filename)
        dl_link = make_download_link(msg_id, filename)
        await update.message.reply_text(f"🔗 *Secured Links:*\n`{link}`\n`{embed_link}`\n`{dl_link}`", parse_mode="Markdown")
    except ValueError:
        pass

# ── OLD LINK CONVERTER ────────────────────────────────
# Purane (kisi bhi bot/domain ke) link se msg_id + filename nikaal kar, is bot ke SECRET_KEY/BASE_URL se naya working link banata hai.
# Purana ?code= ignore hota hai (wo purani key se bana tha).
_ANY_URL_RE = re.compile(r'https?://[^\s<>"\']+', re.I)
_MEDIA_EXT_RE = r'(?:mp4|mkv|avi|webm|mov|m4v|ts|flv|mp3|m4a|zip)'
_OLD_PATTERNS = [
    # .../<anything>/<msg_id>/<filename>[?...]    (animeverse/dl, animeverse/watch, stream, d, w ...)
    re.compile(r'/(?P<id>\d{1,12})/(?P<name>[^/?#]+)(?:[?#].*)?$'),
    # .../<filename>/<msg_id>
    re.compile(r'/(?P<name>[^/?#]+\.' + _MEDIA_EXT_RE + r')/(?P<id>\d{1,12})(?:[/?#].*)?$', re.I),
]

def parse_old_link(url: str):
    """(msg_id, filename) ya None."""
    u = url.rstrip(".,;)")
    parsed = urllib.parse.urlsplit(u)
    path = parsed.path
    for pat in _OLD_PATTERNS:
        m = pat.search(path)
        if m:
            name = urllib.parse.unquote(m.group("name"))
            if name and "." in name:
                return int(m.group("id")), name
    # query style: ?id=123&name=abc.mp4 / ?file=...
    q = urllib.parse.parse_qs(parsed.query)
    mid = (q.get("id") or q.get("msg_id") or q.get("message_id") or [None])[0]
    nm = (q.get("name") or q.get("filename") or q.get("file") or [None])[0]
    if mid and str(mid).isdigit() and nm:
        return int(mid), nm
    return None

async def convert_old_links(msg, text: str, skip_zip: bool = False) -> bool:
    """text me purane links mile to naye links reply karta hai. True = handle ho gaya."""
    found = []
    for m in _ANY_URL_RE.finditer(text):
        parsed = parse_old_link(m.group(0))
        if parsed and not (skip_zip and parsed[1].lower().endswith(".zip")):
            found.append((m.group(0), parsed))
    if not found:
        return False

    out, bad = [], []
    seen = set()
    for old, (msg_id, filename) in found:
        if (msg_id, filename) in seen:
            continue
        seen.add((msg_id, filename))
        # storage channel me ye message aur media hai ya nahi (galat channel / delete hone par pakad lo)
        note = ""
        try:
            sm = await pyro.get_messages(STORAGE_CHANNEL, msg_id)
            media = None if (not sm or sm.empty) else (sm.video or sm.document or sm.audio or sm.video_note)
            if not media:
                bad.append(f"❌ `{msg_id}` — {filename}\n   Storage channel me ye message/media nahi mila (STORAGE_CHANNEL alag hai ya file delete ho gayi).")
                continue
            real = getattr(media, "file_name", None)
            if real and real != filename:
                note = f"\n⚠️ Channel me file ka naam alag hai: `{real}`"
        except Exception as e:
            bad.append(f"❌ `{msg_id}` — check fail: {type(e).__name__}")
            continue
        out.append(
            f"✅ `{msg_id}` — {filename}{note}\n"
            f"▶️ Stream:\n`{make_stream_link(msg_id, filename)}`\n"
            f"🎞 Embed:\n`{make_embed_link(msg_id, filename)}`\n"
            f"⬇️ Download:\n`{make_download_link(msg_id, filename)}`"
        )
    parts = ["🔄 *Converted links*"] + out + bad
    full = "\n\n".join(parts)
    # Telegram 4096 limit
    for i in range(0, len(full), 3800):
        await msg.reply_text(full[i:i + 3800], parse_mode="Markdown", disable_web_page_preview=True)
    return True

async def convert_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_allowed(update.effective_user.id):
        return
    text = " ".join(context.args or [])
    if update.message.reply_to_message:
        text += " " + (update.message.reply_to_message.text or update.message.reply_to_message.caption or "")
    if not text.strip() or not await convert_old_links(update.message, text):
        await update.message.reply_text("Purana link bhejo: `/convert <old link>` (ya seedha link paste karo)", parse_mode="Markdown")

# ── FASTAPI SERVER WITH SINGLE CLIENT FIX ─────────────────────────────
 
@asynccontextmanager
async def lifespan(app: FastAPI):
    # App startup par global pyro client ko ek hi baar start karega
    # FIX: pyrofork Client() module import par banta hai aur tab ka purana event loop (self.loop) pakad leta hai.
    # asyncio.run() naya loop banata hai -> upload me 'attached to a different loop' error. Isliye running loop set karo.
    pyro.loop = asyncio.get_running_loop()
    await pyro.start()
    logger.info("Single Pyrogram Client successfully started!")
    try:
        if STORAGE_CHANNEL:
            chat_info = await pyro.get_chat(STORAGE_CHANNEL)
            logger.info(f"Connected and Cached Storage Channel: {chat_info.title}")
    except Exception as e:
        logger.error(f"Startup peer channel cache error: {e}")
    await load_state_from_firebase()
    if abyss.ENABLED and _saved_abyss_jobs:
        await abyss_mgr.resume(_saved_abyss_jobs)      # restart se pehle ke pending Abyss uploads dobara
    await publish_origin()
    yield
    if _stream_pool:
        try:
            await _stream_pool.close()
        except Exception:
            pass
    await pyro.stop()

web_app = FastAPI(title="AnimeVerse TG Stream Server", lifespan=lifespan)
 
web_app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET", "HEAD", "POST", "OPTIONS"],
    allow_headers=["Range", "Content-Type", "Authorization"],
)

@web_app.get("/")
async def index():
    return HTMLResponse("<html><body style='font-family:sans-serif;text-align:center;padding:80px;background:#000;color:#fff'><h1>🎬 AnimeVerse Stream Server</h1><p>Active & Secured 🔒</p></body></html>")

# ── CONVERT API (player -> bot) ───────────────────────
# Player har purana/koi bhi server link yahan bhejta hai, bot naya signed link wapas deta hai.
CONVERT_ALLOWED_ORIGINS = [o.strip().rstrip("/") for o in os.getenv("CONVERT_ALLOWED_ORIGINS", "").split(",") if o.strip()]
CONVERT_MAX_URLS = 80
CONVERT_RATE = int(os.getenv("CONVERT_RATE_PER_MIN", "60"))   # per IP, requests / minute
_conv_hits: dict = {}
_exists_cache: dict = {}     # msg_id -> (ts, bool)
EXISTS_TTL = 600

def _convert_one_url(url: str):
    """(old url) -> naya link ya None. Link ka type (watch/stream/download) wahi rehta hai."""
    parsed = parse_old_link(url)
    if not parsed:
        return None, None
    msg_id, filename = parsed
    low = url.lower()
    if "/watch/" in low or "/embed/" in low:
        new = make_embed_link(msg_id, filename)
    elif re.search(r'[?&]dl=1\b', low):
        new = make_download_link(msg_id, filename)
    else:
        new = make_stream_link(msg_id, filename)
    return msg_id, new

async def _existing_msg_ids(ids: list) -> set:
    now = time.time()
    need = [i for i in ids if i not in _exists_cache or now - _exists_cache[i][0] > EXISTS_TTL]
    if need:
        try:
            res = await pyro.get_messages(STORAGE_CHANNEL, need)
            if not isinstance(res, list):
                res = [res]
            have = set()
            for m in res:
                if m and not m.empty and (m.video or m.document or m.audio or m.video_note):
                    have.add(m.id)
            for i in need:
                _exists_cache[i] = (now, i in have)
        except Exception as e:
            logger.error(f"convert api: get_messages fail: {e!r}")
            return set(ids)       # Telegram error par band mat karo, link de do
    return {i for i in ids if _exists_cache.get(i, (0, True))[1]}

@web_app.api_route("/animeverse/api/convert", methods=["GET", "POST", "OPTIONS"])
@web_app.api_route("/api/convert", methods=["GET", "POST", "OPTIONS"])
async def api_convert(request: Request):
    origin = (request.headers.get("origin") or "").rstrip("/")
    if CONVERT_ALLOWED_ORIGINS and origin and origin not in CONVERT_ALLOWED_ORIGINS:
        raise HTTPException(status_code=403, detail="Origin not allowed")
    ip = (request.headers.get("cf-connecting-ip") or request.headers.get("x-forwarded-for", "").split(",")[0].strip()
          or (request.client.host if request.client else "?"))
    now = time.time()
    hits = [t for t in _conv_hits.get(ip, []) if now - t < 60]
    if len(hits) >= CONVERT_RATE:
        raise HTTPException(status_code=429, detail="Too many requests")
    hits.append(now)
    _conv_hits[ip] = hits
    if len(_conv_hits) > 5000:
        _conv_hits.clear()
    try:
        if request.method == "GET":          # browser se seedha test: .../api/convert?url=<purana link>
            urls = request.query_params.getlist("url")
        else:
            body = await request.json()
            urls = body.get("urls") or []
        if not isinstance(urls, list):
            raise ValueError
    except Exception:
        raise HTTPException(status_code=400, detail="Body must be {\"urls\": [...]}")
    urls = [u for u in urls if isinstance(u, str)][:CONVERT_MAX_URLS]

    planned = {}
    for u in dict.fromkeys(urls):
        mid, new = _convert_one_url(u)
        planned[u] = (mid, new)
    ids = sorted({m for m, n in planned.values() if m is not None})
    ok_ids = await _existing_msg_ids(ids) if ids else set()
    results = {u: (new if (mid in ok_ids and new) else None) for u, (mid, new) in planned.items()}
    return {"results": results}

# BRANDED ROUTE 1: WATCH PLAYER
@web_app.get("/animeverse/watch/{msg_id}/{filename:path}")
async def watch_file(msg_id: int, filename: str, code: str):
    decoded = urllib.parse.unquote(filename)
    if not verify_code(msg_id, decoded, code):
        raise HTTPException(status_code=403, detail="Invalid Link or Brand verification failed.")
 
    stream_url = f"/animeverse/dl/{msg_id}/{urllib.parse.quote(decoded)}?code={code}"
    safe_title = html_escape(decoded, quote=True)
 
    html = f"""<!DOCTYPE html>
<html lang="en">
<head><meta charset="UTF-8"><title>{safe_title}</title>
<style>body {{ background:#000; display:flex; justify-content:center; align-items:center; min-height:100vh; color:#fff }} video {{ width:100%; max-width:960px }}</style>
</head>
<body><video src="{stream_url}" controls playsinline></video></body>
</html>"""
    return HTMLResponse(html)

# ── PARALLEL STREAM SETTINGS ──────────────────────────
SEG_CHUNKS = int(os.getenv("SEG_CHUNKS", "2"))   # ek fetch task = 2 x 1MB (0.15GB RAM plan ke liye)
PREFETCH   = int(os.getenv("PREFETCH", "2"))     # kitne segments ek saath Telegram se aayenge
# RAM use ~ SEG_CHUNKS * PREFETCH MB per viewer (default ~12MB). Low RAM ho to PREFETCH=2 karo.

_stream_pool = None

def get_stream_pool():
    """Stream ke liye ek hi shared connection pool (har DC ki auth + ImportAuthorization sirf ek baar)."""
    global _stream_pool
    if _stream_pool is None and tgdl:
        _stream_pool = tgdl.MediaPool(pyro, int(os.getenv("STREAM_POOL", "8")),
                                      req_timeout=int(os.getenv("STREAM_REQ_TIMEOUT", "8")))   # atka hua chunk 8s mein chhodo (pehle 20s)
    return _stream_pool

async def fetch_segment_raw(message, seg_offset: int, seg_limit: int, retries: int = 2) -> bytes:
    """Stream segment (Telegram se seedha). Pehle shared pool (AUTH_BYTES_INVALID se bachata hai), na chale to purana raasta."""
    pool = get_stream_pool()
    if pool:
        src = message
        for attempt in range(2):
            try:
                data = await tgdl.fetch_segment(pool, src, seg_offset, seg_limit)
                if data:
                    return data
                break
            except tgdl.SourceExpired:
                try:   # file_reference expire -> message refresh
                    src = await pyro.get_messages(message.chat.id, message.id)
                    message_cache.pop(message.id, None)
                except Exception:
                    break
            except tgdl.PoolUnsupported:
                break
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.warning(f"stream pool fail ({type(e).__name__}: {e}) -> legacy raaste par")
                break
    return await asyncio.wait_for(fetch_segment_legacy(message, seg_offset, seg_limit, retries), timeout=30 + 10 * seg_limit)

# ── DISK SEGMENT CACHE ────────────────────────────────
# Jo episode bar bar dekhe jaate hain unke 1MB chunks runner ki disk par rakhe jaate hain (LRU).
# Dobara maangne par Telegram nahi jaana padta -> speed badhti hai, FloodWait kam aata hai.
# Same segment ek saath kayi users maangein to Telegram se sirf ek baar aata hai.
SEG_CACHE_DIR = os.getenv("SEG_CACHE_DIR", "/tmp/segcache")
SEG_CACHE_MB  = int(os.getenv("SEG_CACHE_MB", "3000"))   # 0 = cache band
_CH = 1024 * 1024
_cache_index: OrderedDict = OrderedDict()   # (msg_id, chunk_idx) -> size   (LRU: end = sabse naya)
_cache_bytes = 0
_cache_limit = 0
_seg_inflight: dict = {}                    # (msg_id, off, n) -> Future
_cstat = {"hit": 0, "miss": 0}

def _cache_init():
    global _cache_limit
    if SEG_CACHE_MB <= 0:
        return
    try:
        shutil.rmtree(SEG_CACHE_DIR, ignore_errors=True)
        os.makedirs(SEG_CACHE_DIR, exist_ok=True)
        free = shutil.disk_usage(SEG_CACHE_DIR).free
        # disk bharne se bachne ke liye: kam se kam 3GB free chhodo (ZIP/Abyss jobs ke liye)
        _cache_limit = max(0, min(SEG_CACHE_MB * 1024 * 1024, free - 3 * 1024 ** 3))
        logger.info(f"Segment cache: limit {_cache_limit // (1024 * 1024)} MB @ {SEG_CACHE_DIR}")
    except Exception as e:
        _cache_limit = 0
        logger.warning(f"Segment cache init fail, band: {e}")

_cache_init()

def _cpath(msg_id: int, idx: int) -> str:
    return os.path.join(SEG_CACHE_DIR, str(msg_id), str(idx))

def _cache_read(path: str):
    try:
        with open(path, "rb") as f:
            return f.read()
    except Exception:
        return None

def _cache_write(path: str, data: bytes) -> bool:
    try:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        tmp = path + ".tmp"
        with open(tmp, "wb") as f:
            f.write(data)
        os.replace(tmp, path)
        return True
    except Exception:
        return False

def _cache_evict():
    global _cache_bytes
    while _cache_bytes > _cache_limit and _cache_index:
        (mid, idx), size = _cache_index.popitem(last=False)
        _cache_bytes -= size
        try:
            os.remove(_cpath(mid, idx))
        except OSError:
            pass

async def _cache_store(msg_id: int, idx: int, data: bytes):
    global _cache_bytes
    key = (msg_id, idx)
    if key in _cache_index:
        return
    ok = await asyncio.to_thread(_cache_write, _cpath(msg_id, idx), data)
    if ok:
        _cache_index[key] = len(data)
        _cache_bytes += len(data)
        _cache_evict()

HEDGE_AFTER = float(os.getenv("HEDGE_AFTER", "4"))   # chunk itne second mein na aaye to dusre connection se dobara maango

def _swallow(t):
    """Background task ka result/exception chupchap le lo (warning na aaye)."""
    if not t.cancelled():
        t.exception()

# Telegram ko ek saath kitne chunk-requests jaayein (sab viewers milakar). Zyada hone par Telegram connection reset / timeout karta hai.
_tg_sem = asyncio.Semaphore(int(os.getenv("TG_PARALLEL", "6")))          # streaming/seek ke liye
_tg_dl_sem = asyncio.Semaphore(int(os.getenv("TG_DL_PARALLEL", "2")))    # &dl=1 downloads ke liye alag (streaming ko na roke)
_is_dl = contextvars.ContextVar("is_dl", default=False)
TG_PERMIT_MAX = float(os.getenv("TG_PERMIT_MAX", "6"))   # ek request slot ko itne second se zyada nahi rokega (atka request baad mein bhi chalta rahe, par line nahi rokta)

async def _tg_chunk(message, idx: int) -> bytes:
    """1 chunk Telegram se. Line (semaphore) mein khade requests cancel ho sakte hain (free, naya seek aage nikal jaata hai).
    Jo request Telegram ko ja chuka hai wo shield ke andar hai: cancel nahi hota -> connection kharab nahi hota.
    Atka hua request slot TG_PERMIT_MAX second baad chhod deta hai, taaki naye seek ko line mein na phansna pade."""
    sem = _tg_dl_sem if _is_dl.get() else _tg_sem
    t_q = time.time()
    await sem.acquire()
    wq = time.time() - t_q
    if wq > 2:
        logger.info(f"QUEUE WAIT {wq:.1f}s msg {message.id} chunk {idx} ({'download' if _is_dl.get() else 'stream'}) - Telegram slots bhare hain")
    loop = asyncio.get_running_loop()
    released = [False]
    def _release():
        if not released[0]:
            released[0] = True
            sem.release()
    timer = loop.call_later(TG_PERMIT_MAX, _release)
    t = asyncio.create_task(fetch_segment_raw(message, idx, 1))
    def _done(f):
        timer.cancel()
        _release()
        _swallow(f)
    t.add_done_callback(_done)
    return await asyncio.shield(t)

async def _fetch_chunk_hedged(message, idx: int) -> bytes:
    """1 chunk. Agar pehla request atak jaye (Telegram kabhi kabhi 10s+ chup rehta hai),
    to HEDGE_AFTER second baad wahi chunk dusre connection se bhi maangta hai; jo pehle aaye wo lo."""
    t1 = asyncio.create_task(_tg_chunk(message, idx))
    t1.add_done_callback(_swallow)
    tasks = [t1]
    try:
        done, _ = await asyncio.wait({t1}, timeout=HEDGE_AFTER)
        if done:
            return t1.result()
        t2 = asyncio.create_task(_tg_chunk(message, idx))
        t2.add_done_callback(_swallow)
        tasks.append(t2)
        pending = {t1, t2}
        last_exc = None
        while pending:
            done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
            for t in done:
                if not t.exception():
                    return t.result()
                last_exc = t.exception()
        raise last_exc
    finally:
        for t in tasks:          # line mein khade ya haare hue requests hatao (in-flight wale shield ki wajah se safe hain)
            if not t.done():
                t.cancel()

async def _fetch_cached(message, seg_offset: int, seg_limit: int) -> bytes:
    global _cache_bytes
    mid = message.id
    media = message.video or message.document or message.audio or message.video_note
    fsize = getattr(media, "file_size", 0) or 0
    last_idx = (fsize - 1) // _CH if fsize else -1

    chunks = {}
    for idx in range(seg_offset, seg_offset + seg_limit):
        if (mid, idx) in _cache_index:
            d = await asyncio.to_thread(_cache_read, _cpath(mid, idx))
            if d is not None and (len(d) == _CH or idx == last_idx):
                chunks[idx] = d
                _cache_index.move_to_end((mid, idx))
                continue
            # file gayab/kharab -> index se hatao
            sz = _cache_index.pop((mid, idx), 0)
            _cache_bytes -= sz
    # missing chunks ko continuous runs mein Telegram se lao
    idx = seg_offset
    end = seg_offset + seg_limit
    while idx < end:
        if idx in chunks:
            idx += 1
            continue
        run_start = idx
        while idx < end and idx not in chunks:
            idx += 1
        run_len = idx - run_start
        t0 = time.time()
        if run_len == 1:
            data = await _fetch_chunk_hedged(message, run_start)
        else:
            # chunks ek ke baad ek nahi, ek saath alag-alag connections se (pool ke 8 sessions) -> pehle user ko tez
            res = await asyncio.gather(*[_fetch_chunk_hedged(message, run_start + k) for k in range(run_len)])
            parts = []
            for r in res:
                parts.append(r)
                if len(r) < _CH:      # file khatam
                    break
            data = b"".join(parts)
        dt = time.time() - t0
        if dt > 4:
            logger.info(f"slow segment msg {mid} chunks {run_start}+{run_len}: {dt:.1f}s ({len(data) / _CH / max(dt, 0.001):.1f} MB/s)")
        for k in range(run_len):
            piece = data[k * _CH:(k + 1) * _CH]
            if not piece:
                break
            chunks[run_start + k] = piece
            # sirf poora 1MB chunk, ya file ka asli aakhri chunk cache karo
            if len(piece) == _CH or (run_start + k) == last_idx:
                await _cache_store(mid, run_start + k, piece)
    out = []
    for i in range(seg_offset, seg_offset + seg_limit):
        d = chunks.get(i)
        if not d:
            break
        out.append(d)
        if len(d) < _CH:
            break
    return b"".join(out)

async def fetch_segment(message, seg_offset: int, seg_limit: int, retries: int = 2) -> bytes:
    """Cache + request-merging wala segment fetch. Cache band ho to seedha Telegram."""
    if _cache_limit <= 0:
        return await fetch_segment_raw(message, seg_offset, seg_limit, retries)
    key = (message.id, seg_offset, seg_limit)
    fut = _seg_inflight.get(key)
    if fut is not None:
        try:
            return await asyncio.shield(fut)     # dusra user wahi segment la raha hai -> uska wait karo
        except asyncio.CancelledError:
            raise
        except Exception:
            return await fetch_segment_raw(message, seg_offset, seg_limit, retries)   # uska fetch fail hua -> khud lao
    fut = asyncio.get_running_loop().create_future()
    _seg_inflight[key] = fut
    try:
        before = len(_cache_index)
        data = await _fetch_cached(message, seg_offset, seg_limit)
        _cstat["miss" if len(_cache_index) > before else "hit"] += 1
        if (_cstat["hit"] + _cstat["miss"]) % 500 == 0:
            logger.info(f"Segment cache: hit {_cstat['hit']} / miss {_cstat['miss']}, "
                        f"{_cache_bytes // (1024 * 1024)} MB used")
        fut.set_result(data)
        return data
    except BaseException as e:
        if not fut.done():
            fut.set_exception(e if isinstance(e, Exception) else RuntimeError("cancelled"))
        fut.exception()   # "never retrieved" warning na aaye
        raise
    finally:
        _seg_inflight.pop(key, None)

PREWARM_HEAD_MB = int(os.getenv("PREWARM_HEAD_MB", "12"))   # upload ke turant baad shuru ke itne MB cache mein
PREWARM_TAIL_MB = int(os.getenv("PREWARM_TAIL_MB", "3"))    # aur aakhri itne MB (MP4 ka moov atom aksar end mein hota hai)
_prewarm_sem = asyncio.Semaphore(1)

async def prewarm_video(storage_msg_id: int):
    """Naya video upload hote hi uska shuru + aakhri hissa cache mein daal do,
    taaki pehla viewer bhi tez load paye. Fail ho to chupchap ignore (sirf optimisation)."""
    if _cache_limit <= 0 or PREWARM_HEAD_MB <= 0:
        return
    async with _prewarm_sem:
        try:
            message = await pyro.get_messages(STORAGE_CHANNEL, storage_msg_id)
            media = message.video or message.document or message.audio or message.video_note
            if not message or message.empty or not media:
                return
            total = max(1, math.ceil((media.file_size or 0) / _CH))
            head = min(PREWARM_HEAD_MB, total)
            await fetch_segment(message, 0, head)
            tail = min(PREWARM_TAIL_MB, total)
            if total - tail >= head:
                await fetch_segment(message, total - tail, tail)
            logger.info(f"Prewarm done: msg {storage_msg_id} (head {head}MB + tail {tail}MB)")
        except Exception as e:
            logger.warning(f"Prewarm fail msg {storage_msg_id}: {type(e).__name__}: {e}")

async def fetch_segment_legacy(message, seg_offset: int, seg_limit: int, retries: int = 2) -> bytes:
    """Telegram se seg_limit chunks (1MB each) lata hai, fail hone par retry."""
    last = None
    for attempt in range(retries + 1):
        try:
            parts = []
            async for c in pyro.stream_media(message, offset=seg_offset, limit=seg_limit):
                parts.append(c)
            return b"".join(parts)
        except FloodWait as e:
            await asyncio.sleep(e.value + 1)
            last = e
        except Exception as e:
            last = e
            await asyncio.sleep(0.3 * (attempt + 1))
    raise last

# BRANDED ROUTE 2: STREAM / DOWNLOAD (FIXED EXTRACTION)
@web_app.api_route("/animeverse/dl/{msg_id}/{filename:path}", methods=["GET", "HEAD"])
async def stream_file(msg_id: int, filename: str, code: str, request: Request, dl: int = 0):
    decoded = urllib.parse.unquote(filename)
 
    if not verify_code(msg_id, decoded, code):
        raise HTTPException(status_code=403, detail="Access Denied: Link manipulation detected.")
 
    cached = message_cache.get(msg_id)
    if cached and time.time() - cached[0] > MESSAGE_CACHE_TTL:
        message_cache.pop(msg_id, None)
        cached = None
 
    if cached:
        message = cached[1]
        message_cache.move_to_end(msg_id)  # LRU: recently used ko end pe rakho
    else:
        try:
            # Main pyro server instance se call ho raha hai bina kisi peer loss ke
            message = await pyro.get_messages(STORAGE_CHANNEL, msg_id)
            if not message or message.empty:
                raise ValueError("Empty message from Telegram")
            message_cache[msg_id] = (time.time(), message)
            if len(message_cache) > MESSAGE_CACHE_LIMIT:
                message_cache.popitem(last=False)  # sabse purana entry hata do (RAM bounded rakhne ke liye)
        except Exception as e:
            logger.error(f"Media extraction crash for msg_id {msg_id}: {e}")
            raise HTTPException(status_code=404, detail="Media extraction failed from Telegram Storage.")
 
    media = message.video or message.document or message.audio or message.video_note
    if not media:
        raise HTTPException(status_code=404, detail="No media found in the specified storage ID.")
        
    file_size = media.file_size
    mime_type = getattr(media, "mime_type", None)
    if not mime_type or mime_type == "application/octet-stream":
        mime_type = mimetypes.guess_type(decoded)[0] or "video/mp4"
    CHUNK_SIZE = 1 * 1024 * 1024
 
    # ---- Range parsing (suffix range "bytes=-N" bhi supported) ----
    range_header = request.headers.get("range")
    start = 0
    end = file_size - 1
    if range_header:
        try:
            spec = range_header.replace("bytes=", "").split(",")[0].strip()
            a, b = spec.split("-", 1)
            if a == "":                      # bytes=-N  -> last N bytes
                n = int(b)
                start = max(file_size - n, 0)
            else:
                start = int(a)
                if b != "":
                    end = min(int(b), file_size - 1)
        except Exception:
            raise HTTPException(status_code=416, detail="Bad Range header")
        if start >= file_size or start > end:
            raise HTTPException(status_code=416, detail="Range not satisfiable",
                                headers={"Content-Range": f"bytes */{file_size}"})
 
    content_length = end - start + 1
    offset = start // CHUNK_SIZE
    first_chunk_cut = start % CHUNK_SIZE
    limit = math.ceil((content_length + first_chunk_cut) / CHUNK_SIZE)
 
    download_filename = f"[AnimeVerse] {decoded}"
    safe_filename = urllib.parse.quote(download_filename)
 
    response_headers = {
        "Content-Type": mime_type,
        "Accept-Ranges": "bytes",
        "Content-Disposition": f"{'attachment' if dl else 'inline'}; filename*=UTF-8''{safe_filename}",
        "Content-Length": str(content_length),
        "Cache-Control": "public, max-age=3600",
    }
    if range_header:
        response_headers["Content-Range"] = f"bytes {start}-{end}/{file_size}"
 
    if request.method == "HEAD":
        return Response(status_code=206 if range_header else 200, headers=response_headers)
 
    # ---- Parallel read-ahead plan ----
    # Pehla segment sirf 1 chunk (jaldi pehla byte), baaki SEG_CHUNKS ke segments.
    segs = []
    i = 0
    while i < limit:
        n = 1 if i == 0 else min(SEG_CHUNKS, limit - i)
        segs.append((offset + i, n))
        i += n
 
    async def generator():
        tasks = []          # (segment_no, task)
        next_i = 0
        bytes_sent = 0
        first = True
        outcome = "client_left"      # client beech mein chhod de to yahi rehta hai
        t_req = time.time()
        _is_dl.set(bool(dl))         # is request ke saare fetch tasks ye flag inherit karte hain
        mb = 1024 * 1024
        logger.info(f"REQ msg {msg_id} {'DL' if dl else 'STREAM'} range {start / mb:.1f}MB-{end / mb:.1f}MB ({content_length / mb:.1f}MB)")
        try:
            while next_i < len(segs) and len(tasks) < PREFETCH:
                tasks.append((next_i, asyncio.create_task(fetch_segment(message, *segs[next_i]))))
                next_i += 1
            while tasks:
                seg_no, tk = tasks[0]
                try:
                    data = await tk
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    # ek baar seedha dobara try (pehle response chupchap kat jaata tha -> player freeze)
                    logger.warning(f"segment {seg_no} fail ({type(e).__name__}: {e}) msg {msg_id} -> dobara try")
                    data = await fetch_segment(message, *segs[seg_no])
                tasks.pop(0)
                if next_i < len(segs):
                    tasks.append((next_i, asyncio.create_task(fetch_segment(message, *segs[next_i]))))
                    next_i += 1
                if first:
                    data = data[first_chunk_cut:]
                    first = False
                remaining = content_length - bytes_sent
                if remaining <= 0:
                    break
                if len(data) > remaining:
                    data = data[:remaining]
                if not data:
                    break
                if bytes_sent == 0:
                    ttfb = time.time() - t_req
                    if ttfb > 2:   # pehla byte dene mein 2s se zyada laga -> log (seek/slow load pakadne ke liye)
                        logger.info(f"SLOW START msg {msg_id} range {start // mb}MB: pehla data {ttfb:.1f}s mein (Telegram side)")
                yield data
                bytes_sent += len(data)
            outcome = "done" if bytes_sent >= content_length else f"SHORT(file jaldi khatam)"
        except asyncio.CancelledError:
            raise
        except Exception as e:
            outcome = f"ERROR {type(e).__name__}: {e}"
            logger.error(f"Stream error msg_id {msg_id}: {e}")
        finally:
            for _, t in tasks:       # client gaya: line mein khade fetch cancel (free); Telegram ko ja chuke wale khud poore honge
                t.add_done_callback(_swallow)
                t.cancel()
            logger.info(f"END msg {msg_id} {'DL' if dl else 'STREAM'} range {start / mb:.1f}MB: bheja {bytes_sent / mb:.1f}/{content_length / mb:.1f}MB, {time.time() - t_req:.1f}s, {outcome}")

    return StreamingResponse(generator(), status_code=206 if range_header else 200, headers=response_headers)

# ── MAIN RUNNER ───────────────────────────────────────
 
async def run_bot():
    app = (
        Application.builder()
        .token(BOT_TOKEN)
        .connection_pool_size(32)          # default 1 tha -> parallel edits PoolTimeout se fail
        .pool_timeout(15)
        .connect_timeout(15)
        .read_timeout(30)
        .write_timeout(30)
        .get_updates_connection_pool_size(4)
        .get_updates_read_timeout(30)
        .concurrent_updates(True)          # ek handler (heavy/slow) baaki sabko block na kare
        .build()
    )
    # restart ke gap me aaye messages ko drop mat karo (DROP_PENDING_UPDATES=1 se purana behaviour)
    await app.bot.delete_webhook(drop_pending_updates=os.getenv("DROP_PENDING_UPDATES", "0") == "1")
    app.add_handler(CommandHandler("start",       start))
    app.add_handler(CommandHandler("setup",       setup_cmd))
    app.add_handler(CommandHandler("mysetup",     current_setup_cmd))
    app.add_handler(CommandHandler("clearsetup",  clear_setup_cmd))
    app.add_handler(CommandHandler("status",      status_cmd))
    app.add_handler(CommandHandler("restartnow",  restartnow_cmd))
    app.add_handler(CommandHandler("getlink",     get_link_cmd))
    app.add_handler(CommandHandler("convert",     convert_cmd))
    app.add_handler(CommandHandler("abyss",       abyss_cmd))
    app.add_handler(CommandHandler("abyss_cancel", abyss_cancel_cmd))
    app.add_handler(MessageHandler(filters.VIDEO | filters.Document.ALL | filters.AUDIO | filters.VIDEO_NOTE, handle_media))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_text_link))
    global bot_app
    bot_app = app
    await app.initialize()
    await app.start()
    await app.updater.start_polling(allowed_updates=Update.ALL_TYPES)
    return app

async def run_server():
    global uv_server
    config = uvicorn.Config(web_app, host="0.0.0.0", port=PORT, log_level="info")
    uv_server = uvicorn.Server(config)
    await uv_server.serve()

async def _handover_stop():
    """Restart ke liye: state save karke server band."""
    await save_state_to_firebase()
    if uv_server:
        uv_server.should_exit = True

async def _no_running_jobs(timeout: float) -> bool:
    # chal rahe Abyss uploads ko khatam hone ka time do (queue wale Firebase me safe hain)
    if not abyss.ENABLED:
        return True
    return await abyss_mgr.wait_idle(timeout)

async def main():
    global handover
    bot_app_ = await run_bot()
    if autorestart.ENABLED:
        handover = autorestart.Handover(
            started_at=autorestart.run_started_at(),
            pause_queue=abyss_mgr.pause,
            running_done=_no_running_jobs,
            queued_users=abyss_mgr.users,
            save_state=save_state_to_firebase,
            notify=lambda uid, text: bot_app_.bot.send_message(uid, text),
            stop_app=_handover_stop,
        )
        handover.start()
    else:
        logger.info("Auto-restart band (GitHub Actions ke bahar ya AUTO_RESTART=0).")
    try:
        await run_server()
    finally:
        await bot_app_.updater.stop()
        await bot_app_.stop()
        await bot_app_.shutdown()

if __name__ == "__main__":
    asyncio.run(main())
