import asyncio
import hashlib
import zipfile
import glob
import logging
import os
import re
import shutil
import sqlite3
import subprocess
import tempfile
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import urlparse

import requests
import yt_dlp
from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.constants import ChatAction
from telegram.error import TelegramError
from telegram.ext import (
    Application, ContextTypes, MessageHandler, CommandHandler, CallbackQueryHandler,
    ChatMemberHandler, filters
)

TOKEN = os.getenv("BOT_TOKEN", "").strip()
DEVELOPER_ID = int(os.getenv("DEVELOPER_ID", "0") or 0)
DEVELOPER_USERNAME = os.getenv("DEVELOPER_USERNAME", "").strip().lstrip("@")
SOURCE_URL = os.getenv("SOURCE_URL", "").strip()
MAX_DURATION = int(os.getenv("MAX_DURATION_SECONDS", "900"))
MAX_UPLOAD_MB = int(os.getenv("MAX_UPLOAD_MB", "49"))
MAX_PARALLEL_DOWNLOADS = max(1, int(os.getenv("MAX_PARALLEL_DOWNLOADS", "4")))
COOKIES_PATH = Path(os.getenv("COOKIES_PATH", "/data/cookies.txt"))
DB_PATH = os.getenv("BOT_DATABASE", "/data/musicbot.db")
CACHE_DIR = Path(os.getenv("AUDIO_CACHE_DIR", "/data/audio_cache"))
BACKUP_INTERVAL_SECONDS = 24 * 60 * 60
CACHE_LOCKS = {}
DOWNLOAD_SEMAPHORE = asyncio.Semaphore(MAX_PARALLEL_DOWNLOADS)

logging.basicConfig(format="%(asctime)s | %(levelname)s | %(name)s | %(message)s", level=os.getenv("LOG_LEVEL", "INFO"))
log = logging.getLogger("music-bot")


@contextmanager
def db():
    Path(DB_PATH).parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(DB_PATH, timeout=30)
    try:
        con.execute("PRAGMA journal_mode=WAL")
        con.executescript("""
            CREATE TABLE IF NOT EXISTS users (user_id INTEGER PRIMARY KEY);
            CREATE TABLE IF NOT EXISTS groups (chat_id INTEGER PRIMARY KEY, title TEXT, username TEXT, invite_link TEXT);
            CREATE TABLE IF NOT EXISTS audio_cache (cache_key TEXT PRIMARY KEY, title TEXT NOT NULL, file_path TEXT NOT NULL, created_at TEXT DEFAULT CURRENT_TIMESTAMP);
            CREATE TABLE IF NOT EXISTS subscribers (user_id INTEGER PRIMARY KEY);
            CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS custom_replies (keyword TEXT PRIMARY KEY, response TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS stats (key TEXT PRIMARY KEY, value INTEGER NOT NULL DEFAULT 0);
        """)
        group_cols = {row[1] for row in con.execute("PRAGMA table_info(groups)").fetchall()}
        for name in ("title", "username", "invite_link"):
            if name not in group_cols:
                con.execute(f"ALTER TABLE groups ADD COLUMN {name} TEXT")
        # Safe migrations for databases created by earlier versions.
        cols = {row[1] for row in con.execute("PRAGMA table_info(users)").fetchall()}
        for name, decl in (("username", "TEXT"), ("first_name", "TEXT"), ("last_name", "TEXT"), ("greeted", "INTEGER NOT NULL DEFAULT 0"), ("blocked", "INTEGER NOT NULL DEFAULT 0")):
            if name not in cols:
                con.execute(f"ALTER TABLE users ADD COLUMN {name} {decl}")
        yield con
        con.commit()
    finally:
        con.close()


def setting(key, default=""):
    with db() as con:
        row = con.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
    return row[0] if row else default


def set_setting(key, value):
    with db() as con:
        con.execute("INSERT INTO settings(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key, str(value)))


def remember_user(user):
    with db() as con:
        row = con.execute("SELECT greeted, blocked FROM users WHERE user_id=?", (user.id,)).fetchone()
        is_new = row is None
        was_blocked = bool(row and row[1])
        needs_welcome = is_new or bool(row and not row[0]) or was_blocked
        con.execute("""INSERT INTO users(user_id,username,first_name,last_name,greeted,blocked)
            VALUES(?,?,?,?,0,0) ON CONFLICT(user_id) DO UPDATE SET
            username=excluded.username, first_name=excluded.first_name, last_name=excluded.last_name, blocked=0""",
            (user.id, user.username, user.first_name, user.last_name))
        return is_new, was_blocked, needs_welcome

def mark_user_blocked(user_id, blocked):
    with db() as con:
        con.execute("UPDATE users SET blocked=? WHERE user_id=?", (1 if blocked else 0, user_id))

def mark_greeted(user_id):
    with db() as con:
        con.execute("UPDATE users SET greeted=1 WHERE user_id=?", (user_id,))

def increment_stat(key):
    with db() as con:
        con.execute("INSERT INTO stats(key,value) VALUES(?,1) ON CONFLICT(key) DO UPDATE SET value=value+1", (key,))

def user_tag(user):
    import html
    name = html.escape(user.full_name or "مستخدم")
    return f'<a href="tg://user?id={user.id}">{name}</a>'


def remember_group(chat_id, title=None, username=None, invite_link=None):
    with db() as con:
        con.execute("""INSERT INTO groups(chat_id,title,username,invite_link) VALUES(?,?,?,?)
            ON CONFLICT(chat_id) DO UPDATE SET
            title=COALESCE(excluded.title,groups.title),
            username=COALESCE(excluded.username,groups.username),
            invite_link=COALESCE(excluded.invite_link,groups.invite_link)""",
            (chat_id, title, username, invite_link))


def make_cache_key(query):
    normalized = " ".join((query or "").strip().casefold().split())
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()


def get_cached_audio(cache_key):
    with db() as con:
        row = con.execute("SELECT title,file_path FROM audio_cache WHERE cache_key=?", (cache_key,)).fetchone()
        if row and Path(row[1]).is_file():
            return row[0], row[1]
        if row:
            con.execute("DELETE FROM audio_cache WHERE cache_key=?", (cache_key,))
    return None


def save_cached_audio(cache_key, title, file_path):
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    cached_path = CACHE_DIR / f"{cache_key}.mp3"
    shutil.copy2(file_path, cached_path)
    with db() as con:
        con.execute("INSERT INTO audio_cache(cache_key,title,file_path) VALUES(?,?,?) "
                    "ON CONFLICT(cache_key) DO UPDATE SET title=excluded.title,file_path=excluded.file_path,created_at=CURRENT_TIMESTAMP",
                    (cache_key, title, str(cached_path)))
    return str(cached_path)


def clean_title(value):
    value = re.sub(r'[\\/:*?"<>|]+', " ", value or "")
    return (re.sub(r"\s+", " ", value).strip(" .-_")[:120] or "audio")


def is_supported_url(text):
    try:
        host = (urlparse(text.strip()).hostname or "").lower()
        return any(domain in host for domain in ("youtube.com", "youtu.be", "music.youtube.com", "tiktok.com"))
    except Exception:
        return False


def prepare_cookies(workdir):
    """Use a cookies.txt file uploaded by the developer through the bot."""
    candidates = (COOKIES_PATH, Path(__file__).resolve().parent / "cookies.txt")
    for path in candidates:
        if path.is_file() and path.stat().st_size > 0:
            return str(path)
    return None


def download_audio(query, workdir):
    """Download using a sequence of format selectors instead of relying on one format."""
    target = query if is_supported_url(query) else f"ytsearch1:{query}"
    cookies = prepare_cookies(workdir)
    # yt-dlp treats '/' as fallback, and the explicit attempts below cover
    # extractors that expose an unusual or incomplete format list.
    # Prefer a lighter audio-only stream for faster downloads, then fall back
    # to any available audio/video format if the source has no low-bitrate stream.
    format_attempts = (
        "bestaudio[abr<=96]/bestaudio/best",
        "bestaudio[abr<=128]/bestaudio/best",
        "bestaudio/best",
        "best[acodec!=none]/best",
    )
    last_error = None
    for selector in format_attempts:
        for old_file in glob.glob(os.path.join(workdir, "source.*")):
            try:
                os.remove(old_file)
            except OSError:
                pass
        opts = {
            "format": selector,
            "outtmpl": os.path.join(workdir, "source.%(ext)s"),
            "noplaylist": True, "quiet": True, "no_warnings": True,
            "ignoreerrors": False, "restrictfilenames": True,
            "socket_timeout": 18, "retries": 2,
            "extractor_retries": 2, "fragment_retries": 2,
            "file_access_retries": 2,
            "concurrent_fragment_downloads": 8,
            "http_chunk_size": 10485760,
            "max_filesize": MAX_UPLOAD_MB * 1024 * 1024,
            "overwrites": True,
        }
        if cookies:
            opts["cookiefile"] = cookies
        try:
            with yt_dlp.YoutubeDL(opts) as ydl:
                info = ydl.extract_info(target, download=True)
            if info and "entries" in info:
                info = next((entry for entry in info["entries"] if entry), None)
            if not info:
                raise RuntimeError("ما لكيت نتيجة مناسبة.")
            duration = info.get("duration")
            if duration and duration > MAX_DURATION:
                raise RuntimeError(f"مدة المقطع أطول من الحد المسموح ({MAX_DURATION // 60} دقيقة).")
            files = [p for p in glob.glob(os.path.join(workdir, "source.*"))
                     if not p.lower().endswith((".part", ".ytdl")) and os.path.isfile(p)]
            if files:
                return info, max(files, key=os.path.getsize)
            raise RuntimeError("لم ينتج يوتيوب ملفاً صوتياً قابلاً للتنزيل.")
        except Exception as exc:
            last_error = exc
            log.warning("Download attempt failed with format '%s': %s", selector, exc)
            # Search results and links are retried with another available format.
            continue
    raise RuntimeError(f"تعذر تنزيل هذا المقطع بعد تجربة الصيغ البديلة. السبب الأخير: {last_error}")


def fetch_cover(url, path):
    if not url:
        return None
    try:
        response = requests.get(url, timeout=20, headers={"User-Agent": "Mozilla/5.0"})
        response.raise_for_status()
        if len(response.content) > 8 * 1024 * 1024:
            return None
        Path(path).write_bytes(response.content)
        return path
    except Exception as exc:
        log.warning("Cover download failed: %s", exc)
        return None


def make_mp3(source, output, cover, title, bot_username):
    if not shutil.which("ffmpeg"):
        raise RuntimeError("FFmpeg غير موجود على الاستضافة.")
    cmd = ["ffmpeg", "-y", "-i", source]
    if cover:
        cmd += ["-i", cover, "-map", "0:a:0", "-map", "1:v:0"]
    else:
        cmd += ["-map", "0:a:0"]
    # Small mono MP3: much faster to encode/upload and adequate for speech/music previews.
    cmd += ["-c:a", "libmp3lame", "-b:a", "64k", "-ac", "1", "-ar", "32000", "-threads", "2"]
    if cover:
        cmd += ["-c:v", "mjpeg", "-disposition:v:0", "attached_pic"]
    cmd += ["-id3v2_version", "3", "-metadata", f"title={title}", "-metadata", f"artist=@{bot_username}", "-metadata", "album=", "-metadata", "comment=", output]
    result = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    if result.returncode:
        log.error("FFmpeg error: %s", result.stderr[-2000:])
        raise RuntimeError("تعذر تحويل الصوت إلى MP3.")
    return output


def is_dev(user_id):
    return bool(DEVELOPER_ID and user_id == DEVELOPER_ID)


def home_keyboard(bot_username, user_id):
    rows = [
        [InlineKeyboardButton("➕ أضفني لمجموعتك", url=f"https://t.me/{bot_username}?startgroup=true&admin=delete_messages+restrict_members+invite_users")],
        [InlineKeyboardButton("👨‍💻 المطور", url=f"https://t.me/{DEVELOPER_USERNAME}") if DEVELOPER_USERNAME else InlineKeyboardButton("👨‍💻 المطور", callback_data="developer") ,
         InlineKeyboardButton("📢 السورس", url=SOURCE_URL) if SOURCE_URL.startswith("https://t.me/") else InlineKeyboardButton("📢 السورس", callback_data="source")]
    ]
    if is_dev(user_id):
        rows.append([InlineKeyboardButton("⚙️ لوحة المطور", callback_data="admin_panel")])
    return InlineKeyboardMarkup(rows)


def admin_keyboard():
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("▶️ التشغيل", callback_data="maintenance_off"), InlineKeyboardButton("⏸ الإيقاف", callback_data="maintenance_on")],
        [InlineKeyboardButton("📊 الإحصائيات", callback_data="stats_menu")],
        [InlineKeyboardButton("📣 الإذاعة", callback_data="broadcast_menu"), InlineKeyboardButton("🔒 الاشتراك الإجباري", callback_data="force_sub_menu")],
        [InlineKeyboardButton("👋 رسالة الترحيب", callback_data="welcome_menu"), InlineKeyboardButton("💬 ردود مخصصة", callback_data="replies_menu")],
        [InlineKeyboardButton("🗑 حذف الردود", callback_data="replies_delete_menu"), InlineKeyboardButton("👥 المجموعات", callback_data="groups_menu")],
        [InlineKeyboardButton("🖼 صورة الدمج", callback_data="merge_media_menu")],
        [InlineKeyboardButton("🍪 رفع ملف الكوكيز", callback_data="cookies_upload_menu")],
        [InlineKeyboardButton("رجوع", callback_data="home")]
    ])


async def subscribed(update, context):
    channel = setting("force_channel", "")
    enabled = setting("force_enabled", "0") == "1"
    if not enabled or not channel:
        return True
    user = update.effective_user
    if not user:
        return True
    try:
        member = await context.bot.get_chat_member(chat_id=channel, user_id=user.id)
        if member.status in ("member", "administrator", "creator") or (member.status == "restricted" and getattr(member, "is_member", False)):
            return True
    except TelegramError as exc:
        log.warning("Force-sub membership check failed: %s", exc)
        await update.effective_message.reply_text("تعذر التحقق من الاشتراك حالياً. تأكد أن البوت مشرف بالقناة.")
        return False
    link = setting("force_link", "")
    keyboard = [[InlineKeyboardButton("📢 اشترك بالقناة", url=link)]] if link.startswith("https://") else []
    keyboard.append([InlineKeyboardButton("✅ تحققت من الاشتراك", callback_data="check_subscription")])
    await update.effective_message.reply_text("لازم تشترك بقناة البوت أولاً حتى تستخدمه.", reply_markup=InlineKeyboardMarkup(keyboard))
    return False


async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    message = update.effective_message
    user = update.effective_user
    if user:
        is_new, was_blocked, needs_welcome = remember_user(user)
    else:
        is_new = was_blocked = needs_welcome = False
    if update.effective_chat and update.effective_chat.type in ("group", "supergroup"):
        remember_group(update.effective_chat.id)
        await message.reply_text(
            "🎵 أهلاً بيك ببوت بُني!\n\n"
            "📌 شرح الاستخدام:\n"
            "• لطلب أغنية اكتب: يوت ثم اسم الأغنية.\n"
            "• أو أرسل رابط يوتيوب أو تيك توك مباشرة.\n"
            "• راح يوصلك ملف MP3 مع صورة الغلاف إذا متوفرة.\n\n"
            "⚙️ الإعدادات والأزرار متاحة بالمحادثة الخاصة مع البوت."
        )
        return
    if setting("maintenance", "0") == "1" and not is_dev(user.id if user else 0):
        await message.reply_text("🛠 البوت في وضع الصيانة حالياً. حاول مرة ثانية بعد قليل.")
        return
    if not await subscribed(update, context):
        return
    if user and needs_welcome:
        import html
        template = setting("welcome_text", "أهلاً بيك {name} نورت بوت الميوزك 🎵")
        safe_values = {"name": html.escape(user.first_name or user.full_name or "صديقي"), "username": html.escape('@'+user.username if user.username else "بدون يوزر"), "id": str(user.id)}
        try:
            welcome = template.format(**safe_values)
        except Exception:
            welcome = "أهلاً بيك نورت بوت الميوزك 🎵"
        await message.reply_text(welcome)
        mark_greeted(user.id)
        kind = "مستخدم جديد" if is_new else "عاد بعد إعادة فتح البوت"
        dev_text = (f"✅ تم الترحيب بـ {kind}:\n"
                    f"الاسم: {user_tag(user)}\n"
                    f"اليوزر: @{html.escape(user.username) if user.username else 'بدون يوزر'}\n"
                    f"الأيدي: <code>{user.id}</code>")
        if DEVELOPER_ID:
            try:
                await context.bot.send_message(DEVELOPER_ID, dev_text, parse_mode="HTML")
            except TelegramError:
                log.warning("Could not notify developer about user start")
    me = await context.bot.get_me()
    text = ("🎵 أهلاً بيك ببوت بُني!\n\n"
            "لطلب أغنية اكتب:\nيوت اسم الأغنية\n\n"
            "أو أرسل رابط يوتيوب أو تيك توك مباشرة.\n"
            "راح يوصلك ملف MP3 مع صورة الغلاف إذا متوفرة.")
    markup = home_keyboard(me.username or "", user.id if user else 0)
    media_id = setting("home_media_id", "")
    media_type = setting("home_media_type", "")
    if media_id and media_type == "photo":
        await message.reply_photo(media_id, caption=text, reply_markup=markup)
    elif media_id and media_type == "video":
        await message.reply_video(media_id, caption=text, reply_markup=markup)
    else:
        await message.reply_text(text, reply_markup=markup)


async def send_developer(update, context):
    msg = update.effective_message
    if not DEVELOPER_ID:
        await msg.reply_text("حساب المطور غير مضبوط حالياً.")
        return
    username = DEVELOPER_USERNAME
    if not username:
        try:
            chat = await context.bot.get_chat(DEVELOPER_ID)
            username = (chat.username or "").lstrip("@")
        except TelegramError:
            pass
    markup = InlineKeyboardMarkup([[InlineKeyboardButton("👨‍💻 حساب المطور", url=f"https://t.me/{username}")]]) if username else None
    try:
        photos = await context.bot.get_user_profile_photos(DEVELOPER_ID, limit=1)
        if photos.total_count:
            await msg.reply_photo(photos.photos[0][-1].file_id, caption="👨‍💻 حساب مطور البوت", reply_markup=markup)
            return
    except TelegramError:
        pass
    await msg.reply_text("👨‍💻 حساب مطور البوت", reply_markup=markup)


async def music_help(update, context):
    await update.effective_message.reply_text(
        "🎵 طريقة طلب الموسيقى\n\n"
        "1) اكتب: يوت ثم مسافة ثم اسم الأغنية.\n"
        "مثال: يوت Adele Hello\n\n"
        "2) أو أرسل رابط يوتيوب/تيك توك مباشرة.\n"
        "راح أبحث عن الصوت وأجهزه بصيغة MP3."
    )


async def handle_music(update: Update, context: ContextTypes.DEFAULT_TYPE):
    message = update.effective_message
    user = update.effective_user
    if not message or not message.text:
        return
    if user:
        remember_user(user)
    if update.effective_chat and update.effective_chat.type in ("group", "supergroup"):
        remember_group(update.effective_chat.id)
    text = message.text.strip()
    if text == "بوت":
        await message.reply_text("اسمي بُني ووظيفتي أرسل أغاني 🎵")
        return
    if text in ("بني", "بُني"):
        await message.reply_text("ها عيوني كولي شنو تريد من أغنيه؟", reply_to_message_id=message.message_id)
        return
    with db() as con:
        custom = con.execute("SELECT response FROM custom_replies WHERE keyword=?", (text,)).fetchone()
    if custom:
        await message.reply_text(custom[0], reply_to_message_id=message.message_id)
        return
    if text == "المطور":
        await send_developer(update, context)
        return
    if text in ("لوحة المطور", "لوحة المطور؟"):
        if not is_dev(user.id if user else 0):
            await message.reply_text("⛔ هذا الأمر للمطور فقط.")
            return
        await message.reply_text("⚙️ لوحة تحكم المطور", reply_markup=admin_keyboard())
        return
    if text.lower() in ("ميوزك", "ميوزك؟", "music"):
        await music_help(update, context)
        return
    if setting("maintenance", "0") == "1" and not is_dev(user.id if user else 0):
        await message.reply_text("🛠 البوت في وضع الصيانة حالياً.")
        return
    if not await subscribed(update, context):
        return
    if text.startswith("يوت"):
        query = text[3:].strip(" :：-")
    elif is_supported_url(text):
        query = text
    else:
        return
    if not query:
        await message.reply_text("اكتب اسم الأغنية بعد كلمة يوت، أو أرسل رابط يوتيوب/تيك توك.")
        return

    status = await message.reply_text("انتظر قليلاً … 🎵")
    workdir = tempfile.mkdtemp(prefix="music_")
    cache_key = make_cache_key(query)
    username = (await context.bot.get_me()).username or "MusicBot"
    cache_lock = CACHE_LOCKS.setdefault(cache_key, asyncio.Lock())
    try:
        async with cache_lock:
            cached = await asyncio.to_thread(get_cached_audio, cache_key)
            if cached:
                title, output = cached
                log.info("Audio cache hit: %s", cache_key[:12])
                try:
                    await status.edit_text("⚡ حصلت الأغنية بالمخزن، جاري إرسالها…")
                except TelegramError:
                    pass
            else:
                async with DOWNLOAD_SEMAPHORE:
                    info, source = await asyncio.to_thread(download_audio, query, workdir)
                    title = clean_title(info.get("title") or query)
                    cover = await asyncio.to_thread(fetch_cover, info.get("thumbnail"), os.path.join(workdir, "cover.jpg"))
                    output = os.path.join(workdir, f"{title}.mp3")
                    await asyncio.to_thread(make_mp3, source, output, cover, title, username)
                    output = await asyncio.to_thread(save_cached_audio, cache_key, title, output)
        size_mb = os.path.getsize(output) / (1024 * 1024)
        if size_mb > MAX_UPLOAD_MB:
            raise RuntimeError(f"حجم الملف {size_mb:.1f}MB ويتجاوز حد الإرسال ({MAX_UPLOAD_MB}MB).")
        with open(output, "rb") as audio:
            await message.reply_audio(audio=audio, title=title, performer=f"@{username}", filename=f"{title}.mp3", caption=f"@{username}", reply_to_message_id=message.message_id, read_timeout=180, write_timeout=180, connect_timeout=30)
        increment_stat("requests")
        await status.delete()
    except Exception as exc:
        log.exception("Music request failed")
        error = str(exc)
        if "Sign in to confirm" in error or "not a bot" in error.lower():
            error = "يوتيوب طلب التحقق من تسجيل الدخول. راجع إعداد ملف cookies.txt الخاص والآمن على الاستضافة."
        try:
            await status.edit_text(f"❌ ما كدرت أجهز الأغنية.\n{error[:650]}")
        except TelegramError:
            await message.reply_text(f"❌ ما كدرت أجهز الأغنية.\n{error[:650]}")
    finally:
        shutil.rmtree(workdir, ignore_errors=True)


async def admin_panel(update, context):
    q = update.callback_query
    if not is_dev(q.from_user.id):
        await q.answer("هذا الزر للمطور فقط", show_alert=True)
        return
    await q.answer()
    await q.edit_message_text("⚙️ لوحة تحكم المطور", reply_markup=admin_keyboard())


async def callback_router(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    data = q.data or ""
    if data == "check_subscription":
        await q.answer()
        if await subscribed(update, context):
            await q.message.reply_text("✅ تم التحقق من اشتراكك. هسه تكدر تستخدم البوت.")
        return
    if data == "developer":
        await q.answer()
        await send_developer(update, context)
        return
    if data == "source":
        await q.answer()
        if SOURCE_URL.startswith("https://"):
            await context.bot.send_message(q.message.chat_id, SOURCE_URL)
        else:
            await q.message.reply_text("رابط السورس غير مضبوط.")
        return
    if data == "home":
        await q.answer()
        me = await context.bot.get_me()
        await q.edit_message_text("🎵 القائمة الرئيسية", reply_markup=home_keyboard(me.username or "", q.from_user.id))
        return
    if not is_dev(q.from_user.id):
        await q.answer("هذا الزر للمطور فقط", show_alert=True)
        return
    if data == "admin_panel":
        await admin_panel(update, context)
    elif data == "maintenance_on":
        context.user_data.pop("admin_action", None)
        set_setting("maintenance", "1")
        await q.answer("تم تفعيل الصيانة")
        await q.edit_message_text("⏸ تم إيقاف استقبال الطلبات. لوحة المطور", reply_markup=admin_keyboard())
    elif data == "maintenance_off":
        context.user_data.pop("admin_action", None)
        set_setting("maintenance", "0")
        await q.answer("تم تشغيل البوت")
        await q.edit_message_text("▶️ البوت يعمل الآن. لوحة المطور", reply_markup=admin_keyboard())
    elif data == "broadcast_menu":
        context.user_data["admin_action"] = "broadcast_choose"
        await q.answer()
        await q.edit_message_text("📣 اختار نوع الإذاعة:", reply_markup=InlineKeyboardMarkup([
            [InlineKeyboardButton("الكل", callback_data="bc_all")],
            [InlineKeyboardButton("المستخدمين فقط", callback_data="bc_users"), InlineKeyboardButton("المجموعات فقط", callback_data="bc_groups")],
            [InlineKeyboardButton("رجوع", callback_data="admin_panel")]
        ]))
    elif data.startswith("bc_"):
        audience = data[3:]
        context.user_data["broadcast_audience"] = audience
        context.user_data["admin_action"] = "broadcast_wait"
        await q.answer()
        await q.edit_message_text("أرسل الآن الرسالة أو الرابط أو الصورة التي تريد إذاعتها.\nللإلغاء اكتب /cancel")
    elif data == "merge_media_menu":
        context.user_data["admin_action"] = "merge_media_wait"
        await q.answer()
        await q.edit_message_text(
            "🖼 صورة الدمج\n\nأرسل صورة أو فيديو حتى يظهر أعلى رسالة البداية في الخاص، وتظهر أزرار البوت أسفلها.\n"
            "سيتم عرضها لكل عضو يفتح البوت بالخاص.\n\nللإلغاء اكتب /cancel.",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("رجوع", callback_data="admin_panel")]])
        )
    elif data == "cookies_upload_menu":
        context.user_data["admin_action"] = "cookies_upload_wait"
        await q.answer()
        await q.edit_message_text(
            "🍪 رفع ملف كوكيز يوتيوب\n\nأرسل ملف cookies.txt بصيغة Netscape كملف (Document)، وليس كنص أو صورة.\n"
            "سيُحفظ مباشرة على الاستضافة ويستخدمه البوت تلقائياً للتنزيل.\n"
            "لا ترسل الملف لأي شخص؛ يحتوي بيانات جلسة حساسة.\n\nللإلغاء اكتب /cancel.",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("رجوع", callback_data="admin_panel")]])
        )
    elif data == "stats_menu":
        with db() as con:
            users = con.execute("SELECT COUNT(*) FROM users").fetchone()[0]
            groups = con.execute("SELECT COUNT(*) FROM groups").fetchone()[0]
            subs = con.execute("SELECT COUNT(*) FROM subscribers").fetchone()[0]
            requests = con.execute("SELECT value FROM stats WHERE key='requests'").fetchone()
        await q.answer()
        await q.edit_message_text(f"📊 إحصائيات بُني\n\n👤 المستخدمون: {users}\n👥 المجموعات: {groups}\n🔔 المشتركين المسجلين: {subs}\n🎵 الأغاني المرسلة: {requests[0] if requests else 0}", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("تحديث", callback_data="stats_menu")],[InlineKeyboardButton("رجوع", callback_data="admin_panel")]]))
    elif data == "welcome_menu":
        context.user_data["admin_action"] = "welcome_wait"
        await q.answer()
        await q.edit_message_text("👋 أرسل نص الترحيب الجديد. المتغيرات المتاحة: {name} و {username} و {id}.\nمثال: هلا {name} نورتنا\nمعلومات المستخدم الثابتة (الاسم واليوزر والأيدي) تُرسل للمطور بشكل منفصل.\nللإلغاء /cancel", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("رجوع", callback_data="admin_panel")]]))
    elif data == "replies_menu":
        context.user_data["admin_action"] = "reply_wait"
        await q.answer()
        await q.edit_message_text("💬 أرسل الرد بهذا الشكل:\nالكلمة | الرد\nمثال:\nشلونك | الحمدلله بخير\nأرسل كلمة حذف | الكلمة لحذف رد.\nللإلغاء /cancel", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("رجوع", callback_data="admin_panel")]]))
    elif data.startswith("replies_delete_menu"):
        page = 0
        try:
            page = int(data.split(":", 1)[1])
        except (ValueError, IndexError):
            pass
        with db() as con:
            rows = con.execute("SELECT keyword FROM custom_replies ORDER BY keyword LIMIT 10 OFFSET ?", (page * 10,)).fetchall()
            total = con.execute("SELECT COUNT(*) FROM custom_replies").fetchone()[0]
        buttons = [[InlineKeyboardButton(f"🗑 {row[0][:38]}", callback_data=f"replydel:{page}:{i}")] for i, row in enumerate(rows)]
        nav = []
        if page > 0:
            nav.append(InlineKeyboardButton("⬅️ السابق", callback_data=f"replies_delete_menu:{page-1}"))
        if (page + 1) * 10 < total:
            nav.append(InlineKeyboardButton("التالي ➡️", callback_data=f"replies_delete_menu:{page+1}"))
        if nav:
            buttons.append(nav)
        buttons.append([InlineKeyboardButton("رجوع", callback_data="admin_panel")])
        await q.answer()
        await q.edit_message_text("🗑 اختر الرد الذي تريد حذفه:" if rows else "ماكو ردود مخصصة محفوظة حالياً.", reply_markup=InlineKeyboardMarkup(buttons))
    elif data.startswith("replydel:"):
        try:
            _, page_text, index_text = data.split(":", 2)
            page, index = int(page_text), int(index_text)
            with db() as con:
                row = con.execute("SELECT keyword FROM custom_replies ORDER BY keyword LIMIT 1 OFFSET ?", (page * 10 + index,)).fetchone()
                if row:
                    con.execute("DELETE FROM custom_replies WHERE keyword=?", (row[0],))
            await q.answer("تم حذف الرد" if row else "الرد غير موجود")
            with db() as con:
                rows = con.execute("SELECT keyword FROM custom_replies ORDER BY keyword LIMIT 10 OFFSET ?", (page * 10,)).fetchall()
                total = con.execute("SELECT COUNT(*) FROM custom_replies").fetchone()[0]
            buttons = [[InlineKeyboardButton(f"🗑 {r[0][:38]}", callback_data=f"replydel:{page}:{i}")] for i, r in enumerate(rows)]
            nav = []
            if page > 0:
                nav.append(InlineKeyboardButton("⬅️ السابق", callback_data=f"replies_delete_menu:{page-1}"))
            if (page + 1) * 10 < total:
                nav.append(InlineKeyboardButton("التالي ➡️", callback_data=f"replies_delete_menu:{page+1}"))
            if nav: buttons.append(nav)
            buttons.append([InlineKeyboardButton("رجوع", callback_data="admin_panel")])
            await q.edit_message_text("🗑 اختر الرد الذي تريد حذفه:" if rows else "ماكو ردود مخصصة محفوظة حالياً.", reply_markup=InlineKeyboardMarkup(buttons))
        except Exception:
            log.exception("Could not delete custom reply")
            await q.answer("تعذر حذف الرد", show_alert=True)
    elif data.startswith("groups_menu"):
        page = 0
        try:
            page = int(data.split(":", 1)[1])
        except (ValueError, IndexError):
            pass
        with db() as con:
            rows = con.execute("SELECT chat_id,title,username,invite_link FROM groups ORDER BY title,chat_id LIMIT 10 OFFSET ?", (page * 10,)).fetchall()
            total = con.execute("SELECT COUNT(*) FROM groups").fetchone()[0]
        buttons = []
        for chat_id, title, username, invite_link in rows:
            label = (title or str(chat_id))[:42]
            link = f"https://t.me/{username}" if username else invite_link
            if link:
                buttons.append([InlineKeyboardButton(f"👥 {label}", url=link)])
            else:
                buttons.append([InlineKeyboardButton(f"👥 {label}", callback_data=f"group_info:{chat_id}")])
        nav = []
        if page > 0: nav.append(InlineKeyboardButton("⬅️ السابق", callback_data=f"groups_menu:{page-1}"))
        if (page + 1) * 10 < total: nav.append(InlineKeyboardButton("التالي ➡️", callback_data=f"groups_menu:{page+1}"))
        if nav: buttons.append(nav)
        buttons.append([InlineKeyboardButton("رجوع", callback_data="admin_panel")])
        await q.answer()
        await q.edit_message_text(f"👥 المجموعات المضافة ({total})\nاضغط على اسم المجموعة لفتحها:", reply_markup=InlineKeyboardMarkup(buttons))
    elif data.startswith("group_info:"):
        chat_id = int(data.split(":", 1)[1])
        with db() as con:
            row = con.execute("SELECT title,username,invite_link FROM groups WHERE chat_id=?", (chat_id,)).fetchone()
        await q.answer()
        if not row:
            await q.message.reply_text("المجموعة غير موجودة بالسجل.")
        else:
            title, username, invite_link = row
            link = f"https://t.me/{username}" if username else invite_link
            markup = InlineKeyboardMarkup([[InlineKeyboardButton("فتح المجموعة", url=link)]]) if link else None
            await q.message.reply_text(f"اسم المجموعة: {title or 'غير معروف'}\nالمعرف: <code>{chat_id}</code>\nرابط الدخول: {'متوفر' if link else 'غير متوفر؛ يحتاج البوت صلاحية إنشاء رابط دعوة.'}", parse_mode="HTML", reply_markup=markup)
    elif data == "force_sub_menu":
        enabled = setting("force_enabled", "0") == "1"
        await q.answer()
        await q.edit_message_text(
            f"الاشتراك الإجباري: {'مفعّل' if enabled else 'متوقف'}\nالقناة الحالية: {setting('force_channel', 'غير محددة')}\n\nأرسل معرف القناة ورابطها بهذا الشكل:\n@channel https://t.me/channel\nويجب أن يكون البوت مشرفاً بالقناة.",
            reply_markup=InlineKeyboardMarkup([
                [InlineKeyboardButton("تفعيل الاشتراك", callback_data="force_on"), InlineKeyboardButton("إيقاف الاشتراك", callback_data="force_off")],
                [InlineKeyboardButton("رجوع", callback_data="admin_panel")]
            ])
        )
        context.user_data["admin_action"] = "force_config"
    elif data == "force_on":
        context.user_data.pop("admin_action", None)
        set_setting("force_enabled", "1")
        await q.answer("تم تفعيل الاشتراك الإجباري")
        await q.edit_message_text("تم التفعيل. تأكد من تحديد القناة ورابطها وأن البوت مشرف فيها.", reply_markup=admin_keyboard())
    elif data == "force_off":
        context.user_data.pop("admin_action", None)
        set_setting("force_enabled", "0")
        await q.answer("تم إيقاف الاشتراك الإجباري")
        await q.edit_message_text("تم إيقاف الاشتراك الإجباري.", reply_markup=admin_keyboard())


async def handle_admin_text(update, context):
    user = update.effective_user
    msg = update.effective_message
    if not user or not is_dev(user.id):
        return False
    action = context.user_data.get("admin_action")
    if action == "cookies_upload_wait":
        document = msg.document
        if not document or not (document.file_name or "").lower().endswith(".txt"):
            await msg.reply_text("أرسل ملف cookies.txt بصيغة TXT كملف Document، أو /cancel للإلغاء.")
            return True
        if document.file_size and document.file_size > 5 * 1024 * 1024:
            await msg.reply_text("حجم ملف الكوكيز كبير. الحد الأقصى 5 ميغابايت.")
            return True
        temp_path = None
        try:
            tg_file = await context.bot.get_file(document.file_id)
            temp_fd, temp_name = tempfile.mkstemp(prefix="cookies_upload_", suffix=".txt")
            os.close(temp_fd)
            temp_path = Path(temp_name)
            await tg_file.download_to_drive(custom_path=str(temp_path))
            raw = temp_path.read_bytes()
            if b"Netscape HTTP Cookie File" not in raw[:1024]:
                await msg.reply_text("الملف مو بصيغة Netscape cookies.txt الصحيحة. صدّره من جديد وحاول.")
                return True
            COOKIES_PATH.parent.mkdir(parents=True, exist_ok=True)
            staged = COOKIES_PATH.with_suffix(COOKIES_PATH.suffix + ".new")
            staged.write_bytes(raw)
            try:
                os.chmod(staged, 0o600)
            except OSError:
                pass
            staged.replace(COOKIES_PATH)
            try:
                os.chmod(COOKIES_PATH, 0o600)
            except OSError:
                pass
            context.user_data.pop("admin_action", None)
            await msg.reply_text("✅ تم رفع وحفظ ملف الكوكيز بنجاح. البوت راح يستخدمه تلقائياً بالتنزيل، وما تحتاج أي متغير كوكيز.", reply_markup=admin_keyboard())
        except Exception as exc:
            log.exception("Failed to save uploaded YouTube cookies")
            await msg.reply_text(f"تعذر حفظ ملف الكوكيز: {type(exc).__name__}. حاول مرة ثانية.")
        finally:
            if temp_path:
                temp_path.unlink(missing_ok=True)
        return True
    if action == "merge_media_wait":
        if msg.photo:
            set_setting("home_media_id", msg.photo[-1].file_id)
            set_setting("home_media_type", "photo")
        elif msg.video:
            set_setting("home_media_id", msg.video.file_id)
            set_setting("home_media_type", "video")
        else:
            await msg.reply_text("أرسل صورة أو فيديو فقط، أو /cancel للإلغاء.")
            return True
        context.user_data.pop("admin_action", None)
        await msg.reply_text("✅ تم حفظ صورة الدمج. ستظهر أعلى رسالة البداية في الخاص لكل الأعضاء، والأزرار أسفلها.", reply_markup=admin_keyboard())
        return True
    if action == "welcome_wait" and msg.text:
        set_setting("welcome_text", msg.text[:3500])
        context.user_data.pop("admin_action", None)
        await msg.reply_text("✅ تم تحديث رسالة الترحيب.", reply_markup=admin_keyboard())
        return True
    if action == "reply_wait" and msg.text:
        raw = msg.text.strip()
        if raw.startswith("حذف |"):
            keyword = raw.split("|", 1)[1].strip()
            with db() as con:
                con.execute("DELETE FROM custom_replies WHERE keyword=?", (keyword,))
            await msg.reply_text("تم حذف الرد إذا كان موجوداً.", reply_markup=admin_keyboard())
            context.user_data.pop("admin_action", None)
            return True
        if "|" not in raw:
            await msg.reply_text("الصيغة: الكلمة | الرد")
            return True
        keyword, response = [part.strip() for part in raw.split("|", 1)]
        if not keyword or not response:
            await msg.reply_text("لازم تكتب الكلمة والرد.")
            return True
        with db() as con:
            con.execute("INSERT INTO custom_replies(keyword,response) VALUES(?,?) ON CONFLICT(keyword) DO UPDATE SET response=excluded.response", (keyword[:100], response[:3500]))
        context.user_data.pop("admin_action", None)
        await msg.reply_text("✅ تم حفظ الرد المخصص.", reply_markup=admin_keyboard())
        return True
    if action == "force_config" and msg.text:
        parts = msg.text.strip().split()
        if len(parts) < 2 or not parts[0].startswith("@") or not parts[1].startswith("https://"):
            await msg.reply_text("الصيغة المطلوبة: @channel https://t.me/channel")
            return True
        set_setting("force_channel", parts[0])
        set_setting("force_link", parts[1])
        context.user_data.pop("admin_action", None)
        await msg.reply_text("✅ تم حفظ قناة الاشتراك ورابطها. تأكد أن البوت مشرف بالقناة.", reply_markup=admin_keyboard())
        return True
    if action == "broadcast_wait":
        audience = context.user_data.pop("broadcast_audience", "all")
        context.user_data.pop("admin_action", None)
        with db() as con:
            users = [r[0] for r in con.execute("SELECT user_id FROM users").fetchall()] if audience in ("all", "users") else []
            groups = [r[0] for r in con.execute("SELECT chat_id FROM groups").fetchall()] if audience in ("all", "groups") else []
        targets = list(dict.fromkeys(users + groups))
        await msg.reply_text(f"بدأت الإذاعة إلى {len(targets)} محادثة...")
        sent = failed = 0
        for chat_id in targets:
            try:
                await context.bot.copy_message(chat_id=chat_id, from_chat_id=msg.chat_id, message_id=msg.message_id)
                sent += 1
            except TelegramError:
                failed += 1
            await asyncio.sleep(0.04)
        await msg.reply_text(f"✅ انتهت الإذاعة.\nتم الإرسال: {sent}\nتعذر الإرسال: {failed}", reply_markup=admin_keyboard())
        return True
    return False


async def store_group_details(chat, context, discover_link=False):
    if not chat or chat.type not in ("group", "supergroup"):
        return None
    title, username = chat.title, chat.username
    invite_link = None
    with db() as con:
        existing = con.execute("SELECT title,username,invite_link FROM groups WHERE chat_id=?", (chat.id,)).fetchone()
    if existing:
        title = title or existing[0]
        username = username or existing[1]
        invite_link = existing[2]
    if discover_link and not username and not invite_link:
        try:
            fresh = await context.bot.get_chat(chat.id)
            title = fresh.title or title
            username = fresh.username or username
            invite_link = getattr(fresh, "invite_link", None) or invite_link
        except TelegramError:
            pass
        if not username and not invite_link:
            try:
                member = await context.bot.get_chat_member(chat.id, context.bot.id)
                if member.status == "administrator" and getattr(member, "can_invite_users", False):
                    invite = await context.bot.create_chat_invite_link(chat.id, name="بوت بُني")
                    invite_link = invite.invite_link
            except TelegramError:
                pass
    remember_group(chat.id, title, username, invite_link)
    return title, username, invite_link


async def track_group_message(update, context):
    chat = update.effective_chat
    if chat and chat.type in ("group", "supergroup"):
        await store_group_details(chat, context, discover_link=False)


async def track_bot_added(update, context):
    cm = update.my_chat_member
    if not cm:
        return
    old_status = cm.old_chat_member.status
    new_status = cm.new_chat_member.status
    if cm.chat.type in ("group", "supergroup") and new_status in ("member", "administrator"):
        details = await store_group_details(cm.chat, context, discover_link=True)
        if old_status not in ("member", "administrator") and DEVELOPER_ID:
            title, username, invite_link = details or (cm.chat.title, cm.chat.username, None)
            link = f"https://t.me/{username}" if username else invite_link
            msg = f"➕ تمت إضافة بوت بُني إلى مجموعة جديدة\n\nاسم المجموعة: {title or 'غير معروف'}\nالمعرف: <code>{cm.chat.id}</code>\nرابط: {link or 'ما متوفر'}"
            try:
                await context.bot.send_message(DEVELOPER_ID, msg, parse_mode="HTML", disable_web_page_preview=True)
            except TelegramError:
                log.warning("Could not notify developer about bot added to group")
    elif cm.chat.type == "private":
        if new_status in ("kicked", "left"):
            mark_user_blocked(cm.chat.id, True)


async def track_chat_member(update, context):
    cm = update.chat_member
    if not cm:
        return
    user = cm.new_chat_member.user
    if cm.chat.type == "channel" and cm.chat.username and setting("force_channel", "").lstrip("@").lower() == cm.chat.username.lower():
        if cm.new_chat_member.status in ("member", "administrator", "creator"):
            with db() as con:
                con.execute("INSERT OR IGNORE INTO subscribers(user_id) VALUES(?)", (user.id,))
        elif cm.new_chat_member.status in ("left", "kicked"):
            with db() as con:
                con.execute("DELETE FROM subscribers WHERE user_id=?", (user.id,))


async def cancel(update, context):
    context.user_data.pop("admin_action", None)
    context.user_data.pop("broadcast_audience", None)
    await update.effective_message.reply_text("تم الإلغاء.")


def create_database_backup():
    """Create a consistent SQLite snapshot; cookies and credentials are deliberately excluded."""
    backup_dir = Path(tempfile.mkdtemp(prefix="buni_backup_"))
    db_copy = backup_dir / "musicbot.db"
    source = sqlite3.connect(DB_PATH, timeout=30)
    try:
        target = sqlite3.connect(str(db_copy))
        try:
            source.backup(target)
        finally:
            target.close()
    finally:
        source.close()
    readme = backup_dir / "RESTORE.txt"
    readme.write_text(
        "نسخة قاعدة بيانات بوت بُني\n\n"
        "تحتوي هذه النسخة على المستخدمين والمجموعات والإعدادات والردود المخصصة والإحصائيات وفهرس التخزين المؤقت.\n"
        "لا تحتوي على ملف cookies.txt أو توكن البوت أو أي أسرار.\n\n"
        "للاستعادة: أوقف البوت، احتفظ بنسخة من /data/musicbot.db الحالية، ثم استبدلها بالملف musicbot.db من هذا الأرشيف وأعد تشغيل البوت.\n",
        encoding="utf-8"
    )
    archive = backup_dir / "buni_database_backup.zip"
    with zipfile.ZipFile(archive, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.write(db_copy, arcname="musicbot.db")
        zf.write(readme, arcname="RESTORE.txt")
    return backup_dir, archive


async def daily_backup_loop(app):
    while True:
        await asyncio.sleep(BACKUP_INTERVAL_SECONDS)
        if not DEVELOPER_ID:
            continue
        backup_dir = archive = None
        try:
            backup_dir, archive = await asyncio.to_thread(create_database_backup)
            with open(archive, "rb") as f:
                await app.bot.send_document(
                    chat_id=DEVELOPER_ID, document=f,
                    filename=f"buni_database_backup_{__import__('datetime').datetime.now().strftime('%Y%m%d_%H%M')}.zip",
                    caption="🗄️ النسخة الاحتياطية اليومية لقاعدة بيانات بوت بُني (كل 24 ساعة)."
                )
            log.info("Daily database backup sent to developer")
        except Exception:
            log.exception("Daily database backup failed")
        finally:
            if backup_dir:
                shutil.rmtree(backup_dir, ignore_errors=True)


async def post_init(app):
    await app.bot.set_my_commands([])
    # Initialize the database before the first scheduled backup, even on an idle bot.
    with db():
        pass
    app.create_task(daily_backup_loop(app), name="daily-database-backup")


def main():
    if not TOKEN:
        raise RuntimeError("BOT_TOKEN مو مضبوط. أضفه ضمن Variables في Railway.")
    if not DEVELOPER_ID:
        log.warning("DEVELOPER_ID is not set; developer panel will be unavailable.")
    app = Application.builder().token(TOKEN).concurrent_updates(16).post_init(post_init).build()
    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("admin", lambda u, c: admin_panel_command(u, c)))
    app.add_handler(CommandHandler("cancel", cancel))
    app.add_handler(CallbackQueryHandler(callback_router))
    app.add_handler(ChatMemberHandler(track_chat_member, ChatMemberHandler.CHAT_MEMBER))
    app.add_handler(ChatMemberHandler(track_bot_added, ChatMemberHandler.MY_CHAT_MEMBER))
    app.add_handler(MessageHandler((filters.TEXT & ~filters.COMMAND) | filters.PHOTO | filters.VIDEO | filters.Document.ALL, handle_admin_or_music))
    app.add_handler(MessageHandler(filters.ChatType.GROUPS, track_group_message), group=-1)
    log.info("Music bot started; parallel downloads=%s", MAX_PARALLEL_DOWNLOADS)
    app.run_polling(allowed_updates=Update.ALL_TYPES, drop_pending_updates=True)


async def admin_panel_command(update, context):
    if not is_dev(update.effective_user.id):
        await update.effective_message.reply_text("هذا الأمر للمطور فقط.")
        return
    await update.effective_message.reply_text("⚙️ لوحة تحكم المطور", reply_markup=admin_keyboard())


async def handle_admin_or_music(update, context):
    if await handle_admin_text(update, context):
        return
    await handle_music(update, context)


if __name__ == "__main__":
    main()
