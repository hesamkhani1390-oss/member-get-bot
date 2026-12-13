"""
Member Get Pro - Telegram membership/rewards bot
Deployment target: Belmo Web Service (Webhook)
Python: 3.11+
Required environment variables:
  BOT_TOKEN
  ADMIN_ID
  WEBHOOK_BASE_URL   e.g. https://your-service-domain.example
  WEBHOOK_SECRET     random string, 1-256 chars [A-Za-z0-9_-]
Optional:
  DB_PATH            default ./data/member_get.db
  SUPPORT_USERNAME   default @support
  REFERRAL_REWARD    default 5
  DAILY_REWARD       default 2
  PORT               provided by hosting platform
"""

import asyncio
import logging
import os
import re
import sqlite3
from contextlib import contextmanager
from datetime import date
from pathlib import Path
from urllib.parse import urlparse

from telegram import (
    Update,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
)
from telegram.constants import ChatMemberStatus
from telegram.error import TelegramError, RetryAfter, Forbidden, BadRequest
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

# ---------------- Configuration ----------------

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
ADMIN_ID_TEXT = os.getenv("ADMIN_ID", "").strip()
WEBHOOK_BASE_URL = os.getenv("WEBHOOK_BASE_URL", "").strip().rstrip("/")
WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET", "").strip()
PORT = int(os.getenv("PORT", "3000"))

DB_PATH = Path(os.getenv("DB_PATH", "./data/member_get.db"))
SUPPORT_USERNAME = os.getenv("SUPPORT_USERNAME", "@support").strip()
REFERRAL_REWARD = max(0, int(os.getenv("REFERRAL_REWARD", "5")))
DAILY_REWARD = max(0, int(os.getenv("DAILY_REWARD", "2")))

if not BOT_TOKEN:
    raise RuntimeError("Missing BOT_TOKEN environment variable.")
if not ADMIN_ID_TEXT.isdigit():
    raise RuntimeError("ADMIN_ID must be a numeric Telegram user ID.")
ADMIN_ID = int(ADMIN_ID_TEXT)
if not WEBHOOK_BASE_URL:
    raise RuntimeError("Missing WEBHOOK_BASE_URL environment variable.")
if not WEBHOOK_SECRET or not re.fullmatch(r"[A-Za-z0-9_-]{1,256}", WEBHOOK_SECRET):
    raise RuntimeError("WEBHOOK_SECRET must be 1-256 characters: letters, digits, _ or -.")
parsed_base = urlparse(WEBHOOK_BASE_URL)
if parsed_base.scheme != "https" or not parsed_base.netloc:
    raise RuntimeError("WEBHOOK_BASE_URL must be a valid https:// URL.")

WEBHOOK_PATH = f"telegram/{WEBHOOK_SECRET}"
WEBHOOK_URL = f"{WEBHOOK_BASE_URL}/{WEBHOOK_PATH}"

# ---------------- Logging ----------------

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("member_get")

# ---------------- Database ----------------

DB_PATH.parent.mkdir(parents=True, exist_ok=True)

@contextmanager
def db():
    con = sqlite3.connect(DB_PATH, timeout=30)
    con.row_factory = sqlite3.Row
    try:
        con.execute("PRAGMA foreign_keys = ON")
        con.execute("PRAGMA busy_timeout = 30000")
        yield con
        con.commit()
    except Exception:
        con.rollback()
        raise
    finally:
        con.close()

def init_db():
    with db() as con:
        con.execute("PRAGMA journal_mode = WAL")
        con.executescript("""
        CREATE TABLE IF NOT EXISTS users (
            id INTEGER PRIMARY KEY,
            username TEXT NOT NULL DEFAULT '',
            first_name TEXT NOT NULL DEFAULT '',
            coins INTEGER NOT NULL DEFAULT 0 CHECK(coins >= 0),
            invited_by INTEGER,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            last_daily_claim TEXT
        );

        CREATE TABLE IF NOT EXISTS tasks (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            channel TEXT NOT NULL,
            link TEXT NOT NULL,
            reward INTEGER NOT NULL CHECK(reward > 0),
            active INTEGER NOT NULL DEFAULT 1,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
        );

        CREATE TABLE IF NOT EXISTS completed (
            user_id INTEGER NOT NULL,
            task_id INTEGER NOT NULL,
            completed_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY(user_id, task_id),
            FOREIGN KEY(user_id) REFERENCES users(id),
            FOREIGN KEY(task_id) REFERENCES tasks(id)
        );

        CREATE TABLE IF NOT EXISTS campaigns (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER NOT NULL,
            campaign_type TEXT NOT NULL DEFAULT 'advertise',
            title TEXT NOT NULL,
            link TEXT NOT NULL,
            description TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending',
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            reviewed_at TEXT
        );

        CREATE TABLE IF NOT EXISTS coin_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER NOT NULL,
            amount INTEGER NOT NULL,
            reason TEXT NOT NULL,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY(user_id) REFERENCES users(id)
        );

        CREATE INDEX IF NOT EXISTS idx_users_coins ON users(coins DESC);
        CREATE INDEX IF NOT EXISTS idx_campaign_status ON campaigns(status);
        """)

def add_coins(con, user_id: int, amount: int, reason: str):
    if amount <= 0:
        return
    con.execute("UPDATE users SET coins = coins + ? WHERE id = ?", (amount, user_id))
    con.execute(
        "INSERT INTO coin_history(user_id, amount, reason) VALUES(?, ?, ?)",
        (user_id, amount, reason[:200]),
    )

def register_user(tg_user, referral_id=None):
    with db() as con:
        existing = con.execute("SELECT id FROM users WHERE id=?", (tg_user.id,)).fetchone()
        con.execute(
            """INSERT INTO users(id, username, first_name)
               VALUES(?, ?, ?)
               ON CONFLICT(id) DO UPDATE SET
                 username=excluded.username,
                 first_name=excluded.first_name""",
            (tg_user.id, tg_user.username or "", tg_user.first_name or ""),
        )
        if existing is None and referral_id and referral_id != tg_user.id:
            inviter = con.execute("SELECT id FROM users WHERE id=?", (referral_id,)).fetchone()
            if inviter:
                con.execute(
                    "UPDATE users SET invited_by=? WHERE id=? AND invited_by IS NULL",
                    (referral_id, tg_user.id),
                )
                if con.execute("SELECT changes()").fetchone()[0] == 1:
                    add_coins(con, referral_id, REFERRAL_REWARD, f"Referral: {tg_user.id}")
                    return referral_id
    return None

def get_user_coins(user_id):
    with db() as con:
        row = con.execute("SELECT coins FROM users WHERE id=?", (user_id,)).fetchone()
        return int(row["coins"]) if row else 0

def is_admin(user_id):
    return user_id == ADMIN_ID

# ---------------- Keyboards / UI ----------------

def main_menu():
    rows = [
        [
            InlineKeyboardButton("🎯 کسب سکه", callback_data="tasks"),
            InlineKeyboardButton("🎁 پاداش روزانه", callback_data="daily"),
        ],
        [
            InlineKeyboardButton("📣 ثبت تبلیغ", callback_data="advertise"),
            InlineKeyboardButton("🛍 تبلیغ محصول", callback_data="product"),
        ],
        [
            InlineKeyboardButton("👛 کیف پول", callback_data="wallet"),
            InlineKeyboardButton("👥 دعوت دوستان", callback_data="invite"),
        ],
        [
            InlineKeyboardButton("📊 آمار من", callback_data="stats"),
            InlineKeyboardButton("🏆 برترین‌ها", callback_data="top"),
        ],
        [
            InlineKeyboardButton("📜 قوانین", callback_data="rules"),
            InlineKeyboardButton("☎️ پشتیبانی", callback_data="support"),
        ],
    ]
    return InlineKeyboardMarkup(rows)

def back_menu():
    return InlineKeyboardMarkup([[InlineKeyboardButton("🏠 منوی اصلی", callback_data="home")]])

def admin_menu():
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("📈 آمار سامانه", callback_data="admin_stats")],
        [InlineKeyboardButton("📋 درخواست‌های تبلیغ", callback_data="admin_campaigns")],
        [InlineKeyboardButton("🏠 منوی اصلی", callback_data="home")],
    ])

WELCOME = (
    "✨ به <b>Member Get Pro</b> خوش اومدی!\n\n"
    "اینجا می‌تونی با انجام تسک‌های واقعی سکه جمع کنی، "
    "دوستات رو دعوت کنی و درخواست تبلیغ ثبت کنی.\n\n"
    "👇 از منوی زیر شروع کن."
)

# ---------------- Commands ----------------

async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    referral_id = None
    if context.args:
        try:
            referral_id = int(context.args[0])
        except (TypeError, ValueError):
            referral_id = None

    rewarded_inviter = register_user(user, referral_id)
    if rewarded_inviter:
        try:
            await context.bot.send_message(
                rewarded_inviter,
                f"🎉 یک دوست جدید با لینک تو وارد شد؛ {REFERRAL_REWARD} سکه به کیف پولت اضافه شد."
            )
        except TelegramError:
            pass

    await update.message.reply_text(
        WELCOME,
        reply_markup=main_menu(),
        parse_mode="HTML",
    )

async def help_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "راهنمای Member Get Pro\n\n"
        "/start - شروع ربات\n"
        "/help - راهنما\n"
        "برای مدیریت تسک‌ها و تبلیغات، مدیر از /admin استفاده کند."
    )

async def admin_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update.effective_user.id):
        return
    await update.message.reply_text(
        "🛠 <b>پنل مدیریت</b>\n\n"
        "افزودن تسک:\n<code>/addtask @channel https://t.me/channel 10</code>\n\n"
        "حذف تسک:\n<code>/deltask 12</code>\n\n"
        "ارسال همگانی:\n<code>/broadcast متن پیام</code>\n\n"
        "برای آمار و درخواست‌ها از دکمه‌ها استفاده کن.",
        reply_markup=admin_menu(),
        parse_mode="HTML",
    )

async def addtask_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update.effective_user.id):
        return
    if len(context.args) != 3:
        await update.message.reply_text("فرمت: /addtask @channel https://t.me/channel 10")
        return
    channel, link, reward_text = context.args
    if not channel.startswith("@") and not channel.startswith("-100"):
        await update.message.reply_text("شناسه کانال باید مثل @channel یا -100... باشد.")
        return
    if not (link.startswith("https://t.me/") or link.startswith("https://telegram.me/")):
        await update.message.reply_text("لینک باید لینک معتبر تلگرام با https باشد.")
        return
    try:
        reward = int(reward_text)
        if not 1 <= reward <= 100000:
            raise ValueError
    except ValueError:
        await update.message.reply_text("پاداش باید عددی بین ۱ تا ۱۰۰۰۰۰ باشد.")
        return
    with db() as con:
        cur = con.execute(
            "INSERT INTO tasks(channel, link, reward) VALUES(?, ?, ?)",
            (channel, link, reward),
        )
        task_id = cur.lastrowid
    await update.message.reply_text(f"✅ تسک شماره {task_id} با پاداش {reward} سکه ثبت شد.")

async def deltask_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update.effective_user.id):
        return
    if len(context.args) != 1 or not context.args[0].isdigit():
        await update.message.reply_text("فرمت: /deltask 12")
        return
    task_id = int(context.args[0])
    with db() as con:
        con.execute("UPDATE tasks SET active=0 WHERE id=?", (task_id,))
        changed = con.execute("SELECT changes()").fetchone()[0]
    await update.message.reply_text("✅ تسک غیرفعال شد." if changed else "تسکی با این شناسه پیدا نشد.")

async def broadcast_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update.effective_user.id):
        return
    message = update.message.text.partition(" ")[2].strip()
    if not message:
        await update.message.reply_text("فرمت: /broadcast متن پیام")
        return
    with db() as con:
        ids = [r["id"] for r in con.execute("SELECT id FROM users").fetchall()]
    sent, failed = 0, 0
    status = await update.message.reply_text(f"⏳ ارسال برای {len(ids)} کاربر شروع شد...")
    for uid in ids:
        try:
            await context.bot.send_message(uid, message)
            sent += 1
        except RetryAfter as exc:
            await asyncio.sleep(float(exc.retry_after) + 1)
            try:
                await context.bot.send_message(uid, message)
                sent += 1
            except TelegramError:
                failed += 1
        except (Forbidden, BadRequest, TelegramError):
            failed += 1
        await asyncio.sleep(0.05)
    await status.edit_text(f"✅ پایان ارسال همگانی\nموفق: {sent}\nناموفق: {failed}")

# ---------------- Campaign input ----------------

async def begin_campaign(update: Update, context: ContextTypes.DEFAULT_TYPE, campaign_type: str):
    context.user_data["waiting_campaign"] = campaign_type
    await update.callback_query.edit_message_text(
        "📣 <b>ثبت درخواست تبلیغ</b>\n\n"
        "اطلاعات رو در یک پیام با این قالب بفرست:\n\n"
        "<code>عنوان: نام تبلیغ\n"
        "لینک: https://example.com\n"
        "توضیح: توضیحات تبلیغ</code>\n\n"
        "درخواست پس از بررسی مدیر ثبت نهایی می‌شه.",
        parse_mode="HTML",
        reply_markup=back_menu(),
    )

async def campaign_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    campaign_type = context.user_data.get("waiting_campaign")
    if not campaign_type:
        return
    raw = update.message.text or ""
    fields = {}
    for line in raw.splitlines():
        if ":" in line:
            key, value = line.split(":", 1)
            fields[key.strip()] = value.strip()
    title = fields.get("عنوان")
    link = fields.get("لینک")
    description = fields.get("توضیح")
    if not title or not link or not description:
        await update.message.reply_text("❌ قالب ناقصه. عنوان، لینک و توضیح رو هر سه بفرست.")
        return
    parsed = urlparse(link)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        await update.message.reply_text("❌ لینک معتبر نیست؛ باید با https:// یا http:// شروع بشه.")
        return
    if len(title) > 100 or len(description) > 1000 or len(link) > 500:
        await update.message.reply_text("❌ یکی از بخش‌ها بیش از حد طولانیه. کوتاه‌تر بفرست.")
        return

    with db() as con:
        cur = con.execute(
            """INSERT INTO campaigns(user_id, campaign_type, title, link, description)
               VALUES(?, ?, ?, ?, ?)""",
            (update.effective_user.id, campaign_type, title, link, description),
        )
        campaign_id = cur.lastrowid

    context.user_data.pop("waiting_campaign", None)
    await update.message.reply_text("✅ درخواستت ثبت شد و برای بررسی مدیر فرستاده شد.")

    keyboard = InlineKeyboardMarkup([[
        InlineKeyboardButton("✅ تأیید", callback_data=f"approve_{campaign_id}"),
        InlineKeyboardButton("❌ رد", callback_data=f"reject_{campaign_id}"),
    ]])
    try:
        await context.bot.send_message(
            ADMIN_ID,
            f"📣 <b>درخواست تبلیغ جدید</b>\n\n"
            f"شناسه: <code>{campaign_id}</code>\n"
            f"کاربر: <code>{update.effective_user.id}</code>\n"
            f"نوع: {campaign_type}\nعنوان: {title}\nلینک: {link}\nتوضیح: {description}",
            reply_markup=keyboard,
            parse_mode="HTML",
        )
    except TelegramError:
        logger.exception("Could not notify admin about campaign %s", campaign_id)

# ---------------- Callback handling ----------------

async def callback_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    user_id = query.from_user.id
    data = query.data or ""

    if data.startswith(("approve_", "reject_")):
        await review_campaign(update, context)
        return

    if data == "home":
        context.user_data.pop("waiting_campaign", None)
        await query.edit_message_text(WELCOME, reply_markup=main_menu(), parse_mode="HTML")
        return

    if data == "wallet":
        with db() as con:
            row = con.execute("SELECT coins FROM users WHERE id=?", (user_id,)).fetchone()
            hist = con.execute(
                "SELECT amount, reason, created_at FROM coin_history WHERE user_id=? ORDER BY id DESC LIMIT 5",
                (user_id,),
            ).fetchall()
        coins = int(row["coins"]) if row else 0
        lines = [f"• {r['amount']:+} سکه — {r['reason']}" for r in hist]
        history_text = "\n".join(lines) if lines else "هنوز تراکنشی نداری."
        await query.edit_message_text(
            f"👛 <b>کیف پول</b>\n\n💰 موجودی: <b>{coins}</b> سکه\n\n"
            f"🧾 آخرین تراکنش‌ها:\n{history_text}",
            reply_markup=back_menu(),
            parse_mode="HTML",
        )
        return

    if data == "tasks":
        with db() as con:
            tasks = con.execute(
                "SELECT id, channel, link, reward FROM tasks WHERE active=1 ORDER BY id DESC"
            ).fetchall()
        if not tasks:
            await query.edit_message_text("🎯 فعلاً تسک فعالی ثبت نشده. بعداً دوباره سر بزن!", reply_markup=back_menu())
            return
        rows = []
        text = "🎯 <b>تسک‌های فعال</b>\n\n"
        for task in tasks:
            text += f"📢 {task['channel']}\n🎁 پاداش: {task['reward']} سکه\n\n"
            rows.append([
                InlineKeyboardButton("📢 ورود به کانال", url=task["link"]),
                InlineKeyboardButton("✅ بررسی عضویت", callback_data=f"check_{task['id']}"),
            ])
        rows.append([InlineKeyboardButton("🏠 منوی اصلی", callback_data="home")])
        await query.edit_message_text(text, reply_markup=InlineKeyboardMarkup(rows), parse_mode="HTML")
        return

    if data.startswith("check_"):
        try:
            task_id = int(data.split("_", 1)[1])
        except ValueError:
            await query.message.reply_text("شناسه تسک نامعتبره.")
            return
        with db() as con:
            task = con.execute(
                "SELECT channel, reward FROM tasks WHERE id=? AND active=1", (task_id,)
            ).fetchone()
            already = con.execute(
                "SELECT 1 FROM completed WHERE user_id=? AND task_id=?", (user_id, task_id)
            ).fetchone()
        if not task:
            await query.message.reply_text("این تسک فعال نیست یا وجود نداره.")
            return
        if already:
            await query.message.reply_text("✅ این تسک رو قبلاً انجام دادی.")
            return
        try:
            member = await context.bot.get_chat_member(chat_id=task["channel"], user_id=user_id)
            joined = member.status in (
                ChatMemberStatus.MEMBER,
                ChatMemberStatus.ADMINISTRATOR,
                ChatMemberStatus.OWNER,
            ) or (member.status == ChatMemberStatus.RESTRICTED and getattr(member, "is_member", False))
            if not joined:
                await query.message.reply_text("❌ هنوز عضو کانال نشدی. بعد از عضویت دوباره بررسی کن.")
                return
            with db() as con:
                # INSERT OR IGNORE prevents double credit from repeated taps.
                cur = con.execute(
                    "INSERT OR IGNORE INTO completed(user_id, task_id) VALUES(?, ?)",
                    (user_id, task_id),
                )
                if cur.rowcount == 1:
                    add_coins(con, user_id, int(task["reward"]), f"Task #{task_id}")
                    result = f"🎉 عضویت تأیید شد؛ {task['reward']} سکه گرفتی!"
                else:
                    result = "✅ این تسک قبلاً برایت ثبت شده."
            await query.message.reply_text(result)
        except TelegramError:
            logger.exception("Membership verification failed for task %s", task_id)
            await query.message.reply_text(
                "⚠️ نتونستم عضویت رو بررسی کنم. ربات باید در کانال مدیر باشه و شناسه کانال درست ثبت شده باشه."
            )
        return

    if data == "daily":
        today = date.today().isoformat()
        with db() as con:
            row = con.execute("SELECT last_daily_claim FROM users WHERE id=?", (user_id,)).fetchone()
            if not row:
                await query.message.reply_text("اول /start رو بزن.")
                return
            if row["last_daily_claim"] == today:
                await query.message.reply_text("⏳ پاداش امروزت رو قبلاً گرفتی. فردا برگرد!")
                return
            con.execute("UPDATE users SET last_daily_claim=? WHERE id=?", (today, user_id))
            add_coins(con, user_id, DAILY_REWARD, "Daily reward")
        await query.edit_message_text(
            f"🎁 پاداش روزانه دریافت شد!\n\n💰 {DAILY_REWARD} سکه به کیف پولت اضافه شد.",
            reply_markup=back_menu(),
        )
        return

    if data == "invite":
        me = await context.bot.get_me()
        link = f"https://t.me/{me.username}?start={user_id}"
        await query.edit_message_text(
            "👥 <b>دعوت دوستان</b>\n\n"
            f"🔗 لینک اختصاصی تو:\n{link}\n\n"
            f"🎁 با هر ثبت‌نام جدید از طریق لینک تو، {REFERRAL_REWARD} سکه می‌گیری.",
            reply_markup=back_menu(),
            parse_mode="HTML",
        )
        return

    if data == "stats":
        with db() as con:
            done = con.execute("SELECT COUNT(*) AS n FROM completed WHERE user_id=?", (user_id,)).fetchone()["n"]
            invited = con.execute("SELECT COUNT(*) AS n FROM users WHERE invited_by=?", (user_id,)).fetchone()["n"]
            joined = con.execute("SELECT created_at FROM users WHERE id=?", (user_id,)).fetchone()
        await query.edit_message_text(
            f"📊 <b>آمار تو</b>\n\n"
            f"💰 موجودی: {get_user_coins(user_id)} سکه\n"
            f"✅ تسک‌های انجام‌شده: {done}\n"
            f"👥 دعوت‌های موفق: {invited}\n"
            f"📅 عضویت از: {joined['created_at'] if joined else 'نامشخص'}",
            reply_markup=back_menu(),
            parse_mode="HTML",
        )
        return

    if data == "top":
        with db() as con:
            rows = con.execute(
                "SELECT username, first_name, coins FROM users ORDER BY coins DESC, id ASC LIMIT 10"
            ).fetchall()
        text = "🏆 <b>۱۰ کاربر برتر</b>\n\n"
        if not rows:
            text += "هنوز کاربری ثبت نشده."
        else:
            for i, row in enumerate(rows, 1):
                name = ("@" + row["username"]) if row["username"] else (row["first_name"] or "کاربر")
                text += f"{i}. {name} — {row['coins']} سکه\n"
        await query.edit_message_text(text, reply_markup=back_menu(), parse_mode="HTML")
        return

    if data in ("advertise", "product"):
        await begin_campaign(update, context, data)
        return

    if data == "rules":
        await query.edit_message_text(
            "📜 <b>قوانین Member Get Pro</b>\n\n"
            "۱. عضویت و دعوت باید واقعی و داوطلبانه باشد.\n"
            "۲. ساخت حساب جعلی یا تقلب برای دریافت سکه ممنوع است.\n"
            "۳. تبلیغات غیرقانونی، فریبنده یا ناقض حقوق دیگران پذیرفته نمی‌شود.\n"
            "۴. سکه‌ها امتیاز داخلی هستند و تا زمان اعلام رسمی، معادل پول نقد نیستند.\n"
            "۵. درخواست تبلیغ فقط پس از بررسی مدیر پذیرفته می‌شود.",
            reply_markup=back_menu(),
            parse_mode="HTML",
        )
        return

    if data == "support":
        await query.edit_message_text(
            f"☎️ پشتیبانی:\n{SUPPORT_USERNAME}\n\nبرای بازگشت از دکمه زیر استفاده کن.",
            reply_markup=back_menu(),
        )
        return

    if data == "admin_stats" and is_admin(user_id):
        with db() as con:
            users = con.execute("SELECT COUNT(*) AS n FROM users").fetchone()["n"]
            tasks = con.execute("SELECT COUNT(*) AS n FROM tasks WHERE active=1").fetchone()["n"]
            pending = con.execute("SELECT COUNT(*) AS n FROM campaigns WHERE status='pending'").fetchone()["n"]
            coins = con.execute("SELECT COALESCE(SUM(coins),0) AS n FROM users").fetchone()["n"]
        await query.edit_message_text(
            f"📈 <b>آمار سامانه</b>\n\n👥 کاربران: {users}\n🎯 تسک فعال: {tasks}\n"
            f"📣 تبلیغ در انتظار: {pending}\n🪙 مجموع سکه‌ها: {coins}",
            reply_markup=admin_menu(),
            parse_mode="HTML",
        )
        return

    if data == "admin_campaigns" and is_admin(user_id):
        with db() as con:
            rows = con.execute(
                "SELECT id, user_id, title, link FROM campaigns WHERE status='pending' ORDER BY id ASC LIMIT 10"
            ).fetchall()
        if not rows:
            await query.edit_message_text("درخواست تبلیغ در انتظار وجود نداره.", reply_markup=admin_menu())
            return
        for row in rows:
            keyboard = InlineKeyboardMarkup([[
                InlineKeyboardButton("✅ تأیید", callback_data=f"approve_{row['id']}"),
                InlineKeyboardButton("❌ رد", callback_data=f"reject_{row['id']}"),
            ]])
            await context.bot.send_message(
                ADMIN_ID,
                f"درخواست #{row['id']}\nکاربر: {row['user_id']}\nعنوان: {row['title']}\nلینک: {row['link']}",
                reply_markup=keyboard,
            )
        await query.edit_message_text("درخواست‌های در انتظار برایت ارسال شد.", reply_markup=admin_menu())
        return

    await query.message.reply_text("این گزینه شناخته نشد. /start رو بزن.")

async def review_campaign(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not is_admin(query.from_user.id):
        await query.answer("اجازه دسترسی نداری.", show_alert=True)
        return
    action, campaign_id_text = query.data.split("_", 1)
    if not campaign_id_text.isdigit():
        await query.answer("شناسه نامعتبره.", show_alert=True)
        return
    campaign_id = int(campaign_id_text)
    status = "approved" if action == "approve" else "rejected"
    with db() as con:
        row = con.execute(
            "SELECT user_id, status FROM campaigns WHERE id=?", (campaign_id,)
        ).fetchone()
        if not row or row["status"] != "pending":
            await query.answer("این درخواست پیدا نشد یا قبلاً بررسی شده.", show_alert=True)
            return
        con.execute(
            "UPDATE campaigns SET status=?, reviewed_at=CURRENT_TIMESTAMP WHERE id=? AND status='pending'",
            (status, campaign_id),
        )
    try:
        await context.bot.send_message(
            row["user_id"],
            "✅ درخواست تبلیغت تأیید شد." if status == "approved" else "❌ درخواست تبلیغت رد شد."
        )
    except TelegramError:
        logger.exception("Could not notify campaign owner %s", row["user_id"])
    await query.edit_message_reply_markup(reply_markup=None)
    await query.answer("ثبت شد.")

# ---------------- Error handling ----------------

async def error_handler(update: object, context: ContextTypes.DEFAULT_TYPE):
    logger.exception("Unhandled bot error", exc_info=context.error)

# ---------------- Entrypoint ----------------

def main():
    init_db()
    application = Application.builder().token(BOT_TOKEN).build()

    application.add_handler(CommandHandler("start", start))
    application.add_handler(CommandHandler("help", help_command))
    application.add_handler(CommandHandler("admin", admin_command))
    application.add_handler(CommandHandler("addtask", addtask_command))
    application.add_handler(CommandHandler("deltask", deltask_command))
    application.add_handler(CommandHandler("broadcast", broadcast_command))
    application.add_handler(CallbackQueryHandler(callback_handler))
    application.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, campaign_message))
    application.add_error_handler(error_handler)

    logger.info("Starting Member Get Pro webhook on port %s", PORT)
    application.run_webhook(
        listen="0.0.0.0",
        port=PORT,
        url_path=WEBHOOK_PATH,
        webhook_url=WEBHOOK_URL,
        secret_token=WEBHOOK_SECRET,
        allowed_updates=Update.ALL_TYPES,
        drop_pending_updates=False,
    )

if __name__ == "__main__":
    main()
