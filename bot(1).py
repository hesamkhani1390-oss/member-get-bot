import os
import re
import html
import sqlite3
import logging
from datetime import date, datetime, timedelta, timezone
from urllib.parse import urlparse

from telegram import (
    Update, ReplyKeyboardMarkup, KeyboardButton, InlineKeyboardMarkup,
    InlineKeyboardButton
)
from telegram.constants import ParseMode
from telegram.ext import (
    Application, CommandHandler, MessageHandler, CallbackQueryHandler,
    ContextTypes, filters
)

# -------------------- CONFIG --------------------
BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
ADMIN_ID = int(os.getenv("ADMIN_ID", "0") or 0)
WEBHOOK_BASE_URL = os.getenv("WEBHOOK_BASE_URL", "").strip().rstrip("/")
WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET", "").strip()
PORT = int(os.getenv("PORT", "3000"))
DB_PATH = os.getenv("DB_PATH", "member_get.db")

if not BOT_TOKEN or not WEBHOOK_BASE_URL or not WEBHOOK_SECRET:
    raise RuntimeError("BOT_TOKEN, WEBHOOK_BASE_URL and WEBHOOK_SECRET must be set.")

logging.basicConfig(
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    level=logging.INFO
)
log = logging.getLogger("member-get-pro")

# -------------------- DATABASE --------------------
def db():
    conn = sqlite3.connect(DB_PATH, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn

def init_db():
    with db() as c:
        c.executescript("""
        CREATE TABLE IF NOT EXISTS users(
            user_id INTEGER PRIMARY KEY,
            username TEXT,
            display_name TEXT,
            coins INTEGER NOT NULL DEFAULT 0,
            joined_at TEXT NOT NULL,
            last_daily TEXT,
            referred_by INTEGER,
            is_banned INTEGER NOT NULL DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS coin_history(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER NOT NULL,
            amount INTEGER NOT NULL,
            reason TEXT NOT NULL,
            created_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS tasks(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            title TEXT NOT NULL,
            url TEXT NOT NULL,
            reward INTEGER NOT NULL,
            active INTEGER NOT NULL DEFAULT 1
        );
        CREATE TABLE IF NOT EXISTS completed_tasks(
            user_id INTEGER NOT NULL,
            task_id INTEGER NOT NULL,
            completed_at TEXT NOT NULL,
            PRIMARY KEY(user_id, task_id)
        );
        CREATE TABLE IF NOT EXISTS campaigns(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER NOT NULL,
            title TEXT NOT NULL,
            target TEXT NOT NULL,
            description TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending',
            created_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS purchase_requests(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER NOT NULL,
            package TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending',
            created_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS settings(
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        );
        """)
        cols = {r["name"] for r in c.execute("PRAGMA table_info(users)")}
        if "display_name" not in cols:
            c.execute("ALTER TABLE users ADD COLUMN display_name TEXT")
        if "referred_by" not in cols:
            c.execute("ALTER TABLE users ADD COLUMN referred_by INTEGER")
        if "is_banned" not in cols:
            c.execute("ALTER TABLE users ADD COLUMN is_banned INTEGER NOT NULL DEFAULT 0")

def now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")

def get_user(uid):
    with db() as c:
        return c.execute("SELECT * FROM users WHERE user_id=?", (uid,)).fetchone()

def ensure_user(tg_user, referrer=None):
    uid = tg_user.id
    with db() as c:
        row = c.execute("SELECT user_id FROM users WHERE user_id=?", (uid,)).fetchone()
        if row:
            c.execute("UPDATE users SET username=? WHERE user_id=?",
                      (tg_user.username or "", uid))
            return False
        valid_ref = None
        if referrer and referrer != uid:
            exists = c.execute("SELECT 1 FROM users WHERE user_id=?", (referrer,)).fetchone()
            if exists:
                valid_ref = referrer
        c.execute("""INSERT INTO users(user_id,username,display_name,joined_at,referred_by)
                     VALUES(?,?,?,?,?)""",
                  (uid, tg_user.username or "", tg_user.full_name or "", now(), valid_ref))
        if valid_ref:
            add_coins(c, valid_ref, 10, "دعوت کاربر جدید")
        return True

def add_coins(c, uid, amount, reason):
    c.execute("UPDATE users SET coins=MAX(0,coins+?) WHERE user_id=?", (amount, uid))
    c.execute("INSERT INTO coin_history(user_id,amount,reason,created_at) VALUES(?,?,?,?)",
              (uid, amount, reason, now()))

def main_keyboard():
    return ReplyKeyboardMarkup(
        [
            [KeyboardButton("☎️ پشتیبانی"), KeyboardButton("📦 سفارشات")],
            [KeyboardButton("🪙 دریافت سکه"), KeyboardButton("👤 نام کاربری")],
            [KeyboardButton("ℹ️ درباره ربات")]
        ],
        resize_keyboard=True, is_persistent=True, input_field_placeholder="یک بخش را انتخاب کنید..."
    )

def coin_keyboard():
    return ReplyKeyboardMarkup(
        [
            [KeyboardButton("🎁 پاداش روزانه"), KeyboardButton("🎯 کسب سکه")],
            [KeyboardButton("🛒 خرید سکه"), KeyboardButton("👥 دعوت دوستان")],
            [KeyboardButton("🔙 منوی اصلی")]
        ],
        resize_keyboard=True, is_persistent=True
    )

def admin(uid):
    return ADMIN_ID and uid == ADMIN_ID

async def safe_send(context, uid, text, **kwargs):
    try:
        await context.bot.send_message(chat_id=uid, text=text, **kwargs)
    except Exception:
        log.exception("Could not send message to %s", uid)

# -------------------- COMMANDS --------------------
async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    ref = None
    if context.args:
        m = re.fullmatch(r"ref_(\d+)", context.args[0])
        if m:
            ref = int(m.group(1))
    is_new = ensure_user(user, ref)
    row = get_user(user.id)
    if row and row["is_banned"]:
        await update.message.reply_text("⛔ دسترسی حساب شما محدود شده است.")
        return
    if is_new and row and row["referred_by"]:
        await safe_send(context, row["referred_by"], "🎉 یک نفر با لینک دعوت شما عضو شد؛ ۱۰ سکه به حسابت اضافه شد.")
    await update.message.reply_text(
        f"✨ <b>به Member Get Pro خوش اومدی!</b>\n\n"
        f"سلام {html.escape(user.first_name)} 👋\n"
        "از منوی ثابت پایین صفحه، بخش موردنظرت رو انتخاب کن.\n\n"
        f"🪙 موجودی فعلی: <b>{row['coins'] if row else 0}</b> سکه",
        parse_mode=ParseMode.HTML, reply_markup=main_keyboard()
    )

async def help_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "دستورات:\n/start شروع\n/profile پروفایل\n"
        "/setname نام تغییر نام نمایشی\n/admin پنل مدیریت (مدیر)\n"
        "/addtask عنوان | لینک | پاداش (مدیر)\n"
        "/broadcast متن (مدیر)\n/stats آمار (مدیر)",
        reply_markup=main_keyboard()
    )

async def profile_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await show_profile(update, context)

async def setname(update: Update, context: ContextTypes.DEFAULT_TYPE):
    name = " ".join(context.args).strip()
    if not name or len(name) > 40:
        await update.message.reply_text("فرمت: /setname نام (حداکثر ۴۰ نویسه)")
        return
    with db() as c:
        c.execute("UPDATE users SET display_name=? WHERE user_id=?", (name, update.effective_user.id))
    await update.message.reply_text(f"✅ نام نمایشی شما به «{html.escape(name)}» تغییر کرد.", parse_mode=ParseMode.HTML)

async def show_profile(update, context):
    u = update.effective_user
    row = get_user(u.id)
    if not row:
        ensure_user(u)
        row = get_user(u.id)
    with db() as c:
        referrals = c.execute("SELECT COUNT(*) n FROM users WHERE referred_by=?", (u.id,)).fetchone()["n"]
        tasks = c.execute("SELECT COUNT(*) n FROM completed_tasks WHERE user_id=?", (u.id,)).fetchone()["n"]
    uname = ("@" + row["username"]) if row["username"] else "تنظیم نشده"
    name = row["display_name"] or u.full_name
    await update.message.reply_text(
        f"👤 <b>پروفایل شما</b>\n\nنام: {html.escape(name)}\n"
        f"نام کاربری تلگرام: {html.escape(uname)}\nشناسه: <code>{u.id}</code>\n"
        f"🪙 موجودی: <b>{row['coins']}</b>\n👥 دعوت موفق: {referrals}\n"
        f"🎯 تسک تکمیل‌شده: {tasks}\n📅 عضویت: {row['joined_at'][:10]}",
        parse_mode=ParseMode.HTML, reply_markup=main_keyboard()
    )

async def admin_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not admin(update.effective_user.id):
        return await update.message.reply_text("⛔ دسترسی ندارید.")
    with db() as c:
        pending = c.execute("SELECT COUNT(*) n FROM campaigns WHERE status='pending'").fetchone()["n"]
        users = c.execute("SELECT COUNT(*) n FROM users").fetchone()["n"]
        coins = c.execute("SELECT COALESCE(SUM(coins),0) n FROM users").fetchone()["n"]
    await update.message.reply_text(
        f"🛠 پنل مدیریت\nکاربران: {users}\nسکه‌های در گردش: {coins}\nتبلیغات در انتظار: {pending}\n\n"
        "برای بررسی تبلیغات: /pending\nافزودن تسک: /addtask عنوان | لینک | پاداش\n"
        "حذف تسک: /deltask شناسه\nارسال همگانی: /broadcast متن"
    )

async def stats_cmd(update, context):
    if not admin(update.effective_user.id):
        return
    with db() as c:
        users = c.execute("SELECT COUNT(*) n FROM users").fetchone()["n"]
        today = c.execute("SELECT COUNT(*) n FROM users WHERE joined_at LIKE ?", (date.today().isoformat()+"%",)).fetchone()["n"]
        campaigns = c.execute("SELECT COUNT(*) n FROM campaigns").fetchone()["n"]
        pending = c.execute("SELECT COUNT(*) n FROM campaigns WHERE status='pending'").fetchone()["n"]
    await update.message.reply_text(f"📊 آمار\nکل کاربران: {users}\nعضو امروز: {today}\nکل تبلیغات: {campaigns}\nدر انتظار: {pending}")

async def addtask_cmd(update, context):
    if not admin(update.effective_user.id):
        return
    raw = " ".join(context.args)
    parts = [x.strip() for x in raw.split("|")]
    if len(parts) != 3 or not parts[2].isdigit() or not re.match(r"^https?://", parts[1]):
        return await update.message.reply_text("فرمت: /addtask عنوان | https://t.me/channel | پاداش")
    with db() as c:
        cur = c.execute("INSERT INTO tasks(title,url,reward) VALUES(?,?,?)", (parts[0],parts[1],int(parts[2])))
        tid = cur.lastrowid
    await update.message.reply_text(f"✅ تسک شماره {tid} اضافه شد.")

async def deltask_cmd(update, context):
    if not admin(update.effective_user.id):
        return
    if not context.args or not context.args[0].isdigit():
        return await update.message.reply_text("فرمت: /deltask شناسه")
    with db() as c:
        c.execute("UPDATE tasks SET active=0 WHERE id=?", (int(context.args[0]),))
    await update.message.reply_text("✅ تسک غیرفعال شد.")

async def broadcast_cmd(update, context):
    if not admin(update.effective_user.id):
        return
    msg = " ".join(context.args).strip()
    if not msg:
        return await update.message.reply_text("فرمت: /broadcast متن")
    with db() as c:
        ids = [r["user_id"] for r in c.execute("SELECT user_id FROM users WHERE is_banned=0")]
    ok = 0
    for uid in ids:
        try:
            await context.bot.send_message(uid, msg)
            ok += 1
        except Exception:
            pass
    await update.message.reply_text(f"ارسال انجام شد: {ok} از {len(ids)}")

async def pending_cmd(update, context):
    if not admin(update.effective_user.id):
        return
    with db() as c:
        rows = c.execute("SELECT * FROM campaigns WHERE status='pending' ORDER BY id DESC LIMIT 10").fetchall()
    if not rows:
        return await update.message.reply_text("تبلیغ در انتظار بررسی وجود ندارد.")
    for r in rows:
        kb = InlineKeyboardMarkup([[
            InlineKeyboardButton("✅ تأیید", callback_data=f"camp:approve:{r['id']}"),
            InlineKeyboardButton("❌ رد", callback_data=f"camp:reject:{r['id']}")
        ]])
        await update.message.reply_text(
            f"📣 تبلیغ #{r['id']}\nکاربر: {r['user_id']}\nعنوان: {r['title']}\n"
            f"مخاطب: {r['target']}\nتوضیحات: {r['description']}", reply_markup=kb
        )

# -------------------- MENUS --------------------
async def show_orders(update, context):
    with db() as c:
        total = c.execute("SELECT COUNT(*) n FROM campaigns WHERE user_id=?", (update.effective_user.id,)).fetchone()["n"]
        pending = c.execute("SELECT COUNT(*) n FROM campaigns WHERE user_id=? AND status='pending'", (update.effective_user.id,)).fetchone()["n"]
        approved = c.execute("SELECT COUNT(*) n FROM campaigns WHERE user_id=? AND status='approved'", (update.effective_user.id,)).fetchone()["n"]
        recent = c.execute("SELECT id,title,status,created_at FROM campaigns WHERE user_id=? ORDER BY id DESC LIMIT 5", (update.effective_user.id,)).fetchall()
    status_names = {"pending":"در انتظار بررسی", "approved":"تأیید شده", "rejected":"رد شده"}
    lines = [f"#{r['id']} — {html.escape(r['title'])} | {status_names.get(r['status'],r['status'])}" for r in recent]
    body = "\n".join(lines) if lines else "هنوز سفارشی ثبت نکردی."
    kb = InlineKeyboardMarkup([[InlineKeyboardButton("📢 ثبت تبلیغ", callback_data="campaign:new")]])
    await update.message.reply_text(
        f"📦 <b>سفارشات شما</b>\n\nکل سفارش‌ها: {total}\n⏳ در انتظار: {pending}\n✅ تأییدشده: {approved}\n\n"
        f"<b>آخرین سفارش‌ها:</b>\n{body}",
        parse_mode=ParseMode.HTML, reply_markup=kb
    )

async def show_coin_menu(update, context):
    await update.message.reply_text(
        "🪙 <b>مرکز دریافت سکه</b>\n\nاز چهار روش زیر سکه جمع کن:",
        parse_mode=ParseMode.HTML, reply_markup=coin_keyboard()
    )

async def daily_reward(update, context):
    uid = update.effective_user.id
    today = date.today().isoformat()
    with db() as c:
        row = c.execute("SELECT last_daily FROM users WHERE user_id=?", (uid,)).fetchone()
        if row and row["last_daily"] == today:
            return await update.message.reply_text("⏳ پاداش امروزت رو قبلاً دریافت کردی. فردا دوباره سر بزن!")
        c.execute("UPDATE users SET last_daily=? WHERE user_id=?", (today, uid))
        add_coins(c, uid, 5, "پاداش روزانه")
        balance = c.execute("SELECT coins FROM users WHERE user_id=?", (uid,)).fetchone()["coins"]
    await update.message.reply_text(f"🎁 ۵ سکه بهت اضافه شد!\nموجودی: {balance} 🪙", reply_markup=coin_keyboard())

async def earn_menu(update, context):
    with db() as c:
        tasks = c.execute("SELECT * FROM tasks WHERE active=1 ORDER BY id DESC").fetchall()
    if not tasks:
        return await update.message.reply_text("فعلاً تسک فعالی وجود نداره. بعداً دوباره بررسی کن.", reply_markup=coin_keyboard())
    for t in tasks:
        kb = InlineKeyboardMarkup([[
            InlineKeyboardButton("🔗 مشاهده تسک", url=t["url"]),
            InlineKeyboardButton("✅ انجام دادم", callback_data=f"task:claim:{t['id']}")
        ]])
        await update.message.reply_text(f"🎯 <b>{html.escape(t['title'])}</b>\nپاداش: {t['reward']} سکه", parse_mode=ParseMode.HTML, reply_markup=kb)

async def invite_menu(update, context):
    me = await context.bot.get_me()
    link = f"https://t.me/{me.username}?start=ref_{update.effective_user.id}"
    with db() as c:
        n = c.execute("SELECT COUNT(*) n FROM users WHERE referred_by=?", (update.effective_user.id,)).fetchone()["n"]
    await update.message.reply_text(
        f"👥 <b>دعوت دوستان</b>\n\nبا لینک اختصاصی زیر دوستات رو دعوت کن.\n"
        f"به‌ازای هر عضو جدید و معتبر، ۱۰ سکه می‌گیری.\n\n<code>{link}</code>\n\nدعوت‌های موفق: {n}",
        parse_mode=ParseMode.HTML, reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("📤 اشتراک‌گذاری لینک", url=f"https://t.me/share/url?url={link}")]])
    )

async def buy_menu(update, context):
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("۱۰۰ سکه", callback_data="buy:100"), InlineKeyboardButton("۵۰۰ سکه", callback_data="buy:500")],
        [InlineKeyboardButton("۱۰۰۰ سکه", callback_data="buy:1000")]
    ])
    await update.message.reply_text(
        "🛒 <b>خرید سکه</b>\n\nیک بسته را انتخاب کن تا درخواستت برای مدیر ارسال شود.\n"
        "⚠️ در حال حاضر درگاه پرداخت آنلاین متصل نیست؛ این گزینه فقط درخواست خرید ثبت می‌کند و پرداخت یا شارژ خودکار انجام نمی‌شود.",
        parse_mode=ParseMode.HTML, reply_markup=kb
    )

async def support(update, context):
    await update.message.reply_text(
        "☎️ <b>پشتیبانی</b>\n\nپیامت رو با دستور زیر ارسال کن:\n"
        "<code>/support متن پیام</code>\nپیام شما برای مدیر ارسال می‌شه.",
        parse_mode=ParseMode.HTML, reply_markup=main_keyboard()
    )

async def support_cmd(update, context):
    msg = " ".join(context.args).strip()
    if not msg:
        return await update.message.reply_text("فرمت: /support متن پیام")
    if ADMIN_ID:
        await safe_send(context, ADMIN_ID, f"📩 پیام پشتیبانی از {update.effective_user.id} (@{update.effective_user.username or 'ندارد'}):\n{msg}")
    await update.message.reply_text("✅ پیام شما برای پشتیبانی ارسال شد.")

async def about(update, context):
    await update.message.reply_text(
        "ℹ️ <b>درباره Member Get Pro</b>\n\n"
        "یک سامانه امتیازدهی و تبلیغات است.\n"
        "🪙 دریافت سکه از پاداش روزانه، تسک‌ها و دعوت دوستان\n"
        "📢 ثبت و پیگیری سفارش تبلیغ\n"
        "👤 پروفایل و تاریخچه فعالیت\n\n"
        "برای امنیت، رمز عبور یا کد ورود تلگرام خود را برای هیچ‌کس ارسال نکن.",
        parse_mode=ParseMode.HTML, reply_markup=main_keyboard()
    )

# -------------------- CALLBACKS & CONVERSATIONS --------------------
async def callback_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    data = q.data or ""
    uid = q.from_user.id

    if data.startswith("task:claim:"):
        tid = int(data.rsplit(":",1)[1])
        with db() as c:
            task = c.execute("SELECT * FROM tasks WHERE id=? AND active=1", (tid,)).fetchone()
            done = c.execute("SELECT 1 FROM completed_tasks WHERE user_id=? AND task_id=?", (uid,tid)).fetchone()
            if not task:
                return await q.message.reply_text("این تسک دیگر فعال نیست.")
            if done:
                return await q.message.reply_text("این تسک قبلاً برای شما ثبت شده.")
            # Completion is user-confirmed; channel membership is not independently verified.
            c.execute("INSERT INTO completed_tasks(user_id,task_id,completed_at) VALUES(?,?,?)", (uid,tid,now()))
            add_coins(c, uid, task["reward"], f"تکمیل تسک #{tid}")
            balance = c.execute("SELECT coins FROM users WHERE user_id=?", (uid,)).fetchone()["coins"]
        await q.message.reply_text(f"✅ {task['reward']} سکه ثبت شد. موجودی: {balance}")
        return

    if data.startswith("buy:"):
        package = data.split(":",1)[1]
        with db() as c:
            cur = c.execute("INSERT INTO purchase_requests(user_id,package,created_at) VALUES(?,?,?)", (uid,package,now()))
            rid = cur.lastrowid
        if ADMIN_ID:
            await safe_send(context, ADMIN_ID, f"🛒 درخواست خرید #{rid}\nکاربر: {uid}\nبسته: {package} سکه")
        return await q.message.reply_text(f"✅ درخواست #{rid} ثبت شد؛ هنوز پرداخت یا شارژ انجام نشده است.")

    if data == "campaign:new":
        context.user_data["flow"] = "campaign_title"
        return await q.message.reply_text("📢 عنوان تبلیغت رو بفرست:")
    if data.startswith("camp:"):
        if not admin(uid):
            return
        _, action, cid = data.split(":")
        status = "approved" if action == "approve" else "rejected"
        with db() as c:
            row = c.execute("SELECT user_id,title FROM campaigns WHERE id=? AND status='pending'", (int(cid),)).fetchone()
            if not row:
                return await q.message.reply_text("این درخواست قبلاً بررسی شده.")
            c.execute("UPDATE campaigns SET status=? WHERE id=?", (status,int(cid)))
        await safe_send(context, row["user_id"], f"📣 وضعیت تبلیغ «{row['title']}»: {'تأیید شد' if status=='approved' else 'رد شد'}.")
        return await q.message.reply_text(f"✅ سفارش #{cid} به‌روزرسانی شد.")

async def text_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = (update.message.text or "").strip()
    uid = update.effective_user.id
    flow = context.user_data.get("flow")

    if flow:
        if flow == "campaign_title":
            if len(msg) > 80:
                return await update.message.reply_text("عنوان حداکثر ۸۰ نویسه باشد.")
            context.user_data["campaign_title"] = msg
            context.user_data["flow"] = "campaign_target"
            return await update.message.reply_text("لینک یا جامعه هدف تبلیغ رو بفرست:")
        if flow == "campaign_target":
            if len(msg) > 200 or not re.match(r"^(https?://|@)[\w./?=&%-]+$", msg):
                return await update.message.reply_text("یک لینک معتبر با https:// یا آیدی مثل @channel بفرست.")
            context.user_data["campaign_target"] = msg
            context.user_data["flow"] = "campaign_description"
            return await update.message.reply_text("توضیحات تبلیغ و جزئیات موردنظرت رو بنویس:")
        if flow == "campaign_description":
            if len(msg) < 5 or len(msg) > 1000:
                return await update.message.reply_text("توضیحات باید بین ۵ تا ۱۰۰۰ نویسه باشد.")
            title = context.user_data.pop("campaign_title")
            target = context.user_data.pop("campaign_target")
            context.user_data.pop("flow", None)
            with db() as c:
                cur = c.execute("INSERT INTO campaigns(user_id,title,target,description,created_at) VALUES(?,?,?,?,?)",
                                (uid,title,target,msg,now()))
                cid = cur.lastrowid
            if ADMIN_ID:
                await safe_send(context, ADMIN_ID, f"📣 تبلیغ جدید #{cid}\nکاربر: {uid}\nعنوان: {title}\nهدف: {target}\nتوضیحات: {msg}\nبرای بررسی /pending")
            return await update.message.reply_text(f"✅ درخواست تبلیغ #{cid} ثبت شد و پس از بررسی مدیر اعلام نتیجه می‌شود.", reply_markup=main_keyboard())

    if msg == "☎️ پشتیبانی":
        return await support(update, context)
    if msg == "📦 سفارشات":
        return await show_orders(update, context)
    if msg == "🪙 دریافت سکه":
        return await show_coin_menu(update, context)
    if msg == "👤 نام کاربری":
        return await show_profile(update, context)
    if msg == "ℹ️ درباره ربات":
        return await about(update, context)
    if msg == "🎁 پاداش روزانه":
        return await daily_reward(update, context)
    if msg == "🎯 کسب سکه":
        return await earn_menu(update, context)
    if msg == "🛒 خرید سکه":
        return await buy_menu(update, context)
    if msg == "👥 دعوت دوستان":
        return await invite_menu(update, context)
    if msg == "🔙 منوی اصلی":
        return await update.message.reply_text("منوی اصلی:", reply_markup=main_keyboard())

    await update.message.reply_text("از دکمه‌های منوی پایین استفاده کن یا /help رو بزن.", reply_markup=main_keyboard())

async def error_handler(update, context):
    log.exception("Unhandled bot error", exc_info=context.error)

def main():
    init_db()
    app = Application.builder().token(BOT_TOKEN).build()
    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("help", help_cmd))
    app.add_handler(CommandHandler("profile", profile_cmd))
    app.add_handler(CommandHandler("setname", setname))
    app.add_handler(CommandHandler("admin", admin_cmd))
    app.add_handler(CommandHandler("stats", stats_cmd))
    app.add_handler(CommandHandler("addtask", addtask_cmd))
    app.add_handler(CommandHandler("deltask", deltask_cmd))
    app.add_handler(CommandHandler("broadcast", broadcast_cmd))
    app.add_handler(CommandHandler("pending", pending_cmd))
    app.add_handler(CommandHandler("support", support_cmd))
    app.add_handler(CallbackQueryHandler(callback_handler))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, text_handler))
    app.add_error_handler(error_handler)
    app.run_webhook(
        listen="0.0.0.0",
        port=PORT,
        url_path=WEBHOOK_SECRET,
        webhook_url=f"{WEBHOOK_BASE_URL}/{WEBHOOK_SECRET}",
        secret_token=WEBHOOK_SECRET,
        drop_pending_updates=True
    )

if __name__ == "__main__":
    main()
