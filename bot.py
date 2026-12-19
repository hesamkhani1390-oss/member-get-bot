import os
import re
import html
import sqlite3
import logging
import time
import hashlib
import hmac
import secrets
import json
import asyncio
from contextlib import contextmanager
from datetime import date, datetime, timezone
from urllib.parse import urlparse

from telegram import (
    Update, ReplyKeyboardMarkup, KeyboardButton,
    InlineKeyboardMarkup, InlineKeyboardButton,
)
from telegram.constants import ParseMode
from telegram.ext import (
    Application, CommandHandler, MessageHandler, CallbackQueryHandler,
    ContextTypes, ApplicationHandlerStop, TypeHandler, filters,
)

# -------------------- CONFIG --------------------
BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
ADMIN_ID = int(os.getenv("ADMIN_ID", "0") or 0)
WEBHOOK_BASE_URL = os.getenv("WEBHOOK_BASE_URL", "").strip().rstrip("/")
WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET", "").strip()
PORT = int(os.getenv("PORT", "3000"))
DB_PATH = os.getenv("DB_PATH", "member_get.db")
SUPPORT_USERNAME = "@HESAMd16k"
SUPPORT_URL = "https://t.me/HESAMd16k"
DAILY_REWARD = 5
REFERRAL_REWARD = 10

if not BOT_TOKEN or not WEBHOOK_BASE_URL or not WEBHOOK_SECRET:
    raise RuntimeError("BOT_TOKEN, WEBHOOK_BASE_URL and WEBHOOK_SECRET must be set.")
if not re.fullmatch(r"[A-Za-z0-9_-]{1,256}", WEBHOOK_SECRET):
    raise RuntimeError("WEBHOOK_SECRET must contain only letters, numbers, '_' or '-'.")

logging.basicConfig(
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    level=logging.INFO,
)
log = logging.getLogger("member-get-pro")

# -------------------- DATABASE: SUPABASE / POSTGRESQL --------------------
# Install dependency: psycopg2-binary==2.9.10
# Required Belmo environment variable: DATABASE_URL
# Use the Supabase Session Pooler URI (host aws-1-...pooler.supabase.com, port 5432).
# The original SQLite database is backed up and imported once; it is NEVER deleted.
import shutil
import psycopg2
from psycopg2.extras import DictCursor

DATABASE_URL = os.getenv("DATABASE_URL", "").strip()
if not DATABASE_URL:
    raise RuntimeError(
        "DATABASE_URL is missing. Add the Supabase Session Pooler connection string "
        "to Belmo environment variables. Do not remove the old SQLite database."
    )

_ID_TABLES = {
    "coin_history", "tasks", "campaigns", "purchase_requests",
    "support_tickets", "ticket_messages", "admin_logs",
    "channel_ads", "channel_ad_completions",
}

class PGCursor:
    """Small SQLite-style cursor adapter used by the existing bot code."""
    def __init__(self, connection, cursor):
        self._connection = connection
        self._cursor = cursor
        self._lastrowid = None

    @property
    def lastrowid(self):
        return self._lastrowid

    @property
    def rowcount(self):
        return self._cursor.rowcount

    def execute(self, query, params=None):
        original = query.strip()

        # Keep the existing daily-reward guard working with PostgreSQL.
        if original.upper() == "SELECT CHANGES()":
            previous_count = self._connection._last_rowcount
            self._cursor.execute("SELECT %s AS changes", (previous_count,))
            self._connection._last_rowcount = self._cursor.rowcount
            self._lastrowid = None
            return self

        # The old SQLite code uses BEGIN IMMEDIATE before sensitive balance,
        # purchase, and reward operations. A transaction-scoped advisory lock
        # gives those critical sections a single-writer guard in PostgreSQL.
        if original.upper() == "BEGIN IMMEDIATE":
            self._cursor.execute("SELECT pg_advisory_xact_lock(761234567)")
            self._cursor.fetchone()
            self._connection._last_rowcount = self._cursor.rowcount
            self._lastrowid = None
            return self

        # All existing application SQL uses SQLite qmark placeholders.
        sql = original.replace("?", "%s")

        # Reproduce sqlite3.Cursor.lastrowid for the existing insert call sites.
        match = re.match(r"(?is)^INSERT\s+INTO\s+([a-z_][a-z0-9_]*)", sql)
        if match and match.group(1).lower() in _ID_TABLES and " RETURNING " not in sql.upper():
            sql = sql.rstrip().rstrip(";") + " RETURNING id"
            self._cursor.execute(sql, params or ())
            inserted = self._cursor.fetchone()
            self._lastrowid = inserted[0] if inserted else None
        else:
            self._cursor.execute(sql, params or ())
            self._lastrowid = None

        self._connection._last_rowcount = self._cursor.rowcount
        return self

    def fetchone(self):
        return self._cursor.fetchone()

    def fetchall(self):
        return self._cursor.fetchall()

    def __iter__(self):
        return iter(self._cursor)


class PGConnection:
    def __init__(self):
        self.conn = psycopg2.connect(
            DATABASE_URL,
            connect_timeout=15,
            cursor_factory=DictCursor,
            sslmode="require",
            application_name="member-get-pro",
        )
        self.conn.autocommit = False
        self._last_rowcount = -1

    def execute(self, query, params=None):
        cursor = self.conn.cursor()
        return PGCursor(self, cursor).execute(query, params)

    def commit(self):
        self.conn.commit()

    def rollback(self):
        self.conn.rollback()

    def close(self):
        self.conn.close()


@contextmanager
def db():
    conn = PGConnection()
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


PG_SCHEMA = """
CREATE TABLE IF NOT EXISTS users(
    user_id BIGINT PRIMARY KEY,
    username TEXT,
    display_name TEXT,
    coins BIGINT NOT NULL DEFAULT 0,
    joined_at TEXT NOT NULL,
    last_daily TEXT,
    referred_by BIGINT,
    is_banned INTEGER NOT NULL DEFAULT 0,
    registration_complete INTEGER NOT NULL DEFAULT 1,
    account_username TEXT,
    password_hash TEXT,
    password_salt TEXT
);
CREATE TABLE IF NOT EXISTS registration_sessions(
    user_id BIGINT PRIMARY KEY,
    stage TEXT NOT NULL,
    account_username TEXT,
    password_hash TEXT,
    password_salt TEXT,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS coin_history(
    id BIGSERIAL PRIMARY KEY,
    user_id BIGINT NOT NULL,
    amount BIGINT NOT NULL,
    reason TEXT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS tasks(
    id BIGSERIAL PRIMARY KEY,
    title TEXT NOT NULL,
    url TEXT NOT NULL,
    reward BIGINT NOT NULL,
    active INTEGER NOT NULL DEFAULT 1
);
CREATE TABLE IF NOT EXISTS completed_tasks(
    user_id BIGINT NOT NULL,
    task_id BIGINT NOT NULL,
    completed_at TEXT NOT NULL,
    PRIMARY KEY(user_id, task_id)
);
CREATE TABLE IF NOT EXISTS campaigns(
    id BIGSERIAL PRIMARY KEY,
    user_id BIGINT NOT NULL,
    title TEXT NOT NULL,
    target TEXT NOT NULL,
    description TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS purchase_requests(
    id BIGSERIAL PRIMARY KEY,
    user_id BIGINT NOT NULL,
    package TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    created_at TEXT NOT NULL,
    reviewed_at TEXT,
    reviewed_by BIGINT,
    credited_at TEXT,
    admin_note TEXT
);
CREATE TABLE IF NOT EXISTS settings(
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS support_tickets(
    id BIGSERIAL PRIMARY KEY,
    user_id BIGINT NOT NULL,
    subject TEXT NOT NULL DEFAULT 'درخواست پشتیبانی',
    status TEXT NOT NULL DEFAULT 'open',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    purchase_request_id BIGINT
);
CREATE TABLE IF NOT EXISTS ticket_messages(
    id BIGSERIAL PRIMARY KEY,
    ticket_id BIGINT NOT NULL REFERENCES support_tickets(id),
    sender_id BIGINT NOT NULL,
    sender_role TEXT NOT NULL,
    message TEXT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS admin_logs(
    id BIGSERIAL PRIMARY KEY,
    admin_id BIGINT NOT NULL,
    action TEXT NOT NULL,
    details TEXT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS channel_ads(
    id BIGSERIAL PRIMARY KEY,
    owner_id BIGINT NOT NULL,
    channel_id BIGINT NOT NULL,
    channel_username TEXT NOT NULL,
    channel_title TEXT NOT NULL,
    photo_file_id TEXT,
    budget_coins BIGINT NOT NULL,
    target_members BIGINT NOT NULL,
    delivered_members BIGINT NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'pending',
    created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS channel_ad_completions(
    id BIGSERIAL PRIMARY KEY,
    ad_id BIGINT NOT NULL REFERENCES channel_ads(id),
    user_id BIGINT NOT NULL,
    completed_at TEXT NOT NULL,
    UNIQUE(ad_id,user_id)
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_users_account_username
    ON users(account_username) WHERE account_username IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_channel_ads_status ON channel_ads(status,id);
CREATE INDEX IF NOT EXISTS idx_ad_completions_user_date ON channel_ad_completions(user_id,completed_at);
CREATE INDEX IF NOT EXISTS idx_coin_history_user_id ON coin_history(user_id,id DESC);
CREATE INDEX IF NOT EXISTS idx_purchase_requests_user_id ON purchase_requests(user_id,id DESC);
CREATE INDEX IF NOT EXISTS idx_purchase_requests_status ON purchase_requests(status,id DESC);
"""

LEGACY_TABLES = [
    "users", "registration_sessions", "coin_history", "tasks",
    "completed_tasks", "campaigns", "purchase_requests", "settings",
    "support_tickets", "ticket_messages", "admin_logs", "channel_ads",
    "channel_ad_completions",
]
SERIAL_TABLES = [
    "coin_history", "tasks", "campaigns", "purchase_requests",
    "support_tickets", "ticket_messages", "admin_logs",
    "channel_ads", "channel_ad_completions",
]


def _sqlite_table_columns(sqlite_conn, table):
    return [
        row["name"]
        for row in sqlite_conn.execute(f'PRAGMA table_info("{table}")').fetchall()
    ]


def _migrate_sqlite_once():
    """Back up and copy the existing SQLite rows without modifying the source."""
    with db() as c:
        c.execute(
            "CREATE TABLE IF NOT EXISTS _migration_log "
            "(migration_key TEXT PRIMARY KEY, completed_at TEXT NOT NULL)"
        )
        done = c.execute(
            "SELECT 1 FROM _migration_log WHERE migration_key=?",
            ("sqlite_to_supabase_v1",),
        ).fetchone()
        if done:
            log.info("SQLite-to-Supabase migration was already recorded.")
            return

    if not os.path.isfile(DB_PATH):
        # Fresh Supabase setup: user confirmed there is no legacy data to keep.
        # Record this one-time decision so the bot can start with empty tables
        # and does not repeat the migration check on every restart.
        with db() as c:
            c.execute(
                "INSERT INTO _migration_log(migration_key,completed_at) "
                "VALUES(?,?) ON CONFLICT(migration_key) DO NOTHING",
                ("sqlite_to_supabase_v1", now()),
            )
        log.warning(
            "No legacy SQLite database found; continuing with a fresh empty Supabase database."
        )
        return

    backup_path = DB_PATH + ".pre_supabase_backup"
    source_db = sqlite3.connect(DB_PATH, timeout=30)
    backup_db = sqlite3.connect(backup_path, timeout=30)
    try:
        source_db.execute("PRAGMA busy_timeout=30000")
        source_db.backup(backup_db)
        backup_db.commit()
        log.info("SQLite safety backup created: %s", backup_path)
    finally:
        backup_db.close()
        source_db.close()

    old = sqlite3.connect(backup_path, timeout=30)
    old.row_factory = sqlite3.Row
    try:
        with db() as c:
            for table in LEGACY_TABLES:
                exists = old.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
                    (table,),
                ).fetchone()
                if not exists:
                    continue

                columns = _sqlite_table_columns(old, table)
                if not columns:
                    continue

                # Only columns present in the source are copied. This supports
                # older SQLite versions while preserving every available value.
                column_sql = ",".join('"' + name.replace('"', '""') + '"' for name in columns)
                placeholders = ",".join(["%s"] * len(columns))
                rows = old.execute(f'SELECT * FROM "{table}"').fetchall()

                for row in rows:
                    values = [row[name] for name in columns]
                    c.execute(
                        f'INSERT INTO "{table}" ({column_sql}) VALUES ({placeholders}) '
                        "ON CONFLICT DO NOTHING",
                        values,
                    )

            # Reset each generated-ID sequence above the largest imported ID.
            for table in SERIAL_TABLES:
                c.execute(
                    f"SELECT setval(pg_get_serial_sequence('{table}','id'), "
                    f"GREATEST(COALESCE((SELECT MAX(id) FROM {table}),1),1), true)"
                ).fetchone()

            c.execute(
                "INSERT INTO _migration_log(migration_key,completed_at) "
                "VALUES(?,?) ON CONFLICT(migration_key) DO NOTHING",
                ("sqlite_to_supabase_v1", now()),
            )
        log.info(
            "SQLite import completed. Source database and safety backup were preserved."
        )
    finally:
        old.close()


def init_db():
    # Build/upgrade the PostgreSQL schema using additive, non-destructive DDL.
    with db() as c:
        for statement in PG_SCHEMA.split(";"):
            if statement.strip():
                c.execute(statement)

        # Safe additive upgrades for older bot database versions.
        c.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS display_name TEXT")
        c.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS referred_by BIGINT")
        c.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS is_banned INTEGER NOT NULL DEFAULT 0")
        c.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS registration_complete INTEGER NOT NULL DEFAULT 1")
        c.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS account_username TEXT")
        c.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS password_hash TEXT")
        c.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS password_salt TEXT")
        c.execute("ALTER TABLE purchase_requests ADD COLUMN IF NOT EXISTS reviewed_at TEXT")
        c.execute("ALTER TABLE purchase_requests ADD COLUMN IF NOT EXISTS reviewed_by BIGINT")
        c.execute("ALTER TABLE purchase_requests ADD COLUMN IF NOT EXISTS credited_at TEXT")
        c.execute("ALTER TABLE purchase_requests ADD COLUMN IF NOT EXISTS admin_note TEXT")
        c.execute("ALTER TABLE support_tickets ADD COLUMN IF NOT EXISTS purchase_request_id BIGINT")
        c.execute(
            "CREATE UNIQUE INDEX IF NOT EXISTS idx_support_tickets_purchase_request "
            "ON support_tickets(purchase_request_id) WHERE purchase_request_id IS NOT NULL"
        )
        c.execute("CREATE INDEX IF NOT EXISTS idx_ticket_messages_ticket_id ON ticket_messages(ticket_id,id)")
        # Inspect the existing PostgreSQL table before adding only the two approved columns.
        existing_purchase_columns = {
            row["column_name"] for row in c.execute(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema=current_schema() AND table_name='purchase_requests'"
            ).fetchall()
        }
        if "coin_amount" not in existing_purchase_columns:
            c.execute("ALTER TABLE purchase_requests ADD COLUMN IF NOT EXISTS coin_amount BIGINT")
        if "price_toman" not in existing_purchase_columns:
            c.execute("ALTER TABLE purchase_requests ADD COLUMN IF NOT EXISTS price_toman BIGINT")
        c.execute(
            "CREATE UNIQUE INDEX IF NOT EXISTS idx_users_account_username "
            "ON users(account_username) WHERE account_username IS NOT NULL"
        )
        c.execute(
            "CREATE TABLE IF NOT EXISTS _migration_log "
            "(migration_key TEXT PRIMARY KEY, completed_at TEXT NOT NULL)"
        )

    _migrate_sqlite_once()

def now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def get_user(uid):
    with db() as c:
        return c.execute("SELECT * FROM users WHERE user_id=?", (uid,)).fetchone()


def display_coin_reason(reason):
    return re.sub(r"\s*\[رویداد:[^\]]+\]$", "", str(reason or "بدون توضیح"))


def add_coins(c, uid, amount, reason, event_key):
    """Atomically apply a ledger-backed balance change exactly once per event."""
    if isinstance(amount, bool) or not isinstance(amount, int) or amount == 0:
        raise ValueError("Coin amount must be a non-zero integer.")
    reason = str(reason).strip()
    if not reason or len(reason) > 160:
        raise ValueError("Coin transaction reason is invalid.")
    event_key = str(event_key).strip()
    if not re.fullmatch(r"[A-Za-z0-9:_-]{1,80}", event_key):
        raise ValueError("Coin event key is invalid.")

    # Serialize event lookup + balance update + ledger insert across workers.
    c.execute("SELECT pg_advisory_xact_lock(761234567)")
    stored_reason = f"{reason} [رویداد:{event_key}]"
    if len(stored_reason) > 250:
        raise ValueError("Coin transaction reason is too long.")
    event_marker = f"[رویداد:{event_key}]"
    prior = c.execute(
        "SELECT amount FROM coin_history WHERE user_id=? AND POSITION(? IN reason)>0 LIMIT 1",
        (uid, event_marker),
    ).fetchone()
    if prior:
        if int(prior["amount"]) != amount:
            raise ValueError("Coin event key was already used with a different amount.")
        current = c.execute("SELECT coins FROM users WHERE user_id=?", (uid,)).fetchone()
        if not current:
            raise ValueError("User does not exist.")
        return int(current["coins"])

    cur = c.execute(
        "UPDATE users SET coins=coins+? WHERE user_id=? AND coins+?>=0",
        (amount, uid, amount),
    )
    if cur.rowcount != 1:
        exists = c.execute("SELECT coins FROM users WHERE user_id=?", (uid,)).fetchone()
        if not exists:
            raise ValueError("User does not exist.")
        raise ValueError("Insufficient coin balance.")
    c.execute(
        "INSERT INTO coin_history(user_id,amount,reason,created_at) VALUES(?,?,?,?)",
        (uid, amount, stored_reason, now()),
    )
    return int(c.execute("SELECT coins FROM users WHERE user_id=?", (uid,)).fetchone()["coins"])


# -------------------- CHANNEL REWARD STATE (existing settings table) --------------------
# No schema migration is required: all additional state is stored as JSON values
# in the already-existing settings(key,value) table.
_ad_state_lock = asyncio.Lock()


def _setting_get(c, key, default=None):
    row = c.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
    return row["value"] if row else default


def _setting_set(c, key, value):
    c.execute(
        "INSERT INTO settings(key,value) VALUES(?,?) "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        (key, str(value)),
    )


def _load_user_ad_state(c, uid):
    raw = _setting_get(c, f"ad_reward_state:{uid}", "{}")
    try:
        value = json.loads(raw)
        return value if isinstance(value, dict) else {}
    except (TypeError, ValueError):
        return {}


def _save_user_ad_state(c, uid, state):
    _setting_set(c, f"ad_reward_state:{uid}", json.dumps(state, ensure_ascii=False, separators=(",", ":")))


def _ad_auto_enabled(c, uid):
    return _setting_get(c, f"ad_auto:{uid}", "0") == "1"


def _set_ad_auto(c, uid, enabled):
    _setting_set(c, f"ad_auto:{uid}", "1" if enabled else "0")


def _is_telegram_member(member):
    return member.status in ("member", "administrator", "creator") or (
        member.status == "restricted" and bool(getattr(member, "is_member", False))
    )


async def reconcile_user_ad_memberships(bot, uid):
    """Recheck every previously rewarded channel and reverse/reactivate its net reward."""
    with db() as c:
        rows = c.execute(
            "SELECT DISTINCT ca.channel_id, ca.channel_title, MIN(ca.id) ad_id "
            "FROM channel_ad_completions cc JOIN channel_ads ca ON ca.id=cc.ad_id "
            "WHERE cc.user_id=? GROUP BY ca.channel_id,ca.channel_title ORDER BY MIN(ca.id)",
            (uid,),
        ).fetchall()
    for row in rows:
        channel_id = int(row["channel_id"])
        try:
            member = await bot.get_chat_member(channel_id, uid)
            currently_member = _is_telegram_member(member)
        except Exception as exc:
            log.warning("Could not recheck membership uid=%s channel=%s: %s", uid, channel_id, exc)
            continue
        async with _ad_state_lock:
            with db() as c:
                c.execute("BEGIN IMMEDIATE")
                state = _load_user_ad_state(c, uid)
                key = str(channel_id)
                entry = state.get(key, {"active": True, "debt": 0})
                active = bool(entry.get("active", True))
                debt = max(0, int(entry.get("debt", 0) or 0))
                if currently_member and active and debt:
                    # The failed reversal was never charged; rejoining clears the pending debt.
                    entry["debt"] = 0
                elif currently_member and not active:
                    # Membership returned: reactivate the original reward, not a second reward.
                    try:
                        add_coins(c, uid, 1, f"فعال‌سازی مجدد پاداش عضویت کانال {channel_id}",
                                  event_key=f"ad-reactivate:{channel_id}:{int(time.time())}")
                    except ValueError:
                        entry["debt"] = 1
                        state[key] = entry
                        _save_user_ad_state(c, uid, state)
                        continue
                    entry["active"] = True
                    entry["debt"] = 0
                elif not currently_member and active:
                    try:
                        add_coins(c, uid, -1, f"برگشت پاداش خروج از کانال {channel_id}",
                                  event_key=f"ad-revoke:{channel_id}:{int(time.time())}")
                        entry["active"] = False
                        entry["debt"] = 0
                    except ValueError as exc:
                        if "Insufficient coin balance" in str(exc):
                            # Do not allow another channel reward until the member rejoins this channel.
                            entry["active"] = True
                            entry["debt"] = 1
                        else:
                            raise
                state[key] = entry
                _save_user_ad_state(c, uid, state)


async def finish_channel_ad_if_ready(bot, ad_id):
    """Complete only this bot's channel-ad order; retry leave_chat on later scans."""
    with db() as c:
        ad = c.execute("SELECT * FROM channel_ads WHERE id=?", (ad_id,)).fetchone()
        if (
            not ad
            or ad["status"] not in ("approved", "completed")
            or int(ad["delivered_members"] or 0) < int(ad["target_members"] or 0)
        ):
            return
        if ad["status"] != "completed":
            c.execute("UPDATE channel_ads SET status='completed' WHERE id=? AND status='approved'", (ad_id,))
            admin_log(c, 0, "channel_ad_completed", f"channel_ad_id={ad_id};owner_id={ad['owner_id']};delivered={ad['delivered_members']}")
        notify_key = f"ad_completed_notified:{ad_id}"
        notified = _setting_get(c, notify_key, "0") == "1"
        if not notified:
            _setting_set(c, notify_key, "1")
    if not notified:
        try:
            await bot.send_message(ad["owner_id"], f"🎉 سفارش تبلیغ کانال #{ad_id} تکمیل شد. تعداد اعضای تأییدشده به هدف سفارش رسید.")
        except Exception as exc:
            log.warning("Could not notify channel-ad owner %s: %s", ad_id, exc)
            with db() as c:
                _setting_set(c, notify_key, "0")
    left_key = f"ad_left_channel:{ad_id}"
    with db() as c:
        already_left = _setting_get(c, left_key, "0") == "1"
    if not already_left:
        try:
            await bot.leave_chat(ad["channel_id"])
            with db() as c:
                _setting_set(c, left_key, "1")
        except Exception as exc:
            log.warning("leave_chat retry needed for own channel ad %s: %s", ad_id, exc)


def ensure_channel_ad_completions(bot, limit=100):
    """Synchronous database selector used by the async retry sweep."""
    with db() as c:
        return c.execute(
            "SELECT id FROM channel_ads WHERE status='completed' ORDER BY id DESC LIMIT ?", (limit,)
        ).fetchall()



def ensure_user(tg_user, referrer=None):
    uid = tg_user.id
    with db() as c:
        row = c.execute("SELECT user_id FROM users WHERE user_id=?", (uid,)).fetchone()
        if row:
            c.execute("UPDATE users SET username=? WHERE user_id=?", (tg_user.username or "", uid))
            return False
        valid_ref = None
        if referrer and referrer != uid:
            exists = c.execute("SELECT 1 FROM users WHERE user_id=?", (referrer,)).fetchone()
            if exists:
                valid_ref = referrer
        c.execute(
            "INSERT INTO users(user_id,username,display_name,joined_at,referred_by,registration_complete) VALUES(?,?,?,?,?,0)",
            (uid, tg_user.username or "", tg_user.full_name or "", now(), valid_ref),
        )
        if valid_ref:
            add_coins(c, valid_ref, REFERRAL_REWARD, "دعوت کاربر جدید", event_key=f"referral:{uid}")
        return True


def admin(uid):
    return bool(ADMIN_ID and uid == ADMIN_ID)


def admin_log(c, uid, action, details):
    c.execute(
        "INSERT INTO admin_logs(admin_id,action,details,created_at) VALUES(?,?,?,?)",
        (uid, action, details, now()),
    )


async def safe_send(context, uid, text, **kwargs):
    try:
        await context.bot.send_message(chat_id=uid, text=text, **kwargs)
        return True
    except Exception:
        log.exception("Could not send message to %s", uid)
        return False


def styled_inline_button(text, callback_data, style=None):
    # PTB 22.7+ and Telegram Bot API 9.4 support native inline-button styles.
    kwargs = {"text": text, "callback_data": callback_data}
    if style in {"primary", "success", "danger"}:
        kwargs["style"] = style
    return InlineKeyboardButton(**kwargs)


def purchase_admin_keyboard(request_id, user_id):
    return InlineKeyboardMarkup([
        [styled_inline_button("🟢 تأیید پرداخت و شارژ سکه", f"purchase:approve:{request_id}", "success")],
        [styled_inline_button("🔴 رد درخواست", f"purchase:reject:{request_id}", "danger")],
        [styled_inline_button("💬 پاسخ به کاربر", f"purchase:reply:{request_id}", "primary")],
        [styled_inline_button("⛔ مسدودسازی دائمی کاربر", f"ban:request:{user_id}", "danger")],
    ])


def support_admin_keyboard(ticket_id, user_id, purchase_request_id=None):
    if purchase_request_id:
        return purchase_admin_keyboard(int(purchase_request_id), int(user_id))
    return InlineKeyboardMarkup([
        [styled_inline_button("💬 پاسخ به کاربر", f"ticket:admin:reply:{ticket_id}", "primary")],
        [styled_inline_button("⛔ مسدودسازی دائمی کاربر", f"ban:request:{user_id}", "danger")],
    ])


# -------------------- KEYBOARDS --------------------
def main_keyboard():
    return ReplyKeyboardMarkup(
        [
            [KeyboardButton("NEITHER ME NOR YOU")],
            [KeyboardButton("☎️ پشتیبانی"), KeyboardButton("📦 سفارشات")],
            [KeyboardButton("🪙 دریافت سکه"), KeyboardButton("👤 نام کاربری")],
            [KeyboardButton("ℹ️ درباره ربات")],
        ],
        resize_keyboard=True,
        is_persistent=True,
        input_field_placeholder="یک بخش را انتخاب کنید...",
    )


def coin_keyboard():
    return ReplyKeyboardMarkup(
        [
            [KeyboardButton("🎁 پاداش روزانه"), KeyboardButton("🎯 کسب سکه")],
            [KeyboardButton("🛒 خرید سکه"), KeyboardButton("👥 دعوت دوستان")],
            [KeyboardButton("📜 تاریخچه سکه"), KeyboardButton("🧾 درخواست‌های خرید من")],
            [KeyboardButton("🔙 منوی اصلی")],
        ],
        resize_keyboard=True,
        is_persistent=True,
    )


def registration_keyboard():
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("📝 ثبت‌نام", callback_data="auth:signup")],
        [InlineKeyboardButton("🔐 حساب داری؟ ورود", callback_data="auth:login")],
    ])


def support_inline_keyboard():
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("💬 چت مستقیم با پشتیبانی", url=SUPPORT_URL)],
        [InlineKeyboardButton("💬 گفت‌وگوی مستقیم با پشتیبانی", callback_data="support:chat")],
        [InlineKeyboardButton("📨 ثبت تیکت موضوعی", callback_data="support:new")],
        [InlineKeyboardButton("📂 پیگیری تیکت‌های من", callback_data="support:mine")],
        [InlineKeyboardButton("📚 راهنمای سریع و سوالات پرتکرار", callback_data="support:faq")],
    ])


def ticket_categories_keyboard():
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("👤 مشکل حساب کاربری", callback_data="support:category:account")],
        [InlineKeyboardButton("🪙 مشکل سکه و پاداش", callback_data="support:category:coins")],
        [InlineKeyboardButton("👥 دعوت دوستان و تسک‌ها", callback_data="support:category:tasks")],
        [InlineKeyboardButton("📢 سفارش تبلیغ", callback_data="support:category:orders")],
        [InlineKeyboardButton("🐞 گزارش خطا", callback_data="support:category:bug")],
        [InlineKeyboardButton("💡 پیشنهاد و انتقاد", callback_data="support:category:idea")],
    ])

# -------------------- CONVERSATION STATE --------------------
FLOW_TIMEOUT_SECONDS = 15 * 60

def set_flow(context, flow_name):
    context.user_data["flow"] = flow_name
    context.user_data["flow_started_at"] = time.time()

def clear_flow(context):
    for key in ("flow", "flow_started_at", "campaign_title", "campaign_target", "ad_channel",
                "ticket_subject", "ticket_subject_label", "ticket_reply_id",
                "purchase_reply_request_id"):
        context.user_data.pop(key, None)


def is_registered(uid):
    """
    Source of truth:
    - registration_complete=1 means the account is active.
    - If the flag was accidentally left at 0 but valid credentials exist,
      repair it automatically, except while an explicit login flow is active.
    This repairs stale flags without bypassing a user's intentional logout.
    """
    with db() as c:
        row = c.execute(
            "SELECT registration_complete, account_username, password_hash, password_salt "
            "FROM users WHERE user_id=?",
            (uid,),
        ).fetchone()
        if not row:
            return False
        if int(row["registration_complete"] or 0) == 1:
            return True

        login = c.execute(
            "SELECT stage FROM registration_sessions WHERE user_id=?",
            (uid,),
        ).fetchone()
        if login and login["stage"] in ("login_username", "login_password"):
            return False

        if row["account_username"] and row["password_hash"] and row["password_salt"]:
            c.execute("UPDATE users SET registration_complete=1 WHERE user_id=?", (uid,))
            verified = c.execute(
                "SELECT registration_complete FROM users WHERE user_id=?", (uid,)
            ).fetchone()
            return bool(verified and int(verified["registration_complete"] or 0) == 1)
        return False


def auth_session(uid):
    with db() as c:
        return c.execute("SELECT * FROM registration_sessions WHERE user_id=?", (uid,)).fetchone()


def set_auth_session(uid, stage, username=None, password_hash=None, password_salt=None):
    with db() as c:
        c.execute(
            "INSERT INTO registration_sessions(user_id,stage,account_username,password_hash,password_salt,updated_at) "
            "VALUES(?,?,?,?,?,?) ON CONFLICT(user_id) DO UPDATE SET stage=excluded.stage, "
            "account_username=excluded.account_username,password_hash=excluded.password_hash, "
            "password_salt=excluded.password_salt,updated_at=excluded.updated_at",
            (uid, stage, username, password_hash, password_salt, now()),
        )


def clear_auth_session(uid):
    with db() as c:
        c.execute("DELETE FROM registration_sessions WHERE user_id=?", (uid,))


def complete_signup(tg_user, account_username, password_hash, password_salt):
    """Atomically persist an active account, even if its /start row is missing."""
    uid = int(tg_user.id)
    username = tg_user.username or ""
    display_name = tg_user.full_name or ""
    with db() as c:
        c.execute(
            "INSERT INTO users(user_id,username,display_name,joined_at,registration_complete,"
            "account_username,password_hash,password_salt) VALUES(?,?,?,?,1,?,?,?) "
            "ON CONFLICT(user_id) DO UPDATE SET username=EXCLUDED.username, "
            "display_name=CASE WHEN COALESCE(users.display_name,'')='' "
            "THEN EXCLUDED.display_name ELSE users.display_name END, "
            "registration_complete=1, account_username=EXCLUDED.account_username, "
            "password_hash=EXCLUDED.password_hash, password_salt=EXCLUDED.password_salt",
            (uid, username, display_name, now(), account_username, password_hash, password_salt),
        )
        c.execute("DELETE FROM registration_sessions WHERE user_id=?", (uid,))
        saved = c.execute(
            "SELECT registration_complete,account_username,password_hash,password_salt "
            "FROM users WHERE user_id=?",
            (uid,),
        ).fetchone()
        if (not saved or int(saved["registration_complete"] or 0) != 1
                or saved["account_username"] != account_username
                or not saved["password_hash"] or not saved["password_salt"]):
            raise RuntimeError("Signup persistence verification failed")
    return True


def password_digest(password, salt_hex):
    salt = bytes.fromhex(salt_hex)
    return hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, 310000).hex()


async def registration_gate(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Persistent registration gate; onboarding state is stored in SQLite, not memory."""
    user = update.effective_user
    if not user:
        return
    if admin(user.id):
        return
    account = get_user(user.id)
    if account and account["is_banned"]:
        message = "⛔ دسترسی حساب شما توسط مدیریت محدود شده است."
        if update.callback_query:
            await update.callback_query.answer()
        if update.effective_message:
            await update.effective_message.reply_text(message)
        raise ApplicationHandlerStop
    if update.message and (update.message.text or "").strip().split(" ", 1)[0] in ("/start", "/register", "/login", "/cancel"):
        return
    data = update.callback_query.data if update.callback_query else ""
    if data in ("auth:signup", "auth:login", "reg:start"):
        return
    if is_registered(user.id):
        return
    session = auth_session(user.id)
    if session and session["stage"] in ("signup_username", "signup_password", "signup_confirm", "login_username", "login_password"):
        return
    msg = "🔐 برای استفاده از امکانات Member Get Pro ابتدا ثبت‌نام یا ورود را کامل کن."
    if update.callback_query:
        await update.callback_query.answer()
        await update.callback_query.message.reply_text(msg, reply_markup=registration_keyboard())
    elif update.effective_message:
        await update.effective_message.reply_text(msg, reply_markup=registration_keyboard())
    raise ApplicationHandlerStop


async def register_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    if is_registered(user.id):
        return await update.message.reply_text("✅ حساب شما از قبل فعال است. برای استفاده از ربات نیازی به ورود مجدد نیست.", reply_markup=main_keyboard())
    set_auth_session(user.id, "signup_username")
    await update.message.reply_text("📝 <b>ثبت‌نام در Member Get Pro</b>\n\nیک نام کاربری دلخواه وارد کن.\nفقط حروف انگلیسی، عدد و _؛ بین ۴ تا ۲۴ نویسه.\nبرای لغو /cancel را بزن.", parse_mode=ParseMode.HTML)


async def login_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    with db() as c:
        account = c.execute("SELECT account_username,password_hash FROM users WHERE user_id=?", (user.id,)).fetchone()
        if account and account["account_username"] and account["password_hash"]:
            c.execute("UPDATE users SET registration_complete=0 WHERE user_id=?", (user.id,))
    if not account or not account["account_username"] or not account["password_hash"]:
        return await update.message.reply_text("برای این حساب هنوز نام کاربری و رمز عبور تعریف نشده است. از /register برای ساخت حساب استفاده کن.", reply_markup=registration_keyboard())
    set_auth_session(user.id, "login_username")
    await update.message.reply_text("🔐 <b>ورود به حساب</b>\nنام کاربری حساب را وارد کن:", parse_mode=ParseMode.HTML)


async def logout_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    with db() as c:
        account = c.execute("SELECT account_username,password_hash FROM users WHERE user_id=?", (uid,)).fetchone()
        if not account or not account["account_username"] or not account["password_hash"]:
            return await update.message.reply_text("برای این حساب اطلاعات ورود تعریف نشده است.")
        c.execute("UPDATE users SET registration_complete=0 WHERE user_id=?", (uid,))
    set_auth_session(uid, "login_username")
    return await update.message.reply_text("🔒 از نشست ربات خارج شدی. برای ورود دوباره نام کاربری و رمز عبور را وارد کن.")


async def begin_auth_from_callback(update, context, mode):
    uid = update.effective_user.id
    if mode == "signup" and is_registered(uid):
        return await update.callback_query.message.reply_text("✅ حساب شما فعال است.", reply_markup=main_keyboard())
    if mode == "login":
        with db() as c:
            account = c.execute("SELECT account_username,password_hash FROM users WHERE user_id=?", (uid,)).fetchone()
            if account and account["account_username"] and account["password_hash"]:
                c.execute("UPDATE users SET registration_complete=0 WHERE user_id=?", (uid,))
        if not account or not account["account_username"] or not account["password_hash"]:
            return await update.callback_query.message.reply_text("برای این حساب هنوز اطلاعات ورود ساخته نشده است. ابتدا ثبت‌نام کن.", reply_markup=registration_keyboard())
    stage = "signup_username" if mode == "signup" else "login_username"
    set_auth_session(uid, stage)
    prompt = "📝 نام کاربری دلخواه را وارد کن (۴ تا ۲۴ حرف انگلیسی، عدد یا _):" if mode == "signup" else "🔐 نام کاربری حساب را وارد کن:"
    return await update.callback_query.message.reply_text(prompt)


async def process_auth_text(update, context, session, value):
    uid = update.effective_user.id
    stage = session["stage"]
    if stage == "signup_username":
        username = value.strip().lower()
        if not re.fullmatch(r"[a-zA-Z0-9_]{4,24}", username):
            return await update.message.reply_text("❌ نام کاربری معتبر نیست. ۴ تا ۲۴ نویسه انگلیسی، عدد یا _ وارد کن.")
        with db() as c:
            exists = c.execute("SELECT 1 FROM users WHERE lower(account_username)=lower(?)", (username,)).fetchone()
        if exists:
            return await update.message.reply_text("❌ این نام کاربری قبلاً انتخاب شده؛ نام دیگری وارد کن.")
        set_auth_session(uid, "signup_password", username=username)
        return await update.message.reply_text("🔑 حالا رمز عبور دلخواهت را وارد کن (حداقل ۸ نویسه). رمز را برای هیچ‌کس نفرست.")

    if stage == "signup_password":
        try:
            await update.message.delete()
        except Exception:
            pass
        if len(value) < 8 or len(value) > 128:
            return await update.message.reply_text("❌ رمز عبور باید حداقل ۸ و حداکثر ۱۲۸ نویسه باشد. دوباره وارد کن.")
        salt = secrets.token_hex(16)
        digest = password_digest(value, salt)
        set_auth_session(uid, "signup_confirm", username=session["account_username"], password_hash=digest, password_salt=salt)
        return await update.message.reply_text("🔁 برای تأیید، همان رمز عبور را دوباره وارد کن:")

    if stage == "signup_confirm":
        try:
            await update.message.delete()
        except Exception:
            pass
        candidate = password_digest(value, session["password_salt"])
        if not hmac.compare_digest(candidate, session["password_hash"]):
            set_auth_session(uid, "signup_password", username=session["account_username"])
            return await update.message.reply_text("❌ رمزها یکسان نیستند. رمز عبور را دوباره وارد کن:")
        with db() as c:
            c.execute("BEGIN IMMEDIATE")
            duplicate = c.execute(
                "SELECT user_id FROM users WHERE lower(account_username)=lower(?) AND user_id<>?",
                (session["account_username"], uid),
            ).fetchone()
            if duplicate:
                c.execute("DELETE FROM registration_sessions WHERE user_id=?", (uid,))
                return await update.message.reply_text(
                    "❌ این نام کاربری هم‌اکنون رزرو شده است. نام دیگری انتخاب کن.")
        # The final write uses an UPSERT and verifies the committed account row.
        # A missing /start row can therefore never produce a false success message.
        try:
            complete_signup(
                update.effective_user,
                session["account_username"],
                session["password_hash"],
                session["password_salt"],
            )
        except Exception:
            log.exception("Could not persist completed signup for user_id=%s", uid)
            return await update.message.reply_text(
                "⚠️ ثبت‌نام هنوز در پایگاه داده تأیید نشد. اطلاعاتت پاک نشده؛ لطفاً دوباره /start را بزن.")
        clear_flow(context)
        return await update.message.reply_text(
            f"🎉 ثبت‌نام با موفقیت انجام شد!\n\n👤 نام کاربری حساب: {html.escape(session['account_username'])}\n🆔 شناسه تلگرام: <code>{uid}</code>\n🔒 رمز عبور به‌صورت امن و هش‌شده ذخیره شد.",
            parse_mode=ParseMode.HTML, reply_markup=main_keyboard())

    if stage == "login_username":
        set_auth_session(uid, "login_password", username=value.strip().lower())
        return await update.message.reply_text("🔑 رمز عبور حساب را وارد کن:")

    if stage == "login_password":
        try:
            await update.message.delete()
        except Exception:
            pass
        with db() as c:
            account = c.execute("SELECT user_id,password_hash,password_salt FROM users WHERE lower(account_username)=lower(?)", (session["account_username"],)).fetchone()
        if not account or int(account["user_id"]) != uid or not account["password_hash"] or not account["password_salt"]:
            clear_auth_session(uid)
            return await update.message.reply_text("❌ حسابی با این مشخصات به شناسه تلگرام فعلی متصل نیست. برای امنیت، ورود از تلگرام دیگر امکان‌پذیر نیست.", reply_markup=registration_keyboard())
        candidate = password_digest(value, account["password_salt"])
        if not hmac.compare_digest(candidate, account["password_hash"]):
            return await update.message.reply_text("❌ رمز عبور صحیح نیست. دوباره وارد کن یا /cancel را بزن.")
        with db() as c:
            c.execute("UPDATE users SET registration_complete=1,username=? WHERE user_id=?", (update.effective_user.username or "", uid))
            c.execute("DELETE FROM registration_sessions WHERE user_id=?", (uid,))
        return await update.message.reply_text("✅ ورود با موفقیت انجام شد.", reply_markup=main_keyboard())


# -------------------- COMMANDS --------------------
async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    clear_flow(context)
    user = update.effective_user
    if not admin(user.id):
        existing_account = get_user(user.id)
        if existing_account and int(existing_account["is_banned"] or 0) == 1:
            await update.message.reply_text("⛔ دسترسی حساب شما توسط مدیریت مسدود شده است.")
            raise ApplicationHandlerStop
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
        await safe_send(context, row["referred_by"],
                        f"🎉 یک نفر با لینک دعوت شما عضو شد؛ {REFERRAL_REWARD} سکه به حسابت اضافه شد.")
    if not row or not row["registration_complete"]:
        await update.message.reply_text(
            "✨ <b>به Member Get Pro خوش آمدی!</b>\n\n"
            "برای فعال‌شدن حساب، ثبت‌نام کوتاه را کامل کن.\n"
            "فقط نام نمایشی و اطلاعات عمومی تلگرام استفاده می‌شود؛ "
            "شماره تلفن، رمز عبور و کد ورود تلگرام را از تو نمی‌خواهیم.",
            parse_mode=ParseMode.HTML, reply_markup=registration_keyboard())
        return
    await update.message.reply_text(
        f"✨ <b>خوش برگشتی {html.escape(user.first_name)}!</b>\n"
        f"🪙 موجودی فعلی: <b>{row['coins']}</b> سکه\nاز منوی پایین بخش موردنظرت را انتخاب کن.",
        parse_mode=ParseMode.HTML, reply_markup=main_keyboard())


async def help_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "دستورات:\n/start شروع\n/profile پروفایل\n"
        "/setname نام تغییر نام نمایشی\n/admin پنل مدیریت (مدیر)\n"
        "/addtask عنوان | لینک | پاداش (مدیر)\n/deltask شناسه (مدیر)\n"
        "/broadcast متن (مدیر)\n/stats آمار (مدیر)\n/pending تبلیغات در انتظار (مدیر)\n"
        "/tickets تیکت‌های باز (مدیر)\n/replyticket شناسه تیکت متن پاسخ (مدیر)\n"
        "/closeticket شناسه تیکت (مدیر)\n/mytickets پیگیری تیکت‌ها",
        reply_markup=main_keyboard(),
    )


async def profile_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await show_profile(update, context)


async def setname(update: Update, context: ContextTypes.DEFAULT_TYPE):
    name = " ".join(context.args).strip()
    if not name or len(name) > 40 or len(name) < 2:
        await update.message.reply_text("فرمت: /setname نام جدید (۲ تا ۴۰ نویسه)")
        return
    if any(ord(ch) < 32 for ch in name):
        await update.message.reply_text("نام واردشده معتبر نیست.")
        return
    with db() as c:
        c.execute("UPDATE users SET display_name=? WHERE user_id=?", (name, update.effective_user.id))
    await update.message.reply_text(
        f"✅ نام نمایشی شما به «{html.escape(name)}» تغییر کرد.",
        parse_mode=ParseMode.HTML,
    )


async def show_profile(update, context):
    """Display the user's profile using values already stored in the database."""
    u = update.effective_user
    row = get_user(u.id)
    if not row:
        return await update.effective_message.reply_text(
            "برای شروع ابتدا /start را بزن.", reply_markup=main_keyboard()
        )

    with db() as c:
        referrals = c.execute(
            "SELECT COUNT(*) n FROM users WHERE referred_by=?", (u.id,)
        ).fetchone()["n"]
        tasks = c.execute(
            "SELECT COUNT(*) n FROM completed_tasks WHERE user_id=?", (u.id,)
        ).fetchone()["n"]
        campaign_orders = c.execute(
            "SELECT COUNT(*) n FROM campaigns WHERE user_id=?", (u.id,)
        ).fetchone()["n"]
        channel_orders = c.execute(
            "SELECT COUNT(*) n FROM channel_ads WHERE owner_id=?", (u.id,)
        ).fetchone()["n"]

    display_name = (row["display_name"] or "").strip() or "ثبت نشده"
    telegram_username = "@" + row["username"] if row["username"] else "تنظیم نشده"
    joined_at = (row["joined_at"] or "").strip()
    joined_date = html.escape(joined_at[:10]) if joined_at else "ثبت نشده"
    account_status = "⛔ مسدود" if row["is_banned"] else "🟢 فعال"
    total_orders = int(campaign_orders or 0) + int(channel_orders or 0)

    # Telegram HTML formatting is used for a clean, card-like text layout.
    profile_text = (
        "👤 <b>پروفایل اختصاصی شما</b>\n"
        "━━━━━━━━━━━━━━━━━━━━\n"
        "به پنل کاربری <b>Member Get Pro</b> خوش آمدید.\n\n"
        "<b>🪪 اطلاعات حساب</b>\n"
        "┌ نام نمایشی\n"
        f"│ <b>{html.escape(display_name)}</b>\n"
        "├ نام کاربری تلگرام\n"
        f"│ <b>{html.escape(telegram_username)}</b>\n"
        "└ شناسه تلگرام\n"
        f"  <code>{u.id}</code>\n\n"
        "<b>🪙 کیف پول</b>\n"
        "┌ موجودی فعلی\n"
        f"└ <b>🪙 {int(row['coins'])} سکه</b>\n\n"
        "<b>📊 آمار فعالیت</b>\n"
        f"👥 دعوت‌های موفق: <b>{int(referrals or 0)}</b>\n"
        f"🎯 تسک‌های تکمیل‌شده: <b>{int(tasks or 0)}</b>\n"
        f"📦 سفارش‌های ثبت‌شده: <b>{total_orders}</b>\n\n"
        "<b>🗓 اطلاعات عضویت</b>\n"
        f"📅 تاریخ عضویت: <b>{joined_date}</b>\n"
        f"🔐 وضعیت حساب: <b>{account_status}</b>\n"
        "━━━━━━━━━━━━━━━━━━━━\n"
        "برای مشاهده بخش‌های حساب، از دکمه‌های زیر استفاده کن."
    )

    profile_keyboard = InlineKeyboardMarkup([
        [
            InlineKeyboardButton("🪙 دریافت سکه", callback_data="profile:coins"),
            InlineKeyboardButton("🎁 دعوت دوستان", callback_data="profile:invite"),
        ],
        [InlineKeyboardButton("📦 سفارشات من", callback_data="profile:orders")],
        [
            InlineKeyboardButton("📜 تاریخچه سکه", callback_data="profile:history"),
            InlineKeyboardButton("✏️ ویرایش نام", callback_data="profile:edit_name"),
        ],
        [InlineKeyboardButton("🔄 به‌روزرسانی پروفایل", callback_data="profile:refresh")],
        [InlineKeyboardButton("🔙 بازگشت به منوی اصلی", callback_data="profile:home")],
    ])

    return await update.effective_message.reply_text(
        profile_text,
        parse_mode=ParseMode.HTML,
        reply_markup=profile_keyboard,
        disable_web_page_preview=True,
    )

# -------------------- ADMIN COMMANDS --------------------
def admin_panel_keyboard():
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("👥 مدیریت کاربران", callback_data="adm:users:page:0"),
         InlineKeyboardButton("🪙 مدیریت کیف پول", callback_data="adm:wallet:start")],
        [InlineKeyboardButton("🛒 درخواست‌های خرید", callback_data="adm:purchases:page:0"),
         InlineKeyboardButton("📦 سفارشات تبلیغاتی", callback_data="adm:orders:page:0")],
        [InlineKeyboardButton("📊 گزارش‌های مدیریتی", callback_data="adm:reports"),
         InlineKeyboardButton("🧾 گزارش فعالیت مدیران", callback_data="adm:audit:page:0")],
        [InlineKeyboardButton("📢 تبلیغات کانالی", callback_data="adm:channelads:page:0"),
         InlineKeyboardButton("🎫 تیکت‌ها", callback_data="adm:tickets")],
    ])


async def admin_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not admin(update.effective_user.id):
        return await update.effective_message.reply_text("⛔ دسترسی ندارید.")
    with db() as c:
        users = c.execute("SELECT COUNT(*) n FROM users").fetchone()["n"]
        pending_purchases = c.execute("SELECT COUNT(*) n FROM purchase_requests WHERE status='pending'").fetchone()["n"]
        pending_campaigns = c.execute("SELECT COUNT(*) n FROM campaigns WHERE status='pending'").fetchone()["n"]
        pending_channel_ads = c.execute("SELECT COUNT(*) n FROM channel_ads WHERE status='pending'").fetchone()["n"]
        open_tickets = c.execute("SELECT COUNT(*) n FROM support_tickets WHERE status='open'").fetchone()["n"]
        coins = c.execute("SELECT COALESCE(SUM(coins),0) n FROM users").fetchone()["n"]
    return await update.effective_message.reply_text(
        f"👑 <b>پنل مدیریت Member Get Pro</b>\n\n"
        f"👥 کاربران: <b>{users:,}</b>\n🪙 سکه‌های در گردش: <b>{coins:,}</b>\n"
        f"🛒 خریدهای در انتظار: <b>{pending_purchases:,}</b>\n"
        f"📦 سفارش‌های تبلیغاتی در انتظار: <b>{pending_campaigns:,}</b>\n"
        f"📢 تبلیغات کانالی در انتظار: <b>{pending_channel_ads:,}</b>\n"
        f"🎫 تیکت‌های باز: <b>{open_tickets:,}</b>",
        parse_mode=ParseMode.HTML, reply_markup=admin_panel_keyboard(),
    )


async def stats_cmd(update, context):
    if not admin(update.effective_user.id):
        return await update.effective_message.reply_text("⛔ دسترسی ندارید.")
    with db() as c:
        total_users = c.execute("SELECT COUNT(*) n FROM users").fetchone()["n"]
        active_users = c.execute("SELECT COUNT(*) n FROM users WHERE is_banned=0 AND registration_complete=1").fetchone()["n"]
        banned_users = c.execute("SELECT COUNT(*) n FROM users WHERE is_banned=1").fetchone()["n"]
        today = c.execute("SELECT COUNT(*) n FROM users WHERE joined_at LIKE ?", (date.today().isoformat()+"%",)).fetchone()["n"]
        purchase_counts = {st: c.execute("SELECT COUNT(*) n FROM purchase_requests WHERE status=?", (st,)).fetchone()["n"] for st in ("pending", "approved", "rejected")}
        campaign_counts = {st: c.execute("SELECT COUNT(*) n FROM campaigns WHERE status=?", (st,)).fetchone()["n"] for st in ("pending", "approved", "rejected", "completed")}
        total_coins = c.execute("SELECT COALESCE(SUM(coins),0) n FROM users").fetchone()["n"]
        sold = c.execute("SELECT COALESCE(SUM(coin_amount),0) n FROM purchase_requests WHERE status='approved'").fetchone()["n"]
        revenue = c.execute("SELECT COALESCE(SUM(price_toman),0) n FROM purchase_requests WHERE status='approved'").fetchone()["n"]
    report = (
        "📊 <b>گزارش مدیریتی</b>\n\n"
        f"👥 کل کاربران: {total_users:,}\n🟢 کاربران فعال (ثبت‌نام‌شده و غیرمسدود): {active_users:,}\n"
        f"🚫 کاربران مسدود: {banned_users:,}\n🆕 ثبت‌نام امروز: {today:,}\n\n"
        f"🛒 درخواست خرید — در انتظار: {purchase_counts['pending']:,} | تأییدشده: {purchase_counts['approved']:,} | ردشده: {purchase_counts['rejected']:,}\n"
        f"📦 سفارش تبلیغاتی — در انتظار: {campaign_counts['pending']:,} | تأییدشده: {campaign_counts['approved']:,} | ردشده: {campaign_counts['rejected']:,} | تکمیل‌شده: {campaign_counts['completed']:,}\n\n"
        f"🪙 مجموع موجودی کاربران: {int(total_coins):,} سکه\n"
        f"🛍 مجموع سکه‌های خریداری‌شده و تأییدشده: {int(sold):,}\n"
        f"💰 درآمد ثبت‌شده از خریدهای تأییدشده: {int(revenue):,} تومان\n\n"
        "درآمد فقط از درخواست‌های خرید با وضعیت تأییدشده محاسبه شده است."
    )
    return await update.effective_message.reply_text(report, parse_mode=ParseMode.HTML,
        reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 پنل مدیریت", callback_data="adm:home")]]))


async def admin_show_users(update, context, offset=0, search=None):
    if not admin(update.effective_user.id):
        return
    offset = max(0, min(int(offset), 10_000_000))
    with db() as c:
        if search:
            term = search.strip().lstrip("@").lower()
            if term.isdigit():
                rows = c.execute("SELECT user_id,username,display_name,coins,is_banned FROM users WHERE user_id=? ORDER BY user_id LIMIT 20", (int(term),)).fetchall()
            else:
                rows = c.execute("SELECT user_id,username,display_name,coins,is_banned FROM users WHERE LOWER(COALESCE(username,'')) LIKE ? ORDER BY user_id LIMIT 20", ("%"+term+"%",)).fetchall()
            total = len(rows)
        else:
            total = c.execute("SELECT COUNT(*) n FROM users").fetchone()["n"]
            rows = c.execute("SELECT user_id,username,display_name,coins,is_banned FROM users ORDER BY user_id DESC LIMIT 10 OFFSET ?", (offset,)).fetchall()
    if not rows:
        return await update.effective_message.reply_text("کاربری با این مشخصات پیدا نشد.", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔎 جست‌وجو", callback_data="adm:users:search"), InlineKeyboardButton("🔙 پنل", callback_data="adm:home")]]))
    lines = ["👥 <b>فهرست کاربران</b>"]
    buttons = []
    for r in rows:
        uname = "@" + r["username"] if r["username"] else "بدون نام کاربری"
        state = "🚫 مسدود" if r["is_banned"] else "🟢 فعال"
        lines.append(f"\n<code>{r['user_id']}</code> — {html.escape(uname)}\n{html.escape(str(r['display_name'] or ''))} | {int(r['coins']):,} سکه | {state}")
        buttons.append([InlineKeyboardButton(f"مشاهده {r['user_id']}", callback_data=f"adm:user:{r['user_id']}")])
    nav = []
    if not search and offset > 0:
        nav.append(InlineKeyboardButton("⬅️ قبلی", callback_data=f"adm:users:page:{max(0,offset-10)}"))
    if not search and offset + 10 < total:
        nav.append(InlineKeyboardButton("بعدی ➡️", callback_data=f"adm:users:page:{offset+10}"))
    if nav: buttons.append(nav)
    buttons.extend([[InlineKeyboardButton("🔎 جست‌وجوی کاربر", callback_data="adm:users:search")], [InlineKeyboardButton("🔙 پنل مدیریت", callback_data="adm:home")]])
    return await update.effective_message.reply_text("\n".join(lines), parse_mode=ParseMode.HTML, reply_markup=InlineKeyboardMarkup(buttons))


async def admin_show_user(update, context, user_id):
    if not admin(update.effective_user.id):
        return
    with db() as c:
        u = c.execute("SELECT * FROM users WHERE user_id=?", (user_id,)).fetchone()
        if not u:
            return await update.effective_message.reply_text("کاربر پیدا نشد.")
        referrals = c.execute("SELECT COUNT(*) n FROM users WHERE referred_by=?", (user_id,)).fetchone()["n"]
        campaigns = c.execute("SELECT COUNT(*) n FROM campaigns WHERE user_id=?", (user_id,)).fetchone()["n"]
        channel_ads = c.execute("SELECT COUNT(*) n FROM channel_ads WHERE owner_id=?", (user_id,)).fetchone()["n"]
        purchases = c.execute("SELECT COUNT(*) n FROM purchase_requests WHERE user_id=?", (user_id,)).fetchone()["n"]
        history = c.execute("SELECT COUNT(*) n FROM coin_history WHERE user_id=?", (user_id,)).fetchone()["n"]
    username = "@" + u["username"] if u["username"] else "ثبت نشده"
    account_state = "مسدود" if u["is_banned"] else "فعال"
    body = (f"👤 <b>پروفایل مدیریتی کاربر</b>\nشناسه تلگرام: <code>{user_id}</code>\n"
        f"نام: {html.escape(u['display_name'] or '')}\nنام کاربری تلگرام: {html.escape(username)}\n"
        f"نام کاربری حساب: {html.escape(u['account_username'] or 'ثبت نشده')}\n"
        f"موجودی: <b>{int(u['coins']):,} سکه</b>\nوضعیت: <b>{account_state}</b>\n"
        f"تاریخ ثبت‌نام: {html.escape(str(u['joined_at'] or 'ثبت نشده'))}\n"
        f"دعوت‌های موفق: {int(referrals)}\nسفارش‌های تبلیغاتی: {int(campaigns)} | تبلیغات کانالی: {int(channel_ads)}\n"
        f"درخواست‌های خرید: {int(purchases)}\nتراکنش‌های کیف پول: {int(history)}")
    toggle = "رفع مسدودی" if u["is_banned"] else "مسدودسازی"
    action = "unban" if u["is_banned"] else "ban"
    return await update.effective_message.reply_text(body, parse_mode=ParseMode.HTML, reply_markup=InlineKeyboardMarkup([
        [InlineKeyboardButton("🪙 افزایش سکه", callback_data=f"adm:wallet:plus:{user_id}"), InlineKeyboardButton("➖ کاهش سکه", callback_data=f"adm:wallet:minus:{user_id}")],
        [InlineKeyboardButton(("🔓 " if action == "unban" else "🚫 ")+toggle, callback_data=f"adm:{action}:{user_id}")],
        [InlineKeyboardButton("📜 تاریخچه سکه", callback_data=f"adm:history:{user_id}")],
        [InlineKeyboardButton("🛒 درخواست‌های خرید", callback_data=f"adm:user_purchases:{user_id}"), InlineKeyboardButton("📦 سفارشات تبلیغاتی", callback_data=f"adm:user_orders:{user_id}")],
        [InlineKeyboardButton("🔙 فهرست کاربران", callback_data="adm:users:page:0"), InlineKeyboardButton("🏠 پنل", callback_data="adm:home")],
    ]))


async def admin_show_purchases(update, context, offset=0):
    if not admin(update.effective_user.id): return
    with db() as c:
        rows = c.execute("SELECT p.id,p.user_id,p.package,p.coin_amount,p.price_toman,p.status,p.created_at,u.username FROM purchase_requests p LEFT JOIN users u ON u.user_id=p.user_id ORDER BY p.id DESC LIMIT 10 OFFSET ?", (max(0,int(offset)),)).fetchall()
        total = c.execute("SELECT COUNT(*) n FROM purchase_requests").fetchone()["n"]
    if not rows:
        return await update.effective_message.reply_text("درخواستی ثبت نشده است.", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 پنل", callback_data="adm:home")]]))
    labels={"pending":"در انتظار","approved":"تأییدشده","rejected":"ردشده","cancelled":"لغوشده"}
    buttons=[]; lines=["🛒 <b>مدیریت درخواست‌های خرید</b>"]
    for r in rows:
        amt = f"{int(r['coin_amount']):,} سکه / {int(r['price_toman']):,} تومان" if r["coin_amount"] is not None and r["price_toman"] is not None else "اطلاعات مبلغ/سکه ثبت نشده"
        lines.append(f"\n#{r['id']} | کاربر <code>{r['user_id']}</code> | {html.escape('@'+r['username'] if r['username'] else 'بدون نام کاربری')}\n{amt} | {labels.get(r['status'],r['status'])}")
        buttons.append([InlineKeyboardButton(f"جزئیات درخواست #{r['id']}", callback_data=f"adm:purchase:{r['id']}")])
    nav=[]
    if offset>0: nav.append(InlineKeyboardButton("⬅️ قبلی",callback_data=f"adm:purchases:page:{max(0,offset-10)}"))
    if offset+10<total: nav.append(InlineKeyboardButton("بعدی ➡️",callback_data=f"adm:purchases:page:{offset+10}"))
    if nav: buttons.append(nav)
    buttons.append([InlineKeyboardButton("🔎 جست‌وجوی درخواست با شناسه",callback_data="adm:purchases:search")])
    buttons.append([InlineKeyboardButton("🔙 پنل مدیریت",callback_data="adm:home")])
    return await update.effective_message.reply_text("\n".join(lines),parse_mode=ParseMode.HTML,reply_markup=InlineKeyboardMarkup(buttons))


async def admin_show_orders(update, context, offset=0):
    if not admin(update.effective_user.id): return
    with db() as c:
        rows=c.execute("SELECT id,user_id,title,target,status,created_at FROM campaigns ORDER BY id DESC LIMIT 10 OFFSET ?",(max(0,int(offset)),)).fetchall()
        total=c.execute("SELECT COUNT(*) n FROM campaigns").fetchone()["n"]
    if not rows:
        return await update.effective_message.reply_text("سفارش تبلیغاتی ثبت نشده است.",reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 پنل",callback_data="adm:home")]]))
    labels={"pending":"در انتظار بررسی","approved":"تأییدشده","rejected":"ردشده","completed":"تکمیل‌شده"}
    lines=["📦 <b>مدیریت سفارش‌های تبلیغاتی</b>"]; buttons=[]
    for r in rows:
        lines.append(f"\n#{r['id']} | کاربر <code>{r['user_id']}</code>\n{html.escape(r['title'])} | {labels.get(r['status'],r['status'])}\nمقصد: {html.escape(r['target'])}")
        buttons.append([InlineKeyboardButton(f"جزئیات سفارش #{r['id']}",callback_data=f"adm:order:{r['id']}")])
    nav=[]
    if offset>0: nav.append(InlineKeyboardButton("⬅️ قبلی",callback_data=f"adm:orders:page:{max(0,offset-10)}"))
    if offset+10<total: nav.append(InlineKeyboardButton("بعدی ➡️",callback_data=f"adm:orders:page:{offset+10}"))
    if nav: buttons.append(nav)
    buttons.append([InlineKeyboardButton("🔎 جست‌وجوی سفارش با شناسه",callback_data="adm:orders:search")])
    buttons.append([InlineKeyboardButton("🔙 پنل مدیریت",callback_data="adm:home")])
    return await update.effective_message.reply_text("\n".join(lines),parse_mode=ParseMode.HTML,reply_markup=InlineKeyboardMarkup(buttons))


async def admin_show_purchase_detail(update, context, request_id):
    if not admin(update.effective_user.id):
        return
    with db() as c:
        r = c.execute(
            "SELECT p.*,u.username,u.display_name FROM purchase_requests p "
            "LEFT JOIN users u ON u.user_id=p.user_id WHERE p.id=?",
            (request_id,),
        ).fetchone()
    if not r:
        return await update.effective_message.reply_text("درخواست خرید پیدا نشد.")
    amount = (
        f"{int(r['coin_amount']):,} سکه | {int(r['price_toman']):,} تومان"
        if r['coin_amount'] is not None and r['price_toman'] is not None
        else "اطلاعات مالی مستقل ثبت نشده؛ تأیید ممکن نیست."
    )
    body = (
        f"🛒 <b>درخواست خرید #{request_id}</b>\n"
        f"نام: {html.escape(str(r['display_name'] or 'ثبت نشده'))}\n"
        f"کاربر: <code>{r['user_id']}</code>\n"
        f"نام کاربری: {html.escape('@'+r['username'] if r['username'] else 'ثبت نشده')}\n"
        f"{amount}\nوضعیت: {html.escape(r['status'])}\n"
        f"تاریخ: {html.escape(r['created_at'] or '')}\n"
        f"یادداشت: {html.escape(r['admin_note'] or 'ندارد')}"
    )
    buttons = []
    if r['status'] == 'pending':
        if r['coin_amount'] is not None and r['price_toman'] is not None:
            buttons.extend(purchase_admin_keyboard(request_id, int(r['user_id'])).inline_keyboard)
        else:
            buttons.append([styled_inline_button("💬 پاسخ به کاربر", f"purchase:reply:{request_id}", "primary")])
            buttons.append([styled_inline_button("⛔ مسدودسازی دائمی کاربر", f"ban:request:{int(r['user_id'])}", "danger")])
    buttons.append([InlineKeyboardButton("📝 ثبت یادداشت مدیریتی", callback_data=f"adm:purchase_note:{request_id}")])
    buttons.append([InlineKeyboardButton("🔙 فهرست خریدها", callback_data="adm:purchases:page:0")])
    return await update.effective_message.reply_text(
        body, parse_mode=ParseMode.HTML, reply_markup=InlineKeyboardMarkup(buttons)
    )


async def admin_show_order_detail(update, context, order_id):
    if not admin(update.effective_user.id): return
    with db() as c: r=c.execute("SELECT * FROM campaigns WHERE id=?",(order_id,)).fetchone()
    if not r: return await update.effective_message.reply_text("سفارش پیدا نشد.")
    body=f"📦 <b>سفارش تبلیغاتی #{order_id}</b>\nکاربر: <code>{r['user_id']}</code>\nعنوان: {html.escape(r['title'])}\nمقصد: {html.escape(r['target'])}\nتوضیحات: {html.escape(r['description'])}\nوضعیت: {html.escape(r['status'])}\nتاریخ: {html.escape(r['created_at'])}"
    buttons=[]
    if r['status']=='pending': buttons.append([InlineKeyboardButton("✅ تأیید",callback_data=f"camp:approve:{order_id}"),InlineKeyboardButton("❌ رد",callback_data=f"camp:reject:{order_id}")])
    elif r['status']=='approved': buttons.append([InlineKeyboardButton("🏁 ثبت تکمیل سفارش",callback_data=f"camp:complete:{order_id}")])
    buttons.append([InlineKeyboardButton("📝 ثبت توضیح مدیریتی",callback_data=f"adm:order_note:{order_id}")])
    buttons.append([InlineKeyboardButton("🔙 فهرست سفارشات",callback_data="adm:orders:page:0")])
    return await update.effective_message.reply_text(body,parse_mode=ParseMode.HTML,reply_markup=InlineKeyboardMarkup(buttons))


async def admin_show_channel_ads(update, context, offset=0):
    if not admin(update.effective_user.id): return
    with db() as c:
        rows=c.execute("SELECT id,owner_id,channel_title,budget_coins,target_members,delivered_members,status FROM channel_ads ORDER BY id DESC LIMIT 10 OFFSET ?",(max(0,int(offset)),)).fetchall()
        total=c.execute("SELECT COUNT(*) n FROM channel_ads").fetchone()["n"]
    if not rows:
        return await update.effective_message.reply_text("تبلیغ کانالی ثبت نشده است.",reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 پنل",callback_data="adm:home")]]))
    lines=["📢 <b>تبلیغات کانالی</b>"]; buttons=[]
    for r in rows:
        lines.append(f"\n#{r['id']} | مالک <code>{r['owner_id']}</code> | {html.escape(r['channel_title'])}\nوضعیت: {html.escape(r['status'])} | بودجه: {int(r['budget_coins']):,} سکه | تحویل: {int(r['delivered_members'])}/{int(r['target_members'])}")
        if r["status"]=="pending":
            buttons.append([InlineKeyboardButton(f"تأیید/رد تبلیغ #{r['id']}",callback_data=f"adm:channelad:{r['id']}")])
    nav=[]
    if offset>0: nav.append(InlineKeyboardButton("⬅️ قبلی",callback_data=f"adm:channelads:page:{max(0,offset-10)}"))
    if offset+10<total: nav.append(InlineKeyboardButton("بعدی ➡️",callback_data=f"adm:channelads:page:{offset+10}"))
    if nav: buttons.append(nav)
    buttons.append([InlineKeyboardButton("🔙 پنل مدیریت",callback_data="adm:home")])
    return await update.effective_message.reply_text("\n".join(lines),parse_mode=ParseMode.HTML,reply_markup=InlineKeyboardMarkup(buttons))


async def admin_show_audit(update, context, offset=0):
    if not admin(update.effective_user.id): return
    with db() as c:
        rows=c.execute("SELECT id,admin_id,action,details,created_at FROM admin_logs ORDER BY id DESC LIMIT 10 OFFSET ?",(max(0,int(offset)),)).fetchall()
        total=c.execute("SELECT COUNT(*) n FROM admin_logs").fetchone()["n"]
    if not rows:
        return await update.effective_message.reply_text("هنوز گزارشی از فعالیت مدیران ثبت نشده است.",reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 پنل",callback_data="adm:home")]]))
    lines=["🧾 <b>گزارش فعالیت مدیران</b>"]
    for r in rows:
        lines.append(f"\n#{r['id']} | مدیر <code>{r['admin_id']}</code> | {html.escape(r['action'])}\n{html.escape(r['details'])}\n{html.escape(r['created_at'] or '')}")
    buttons=[]; nav=[]
    if offset>0: nav.append(InlineKeyboardButton("⬅️ قبلی",callback_data=f"adm:audit:page:{max(0,offset-10)}"))
    if offset+10<total: nav.append(InlineKeyboardButton("بعدی ➡️",callback_data=f"adm:audit:page:{offset+10}"))
    if nav: buttons.append(nav)
    buttons.append([InlineKeyboardButton("🔙 پنل مدیریت",callback_data="adm:home")])
    return await update.effective_message.reply_text("\n".join(lines),parse_mode=ParseMode.HTML,reply_markup=InlineKeyboardMarkup(buttons))


async def addtask_cmd(update, context):
    if not admin(update.effective_user.id):
        return
    parts = [x.strip() for x in " ".join(context.args).split("|")]
    if len(parts) != 3 or not parts[0] or not parts[2].isdigit() or not (1 <= int(parts[2]) <= 100000):
        return await update.message.reply_text("فرمت: /addtask عنوان | https://t.me/channel | پاداش")
    parsed = urlparse(parts[1])
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        return await update.message.reply_text("لینک باید با https:// یا http:// شروع شود.")
    with db() as c:
        cur = c.execute("INSERT INTO tasks(title,url,reward) VALUES(?,?,?)", (parts[0], parts[1], int(parts[2])))
        tid = cur.lastrowid
        admin_log(c, update.effective_user.id, "add_task", f"task_id={tid}")
    await update.message.reply_text(f"✅ تسک شماره {tid} اضافه شد.")


async def deltask_cmd(update, context):
    if not admin(update.effective_user.id):
        return
    if not context.args or not context.args[0].isdigit():
        return await update.message.reply_text("فرمت: /deltask شناسه")
    tid = int(context.args[0])
    with db() as c:
        cur = c.execute("UPDATE tasks SET active=0 WHERE id=? AND active=1", (tid,))
        admin_log(c, update.effective_user.id, "deactivate_task", f"task_id={tid}")
    await update.message.reply_text("✅ تسک غیرفعال شد." if cur.rowcount else "تسک فعالی با این شناسه پیدا نشد.")


async def broadcast_cmd(update, context):
    if not admin(update.effective_user.id):
        return
    msg = " ".join(context.args).strip()
    if not msg:
        return await update.message.reply_text("فرمت: /broadcast متن")
    with db() as c:
        ids = [r["user_id"] for r in c.execute("SELECT user_id FROM users WHERE is_banned=0")]
        admin_log(c, update.effective_user.id, "broadcast", f"recipients={len(ids)}")
    ok = 0
    for uid in ids:
        if await safe_send(context, uid, msg):
            ok += 1
    await update.message.reply_text(f"ارسال انجام شد: {ok} از {len(ids)} کاربر.")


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
            InlineKeyboardButton("❌ رد", callback_data=f"camp:reject:{r['id']}"),
        ]])
        await update.message.reply_text(
            f"📣 تبلیغ #{r['id']}\nکاربر: {r['user_id']}\nعنوان: {html.escape(r['title'])}\n"
            f"مخاطب: {html.escape(r['target'])}\nتوضیحات: {html.escape(r['description'])}",
            parse_mode=ParseMode.HTML,
            reply_markup=kb,
        )

# سقف داخلی فقط برای جلوگیری از سرریز عددی و محدودیت BIGINT است؛ به کاربر نمایش داده نمی‌شود.
PURCHASE_MAX_COINS = 9_000_000_000_000_000
PURCHASE_FIXED_PRICES = {
    200: 156_000,
    500: 340_000,
    1000: 550_000,
    2000: 900_000,
    5000: 1_750_000,
}
PURCHASE_FIXED_DISCOUNTS = {200: 22, 500: 32, 1000: 45, 2000: 55, 5000: 65}
PURCHASE_STANDARD_PACKAGES = set(PURCHASE_FIXED_PRICES)
PURCHASE_SPECIAL_COINS = 5000
PURCHASE_SPECIAL_PRICE = PURCHASE_FIXED_PRICES[PURCHASE_SPECIAL_COINS]


def bulk_discount_percent(amount):
    if amount > 1000:
        return 20
    if amount > 500:
        return 10
    return 0


def calculate_coin_purchase(amount, special_offer=False, purchase_type="bulk"):
    if isinstance(amount, bool) or not isinstance(amount, int):
        raise ValueError("تعداد سکه باید عدد صحیح باشد.")
    if amount < 100 or amount > PURCHASE_MAX_COINS:
        raise ValueError("تعداد سکه خارج از محدوده مجاز است.")
    if special_offer:
        if amount != PURCHASE_SPECIAL_COINS:
            raise ValueError("بسته ویژه معتبر نیست.")
        return PURCHASE_SPECIAL_PRICE
    if purchase_type == "fixed":
        if amount not in PURCHASE_FIXED_PRICES:
            raise ValueError("بسته انتخاب‌شده معتبر نیست.")
        return PURCHASE_FIXED_PRICES[amount]
    if purchase_type != "bulk":
        raise ValueError("نوع خرید معتبر نیست.")
    discount = bulk_discount_percent(amount)
    return amount * 1000 * (100 - discount) // 100


async def create_coin_purchase_request(context, uid, amount, price, purchase_type="fixed"):
    request_id = None
    created = False
    with db() as c:
        c.execute("BEGIN IMMEDIATE")
        existing = c.execute(
            "SELECT id FROM purchase_requests WHERE user_id=? AND package=? AND coin_amount=? "
            "AND price_toman=? AND status='pending' ORDER BY id DESC LIMIT 1",
            (uid, purchase_type, amount, price),
        ).fetchone()
        if existing:
            request_id = int(existing["id"])
        else:
            cur = c.execute(
                "INSERT INTO purchase_requests(user_id,package,coin_amount,price_toman,status,created_at) "
                "VALUES(?,?,?,?,'pending',?)",
                (uid, purchase_type, amount, price, now()),
            )
            request_id = int(cur.lastrowid)
            created = True

        # A durable support conversation is attached to this exact coin purchase.
        ticket = c.execute(
            "SELECT id FROM support_tickets WHERE purchase_request_id=?",
            (request_id,),
        ).fetchone()
        if not ticket:
            stamp = now()
            c.execute(
                "INSERT INTO support_tickets(user_id,subject,status,created_at,updated_at,purchase_request_id) "
                "VALUES(?,?,'open',?,?,?)",
                (uid, f"پیگیری خرید سکه #{request_id}", stamp, stamp, request_id),
            )
        buyer = c.execute(
            "SELECT username,display_name FROM users WHERE user_id=?",
            (uid,),
        ).fetchone()

    if ADMIN_ID and created:
        username = ("@" + buyer["username"]) if buyer and buyer["username"] else "ندارد"
        display_name = (buyer["display_name"] if buyer else "") or "ثبت نشده"
        with db() as c:
            request = c.execute(
                "SELECT created_at,status FROM purchase_requests WHERE id=?",
                (request_id,),
            ).fetchone()
        if request:
            admin_text = (
                "🛒 <b>درخواست جدید خرید سکه</b>\n"
                "━━━━━━━━━━━━━━━━━━━━\n"
                "👤 <b>اطلاعات خریدار:</b>\n"
                f"نام: {html.escape(str(display_name))}\n"
                f"نام کاربری: {html.escape(username)}\n"
                f"شناسه عددی: <code>{int(uid)}</code>\n\n"
                f"🪙 تعداد سکه درخواستی: <b>{int(amount):,}</b>\n"
                f"💰 مبلغ قابل پرداخت: <b>{int(price):,} تومان</b>\n"
                f"🧾 شماره درخواست: <code>#{request_id}</code>\n"
                f"🕒 زمان ثبت: {html.escape((request['created_at'] or '').replace('T', ' ')[:19])}\n\n"
                "⏳ وضعیت: <b>در انتظار بررسی پرداخت</b>"
            )
            sent = await safe_send(
                context, ADMIN_ID, admin_text,
                parse_mode=ParseMode.HTML,
                reply_markup=purchase_admin_keyboard(request_id, uid),
            )
            if not sent:
                log.error("Purchase request #%s created but admin notification failed", request_id)
    return request_id, created


async def purchases_cmd(update, context):
    """List pending coin purchase requests for the administrator."""
    if not admin(update.effective_user.id):
        return await update.effective_message.reply_text("⛔ دسترسی ندارید.")
    with db() as c:
        rows = c.execute(
            "SELECT p.id,p.user_id,p.package,p.coin_amount,p.price_toman,p.created_at,"
            "u.username,u.display_name FROM purchase_requests p "
            "LEFT JOIN users u ON u.user_id=p.user_id "
            "WHERE p.status='pending' ORDER BY p.id ASC LIMIT 30"
        ).fetchall()
    if not rows:
        return await update.effective_message.reply_text("درخواست خریدِ در انتظار بررسی وجود ندارد.")
    for row in rows:
        username = "@" + row["username"] if row["username"] else "ثبت نشده"
        markup = purchase_admin_keyboard(int(row["id"]), int(row["user_id"]))
        amount_line = (
            f"تعداد: <b>{int(row['coin_amount']):,} سکه</b>\nمبلغ: <b>{int(row['price_toman']):,} تومان</b>\n"
            if row["coin_amount"] is not None and row["price_toman"] is not None
            else f"درخواست قدیمی: <b>{html.escape(str(row['package']))}</b>\n"
                 "⚠️ تعداد/مبلغ مستقل ثبت نشده؛ شارژ این درخواست ممکن نیست.\n"
        )
        await update.effective_message.reply_text(
            f"🛒 <b>درخواست خرید #{row['id']}</b>\n"
            f"نام: {html.escape(str(row['display_name'] or 'ثبت نشده'))}\n"
            f"کاربر: <code>{row['user_id']}</code> ({html.escape(username)})\n"
            f"{amount_line}"
            f"تاریخ: {html.escape((row['created_at'] or '')[:16].replace('T', ' '))}\n"
            "قبل از تأیید، پرداخت را خارج از ربات بررسی کن.",
            parse_mode=ParseMode.HTML,
            reply_markup=markup,
        )


# -------------------- SUPPORT TICKETS --------------------
async def support(update, context):
    await update.message.reply_text(
        "🛟 <b>مرکز پشتیبانی Member Get Pro</b>\n\n"
        "برای راهنمایی یا پیگیری مشکلات می‌تونی از راه‌های زیر استفاده کنی:\n"
        "• مشکل حساب کاربری\n• دریافت نکردن سکه یا پاداش روزانه\n"
        "• دعوت دوستان و تسک‌ها\n• پیگیری سفارش تبلیغ\n• گزارش خطا\n• پیشنهاد و انتقاد\n\n"
        "می‌توانی مستقیماً از داخل ربات پیام بدهی یا یک تیکت موضوعی ثبت کنی.\n"
        "پاسخ مدیر از طریق همین ربات ارسال می‌شود و سابقه پیام‌ها با شناسه پیگیری نگهداری خواهد شد.",
        parse_mode=ParseMode.HTML,
        reply_markup=support_inline_keyboard(),
    )


async def create_ticket_prompt(update, context):
    clear_flow(context)
    await update.effective_message.reply_text(
        "📨 <b>ثبت تیکت پشتیبانی</b>\n\nابتدا موضوع درخواستت رو انتخاب کن:",
        parse_mode=ParseMode.HTML,
        reply_markup=ticket_categories_keyboard(),
    )


TICKET_CATEGORIES = {
    "account": "مشکل حساب کاربری",
    "coins": "مشکل سکه و پاداش",
    "tasks": "دعوت دوستان و تسک‌ها",
    "orders": "سفارش تبلیغ",
    "bug": "گزارش خطا",
    "idea": "پیشنهاد و انتقاد",
}


async def save_ticket(update, context, message):
    uid = update.effective_user.id
    if len(message) < 5 or len(message) > 3000:
        await update.message.reply_text("متن تیکت باید بین ۵ تا ۳۰۰۰ نویسه باشد. دوباره ارسال کن یا /cancel بزن.")
        return
    user = update.effective_user
    with db() as c:
        cur = c.execute(
            "INSERT INTO support_tickets(user_id,subject,status,created_at,updated_at) VALUES(?,?,?,?,?)",
            (uid, context.user_data.pop("ticket_subject", "درخواست پشتیبانی"), "open", now(), now()),
        )
        ticket_id = cur.lastrowid
        c.execute(
            "INSERT INTO ticket_messages(ticket_id,sender_id,sender_role,message,created_at) VALUES(?,?,?,?,?)",
            (ticket_id, uid, "user", message, now()),
        )
    admin_text = (
        f"📨 <b>پیام جدید پشتیبانی #{ticket_id}</b>\n"
        f"موضوع: {html.escape(context.user_data.get('ticket_subject_label', 'پشتیبانی'))}\n"
        f"شناسه کاربر: <code>{uid}</code>\n"
        f"نام: {html.escape(user.full_name)}\n"
        f"نام کاربری: {html.escape('@' + user.username if user.username else 'ندارد')}\n"
        f"زمان ثبت: {html.escape(now())}\n\n"
        f"<b>متن درخواست:</b>\n{html.escape(message)}"
    )
    if ADMIN_ID:
        await safe_send(
            context, ADMIN_ID, admin_text, parse_mode=ParseMode.HTML,
            reply_markup=support_admin_keyboard(ticket_id, uid),
        )
    context.user_data.pop("ticket_subject_label", None)
    clear_flow(context)
    await update.message.reply_text(
        f"✅ تیکت شما با موفقیت ثبت شد.\nشناسه پیگیری: <code>#{ticket_id}</code>\n"
        "پاسخ پشتیبانی از طریق همین ربات برایت ارسال می‌شود. برای مشاهده وضعیت از گزینه «پیگیری تیکت‌های من» استفاده کن.",
        parse_mode=ParseMode.HTML,
        reply_markup=main_keyboard(),
    )


async def my_tickets(update, context, via_callback=False):
    uid = update.effective_user.id
    with db() as c:
        rows = c.execute(
            "SELECT id,status,created_at,updated_at FROM support_tickets WHERE user_id=? ORDER BY id DESC LIMIT 10",
            (uid,),
        ).fetchall()
    if not rows:
        msg = "هنوز تیکتی ثبت نکرده‌ای. از بخش پشتیبانی می‌توانی تیکت جدید بسازی."
        if via_callback:
            await update.callback_query.message.reply_text(msg)
        else:
            await update.effective_message.reply_text(msg)
        return
    lines = ["📂 <b>تیکت‌های شما</b>\nبرای مشاهده جزئیات روی شناسه تیکت بزن:"]
    buttons = []
    for r in rows:
        status = "باز" if r["status"] == "open" else "بسته"
        lines.append(f"#{r['id']} — {status} — {html.escape(r['created_at'][:10])}")
        buttons.append([InlineKeyboardButton(f"مشاهده تیکت #{r['id']}", callback_data=f"ticket:user:view:{r['id']}")])
    markup = InlineKeyboardMarkup(buttons)
    if via_callback:
        await update.callback_query.message.reply_text("\n".join(lines), parse_mode=ParseMode.HTML, reply_markup=markup)
    else:
        await update.effective_message.reply_text("\n".join(lines), parse_mode=ParseMode.HTML, reply_markup=markup)


async def show_ticket(update, context, ticket_id, is_admin_view=False):
    uid = update.effective_user.id
    with db() as c:
        ticket = c.execute("SELECT * FROM support_tickets WHERE id=?", (ticket_id,)).fetchone()
        if not ticket or (not is_admin_view and ticket["user_id"] != uid):
            return await update.effective_message.reply_text("این تیکت پیدا نشد یا اجازه مشاهده آن را نداری.")
        messages = c.execute(
            "SELECT sender_role,message,created_at FROM ticket_messages WHERE ticket_id=? ORDER BY id ASC",
            (ticket_id,),
        ).fetchall()
    status = "باز" if ticket["status"] == "open" else "بسته"
    purchase_ref = (
        f"\nدرخواست خرید مرتبط: <code>#{int(ticket['purchase_request_id'])}</code>"
        if ticket["purchase_request_id"] else ""
    )
    lines = [
        f"📨 <b>تیکت #{ticket_id}</b>\n"
        f"موضوع: {html.escape(ticket['subject'] or 'درخواست پشتیبانی')}"
        f"{purchase_ref}\nوضعیت: <b>{status}</b>\n"
    ]
    for item in messages[-12:]:
        role = "کاربر" if item["sender_role"] == "user" else "پشتیبانی"
        lines.append(f"<b>{role}</b> ({html.escape(item['created_at'][:16].replace('T', ' '))}):\n{html.escape(item['message'])}")
    markup = None
    if is_admin_view and admin(uid) and ticket["status"] == "open":
        if ticket["purchase_request_id"]:
            markup = purchase_admin_keyboard(
                int(ticket["purchase_request_id"]), int(ticket["user_id"])
            )
        else:
            markup = InlineKeyboardMarkup([
                [styled_inline_button("✍️ پاسخ به کاربر", f"ticket:admin:reply:{ticket_id}", "primary")],
                [InlineKeyboardButton("🔒 بستن تیکت", callback_data=f"ticket:admin:close:{ticket_id}")],
                [styled_inline_button("⛔ مسدودسازی دائمی کاربر", f"ban:request:{int(ticket['user_id'])}", "danger")],
            ])
    elif not is_admin_view and ticket["status"] == "open":
        markup = InlineKeyboardMarkup([[
            InlineKeyboardButton("✍️ ارسال پیام تکمیلی", callback_data=f"ticket:user:reply:{ticket_id}")
        ]])
    await update.effective_message.reply_text("\n\n".join(lines), parse_mode=ParseMode.HTML, reply_markup=markup)


async def tickets_cmd(update, context):
    if not admin(update.effective_user.id):
        return await update.message.reply_text("⛔ دسترسی ندارید.")
    with db() as c:
        rows = c.execute(
            "SELECT t.id,t.user_id,t.created_at,u.username,u.display_name FROM support_tickets t "
            "LEFT JOIN users u ON u.user_id=t.user_id WHERE t.status='open' ORDER BY t.id DESC LIMIT 20"
        ).fetchall()
    if not rows:
        return await update.message.reply_text("تیکت بازی وجود ندارد.")
    for r in rows:
        username = "@" + r["username"] if r["username"] else "ندارد"
        await update.message.reply_text(
            f"📨 تیکت #{r['id']}\nکاربر: {r['user_id']} ({html.escape(username)})\n"
            f"تاریخ: {html.escape(r['created_at'][:10])}",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([
                [styled_inline_button("📂 مشاهده گفت‌وگو", f"ticket:admin:view:{int(r['id'])}", "primary")],
                [styled_inline_button("💬 پاسخ به کاربر", f"ticket:admin:reply:{int(r['id'])}", "primary")],
                [styled_inline_button("⛔ مسدودسازی دائمی کاربر", f"ban:request:{int(r['user_id'])}", "danger")],
            ]),
        )


async def replyticket_cmd(update, context):
    if not admin(update.effective_user.id):
        return await update.message.reply_text("⛔ دسترسی ندارید.")
    if len(context.args) < 2 or not context.args[0].isdigit():
        return await update.message.reply_text("فرمت: /replyticket شناسه_تیکت متن پاسخ")
    ticket_id = int(context.args[0])
    message = " ".join(context.args[1:]).strip()
    if len(message) < 1 or len(message) > 3000:
        return await update.message.reply_text("متن پاسخ باید حداکثر ۳۰۰۰ نویسه باشد.")
    with db() as c:
        ticket = c.execute("SELECT user_id,status FROM support_tickets WHERE id=?", (ticket_id,)).fetchone()
        if not ticket:
            return await update.message.reply_text("تیکتی با این شناسه پیدا نشد.")
        if ticket["status"] != "open":
            return await update.message.reply_text("این تیکت بسته شده است. ابتدا وضعیت آن را بررسی کن.")
        c.execute(
            "INSERT INTO ticket_messages(ticket_id,sender_id,sender_role,message,created_at) VALUES(?,?,?,?,?)",
            (ticket_id, update.effective_user.id, "admin", message, now()),
        )
        c.execute("UPDATE support_tickets SET updated_at=? WHERE id=?", (now(), ticket_id))
        admin_log(c, update.effective_user.id, "reply_ticket", f"ticket_id={ticket_id}")
    sent = await safe_send(
        context, ticket["user_id"],
        f"📬 <b>پاسخ پشتیبانی — تیکت #{ticket_id}</b>\n\n{html.escape(message)}\n\n"
        "برای مشاهده سابقه و وضعیت، از بخش «پشتیبانی» گزینه پیگیری تیکت‌ها را انتخاب کن.",
        parse_mode=ParseMode.HTML,
    )
    await update.message.reply_text(
        "✅ پاسخ در تیکت ثبت شد و برای کاربر ارسال شد." if sent
        else "⚠️ پاسخ در دیتابیس ثبت شد، اما ارسال پیام به کاربر ناموفق بود. احتمالاً کاربر ربات را شروع نکرده یا دسترسی ربات را بسته است."
    )


async def save_ticket_reply(update, context, ticket_id, message, sender_role):
    uid = update.effective_user.id
    if not message or len(message) > 3000:
        return await update.effective_message.reply_text("پیام باید بین ۱ تا ۳۰۰۰ نویسه باشد.")
    with db() as c:
        ticket = c.execute(
            "SELECT user_id,status,purchase_request_id FROM support_tickets WHERE id=?",
            (ticket_id,),
        ).fetchone()
        if not ticket or (sender_role == "user" and int(ticket["user_id"]) != uid):
            return await update.effective_message.reply_text("تیکت پیدا نشد یا اجازه ارسال پیام نداری.")
        if sender_role == "admin" and not admin(uid):
            return await update.effective_message.reply_text("⛔ فقط مدیر اصلی می‌تواند پاسخ ارسال کند.")
        if ticket["status"] != "open":
            return await update.effective_message.reply_text("این تیکت بسته شده و امکان ارسال پیام جدید ندارد.")
        c.execute(
            "INSERT INTO ticket_messages(ticket_id,sender_id,sender_role,message,created_at) VALUES(?,?,?,?,?)",
            (ticket_id, uid, sender_role, message, now()),
        )
        c.execute("UPDATE support_tickets SET updated_at=? WHERE id=?", (now(), ticket_id))
        if sender_role == "admin":
            admin_log(c, uid, "reply_ticket", f"ticket_id={ticket_id};purchase_request_id={ticket['purchase_request_id'] or ''}")
        else:
            user_info = c.execute(
                "SELECT username,display_name FROM users WHERE user_id=?",
                (ticket["user_id"],),
            ).fetchone()

    purchase_id = int(ticket["purchase_request_id"]) if ticket["purchase_request_id"] else None
    if sender_role == "user":
        if ADMIN_ID:
            username = ("@" + user_info["username"]) if user_info and user_info["username"] else "ندارد"
            display_name = user_info["display_name"] if user_info and user_info["display_name"] else "ثبت نشده"
            admin_message = (
                f"📩 <b>پیام جدید کاربر در تیکت #{ticket_id}</b>\n"
                f"نام: {html.escape(str(display_name))}\n"
                f"نام کاربری: {html.escape(username)}\n"
                f"شناسه کاربر: <code>{int(ticket['user_id'])}</code>\n"
                + (f"شناسه درخواست خرید: <code>#{purchase_id}</code>\n" if purchase_id else "")
                + f"\n{html.escape(message)}"
            )
            await safe_send(
                context, ADMIN_ID, admin_message,
                parse_mode=ParseMode.HTML,
                reply_markup=support_admin_keyboard(ticket_id, int(ticket["user_id"]), purchase_id),
            )
        await update.effective_message.reply_text(
            "✅ پیام شما به گفت‌وگوی پشتیبانی اضافه و برای مدیر ارسال شد.",
            reply_markup=main_keyboard(),
        )
    else:
        heading = (
            f"📬 <b>پاسخ پشتیبانی — خرید سکه #{purchase_id}</b> (تیکت #{ticket_id})"
            if purchase_id else f"📬 <b>پاسخ پشتیبانی — تیکت #{ticket_id}</b>"
        )
        sent = await safe_send(
            context, int(ticket["user_id"]),
            f"{heading}\n\n{html.escape(message)}",
            parse_mode=ParseMode.HTML,
        )
        await update.effective_message.reply_text(
            "✅ پاسخ ثبت و برای کاربر ارسال شد."
            if sent else "⚠️ پاسخ ذخیره شد، اما ارسال پیام به کاربر ناموفق بود."
        )


async def closeticket_cmd(update, context, ticket_id=None):
    if not admin(update.effective_user.id):
        return await update.effective_message.reply_text("⛔ دسترسی ندارید.")
    if ticket_id is None:
        if not context.args or not context.args[0].isdigit():
            return await update.message.reply_text("فرمت: /closeticket شناسه_تیکت")
        ticket_id = int(context.args[0])
    with db() as c:
        row = c.execute("SELECT user_id FROM support_tickets WHERE id=? AND status='open'", (ticket_id,)).fetchone()
        if not row:
            return await update.effective_message.reply_text("تیکت باز با این شناسه پیدا نشد.")
        c.execute("UPDATE support_tickets SET status='closed',updated_at=? WHERE id=?", (now(), ticket_id))
        admin_log(c, update.effective_user.id, "close_ticket", f"ticket_id={ticket_id}")
    await safe_send(context, row["user_id"], f"🔒 تیکت #{ticket_id} توسط پشتیبانی بسته شد.")
    await update.effective_message.reply_text(f"✅ تیکت #{ticket_id} بسته شد.")


async def cancel_cmd(update, context):
    clear_flow(context)
    uid = update.effective_user.id
    clear_auth_session(uid)
    if not is_registered(uid):
        return await update.message.reply_text("عملیات لغو شد. برای استفاده از ربات ثبت‌نام یا ورود را کامل کن.", reply_markup=registration_keyboard())
    await update.message.reply_text("عملیات لغو شد.", reply_markup=main_keyboard())

# -------------------- MENUS --------------------
async def show_orders(update, context):
    uid = update.effective_user.id
    with db() as c:
        total = c.execute("SELECT COUNT(*) n FROM campaigns WHERE user_id=?", (uid,)).fetchone()["n"]
        pending = c.execute("SELECT COUNT(*) n FROM campaigns WHERE user_id=? AND status='pending'", (uid,)).fetchone()["n"]
        approved = c.execute("SELECT COUNT(*) n FROM campaigns WHERE user_id=? AND status='approved'", (uid,)).fetchone()["n"]
        rejected = c.execute("SELECT COUNT(*) n FROM campaigns WHERE user_id=? AND status='rejected'", (uid,)).fetchone()["n"]
        recent = c.execute("SELECT id,title,status,created_at FROM campaigns WHERE user_id=? ORDER BY id DESC LIMIT 5", (uid,)).fetchall()
    status_names = {"pending": "در انتظار بررسی", "approved": "تأیید شده", "rejected": "رد شده"}
    lines = [f"#{r['id']} — {html.escape(r['title'])} | {status_names.get(r['status'], r['status'])} | {r['created_at'][:10]}" for r in recent]
    body = "\n".join(lines) if lines else "هنوز سفارشی ثبت نکردی."
    kb = InlineKeyboardMarkup([[InlineKeyboardButton("📢 ثبت تبلیغ کانال", callback_data="channelad:new")]])
    await update.message.reply_text(
        f"📦 <b>سفارشات شما</b>\n\nکل سفارش‌ها: {total}\n⏳ در انتظار: {pending}\n"
        f"✅ تأییدشده: {approved}\n❌ ردشده: {rejected}\n\n<b>آخرین سفارش‌ها:</b>\n{body}",
        parse_mode=ParseMode.HTML,
        reply_markup=kb,
    )


async def show_coin_menu(update, context):
    await update.message.reply_text(
        "🪙 <b>مرکز دریافت سکه</b>\n\nاز چهار روش زیر سکه جمع کن:",
        parse_mode=ParseMode.HTML,
        reply_markup=coin_keyboard(),
    )


def wallet_inline_keyboard():
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("📜 تاریخچه تراکنش‌ها", callback_data="wallet:history:0"),
            InlineKeyboardButton("🎁 دعوت دوستان", callback_data="wallet:invite"),
        ],
        [
            InlineKeyboardButton("🎯 دریافت سکه", callback_data="wallet:earn"),
            InlineKeyboardButton("🔄 به‌روزرسانی", callback_data="wallet:refresh"),
        ],
        [InlineKeyboardButton("🔙 بازگشت به منوی اصلی", callback_data="wallet:back")],
    ])


async def show_wallet(update, context):
    uid = update.effective_user.id
    with db() as c:
        user = c.execute("SELECT coins FROM users WHERE user_id=?", (uid,)).fetchone()
        totals = c.execute(
            "SELECT COALESCE(SUM(CASE WHEN amount>0 THEN amount ELSE 0 END),0) AS received, "
            "COALESCE(SUM(CASE WHEN amount<0 THEN -amount ELSE 0 END),0) AS spent, "
            "COUNT(*) AS total FROM coin_history WHERE user_id=?",
            (uid,),
        ).fetchone()
    if not user:
        return await update.effective_message.reply_text("حساب کاربری پیدا نشد. ابتدا ثبت‌نام یا ورود را کامل کن.")
    balance = int(user["coins"])
    status = "عادی" if balance >= 0 else "نیازمند بررسی"
    text = (
        "🪙 <b>کیف پول Member Get Pro</b>\n"
        "━━━━━━━━━━━━━━━━━━\n"
        "گزارش واقعی موجودی و تراکنش‌های حساب شما\n\n"
        "┏ 💰 <b>موجودی فعلی</b>\n"
        f"┗ <b>{balance:,} سکه</b>\n\n"
        "┏ 📥 <b>مجموع سکه‌های دریافت‌شده</b>\n"
        f"┗ {int(totals['received']):,} سکه\n\n"
        "┏ 📤 <b>مجموع سکه‌های خرج‌شده</b>\n"
        f"┗ {int(totals['spent']):,} سکه\n\n"
        "┏ 🔄 <b>تعداد کل تراکنش‌ها</b>\n"
        f"┗ {int(totals['total']):,} تراکنش\n\n"
        "┏ 📊 <b>وضعیت کیف پول</b>\n"
        f"┗ {status}"
    )
    await update.effective_message.reply_text(
        text, parse_mode=ParseMode.HTML, reply_markup=wallet_inline_keyboard()
    )


async def wallet_history_page(update, context, page=0):
    uid = update.effective_user.id
    page = max(0, int(page))
    page_size = 10
    with db() as c:
        user = c.execute("SELECT coins FROM users WHERE user_id=?", (uid,)).fetchone()
        total_row = c.execute(
            "SELECT COUNT(*) AS total FROM coin_history WHERE user_id=?", (uid,)
        ).fetchone()
        total = int(total_row["total"] if total_row else 0)
        max_page = max(0, (total - 1) // page_size)
        page = min(page, max_page)
        rows = c.execute(
            "SELECT id,amount,reason,created_at FROM coin_history "
            "WHERE user_id=? ORDER BY id DESC LIMIT ? OFFSET ?",
            (uid, page_size, page * page_size),
        ).fetchall()
    if not user:
        return await update.effective_message.reply_text("حساب کاربری پیدا نشد.")
    lines = [
        "📜 <b>تاریخچه تراکنش‌های کیف پول</b>",
        f"موجودی فعلی: <b>{int(user['coins']):,} سکه</b>",
        f"صفحه {page + 1} از {max_page + 1} | کل تراکنش‌ها: {total}",
    ]
    if not rows:
        lines.append("\nهنوز تراکنشی برای حساب شما ثبت نشده است.")
    for item in rows:
        amount = int(item["amount"])
        icon = "📥" if amount > 0 else "📤"
        sign = "+" if amount > 0 else ""
        reason = display_coin_reason(item["reason"])
        stamp = html.escape((item["created_at"] or "ثبت نشده").replace("T", " ")[:19])
        lines.append(
            f"\n{icon} <b>#{int(item['id'])} | {sign}{amount:,} سکه</b>"
            f"\n{html.escape(reason)}\n🕒 {stamp}"
        )
    nav = []
    if page > 0:
        nav.append(InlineKeyboardButton("⬅️ صفحه قبل", callback_data=f"wallet:history:{page - 1}"))
    if (page + 1) * page_size < total:
        nav.append(InlineKeyboardButton("صفحه بعد ➡️", callback_data=f"wallet:history:{page + 1}"))
    keyboard = []
    if nav:
        keyboard.append(nav)
    keyboard.append([InlineKeyboardButton("🪙 بازگشت به کیف پول", callback_data="wallet:refresh")])
    keyboard.append([InlineKeyboardButton("🔙 منوی اصلی", callback_data="wallet:back")])
    await update.effective_message.reply_text(
        "\n".join(lines), parse_mode=ParseMode.HTML,
        reply_markup=InlineKeyboardMarkup(keyboard),
    )


async def daily_reward(update, context):
    uid = update.effective_user.id
    # Use UTC consistently with the database timestamps.
    today = datetime.now(timezone.utc).date().isoformat()
    try:
        with db() as c:
            c.execute("BEGIN IMMEDIATE")
            row = c.execute(
                "SELECT last_daily FROM users WHERE user_id=?",
                (uid,),
            ).fetchone()
            if not row:
                return await update.effective_message.reply_text(
                    "حساب کاربری پیدا نشد. ابتدا /start را بزن.",
                    reply_markup=main_keyboard(),
                )
            if row["last_daily"] == today:
                return await update.effective_message.reply_text(
                    "⏳ پاداش امروزت را قبلاً دریافت کرده‌ای. فردا دوباره سر بزن!",
                    reply_markup=coin_keyboard(),
                )
            c.execute(
                "UPDATE users SET last_daily=? WHERE user_id=? AND (last_daily IS NULL OR last_daily<>?)",
                (today, uid, today),
            )
            if c.execute("SELECT changes()").fetchone()[0] != 1:
                return await update.effective_message.reply_text(
                    "⏳ پاداش امروز قبلاً ثبت شده است.",
                    reply_markup=coin_keyboard(),
                )
            balance = add_coins(c, uid, DAILY_REWARD, "پاداش روزانه", event_key=f"daily:{uid}:{today}")
    except Exception:
        log.exception("Daily reward failed for user %s", uid)
        return await update.effective_message.reply_text(
            "⚠️ ثبت پاداش انجام نشد. موجودی تغییر نکرده؛ کمی بعد دوباره تلاش کن.",
            reply_markup=coin_keyboard(),
        )

    await update.effective_message.reply_text(
        f"🎁 {DAILY_REWARD} سکه به‌صورت موفق به حسابت اضافه شد!\n"
        f"موجودی جدید: {balance} 🪙",
        reply_markup=coin_keyboard(),
    )


async def coin_history_menu(update, context):
    await wallet_history_page(update, context, 0)


async def my_purchase_requests(update, context):
    uid = update.effective_user.id
    with db() as c:
        rows = c.execute(
            "SELECT id, package, coin_amount, price_toman, status, created_at, admin_note FROM purchase_requests "
            "WHERE user_id=? ORDER BY id DESC LIMIT 10",
            (uid,),
        ).fetchall()
    if not rows:
        return await update.effective_message.reply_text(
            "هنوز درخواست خریدی ثبت نکرده‌ای.",
            reply_markup=coin_keyboard(),
        )
    labels = {
        "pending": "در انتظار هماهنگی/بررسی",
        "approved": "تأیید و شارژ شده",
        "rejected": "رد شده",
        "cancelled": "لغوشده",
    }
    lines = ["🧾 <b>درخواست‌های خرید شما</b>"]
    cancel_buttons = []
    for row in rows:
        amount_label = (
            f"{int(row['coin_amount']):,} سکه — {int(row['price_toman']):,} تومان"
            if row["coin_amount"] is not None and row["price_toman"] is not None
            else f"درخواست قدیمی ({html.escape(str(row['package']))}) — مبلغ ثبت نشده"
        )
        discount_label = ""
        if row["coin_amount"] is not None and row["price_toman"] is not None:
            if row["package"] == "fixed" and int(row["coin_amount"]) in PURCHASE_FIXED_DISCOUNTS:
                discount_label = f"\nتخفیف: {PURCHASE_FIXED_DISCOUNTS[int(row['coin_amount'])]}٪"
            elif row["package"] == "bulk":
                discount_label = f"\nتخفیف خرید عمده: {bulk_discount_percent(int(row['coin_amount']))}٪"
        line = (
            f"\n#{row['id']} — {amount_label}{discount_label}"
            f"\nوضعیت: {labels.get(row['status'], row['status'])}"
            f" | تاریخ: {html.escape((row['created_at'] or '')[:10])}"
        )
        if row["admin_note"]:
            line += f"\nتوضیح: {html.escape(row['admin_note'][:250])}"
        lines.append(line)
        if row["status"] == "pending":
            cancel_buttons.append([InlineKeyboardButton(
                f"لغو درخواست #{row['id']}", callback_data=f"purchase:cancel:{row['id']}"
            )])
    if cancel_buttons:
        cancel_buttons.append([InlineKeyboardButton("🧾 به‌روزرسانی درخواست‌ها", callback_data="purchase:mine")])
    await update.effective_message.reply_text(
        "\n".join(lines),
        parse_mode=ParseMode.HTML,
        reply_markup=InlineKeyboardMarkup(cancel_buttons) if cancel_buttons else coin_keyboard(),
    )


async def earn_menu(update, context):
    uid = update.effective_user.id
    await reconcile_user_ad_memberships(context.bot, uid)
    today = datetime.now(timezone.utc).date().isoformat()
    with db() as c:
        done_today = c.execute(
            "SELECT COUNT(*) n FROM channel_ad_completions WHERE user_id=? AND completed_at LIKE ?",
            (uid, today + "%"),
        ).fetchone()["n"]
        state = _load_user_ad_state(c, uid)
        debt_channels = sum(1 for v in state.values() if int(v.get("debt", 0) or 0) > 0)
        auto_enabled = _ad_auto_enabled(c, uid)
        old_tasks = c.execute("SELECT * FROM tasks WHERE active=1 ORDER BY id DESC LIMIT 10").fetchall()
    remaining = max(0, 30 - int(done_today or 0))
    progress = int(done_today or 0) * 100 // 30
    await update.effective_message.reply_text(
        f"🎯 <b>مرکز دریافت سکه از عضویت کانال‌ها</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"🪙 پاداش هر عضویت تأییدشده: <b>۱ سکه</b>\n"
        f"📅 سهمیه روزانه: <b>۳۰ عضویت</b>\n\n"
        f"✅ دریافت‌شده امروز: <b>{done_today}/۳۰</b>\n"
        f"🎯 باقی‌مانده سهمیه: <b>{remaining}</b>\n"
        f"📊 پیشرفت سهمیه: <b>{progress}٪</b>\n"
        f"🔁 دریافت خودکار: <b>{'فعال' if auto_enabled else 'غیرفعال'}</b>\n"
        f"⚠️ کانال‌های دارای وضعیت مالی نیازمند بررسی: <b>{debt_channels}</b>\n\n"
        "عضویت کاملاً اختیاری است. ابتدا کانال را باز کن و در صورت تمایل عضو شو؛ سکه فقط پس از تأیید مستقیم تلگرام ثبت می‌شود.\n"
        "با ورود دوباره به این بخش، عضویت کانال‌هایی که قبلاً برایشان پاداش گرفته‌ای نیز بررسی می‌شود.",
        parse_mode=ParseMode.HTML,
        reply_markup=InlineKeyboardMarkup([
            [InlineKeyboardButton("⚡ شروع دریافت خودکار سکه‌ها" if not auto_enabled else "⚡ ادامه دریافت خودکار سکه‌ها", callback_data="ad:auto:on")],
            [InlineKeyboardButton("⏹ توقف دریافت خودکار", callback_data="ad:auto:off")],
            [InlineKeyboardButton("🔎 نمایش کانال بعدی", callback_data="ad:next")],
        ]),
    )
    if old_tasks:
        await update.effective_message.reply_text(
            "تسک‌های عمومی قدیمی نیز در دسترس‌اند؛ تکمیل آن‌ها طبق اعلام کاربر ثبت می‌شود.",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("مشاهده تسک‌های عمومی", callback_data="task:list")]]),
        )


async def show_next_ad(update, context, via_callback=False):
    uid = update.effective_user.id
    await reconcile_user_ad_memberships(context.bot, uid)
    with db() as c:
        completed_ids = c.execute("SELECT id FROM channel_ads WHERE status='completed' ORDER BY id DESC LIMIT 100").fetchall()
    for completed in completed_ids:
        await finish_channel_ad_if_ready(context.bot, int(completed["id"]))
    today = datetime.now(timezone.utc).date().isoformat()
    with db() as c:
        count = c.execute(
            "SELECT COUNT(*) n FROM channel_ad_completions WHERE user_id=? AND completed_at LIKE ?",
            (uid, today + "%"),
        ).fetchone()["n"]
        state = _load_user_ad_state(c, uid)
        has_debt = any(int(v.get("debt", 0) or 0) > 0 for v in state.values())
        if has_debt:
            msg = "⚠️ تا تعیین وضعیت پاداش قبلی، دریافت سکه جدید متوقف است. اگر دوباره عضو کانال قبلی شوی، وضعیت آن دوباره بررسی می‌شود."
            if via_callback:
                return await update.callback_query.message.reply_text(msg)
            return await update.effective_message.reply_text(msg)
        if count >= 30:
            msg = "⏳ سهمیه امروزت تکمیل شده است. فردا دوباره می‌توانی تا ۳۰ سکه از عضویت‌های تأییدشده بگیری."
            if via_callback:
                return await update.callback_query.message.reply_text(msg)
            return await update.effective_message.reply_text(msg)
        ad = c.execute(
            "SELECT ca.* FROM channel_ads ca WHERE ca.status='approved' AND ca.delivered_members<ca.target_members AND ca.owner_id<>? "
            "AND NOT EXISTS (SELECT 1 FROM channel_ad_completions cc JOIN channel_ads old ON old.id=cc.ad_id "
            "WHERE cc.user_id=? AND old.channel_id=ca.channel_id) ORDER BY ca.id ASC LIMIT 1",
            (uid, uid),
        ).fetchone()
    if not ad:
        msg = "فعلاً تبلیغ فعال و واجد شرایطی وجود ندارد. بعداً دوباره امتحان کن."
        if via_callback:
            return await update.callback_query.message.reply_text(msg)
        return await update.effective_message.reply_text(msg)
    title = html.escape(ad["channel_title"])
    caption = (
        f"📣 <b>کانال پیشنهادی</b>\n\n<b>{title}</b>\n"
        "اگر به محتوای این کانال علاقه داری، با دکمه زیر آن را باز کن. پس از عضویت، دکمه بررسی را بزن تا عضویت از طرف تلگرام تأیید شود.\n\n"
        "عضویت اختیاری است؛ اگر علاقه نداری، کانال را رد کن."
    )
    markup = InlineKeyboardMarkup([
        [InlineKeyboardButton("🔵 ورود به کانال", url=f"https://t.me/{ad['channel_username']}")],
        [InlineKeyboardButton("✅ بررسی عضویت و دریافت ۱ سکه", callback_data=f"ad:verify:{ad['id']}")],
        [InlineKeyboardButton("⏭ رد کردن", callback_data="ad:next")],
    ])
    if ad["photo_file_id"]:
        await context.bot.send_photo(uid, photo=ad["photo_file_id"], caption=caption, parse_mode=ParseMode.HTML, reply_markup=markup)
    else:
        await context.bot.send_message(uid, text=caption, parse_mode=ParseMode.HTML, reply_markup=markup)


async def begin_channel_ad(update, context):
    set_flow(context, "ad_channel")
    await update.callback_query.message.reply_text(
        "📢 <b>ثبت کانال برای تبلیغ</b>\n\nآیدی عمومی کانال را بفرست؛ مثل <code>@MyChannel</code>.\n"
        "برای بررسی عضویت و نمایش مشخصات کانال، ابتدا ربات را در کانالت مدیر کن.\n"
        "حداقل بودجه ۱۰۰ سکه است و هر ۲ سکه برای حداکثر یک عضوِ تأییدشده مصرف می‌شود.\n"
        "برای لغو /cancel را بفرست.", parse_mode=ParseMode.HTML,
    )


async def verify_channel_ad_setup(update, context, value):
    username = value.strip()
    m = re.fullmatch(r"(?:https?://)?t\.me/([A-Za-z0-9_]{5,})/?|@([A-Za-z0-9_]{5,})", username)
    if not m:
        await update.message.reply_text("آیدی معتبر بفرست؛ مثل @MyChannel یا https://t.me/MyChannel")
        return
    channel_username = m.group(1) or m.group(2)
    try:
        chat = await context.bot.get_chat("@" + channel_username)
        me = await context.bot.get_me()
        bot_member = await context.bot.get_chat_member(chat.id, me.id)
    except Exception:
        await update.message.reply_text("کانال پیدا نشد یا دسترسی لازم وجود ندارد. آیدی را بررسی کن و مطمئن شو ربات مدیر کانال است.")
        return
    if chat.type != "channel" or not getattr(chat, "username", None):
        await update.message.reply_text(
            "⛔ فقط کانال عمومی قابل ثبت است. کانال خصوصی یا کانالی که آیدی عمومی ندارد پذیرفته نمی‌شود."
        )
        return
    if bot_member.status not in ("administrator", "creator"):
        await update.message.reply_text(
            "⛔ ثبت تبلیغ انجام نشد. برای ثبت کانال، ابتدا ربات را در همان کانال عمومی مدیر کن؛ "
            "تا وقتی مدیرشدن ربات از طرف تلگرام تأیید نشود، هیچ اطلاعاتی از تبلیغ ثبت و هیچ سکه‌ای کسر نمی‌شود."
        )
        return
    photo_id = chat.photo.big_file_id if getattr(chat, "photo", None) else None
    context.user_data["ad_channel"] = {
        "id": chat.id, "username": channel_username,
        "title": chat.title or channel_username, "photo": photo_id,
    }
    set_flow(context, "ad_budget")
    await update.message.reply_text(
        f"کانال شناسایی شد: {chat.title or channel_username}\nحالا بودجه سکه را بفرست (حداقل ۱۰۰).\n"
        "مثال: ۱۲۰ سکه = حداکثر ۶۰ عضویت تأییدشده."
    )


async def submit_channel_ad(update, context, budget_text):
    if not budget_text.isdigit():
        return await update.message.reply_text("بودجه را فقط با عدد بفرست؛ حداقل ۱۰۰ سکه.")
    budget = int(budget_text)
    if budget < 100:
        return await update.message.reply_text("⛔ حداقل بودجه ثبت تبلیغ ۱۰۰ سکه است.")
    channel = context.user_data.get("ad_channel")
    if not channel:
        clear_flow(context)
        return await update.message.reply_text("اطلاعات کانال از بین رفته؛ دوباره ثبت تبلیغ را شروع کن.")

    # بررسی مجدد در لحظه ثبت نهایی؛ اگر دسترسی مدیر لغو شده باشد، سکه‌ای کسر نمی‌شود.
    try:
        live_chat = await context.bot.get_chat(channel["id"])
        me = await context.bot.get_me()
        live_bot_member = await context.bot.get_chat_member(live_chat.id, me.id)
    except Exception:
        return await update.message.reply_text(
            "⛔ نتوانستم مدیر بودن ربات را دوباره از تلگرام تأیید کنم. "
            "هیچ سکه‌ای کسر نشده است. دسترسی ربات و عمومی بودن کانال را بررسی و دوباره تلاش کن."
        )

    if (
        live_chat.type != "channel"
        or not getattr(live_chat, "username", None)
        or live_bot_member.status not in ("administrator", "creator")
    ):
        clear_flow(context)
        return await update.message.reply_text(
            "⛔ ثبت متوقف شد؛ کانال باید عمومی باشد و ربات هنگام ثبت نهایی نیز مدیر آن باشد. "
            "هیچ سکه‌ای کسر نشده است."
        )

    channel["id"] = live_chat.id
    channel["username"] = live_chat.username
    channel["title"] = live_chat.title or live_chat.username
    channel["photo"] = live_chat.photo.big_file_id if getattr(live_chat, "photo", None) else None

    with db() as c:
        c.execute("BEGIN IMMEDIATE")
        reservation_event_key = f"channel-ad-reserve:{update.effective_user.id}:{update.update_id}"
        reservation_marker = f"[رویداد:{reservation_event_key}]"
        prior_reservation = c.execute(
            "SELECT 1 FROM coin_history WHERE user_id=? AND POSITION(? IN reason)>0 LIMIT 1",
            (update.effective_user.id, reservation_marker),
        ).fetchone()
        if prior_reservation:
            return await update.message.reply_text("این درخواست قبلاً پردازش شده است؛ کسر سکه تکرار نشد.")
        user = c.execute("SELECT coins FROM users WHERE user_id=?", (update.effective_user.id,)).fetchone()
        if not user or user["coins"] < budget:
            return await update.message.reply_text(f"سکه کافی نیست. موجودی شما: {user['coins'] if user else 0}؛ بودجه درخواستی: {budget}.")
        target = budget // 2
        charge = target * 2
        cur = c.execute(
            "INSERT INTO channel_ads(owner_id,channel_id,channel_username,channel_title,photo_file_id,budget_coins,target_members,created_at) "
            "VALUES(?,?,?,?,?,?,?,?)",
            (update.effective_user.id, channel["id"], channel["username"], channel["title"], channel["photo"], charge, target, now()),
        )
        ad_id = cur.lastrowid
        add_coins(c, update.effective_user.id, -charge, "رزرو بودجه تبلیغ کانال", event_key=reservation_event_key)
        balance = c.execute("SELECT coins FROM users WHERE user_id=?", (update.effective_user.id,)).fetchone()["coins"]
    clear_flow(context)
    if ADMIN_ID:
        await safe_send(context, ADMIN_ID,
            f"📣 تبلیغ کانال جدید #{ad_id}\nمالک: {update.effective_user.id}\nکانال: @{channel['username']}\n"
            f"بودجه رزروشده: {charge} سکه\nهدف: {target} عضویت\nبرای بررسی از دکمه‌ها استفاده کن.",
            reply_markup=InlineKeyboardMarkup([[
                InlineKeyboardButton("✅ تأیید", callback_data=f"adadmin:approve:{ad_id}"),
                InlineKeyboardButton("❌ رد و بازپرداخت", callback_data=f"adadmin:reject:{ad_id}"),
            ]]))
    await update.message.reply_text(
        f"✅ درخواست تبلیغ #{ad_id} ثبت شد و در انتظار بررسی مدیر است.\n"
        f"بودجه رزروشده: {charge} سکه | حداکثر عضو: {target}\nموجودی باقی‌مانده: {balance} سکه",
        reply_markup=main_keyboard(),
    )


async def earn_legacy_tasks(update, context):
    with db() as c:
        tasks = c.execute("SELECT * FROM tasks WHERE active=1 ORDER BY id DESC").fetchall()
    if not tasks:
        return await update.effective_message.reply_text("تسک عمومی فعالی وجود ندارد.")
    for t in tasks:
        kb = InlineKeyboardMarkup([[
            InlineKeyboardButton("🔗 مشاهده تسک", url=t["url"]),
            InlineKeyboardButton("✅ انجام دادم", callback_data=f"task:claim:{t['id']}")
        ]])
        await update.effective_message.reply_text(
            f"🎯 <b>{html.escape(t['title'])}</b>\nپاداش: {t['reward']} سکه\n"
            "این تسک عمومی است و تکمیل آن طبق اعلام کاربر ثبت می‌شود.",
            parse_mode=ParseMode.HTML, reply_markup=kb)


async def invite_menu(update, context):
    me = await context.bot.get_me()
    link = f"https://t.me/{me.username}?start=ref_{update.effective_user.id}"
    with db() as c:
        n = c.execute("SELECT COUNT(*) n FROM users WHERE referred_by=?", (update.effective_user.id,)).fetchone()["n"]
    await update.message.reply_text(
        f"👥 <b>دعوت دوستان</b>\n\nبا لینک اختصاصی زیر دوستات رو دعوت کن.\n"
        f"به‌ازای هر عضو جدیدی که از طریق لینک معتبر وارد شود، {REFERRAL_REWARD} سکه می‌گیری.\n\n"
        f"<code>{html.escape(link)}</code>\n\nدعوت‌های موفق: {n}",
        parse_mode=ParseMode.HTML,
        reply_markup=InlineKeyboardMarkup([[
            InlineKeyboardButton("📤 اشتراک‌گذاری لینک", url=f"https://t.me/share/url?url={link}")
        ]]),
    )


async def buy_menu(update, context):
    message = update.effective_message
    await message.reply_text(
        "🛒 <b>فروشگاه سکه | Member Get Pro</b>\n\n"
        "هر سکه در قیمت‌گذاری پایه ۱٬۰۰۰ تومان محاسبه شده و تخفیف هر بسته جداگانه مشخص است. "
        "برای ثبت درخواست، دکمه همان کادر را انتخاب کن.\n"
        "🔒 پرداخت داخل ربات انجام نمی‌شود؛ پس از هماهنگی با پشتیبانی و تأیید دستی مدیر، سکه‌ها شارژ می‌شوند.",
        parse_mode=ParseMode.HTML, disable_web_page_preview=True,
    )

    cards = [
        (200, "🪙 بسته ۲۰۰ سکه", 200_000, 22, 156_000, "buy:200"),
        (500, "💎 بسته ۵۰۰ سکه", 500_000, 32, 340_000, "buy:500"),
        (1000, "👑 بسته ۱٬۰۰۰ سکه", 1_000_000, 45, 550_000, "buy:1000"),
        (2000, "🔥 بسته ۲٬۰۰۰ سکه | پرفروش‌ترین", 2_000_000, 55, 900_000, "buy:2000"),
        (5000, "🌟 پیشنهاد ویژه | بسته ۵٬۰۰۰ سکه", 5_000_000, 65, 1_750_000, "buy:5000"),
    ]
    for amount, title, original, discount, final_price, callback in cards:
        await message.reply_text(
            f"<b>{title}</b>\n"
            f"تعداد: <b>{amount:,} سکه</b>\n"
            f"قیمت اصلی: <s><i>{original:,} تومان</i></s>\n"
            f"🔴 تخفیف: <b>{discount}٪</b>\n"
            f"💰 قیمت نهایی: <b>{final_price:,} تومان</b>",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([[
                InlineKeyboardButton("🛍 درخواست خرید این بسته", callback_data=callback)
            ]]),
        )

    await message.reply_text(
        "🧮 <b>خرید عمده با تعداد دلخواه</b>\n"
        "حداقل سفارش: <b>۱۰۰ سکه</b>\n"
        "• از ۱۰۰ تا ۵۰۰ سکه: بدون تخفیف\n"
        "• بیشتر از ۵۰۰ تا ۱٬۰۰۰ سکه: ۱۰٪ تخفیف\n"
        "• بیشتر از ۱٬۰۰۰ سکه: ۲۰٪ تخفیف\n\n"
        "تعداد دلخواهت را وارد کن؛ مبلغ نهایی به‌صورت خودکار و دقیق محاسبه می‌شود.",
        parse_mode=ParseMode.HTML,
        reply_markup=InlineKeyboardMarkup([[
            InlineKeyboardButton("🧮 ثبت سفارش عمده", callback_data="buy:custom")
        ]]),
    )
    await message.reply_text(
        "🧾 برای پیگیری درخواست‌های قبلی یا ارتباط با پشتیبانی از گزینه‌های زیر استفاده کن.",
        reply_markup=InlineKeyboardMarkup([
            [InlineKeyboardButton("🧾 درخواست‌های خرید من", callback_data="purchase:mine")],
            [InlineKeyboardButton("☎️ پیام به پشتیبانی", url=SUPPORT_URL)],
        ]),
    )


async def about(update, context):
    await update.effective_message.reply_text(
        "ℹ️ <b>درباره Member Get Pro</b>\n\n"
        "Member Get Pro برای فعالیت اختیاری کاربران و جمع‌آوری سکه طراحی شده است؛ "
        "می‌توانی پاداش‌ها و تسک‌ها را انجام بدهی، دوستانت را دعوت کنی، "
        "سفارش تبلیغ کانال ثبت کنی و از طریق ربات با پشتیبانی در ارتباط باشی.\n\n"
        "<b>✨ امکانات فعال</b>\n"
        "🎁 پاداش روزانه: ۵ سکه، یک‌بار در هر روز UTC\n"
        "🎯 تسک‌های عمومی فعال: دریافت پاداش طبق مقدار تعیین‌شده برای هر تسک؛ "
        "ثبت تکمیل این تسک‌ها بر اساس اعلام کاربر است.\n"
        "📣 تبلیغات کانال: مشاهده کانال‌های ثبت‌شده و دریافت ۱ سکه پس از تأیید عضویت توسط تلگرام؛ "
        "سقف این روش ۳۰ عضویت تأییدشده در روز است.\n"
        "👥 دعوت دوست جدید معتبر: ۱۰ سکه برای معرف\n"
        "👤 مشاهده پروفایل و موجودی، به‌همراه 📜 تاریخچه تراکنش‌های سکه\n"
        "📢 ثبت سفارش تبلیغ کانال و مشاهده وضعیت آن در پروفایل\n"
        "🛟 ثبت و پیگیری تیکت و دریافت پاسخ پشتیبانی\n\n"
        "<b>📢 شرایط تبلیغ کانال</b>\n"
        "حداقل بودجه ثبت تبلیغ ۱۰۰ سکه است؛ هر ۲ سکه، بودجه حداکثر یک عضویت تأییدشده را پوشش می‌دهد. "
        "کانال باید عمومی باشد و ربات هنگام ثبت سفارش مدیر آن باشد. "
        "سفارش ابتدا برای بررسی مدیر ارسال می‌شود. تعداد عضو، بازدید یا نتیجه تبلیغ تضمین نمی‌شود.\n\n"
        "<b>🛒 فروشگاه خرید سکه و قیمت‌های فعلی</b>\n"
        "مبنای قیمت‌گذاری هر سکه ۱٬۰۰۰ تومان است؛ قیمت نهایی بسته‌ها با تخفیف ویژه محاسبه می‌شود:\n"
        "• ۲۰۰ سکه: قیمت اصلی ۲۰۰٬۰۰۰، تخفیف ۲۲٪، نهایی ۱۵۶٬۰۰۰ تومان\n"
        "• ۵۰۰ سکه: قیمت اصلی ۵۰۰٬۰۰۰، تخفیف ۳۲٪، نهایی ۳۴۰٬۰۰۰ تومان\n"
        "• ۱٬۰۰۰ سکه: قیمت اصلی ۱٬۰۰۰٬۰۰۰، تخفیف ۴۵٪، نهایی ۵۵۰٬۰۰۰ تومان\n"
        "• ۲٬۰۰۰ سکه: قیمت اصلی ۲٬۰۰۰٬۰۰۰، تخفیف ۵۵٪، نهایی ۹۰۰٬۰۰۰ تومان\n"
        "• ۵٬۰۰۰ سکه: قیمت اصلی ۵٬۰۰۰٬۰۰۰، تخفیف ۶۵٪، نهایی ۱٬۷۵۰٬۰۰۰ تومان\n"
        "خرید عمده از حداقل ۱۰۰ سکه امکان‌پذیر است: تا ۵۰۰ بدون تخفیف، بیشتر از ۵۰۰ تا ۱٬۰۰۰ با ۱۰٪ و بیشتر از ۱٬۰۰۰ با ۲۰٪ تخفیف.\n"
        "درگاه پرداخت آنلاین و شارژ خودکار فعال نیست؛ درخواست برای پشتیبانی ارسال می‌شود و فقط پس از بررسی پرداخت و تأیید مدیر، سکه به حساب اضافه خواهد شد.\n\n"
        "<b>🔐 امنیت حساب</b>\n"
        "رمز عبور حساب، کد ورود تلگرام و اطلاعات حساس خود را در اختیار هیچ‌کس قرار نده. "
        "برای دریافت پشتیبانی فقط از راه ارتباطی رسمی زیر استفاده کن.",
        parse_mode=ParseMode.HTML,
        reply_markup=InlineKeyboardMarkup([
            [InlineKeyboardButton("☎️ ارتباط با پشتیبانی", url=SUPPORT_URL)],
            [InlineKeyboardButton("🪙 روش‌های دریافت سکه", callback_data="about:coins")],
            [InlineKeyboardButton("📚 راهنمای سریع و سوالات پرتکرار", callback_data="about:faq")],
        ]),
        disable_web_page_preview=True,
    )


async def faq(update, context):
    text = (
        "📚 <b>راهنمای سریع و سوالات پرتکرار</b>\n\n"
        "<b>🎁 پاداش روزانه چطور دریافت می‌شود؟</b>\nاز منوی «دریافت سکه» گزینه «پاداش روزانه» را بزن. هر روز یک بار امکان دریافت پاداش وجود دارد.\n\n"
        "<b>🎯 چطور از تسک‌ها سکه بگیرم؟</b>\nتسک را باز کن و پس از انجام، «انجام دادم» را بزن. در نسخه فعلی اعلام کاربر ثبت می‌شود و عضویت کانال خودکار بررسی نمی‌شود.\n\n"
        "<b>👥 پاداش دعوت دوستان چقدر است؟</b>\nبا ورود کاربر جدید از لینک اختصاصی معتبر، معرف ۱۰ سکه دریافت می‌کند. هر حساب فقط هنگام ثبت‌نام یک معرف دارد.\n\n"
        "<b>📢 چطور سفارش تبلیغ را پیگیری کنم؟</b>\nاز منوی «سفارشات» وضعیت و شناسه سفارش‌های خود را مشاهده کن.\n\n"
        "<b>🛒 قیمت خرید سکه چطور محاسبه می‌شود؟</b>\nبسته‌های ثابت با تخفیف مشخص در فروشگاه نمایش داده می‌شوند. خرید عمده از ۱۰۰ سکه شروع می‌شود؛ تا ۵۰۰ بدون تخفیف، بیشتر از ۵۰۰ تا ۱٬۰۰۰ با ۱۰٪ و بیشتر از ۱٬۰۰۰ با ۲۰٪ تخفیف. پرداخت خودکار فعال نیست و شارژ فقط پس از تأیید دستی انجام می‌شود.\n\n"
        "<b>📨 چطور با پشتیبانی ارتباط بگیرم؟</b>\nاز مرکز پشتیبانی تیکت ثبت کن یا از لینک چت مستقیم استفاده کن."
    )
    await update.effective_message.reply_text(text, parse_mode=ParseMode.HTML)

# -------------------- CALLBACKS --------------------
async def callback_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    data = q.data or ""
    uid = q.from_user.id

    if not admin(uid):
        blocked = get_user(uid)
        if blocked and int(blocked["is_banned"] or 0) == 1:
            return await q.message.reply_text("⛔ دسترسی شما به ربات مسدود شده است.")

    # Only registration/login callbacks are available before authentication.
    if not admin(uid) and not is_registered(uid) and data not in ("reg:start", "auth:signup", "auth:login"):
        return await q.message.reply_text(
            "🔐 ابتدا ثبت‌نام یا ورود را کامل کن.",
            reply_markup=registration_keyboard(),
        )

    if data == "reg:start" or data == "auth:signup":
        return await begin_auth_from_callback(update, context, "signup")
    if data == "auth:login":
        return await begin_auth_from_callback(update, context, "login")

    # Permanent block from purchase/support cards: require a second confirmation.
    if data.startswith("ban:"):
        if not admin(uid):
            return await q.message.reply_text("⛔ فقط مدیر اصلی می‌تواند کاربر را مسدود کند.")
        parts = data.split(":")
        if len(parts) != 3 or parts[1] not in {"request", "confirm", "cancel"} or not parts[2].isdigit():
            return await q.message.reply_text("درخواست مسدودسازی نامعتبر است.")
        target = int(parts[2])
        if target == ADMIN_ID:
            return await q.message.reply_text("⛔ مدیر اصلی قابل مسدودسازی نیست.")
        if parts[1] == "request":
            with db() as c:
                target_row = c.execute(
                    "SELECT user_id,is_banned FROM users WHERE user_id=?", (target,)
                ).fetchone()
            if not target_row:
                return await q.message.reply_text("کاربر در پایگاه داده پیدا نشد.")
            if int(target_row["is_banned"] or 0) == 1:
                return await q.message.reply_text("این کاربر از قبل مسدود است.")
            return await q.message.reply_text(
                f"⚠️ <b>تأیید دوم مسدودسازی دائمی</b>\n"
                f"شناسه کاربر: <code>{target}</code>\n"
                "با تأیید، دسترسی کاربر به تمام امکانات ربات قطع می‌شود؛ موجودی و سوابق مالی حذف نخواهند شد.",
                parse_mode=ParseMode.HTML,
                reply_markup=InlineKeyboardMarkup([[
                    styled_inline_button("⛔ بله، مسدودسازی دائمی", f"ban:confirm:{target}", "danger"),
                    InlineKeyboardButton("انصراف", callback_data=f"ban:cancel:{target}"),
                ]]),
            )
        if parts[1] == "cancel":
            return await q.message.reply_text("عملیات مسدودسازی لغو شد.")
        with db() as c:
            c.execute("BEGIN IMMEDIATE")
            target_row = c.execute(
                "SELECT user_id,is_banned FROM users WHERE user_id=? FOR UPDATE", (target,)
            ).fetchone()
            if not target_row:
                return await q.message.reply_text("کاربر پیدا نشد.")
            if int(target_row["is_banned"] or 0) == 1:
                return await q.message.reply_text("این کاربر قبلاً مسدود شده است.")
            c.execute("UPDATE users SET is_banned=1 WHERE user_id=?", (target,))
            admin_log(c, uid, "user_ban_from_support", f"user_id={target}")
        await safe_send(context, target, "⛔ دسترسی شما به Member Get Pro توسط مدیر اصلی مسدود شده است.")
        try:
            await q.edit_message_reply_markup(reply_markup=None)
        except Exception:
            pass
        return await q.message.reply_text(
            f"✅ کاربر <code>{target}</code> به‌صورت دائمی مسدود شد. موجودی و سوابق مالی حفظ شدند.",
            parse_mode=ParseMode.HTML,
        )

    # All administrative callbacks are re-authorized against the Telegram sender.
    if data.startswith("adm:"):
        if not admin(uid):
            return await q.message.reply_text("⛔ دسترسی ندارید.")
        parts = data.split(":")
        if data == "adm:home":
            return await q.message.reply_text("👑 پنل مدیریت", reply_markup=admin_panel_keyboard())
        if data == "adm:users:search":
            set_flow(context, "admin_user_search")
            return await q.message.reply_text("شناسه عددی تلگرام یا نام کاربری را ارسال کن. برای لغو /cancel را بفرست.")
        if data == "adm:purchases:search":
            set_flow(context, "admin_purchase_search")
            return await q.message.reply_text("شناسه عددی درخواست خرید را ارسال کن. برای لغو /cancel را بفرست.")
        if data == "adm:orders:search":
            set_flow(context, "admin_order_search")
            return await q.message.reply_text("شناسه عددی سفارش تبلیغاتی را ارسال کن. برای لغو /cancel را بفرست.")
        if len(parts) == 4 and parts[1] == "users" and parts[2] == "page" and parts[3].isdigit():
            return await admin_show_users(update, context, int(parts[3]))
        if len(parts) == 3 and parts[1] == "user" and parts[2].isdigit():
            return await admin_show_user(update, context, int(parts[2]))
        if len(parts) == 3 and parts[1] in {"ban", "unban"} and parts[2].isdigit():
            target = int(parts[2])
            if target == ADMIN_ID:
                return await q.message.reply_text("⛔ مدیر اصلی قابل مسدودسازی نیست.")
            return await q.message.reply_text(
                f"آیا از {'مسدودسازی' if parts[1] == 'ban' else 'رفع مسدودی'} کاربر {target} مطمئن هستی؟",
                reply_markup=InlineKeyboardMarkup([[
                    InlineKeyboardButton("✅ بله، تأیید می‌کنم", callback_data=f"adm:ban_confirm:{parts[1]}:{target}"),
                    InlineKeyboardButton("لغو", callback_data=f"adm:user:{target}"),
                ]]),
            )
        if len(parts) == 4 and parts[1] == "ban_confirm" and parts[2] in {"ban", "unban"} and parts[3].isdigit():
            target = int(parts[3])
            if target == ADMIN_ID:
                return await q.message.reply_text("⛔ مدیر اصلی قابل مسدودسازی نیست.")
            with db() as c:
                c.execute("BEGIN IMMEDIATE")
                row = c.execute("SELECT user_id,is_banned FROM users WHERE user_id=? FOR UPDATE", (target,)).fetchone()
                if not row:
                    return await q.message.reply_text("کاربر پیدا نشد.")
                desired = 1 if parts[2] == "ban" else 0
                if int(row["is_banned"]) == desired:
                    return await admin_show_user(update, context, target)
                c.execute("UPDATE users SET is_banned=? WHERE user_id=?", (desired, target))
                admin_log(c, uid, "user_ban" if desired else "user_unban", f"user_id={target};new_status={desired}")
            await safe_send(context, target, "⛔ حساب کاربری شما توسط مدیریت مسدود شد." if desired else "✅ مسدودیت حساب شما توسط مدیریت برداشته شد.")
            await q.message.reply_text("✅ وضعیت حساب به‌روزرسانی شد.")
            return await admin_show_user(update, context, target)
        if len(parts) == 4 and parts[1] == "wallet" and parts[2] in {"plus", "minus"} and parts[3].isdigit():
            context.user_data["admin_wallet_target"] = int(parts[3])
            context.user_data["admin_wallet_direction"] = parts[2]
            set_flow(context, "admin_wallet_amount")
            return await q.message.reply_text("مقدار سکه را به‌صورت عدد صحیح مثبت ارسال کن. برای لغو /cancel را بفرست.")
        if data == "adm:wallet:start":
            context.user_data.pop("admin_wallet_target", None)
            context.user_data.pop("admin_wallet_direction", None)
            set_flow(context, "admin_wallet_user")
            return await q.message.reply_text("شناسه عددی تلگرام کاربر را ارسال کن. برای لغو /cancel را بفرست.")
        if data == "adm:wallet:cancel":
            for key in ("admin_wallet_target", "admin_wallet_direction", "admin_wallet_amount", "admin_wallet_reason"):
                context.user_data.pop(key, None)
            clear_flow(context)
            return await q.message.reply_text("عملیات تغییر کیف پول لغو شد.", reply_markup=admin_panel_keyboard())
        if data == "adm:wallet:confirm":
            target = context.user_data.get("admin_wallet_target")
            amount = context.user_data.get("admin_wallet_amount")
            reason = context.user_data.get("admin_wallet_reason")
            direction = context.user_data.get("admin_wallet_direction", "plus")
            if not target or not amount or not reason:
                return await q.message.reply_text("اطلاعات عملیات منقضی شده است؛ دوباره شروع کن.")
            signed_amount = int(amount) if direction == "plus" else -int(amount)
            try:
                with db() as c:
                    c.execute("BEGIN IMMEDIATE")
                    balance = add_coins(c, int(target), signed_amount, f"تغییر دستی مدیر: {reason}", event_key=f"adminwallet:{uid}:{secrets.token_hex(8)}")
                    admin_log(c, uid, "manual_coin_adjustment", f"user_id={target};amount={signed_amount};reason={reason};balance_after={balance}")
            except ValueError as exc:
                return await q.message.reply_text(f"⛔ عملیات انجام نشد: {html.escape(str(exc))}", parse_mode=ParseMode.HTML)
            for key in ("admin_wallet_target", "admin_wallet_direction", "admin_wallet_amount", "admin_wallet_reason"):
                context.user_data.pop(key, None)
            await safe_send(context, int(target), f"🪙 موجودی سکه شما توسط مدیریت {'افزایش' if signed_amount > 0 else 'کاهش'} یافت.\nتغییر: {signed_amount:+,} سکه\nموجودی فعلی: {balance:,} سکه\nدلیل: {reason}")
            await q.message.reply_text(f"✅ تغییر موجودی ثبت شد. کاربر: {target} | تغییر: {signed_amount:+,} | موجودی جدید: {balance:,}")
            return await admin_show_user(update, context, int(target))
        if len(parts) == 3 and parts[1] == "user_purchases" and parts[2].isdigit():
            target = int(parts[2])
            with db() as c:
                rows = c.execute("SELECT id,package,coin_amount,price_toman,status,created_at,reviewed_at,reviewed_by FROM purchase_requests WHERE user_id=? ORDER BY id DESC LIMIT 20", (target,)).fetchall()
            lines = [f"🛒 <b>درخواست‌های خرید کاربر {target}</b>"]
            for r in rows:
                amount = f"{int(r['coin_amount']):,} سکه / {int(r['price_toman']):,} تومان" if r['coin_amount'] is not None and r['price_toman'] is not None else "اطلاعات مالی ثبت نشده"
                lines.append(f"\n#{r['id']} | {amount} | {html.escape(r['status'])}\nثبت: {html.escape(r['created_at'] or '')} | بررسی: {html.escape(r['reviewed_at'] or 'هنوز بررسی نشده')} | مدیر: {r['reviewed_by'] or '—'}")
            if not rows: lines.append("\nدرخواستی ثبت نشده است.")
            return await q.message.reply_text("\n".join(lines), parse_mode=ParseMode.HTML, reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 پروفایل کاربر", callback_data=f"adm:user:{target}")]]))
        if len(parts) == 3 and parts[1] == "user_orders" and parts[2].isdigit():
            target = int(parts[2])
            with db() as c:
                campaigns = c.execute("SELECT id,title,status,created_at FROM campaigns WHERE user_id=? ORDER BY id DESC LIMIT 10", (target,)).fetchall()
                ads = c.execute("SELECT id,channel_title,status,created_at FROM channel_ads WHERE owner_id=? ORDER BY id DESC LIMIT 10", (target,)).fetchall()
            lines = [f"📦 <b>سفارش‌های کاربر {target}</b>"]
            for r in campaigns: lines.append(f"\nسفارش #{r['id']} | {html.escape(r['title'])} | {html.escape(r['status'])} | {html.escape(r['created_at'] or '')}")
            for r in ads: lines.append(f"\nتبلیغ کانالی #{r['id']} | {html.escape(r['channel_title'])} | {html.escape(r['status'])} | {html.escape(r['created_at'] or '')}")
            if not campaigns and not ads: lines.append("\nسفارشی ثبت نشده است.")
            return await q.message.reply_text("\n".join(lines), parse_mode=ParseMode.HTML, reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 پروفایل کاربر", callback_data=f"adm:user:{target}")]]))
        if len(parts) == 3 and parts[1] == "history" and parts[2].isdigit():
            target = int(parts[2])
            with db() as c:
                rows = c.execute("SELECT amount,reason,created_at FROM coin_history WHERE user_id=? ORDER BY id DESC LIMIT 20", (target,)).fetchall()
            lines = [f"📜 <b>تاریخچه سکه کاربر {target}</b>"]
            for r in rows:
                lines.append(f"\n{int(r['amount']):+d} سکه | {html.escape(display_coin_reason(r['reason']))} | {html.escape(r['created_at'] or '')}")
            if not rows: lines.append("\nتراکنشی ثبت نشده است.")
            return await q.message.reply_text("\n".join(lines), parse_mode=ParseMode.HTML, reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 پروفایل کاربر", callback_data=f"adm:user:{target}")]]))
        if len(parts) == 4 and parts[1] == "purchases" and parts[2] == "page" and parts[3].isdigit():
            return await admin_show_purchases(update, context, int(parts[3]))
        if len(parts) == 3 and parts[1] in {"purchase_note", "order_note"} and parts[2].isdigit():
            target_id = int(parts[2])
            context.user_data["admin_note_target"] = target_id
            context.user_data["admin_note_type"] = "purchase" if parts[1] == "purchase_note" else "order"
            set_flow(context, "admin_note_text")
            return await q.message.reply_text("توضیح مدیریتی را ارسال کن (حداکثر ۵۰۰ نویسه). برای لغو /cancel را بفرست.")
        if len(parts) == 3 and parts[1] == "purchase" and parts[2].isdigit():
            return await admin_show_purchase_detail(update, context, int(parts[2]))
        if len(parts) == 4 and parts[1] == "orders" and parts[2] == "page" and parts[3].isdigit():
            return await admin_show_orders(update, context, int(parts[3]))
        if len(parts) == 3 and parts[1] == "order" and parts[2].isdigit():
            return await admin_show_order_detail(update, context, int(parts[2]))
        if len(parts) == 4 and parts[1] == "channelads" and parts[2] == "page" and parts[3].isdigit():
            return await admin_show_channel_ads(update, context, int(parts[3]))
        if len(parts) == 3 and parts[1] == "channelad" and parts[2].isdigit():
            adid=int(parts[2])
            with db() as c: ad=c.execute("SELECT * FROM channel_ads WHERE id=?",(adid,)).fetchone()
            if not ad: return await q.message.reply_text("تبلیغ پیدا نشد.")
            buttons=[]
            if ad['status']=='pending': buttons=[[InlineKeyboardButton("✅ تأیید",callback_data=f"adadmin:approve:{adid}"),InlineKeyboardButton("❌ رد و بازپرداخت",callback_data=f"adadmin:reject:{adid}")]]
            buttons.append([InlineKeyboardButton("🔙 فهرست تبلیغات",callback_data="adm:channelads:page:0")])
            return await q.message.reply_text(f"📢 تبلیغ #{adid}\nمالک: {ad['owner_id']}\nکانال: {html.escape(ad['channel_title'])}\nبودجه: {ad['budget_coins']} سکه\nهدف: {ad['target_members']}\nتحویل: {ad['delivered_members']}\nوضعیت: {ad['status']}",reply_markup=InlineKeyboardMarkup(buttons))
        if data == "adm:reports":
            return await stats_cmd(update, context)
        if len(parts) == 4 and parts[1] == "audit" and parts[2] == "page" and parts[3].isdigit():
            return await admin_show_audit(update, context, int(parts[3]))
        if data == "adm:tickets":
            return await tickets_cmd(update, context)
        return await q.message.reply_text("درخواست مدیریتی نامعتبر است.")

    # Wallet actions: the user id always comes from the authenticated Telegram session.
    if data == "wallet:refresh":
        return await show_wallet(update, context)
    if data == "wallet:back":
        return await q.message.reply_text("منوی اصلی:", reply_markup=main_keyboard())
    if data == "wallet:earn":
        return await q.message.reply_text(
            "🪙 <b>مرکز دریافت سکه</b>\n\nاز گزینه‌های زیر برای دریافت یا پیگیری سکه استفاده کن:",
            parse_mode=ParseMode.HTML, reply_markup=coin_keyboard(),
        )
    if data == "wallet:invite":
        me = await context.bot.get_me()
        invite_link = f"https://t.me/{me.username}?start=ref_{uid}"
        with db() as c:
            invite_count = c.execute(
                "SELECT COUNT(*) n FROM users WHERE referred_by=?", (uid,)
            ).fetchone()["n"]
        return await q.message.reply_text(
            f"👥 <b>دعوت دوستان</b>\n\nلینک اختصاصی شما:\n"
            f"<code>{html.escape(invite_link)}</code>\n"
            f"پاداش هر دعوت معتبر: <b>{REFERRAL_REWARD} سکه</b>\n"
            f"دعوت‌های موفق: <b>{int(invite_count)}</b>",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([[
                InlineKeyboardButton("📤 اشتراک‌گذاری لینک", url=f"https://t.me/share/url?url={invite_link}")
            ]]),
            disable_web_page_preview=True,
        )
    if data.startswith("wallet:history:"):
        page_text = data.rsplit(":", 1)[1]
        if not page_text.isdigit() or len(page_text) > 6:
            return await q.message.reply_text("شماره صفحه معتبر نیست.")
        return await wallet_history_page(update, context, int(page_text))

    # Profile-only actions. Existing business logic and database structures stay unchanged.
    if data == "profile:refresh":
        return await show_profile(update, context)
    if data == "profile:home":
        return await q.message.reply_text("منوی اصلی:", reply_markup=main_keyboard())
    if data == "profile:coins":
        return await q.message.reply_text(
            "🪙 <b>مرکز دریافت سکه</b>\n\nاز گزینه‌های زیر برای دریافت یا پیگیری سکه استفاده کن:",
            parse_mode=ParseMode.HTML,
            reply_markup=coin_keyboard(),
        )
    if data == "profile:invite":
        me = await context.bot.get_me()
        invite_link = f"https://t.me/{me.username}?start=ref_{uid}"
        with db() as c:
            invite_count = c.execute(
                "SELECT COUNT(*) n FROM users WHERE referred_by=?", (uid,)
            ).fetchone()["n"]
        return await q.message.reply_text(
            f"👥 <b>دعوت دوستان</b>\n\n"
            f"با لینک اختصاصی زیر دوستانت را دعوت کن.\n"
            f"پاداش هر دعوت معتبر: <b>{REFERRAL_REWARD} سکه</b>\n"
            f"دعوت‌های موفق: <b>{invite_count}</b>\n\n"
            f"<code>{html.escape(invite_link)}</code>",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([[
                InlineKeyboardButton(
                    "📤 اشتراک‌گذاری لینک",
                    url=f"https://t.me/share/url?url={invite_link}",
                )
            ]]),
            disable_web_page_preview=True,
        )
    if data == "profile:orders":
        with db() as c:
            campaigns = c.execute(
                "SELECT id,title,status,created_at FROM campaigns "
                "WHERE user_id=? ORDER BY id DESC LIMIT 5", (uid,)
            ).fetchall()
            channel_ads = c.execute(
                "SELECT id,channel_title,status,created_at FROM channel_ads "
                "WHERE owner_id=? ORDER BY id DESC LIMIT 5", (uid,)
            ).fetchall()
        status_labels = {
            "pending": "در انتظار بررسی",
            "approved": "تأیید شده",
            "rejected": "رد شده",
            "paused": "متوقف",
        }
        order_lines = ["📦 <b>سفارش‌های شما</b>"]
        for item in campaigns:
            order_lines.append(
                f"\n📝 سفارش تبلیغ #{item['id']} — {html.escape(item['title'])}\n"
                f"وضعیت: {status_labels.get(item['status'], item['status'])} | "
                f"{html.escape((item['created_at'] or '')[:10])}"
            )
        for item in channel_ads:
            order_lines.append(
                f"\n📢 سفارش کانال #{item['id']} — {html.escape(item['channel_title'])}\n"
                f"وضعیت: {status_labels.get(item['status'], item['status'])} | "
                f"{html.escape((item['created_at'] or '')[:10])}"
            )
        if not campaigns and not channel_ads:
            order_lines.append("\nهنوز سفارشی ثبت نکرده‌ای.")
        return await q.message.reply_text(
            "\n".join(order_lines),
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([[
                InlineKeyboardButton("📢 ثبت تبلیغ کانال", callback_data="channelad:new")
            ]]),
        )
    if data == "profile:history":
        with db() as c:
            history_rows = c.execute(
                "SELECT amount,reason,created_at FROM coin_history "
                "WHERE user_id=? ORDER BY id DESC LIMIT 20", (uid,)
            ).fetchall()
            current_balance = c.execute(
                "SELECT coins FROM users WHERE user_id=?", (uid,)
            ).fetchone()
        if not current_balance:
            return await q.message.reply_text("حساب کاربری پیدا نشد.")
        history_lines = []
        for item in history_rows:
            amount = int(item["amount"])
            sign = "+" if amount > 0 else ""
            stamp = html.escape((item["created_at"] or "")[:16].replace("T", " "))
            reason = html.escape(display_coin_reason(item["reason"]))
            history_lines.append(f"{sign}{amount} سکه | {reason} | {stamp}")
        history_body = "\n".join(history_lines) if history_lines else "هنوز تراکنشی ثبت نشده است."
        return await q.message.reply_text(
            f"📜 <b>تاریخچه سکه‌ها</b>\n"
            f"موجودی فعلی: <b>{current_balance['coins']} سکه</b>\n\n{history_body}",
            parse_mode=ParseMode.HTML,
        )
    if data == "profile:edit_name":
        return await q.message.reply_text(
            "✏️ برای تغییر نام نمایشی از دستور موجود زیر استفاده کن:\n"
            "<code>/setname نام جدید</code>\n\n"
            "نام باید بین ۲ تا ۴۰ نویسه باشد.",
            parse_mode=ParseMode.HTML,
        )

    if data == "channelad:new":
        return await begin_channel_ad(update, context)
    if data == "ad:next":
        return await show_next_ad(update, context, via_callback=True)
    if data == "ad:auto:on":
        with db() as c:
            _set_ad_auto(c, uid, True)
        await q.message.reply_text("⚡ دریافت خودکار فعال شد. هر مرحله فقط پس از انتخاب و عضویت داوطلبانه تو و تأیید تلگرام ادامه پیدا می‌کند؛ این وضعیت پس از راه‌اندازی مجدد ربات نیز حفظ می‌شود.")
        return await show_next_ad(update, context, via_callback=True)
    if data == "ad:auto:off":
        with db() as c:
            _set_ad_auto(c, uid, False)
        return await q.message.reply_text("⏹ دریافت خودکار متوقف شد.")
    if data == "task:list":
        return await earn_legacy_tasks(update, context)
    if data.startswith("ad:verify:"):
        if not data.rsplit(":", 1)[1].isdigit():
            return await q.message.reply_text("درخواست نامعتبر است.")
        ad_id = int(data.rsplit(":", 1)[1])
        with db() as c:
            ad = c.execute("SELECT * FROM channel_ads WHERE id=? AND status='approved'", (ad_id,)).fetchone()
            already = c.execute("SELECT 1 FROM channel_ad_completions WHERE ad_id=? AND user_id=?", (ad_id, uid)).fetchone()
            daily = c.execute("SELECT COUNT(*) n FROM channel_ad_completions WHERE user_id=? AND completed_at LIKE ?", (uid, datetime.now(timezone.utc).date().isoformat()+"%")).fetchone()["n"]
            user_state = _load_user_ad_state(c, uid)
            has_debt = any(int(v.get("debt", 0) or 0) > 0 for v in user_state.values())
        if not ad:
            return await q.message.reply_text("این تبلیغ دیگر فعال نیست.")
        if ad["owner_id"] == uid:
            return await q.message.reply_text("نمی‌توانی از تبلیغ کانال خودت سکه دریافت کنی.")
        if already:
            return await q.message.reply_text("این کانال قبلاً برای شما ثبت شده است؛ برای این کانال پاداش تکراری پرداخت نمی‌شود.")
        if has_debt:
            return await q.message.reply_text("⚠️ ابتدا وضعیت پاداش قبلی باید تعیین تکلیف شود؛ فعلاً پاداش جدیدی پرداخت نمی‌شود.")
        if daily >= 30:
            return await q.message.reply_text("سهمیه ۳۰ عضویت امروزت تکمیل شده است.")
        try:
            member = await context.bot.get_chat_member(ad["channel_id"], uid)
            is_member = _is_telegram_member(member)
        except Exception as exc:
            log.warning("Membership verification failed for user=%s ad=%s: %s", uid, ad_id, exc)
            is_member = False
        if not is_member:
            return await q.message.reply_text("هنوز عضویت شما از طرف تلگرام تأیید نشده. اگر عضو شدی چند لحظه بعد دوباره بررسی کن.")
        async with _ad_state_lock:
            with db() as c:
                c.execute("BEGIN IMMEDIATE")
                current = c.execute("SELECT * FROM channel_ads WHERE id=? AND status='approved'", (ad_id,)).fetchone()
                exists = c.execute("SELECT 1 FROM channel_ad_completions WHERE ad_id=? AND user_id=?", (ad_id, uid)).fetchone()
                duplicate_channel = c.execute(
                    "SELECT 1 FROM channel_ad_completions cc JOIN channel_ads old ON old.id=cc.ad_id WHERE cc.user_id=? AND old.channel_id=? LIMIT 1",
                    (uid, ad["channel_id"]),
                ).fetchone()
                today_count = c.execute("SELECT COUNT(*) n FROM channel_ad_completions WHERE user_id=? AND completed_at LIKE ?", (uid, datetime.now(timezone.utc).date().isoformat()+"%")).fetchone()["n"]
                state = _load_user_ad_state(c, uid)
                has_debt_now = any(int(v.get("debt", 0) or 0) > 0 for v in state.values())
                if exists or duplicate_channel or not current or current["delivered_members"] >= current["target_members"] or today_count >= 30 or has_debt_now:
                    return await q.message.reply_text("این درخواست دیگر قابل ثبت نیست، کانال قبلاً پاداش گرفته یا سهمیه/وضعیت مالی اجازه ثبت نمی‌دهد.")
                c.execute("INSERT INTO channel_ad_completions(ad_id,user_id,completed_at) VALUES(?,?,?)", (ad_id, uid, now()))
                c.execute("UPDATE channel_ads SET delivered_members=delivered_members+1 WHERE id=? AND status='approved' AND delivered_members<target_members", (ad_id,))
                balance = add_coins(c, uid, 1, f"عضویت تأییدشده در کانال #{ad_id}", event_key=f"ad-completion:{ad_id}")
                state[str(int(ad["channel_id"]))] = {"active": True, "debt": 0, "ad_id": ad_id}
                _save_user_ad_state(c, uid, state)
                delivered = c.execute("SELECT delivered_members,target_members FROM channel_ads WHERE id=?", (ad_id,)).fetchone()
        await q.message.reply_text(f"✅ عضویت توسط تلگرام تأیید شد؛ ۱ سکه دریافت کردی. موجودی: {balance} سکه.")
        if delivered and int(delivered["delivered_members"]) >= int(delivered["target_members"]):
            await finish_channel_ad_if_ready(context.bot, ad_id)
        with db() as c:
            auto_enabled = _ad_auto_enabled(c, uid)
        if auto_enabled and today_count + 1 < 30:
            await asyncio.sleep(3)
            return await show_next_ad(update, context, via_callback=True)
        return
    if data.startswith("adadmin:"):
        if not admin(uid):
            return await q.message.reply_text("⛔ دسترسی ندارید.")
        parts = data.split(":")
        if len(parts) != 3 or parts[1] not in {"approve", "reject", "approve_now", "reject_now"} or not parts[2].isdigit():
            return await q.message.reply_text("درخواست نامعتبر است.")
        ad_id = int(parts[2])
        if parts[1] in {"approve", "reject"}:
            action = parts[1]
            return await q.message.reply_text(
                f"⚠️ آیا از {'تأیید تبلیغ' if action == 'approve' else 'رد تبلیغ و بازپرداخت بودجه'} #{ad_id} مطمئن هستی؟",
                reply_markup=InlineKeyboardMarkup([[
                    InlineKeyboardButton("✅ تأیید نهایی", callback_data=f"adadmin:{action}_now:{ad_id}"),
                    InlineKeyboardButton("لغو", callback_data=f"adm:channelad:{ad_id}"),
                ]]),
            )
        decision = "approve" if parts[1] == "approve_now" else "reject"
        with db() as c:
            c.execute("BEGIN IMMEDIATE")
            ad = c.execute("SELECT * FROM channel_ads WHERE id=? AND status='pending'", (ad_id,)).fetchone()
            if not ad:
                return await q.message.reply_text("این تبلیغ قبلاً بررسی شده یا وجود ندارد.")
            if decision == "approve":
                c.execute("UPDATE channel_ads SET status='approved' WHERE id=? AND status='pending'", (ad_id,))
                status_text = "تأیید شد و در صف نمایش قرار گرفت."
            else:
                c.execute("UPDATE channel_ads SET status='rejected' WHERE id=? AND status='pending'", (ad_id,))
                add_coins(c, ad["owner_id"], int(ad["budget_coins"]), f"بازپرداخت تبلیغ ردشده #{ad_id}", event_key=f"ad-refund:{ad_id}")
                status_text = "رد شد و بودجه به حساب کاربر برگشت داده شد."
            admin_log(c, uid, f"channel_ad_{decision}", f"channel_ad_id={ad_id};owner_id={ad['owner_id']};budget_coins={ad['budget_coins']};result={decision}")
        await safe_send(context, ad["owner_id"], f"📢 وضعیت تبلیغ #{ad_id}: {status_text}")
        return await q.message.reply_text(f"تبلیغ #{ad_id}: {status_text}")

    if data == "support:new":
        return await create_ticket_prompt(update, context)
    if data == "support:chat":
        context.user_data["ticket_subject"] = "گفت‌وگوی مستقیم پشتیبانی"
        context.user_data["ticket_subject_label"] = "گفت‌وگوی مستقیم پشتیبانی"
        set_flow(context, "ticket_message")
        return await q.message.reply_text(
            "💬 پیام خود را برای پشتیبانی بنویس. مدیر از طریق همین ربات پاسخ می‌دهد.\n"
            "برای لغو /cancel را بفرست."
        )
    if data.startswith("support:category:"):
        category_key = data.rsplit(":", 1)[1]
        if category_key not in TICKET_CATEGORIES:
            return await q.message.reply_text("موضوع انتخاب‌شده معتبر نیست.")
        context.user_data["ticket_subject"] = TICKET_CATEGORIES[category_key]
        context.user_data["ticket_subject_label"] = TICKET_CATEGORIES[category_key]
        set_flow(context, "ticket_message")
        return await q.message.reply_text(
            f"موضوع انتخاب‌شده: <b>{html.escape(TICKET_CATEGORIES[category_key])}</b>\n\n"
            "حالا شرح درخواستت رو در یک پیام بنویس (۵ تا ۳۰۰۰ نویسه). برای لغو /cancel رو بفرست.",
            parse_mode=ParseMode.HTML)
    if data == "support:mine":
        return await my_tickets(update, context, via_callback=True)
    if data == "support:faq":
        return await faq(update, context)
    if data == "about:coins":
        return await q.message.reply_text(
            "🪙 <b>روش‌های دریافت سکه</b>\n\n"
            "۱. پاداش روزانه: ۵ سکه، یک‌بار در هر روز UTC.\n"
            "۲. تسک‌های عمومی فعال: طبق پاداش مشخص‌شده برای هر تسک؛ تکمیل آن‌ها بر اساس اعلام کاربر ثبت می‌شود.\n"
            "۳. دعوت دوست جدید معتبر: ۱۰ سکه برای معرف؛ هر کاربر جدید فقط یک معرف می‌تواند داشته باشد.\n"
            "۴. عضویت اختیاری در کانال‌های تبلیغی: ۱ سکه پس از تأیید عضویت توسط تلگرام، حداکثر ۳۰ مورد در روز.\n\n"
            "🛒 <b>خرید سکه:</b> ۲۰۰ سکه ۱۵۶٬۰۰۰ تومان (۲۲٪ تخفیف)، ۵۰۰ سکه ۳۴۰٬۰۰۰ (۳۲٪)، "
            "۱٬۰۰۰ سکه ۵۵۰٬۰۰۰ (۴۵٪)، ۲٬۰۰۰ سکه ۹۰۰٬۰۰۰ (۵۵٪) و ۵٬۰۰۰ سکه ۱٬۷۵۰٬۰۰۰ تومان (۶۵٪).\n"
            "خرید عمده از ۱۰۰ سکه شروع می‌شود؛ تا ۵۰۰ بدون تخفیف، بیشتر از ۵۰۰ تا ۱٬۰۰۰ با ۱۰٪ و بالاتر از ۱٬۰۰۰ با ۲۰٪ تخفیف.",
            parse_mode=ParseMode.HTML,
            reply_markup=coin_keyboard(),
        )

    if data == "about:faq":
        return await faq(update, context)

    if data.startswith("ticket:user:view:"):
        ticket_id = int(data.rsplit(":", 1)[1])
        return await show_ticket(update, context, ticket_id, is_admin_view=False)
    if data.startswith("ticket:admin:view:"):
        if not admin(uid):
            return await q.message.reply_text("⛔ دسترسی ندارید.")
        ticket_id = int(data.rsplit(":", 1)[1])
        return await show_ticket(update, context, ticket_id, is_admin_view=True)
    if data.startswith("ticket:user:reply:"):
        ticket_id = int(data.rsplit(":", 1)[1])
        with db() as c:
            ticket = c.execute("SELECT user_id,status FROM support_tickets WHERE id=?", (ticket_id,)).fetchone()
        if not ticket or int(ticket["user_id"]) != uid or ticket["status"] != "open":
            return await q.message.reply_text("این تیکت قابل پاسخ‌گویی نیست.")
        context.user_data["ticket_reply_id"] = ticket_id
        set_flow(context, "ticket_reply_user")
        return await q.message.reply_text(f"✍️ پیام تکمیلی برای تیکت #{ticket_id} را بفرست. برای لغو /cancel را ارسال کن.")
    if data.startswith("ticket:admin:reply:"):
        if not admin(uid):
            return await q.message.reply_text("⛔ دسترسی ندارید.")
        ticket_id = int(data.rsplit(":", 1)[1])
        with db() as c:
            ticket = c.execute("SELECT status FROM support_tickets WHERE id=?", (ticket_id,)).fetchone()
        if not ticket or ticket["status"] != "open":
            return await q.message.reply_text("این تیکت باز نیست یا وجود ندارد.")
        context.user_data["ticket_reply_id"] = ticket_id
        set_flow(context, "ticket_reply_admin")
        return await q.message.reply_text(f"✍️ پاسخ تیکت #{ticket_id} را ارسال کن. برای لغو /cancel را بفرست.")
    if data.startswith("ticket:admin:close:"):
        if not admin(uid):
            return await q.message.reply_text("⛔ دسترسی ندارید.")
        ticket_id = int(data.rsplit(":", 1)[1])
        return await closeticket_cmd(update, context, ticket_id=ticket_id)

    if data.startswith("task:claim:"):
        tid = int(data.rsplit(":", 1)[1])
        with db() as c:
            c.execute("BEGIN IMMEDIATE")
            task = c.execute("SELECT * FROM tasks WHERE id=? AND active=1", (tid,)).fetchone()
            done = c.execute("SELECT 1 FROM completed_tasks WHERE user_id=? AND task_id=?", (uid, tid)).fetchone()
            if not task:
                return await q.message.reply_text("این تسک دیگر فعال نیست.")
            if done:
                return await q.message.reply_text("این تسک قبلاً برای شما ثبت شده.")
            c.execute("INSERT INTO completed_tasks(user_id,task_id,completed_at) VALUES(?,?,?)", (uid, tid, now()))
            add_coins(c, uid, task["reward"], f"تکمیل تسک #{tid}", event_key=f"task:{tid}")
            balance = c.execute("SELECT coins FROM users WHERE user_id=?", (uid,)).fetchone()["coins"]
        return await q.message.reply_text(f"✅ {task['reward']} سکه ثبت شد. موجودی: {balance}")

    if data == "buy:custom":
        set_flow(context, "buy_custom_amount")
        return await q.message.reply_text(
            "🧮 <b>ثبت سفارش عمده</b>\n"
            "تعداد دلخواه را فقط با عدد صحیح بفرست. حداقل سفارش ۱۰۰ سکه است.\n"
            "تا ۵۰۰ سکه بدون تخفیف؛ بیشتر از ۵۰۰ تا ۱٬۰۰۰ سکه با ۱۰٪ تخفیف؛ "
            "بیشتر از ۱٬۰۰۰ سکه با ۲۰٪ تخفیف محاسبه می‌شود.\n"
            "برای لغو /cancel را بفرست.",
            parse_mode=ParseMode.HTML,
        )

    if data.startswith("buy:"):
        package_text = data.split(":", 1)[1]
        if not package_text.isascii() or not package_text.isdigit():
            return await q.message.reply_text("بسته انتخاب‌شده معتبر نیست.")
        amount = int(package_text)
        if amount not in PURCHASE_STANDARD_PACKAGES:
            return await q.message.reply_text("بسته انتخاب‌شده معتبر نیست.")
        price = calculate_coin_purchase(amount, purchase_type="fixed")
        rid, created = await create_coin_purchase_request(context, uid, amount, price, purchase_type="fixed")
        return await q.message.reply_text(
            f"✅ درخواست خرید #{rid} " + ("ثبت شد." if created else "از قبل در انتظار بررسی است؛ درخواست تکراری ساخته نشد.") +
            f"\n\nتعداد: {amount:,} سکه\n"
            f"قیمت اصلی: {amount * 1000:,} تومان\n"
            f"تخفیف بسته: {PURCHASE_FIXED_DISCOUNTS[amount]}٪\n"
            f"مبلغ نهایی: {price:,} تومان\n"
            "برای پرداخت و هماهنگی با پشتیبانی تماس بگیر. تا تأیید دستی مدیر، موجودی تغییر نمی‌کند.",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([
                [InlineKeyboardButton("💬 پیام درباره همین خرید", callback_data=f"purchase:chat:{rid}")],
                [InlineKeyboardButton("🧾 درخواست‌های خرید من", callback_data="purchase:mine")],
            ]),
        )

    if data == "purchase:mine":
        with db() as c:
            rows = c.execute(
                "SELECT id,package,coin_amount,price_toman,status,created_at FROM purchase_requests "
                "WHERE user_id=? ORDER BY id DESC LIMIT 10",
                (uid,),
            ).fetchall()
        if not rows:
            return await q.message.reply_text("هنوز درخواست خریدی ثبت نکرده‌ای.")
        status_labels = {
            "pending": "در انتظار بررسی پرداخت",
            "approved": "تأیید و شارژ شده",
            "rejected": "رد شده",
            "cancelled": "لغوشده",
        }
        lines = ["🧾 <b>درخواست‌های خرید شما</b>"]
        buttons = []
        for row in rows:
            amount_text = (
                f"{int(row['coin_amount']):,} سکه — {int(row['price_toman']):,} تومان"
                if row["coin_amount"] is not None and row["price_toman"] is not None
                else f"درخواست قدیمی ({html.escape(str(row['package']))}) — مبلغ ثبت نشده"
            )
            discount_label = ""
            if row["coin_amount"] is not None and row["price_toman"] is not None:
                if row["package"] == "fixed" and int(row["coin_amount"]) in PURCHASE_FIXED_DISCOUNTS:
                    discount_label = f"\nتخفیف: {PURCHASE_FIXED_DISCOUNTS[int(row['coin_amount'])]}٪"
                elif row["package"] == "bulk":
                    discount_label = f"\nتخفیف خرید عمده: {bulk_discount_percent(int(row['coin_amount']))}٪"
            lines.append(
                f"\n#{row['id']} — {amount_text}{discount_label}"
                f"\nوضعیت: {status_labels.get(row['status'], row['status'])}"
                f" | {html.escape((row['created_at'] or '')[:10])}"
            )
            if row["status"] == "pending":
                buttons.append([InlineKeyboardButton(f"لغو درخواست #{row['id']}", callback_data=f"purchase:cancel:{row['id']}")])
        return await q.message.reply_text(
            "\n".join(lines), parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup(buttons) if buttons else None,
        )

    if data.startswith("purchase:cancel:"):
        parts = data.split(":")
        if len(parts) != 3 or not parts[2].isdigit():
            return await q.message.reply_text("درخواست نامعتبر است.")
        request_id = int(parts[2])
        with db() as c:
            c.execute("BEGIN IMMEDIATE")
            cur = c.execute(
                "UPDATE purchase_requests SET status='cancelled' WHERE id=? AND user_id=? AND status='pending'",
                (request_id, uid),
            )
        if cur.rowcount != 1:
            return await q.message.reply_text("درخواست پیدا نشد یا قبلاً بررسی شده است؛ امکان لغو ندارد.")
        return await q.message.reply_text(f"درخواست خرید #{request_id} لغو شد.")

    if data.startswith("purchase:chat:"):
        parts = data.split(":")
        if len(parts) != 3 or not parts[2].isdigit():
            return await q.message.reply_text("شناسه درخواست خرید نامعتبر است.")
        request_id = int(parts[2])
        with db() as c:
            ticket = c.execute(
                "SELECT t.id,t.user_id,t.status FROM support_tickets t "
                "JOIN purchase_requests p ON p.id=t.purchase_request_id "
                "WHERE t.purchase_request_id=? AND p.user_id=?",
                (request_id, uid),
            ).fetchone()
        if not ticket or ticket["status"] != "open":
            return await q.message.reply_text("گفت‌وگوی این درخواست پیدا نشد یا بسته شده است.")
        context.user_data["ticket_reply_id"] = int(ticket["id"])
        set_flow(context, "ticket_reply_user")
        return await q.message.reply_text(
            f"💬 پیام خود را درباره خرید سکه #{request_id} بنویس. "
            "پیام فقط به همین درخواست متصل می‌شود. برای لغو /cancel را بفرست."
        )

    if data.startswith("purchase:reply:"):
        if not admin(uid):
            return await q.message.reply_text("⛔ فقط مدیر اصلی می‌تواند پاسخ ارسال کند.")
        parts = data.split(":")
        if len(parts) != 3 or not parts[2].isdigit():
            return await q.message.reply_text("شناسه درخواست خرید نامعتبر است.")
        request_id = int(parts[2])
        with db() as c:
            c.execute("BEGIN IMMEDIATE")
            request = c.execute(
                "SELECT user_id FROM purchase_requests WHERE id=?",
                (request_id,),
            ).fetchone()
            if not request:
                return await q.message.reply_text("درخواست خرید پیدا نشد.")
            ticket = c.execute(
                "SELECT id,user_id,status FROM support_tickets WHERE purchase_request_id=?",
                (request_id,),
            ).fetchone()
            if not ticket:
                stamp = now()
                cur = c.execute(
                    "INSERT INTO support_tickets(user_id,subject,status,created_at,updated_at,purchase_request_id) "
                    "VALUES(?,?,'open',?,?,?)",
                    (int(request["user_id"]), f"پیگیری خرید سکه #{request_id}", stamp, stamp, request_id),
                )
                ticket_id = int(cur.lastrowid)
                ticket_status = "open"
            else:
                ticket_id = int(ticket["id"])
                ticket_status = ticket["status"]
        if ticket_status != "open":
            return await q.message.reply_text("گفت‌وگوی این درخواست بسته شده است.")
        context.user_data["ticket_reply_id"] = ticket_id
        context.user_data["purchase_reply_request_id"] = request_id
        set_flow(context, "ticket_reply_admin")
        return await q.message.reply_text(
            f"💬 پاسخ برای درخواست خرید #{request_id} و کاربر {request['user_id']} را بنویس.\n"
            "این پاسخ فقط برای همین خریدار ارسال می‌شود. برای لغو /cancel را بفرست."
        )

    if data.startswith("purchase:"):
        if not admin(uid):
            return await q.message.reply_text("⛔ فقط مدیر ربات می‌تواند درخواست خرید را بررسی کند.")
        parts = data.split(":")
        if len(parts) != 3 or parts[1] not in {"approve", "reject", "approve_now", "reject_now"} or not parts[2].isdigit():
            return await q.message.reply_text("درخواست نامعتبر است.")
        request_id = int(parts[2])
        if parts[1] in {"approve", "reject"}:
            action = parts[1]
            return await q.message.reply_text(
                f"⚠️ آیا از {'تأیید پرداخت و شارژ سکه' if action == 'approve' else 'رد درخواست خرید'} شماره #{request_id} مطمئن هستی؟",
                reply_markup=InlineKeyboardMarkup([[
                    styled_inline_button("✅ تأیید نهایی", f"purchase:{action}_now:{request_id}",
                                         "success" if action == "approve" else "danger"),
                    styled_inline_button("لغو", f"adm:purchase:{request_id}", "primary"),
                ]]),
            )
        decision = "approve" if parts[1] == "approve_now" else "reject"
        with db() as c:
            c.execute("BEGIN IMMEDIATE")
            request = c.execute(
                "SELECT * FROM purchase_requests WHERE id=? AND status='pending' FOR UPDATE",
                (request_id,),
            ).fetchone()
            if not request:
                return await q.message.reply_text(
                    "این درخواست قبلاً بررسی شده یا وجود ندارد؛ شارژ تکراری انجام نشد."
                )
            if decision == "approve":
                # Legacy rows stay NULL; never infer a coin amount from the old package text.
                if request["coin_amount"] is None or request["price_toman"] is None:
                    return await q.message.reply_text(
                        "این درخواست قدیمی است و تعداد سکه/مبلغ معتبر در ستون‌های جدید ندارد؛ "
                        "برای جلوگیری از شارژ اشتباه، تأیید آن ممکن نیست."
                    )
                coin_amount = int(request["coin_amount"])
                price_toman = int(request["price_toman"])
                package_type = str(request["package"] or "")
                valid_prices = set()
                if package_type == "fixed":
                    if coin_amount in PURCHASE_FIXED_PRICES:
                        valid_prices.add(calculate_coin_purchase(coin_amount, purchase_type="fixed"))
                elif package_type == "bulk":
                    valid_prices.add(calculate_coin_purchase(coin_amount, purchase_type="bulk"))
                elif package_type.isdigit():
                    # درخواست‌های نسخه قبلی: قیمت ذخیره‌شده همان قیمت زمان ثبت است؛ آن را بازنویسی نمی‌کنیم.
                    legacy_price = coin_amount * (1000 if coin_amount <= 500 else 900)
                    valid_prices.add(legacy_price)
                    if coin_amount == PURCHASE_SPECIAL_COINS:
                        valid_prices.add(1_000_000)  # پیشنهاد ویژه قدیمی ۸۰٪
                if (
                    coin_amount < 100 or coin_amount > PURCHASE_MAX_COINS
                    or price_toman not in valid_prices
                ):
                    return await q.message.reply_text("اطلاعات مالی ثبت‌شده معتبر نیست؛ هیچ سکه‌ای شارژ نشد.")
                balance = add_coins(
                    c, int(request["user_id"]), coin_amount,
                    f"خرید تأییدشده درخواست #{request_id}",
                    event_key=f"purchase:{request_id}",
                )
                updated = c.execute(
                    "UPDATE purchase_requests SET status='approved',reviewed_at=?,reviewed_by=?,credited_at=? "
                    "WHERE id=? AND status='pending'",
                    (now(), uid, now(), request_id),
                )
                if updated.rowcount != 1:
                    raise RuntimeError("Purchase request status changed during approval.")
                status_text = f"پرداخت تأیید شد؛ {coin_amount:,} سکه با مبلغ {price_toman:,} تومان به حساب اضافه شد."
            else:
                updated = c.execute(
                    "UPDATE purchase_requests SET status='rejected',reviewed_at=?,reviewed_by=?,admin_note=? "
                    "WHERE id=? AND status='pending'",
                    (now(), uid, "درخواست توسط مدیر رد شد.", request_id),
                )
                if updated.rowcount != 1:
                    raise RuntimeError("Purchase request status changed during rejection.")
                balance_row = c.execute(
                    "SELECT coins FROM users WHERE user_id=?", (request["user_id"],)
                ).fetchone()
                balance = balance_row["coins"] if balance_row else 0
                status_text = "درخواست خرید رد شد؛ هیچ سکه‌ای اضافه نشد."
            admin_log(
                c, uid, f"purchase_{decision}",
                f"request_id={request_id};user_id={request['user_id']};"
                f"coin_amount={request['coin_amount']};price_toman={request['price_toman']}"
            )
        await safe_send(
            context, int(request["user_id"]),
            f"🛒 <b>وضعیت درخواست خرید #{request_id}</b>\n{html.escape(status_text)}"
            f"\nموجودی فعلی: <b>{balance} سکه</b>",
            parse_mode=ParseMode.HTML,
        )
        try:
            await q.edit_message_reply_markup(reply_markup=None)
        except Exception:
            pass
        return await q.message.reply_text(f"✅ درخواست #{request_id}: {status_text}")


    if data == "campaign:new":
        set_flow(context, "campaign_title")
        return await q.message.reply_text("📢 عنوان تبلیغت رو بفرست:\nبرای لغو /cancel را بزن.")

    if data.startswith("camp:"):
        if not admin(uid):
            return await q.message.reply_text("⛔ دسترسی ندارید.")
        parts = data.split(":")
        if len(parts) != 3 or parts[1] not in {"approve", "reject", "complete", "approve_now", "reject_now", "complete_now"} or not parts[2].isdigit():
            return await q.message.reply_text("درخواست نامعتبر است.")
        cid = int(parts[2])
        if parts[1] in {"approve", "reject", "complete"}:
            action = parts[1]
            label = {"approve": "تأیید", "reject": "رد", "complete": "تکمیل"}[action]
            return await q.message.reply_text(
                f"⚠️ آیا از {label} سفارش تبلیغاتی #{cid} مطمئن هستی؟",
                reply_markup=InlineKeyboardMarkup([[
                    InlineKeyboardButton("✅ تأیید نهایی", callback_data=f"camp:{action}_now:{cid}"),
                    InlineKeyboardButton("لغو", callback_data=f"adm:order:{cid}"),
                ]]),
            )
        action = parts[1].replace("_now", "")
        expected = "approved" if action == "complete" else "pending"
        status = {"approve": "approved", "reject": "rejected", "complete": "completed"}[action]
        with db() as c:
            c.execute("BEGIN IMMEDIATE")
            row = c.execute("SELECT user_id,title,status FROM campaigns WHERE id=? FOR UPDATE", (cid,)).fetchone()
            if not row or row["status"] != expected:
                return await q.message.reply_text("این سفارش در وضعیت مجاز برای این عملیات نیست یا قبلاً بررسی شده است.")
            updated = c.execute("UPDATE campaigns SET status=? WHERE id=? AND status=?", (status, cid, expected))
            if updated.rowcount != 1:
                raise RuntimeError("Campaign status changed during admin action.")
            admin_log(c, uid, f"campaign_{status}", f"campaign_id={cid};user_id={row['user_id']};from={expected};to={status}")
        status_label = {"approved": "تأیید شد", "rejected": "رد شد", "completed": "تکمیل شد"}[status]
        await safe_send(context, row["user_id"], f"📣 وضعیت تبلیغ «{row['title']}»: {status_label}.")
        return await q.message.reply_text(f"✅ سفارش #{cid}: {status_label}.")

# -------------------- TEXT CONVERSATIONS --------------------
async def text_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = (update.message.text or "").strip()
    uid = update.effective_user.id
    if not admin(uid):
        account = get_user(uid)
        if account and int(account["is_banned"] or 0) == 1:
            return await update.message.reply_text("⛔ دسترسی شما به ربات مسدود شده است.")

    auth = auth_session(uid)
    if auth and not is_registered(uid):
        if msg == "/cancel":
            clear_auth_session(uid)
            return await update.message.reply_text("عملیات ورود/ثبت‌نام لغو شد.", reply_markup=registration_keyboard())
        return await process_auth_text(update, context, auth, msg)

    # دکمه‌های منو همیشه بر درخواست نیمه‌تمام اولویت دارند؛ بنابراین
    # گیرکردن روی «آیدی کانال را بفرست» دیگر مانع کار با منو نمی‌شود.
    menu_actions = {
        "NEITHER ME NOR YOU": earn_menu,
        "☎️ پشتیبانی": support,
        "📦 سفارشات": show_orders,
        "🪙 دریافت سکه": show_wallet,
        "👤 نام کاربری": show_profile,
        "ℹ️ درباره ربات": about,
        "🎁 پاداش روزانه": daily_reward,
        "🎯 کسب سکه": earn_menu,
        "🛒 خرید سکه": buy_menu,
        "👥 دعوت دوستان": invite_menu,
        "📜 تاریخچه سکه": coin_history_menu,
        "🧾 درخواست‌های خرید من": my_purchase_requests,
    }
    if msg in menu_actions:
        clear_flow(context)
        return await menu_actions[msg](update, context)
    if msg == "🔙 منوی اصلی":
        clear_flow(context)
        return await update.message.reply_text("منوی اصلی:", reply_markup=main_keyboard())

    flow = context.user_data.get("flow")
    if flow:
        started = context.user_data.get("flow_started_at")
        if not isinstance(started, (int, float)) or time.time() - started > FLOW_TIMEOUT_SECONDS:
            clear_flow(context)
            return await update.message.reply_text(
                "⌛ درخواست قبلی به دلیل گذشت زمان منقضی شد. از منوی پایین دوباره شروع کن.",
                reply_markup=main_keyboard(),
            )

    if flow == "admin_user_search":
        clear_flow(context)
        return await admin_show_users(update, context, 0, search=msg)
    if flow in ("admin_purchase_search", "admin_order_search"):
        if not msg.isascii() or not msg.isdigit():
            return await update.message.reply_text("شناسه باید فقط شامل عدد باشد.")
        clear_flow(context)
        if flow == "admin_purchase_search":
            context.user_data.pop("flow", None)
            return await admin_show_purchase_detail(update, context, int(msg))
        return await admin_show_order_detail(update, context, int(msg))
    if flow == "admin_note_text":
        target_id = context.user_data.get("admin_note_target")
        note_type = context.user_data.get("admin_note_type")
        if not target_id or note_type not in ("purchase", "order") or not msg or len(msg) > 500:
            return await update.message.reply_text("توضیح باید بین ۱ تا ۵۰۰ نویسه باشد؛ دوباره ارسال کن یا /cancel را بزن.")
        with db() as c:
            if note_type == "purchase":
                row = c.execute("SELECT id,user_id FROM purchase_requests WHERE id=?", (target_id,)).fetchone()
                if not row: return await update.message.reply_text("درخواست خرید پیدا نشد.")
                c.execute("UPDATE purchase_requests SET admin_note=? WHERE id=?", (msg, target_id))
                admin_log(c, uid, "purchase_admin_note", f"request_id={target_id};user_id={row['user_id']};note={msg}")
            else:
                row = c.execute("SELECT id,user_id FROM campaigns WHERE id=?", (target_id,)).fetchone()
                if not row: return await update.message.reply_text("سفارش پیدا نشد.")
                admin_log(c, uid, "campaign_admin_note", f"campaign_id={target_id};user_id={row['user_id']};note={msg}")
        context.user_data.pop("admin_note_target", None)
        context.user_data.pop("admin_note_type", None)
        clear_flow(context)
        return await update.message.reply_text("✅ توضیح مدیریتی در سوابق حسابرسی ثبت شد.")
    if flow == "admin_wallet_user":
        if not msg.isdigit():
            return await update.message.reply_text("شناسه باید عدد صحیح مثبت باشد.")
        target = int(msg)
        with db() as c:
            exists = c.execute("SELECT user_id FROM users WHERE user_id=?", (target,)).fetchone()
        if not exists:
            return await update.message.reply_text("کاربر پیدا نشد. شناسه را دوباره ارسال کن یا /cancel را بزن.")
        context.user_data["admin_wallet_target"] = target
        clear_flow(context)
        return await update.message.reply_text(
            f"نوع عملیات برای کاربر {target} را انتخاب کن:",
            reply_markup=InlineKeyboardMarkup([[
                InlineKeyboardButton("➕ افزایش سکه", callback_data=f"adm:wallet:plus:{target}"),
                InlineKeyboardButton("➖ کاهش سکه", callback_data=f"adm:wallet:minus:{target}"),
            ]]),
        )
    if flow == "admin_wallet_amount":
        if not msg.isascii() or not msg.isdigit() or int(msg) <= 0 or int(msg) > 9_000_000_000_000_000:
            return await update.message.reply_text("مقدار باید عدد صحیح مثبت و در محدوده مجاز باشد.")
        context.user_data["admin_wallet_amount"] = int(msg)
        set_flow(context, "admin_wallet_reason")
        return await update.message.reply_text("دلیل افزایش/کاهش سکه را بنویس (حداکثر ۱۲۰ نویسه).")
    if flow == "admin_wallet_reason":
        if not msg or len(msg) > 120:
            return await update.message.reply_text("دلیل الزامی است و باید حداکثر ۱۲۰ نویسه باشد.")
        target = context.user_data.get("admin_wallet_target")
        amount = context.user_data.get("admin_wallet_amount")
        direction = context.user_data.get("admin_wallet_direction", "plus")
        if not target or not amount:
            clear_flow(context)
            return await update.message.reply_text("درخواست منقضی شده است؛ دوباره از پنل مدیریت شروع کن.")
        signed_amount = int(amount) if direction == "plus" else -int(amount)
        context.user_data["admin_wallet_reason"] = msg
        clear_flow(context)
        return await update.message.reply_text(
            f"⚠️ <b>تأیید نهایی تغییر کیف پول</b>\nکاربر: <code>{target}</code>\n"
            f"تغییر: <b>{signed_amount:+,} سکه</b>\nدلیل: {html.escape(msg)}\n\nآیا عملیات انجام شود؟",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([[
                InlineKeyboardButton("✅ تأیید عملیات", callback_data="adm:wallet:confirm"),
                InlineKeyboardButton("❌ لغو", callback_data="adm:wallet:cancel"),
            ]]),
        )


    if flow == "ticket_message":
        return await save_ticket(update, context, msg)
    if flow in ("ticket_reply_user", "ticket_reply_admin"):
        ticket_id = context.user_data.pop("ticket_reply_id", None)
        purchase_request_id = context.user_data.pop("purchase_reply_request_id", None)
        clear_flow(context)
        if not ticket_id:
            return await update.message.reply_text("درخواست پاسخ منقضی شده است. دوباره تیکت را باز کن.")
        if flow == "ticket_reply_admin" and not admin(uid):
            return await update.message.reply_text("⛔ فقط مدیر اصلی می‌تواند پاسخ ارسال کند.")
        result = await save_ticket_reply(
            update, context, int(ticket_id), msg,
            "admin" if flow == "ticket_reply_admin" else "user"
        )
        if purchase_request_id:
            log.info("Admin reply sent for coin purchase request_id=%s ticket_id=%s", purchase_request_id, ticket_id)
        return result
    if flow == "ad_channel":
        return await verify_channel_ad_setup(update, context, msg)
    if flow == "ad_budget":
        return await submit_channel_ad(update, context, msg)
    if flow == "buy_custom_amount":
        clear_flow(context)
        if not msg.isdecimal() or len(msg) > 16:
            return await update.message.reply_text("⛔ فقط یک عدد صحیح معتبر بفرست؛ متن، اعشار و عدد منفی پذیرفته نیست.")
        amount = int(msg)
        if amount < 100 or amount > PURCHASE_MAX_COINS:
            return await update.message.reply_text(
                "⛔ تعداد واردشده کمتر از حداقل مجاز است یا از محدوده امن پردازش خارج شده؛ "
                "لطفاً تعداد معتبرتری وارد کن و دوباره از فروشگاه شروع کن."
            )
        price = calculate_coin_purchase(amount, purchase_type="bulk")
        discount = bulk_discount_percent(amount)
        rid, created = await create_coin_purchase_request(context, uid, amount, price, purchase_type="bulk")
        return await update.message.reply_text(
            f"🧾 <b>خلاصه درخواست خرید #{rid}</b>\n"
            f"تعداد سکه: <b>{amount:,}</b>\nقیمت پایه هر سکه: <b>۱٬۰۰۰ تومان</b>\n"
            f"مبلغ بدون تخفیف: <s>{amount * 1000:,} تومان</s>\n"
            f"تخفیف: <b>{discount}٪</b>\nمبلغ نهایی: <b>{price:,} تومان</b>\n"
            f"وضعیت: {'ثبت شد و در انتظار بررسی است' if created else 'درخواست مشابه از قبل در انتظار بررسی است'}\n\n"
            f"برای پرداخت با پشتیبانی {SUPPORT_USERNAME} هماهنگ کن؛ تا تأیید مدیر، سکه‌ای اضافه نمی‌شود.",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([
                [InlineKeyboardButton("💬 پیام درباره همین خرید", callback_data=f"purchase:chat:{rid}")],
                [InlineKeyboardButton("🧾 درخواست‌های خرید من", callback_data="purchase:mine")],
            ]),
        )

    if flow == "campaign_title":
        if not msg or len(msg) > 80:
            return await update.message.reply_text("عنوان باید بین ۱ تا ۸۰ نویسه باشد.")
        context.user_data["campaign_title"] = msg
        set_flow(context, "campaign_target")
        return await update.message.reply_text("لینک یا آیدی مقصد تبلیغ رو بفرست:")
    if flow == "campaign_target":
        if len(msg) > 200 or not re.match(r"^(https?://[^\s]+|@[A-Za-z0-9_]{5,})$", msg):
            return await update.message.reply_text("یک لینک معتبر با https:// یا آیدی مثل @channel بفرست.")
        context.user_data["campaign_target"] = msg
        set_flow(context, "campaign_description")
        return await update.message.reply_text("توضیحات تبلیغ و جزئیات موردنظرت رو بنویس:")
    if flow == "campaign_description":
        if len(msg) < 5 or len(msg) > 1000:
            return await update.message.reply_text("توضیحات باید بین ۵ تا ۱۰۰۰ نویسه باشد.")
        title = context.user_data.pop("campaign_title")
        target = context.user_data.pop("campaign_target")
        clear_flow(context)
        with db() as c:
            cur = c.execute(
                "INSERT INTO campaigns(user_id,title,target,description,created_at) VALUES(?,?,?,?,?)",
                (uid, title, target, msg, now()),
            )
            cid = cur.lastrowid
        if ADMIN_ID:
            await safe_send(
                context, ADMIN_ID,
                f"📣 تبلیغ جدید #{cid}\nکاربر: {uid}\nعنوان: {title}\nهدف: {target}\n"
                f"توضیحات: {msg}\nبرای بررسی /pending",
            )
        return await update.message.reply_text(
            f"✅ درخواست تبلیغ #{cid} ثبت شد و پس از بررسی مدیر اعلام نتیجه می‌شود.",
            reply_markup=main_keyboard(),
        )

    await update.message.reply_text("از دکمه‌های منوی پایین استفاده کن یا /help رو بزن.", reply_markup=main_keyboard())


async def error_handler(update, context):
    log.error("Unhandled bot error", exc_info=context.error)

async def channel_ad_completion_retry_loop(app):
    """Retry completion notifications and leaving channels after restarts/transient API errors."""
    while True:
        try:
            with db() as c:
                rows = c.execute(
                    "SELECT id FROM channel_ads WHERE status='completed' ORDER BY id DESC LIMIT 200"
                ).fetchall()
            for row in rows:
                await finish_channel_ad_if_ready(app.bot, int(row["id"]))
        except Exception:
            log.exception("Channel-ad completion retry sweep failed")
        await asyncio.sleep(60)


async def application_startup(app):
    app.create_task(channel_ad_completion_retry_loop(app))


# -------------------- APPLICATION --------------------
def main():
    init_db()
    app = Application.builder().token(BOT_TOKEN).post_init(application_startup).build()
    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("register", register_cmd))
    app.add_handler(CommandHandler("login", login_cmd))
    app.add_handler(CommandHandler("logout", logout_cmd))
    app.add_handler(TypeHandler(Update, registration_gate), group=-1)
    app.add_handler(CommandHandler("help", help_cmd))
    app.add_handler(CommandHandler("cancel", cancel_cmd))
    app.add_handler(CommandHandler("profile", profile_cmd))
    app.add_handler(CommandHandler("mytickets", my_tickets))
    app.add_handler(CommandHandler("setname", setname))
    app.add_handler(CommandHandler("admin", admin_cmd))
    app.add_handler(CommandHandler("stats", stats_cmd))
    app.add_handler(CommandHandler("addtask", addtask_cmd))
    app.add_handler(CommandHandler("deltask", deltask_cmd))
    app.add_handler(CommandHandler("broadcast", broadcast_cmd))
    app.add_handler(CommandHandler("pending", pending_cmd))
    app.add_handler(CommandHandler("purchases", purchases_cmd))
    app.add_handler(CommandHandler("tickets", tickets_cmd))
    app.add_handler(CommandHandler("replyticket", replyticket_cmd))
    app.add_handler(CommandHandler("closeticket", closeticket_cmd))
    app.add_handler(CallbackQueryHandler(callback_handler))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, text_handler))
    app.add_error_handler(error_handler)
    app.run_webhook(
        listen="0.0.0.0",
        port=PORT,
        url_path=WEBHOOK_SECRET,
        webhook_url=f"{WEBHOOK_BASE_URL}/{WEBHOOK_SECRET}",
        secret_token=WEBHOOK_SECRET,
        drop_pending_updates=True,
    )


if __name__ == "__main__":
    main()
