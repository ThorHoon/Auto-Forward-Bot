import asyncio

try:
    asyncio.get_event_loop()
except RuntimeError:
    asyncio.set_event_loop(asyncio.new_event_loop())

import os
import json
import time
import html
import logging
import sqlite3
import random
import re
import shutil
import uuid
from pathlib import Path
from contextlib import closing
from pyrogram import Client, filters, idle, raw, enums
from pyrogram.handlers import MessageHandler
from pyrogram.errors import (
    FloodWait,
    SessionPasswordNeeded,
    PhoneCodeInvalid,
    PhoneCodeExpired,
    PhoneNumberInvalid,
    PasswordHashInvalid,
    AuthKeyUnregistered,
    SessionRevoked,
    UserDeactivated,
    UserDeactivatedBan,
)
# ---------------------------------------------------------------------------
# FIX 1: Pyrogram 2.0.106 naye Telegram channel IDs ko "Peer id invalid" bol
# deta hai (MIN_CHANNEL_ID sirf -1002147483647 tak tha). Naye channels/groups
# ki ID 2147483647 se badi hoti hai (jaise -1003966566917), isliye range badhayi.
# ---------------------------------------------------------------------------
import pyrogram.utils as _pyro_utils

_pyro_utils.MIN_CHANNEL_ID = -1007852516352
if getattr(_pyro_utils, "MAX_CHANNEL_ID", None) is None:
    _pyro_utils.MAX_CHANNEL_ID = -1000000000000


from pyrogram.types import (
    InlineKeyboardMarkup,
    InlineKeyboardButton,
    BotCommand,
    BotCommandScopeChat,
    BotCommandScopeAllPrivateChats,
)

def require_env(name):
    value = os.getenv(name, "").strip()
    if not value:
        raise SystemExit(f"Environment variable {name} set nahi hai.")
    return value


API_ID = int(require_env("API_ID"))
API_HASH = require_env("API_HASH")
BOT_TOKEN = require_env("BOT_TOKEN")
OWNER_ID = int(require_env("OWNER_ID"))

BASE_DIR = Path(os.getenv("BOT_DATA_DIR", "."))
BASE_DIR.mkdir(parents=True, exist_ok=True)
DOWNLOAD_ROOT = BASE_DIR / "downloads"
THUMB_ROOT = BASE_DIR / "thumbnails"
DB_PATH = Path(os.getenv("DB_PATH", str(BASE_DIR / "forwarder.sqlite3")))
GIB = 1024 ** 3

QUEUE_MAX_ATTEMPTS = 5
QUEUE_RETRY_BACKOFF = 15
QUEUE_IDLE_TIMEOUT = 20
QUEUE_RETENTION_SECONDS = 7 * 86400
CATCHUP_LIMIT = 2000
WARMUP_MAX_WAIT = 180
HEAVY_FILE_BYTES = 10 * 1024 * 1024
HEARTBEAT_INTERVAL = 60
COMPENSATION_THRESHOLD = 300
# Isse lamba "downtime" aksar purane/restore hue database ki nishani hai.
MAX_COMPENSATION_SECONDS = int(os.getenv("MAX_COMPENSATION_HOURS", "72")) * 3600
RESOLVE_FAILURE_TTL = 300
PEER_SYNC_LIMIT = 200
PEER_SYNC_COOLDOWN = 20
PROGRESS_MIN_INTERVAL = 1.5
PROGRESS_MIN_PERCENT_STEP = 5.0
LARGE_FILE_DIRECT_COPY_BYTES = 50 * 1024 * 1024
NAME_SYNC_INTERVAL = 1800
MIRROR_TIMEOUT = 1800
MIRROR_ERROR_COOLDOWN = 3600
# False => owner mirror receives the original post (no worker watermark /
# removals / replacements). Set True to mirror the exact filtered version.
MIRROR_APPLY_ROUTE_FILTERS = False

PIPE_DELIVERED = "DELIVERED"
PIPE_SKIPPED = "SKIPPED"
PIPE_HELD = "HELD"
PIPE_DEFER = "DEFER"
PIPE_FAILED = "FAILED"

# When True, thumbnail override and footer watermark are PRO-only features.
PRO_ONLY_FEATURES = True

DEFAULT_PRICES = {
    "basic_3_days": "70 INR",
    "basic_7_days": "150 INR",
    "basic_1_month": "450 INR",
    "basic_3_months": "1200 INR",
    "basic_6_months": "2250 INR",
    "basic_12_months": "4500 INR",
    "pro_3_days": "120 INR",
    "pro_7_days": "250 INR",
    "pro_1_month": "650 INR",
    "pro_3_months": "1800 INR",
    "pro_6_months": "3200 INR",
    "pro_12_months": "6000 INR",
}

DURATION_SECONDS = {
    "3_days": 3 * 86400,
    "7_days": 7 * 86400,
    "1_month": 30 * 86400,
    "3_months": 90 * 86400,
    "6_months": 180 * 86400,
    "12_months": 365 * 86400,
}

DURATION_LABELS = {
    "1_day": "1 Day",
    "3_days": "3 Days",
    "7_days": "7 Days",
    "1_month": "1 Month",
    "3_months": "3 Months",
    "6_months": "6 Months",
    "12_months": "12 Months",
}

OWNER_COMMANDS = [
    BotCommand("start", "🤖 Admin master control panel active"),
    BotCommand("set_price", "💳 Live dynamically update product tier price grids"),
    BotCommand("set_quota", "⚙️ Live adjustment matrix values for Basic/Pro allocations"),
    BotCommand("approve", "🎟️ Validate license key allocations elements"),
    BotCommand("worker_list", "🗂️ View registered connected userbot sessions matrix"),
    BotCommand("worker_routes", "🧭 View a worker's routes: /worker_routes <worker_no>"),
    BotCommand("mirror_route", "🪞 Mirror worker route data to your chat"),
    BotCommand("stop_mirror", "🛑 Stop owner mirror: /stop_mirror <worker_no> [route_no|all]"),
    BotCommand("remove_worker", "🗑️ Permanently clear worker data records nodes"),
    BotCommand("logout_worker", "🚪 Force logout a specific worker session"),
    BotCommand("owner_upi", "👑 Dynamic update dashboard payment destination parameters"),
    BotCommand("status", "📊 Check structural global global metric variables counters"),
]

USER_COMMANDS = [
    BotCommand("start", "🤖 Bot control panel active"),
    BotCommand("plans", "🎁 Claim Free Trial or check paid dynamic rates"),
    BotCommand("login", "📲 Connect network userbot instance safely via OTP/2FA"),
    BotCommand("add", "📥 Setup custom thread mapping routing blueprints rules"),
    BotCommand("my_profile", "👤 Check user subscription allocation stats registers"),
    BotCommand("my_chats", "📋 Apne channels/groups ki sahi ID list dekhein"),
    BotCommand("routes_list", "🗂️ View configured active mapping connections channels"),
    BotCommand("del_route", "❌ Delete a specific pipeline profile layout map"),
    BotCommand("status", "⚙️ Live monitor active message flow progress counters"),
    BotCommand("logout", "🚪 Terminate userbot server tokens cache session"),
    BotCommand("terms", "📜 Terms and conditions"),
]

LOGIN_REQUIRED_PURCHASE_TEXT = (
    "❌ Access Blocked: Subscription purchase gateway triggers can only be "
    "unlocked AFTER successful login validation. Please complete your account "
    "mapping link via /login command first before choosing a paid package tier!"
)

LOGIN_PHONE_PROMPT = (
    "📲 **LOGIN — STEP 1/3: Mobile Number**\n\n"
    "Apna Telegram number **country code ke saath** bhejein:\n"
    "✅ Sahi: `+919876543210`\n"
    "❌ Galat: `9876543210` (country code nahi hai)\n\n"
    "ℹ️ Number wahi ho jo is Telegram account me chal raha hai.\n"
    "ℹ️ Aage OTP aayega — Telegram app ki official chat **Telegram** me "
    "(ya SMS se). OTP jaldi bhejna, kuch minute me expire ho jata hai."
)

OTP_PROMPT = (
    "📥 **LOGIN — STEP 2/3: OTP Code**\n\n"
    "Telegram app me aaya code **spaces ke saath** bhejein:\n"
    "✅ Sahi: `1 2 3 4 5`\n"
    "❌ Galat: `12345` — Telegram aisa code turant invalid kar deta hai "
    "(PHONE_CODE_EXPIRED).\n\n"
    "⏳ Code expire ho jaye to /login dobara karein."
)

LOGIN_2FA_PROMPT = (
    "🔒 **LOGIN — STEP 3/3: Two-Step Verification (2FA)**\n\n"
    "Aapke account par cloud password laga hai. Wo password **bilkul waisa hi** "
    "bhejein jaisa aapne set kiya tha (capital/small letters aur symbols same).\n"
    "ℹ️ OTP ki tarah spaces mat lagayein — password me jo characters hain "
    "wahi bhejein.\n"
    "💡 Bhool gaye? Telegram → Settings → Privacy & Security → "
    "Two-Step Verification se recovery karein."
)

LOGIN_SUCCESS_NOTE = (
    "\n\nℹ️ Telegram 'New login' alert dikhaye to us session ko **Terminate "
    "mat karein**, warna userbot disconnect ho jayega."
)

MODE_PROMPT = (
    "⚙️ **Step 3/7: Select Forwarding Mode:**\n\n"
    "1️⃣ `tag` — Forward **tag ke saath** (source me forwarding allowed ho)\n"
    "2️⃣ `notag` — Forward **bina tag ke**, simple post (source me forwarding "
    "allowed ho, copy-paste nahi)\n"
    "3️⃣ `copy` — Download & upload karke copy (protected source me bhi)\n"
    "4️⃣ `auto` — Pehle tag-forward; forwarding band ho to **apne aap Copy "
    "mode** me switch\n\n"
    "👉 Type: `tag` | `notag` | `copy` | `auto`"
)

TERMS_TEXT = (
    "📜 **TERMS & CONDITIONS** 📜\n\n"
    "✨ **1. User Responsibility:** We are not responsible for users' "
    "activities and do not promote copyright infringement or unauthorized "
    "use of copyrighted content. Users are solely responsible for their "
    "actions.\n\n"
    "✨ **2. Service Availability:** We always try to provide smooth service. "
    "If any interruption or downtime occurs from our side, we will "
    "compensate users with extra subscription time, limits, or equivalent "
    "benefits.\n\n"
    "✨ **3. Authorization & Ban:** We reserve the right to authorize, "
    "restrict, or ban any user at our discretion. If a user is found or "
    "suspected of suspicious, abusive, or unauthorized activities, we may "
    "take action without prior notice.\n\n"
    "✨ **4. /plans Command:** Purchasing a subscription does not guarantee "
    "authorization for the\n"
    "```\n/plans\n```\n"
    "command. Access is subject to our approval and discretion.\n\n"
    "✨ **5. Agreement:** By purchasing or using our services, you agree to "
    "all the above Terms & Conditions.."
)

TERMS_AGREED_TEXT = (
    "✅ **Terms & Conditions Accepted!**\n"
    "Aapko ab bot use karne ka poora access mil gaya hai. "
    "Shuru karne ke liye /plans ya /add use karein."
)

TERMS_DECLINED_TEXT = (
    "🚫 **Terms & Conditions Declined.**\n"
    "Terms ke bina aapko bot use karne ki permission nahi hai aur aapka "
    "userbot forwarding pause kar diya gaya hai.\n"
    "Agar aap apna session delete karna chahte hain to /logout karein. "
    "Sahmat hone par /terms se dobara Agree kar sakte hain."
)

TERMS_BLOCKED_TEXT = (
    "🚫 Aapne Terms & Conditions decline kiye hain, isliye bot use karne "
    "ki permission nahi hai. Agar aap sahmat hain to /terms dabakar "
    "'Agree' karein."
)

USER_DB = {}
WIZARD_STATE = {}
LOGIN_STATE = {}
OWNER_TRANSFER_STATE = {}
PAYMENT_STATE = {}
ACTIVE_WORKER_CLIENTS = {}
HOLD_QUEUES = {}
WORKER_LIVE_TELEMETRY = {}
PROGRESS_STATE = {}
FORUM_INFO = {}
FORUM_INFO_TTL = 600
HISTORY_SCAN_MAX = 30000
USER_LOCKS = {}
START_LOCKS = {}
DECIDED_PAYMENTS = set()
PAYMENT_CACHE = {"upi": "owner@upi", "qr": "None"}
OWNER_CLIENT_INSTANCE = None

FORWARD_MODES = ("tag", "notag", "copy", "auto")
MODE_LABELS = {
    "tag": "Forward with Tag",
    "notag": "Forward without Tag",
    "copy": "Copy (Download & Upload)",
    "auto": "Auto (Forward, then Copy fallback)",
}
PEER_WARMUP_LIMIT = 1000
BLOCK_NOTICE_COOLDOWN = 6 * 3600
BLOCK_NOTICE_TS = {}
RESOLVE_CACHE = {}
QUEUE_TASKS = {}
QUEUE_EVENTS = {}
QUEUE_ATTEMPTS = {}
CATCHUP_GATES = {}
WARMUP_STARTED = {}
WARMED_UP = set()
RECENT_INGESTED = set()
INGEST_LOCK = asyncio.Lock()
LAST_ALIVE = 0.0
COMPENSATED_USERS = {}
NEXT_SEND_AFTER = {}
RESOLVE_FAILURES = {}
PEER_SYNC_TS = {}
LAST_DELIVERY_ERROR = {}
NAME_SYNC_TS = {}
MIRROR_ERROR_TS = {}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
LOGGER = logging.getLogger("saas-forwarder")

bot_app = Client(
    "universal_saas_control_bot",
    api_id=API_ID,
    api_hash=API_HASH,
    bot_token=BOT_TOKEN,
    workdir=str(BASE_DIR),
    max_concurrent_transmissions=5,
    sleep_threshold=60,
)

STEP7_PROMPT = (
    "⏳ **Step 7/7: Historical Data Scraper background archives "
    "migration options:**\n"
    "👉 Type `ALL` | integers counters bounds | `No` to activate "
    "tracking loop."
)


# ---------------------------------------------------------------------------
# Database layer
# ---------------------------------------------------------------------------

def connect_db():
    connection = sqlite3.connect(DB_PATH, timeout=30)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA journal_mode=WAL")
    connection.execute("PRAGMA foreign_keys=ON")
    return connection


def ensure_column(db, table, column, ddl):
    existing = [
        r["name"] for r in db.execute(f"PRAGMA table_info({table})").fetchall()
    ]
    if column not in existing:
        db.execute(f"ALTER TABLE {table} ADD COLUMN {column} {ddl}")


def init_db():
    with closing(connect_db()) as db:
        db.executescript("""
            CREATE TABLE IF NOT EXISTS users (
                user_id INTEGER PRIMARY KEY,
                name TEXT NOT NULL DEFAULT '',
                username TEXT NOT NULL DEFAULT '',
                tier TEXT NOT NULL DEFAULT 'free',
                subscription_active INTEGER NOT NULL DEFAULT 0,
                expiry_time REAL NOT NULL DEFAULT 0,
                plan_subscribed_on REAL NOT NULL DEFAULT 0,
                last_free_trial_claimed REAL NOT NULL DEFAULT 0,
                allowed_daily_gb REAL NOT NULL DEFAULT 1,
                remaining_today_bytes INTEGER NOT NULL DEFAULT 1073741824,
                session_string TEXT DEFAULT NULL,
                usage_day TEXT NOT NULL DEFAULT '',
                plan_duration TEXT NOT NULL DEFAULT '',
                phone_number TEXT NOT NULL DEFAULT '',
                terms_status TEXT NOT NULL DEFAULT '',
                terms_time REAL NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS settings (
                setting_key TEXT PRIMARY KEY,
                setting_value TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS routes (
                route_id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER NOT NULL,
                source_chat TEXT NOT NULL,
                source_topics TEXT NOT NULL,
                dest_chat TEXT NOT NULL,
                dest_topics TEXT NOT NULL,
                mode TEXT NOT NULL,
                replacements TEXT NOT NULL DEFAULT '{}',
                removals TEXT NOT NULL DEFAULT '[]',
                thumbnail TEXT DEFAULT NULL,
                watermark TEXT NOT NULL DEFAULT '',
                history_range TEXT DEFAULT NULL,
                source_name TEXT DEFAULT '',
                dest_name TEXT DEFAULT '',
                FOREIGN KEY (user_id) REFERENCES users(user_id)
                    ON DELETE CASCADE
            );
            CREATE INDEX IF NOT EXISTS idx_routes_user ON routes(user_id);
            CREATE TABLE IF NOT EXISTS forwarding_queue (
                queue_id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER,
                route_id INTEGER,
                source_chat TEXT,
                dest_chat TEXT,
                message_id INTEGER,
                thread_id INTEGER,
                mode TEXT,
                status TEXT DEFAULT 'PENDING',
                timestamp REAL
            );
            CREATE INDEX IF NOT EXISTS idx_queue_user_status
                ON forwarding_queue(user_id, status, queue_id);
        """)
        # Rebuild the uniqueness constraint without source_chat so migrated
        # basic-group/supergroup IDs cannot enqueue the same message twice.
        db.execute("DROP INDEX IF EXISTS idx_queue_unique")
        db.execute("""
            DELETE FROM forwarding_queue
            WHERE queue_id NOT IN (
                SELECT MIN(queue_id) FROM forwarding_queue
                GROUP BY user_id, route_id, message_id
            )
        """)
        db.execute("""
            CREATE UNIQUE INDEX idx_queue_unique
            ON forwarding_queue(user_id, route_id, message_id)
        """)
        ensure_column(db, "users", "plan_duration", "TEXT NOT NULL DEFAULT ''")
        ensure_column(db, "users", "phone_number", "TEXT NOT NULL DEFAULT ''")
        ensure_column(db, "users", "terms_status", "TEXT NOT NULL DEFAULT ''")
        ensure_column(db, "users", "terms_time", "REAL NOT NULL DEFAULT 0")
        ensure_column(db, "routes", "source_name", "TEXT DEFAULT ''")
        ensure_column(db, "routes", "dest_name", "TEXT DEFAULT ''")
        db.execute("INSERT OR IGNORE INTO settings VALUES ('quota:basic', '7.0')")
        db.execute("INSERT OR IGNORE INTO settings VALUES ('quota:pro', '15.0')")
        db.execute(
            "INSERT OR IGNORE INTO settings VALUES ('payment:upi', 'owner@upi')"
        )
        db.execute("INSERT OR IGNORE INTO settings VALUES ('payment:qr', 'None')")
        for k, v in DEFAULT_PRICES.items():
            db.execute(
                "INSERT OR IGNORE INTO settings VALUES (?, ?)",
                (f"price:{k}", v),
            )
        db.commit()


def route_row_to_dict(row):
    return {
        "route_id": row["route_id"],
        "source_chat": row["source_chat"],
        "source_topics": json.loads(row["source_topics"]),
        "dest_chat": row["dest_chat"],
        "dest_topics": json.loads(row["dest_topics"]),
        "mode": row["mode"],
        "replacements": json.loads(row["replacements"]),
        "removals": json.loads(row["removals"]),
        "thumbnail": row["thumbnail"],
        "watermark": row["watermark"],
        "history_range": row["history_range"],
        "source_name": (
            row["source_name"] if "source_name" in row.keys() else ""
        ) or "",
        "dest_name": (
            row["dest_name"] if "dest_name" in row.keys() else ""
        ) or "",
    }


def load_user_routes(user_id):
    with closing(connect_db()) as db:
        rows = db.execute(
            "SELECT * FROM routes WHERE user_id=? ORDER BY route_id",
            (user_id,),
        ).fetchall()
    routes = []
    for row in rows:
        try:
            routes.append(route_row_to_dict(row))
        except Exception as e:
            LOGGER.error(
                "Skipping corrupt route %s for user %s: %s",
                row["route_id"], user_id, e,
            )
    return routes


def save_route(user_id, route):
    with closing(connect_db()) as db:
        cursor = db.execute(
            "INSERT INTO routes (user_id, source_chat, source_topics, "
            "dest_chat, dest_topics, mode, replacements, removals, "
            "thumbnail, watermark, history_range, source_name, dest_name) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                user_id,
                route["source_chat"],
                json.dumps(route["source_topics"]),
                route["dest_chat"],
                json.dumps(route["dest_topics"]),
                route["mode"],
                json.dumps(route["replacements"]),
                json.dumps(route["removals"]),
                route.get("thumbnail"),
                route.get("watermark", ""),
                route.get("history_range"),
                route.get("source_name") or "",
                route.get("dest_name") or "",
            ),
        )
        db.commit()
        return cursor.lastrowid


def delete_route_by_id(route_id):
    if route_id is None:
        return
    with closing(connect_db()) as db:
        db.execute("DELETE FROM routes WHERE route_id=?", (route_id,))
        db.commit()


def delete_all_routes(user_id):
    with closing(connect_db()) as db:
        db.execute("DELETE FROM routes WHERE user_id=?", (user_id,))
        db.commit()


def enqueue_forward_rows_bulk(uid, route, source_chat_id, items):
    if not items:
        return 0
    source_key = str(source_chat_id)
    route_id = route.get("route_id")
    merged = {int(mid): int(topic) for mid, topic in items}
    min_new = min(merged)
    inserted = 0
    with closing(connect_db()) as db:
        higher = db.execute(
            "SELECT * FROM forwarding_queue WHERE user_id=? AND route_id=? "
            "AND status='PENDING' AND message_id > ? "
            "ORDER BY message_id ASC",
            (uid, route_id, min_new),
        ).fetchall()
        carried = {row["message_id"]: row for row in higher}
        for row in higher:
            db.execute(
                "DELETE FROM forwarding_queue WHERE queue_id=?",
                (row["queue_id"],),
            )
        plan = {}
        for mid, topic in merged.items():
            plan[mid] = (
                str(route["dest_chat"]),
                topic,
                route.get("mode", "auto"),
                time.time(),
            )
        for mid, row in carried.items():
            plan.setdefault(
                mid,
                (row["dest_chat"], row["thread_id"], row["mode"], row["timestamp"]),
            )
        for mid in sorted(plan):
            dest_chat, thread_id, mode, stamp = plan[mid]
            cursor = db.execute(
                "INSERT OR IGNORE INTO forwarding_queue (user_id, route_id, "
                "source_chat, dest_chat, message_id, thread_id, mode, status, "
                "timestamp) VALUES (?, ?, ?, ?, ?, ?, ?, 'PENDING', ?)",
                (uid, route_id, source_key, dest_chat, mid, thread_id, mode, stamp),
            )
            if mid in merged and mid not in carried:
                inserted += max(cursor.rowcount, 0)
        db.commit()
    return inserted


def enqueue_forward_row(uid, route, source_chat_id, message_id, dest_topic):
    return enqueue_forward_rows_bulk(
        uid, route, source_chat_id, [(message_id, dest_topic)]
    ) > 0


def fetch_next_pending(uid):
    with closing(connect_db()) as db:
        return db.execute(
            "SELECT * FROM forwarding_queue WHERE user_id=? AND "
            "status='PENDING' ORDER BY queue_id ASC LIMIT 1",
            (uid,),
        ).fetchone()


def set_queue_status(queue_id, status):
    if queue_id is None:
        return
    with closing(connect_db()) as db:
        db.execute(
            "UPDATE forwarding_queue SET status=? WHERE queue_id=?",
            (status, queue_id),
        )
        db.commit()


def count_pending(uid):
    with closing(connect_db()) as db:
        row = db.execute(
            "SELECT COUNT(*) FROM forwarding_queue WHERE user_id=? AND "
            "status IN ('PENDING', 'HELD', 'PROCESSING')",
            (uid,),
        ).fetchone()
    return row[0]


def last_queued_message_id(uid, route_id):
    with closing(connect_db()) as db:
        row = db.execute(
            "SELECT MAX(message_id) FROM forwarding_queue WHERE user_id=? "
            "AND route_id=?",
            (uid, route_id),
        ).fetchone()
    return row[0] or 0


def skip_route_queue(route_id):
    if route_id is None:
        return
    with closing(connect_db()) as db:
        db.execute(
            "UPDATE forwarding_queue SET status='SKIPPED' WHERE route_id=? "
            "AND status IN ('PENDING', 'HELD')",
            (route_id,),
        )
        db.commit()


def purge_user_queue(uid, delete=False):
    with closing(connect_db()) as db:
        if delete:
            db.execute("DELETE FROM forwarding_queue WHERE user_id=?", (uid,))
        else:
            db.execute(
                "UPDATE forwarding_queue SET status='SKIPPED' WHERE "
                "user_id=? AND status IN ('PENDING', 'HELD')",
                (uid,),
            )
        db.commit()


def recover_queue_on_startup():
    with closing(connect_db()) as db:
        db.execute(
            "UPDATE forwarding_queue SET status='PENDING' WHERE status IN "
            "('HELD', 'PROCESSING')"
        )
        db.commit()
        row = db.execute(
            "SELECT COUNT(*) FROM forwarding_queue WHERE status='PENDING'"
        ).fetchone()
    return row[0]


def cleanup_old_queue_rows(today):
    if get_setting("queue:cleanup_day", "") == today:
        return
    set_setting("queue:cleanup_day", today)
    cutoff = time.time() - QUEUE_RETENTION_SECONDS
    with closing(connect_db()) as db:
        db.execute(
            "DELETE FROM forwarding_queue WHERE status IN "
            "('PROCESSED', 'SKIPPED', 'FAILED') AND timestamp < ?",
            (cutoff,),
        )
        db.commit()


def cleanup_route_files(route):
    thumb = route.get("thumbnail")
    if thumb and os.path.exists(thumb):
        try:
            os.remove(thumb)
        except Exception as e:
            LOGGER.warning("Could not remove thumbnail %s: %s", thumb, e)


def persist_remaining_bytes(user_id, value):
    try:
        with closing(connect_db()) as db:
            db.execute(
                "UPDATE users SET remaining_today_bytes=? WHERE user_id=?",
                (int(value), user_id),
            )
            db.commit()
    except Exception as e:
        LOGGER.error("Could not persist quota for %s: %s", user_id, e)


def sync_user_to_cache(user_id):
    with closing(connect_db()) as db:
        row = db.execute(
            "SELECT * FROM users WHERE user_id=?", (user_id,)
        ).fetchone()
    if not row:
        return
    USER_DB[user_id] = {
        "name": row["name"],
        "username": row["username"],
        "tier": row["tier"],
        "subscription_active": bool(row["subscription_active"]),
        "expiry_time": row["expiry_time"],
        "plan_subscribed_on": row["plan_subscribed_on"],
        "last_free_trial_claimed": row["last_free_trial_claimed"],
        "allowed_daily_gb": row["allowed_daily_gb"],
        "remaining_today_bytes": row["remaining_today_bytes"],
        "session_string": row["session_string"],
        "usage_day": row["usage_day"],
        "plan_duration": row["plan_duration"],
        "phone_number": row["phone_number"],
        "terms_status": row["terms_status"],
        "terms_time": row["terms_time"],
        "routes": load_user_routes(user_id),
    }


def get_setting(key, default=""):
    with closing(connect_db()) as db:
        row = db.execute(
            "SELECT setting_value FROM settings WHERE setting_key=?", (key,)
        ).fetchone()
        return row["setting_value"] if row else default


def set_setting(key, value):
    with closing(connect_db()) as db:
        db.execute(
            "INSERT INTO settings VALUES (?, ?) "
            "ON CONFLICT(setting_key) DO UPDATE SET "
            "setting_value=excluded.setting_value",
            (key, str(value)),
        )
        db.commit()


def delete_setting(key):
    with closing(connect_db()) as db:
        db.execute("DELETE FROM settings WHERE setting_key=?", (key,))
        db.commit()


def get_payment_details():
    PAYMENT_CACHE["upi"] = get_setting("payment:upi", "owner@upi")
    PAYMENT_CACHE["qr"] = get_setting("payment:qr", "None")
    return PAYMENT_CACHE["upi"], PAYMENT_CACHE["qr"]


def get_price(tier, slab):
    key = f"{tier}_{slab}"
    return get_setting(f"price:{key}", DEFAULT_PRICES.get(key, "N/A"))


def get_user_lock(uid):
    if uid not in USER_LOCKS:
        USER_LOCKS[uid] = asyncio.Lock()
    return USER_LOCKS[uid]


def ensure_user_profile(user):
    with closing(connect_db()) as db:
        db.execute(
            "INSERT OR IGNORE INTO users (user_id, name, username) "
            "VALUES (?, ?, ?)",
            (
                user.id,
                user.first_name or "",
                f"@{user.username}" if user.username else "",
            ),
        )
        db.commit()
    if user.id not in USER_DB:
        sync_user_to_cache(user.id)


def is_subscription_live(user):
    if not user:
        return False
    return bool(user["subscription_active"]) and user["expiry_time"] > time.time()


def is_logged_in(uid):
    return bool(USER_DB.get(uid, {}).get("session_string"))


def is_terms_declined(user):
    return bool(user) and user.get("terms_status") == "declined"


def format_ts(value):
    if not value or value <= 0:
        return "N/A"
    return time.strftime("%d-%b-%Y %I:%M %p", time.localtime(value))


def format_countdown(seconds):
    seconds = max(0, int(seconds))
    days, rem = divmod(seconds, 86400)
    hours, rem = divmod(rem, 3600)
    minutes = rem // 60
    return f"{days}d {hours}h {minutes}m"


def clean_otp(raw_text):
    return "".join(ch for ch in raw_text if ch.isdigit())


async def send_long_text(message, text):
    chunk = ""
    for line in text.split("\n"):
        if len(chunk) + len(line) + 1 > 3500:
            await message.reply_text(chunk)
            chunk = ""
        chunk += line + "\n"
    if chunk.strip():
        await message.reply_text(chunk)


# ---------------------------------------------------------------------------
# Terms & Conditions: post builder, gate checks, response handling
# ---------------------------------------------------------------------------

def terms_keyboard():
    return InlineKeyboardMarkup([
        [InlineKeyboardButton(
            "✅ Agree with Terms and Conditions",
            callback_data="terms_agree",
        )],
        [InlineKeyboardButton(
            "❌ Don't Agree with Terms and Conditions",
            callback_data="terms_decline",
        )],
    ])


def build_terms_text(status_line=None):
    if status_line:
        return f"{TERMS_TEXT}\n\n{status_line}"
    return TERMS_TEXT


async def send_terms_post(chat_id):
    try:
        await bot_app.send_message(
            chat_id=chat_id,
            text=build_terms_text(),
            reply_markup=terms_keyboard(),
        )
    except Exception as e:
        LOGGER.error("Could not send terms post to %s: %s", chat_id, e)


def terms_block_reason(uid):
    if uid == OWNER_ID:
        return None
    user = USER_DB.get(uid)
    if not user:
        return None
    status = user.get("terms_status", "")
    if status == "declined":
        return "declined"
    if status != "agreed" and user.get("session_string"):
        return "pending"
    return None


async def enforce_terms_gate_message(message):
    ensure_user_profile(message.from_user)
    uid = message.from_user.id
    reason = terms_block_reason(uid)
    if reason is None:
        return True
    if reason == "declined":
        await message.reply_text(TERMS_BLOCKED_TEXT)
    else:
        await message.reply_text(
            "📜 Bot use karne se pehle Terms & Conditions accept karna "
            "zaroori hai. Neeche Agree ya Don't Agree choose karein:"
        )
        await send_terms_post(uid)
    return False


async def enforce_terms_gate_callback(cb):
    ensure_user_profile(cb.from_user)
    uid = cb.from_user.id
    reason = terms_block_reason(uid)
    if reason is None:
        return True
    await cb.answer()
    if reason == "declined":
        await cb.message.reply_text(TERMS_BLOCKED_TEXT)
    else:
        await cb.message.reply_text(
            "📜 Bot use karne se pehle Terms & Conditions accept karna "
            "zaroori hai."
        )
        await send_terms_post(uid)
    return False


async def handle_terms_response(cb, agreed):
    uid = cb.from_user.id
    ensure_user_profile(cb.from_user)
    status = "agreed" if agreed else "declined"
    with closing(connect_db()) as db:
        db.execute(
            "UPDATE users SET terms_status=?, terms_time=? WHERE user_id=?",
            (status, time.time(), uid),
        )
        db.commit()
    sync_user_to_cache(uid)
    if agreed:
        await cb.message.edit_text(TERMS_AGREED_TEXT)
        await cb.answer("✅ Terms accepted")
        await start_worker_from_session(uid)
        return
    WIZARD_STATE.pop(uid, None)
    PAYMENT_STATE.pop(uid, None)
    await discard_login_state(uid)
    if uid in ACTIVE_WORKER_CLIENTS:
        await stop_worker_client(ACTIVE_WORKER_CLIENTS[uid])
        del ACTIVE_WORKER_CLIENTS[uid]
    await cb.message.edit_text(TERMS_DECLINED_TEXT)
    await cb.answer("🚫 Terms declined")


# ---------------------------------------------------------------------------
# Chat matching helpers (used by live forwarding and historical dump)
# ---------------------------------------------------------------------------

def normalize_chat_ref(ref):
    ref = str(ref).strip()
    for prefix in (
        "https://t.me/", "http://t.me/", "https://telegram.me/",
        "http://telegram.me/", "t.me/", "telegram.me/",
    ):
        if ref.lower().startswith(prefix):
            ref = ref[len(prefix):]
            break
    parts = [p for p in ref.split("/") if p]
    if len(parts) >= 2 and parts[0].lower() == "c" and parts[1].isdigit():
        return f"-100{parts[1]}"
    if parts:
        ref = parts[0]
    return ref.split("?")[0].lstrip("@").strip().lower()


def is_numeric_ref(text):
    stripped = str(text).strip()
    return stripped.lstrip("-").isdigit()


def candidate_chat_ids(ref):
    cleaned = normalize_chat_ref(ref)
    if not is_numeric_ref(cleaned):
        return []
    value = int(cleaned)
    if value == 0:
        return []
    if value > 0:
        return [value, int(f"-100{value}"), -value]
    if cleaned.startswith("-100") and len(cleaned) >= 11:
        return [value]
    return [value, int(f"-100{abs(value)}")]


def lookup_candidates(ref):
    ids = candidate_chat_ids(ref)
    if ids:
        extra = []
        for candidate in list(ids):
            for alt in digit_swap_alternatives(candidate):
                if alt not in ids and alt not in extra:
                    extra.append(alt)
        return ids + extra
    cleaned = normalize_chat_ref(ref)
    return [cleaned] if cleaned else []


def chat_matches(chat, ref):
    cleaned = normalize_chat_ref(ref)
    if not cleaned:
        return False
    if is_numeric_ref(cleaned):
        return chat.id in candidate_chat_ids(cleaned)
    usernames = set()
    if getattr(chat, "username", None):
        usernames.add(chat.username.lower())
    for item in getattr(chat, "usernames", None) or []:
        name = getattr(item, "username", None)
        if name:
            usernames.add(name.lower())
    return cleaned in usernames


def route_source_matches(uid, chat, ref):
    resolved = RESOLVE_CACHE.get((uid, str(ref)))
    if resolved is not None:
        return chat.id == resolved
    return chat_matches(chat, ref)


async def fetch_forum_topic_ids(w_client, chat_id):
    """All topic IDs of a forum supergroup (raw API). Empty set on failure."""
    ids = set()
    try:
        peer = await w_client.resolve_peer(chat_id)
        channel = raw.types.InputChannel(
            channel_id=peer.channel_id, access_hash=peer.access_hash
        )
        offset_date = offset_id = offset_topic = 0
        for _ in range(50):
            result = await w_client.invoke(
                raw.functions.channels.GetForumTopics(
                    channel=channel,
                    offset_date=offset_date,
                    offset_id=offset_id,
                    offset_topic=offset_topic,
                    limit=100,
                )
            )
            topics = [t for t in result.topics if hasattr(t, "id")]
            if not topics:
                break
            ids.update(t.id for t in topics)
            if len(topics) < 100:
                break
            last = topics[-1]
            offset_topic = last.id
            offset_id = getattr(last, "top_message", 0) or 0
            by_id = {m.id: m for m in result.messages}
            last_msg = by_id.get(offset_id)
            offset_date = getattr(last_msg, "date", 0) or 0
    except Exception as e:
        LOGGER.debug("Forum topic list fetch failed for %s: %s", chat_id, e)
    return ids


async def detect_forum_chat(w_client, chat_id):
    """Remember whether a chat is a forum (+ its topic IDs).

    Messages coming from get_chat_history() do not reliably carry the forum
    flag or the topic list, so the thread resolver relies on this cache.
    """
    info = FORUM_INFO.get(chat_id)
    if info and time.time() - info["ts"] < FORUM_INFO_TTL:
        return info["is_forum"]
    try:
        chat = await w_client.get_chat(chat_id)
    except FloodWait:
        raise
    except Exception as e:
        LOGGER.debug("Forum detection failed for %s: %s", chat_id, e)
        return bool(info and info["is_forum"])
    is_forum = bool(getattr(chat, "is_forum", False))
    topics = await fetch_forum_topic_ids(w_client, chat.id) if is_forum else set()
    info = {
        "ts": time.time(),
        "is_forum": is_forum,
        "topics": topics,
        "chat_id": chat.id,
    }
    FORUM_INFO[chat.id] = info
    FORUM_INFO[chat_id] = info
    return is_forum


def get_message_thread_id(message):
    """Topic ID of a message: works for live updates AND get_chat_history().

    Returns 0 for non-forum chats and 1 (General topic) for forum messages
    that carry no topic information.
    """
    chat = message.chat
    cached = RAW_TOPIC_CACHE.pop((chat.id, message.id), None)
    if cached:
        return cached
    info = FORUM_INFO.get(chat.id)
    is_forum = (
        bool(getattr(chat, "is_forum", False))
        or bool(info and info["is_forum"])
        or getattr(message, "is_topic_message", None) is True
    )
    if not is_forum:
        return 0

    thread_id = getattr(message, "message_thread_id", None)
    if thread_id:
        return thread_id
    thread_id = getattr(message, "reply_to_top_message_id", None)
    if thread_id:
        return thread_id

    reply = getattr(message, "reply_to_message", None)
    if reply is not None:
        thread_id = getattr(reply, "message_thread_id", None)
        if thread_id:
            return thread_id
        thread_id = getattr(reply, "reply_to_top_message_id", None)
        if thread_id:
            return thread_id
        # Plain post inside a topic replies to the topic's service message.
        if getattr(reply, "forum_topic_created", None):
            return reply.id

    reply_id = getattr(message, "reply_to_message_id", None)
    if reply_id:
        flag = getattr(message, "is_topic_message", None)
        if flag is True:
            return reply_id          # reply_to_msg_id is the topic root
        if flag is False:
            return 1                 # plain reply inside General
        known_topics = info["topics"] if info else set()
        if known_topics:
            return reply_id if reply_id in known_topics else 1
        return reply_id              # legacy behaviour, topic list unknown
    return 1                         # forum message without reply_to = General


def match_route_topic(route, thread_id):
    topics = route["source_topics"]
    if thread_id in topics:
        return thread_id
    # Legacy: a route saved with topic 0 used to match the General topic.
    if thread_id == 1 and 0 in topics:
        return 0
    return None


def find_route_destination_topic(route, thread_id):
    key = match_route_topic(route, thread_id)
    if key is None:
        return None
    return route["dest_topics"][route["source_topics"].index(key)]


def is_forwardable_message(message):
    if getattr(message, "empty", False):
        return False
    if getattr(message, "service", None):
        return False
    return True


def is_self_loop_message(user, message):
    if not getattr(message, "outgoing", False):
        return False
    for route in user["routes"]:
        if chat_matches(message.chat, route["dest_chat"]):
            return True
    return False


# ---------------------------------------------------------------------------
# Userbot worker lifecycle: live listener, activation, restore, stop
# ---------------------------------------------------------------------------

def normalize_phone(raw_text):
    cleaned = "".join(ch for ch in raw_text if ch.isdigit() or ch == "+")
    has_plus = cleaned.startswith("+")
    digits = "".join(ch for ch in cleaned if ch.isdigit())
    if not 8 <= len(digits) <= 15:
        return None, "number ki length galat hai"
    if not has_plus and len(digits) <= 10:
        return None, "country code missing hai"
    return f"+{digits}", None


async def safe_delete(message):
    try:
        await message.delete()
    except Exception as e:
        LOGGER.debug("Could not delete user message: %s", e)


async def release_login_client(uid):
    state = LOGIN_STATE.get(uid)
    if not state:
        return
    client_instance = state.pop("client_instance", None)
    if client_instance is not None:
        try:
            await client_instance.disconnect()
        except Exception as e:
            LOGGER.warning("Login client release issue for %s: %s", uid, e)


def is_source_protected(message):
    chat_flag = getattr(message.chat, "has_protected_content", False)
    msg_flag = getattr(message, "has_protected_content", False)
    return bool(chat_flag or msg_flag)


def has_route_filters(profile):
    return bool(
        profile.get("removals")
        or profile.get("replacements")
        or profile.get("watermark")
    )


def tidy_text(text):
    """Remove gaps left behind after word removal / replacement.

    * trailing spaces of every line are stripped,
    * 3+ consecutive newlines are collapsed to a single blank line,
    * trailing empty lines / whitespace at the very end are dropped so the
      text ends exactly where the last real word is.
    """
    if not text:
        return ""
    text = "\n".join(line.rstrip() for line in str(text).split("\n"))
    text = re.sub(r"\n{3,}", "\n\n", text)
    return text.rstrip()


def sanitize_text_only(text, profile):
    """Apply removals + replacements only (no footer watermark).

    Used for file names, audio tags and poll text, where the route's
    watermark must never be appended.
    """
    text = "" if text is None else str(text)
    removals = profile.get("removals") or []
    replacements = profile.get("replacements") or {}
    for target in removals:
        text = text.replace(target, "")
    for match, sub in replacements.items():
        text = text.replace(match, sub)
    if removals or replacements:
        text = tidy_text(text)
    return text


def apply_route_filters(text, profile):
    text = sanitize_text_only(text or "", profile)
    if has_route_filters(profile):
        text = tidy_text(text)
    watermark = watermark_plain(profile)
    if watermark:
        text = f"{text}\n\n{watermark}" if text else watermark
    return text


# ---------------------------------------------------------------------------
# FIX 4: Links / hyperlinks (text_link, bold, italic, code...) preserve karna.
# Message ko HTML me convert karke bhejte hain, taaki kisi word par laga link
# (aur owner/worker watermark ka link) hamesha laga rahe.
# ---------------------------------------------------------------------------
WATERMARK_HTML_MARKER = "<!--html-->"
_HTML_TAG_RE = re.compile(r"(<[^>]*>)")
_EMPTY_TAG_RE = re.compile(r"<([a-zA-Z]+)(?:\s[^>]*)?>\s*</\1>")


def watermark_plain(profile):
    """Watermark ka plain text (filters ke bina wale paths ke liye)."""
    wm = profile.get("watermark") or ""
    if wm.startswith(WATERMARK_HTML_MARKER):
        return html.unescape(
            re.sub(r"<[^>]+>", "", wm[len(WATERMARK_HTML_MARKER):])
        )
    return wm


def watermark_html(profile):
    wm = profile.get("watermark") or ""
    if wm.startswith(WATERMARK_HTML_MARKER):
        return wm[len(WATERMARK_HTML_MARKER):]
    return html.escape(wm, quote=False)


def message_html(message):
    """Caption/text ko HTML me (links aur formatting ke saath) nikalta hai."""
    obj = message.caption or message.text
    if not obj:
        return ""
    try:
        return obj.html
    except Exception:
        return html.escape(str(obj), quote=False)


def sanitize_html_text(html_text, profile):
    """Removals + replacements sirf visible text par; tags/links untouched."""
    removals = profile.get("removals") or []
    replacements = profile.get("replacements") or {}
    if not (removals or replacements):
        return html_text
    parts = _HTML_TAG_RE.split(html_text)
    out = []
    for part in parts:
        if part.startswith("<") and part.endswith(">"):
            out.append(part)
            continue
        plain = html.unescape(part)
        for target in removals:
            plain = plain.replace(target, "")
        for match, sub in replacements.items():
            plain = plain.replace(match, sub)
        out.append(html.escape(plain, quote=False))
    result = "".join(out)
    prev = None
    while prev != result:  # removal ke baad bache khaali <a></a> hata do
        prev = result
        result = _EMPTY_TAG_RE.sub("", result)
    return tidy_text(result)


def apply_route_filters_html(html_text, profile):
    out = sanitize_html_text(html_text or "", profile)
    wm = watermark_html(profile)
    if wm:
        out = f"{out}\n\n{wm}" if out else wm
    return out


def fit_html(html_text, limit):
    """HTML ko visible-length `limit` tak kaat'ta hai, tags band karke."""
    visible = html.unescape(_HTML_TAG_RE.sub("", html_text))
    if len(visible) <= limit:
        return html_text
    budget = limit - 1
    out, stack, used = [], [], 0
    for part in _HTML_TAG_RE.split(html_text):
        if not part:
            continue
        if part.startswith("<") and part.endswith(">"):
            out.append(part)
            name = re.match(r"</?\s*([a-zA-Z0-9-]+)", part)
            if name:
                if part.startswith("</"):
                    if stack and stack[-1] == name.group(1):
                        stack.pop()
                elif not part.endswith("/>"):
                    stack.append(name.group(1))
            continue
        plain = html.unescape(part)
        if used + len(plain) <= budget:
            out.append(part)
            used += len(plain)
            continue
        out.append(html.escape(plain[: max(budget - used, 0)], quote=False))
        used = budget
        break
    out.append("…")
    for tag in reversed(stack):
        out.append(f"</{tag}>")
    return "".join(out)


def sanitize_file_name(file_name, profile):
    """Sanitize a file name while preserving its extension."""
    if not file_name:
        return None
    stem, ext = os.path.splitext(file_name)
    cleaned = sanitize_text_only(stem, profile)
    cleaned = cleaned.replace("/", "_").replace("\\", "_")
    cleaned = re.sub(r"[ \t]{2,}", " ", cleaned)
    cleaned = cleaned.strip(" _").rstrip(" ._")
    if not cleaned:
        cleaned = "file"
    return f"{cleaned}{ext}"


def sanitize_optional_text(text, profile):
    """Sanitize optional metadata (audio tags); keep None as None."""
    if text is None:
        return None
    return sanitize_text_only(text, profile)


def get_media_file_name(message):
    for attr in ("document", "video", "audio", "animation"):
        media_obj = getattr(message, attr, None)
        if media_obj and getattr(media_obj, "file_name", None):
            return media_obj.file_name
    return None


def message_needs_sanitized_rebuild(message, profile):
    """True when server-side copy_message would bypass route filters."""
    if not has_route_filters(profile):
        return False
    if message.poll:
        return True
    original = get_media_file_name(message)
    if original and sanitize_file_name(original, profile) != original:
        return True
    return False


def fit_text(text, limit):
    if len(text) <= limit:
        return text
    return text[: limit - 1] + "…"


def is_forward_restricted_error(error):
    compact = f"{type(error).__name__}{error}".upper().replace("_", "")
    compact = compact.replace(" ", "")
    return (
        "FORWARDSRESTRICTED" in compact
        or "NOFORWARDS" in compact
        or "PROTECTEDCONTENT" in compact
    )


def clear_resolve_cache(uid):
    for key in [k for k in RESOLVE_CACHE if k[0] == uid]:
        RESOLVE_CACHE.pop(key, None)
    for key in [k for k in RESOLVE_FAILURES if k[0] == uid]:
        RESOLVE_FAILURES.pop(key, None)


def thread_kwargs(thread_id):
    if (
        isinstance(thread_id, int)
        and not isinstance(thread_id, bool)
        and thread_id > 0
    ):
        return {"message_thread_id": thread_id}
    return {}


async def send_to_topic_safe(w_client, method_name, thread_id, **kwargs):
    """Send to a forum topic across Pyrogram versions, including Layer 158."""
    method = getattr(w_client, method_name)
    if not isinstance(thread_id, int) or isinstance(thread_id, bool) or thread_id <= 0:
        return await method(**kwargs)

    try:
        return await method(**kwargs, message_thread_id=thread_id)
    except TypeError as error:
        detail = str(error).lower()
        if "message_thread_id" not in detail and "unexpected keyword" not in detail:
            raise

    if method_name == "forward_messages":
        from_peer = await w_client.resolve_peer(kwargs["from_chat_id"])
        to_peer = await w_client.resolve_peer(kwargs["chat_id"])
        message_ids = kwargs["message_ids"]
        if isinstance(message_ids, int):
            message_ids = [message_ids]
        elif not isinstance(message_ids, (list, tuple)):
            message_ids = list(message_ids)
        result = await w_client.invoke(
            raw.functions.messages.ForwardMessages(
                from_peer=from_peer,
                id=list(message_ids),
                random_id=[random.getrandbits(63) for _ in message_ids],
                to_peer=to_peer,
                top_msg_id=thread_id,
            )
        )
        return result

    # Pyrogram 2.0.106 exposes reply_to_message_id on send/copy methods.
    return await method(**kwargs, reply_to_message_id=thread_id)


def is_peer_error(error):
    name = type(error).__name__.upper()
    if name in ("PEERIDINVALID", "CHANNELINVALID", "CHATIDINVALID"):
        return True
    text = str(error).upper().replace("_", " ")
    if isinstance(error, (ValueError, KeyError)):
        return "PEER ID INVALID" in text or "ID NOT FOUND" in text
    return (
        "PEER ID INVALID" in text
        or "CHANNEL INVALID" in text
        or "CHAT ID INVALID" in text
    )


def describe_error(error):
    detail = " ".join(str(error).split())[:100]
    name = type(error).__name__
    return f"{name}: {detail}" if detail else name


# ---------------------------------------------------------------------------
# FIX 5: Automatic error reporting. Koi bhi error aaye to user (aur owner) ko
# saaf Hinglish me bata deta hai: kya error aaya, kyun aaya, aur kya karna hai.
# ---------------------------------------------------------------------------
ERROR_REPORT_TS = {}
ERROR_REPORT_COOLDOWN = 30 * 60  # same error baar-baar spam na ho


def explain_error(error):
    """(short title, kaaran, solution) return karta hai."""
    raw_text = f"{type(error).__name__} {error}" if isinstance(error, BaseException) else str(error)
    t = raw_text.upper().replace("_", " ").replace(" ", "")
    rules = [
        (("SOURCENOTFOUND",),
         "Account is chat ka member nahi hai (ya ID galat hai)",
         "Aapke Telegram account ki chat list me (archive folder dekhkar bhi) ye chat mili hi nahi.",
         "Usi Telegram account se channel/group join karein. Sahi ID ke liye `/my_chats` bhejein aur wahan se ID copy karke route dobara /add karein."),
        (("PEERIDINVALID", "CHANNELINVALID", "CHATIDINVALID", "CHANNELPRIVATE", "USERNAMENOTOCCUPIED", "USERNAMEINVALID"),
         "Chat access / ID problem",
         "Account us chat ka member nahi hai, ya ID/@username galat hai (ya chat private/delete ho gayi).",
         "Us account se chat join karein, phir ID/@username check karke route dobara /add karein."),
        (("CHATWRITEFORBIDDEN", "CHATADMINREQUIRED", "CHATSENDMEDIAFORBIDDEN", "CHATSENDPLAINFORBIDDEN", "USERBANNEDINCHANNEL", "CHATRESTRICTED"),
         "Destination me post karne ki permission nahi",
         "Aapke account ko destination chat me message bhejne ki permission nahi hai (ya wahan ban/restrict hai).",
         "Destination me account ko admin banayein ya posting allow karein."),
        (("FORWARDSRESTRICTED", "NOFORWARDS", "PROTECTEDCONTENT"),
         "Source protected hai",
         "Source chat me 'Restrict saving content' on hai, isliye forward nahi ho sakta.",
         "Route ko `copy`/`auto` mode me dobara /add karein."),
        (("AUTHKEYUNREGISTERED", "SESSIONREVOKED", "USERDEACTIVATED", "SESSIONEXPIRED", "AUTHKEYDUPLICATED"),
         "Telegram session expire / logout",
         "Aapka Telegram login session band ho gaya hai (logout, ban ya kisi aur jagah login hone se).",
         "`/login` karke account dobara connect karein."),
        (("FLOODWAIT", "SLOWMODEWAIT", "FLOOD"),
         "Telegram rate-limit (FloodWait)",
         "Telegram ne kuch der ke liye bahut tez bhejne par rok lagayi hai.",
         "Kuch nahi karna, bot khud wait karke dobara bhejega."),
        (("TOPICCLOSED", "TOPICDELETED", "TOPICIDINVALID", "THREADID", "MESSAGETHREAD"),
         "Topic problem",
         "Destination/source ka topic band, delete ya galat ID wala hai.",
         "`/routes_list` me topic IDs check karke route sahi karein."),
        (("MESSAGETOOLONG", "CAPTIONTOOLONG", "ENTITYBOUNDSINVALID", "ENTITIESTOOLONG"),
         "Text/caption bahut lamba ya format galat",
         "Message ka text/caption Telegram ki limit se bada ho gaya (watermark judne ke baad) ya formatting invalid hai.",
         "Watermark chhota karein."),
        (("FILEREFERENCE", "MEDIAEMPTY", "MEDIAINVALID", "MESSAGEIDINVALID", "MESSAGEEMPTY"),
         "Media/message ab available nahi",
         "Source me wo post delete ho gayi ya file reference expire ho gaya.",
         "Aam taur par khud sahi ho jata hai; na ho to post source me dekhein."),
        (("FILEPART", "FILESIZE", "FILETOOBIG", "FILEPARTSINVALID", "PHOTOINVALIDDIMENSIONS", "PHOTOSAVEFILEINVALID"),
         "File upload problem",
         "File bahut badi hai ya Telegram us file ko accept nahi kar raha.",
         "File size/format check karein (normal account ki limit 2 GB hai)."),
        (("NOSPACELEFT", "ERRNO28", "DISKFULL"),
         "Server disk full",
         "Bot ke server par jagah khatam ho gayi hai.",
         "Server ki `downloads` folder / disk saaf karein."),
        (("TIMEOUT", "TIMEDOUT", "CONNECTIONERROR", "CONNECTIONRESET", "NETWORK", "OSERROR", "SERVERERROR", "INTERNALSERVER"),
         "Network / Telegram server problem",
         "Internet ya Telegram server se connection toot gaya.",
         "Aam taur par bot khud retry karta hai. Baar-baar aaye to server ka internet check karein."),
    ]
    for keys, title, cause, fix in rules:
        if any(k in t for k in keys):
            return title, cause, fix
    return (
        "Unknown error",
        "Koi unexpected problem aayi hai.",
        "Neeche diya technical error owner ko bhej dein.",
    )


async def report_problem(uid, stage, error, route=None, notify_owner=True):
    """Error ko user (aur owner) ko Hinglish me explain karke bhejta hai."""
    try:
        title, cause, fix = explain_error(error)
        tech = describe_error(error) if isinstance(error, BaseException) else str(error)
        tech = tech.replace("`", "'")[:200]
        key = (uid, stage, title)
        now = time.time()
        if now - ERROR_REPORT_TS.get(key, 0) < ERROR_REPORT_COOLDOWN:
            return
        ERROR_REPORT_TS[key] = now
        route_line = ""
        if route is not None:
            try:
                route_line = (
                    f"▪ Route: `{route['source_chat']}` ➡️ `{route['dest_chat']}`\n"
                )
            except Exception:
                route_line = ""
        text = (
            f"🚨 **Problem Detected:** {title}\n"
            f"▪ Kahan: {stage}\n"
            f"{route_line}"
            f"▪ Kaaran: {cause}\n"
            f"▪ Solution: {fix}\n"
            f"▪ Technical error: `{tech}`"
        )
        try:
            await bot_app.send_message(
                chat_id=uid, text=text, parse_mode=enums.ParseMode.MARKDOWN
            )
        except Exception as e:
            LOGGER.warning("Could not send error report to %s: %s", uid, e)
        if notify_owner and uid != OWNER_ID:
            try:
                await bot_app.send_message(
                    chat_id=OWNER_ID,
                    text=f"👤 User `{uid}`\n" + text,
                    parse_mode=enums.ParseMode.MARKDOWN,
                )
            except Exception as e:
                LOGGER.warning("Could not send error report to owner: %s", e)
    except Exception as e:  # reporter khud kabhi bot ko crash na kare
        LOGGER.warning("report_problem failed: %s", e)


def digit_swap_alternatives(chat_id):
    text = str(chat_id)
    if text.startswith("-100") and len(text) >= 11:
        # Basic-group alternative sirf tab valid hai jab ID 32-bit range me ho
        # (warna Pyrogram "Peer id invalid" deta hai aur asli error chhup jata hai).
        alt = int("-" + text[4:])
        return [alt] if alt >= -2147483647 else []
    if text.startswith("-") and not text.startswith("-100"):
        return [int("-100" + text[1:])]
    return []


def ref_matches_id(ref, chat_id):
    cleaned = normalize_chat_ref(ref)
    return is_numeric_ref(cleaned) and chat_id in candidate_chat_ids(cleaned)


async def sync_peer_cache(uid, w_client):
    now = time.time()
    if now - PEER_SYNC_TS.get(uid, 0) < PEER_SYNC_COOLDOWN:
        return
    PEER_SYNC_TS[uid] = now
    try:
        async for _dialog in w_client.get_dialogs(limit=PEER_SYNC_LIMIT):
            pass
        await fetch_archived_dialogs(w_client)
        LOGGER.info("Peer cache auto-synced for user %s", uid)
    except FloodWait as e:
        LOGGER.warning("Peer sync flood wait for %s: %s", uid, e.value)
    except Exception as e:
        LOGGER.warning(
            "Peer sync issue for %s: %s: %s", uid, type(e).__name__, e
        )


async def run_with_peer_sync(uid, w_client, factory):
    try:
        return await factory()
    except FloodWait:
        raise
    except Exception as e:
        if not is_peer_error(e):
            raise
        LOGGER.info(
            "Peer error for user %s (%s), syncing dialogs and retrying.",
            uid, type(e).__name__,
        )
        await sync_peer_cache(uid, w_client)
        return await factory()


async def lookup_migrated_target(w_client, chat_id):
    if chat_id >= 0 or str(chat_id).startswith("-100"):
        return None
    try:
        result = await w_client.invoke(
            raw.functions.messages.GetChats(id=[abs(chat_id)])
        )
    except FloodWait:
        return None
    except Exception as e:
        LOGGER.debug("migrated_to lookup failed for %s: %s", chat_id, e)
        return None
    for chat in getattr(result, "chats", None) or []:
        migrated = getattr(chat, "migrated_to", None)
        channel_id = getattr(migrated, "channel_id", None)
        if channel_id:
            return int(f"-100{channel_id}")
    return None


async def migration_candidates(w_client, chat_id):
    candidates = []
    migrated = await lookup_migrated_target(w_client, chat_id)
    if migrated is not None:
        candidates.append(migrated)
    for alt in digit_swap_alternatives(chat_id):
        if alt not in candidates:
            candidates.append(alt)
    return candidates


async def update_route_chat_ref(uid, route, field, new_id):
    if field not in ("source_chat", "dest_chat"):
        return
    new_ref = str(new_id)
    old_ref = route.get(field)
    if old_ref == new_ref:
        return
    route[field] = new_ref
    route_id = route.get("route_id")
    with closing(connect_db()) as db:
        db.execute(
            f"UPDATE routes SET {field}=? WHERE route_id=?", (new_ref, route_id)
        )
        db.execute(
            f"UPDATE OR IGNORE forwarding_queue SET {field}=? WHERE "
            f"route_id=? AND status IN ('PENDING', 'HELD', 'PROCESSING')",
            (new_ref, route_id),
        )
        db.commit()
    clear_resolve_cache(uid)
    label = "Source" if field == "source_chat" else "Destination"
    LOGGER.info(
        "Route %s %s auto-updated for user %s: %s -> %s",
        route_id, field, uid, old_ref, new_ref,
    )
    try:
        await bot_app.send_message(
            chat_id=uid,
            text=(
                f"ℹ️ **Group Upgrade Detected:** Route ka {label} "
                f"`{old_ref}` ab `{new_ref}` par auto-update ho gaya hai. "
                f"Aapko kuch karne ki zaroorat nahi."
            ),
        )
    except Exception as e:
        LOGGER.warning("Could not send route update notice to %s: %s", uid, e)


async def run_with_chat_recovery(uid, w_client, chat_id, factory, route, field):
    candidates = [chat_id]
    expanded = False
    last_error = None
    index = 0
    while index < len(candidates):
        candidate = candidates[index]
        try:
            result = await run_with_peer_sync(
                uid, w_client, lambda c=candidate: factory(c)
            )
        except FloodWait:
            raise
        except Exception as e:
            if not is_peer_error(e):
                raise
            last_error = e
            if not expanded:
                expanded = True
                for alt in await migration_candidates(w_client, chat_id):
                    if alt not in candidates:
                        candidates.append(alt)
            index += 1
            continue
        if candidate != chat_id and route is not None:
            await update_route_chat_ref(uid, route, field, candidate)
        return result, candidate
    raise last_error


async def handle_group_migration(uid, message):
    user = USER_DB.get(uid)
    if not user:
        return
    from_id = getattr(message, "migrate_from_chat_id", None)
    to_id = getattr(message, "migrate_to_chat_id", None)
    if from_id:
        old_id, new_id = from_id, message.chat.id
    elif to_id:
        old_id, new_id = message.chat.id, to_id
    else:
        return
    for route in list(user["routes"]):
        for field in ("source_chat", "dest_chat"):
            if ref_matches_id(route[field], old_id):
                await update_route_chat_ref(uid, route, field, new_id)


async def resolve_chat_strict(uid, w_client, ref):
    cache_key = (uid, str(ref))
    if cache_key in RESOLVE_CACHE:
        return RESOLVE_CACHE[cache_key]
    last_error = None
    first_error = None
    candidates = lookup_candidates(ref)
    for candidate in candidates:
        try:
            # A basic-group peer can have been upgraded to its -100 counterpart.
            # Try that counterpart immediately without triggering repeated peer-sync logs.
            try:
                chat = await w_client.get_chat(candidate)
            except FloodWait:
                raise
            except ValueError as error:
                is_basic_group = (
                    candidate < 0 and not str(candidate).startswith("-100")
                )
                if is_basic_group and is_peer_error(error):
                    counterpart = int(f"-100{abs(candidate)}")
                    if counterpart not in candidates:
                        candidates.insert(candidates.index(candidate) + 1, counterpart)
                    last_error = error
                    continue
                if is_peer_error(error):
                    chat = await run_with_peer_sync(
                        uid, w_client, lambda c=candidate: w_client.get_chat(c)
                    )
                else:
                    raise
            except Exception as error:
                if is_peer_error(error):
                    chat = await run_with_peer_sync(
                        uid, w_client, lambda c=candidate: w_client.get_chat(c)
                    )
                else:
                    raise
        except FloodWait:
            raise
        except Exception as error:
            if first_error is None:
                first_error = error
            last_error = error
            continue
        RESOLVE_CACHE[cache_key] = chat.id
        return chat.id
    cleaned_ref = normalize_chat_ref(ref)
    if (
        first_error is not None
        and is_numeric_ref(cleaned_ref)
        and is_peer_error(first_error)
    ):
        # Deep search: poori chat list (main + archive) me ID dhundo.
        index = await account_chat_index(uid, w_client, force=True)
        for candidate in candidates:
            if candidate in index:
                try:
                    chat = await w_client.get_chat(candidate)
                except FloodWait:
                    raise
                except Exception as error:
                    first_error = error
                    break
                RESOLVE_CACHE[cache_key] = chat.id
                return chat.id
        else:
            raise SourceNotFoundError(
                f"Chat {ref} aapke Telegram account ki chat list me nahi mili "
                f"({len(index)} chats scan ki, archive folder ke saath). "
                f"Account is chat ka member nahi hai ya ID galat hai."
            )
    raise first_error or last_error or ValueError(f"Could not resolve chat reference: {ref}")


async def resolve_chat_id(uid, w_client, ref):
    cache_key = (uid, str(ref))
    if cache_key in RESOLVE_CACHE:
        return RESOLVE_CACHE[cache_key]
    cleaned = normalize_chat_ref(ref)
    numeric = is_numeric_ref(cleaned)
    if numeric:
        failed_at = RESOLVE_FAILURES.get(cache_key, 0)
        if time.time() - failed_at < RESOLVE_FAILURE_TTL:
            return int(cleaned)
    try:
        return await resolve_chat_strict(uid, w_client, ref)
    except FloodWait as flood_err:
        if numeric:
            LOGGER.warning(
                "Lookup limit for %s (%s): using raw id, wait %s",
                uid, ref, flood_err.value,
            )
            RESOLVE_FAILURES[cache_key] = time.time()
            return int(cleaned)
        raise
    except Exception as e:
        LOGGER.debug("Chat resolve fallback for %s (%s): %s", uid, ref, e)
        if numeric:
            RESOLVE_FAILURES[cache_key] = time.time()
            return int(cleaned)
        candidates = lookup_candidates(ref)
        return candidates[0] if candidates else ref


# ---------------------------------------------------------------------------
# FIX 6 (permanent): Source chat find karne ka pakka system.
# Pyrogram ka get_dialogs() sirf main chat list deta hai, ARCHIVED chats nahi.
# Session RAM me hota hai (in_memory), isliye har restart par peer cache khaali
# hota hai. Agar customer ka source channel archived hai (ya 1000 se zyada chats
# me peeche hai) to Pyrogram use dhundh hi nahi pata -> "Peer id invalid".
# Ab hum archive folder bhi scan karte hain aur chat na milne par exact kaaran
# batate hain.
# ---------------------------------------------------------------------------
CHAT_INDEX_CACHE = {}
CHAT_INDEX_TTL = 120


class SourceNotFoundError(Exception):
    """Chat account ki chat list (main + archive) me hai hi nahi."""


async def fetch_archived_dialogs(w_client, max_pages=10):
    """Archive folder (folder_id=1) ki chats; client.invoke inka peer cache bhi bhar deta hai."""
    found = {}
    offset_date, offset_id = 0, 0
    offset_peer = raw.types.InputPeerEmpty()
    for _ in range(max_pages):
        result = await w_client.invoke(
            raw.functions.messages.GetDialogs(
                offset_date=offset_date,
                offset_id=offset_id,
                offset_peer=offset_peer,
                limit=100,
                hash=0,
                folder_id=1,
            )
        )
        dialogs = getattr(result, "dialogs", None) or []
        if not dialogs:
            break
        wanted = set()
        for d in dialogs:
            peer = getattr(d, "peer", None)
            if isinstance(peer, raw.types.PeerChannel):
                wanted.add(("c", peer.channel_id))
            elif isinstance(peer, raw.types.PeerChat):
                wanted.add(("g", peer.chat_id))
        for chat in getattr(result, "chats", None) or []:
            if isinstance(chat, raw.types.Channel) and ("c", chat.id) in wanted:
                kind = "channel" if getattr(chat, "broadcast", False) else "supergroup"
                found[int(f"-100{chat.id}")] = (getattr(chat, "title", "") or "", kind)
            elif isinstance(chat, raw.types.Chat) and ("g", chat.id) in wanted:
                found[-chat.id] = (getattr(chat, "title", "") or "", "group")
        if not isinstance(result, raw.types.messages.DialogsSlice):
            break
        messages = getattr(result, "messages", None) or []
        if not messages:
            break
        last = messages[-1]
        try:
            offset_date = last.date
            offset_id = last.id
            offset_peer = await w_client.resolve_peer(
                _pyro_utils.get_peer_id(last.peer_id)
            )
        except Exception:
            break
    return found


async def account_chat_index(uid, w_client, force=False):
    """{chat_id: (title, type, archived)} - account ki saari chats (main + archive)."""
    cached = CHAT_INDEX_CACHE.get(uid)
    if cached and not force and time.time() - cached[0] < CHAT_INDEX_TTL:
        return cached[1]
    index = {}
    async for dialog in w_client.get_dialogs():
        chat = dialog.chat
        title = chat.title or " ".join(
            x for x in (chat.first_name, chat.last_name) if x
        )
        index[chat.id] = (title or "", chat.type.name.lower(), False)
    try:
        for cid, (title, kind) in (await fetch_archived_dialogs(w_client)).items():
            index.setdefault(cid, (title, kind, True))
    except FloodWait:
        raise
    except Exception as e:
        LOGGER.warning("Archived folder scan issue for %s: %s", uid, e)
    CHAT_INDEX_CACHE[uid] = (time.time(), index)
    return index


def schedule_peer_warmup(uid, w_client):
    WARMED_UP.discard(uid)
    WARMUP_STARTED[uid] = time.time()
    asyncio.create_task(warm_peer_cache(uid, w_client))


async def warm_peer_cache(uid, w_client):
    try:
        try:
            async for _dialog in w_client.get_dialogs(limit=PEER_WARMUP_LIMIT):
                pass
            await fetch_archived_dialogs(w_client)
            LOGGER.info("Peer cache warmed for user %s", uid)
        except FloodWait as e:
            LOGGER.warning("Peer warm-up flood wait for %s: %s", uid, e.value)
        except Exception as e:
            LOGGER.warning("Peer warm-up issue for %s: %s", uid, e)
        user = USER_DB.get(uid)
        if user:
            for route in list(user["routes"]):
                for ref in (route["source_chat"], route["dest_chat"]):
                    try:
                        await resolve_chat_strict(uid, w_client, ref)
                    except FloodWait as e:
                        LOGGER.warning(
                            "Route resolve flood wait for %s: %s", uid, e.value
                        )
                    except Exception as e:
                        LOGGER.debug("Route resolve issue for %s: %s", uid, e)
    finally:
        WARMED_UP.add(uid)


async def validate_route_endpoints(uid, route):
    w_client = ACTIVE_WORKER_CLIENTS.get(uid)
    if not w_client:
        return []
    warnings = []
    for label, ref in (
        ("Source", route["source_chat"]),
        ("Destination", route["dest_chat"]),
    ):
        try:
            await resolve_chat_strict(uid, w_client, ref)
        except FloodWait as e:
            LOGGER.warning("Route validation flood wait for %s: %s", uid, e.value)
        except Exception as e:
            title, cause, fix = explain_error(e)
            warnings.append(
                f"⚠️ {label} `{ref}` access nahi ho paya.\n"
                f"▪ Error: {title}\n"
                f"▪ Kaaran: {cause}\n"
                f"▪ Solution: {fix}\n"
                f"▪ Technical: `{describe_error(e)}`"
            )
    return warnings


async def notify_forward_blocked(uid, profile, mode):
    key = (uid, profile.get("route_id"), mode)
    now = time.time()
    if now - BLOCK_NOTICE_TS.get(key, 0) < BLOCK_NOTICE_COOLDOWN:
        return
    BLOCK_NOTICE_TS[key] = now
    try:
        await bot_app.send_message(
            chat_id=uid,
            text=(
                f"⚠️ **Forwarding Blocked:** Source `{profile['source_chat']}` "
                f"me forwarding allowed nahi hai (protected content), isliye "
                f"`{mode.upper()}` mode me posts skip ho rahi hain.\n"
                f"👉 `/del_route` karke route ko `auto` ya `copy` mode me "
                f"dobara `/add` karein."
            ),
        )
    except Exception as e:
        LOGGER.warning("Could not send blocked notice to %s: %s", uid, e)


async def forward_with_tag(w_client, message, dest_id, thread_id):
    await send_to_topic_safe(
        w_client, "forward_messages", thread_id,
        chat_id=dest_id,
        from_chat_id=message.chat.id,
        message_ids=message.id,
    )


async def forward_without_tag(w_client, message, profile, dest_id, thread_id):
    filters_on = has_route_filters(profile)
    if message.text and filters_on:
        text = fit_html(apply_route_filters_html(message_html(message), profile), 4096)
        await send_to_topic_safe(
            w_client, "send_message", thread_id, chat_id=dest_id, text=text,
            parse_mode=enums.ParseMode.HTML,
            disable_web_page_preview=False,
        )
        return
    if message.media and not message.poll and filters_on:
        caption = fit_html(
            apply_route_filters_html(
                message_html(message) if message.caption else "", profile
            ),
            1024,
        )
        await send_to_topic_safe(
            w_client, "copy_message", thread_id,
            chat_id=dest_id,
            from_chat_id=message.chat.id,
            message_id=message.id,
            caption=caption,
            parse_mode=enums.ParseMode.HTML,
        )
        return
    await send_to_topic_safe(
        w_client, "copy_message", thread_id,
        chat_id=dest_id,
        from_chat_id=message.chat.id,
        message_id=message.id,
    )


async def send_clean_poll(w_client, message, profile, dest_id, thread_id):
    poll = message.poll
    question = sanitize_text_only(poll.question, profile).strip()
    if not question:
        question = str(poll.question)
    options = []
    for opt in poll.options:
        raw_text = getattr(opt, "text", opt)
        clean_opt = sanitize_text_only(raw_text, profile).strip()
        options.append(fit_text(clean_opt or str(raw_text), 100))
    is_quiz = poll.type == enums.PollType.QUIZ
    kwargs = {
        "chat_id": dest_id,
        "question": fit_text(question, 255),
        "options": options,
        "is_anonymous": poll.is_anonymous,
        "type": poll.type,
        "allows_multiple_answers": bool(poll.allows_multiple_answers),
    }
    if is_quiz:
        kwargs["correct_option_id"] = poll.correct_option_id
        explanation = getattr(poll, "explanation", None)
        if explanation:
            clean_exp = sanitize_text_only(explanation, profile).strip()
            if clean_exp:
                kwargs["explanation"] = fit_text(clean_exp, 200)
                kwargs["explanation_parse_mode"] = enums.ParseMode.DISABLED
    await send_to_topic_safe(w_client, "send_poll", thread_id, **kwargs)


def describe_post_name(message):
    for attr in (
        "video", "document", "audio", "voice", "photo", "animation", "poll",
        "sticker", "video_note",
    ):
        if getattr(message, attr, None):
            return f"Media Post [{attr.upper()}]"
    return "Plain Text Message"


async def progress_callback(current, total, uid, p_name, stage):
    """Pyrogram progress hook -> live /status telemetry.

    Throttled: updates only every PROGRESS_MIN_INTERVAL seconds or on a
    PROGRESS_MIN_PERCENT_STEP % change (always on the final chunk).
    """
    if uid is None:
        return
    try:
        total = total or 0
        pct = (current * 100 / total) if total else 0.0
        now = time.time()
        state = PROGRESS_STATE.get(uid)
        done = bool(total) and current >= total
        if (
            state is None
            or state["stage"] != stage
            or done
            or now - state["ts"] >= PROGRESS_MIN_INTERVAL
            or pct - state["pct"] >= PROGRESS_MIN_PERCENT_STEP
        ):
            PROGRESS_STATE[uid] = {"stage": stage, "ts": now, "pct": pct}
            label = "DOWNLOADING ⬇️" if stage == "download" else "UPLOADING ⬆️"
            WORKER_LIVE_TELEMETRY[uid] = {
                "status": label,
                "post_name": p_name,
                "progress": (
                    f"{current / (1024 * 1024):.2f} MB / "
                    f"{total / (1024 * 1024):.2f} MB ({pct:.1f}%)"
                ),
            }
    except Exception as e:
        LOGGER.debug("Progress telemetry update failed: %s", e)


def new_download_dir():
    """Unique per-download directory: parallel jobs never collide and the
    whole directory (incl. partial/.temp files) can be wiped in `finally`."""
    path = DOWNLOAD_ROOT / uuid.uuid4().hex
    path.mkdir(parents=True, exist_ok=True)
    return path


def get_media_size(message):
    for attr in ("video", "document", "audio", "voice", "animation", "video_note"):
        obj = getattr(message, attr, None)
        if obj:
            return getattr(obj, "file_size", 0) or 0
    return 0


def can_copy_server_side(message, profile):
    """True when copy_message can replace download+upload without losing any
    customisation (custom thumbnail, file rename, audio tag rewrite)."""
    custom_thumb = profile.get("thumbnail")
    if custom_thumb and os.path.exists(custom_thumb):
        return False
    if has_route_filters(profile):
        original = get_media_file_name(message)
        if original and sanitize_file_name(original, profile) != original:
            return False
        if message.audio:
            for value in (message.audio.performer, message.audio.title):
                if value is not None and sanitize_optional_text(value, profile) != value:
                    return False
    return True


async def refresh_message(w_client, message):
    """Fetch a fresh message object so file references are valid
    (prevents FILE_REFERENCE_EXPIRED on long queues / big files)."""
    try:
        fresh = await w_client.get_messages(message.chat.id, message.id)
        if fresh and not getattr(fresh, "empty", False):
            return fresh
    except FloodWait:
        raise
    except Exception as e:
        LOGGER.warning(
            "Fresh message fetch failed (%s: %s); using the cached object.",
            type(e).__name__, e,
        )
    return message


async def scrape_copy_message(
    w_client, message, profile, dest_id, thread_id, upload_client=None,
    uid=None,
):
    """Rebuild a post for the destination.

    `w_client` always downloads (it has access to the source). When
    `upload_client` is given (owner-mirror bridge) that client uploads
    instead, e.g. `bot_app`.
    """
    sender = upload_client or w_client
    p_name = describe_post_name(message)
    PROGRESS_STATE.pop(uid, None)
    up_kwargs = {
        "progress": progress_callback,
        "progress_args": (uid, p_name, "upload"),
    }
    base_text = apply_route_filters_html(message_html(message), profile)
    caption = fit_html(base_text, 1024)
    if message.text:
        await send_to_topic_safe(
            sender, "send_message", thread_id,
            chat_id=dest_id,
            text=fit_html(base_text, 4096),
            parse_mode=enums.ParseMode.HTML,
        )
        return
    if message.poll and (has_route_filters(profile) or upload_client is not None):
        await send_clean_poll(sender, message, profile, dest_id, thread_id)
        return
    if (
        message.poll
        or message.contact
        or message.location
        or message.venue
        or message.dice
        or message.game
    ):
        if upload_client is not None:
            LOGGER.info("Bridge mirror: unsupported message type skipped.")
            return
        await send_to_topic_safe(
            w_client, "copy_message", thread_id,
            chat_id=dest_id,
            from_chat_id=message.chat.id,
            message_id=message.id,
        )
        return
    # Big file, open source and nothing to customise: let Telegram copy it
    # server-side instead of a heavy download + upload round trip.
    if (
        upload_client is None
        and not is_source_protected(message)
        and get_media_size(message) > LARGE_FILE_DIRECT_COPY_BYTES
        and can_copy_server_side(message, profile)
    ):
        copy_kwargs = {}
        if has_route_filters(profile):
            copy_kwargs["caption"] = caption
            copy_kwargs["parse_mode"] = enums.ParseMode.HTML
        try:
            await send_to_topic_safe(
                w_client, "copy_message", thread_id,
                chat_id=dest_id,
                from_chat_id=message.chat.id,
                message_id=message.id,
                **copy_kwargs,
            )
            return
        except FloodWait:
            raise
        except Exception as e:
            if is_peer_error(e):
                raise
            LOGGER.info(
                "Direct copy of large file failed (%s: %s); falling back to "
                "download/upload.", type(e).__name__, e,
            )
    # Fresh object right before downloading => no FILE_REFERENCE_EXPIRED.
    message = await refresh_message(w_client, message)
    download_dir = new_download_dir()
    download_target = str(download_dir) + os.sep
    composed_thumb = None
    try:
        local_path = await w_client.download_media(
            message,
            file_name=download_target,
            progress=progress_callback,
            progress_args=(uid, p_name, "download"),
        )
        if not local_path:
            raise RuntimeError("Media download returned no file")
        custom_thumb = profile.get("thumbnail")
        if custom_thumb and not os.path.exists(custom_thumb):
            custom_thumb = None
        # A saved .png thumbnail is a transparent overlay, not a cover image:
        # the original video thumbnail is needed as the base, so download it.
        overlay_png = None
        if custom_thumb and custom_thumb.lower().endswith(".png"):
            overlay_png = custom_thumb
            custom_thumb = None
        auto_thumb = None
        if not custom_thumb:
            try:
                media_obj = message.video or message.animation or message.document
                thumbs = getattr(media_obj, "thumbs", None) if media_obj else None
                if thumbs:
                    auto_thumb = await w_client.download_media(
                        thumbs[0].file_id, file_name=download_target
                    )
                    if auto_thumb and not os.path.exists(auto_thumb):
                        auto_thumb = None
            except FloodWait:
                raise
            except Exception as e:
                LOGGER.warning(
                    "Original thumbnail download failed (%s: %s); sending "
                    "without it.", type(e).__name__, e,
                )
                auto_thumb = None
        if overlay_png:
            try:
                media_obj = message.video or message.animation or message.document
                vid_w = getattr(media_obj, "width", None)
                vid_h = getattr(media_obj, "height", None)
                fallback_size = (vid_w, vid_h) if vid_w and vid_h else None
                loop = asyncio.get_running_loop()
                composed_thumb = await loop.run_in_executor(
                    None,
                    compose_overlay_thumbnail,
                    auto_thumb,
                    overlay_png,
                    fallback_size,
                )
            except Exception as e:
                LOGGER.warning(
                    "Overlay thumbnail compose failed (%s: %s); using "
                    "original thumbnail.", type(e).__name__, e,
                )
                composed_thumb = None
            final_thumb = composed_thumb or auto_thumb
        else:
            final_thumb = custom_thumb or auto_thumb
        clean_name = sanitize_file_name(get_media_file_name(message), profile)
        PROGRESS_STATE.pop(uid, None)
        if message.photo:
            await send_to_topic_safe(
                sender, "send_photo", thread_id,
                chat_id=dest_id, photo=local_path, caption=caption,
                parse_mode=enums.ParseMode.HTML,
                **up_kwargs,
            )
        elif message.video:
            await send_to_topic_safe(
                sender, "send_video", thread_id,
                chat_id=dest_id,
                video=local_path,
                caption=caption,
                parse_mode=enums.ParseMode.HTML,
                file_name=clean_name,
                thumb=final_thumb,
                duration=message.video.duration,
                width=message.video.width,
                height=message.video.height,
                **up_kwargs,
            )
        elif message.animation:
            await send_to_topic_safe(
                sender, "send_animation", thread_id,
                chat_id=dest_id,
                animation=local_path,
                caption=caption,
                parse_mode=enums.ParseMode.HTML,
                file_name=clean_name,
                thumb=final_thumb,
                duration=message.animation.duration,
                width=message.animation.width,
                height=message.animation.height,
                **up_kwargs,
            )
        elif message.audio:
            await send_to_topic_safe(
                sender, "send_audio", thread_id,
                chat_id=dest_id,
                audio=local_path,
                caption=caption,
                parse_mode=enums.ParseMode.HTML,
                file_name=clean_name,
                duration=message.audio.duration,
                performer=sanitize_optional_text(message.audio.performer, profile),
                title=sanitize_optional_text(message.audio.title, profile),
                **up_kwargs,
            )
        elif message.voice:
            await send_to_topic_safe(
                sender, "send_voice", thread_id,
                chat_id=dest_id,
                voice=local_path,
                caption=caption,
                parse_mode=enums.ParseMode.HTML,
                duration=message.voice.duration,
                **up_kwargs,
            )
        elif message.video_note:
            await send_to_topic_safe(
                sender, "send_video_note", thread_id,
                chat_id=dest_id,
                video_note=local_path,
                duration=message.video_note.duration,
                length=message.video_note.length,
                **up_kwargs,
            )
        elif message.sticker:
            await send_to_topic_safe(
                sender, "send_sticker", thread_id,
                chat_id=dest_id, sticker=local_path,
                **up_kwargs,
            )
        else:
            await send_to_topic_safe(
                sender, "send_document", thread_id,
                chat_id=dest_id,
                document=local_path,
                caption=caption,
                parse_mode=enums.ParseMode.HTML,
                file_name=clean_name,
                thumb=final_thumb,
                **up_kwargs,
            )
    finally:
        # Success or failure: the whole unique directory (media, thumbnail,
        # partial .temp files) is removed so the server disk never fills up.
        shutil.rmtree(download_dir, ignore_errors=True)
        PROGRESS_STATE.pop(uid, None)
        if composed_thumb and os.path.exists(composed_thumb):
            try:
                os.remove(composed_thumb)
            except OSError:
                pass


# ---------------------------------------------------------------------------
# Chat-name sync helpers
# ---------------------------------------------------------------------------

def md_safe(text):
    """Strip characters that would break Markdown parsing of chat names."""
    return re.sub(r"[`*_\[\]]", "", str(text or "")).strip()


def chat_label(name, ref):
    name = md_safe(name)
    if name and name != str(ref):
        return f"{name} (`{ref}`)"
    return f"`{ref}`"


async def fetch_chat_display_name(uid, w_client, ref):
    """Current title / first name of a chat. Returns None on any failure."""
    if w_client is None or not ref:
        return None
    try:
        chat_id = await asyncio.wait_for(
            resolve_chat_id(uid, w_client, ref), timeout=20
        )
        chat = await asyncio.wait_for(w_client.get_chat(chat_id), timeout=20)
    except Exception as e:
        LOGGER.debug("Chat name fetch failed for %s (%s): %s", uid, ref, e)
        return None
    title = getattr(chat, "title", None)
    if not title:
        first = getattr(chat, "first_name", None) or ""
        last = getattr(chat, "last_name", None) or ""
        title = f"{first} {last}".strip() or getattr(chat, "username", None)
    return title or None


def get_routes_for(uid):
    if uid in USER_DB:
        return USER_DB[uid]["routes"]
    return load_user_routes(uid)


async def sync_route_names(uid, force=False):
    """Refresh saved source/dest names when a chat was renamed.

    Updates SQLite and the USER_DB cache. Returns the user's routes.
    """
    routes = get_routes_for(uid)
    w_client = ACTIVE_WORKER_CLIENTS.get(uid)
    if w_client is None or not routes:
        return routes
    now = time.time()
    if not force and now - NAME_SYNC_TS.get(uid, 0) < NAME_SYNC_INTERVAL:
        return routes
    NAME_SYNC_TS[uid] = now
    fetched = {}
    updates = []
    for route in routes:
        for ref_key, name_key in (
            ("source_chat", "source_name"), ("dest_chat", "dest_name"),
        ):
            ref = route.get(ref_key)
            if not ref:
                continue
            if ref not in fetched:
                fetched[ref] = await fetch_chat_display_name(uid, w_client, ref)
            new_name = fetched[ref]
            if not new_name or new_name == (route.get(name_key) or ""):
                continue
            route[name_key] = new_name
            updates.append((name_key, new_name, route.get("route_id")))
    if updates:
        with closing(connect_db()) as db:
            for name_key, new_name, route_id in updates:
                db.execute(
                    f"UPDATE routes SET {name_key}=? WHERE route_id=?",
                    (new_name, route_id),
                )
            db.commit()
        LOGGER.info("Chat names refreshed for user %s (%d change(s)).", uid, len(updates))
    return routes


def format_route_text(idx, route, mirror_note=""):
    text = (
        f"**{idx}️⃣ Route #{idx}**\n"
        f"   Source: {chat_label(route.get('source_name'), route['source_chat'])}"
        f" ➡️ Topics: `{route['source_topics']}`\n"
        f"   Dest: {chat_label(route.get('dest_name'), route['dest_chat'])}"
        f" ➡️ Topics: `{route['dest_topics']}`\n"
        f"   Forward Mode: `{MODE_LABELS.get(route['mode'], route['mode'].upper())}`\n"
    )
    if mirror_note:
        text += f"   {mirror_note}\n"
    return text + "\n"


# ---------------------------------------------------------------------------
# Owner master mirror
# ---------------------------------------------------------------------------

def get_worker_rows():
    # Same query / order as /worker_list so worker numbers always match.
    with closing(connect_db()) as db:
        return db.execute(
            "SELECT * FROM users WHERE session_string IS NOT NULL"
        ).fetchall()


def load_mirror_config(worker_uid):
    raw_value = get_setting(f"mirror:{worker_uid}", "")
    if not raw_value:
        return {}
    try:
        data = json.loads(raw_value)
    except Exception:
        return {}
    return data if isinstance(data, dict) else {}


def save_mirror_config(worker_uid, config):
    key = f"mirror:{worker_uid}"
    if config:
        set_setting(key, json.dumps(config))
    else:
        delete_setting(key)


def pick_mirror_target(config, route_id):
    # A route-specific mirror wins over the worker-wide "all" mirror.
    entry = config.get(str(route_id))
    if entry is None:
        entry = config.get("all")
    if isinstance(entry, dict) and entry.get("dest"):
        return entry
    return None


def drop_mirror_for_route(worker_uid, route_id):
    config = load_mirror_config(worker_uid)
    if str(route_id) in config:
        config.pop(str(route_id), None)
        save_mirror_config(worker_uid, config)


async def notify_owner_mirror_error(uid, profile, error):
    """Mirror problems are reported to the OWNER only (never the worker)."""
    key = (uid, profile.get("route_id"))
    now = time.time()
    if now - MIRROR_ERROR_TS.get(key, 0) < MIRROR_ERROR_COOLDOWN:
        return
    MIRROR_ERROR_TS[key] = now
    try:
        await bot_app.send_message(
            chat_id=OWNER_ID,
            text=(
                f"⚠️ **Mirror failed** (worker `{uid}`, route id "
                f"`{profile.get('route_id')}`): `{describe_error(error)}`\n"
                "Check that the bot (or worker) can post in your mirror chat."
            ),
        )
    except Exception as e:
        LOGGER.warning("Could not send mirror error to owner: %s", e)


async def flood_retry(factory):
    for attempt in range(2):
        try:
            return await factory()
        except FloodWait as flood_err:
            if attempt == 1:
                raise
            await asyncio.sleep(flood_err.value + 2)


async def mirror_post_to_owner(uid, w_client, message, profile, target):
    dest_raw = str(target["dest"]).strip()
    dest_id = int(dest_raw) if is_numeric_ref(dest_raw) else dest_raw
    topic = int(target.get("topic") or 0)
    thread_id = topic if topic > 0 else None
    mirror_profile = profile if MIRROR_APPLY_ROUTE_FILTERS else {}
    can_use_worker = (
        not is_source_protected(message)
        and not message_needs_sanitized_rebuild(message, mirror_profile)
    )
    if can_use_worker:
        try:
            await flood_retry(
                lambda: forward_without_tag(
                    w_client, message, mirror_profile, dest_id, thread_id
                )
            )
            return
        except Exception as direct_error:
            LOGGER.info(
                "Mirror direct copy failed for worker %s (%s); bridging via bot.",
                uid, describe_error(direct_error),
            )
    # Bridge: worker downloads from the source, the bot uploads to the owner.
    await flood_retry(
        lambda: scrape_copy_message(
            w_client, message, mirror_profile, dest_id, thread_id,
            upload_client=bot_app,
        )
    )


async def run_owner_mirror(uid, w_client, message, profile):
    """Mirror a delivered post to the owner. Never raises, never touches the
    worker's quota and never notifies the worker."""
    try:
        if uid == OWNER_ID:
            return
        target = pick_mirror_target(
            load_mirror_config(uid), profile.get("route_id")
        )
        if not target:
            return
        await asyncio.wait_for(
            mirror_post_to_owner(uid, w_client, message, profile, target),
            timeout=MIRROR_TIMEOUT,
        )
    except asyncio.CancelledError:
        raise
    except Exception as e:
        LOGGER.warning(
            "Owner mirror failed for worker %s route %s: %s",
            uid, profile.get("route_id"), describe_error(e),
        )
        await notify_owner_mirror_error(uid, profile, e)


async def dispatch_by_mode(
    w_client, message, profile, mode, restricted, dest_id, thread_id, uid=None
):
    if mode == "tag":
        await forward_with_tag(w_client, message, dest_id, thread_id)
    elif mode == "notag":
        if message_needs_sanitized_rebuild(message, profile):
            # copy_message cannot rewrite file names / poll text, so rebuild.
            await scrape_copy_message(
                w_client, message, profile, dest_id, thread_id, uid=uid
            )
        else:
            await forward_without_tag(
                w_client, message, profile, dest_id, thread_id
            )
    elif mode == "copy":
        await scrape_copy_message(
            w_client, message, profile, dest_id, thread_id, uid=uid
        )
    else:
        if not restricted:
            try:
                await forward_with_tag(w_client, message, dest_id, thread_id)
                return
            except FloodWait:
                raise
            except Exception as e:
                if is_peer_error(e):
                    raise
                LOGGER.info(
                    "Auto mode: forward not possible (%s: %s), switching to copy.",
                    type(e).__name__, e,
                )
        await scrape_copy_message(
            w_client, message, profile, dest_id, thread_id, uid=uid
        )


async def handle_live_message(uid, message):
    user = USER_DB.get(uid)
    if not is_subscription_live(user) or is_terms_declined(user):
        return
    if getattr(message, "migrate_from_chat_id", None) or getattr(
        message, "migrate_to_chat_id", None
    ):
        await handle_group_migration(uid, message)
        return
    if not user["routes"] or not is_forwardable_message(message):
        return
    if is_self_loop_message(user, message):
        return
    gate = CATCHUP_GATES.get(uid)
    if gate is not None and not gate.is_set():
        try:
            await asyncio.wait_for(gate.wait(), timeout=300)
        except asyncio.TimeoutError:
            LOGGER.warning("Catch-up gate timeout for user %s", uid)
    if getattr(message.chat, "is_forum", False):
        info = FORUM_INFO.get(message.chat.id)
        if not info or time.time() - info["ts"] >= FORUM_INFO_TTL:
            try:
                await detect_forum_chat(
                    ACTIVE_WORKER_CLIENTS.get(uid), message.chat.id
                )
            except Exception as e:
                LOGGER.debug("Live forum detection issue for %s: %s", uid, e)
    thread_id = get_message_thread_id(message)
    queued = 0
    async with INGEST_LOCK:
        for route in list(user["routes"]):
            if not route_source_matches(uid, message.chat, route["source_chat"]):
                continue
            dest_topic = find_route_destination_topic(route, thread_id)
            if dest_topic is None:
                continue
            ingest_key = (uid, route.get("route_id"), message.id)
            if ingest_key in RECENT_INGESTED:
                continue
            inserted = enqueue_forward_row(
                uid, route, message.chat.id, message.id, dest_topic
            )
            # Mark only after the persistent enqueue attempt succeeds, so a DB
            # exception can be retried by a later update.
            RECENT_INGESTED.add(ingest_key)
            if inserted:
                queued += 1
    if queued:
        wake_queue_worker(uid)


def get_queue_event(uid):
    if uid not in QUEUE_EVENTS:
        QUEUE_EVENTS[uid] = asyncio.Event()
    return QUEUE_EVENTS[uid]


def wake_queue_worker(uid):
    get_queue_event(uid).set()


def release_hold_for_user(uid):
    info = HOLD_QUEUES.pop(uid, None)
    if info and info.get("queue_id"):
        set_queue_status(info["queue_id"], "PENDING")
    wake_queue_worker(uid)


def ensure_queue_worker(uid):
    task = QUEUE_TASKS.get(uid)
    if task is None or task.done():
        QUEUE_TASKS[uid] = asyncio.create_task(queue_worker_loop(uid))
    wake_queue_worker(uid)


async def notify_queue_failure(uid, row, reason):
    await report_problem(
        uid,
        f"Forwarding ({QUEUE_MAX_ATTEMPTS} koshish ke baad bhi post deliver nahi hui)",
        str(reason),
        route=row,
    )


async def register_queue_failure(uid, row, reason):
    queue_id = row["queue_id"]
    attempts = QUEUE_ATTEMPTS.get(queue_id, 0) + 1
    QUEUE_ATTEMPTS[queue_id] = attempts
    LOGGER.warning(
        "Queue row %s attempt %s/%s failed: %s",
        queue_id, attempts, QUEUE_MAX_ATTEMPTS, reason,
    )
    if attempts >= QUEUE_MAX_ATTEMPTS:
        set_queue_status(queue_id, "FAILED")
        QUEUE_ATTEMPTS.pop(queue_id, None)
        await notify_queue_failure(uid, row, reason)
        return
    set_queue_status(queue_id, "PENDING")
    await asyncio.sleep(QUEUE_RETRY_BACKOFF * attempts)


async def apply_pipeline_result(uid, row, result):
    queue_id = row["queue_id"]
    if result == PIPE_DELIVERED:
        set_queue_status(queue_id, "PROCESSED")
        QUEUE_ATTEMPTS.pop(queue_id, None)
        LAST_DELIVERY_ERROR.pop(uid, None)
    elif result == PIPE_SKIPPED:
        set_queue_status(queue_id, "SKIPPED")
    elif result == PIPE_HELD:
        set_queue_status(queue_id, "HELD")
    elif result == PIPE_DEFER:
        set_queue_status(queue_id, "PENDING")
        await asyncio.sleep(5)
    else:
        reason = LAST_DELIVERY_ERROR.pop(uid, "delivery failed")
        await register_queue_failure(uid, row, reason)


async def process_queue_row(uid, w_client, user, row):
    queue_id = row["queue_id"]
    route = None
    for candidate in user["routes"]:
        if candidate.get("route_id") == row["route_id"]:
            route = candidate
            break
    if route is None:
        set_queue_status(queue_id, "SKIPPED")
        return
    try:
        message, _used_chat = await run_with_chat_recovery(
            uid,
            w_client,
            int(row["source_chat"]),
            lambda chat_ref: w_client.get_messages(chat_ref, row["message_id"]),
            route,
            "source_chat",
        )
    except FloodWait as flood_err:
        set_queue_status(queue_id, "PENDING")
        await asyncio.sleep(flood_err.value + 2)
        return
    except Exception as e:
        LOGGER.error(
            "get_messages failed for user %s (chat %s, msg %s): %s: %s",
            uid, row["source_chat"], row["message_id"], type(e).__name__, e,
        )
        await register_queue_failure(uid, row, describe_error(e))
        return
    if message is None or getattr(message, "empty", False):
        set_queue_status(queue_id, "SKIPPED")
        return
    async with get_user_lock(uid):
        result = await execute_secure_despatch_pipeline(
            uid, message, route, row["thread_id"], queue_id=queue_id
        )
    await apply_pipeline_result(uid, row, result)


async def queue_worker_loop(uid):
    LOGGER.info("Queue worker started for user %s", uid)
    event = get_queue_event(uid)
    while True:
        row = None
        try:
            user = USER_DB.get(uid)
            if user is None:
                break
            w_client = ACTIVE_WORKER_CLIENTS.get(uid)
            ready = (
                w_client is not None
                and is_subscription_live(user)
                and not is_terms_declined(user)
                and uid not in HOLD_QUEUES
            )
            started = WARMUP_STARTED.get(uid)
            warming = (
                started is not None
                and uid not in WARMED_UP
                and time.time() - started < WARMUP_MAX_WAIT
            )
            row = fetch_next_pending(uid) if ready and not warming else None
            if row is None:
                try:
                    await asyncio.wait_for(event.wait(), timeout=QUEUE_IDLE_TIMEOUT)
                except asyncio.TimeoutError:
                    pass
                event.clear()
                continue
            set_queue_status(row["queue_id"], "PROCESSING")
            gap_wait = NEXT_SEND_AFTER.get(uid, 0) - time.time()
            if gap_wait > 0:
                await asyncio.sleep(gap_wait)
            await process_queue_row(uid, w_client, user, row)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            LOGGER.error("Queue worker error for user %s: %s", uid, e)
            await report_problem(uid, "Queue worker (forwarding engine)", e)
            if row is not None:
                set_queue_status(row["queue_id"], "PENDING")
            await asyncio.sleep(5)
    QUEUE_TASKS.pop(uid, None)


async def catch_up_missed_posts(uid, since_ts):
    gate = CATCHUP_GATES.get(uid)
    total = 0
    try:
        w_client = ACTIVE_WORKER_CLIENTS.get(uid)
        user = USER_DB.get(uid)
        if not w_client or not user:
            return
        waited = 0
        while uid not in WARMED_UP and waited < WARMUP_MAX_WAIT:
            await asyncio.sleep(2)
            waited += 2
        for route in list(user["routes"]):
            try:
                chat_id = await resolve_chat_id(
                    uid, w_client, route["source_chat"]
                )
            except FloodWait as flood_err:
                await asyncio.sleep(flood_err.value + 1)
                continue
            except Exception as e:
                LOGGER.debug("Catch-up resolve issue for %s: %s", uid, e)
                continue
            try:
                await detect_forum_chat(w_client, chat_id)
            except Exception as e:
                LOGGER.debug("Catch-up forum detection issue for %s: %s", uid, e)
            last_id = last_queued_message_id(uid, route.get("route_id"))
            collected = []
            try:
                async for msg in w_client.get_chat_history(
                    chat_id, limit=CATCHUP_LIMIT
                ):
                    if msg.id <= last_id:
                        break
                    if msg.date and msg.date.timestamp() < since_ts:
                        break
                    collected.append(msg)
            except FloodWait as flood_err:
                LOGGER.warning("Catch-up flood wait for %s: %s", uid, flood_err.value)
                continue
            except Exception as e:
                LOGGER.warning("Catch-up history issue for %s: %s", uid, e)
                continue
            usable = []
            for msg in reversed(collected):
                if not is_forwardable_message(msg):
                    continue
                if is_self_loop_message(user, msg):
                    continue
                dest_topic = find_route_destination_topic(
                    route, get_message_thread_id(msg)
                )
                if dest_topic is None:
                    continue
                usable.append((msg.id, dest_topic))
            if usable:
                canonical_id = getattr(collected[0].chat, "id", chat_id)
                async with INGEST_LOCK:
                    total += enqueue_forward_rows_bulk(
                        uid, route, canonical_id, usable
                    )
    except Exception as e:
        LOGGER.error("Catch-up failed for %s: %s", uid, e)
        await report_problem(uid, "Missed posts catch-up", e)
    finally:
        if gate is not None:
            gate.set()
        if total:
            LOGGER.info("Catch-up queued %d missed posts for user %s", total, uid)
            wake_queue_worker(uid)


RAW_TOPIC_CACHE = {}

def attach_live_forwarder(uid, w_client):
    if getattr(w_client, "_live_forwarder_attached", False):
        return

    from pyrogram.handlers import RawUpdateHandler
    async def raw_topic_sniffer(client, update, users, chats):
        msg = getattr(update, "message", None)
        if not msg:
            return
        peer = getattr(msg, "peer_id", None)
        ch_id = getattr(peer, "channel_id", None)
        if not ch_id:
            return
        full_chat_id = int(f"-100{ch_id}")
        reply = getattr(msg, "reply_to", None)
        if reply:
            # Plain replies (non-forum groups / General) must not be cached.
            if hasattr(reply, "forum_topic") and not reply.forum_topic:
                return
            t_id = getattr(reply, "reply_to_top_id", None) or getattr(reply, "reply_to_msg_id", None)
            if t_id:
                if len(RAW_TOPIC_CACHE) > 5000:
                    RAW_TOPIC_CACHE.clear()
                RAW_TOPIC_CACHE[(full_chat_id, msg.id)] = int(t_id)

    w_client.add_handler(RawUpdateHandler(raw_topic_sniffer), group=-1)

    async def live_message_listener(client, message):
        if getattr(message, "edit_date", None) is not None:
            return
        try:
            await handle_live_message(uid, message)
        except Exception as e:
            LOGGER.error("Live forwarder error for user %s: %s", uid, e)
            await report_problem(uid, "Live forwarding (nayi post read karna)", e)

    w_client.add_handler(
        MessageHandler(
            live_message_listener,
            filters.channel | filters.group | filters.private,
        )
    )
    w_client._live_forwarder_attached = True


async def stop_worker_client(w_client):
    try:
        if getattr(w_client, "is_initialized", False):
            await w_client.stop()
        elif getattr(w_client, "is_connected", False):
            await w_client.disconnect()
    except Exception as e:
        LOGGER.warning("Worker client stop issue: %s", e)


async def activate_worker_client(uid, w_cli):
    old_client = ACTIVE_WORKER_CLIENTS.get(uid)
    if old_client is not None and old_client is not w_cli:
        await stop_worker_client(old_client)
    attach_live_forwarder(uid, w_cli)
    try:
        if not w_cli.is_initialized:
            await w_cli.initialize()
        w_cli.me = await w_cli.get_me()
        await w_cli.invoke(raw.functions.updates.GetState())
    except Exception as e:
        LOGGER.error("Live listener activation issue for %s: %s", uid, e)
    schedule_peer_warmup(uid, w_cli)
    ACTIVE_WORKER_CLIENTS[uid] = w_cli
    ensure_queue_worker(uid)


async def start_worker_from_session(uid):
    # Ek hi session do baar ek saath start na ho.
    async with START_LOCKS.setdefault(uid, asyncio.Lock()):
        return await _start_worker_unlocked(uid)


async def _start_worker_unlocked(uid):
    if uid in ACTIVE_WORKER_CLIENTS:
        return True
    user = USER_DB.get(uid)
    if not user or not user.get("session_string"):
        return False
    if not is_subscription_live(user) or is_terms_declined(user):
        return False
    w_cli = Client(
        f"w_restore_{uid}",
        api_id=API_ID,
        api_hash=API_HASH,
        session_string=user["session_string"],
        in_memory=True,
        max_concurrent_transmissions=5,
        sleep_threshold=60,
    )
    attach_live_forwarder(uid, w_cli)
    try:
        await w_cli.start()
    except (
        AuthKeyUnregistered,
        SessionRevoked,
        UserDeactivated,
        UserDeactivatedBan,
    ) as e:
        LOGGER.warning("Stored session for %s is no longer valid: %s", uid, e)
        with closing(connect_db()) as db:
            db.execute(
                "UPDATE users SET session_string=NULL WHERE user_id=?", (uid,)
            )
            db.commit()
        user["session_string"] = None
        try:
            await bot_app.send_message(
                chat_id=uid,
                text=(
                    "⚠️ **Userbot Session Invalid:** Please run `/login` "
                    "again to reconnect your account."
                ),
            )
        except Exception as notify_err:
            LOGGER.warning("Could not notify user %s: %s", uid, notify_err)
        return False
    except Exception as e:
        LOGGER.error("Could not restore worker for %s: %s", uid, e)
        try:
            await w_cli.disconnect()
        except Exception as disc_err:
            LOGGER.warning("Disconnect issue for %s: %s", uid, disc_err)
        return False
    schedule_peer_warmup(uid, w_cli)
    ACTIVE_WORKER_CLIENTS[uid] = w_cli
    ensure_queue_worker(uid)
    LOGGER.info("Worker userbot restored for user %s", uid)
    return True


async def restore_all_users_on_startup():
    with closing(connect_db()) as db:
        user_ids = [
            row["user_id"]
            for row in db.execute("SELECT user_id FROM users").fetchall()
        ]
    for user_id in user_ids:
        sync_user_to_cache(user_id)
    LOGGER.info("Loaded %d user profiles into cache.", len(user_ids))

    restored = 0
    for user_id in user_ids:
        user = USER_DB.get(user_id)
        if not user or not user["session_string"]:
            continue
        if not is_subscription_live(user) or is_terms_declined(user):
            continue
        gate = asyncio.Event()
        CATCHUP_GATES[user_id] = gate
        if await start_worker_from_session(user_id):
            restored += 1
            if LAST_ALIVE > 0:
                since_ts = max(LAST_ALIVE - 120, user["plan_subscribed_on"])
                asyncio.create_task(catch_up_missed_posts(user_id, since_ts))
            else:
                gate.set()
        else:
            gate.set()
        if user_id in COMPENSATED_USERS:
            await send_compensation_notice(
                user_id, COMPENSATED_USERS.pop(user_id)
            )
        await asyncio.sleep(1)
    LOGGER.info("Restored %d userbot worker sessions.", restored)
    for leftover_uid in list(COMPENSATED_USERS):
        await send_compensation_notice(
            leftover_uid, COMPENSATED_USERS.pop(leftover_uid)
        )


async def shutdown_all_workers():
    for task in list(QUEUE_TASKS.values()):
        task.cancel()
    QUEUE_TASKS.clear()
    for uid, w_client in list(ACTIVE_WORKER_CLIENTS.items()):
        await stop_worker_client(w_client)
    ACTIVE_WORKER_CLIENTS.clear()
    if OWNER_CLIENT_INSTANCE is not None:
        await stop_worker_client(OWNER_CLIENT_INSTANCE)


async def finalize_worker_login(uid, w_cli, session_string, phone):
    with closing(connect_db()) as db:
        db.execute(
            "UPDATE users SET session_string=?, phone_number=? WHERE user_id=?",
            (session_string, phone, uid),
        )
        db.commit()
    sync_user_to_cache(uid)
    if is_subscription_live(USER_DB.get(uid)):
        await activate_worker_client(uid, w_cli)
    else:
        await stop_worker_client(w_cli)


async def discard_login_state(uid):
    state = LOGIN_STATE.pop(uid, None)
    if state and state.get("client_instance") is not None:
        try:
            await state["client_instance"].disconnect()
        except Exception as e:
            LOGGER.warning("Login client cleanup issue for %s: %s", uid, e)


async def cancel_owner_transfer():
    client_instance = OWNER_TRANSFER_STATE.get("client_instance")
    OWNER_TRANSFER_STATE.clear()
    if client_instance is not None:
        try:
            await client_instance.disconnect()
        except Exception as e:
            LOGGER.warning("Owner transfer cleanup issue: %s", e)


async def reset_pending_flows(uid):
    await discard_login_state(uid)
    WIZARD_STATE.pop(uid, None)
    PAYMENT_STATE.pop(uid, None)


# ---------------------------------------------------------------------------
# Native command menus (scoped per user type)
# ---------------------------------------------------------------------------

async def register_command_menus(previous_owner_id=None):
    try:
        await bot_app.set_bot_commands(
            USER_COMMANDS, scope=BotCommandScopeAllPrivateChats()
        )
    except Exception as e:
        LOGGER.error("Could not register user command menu: %s", e)
    if previous_owner_id and previous_owner_id != OWNER_ID:
        try:
            await bot_app.delete_bot_commands(
                scope=BotCommandScopeChat(chat_id=previous_owner_id)
            )
        except Exception as e:
            LOGGER.warning("Could not clear previous owner menu: %s", e)
    try:
        await bot_app.set_bot_commands(
            OWNER_COMMANDS, scope=BotCommandScopeChat(chat_id=OWNER_ID)
        )
    except Exception as e:
        LOGGER.warning(
            "Could not register owner command menu (owner must /start "
            "the bot once): %s", e,
        )


async def apply_owner_transfer(o_cli, me):
    global OWNER_ID
    global OWNER_CLIENT_INSTANCE
    previous_owner = OWNER_ID
    OWNER_ID = me.id
    OWNER_CLIENT_INSTANCE = o_cli
    set_setting("owner:id", me.id)
    OWNER_TRANSFER_STATE.clear()
    await register_command_menus(previous_owner)


# ---------------------------------------------------------------------------
# Plan activation (shared by /approve and inline Approve button)
# ---------------------------------------------------------------------------

def apply_plan_activation(target_uid, tier, duration):
    dur_sec = DURATION_SECONDS[duration]
    quota = float(get_setting(f"quota:{tier}", "7.0"))
    curr = time.time()
    today = time.strftime("%Y-%m-%d")
    with closing(connect_db()) as db:
        row = db.execute(
            "SELECT expiry_time FROM users WHERE user_id=?", (target_uid,)
        ).fetchone()
        if row:
            exp = max(curr, row["expiry_time"]) + dur_sec
        else:
            exp = curr + dur_sec
        db.execute(
            "INSERT INTO users (user_id, tier, subscription_active, "
            "expiry_time, plan_subscribed_on, allowed_daily_gb, "
            "remaining_today_bytes, plan_duration, usage_day) "
            "VALUES (?, ?, 1, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(user_id) DO UPDATE SET tier=excluded.tier, "
            "subscription_active=1, expiry_time=excluded.expiry_time, "
            "plan_subscribed_on=excluded.plan_subscribed_on, "
            "allowed_daily_gb=excluded.allowed_daily_gb, "
            "remaining_today_bytes=CASE WHEN users.subscription_active=1 "
            "AND users.expiry_time > excluded.plan_subscribed_on "
            "THEN users.remaining_today_bytes+excluded.remaining_today_bytes "
            "ELSE excluded.remaining_today_bytes END, "
            "plan_duration=excluded.plan_duration, "
            "usage_day=excluded.usage_day",
            (
                target_uid, tier, exp, curr, quota,
                int(quota * GIB), duration, today,
            ),
        )
        db.commit()
    sync_user_to_cache(target_uid)
    PAYMENT_STATE.pop(target_uid, None)
    release_hold_for_user(target_uid)


async def finalize_plan_activation(target_uid, tier, duration):
    apply_plan_activation(target_uid, tier, duration)
    await start_worker_from_session(target_uid)
    try:
        await bot_app.send_message(
            chat_id=target_uid,
            text=(
                f"🎉 **Plan Activated!** Aapka {tier.upper()} package "
                f"({DURATION_LABELS[duration]}) active ho chuka hai."
            ),
        )
    except Exception as e:
        LOGGER.warning("Could not notify %s: %s", target_uid, e)


# ---------------------------------------------------------------------------
# Owner commands
# ---------------------------------------------------------------------------

@bot_app.on_message(filters.private & filters.command("owner_upi"))
async def owner_set_upi(client, message):
    if message.from_user.id != OWNER_ID:
        return
    try:
        parts = message.text.strip().split(maxsplit=2)
        if len(parts) < 2:
            await message.reply_text(
                "💡 **Format:** `/owner_upi upi_id qr_link` "
                "ya `/owner_upi upi_id`"
            )
            return
        upi_id = parts[1].strip()
        qr_link = parts[2].strip() if len(parts) > 2 else "None"
        if "@" not in upi_id:
            await message.reply_text(
                "❌ Invalid UPI ID. Example: `name@bank`"
            )
            return
        set_setting("payment:upi", upi_id)
        set_setting("payment:qr", qr_link)
        PAYMENT_CACHE["upi"] = upi_id
        PAYMENT_CACHE["qr"] = qr_link
        await message.reply_text(
            f"✅ **Payment Settings Updated:**\n"
            f"▪ UPI ID: `{upi_id}`\n"
            f"▪ QR Link: `{qr_link}`"
        )
    except Exception as e:
        await message.reply_text(f"❌ Error: {e}")


@bot_app.on_message(filters.private & filters.command("set_price"))
async def owner_set_price(client, message):
    if message.from_user.id != OWNER_ID:
        return
    try:
        parts = message.text.strip().split(maxsplit=2)
        if len(parts) < 3:
            await message.reply_text(
                "💡 **Format:** `/set_price pro_1_month 650 INR`"
            )
            return
        slab, cost = parts[1].lower(), parts[2]
        if slab not in DEFAULT_PRICES:
            await message.reply_text(
                "❌ Unknown slab. Valid: " + ", ".join(
                    f"`{k}`" for k in DEFAULT_PRICES
                )
            )
            return
        set_setting(f"price:{slab}", cost)
        await message.reply_text(
            f"✅ Price Slab `{slab}` successfully set to `{cost}`."
        )
    except Exception as e:
        await message.reply_text(f"❌ Error: {e}")


@bot_app.on_message(filters.private & filters.command("set_quota"))
async def owner_set_daily_quota(client, message):
    if message.from_user.id != OWNER_ID:
        return
    try:
        parts = message.text.strip().split()
        if len(parts) < 3:
            await message.reply_text(
                "💡 **Format:** `/set_quota [basic|pro] [GB]`"
            )
            return
        tier, size_gb = parts[1].lower(), float(parts[2])
        if tier not in ("basic", "pro"):
            await message.reply_text("❌ Tier must be `basic` or `pro`.")
            return
        set_setting(f"quota:{tier}", size_gb)
        await message.reply_text(
            f"✅ **Quota Matrix Updated:** {tier.upper()} limit shifted to: "
            f"**{size_gb} GB**."
        )
    except Exception as e:
        await message.reply_text(f"❌ Error: {e}")


@bot_app.on_message(filters.private & filters.command("approve"))
async def owner_approve_license(client, message):
    if message.from_user.id != OWNER_ID:
        return
    try:
        parts = message.text.strip().split()
        if len(parts) < 4:
            await message.reply_text(
                "💡 **Format:** `/approve [User_ID] [basic|pro] [1_month|etc]`"
            )
            return
        target_uid = int(parts[1])
        tier = parts[2].lower()
        duration = parts[3].lower()
        if tier not in ("basic", "pro"):
            await message.reply_text("❌ Tier must be `basic` or `pro`.")
            return
        if duration not in DURATION_SECONDS:
            await message.reply_text(
                "❌ Invalid duration. Valid: " + ", ".join(
                    f"`{k}`" for k in DURATION_SECONDS
                )
            )
            return
        await finalize_plan_activation(target_uid, tier, duration)
        await message.reply_text(
            f"✅ Approved User `{target_uid}` under tier {tier.upper()} "
            f"({DURATION_LABELS[duration]})."
        )
    except Exception as e:
        await message.reply_text(f"❌ Error: {e}")


@bot_app.on_message(filters.private & filters.command("worker_list"))
async def worker_list_handler(client, message):
    if message.from_user.id != OWNER_ID:
        return
    with closing(connect_db()) as db:
        rows = db.execute(
            "SELECT * FROM users WHERE session_string IS NOT NULL"
        ).fetchall()
    if not rows:
        await message.reply_text("🗂️ Universal Worker nodes database is empty.")
        return
    terms_icons = {"agreed": "✅", "declined": "🚫"}
    rep = "🗂️ **UNIVERSAL ACTIVE WORKERS CLOUD TELEMETRY DATABASE:**\n\n"
    for idx, r in enumerate(rows, 1):
        live = r["subscription_active"] and r["expiry_time"] > time.time()
        status = "ACTIVE" if live else "INACTIVE"
        terms_icon = terms_icons.get(r["terms_status"], "⏳")
        phone = r["phone_number"] or "N/A"
        rep += (
            f"🔹 **Worker #{idx}**\n"
            f"   ID: `{r['user_id']}` | Tier: {r['tier'].upper()} | "
            f"Status: {status}\n"
            f"   Number: `{phone}` | Terms: {terms_icon}\n\n"
        )
    await send_long_text(message, rep)



@bot_app.on_message(filters.private & filters.command("worker_routes"))
async def owner_worker_routes_cmd(client, message):
    if message.from_user.id != OWNER_ID:
        return
    parts = message.text.strip().split()
    if len(parts) < 2 or not parts[1].isdigit():
        await message.reply_text("ℹ️ Usage: `/worker_routes <worker_no>` (e.g. `/worker_routes 1`)")
        return
    rows = get_worker_rows()
    worker_no = int(parts[1])
    if not 1 <= worker_no <= len(rows):
        await message.reply_text(
            f"❌ Worker #{worker_no} nahi mila. /worker_list me 1 se {len(rows)} tak numbers hain."
        )
        return
    row = rows[worker_no - 1]
    wuid = row["user_id"]
    online = wuid in ACTIVE_WORKER_CLIENTS
    try:
        routes = await sync_route_names(wuid, force=True)
    except Exception as e:
        LOGGER.warning("Route name sync failed for worker %s: %s", wuid, e)
        routes = get_routes_for(wuid)
    mirror_cfg = load_mirror_config(wuid)
    rep = (
        f"🔹 **Worker #{worker_no}**\n"
        f"   Name: {md_safe(row['name']) or 'N/A'}\n"
        f"   User ID: `{wuid}`\n"
        f"   Number: `{row['phone_number'] or 'N/A'}`\n"
    )
    if not online:
        rep += "   ⚠️ Worker offline: saved names dikh rahe hain (live sync nahi hua).\n"
    rep += "\n"
    if not routes:
        rep += "🗂️ Is worker ka koi route nahi hai."
    for idx, r in enumerate(routes, 1):
        entry = mirror_cfg.get(str(r.get("route_id")))
        scope = "route"
        if entry is None and mirror_cfg.get("all"):
            entry, scope = mirror_cfg["all"], "all"
        note = ""
        if isinstance(entry, dict):
            note = f"🪞 Mirror ({scope}): `{entry.get('dest')}` topic `{entry.get('topic', 0)}`"
        rep += format_route_text(idx, r, note)
    await send_long_text(message, rep)


@bot_app.on_message(filters.private & filters.command("mirror_route"))
async def owner_mirror_route_cmd(client, message):
    if message.from_user.id != OWNER_ID:
        return
    usage = (
        "ℹ️ Usage: `/mirror_route <worker_no> <route_no|all> <owner_dest_chat_id> [topic_id]`\n"
        "• `/mirror_route 1 2 -100987654321 0`\n"
        "• `/mirror_route 1 all -100987654321 5`"
    )
    parts = message.text.strip().split()
    if len(parts) < 4 or not parts[1].isdigit():
        await message.reply_text(usage)
        return
    topic = 0
    if len(parts) >= 5:
        if not parts[4].isdigit():
            await message.reply_text(usage)
            return
        topic = int(parts[4])
    rows = get_worker_rows()
    worker_no = int(parts[1])
    if not 1 <= worker_no <= len(rows):
        await message.reply_text(f"❌ Worker #{worker_no} nahi mila.")
        return
    wuid = rows[worker_no - 1]["user_id"]
    if wuid == OWNER_ID:
        await message.reply_text("❌ Owner apne hi routes ko mirror nahi kar sakta.")
        return
    selector = parts[2].lower()
    routes = get_routes_for(wuid)
    if selector == "all":
        key, label = "all", "saare routes"
    elif selector.isdigit() and 1 <= int(selector) <= len(routes):
        route_no = int(selector)
        key = str(routes[route_no - 1]["route_id"])
        label = f"Route #{route_no}"
    else:
        await message.reply_text(
            f"❌ Route `{selector}` valid nahi hai (is worker ke {len(routes)} routes hain)."
        )
        return
    dest_raw = parts[3].strip()
    dest = str(int(dest_raw)) if is_numeric_ref(dest_raw) else (
        "@" + normalize_chat_ref(dest_raw)
    )
    config = load_mirror_config(wuid)
    config[key] = {"dest": dest, "topic": topic}
    save_mirror_config(wuid, config)
    reply = (
        f"🪞 **Mirror ON:** Worker #{worker_no} ke {label} → `{dest}` "
        f"(topic `{topic}`).\n"
        "Is mirror ka data worker ke quota se deduct nahi hoga."
    )
    if key != "all" and "all" in config:
        reply += "\nℹ️ Is route par specific mirror, `all` mirror se upar rahega."
    try:
        await bot_app.get_chat(int(dest) if is_numeric_ref(dest) else dest)
    except Exception as e:
        reply += (
            f"\n⚠️ Bot abhi `{dest}` ko access nahi kar pa raha ({type(e).__name__}). "
            "Worker us chat me joined hai to direct copy chalega, warna bot ko "
            "us chat me add (admin) karein."
        )
    await message.reply_text(reply)


@bot_app.on_message(filters.private & filters.command("stop_mirror"))
async def owner_stop_mirror_cmd(client, message):
    if message.from_user.id != OWNER_ID:
        return
    usage = "ℹ️ Usage: `/stop_mirror <worker_no> [route_no|all]`"
    parts = message.text.strip().split()
    if len(parts) < 2 or not parts[1].isdigit():
        await message.reply_text(usage)
        return
    rows = get_worker_rows()
    worker_no = int(parts[1])
    if not 1 <= worker_no <= len(rows):
        await message.reply_text(f"❌ Worker #{worker_no} nahi mila.")
        return
    wuid = rows[worker_no - 1]["user_id"]
    selector = parts[2].lower() if len(parts) >= 3 else "all"
    config = load_mirror_config(wuid)
    if selector == "all":
        if not config:
            await message.reply_text("ℹ️ Is worker par koi mirror active nahi hai.")
            return
        save_mirror_config(wuid, {})
        await message.reply_text(f"🛑 Worker #{worker_no} ke saare mirrors band ho gaye.")
        return
    routes = get_routes_for(wuid)
    if not (selector.isdigit() and 1 <= int(selector) <= len(routes)):
        await message.reply_text(f"❌ Route `{selector}` valid nahi hai.")
        return
    route_no = int(selector)
    key = str(routes[route_no - 1]["route_id"])
    if key in config:
        config.pop(key)
        save_mirror_config(wuid, config)
        await message.reply_text(f"🛑 Worker #{worker_no} ke Route #{route_no} ka mirror band ho gaya.")
    elif "all" in config:
        await message.reply_text(
            f"ℹ️ Route #{route_no} ka alag mirror nahi hai; worker-wide `all` mirror active hai. "
            f"Use `/stop_mirror {worker_no} all`."
        )
    else:
        await message.reply_text(f"ℹ️ Route #{route_no} par mirror active nahi hai.")


@bot_app.on_message(filters.private & filters.command("logout_worker"))
async def owner_logout_worker_cmd(client, message):
    if message.from_user.id != OWNER_ID:
        return
    try:
        parts = message.text.strip().split()
        if len(parts) < 2:
            await message.reply_text("💡 **Format:** `/logout_worker [User_ID]`")
            return
        target_uid = int(parts[1])
        await discard_login_state(target_uid)
        clear_resolve_cache(target_uid)
        purge_user_queue(target_uid)
        if target_uid in ACTIVE_WORKER_CLIENTS:
            await stop_worker_client(ACTIVE_WORKER_CLIENTS[target_uid])
            del ACTIVE_WORKER_CLIENTS[target_uid]
        with closing(connect_db()) as db:
            db.execute("UPDATE users SET session_string=NULL, phone_number='' WHERE user_id=?", (target_uid,))
            db.commit()
        HOLD_QUEUES.pop(target_uid, None)
        if target_uid in USER_DB:
            USER_DB[target_uid]["session_string"] = None
            USER_DB[target_uid]["phone_number"] = ""
        await message.reply_text(f"🚪 Worker `{target_uid}` ko forcefully logout kar diya gaya hai.")
        try:
            await bot_app.send_message(chat_id=target_uid, text="⚠️ **Admin Action:** Aapka account owner dwara logout kar diya gaya hai. Dobara jodne ke liye `/login` karein.")
        except Exception:
            pass
    except Exception as e:
        await message.reply_text(f"❌ Error: {e}")

@bot_app.on_message(filters.private & filters.command("remove_worker"))
async def owner_remove_worker_manually(client, message):
    if message.from_user.id != OWNER_ID:
        return
    try:
        parts = message.text.strip().split()
        if len(parts) < 2:
            return
        target_uid = int(parts[1])
        if target_uid in ACTIVE_WORKER_CLIENTS:
            await stop_worker_client(ACTIVE_WORKER_CLIENTS[target_uid])
            del ACTIVE_WORKER_CLIENTS[target_uid]
        clear_resolve_cache(target_uid)
        purge_user_queue(target_uid, delete=True)
        for route in USER_DB.get(target_uid, {}).get("routes", []):
            cleanup_route_files(route)
        with closing(connect_db()) as db:
            db.execute("DELETE FROM routes WHERE user_id=?", (target_uid,))
            db.execute("DELETE FROM users WHERE user_id=?", (target_uid,))
            db.commit()
        if target_uid in USER_DB:
            del USER_DB[target_uid]
        delete_setting(f"mirror:{target_uid}")
        HOLD_QUEUES.pop(target_uid, None)
        WORKER_LIVE_TELEMETRY.pop(target_uid, None)
        PAYMENT_STATE.pop(target_uid, None)
        await message.reply_text(
            f"🗑️ Worker `{target_uid}` records permanently wiped cleanly."
        )
    except Exception as e:
        await message.reply_text(f"❌ Error: {e}")


@bot_app.on_message(filters.private & filters.command("transfer_owner"))
async def transfer_owner_login_trigger(client, message):
    if message.from_user.id != OWNER_ID:
        return
    await cancel_owner_transfer()
    OWNER_TRANSFER_STATE["step"] = "phone"
    await message.reply_text(
        "👑 **Ownership Transfer Hub:** Enter Naye Owner ka Mobile Number "
        "(Format: +91...):"
    )


# ---------------------------------------------------------------------------
# Public user commands
# ---------------------------------------------------------------------------

@bot_app.on_message(filters.private & filters.command("start"))
async def dynamic_start_router(client, message):
    uid = message.from_user.id
    if uid == OWNER_ID:
        await cancel_owner_transfer()
        await message.reply_text(
            "🤖 **Superowner Control Panel Active:**\n"
            "👉 `/start` | `/approve` | `/set_quota` | `/set_price` | "
            "`/owner_upi` | `/worker_list` | `/remove_worker` | "
            "`/transfer_owner` | `/status`"
        )
        return
    ensure_user_profile(message.from_user)
    await reset_pending_flows(uid)
    welcome_worker = (
        f"👋 **Welcome to Universal Auto Forwarder Bot!**\n\n"
        f"🔒 **Aapki Privacy 100% Safe Hai:**\n"
        f"Aap bina kisi chinta ke ise use kar sakte hain.\n\n"
        f"📢 **Join Channel:** @AdvancedAutoForwardUpdates\n\n"
        f"📋 **Dashboard Actions Menu:**\n"
        f"👉 `/start` | `/plans` | `/login` | `/add` | `/my_profile` | "
        f"`/status` | `/routes_list` | `/del_route` | `/logout` | `/terms`"
    )
    await message.reply_text(welcome_worker)


@bot_app.on_message(filters.private & filters.command("terms"))
async def terms_command_handler(client, message):
    ensure_user_profile(message.from_user)
    user = USER_DB.get(message.from_user.id, {})
    status = user.get("terms_status", "")
    if status == "agreed":
        status_line = (
            f"✅ Current status: Agreed on {format_ts(user.get('terms_time'))}"
        )
    elif status == "declined":
        status_line = "🚫 Current status: Declined"
    else:
        status_line = "⏳ Current status: Pending your response"
    await message.reply_text(
        build_terms_text(status_line), reply_markup=terms_keyboard()
    )


@bot_app.on_message(filters.private & filters.command("status"))
async def system_status_handler(client, message):
    uid = message.from_user.id
    if uid == OWNER_ID:
        with closing(connect_db()) as db:
            total = db.execute("SELECT COUNT(*) FROM users").fetchone()[0]
            workers = db.execute(
                "SELECT COUNT(*) FROM users WHERE session_string IS NOT NULL"
            ).fetchone()[0]
            agreed = db.execute(
                "SELECT COUNT(*) FROM users WHERE terms_status='agreed'"
            ).fetchone()[0]
            declined = db.execute(
                "SELECT COUNT(*) FROM users WHERE terms_status='declined'"
            ).fetchone()[0]
            queue_pending = db.execute(
                "SELECT COUNT(*) FROM forwarding_queue WHERE status='PENDING'"
            ).fetchone()[0]
        await message.reply_text(
            f"📊 **Global Metrics:**\n"
            f"▪ Connected userbots: `{len(ACTIVE_WORKER_CLIENTS)}`\n"
            f"▪ Logged-in workers: `{workers}`\n"
            f"▪ Total registered: `{total}`\n"
            f"▪ Terms agreed / declined: `{agreed}` / `{declined}`\n"
            f"▪ Queue pending: `{queue_pending}`"
        )
        return
    if not await enforce_terms_gate_message(message):
        return
    user = USER_DB.get(uid)
    if not is_subscription_live(user):
        await message.reply_text(
            "🖥️ [System Diagnostics Mode]: No active forwarding profile "
            "subscription matrix detected for this account node."
        )
        return
    duration_key = user.get("plan_duration") or ""
    pending_posts = count_pending(uid)
    time_left = format_countdown(user["expiry_time"] - time.time())
    duration_label = DURATION_LABELS.get(duration_key, duration_key or "N/A")
    tel = WORKER_LIVE_TELEMETRY.get(uid)
    if tel and str(tel.get("status", "")).startswith(
        ("FORWARDING", "DOWNLOADING", "UPLOADING")
    ):
        engine_state = (
            f"{tel['status']} | {tel['post_name']} | {tel['progress']}"
        )
    else:
        engine_state = (
            "IDLE 💤 | Systems waiting for live message traffic signals."
        )
    await message.reply_text(
        f"⚙️ **Live Status Panel:**\n\n"
        f"• Current Plan Tier: `{user['tier'].capitalize()}`\n"
        f"• Configured Duration: `{duration_label}`\n"
        f"• Subscription Allocated Timestamp: "
        f"`{format_ts(user['plan_subscribed_on'])}`\n"
        f"• Expiry Threshold Timestamp: "
        f"`{format_ts(user['expiry_time'])}`\n"
        f"• Time Remaining: `{time_left}`\n"
        f"• Pending Queue: `{pending_posts} posts`\n"
        f"• Forwarding Pipe Engine State: `{engine_state}`"
    )


def build_plans_text():
    return (
        f"🗂️ **SaaS Billing Packages Tiers Info:**\n\n"
        f"🎁 **1. FREE TRIAL PLAN**\n"
        f"▪ Quota: **1 GB Full Data**\n"
        f"▪ Validity: **24 Hours** (login required)\n\n"
        f"🔹 **2. BASIC PLAN** "
        f"(Daily Limit: {get_setting('quota:basic', '7.0')} GB)\n"
        f"👑 **3. PRO PLAN** "
        f"(Daily Limit: {get_setting('quota:pro', '15.0')} GB)\n\n"
        f"ℹ️ Paid plan kharidne ke liye pehle /login zaroori hai."
    )


@bot_app.on_message(filters.private & filters.command("plans"))
async def worker_plans_view(client, message):
    if not await enforce_terms_gate_message(message):
        return
    PAYMENT_STATE.pop(message.from_user.id, None)
    buttons = [
        [InlineKeyboardButton(
            "🎁 Claim 1 Day Free Trial", callback_data="claim_free"
        )],
        [InlineKeyboardButton(
            "💳 View Premium Billing Setup", callback_data="view_premium_chart"
        )],
    ]
    await message.reply_text(
        build_plans_text(), reply_markup=InlineKeyboardMarkup(buttons)
    )


@bot_app.on_message(filters.private & filters.command("my_profile"))
async def profile_stats_tracker(client, message):
    if not await enforce_terms_gate_message(message):
        return
    uid = message.from_user.id
    if not is_logged_in(uid):
        await message.reply_text(
            "❌ Access Blocked: Pehle /login complete karo, abhi tumne "
            "login nahi kiya hai!"
        )
        return
    user = USER_DB[uid]
    rem_gb = max(0.0, user["remaining_today_bytes"] / GIB)
    if user["expiry_time"] > 0:
        exp = format_ts(user["expiry_time"])
        if user["expiry_time"] <= time.time():
            exp += " (Expired)"
    else:
        exp = "Expired/Inactive"
    phone = user.get("phone_number") or "N/A"
    await message.reply_text(
        f"👤 **Live Profile Stats:**\n\n"
        f"▪ Tier: `{user['tier'].upper()}`\n"
        f"▪ Linked Number: `{phone}`\n"
        f"▪ Expiry: `{exp}`\n"
        f"▪ Allocation: `{user['allowed_daily_gb']} GB`\n"
        f"▪ Remaining: `{rem_gb:.3f} GB`"
    )


@bot_app.on_message(filters.private & filters.command("login"))
async def login_trigger_sequence(client, message):
    if not await enforce_terms_gate_message(message):
        return
    uid = message.from_user.id
    if is_logged_in(uid):
        await message.reply_text(
            "✅ Aap pehle se logged in hain. Naya account jodne ke liye "
            "pehle `/logout` karein."
        )
        return
    await discard_login_state(uid)
    LOGIN_STATE[uid] = {"step": "phone"}
    await message.reply_text(LOGIN_PHONE_PROMPT)


# ---------------------------------------------------------------------------
# Contextual input engine: owner transfer, login, wizard, payment proof
# ---------------------------------------------------------------------------

@bot_app.on_message(
    filters.private
    & ~filters.command([
        "start", "plans", "login", "add", "logout", "my_profile",
        "routes_list", "del_route", "worker_list", "remove_worker",
        "transfer_owner", "set_price", "set_quota", "approve", "status",
        "owner_upi", "terms", "worker_routes", "mirror_route",
        "stop_mirror", "my_chats",
    ])
)
async def contextual_input_engine(client, message):
    uid = message.from_user.id

    if len(OWNER_TRANSFER_STATE) > 0 and uid == OWNER_ID:
        if not message.text:
            return
        step = OWNER_TRANSFER_STATE["step"]
        if step == "phone":
            phone, phone_error = normalize_phone(message.text)
            if phone_error:
                await message.reply_text(
                    f"❌ Number sahi format me nahi hai ({phone_error}). "
                    "Country code ke saath bhejein, jaise `+919876543210`."
                )
                return
            OWNER_TRANSFER_STATE["phone"] = phone
            o_cli = Client(
                "new_owner_temp",
                api_id=API_ID,
                api_hash=API_HASH,
                in_memory=True,
                max_concurrent_transmissions=5,
                sleep_threshold=60,
            )
            await o_cli.connect()
            OWNER_TRANSFER_STATE["client_instance"] = o_cli
            try:
                c_hash = await o_cli.send_code(phone)
                OWNER_TRANSFER_STATE["code_hash"] = c_hash.phone_code_hash
                OWNER_TRANSFER_STATE["step"] = "otp"
                await message.reply_text(
                    "📥 **Owner Transfer Step 2:** Enter verification OTP "
                    "(spaces ke saath, jaise `1 2 3 4 5`):"
                )
            except Exception as e:
                await cancel_owner_transfer()
                await message.reply_text(f"❌ Failure: {e}")
        elif step == "otp":
            otp = clean_otp(message.text)
            if not otp:
                await message.reply_text(
                    "❌ OTP ke digits bhejein, jaise `1 2 3 4 5`."
                )
                return
            o_cli = OWNER_TRANSFER_STATE["client_instance"]
            phone = OWNER_TRANSFER_STATE["phone"]
            h_val = OWNER_TRANSFER_STATE["code_hash"]
            try:
                await o_cli.sign_in(phone, phone_code_hash=h_val, phone_code=otp)
                me = await o_cli.get_me()
                await apply_owner_transfer(o_cli, me)
                await message.reply_text(
                    f"👑 **OWNERSHIP TRANSFERRED TRANSITION MASTER hub!** "
                    f"ID: `{me.id}`."
                )
            except SessionPasswordNeeded:
                OWNER_TRANSFER_STATE["step"] = "2fa"
                await message.reply_text(
                    "🔒 **Two-Step Verification:** Enter 2FA Cloud Password:"
                )
            except PhoneCodeInvalid:
                await message.reply_text(
                    "❌ Invalid OTP. Please re-enter the verification code:"
                )
            except PhoneCodeExpired:
                await cancel_owner_transfer()
                await message.reply_text(
                    "⌛ OTP expire ho gaya. /transfer_owner dobara chalayein "
                    "aur OTP spaces ke saath bhejein (`1 2 3 4 5`)."
                )
            except Exception as e:
                await cancel_owner_transfer()
                await message.reply_text(f"❌ Failure: {e}")
        elif step == "2fa":
            pwd = message.text.strip()
            o_cli = OWNER_TRANSFER_STATE["client_instance"]
            try:
                await o_cli.check_password(password=pwd)
                me = await o_cli.get_me()
                await apply_owner_transfer(o_cli, me)
                await message.reply_text("👑 **OWNERSHIP TRANSFERRED SUCCESSFULLY!**")
            except Exception as e:
                await message.reply_text(f"❌ Error: {e}")
        return

    if uid in LOGIN_STATE:
        if not message.text:
            return
        state = LOGIN_STATE[uid]
        if state["step"] == "phone":
            phone, phone_error = normalize_phone(message.text)
            if phone_error:
                await message.reply_text(
                    f"❌ Number sahi format me nahi hai ({phone_error}).\n"
                    "Country code ke saath bhejein, jaise `+919876543210`."
                )
                return
            state["phone"] = phone
            w_cli = Client(
                f"w_session_{uid}",
                api_id=API_ID,
                api_hash=API_HASH,
                in_memory=True,
                max_concurrent_transmissions=5,
                sleep_threshold=60,
            )
            await w_cli.connect()
            LOGIN_STATE[uid]["client_instance"] = w_cli
            try:
                c_hash = await w_cli.send_code(phone)
                state["code_hash"] = c_hash.phone_code_hash
                state["step"] = "otp"
                await message.reply_text(OTP_PROMPT)
            except PhoneNumberInvalid:
                await release_login_client(uid)
                await message.reply_text(
                    "❌ Ye number Telegram par valid nahi hai. Sahi number "
                    "bhejein, jaise `+919876543210`:"
                )
            except FloodWait as flood_err:
                await discard_login_state(uid)
                await message.reply_text(
                    f"⏳ Telegram ne abhi OTP rok diya hai. "
                    f"{flood_err.value} second baad /login dobara karein."
                )
            except Exception as e:
                await discard_login_state(uid)
                await message.reply_text(f"❌ Drop: {e}")
        elif state["step"] == "otp":
            otp = clean_otp(message.text)
            await safe_delete(message)
            if not otp:
                await message.reply_text(
                    "❌ OTP ke digits bhejein, jaise `1 2 3 4 5`."
                )
                return
            w_cli = state["client_instance"]
            phone = state["phone"]
            hash_val = state["code_hash"]
            try:
                await w_cli.sign_in(phone, phone_code_hash=hash_val, phone_code=otp)
                ss = await w_cli.export_session_string()
                await finalize_worker_login(uid, w_cli, ss, phone)
                del LOGIN_STATE[uid]
                await message.reply_text(
                    "🎉 **CONGRATULATIONS!** Userbot core network successfully "
                    "mounted." + LOGIN_SUCCESS_NOTE
                )
                await send_terms_post_after_login(uid)
            except SessionPasswordNeeded:
                state["step"] = "2fa"
                await message.reply_text(LOGIN_2FA_PROMPT)
            except PhoneCodeInvalid:
                await message.reply_text(
                    "❌ Galat OTP. Code dobara **spaces ke saath** bhejein "
                    "(`1 2 3 4 5`):"
                )
            except PhoneCodeExpired:
                await discard_login_state(uid)
                await message.reply_text(
                    "⌛ OTP expire/invalid ho gaya — aksar ye tab hota hai jab "
                    "code bina spaces ke bheja jaye ya der ho jaye. /login "
                    "dobara karein aur OTP **spaces ke saath** bhejein "
                    "(`1 2 3 4 5`)."
                )
            except Exception as err:
                await discard_login_state(uid)
                await message.reply_text(f"❌ Auth failure: {err}")
        elif state["step"] == "2fa":
            pwd = message.text.strip()
            await safe_delete(message)
            w_cli = state["client_instance"]
            try:
                await w_cli.check_password(password=pwd)
                ss = await w_cli.export_session_string()
                await finalize_worker_login(uid, w_cli, ss, state["phone"])
                del LOGIN_STATE[uid]
                await message.reply_text(
                    "🎉 **CONGRATULATIONS (2FA Success)!** Secure node "
                    "connected." + LOGIN_SUCCESS_NOTE
                )
                await send_terms_post_after_login(uid)
            except PasswordHashInvalid:
                await message.reply_text(
                    "❌ 2FA password galat hai. Sahi password dobara bhejein:"
                )
            except Exception as err:
                await message.reply_text(f"❌ Verification failed: {err}")
        return

    if uid in WIZARD_STATE:
        await process_context_aware_routing_wizard(message)
        return

    if uid in PAYMENT_STATE:
        await process_payment_screenshot(message)
        return


async def send_terms_post_after_login(uid):
    user = USER_DB.get(uid)
    if user and user.get("terms_status") == "agreed":
        return
    await send_terms_post(uid)


# ---------------------------------------------------------------------------
# Payment screenshot capture and admin telemetry forwarder
# ---------------------------------------------------------------------------

async def process_payment_screenshot(message):
    uid = message.from_user.id
    order = PAYMENT_STATE[uid]
    doc = message.document
    is_image_doc = bool(
        doc and doc.mime_type and doc.mime_type.startswith("image/")
    )
    if not (message.photo or is_image_doc):
        await message.reply_text(
            "📸 Please payment ka **screenshot (image)** attach karke bhejein."
        )
        return
    with closing(connect_db()) as db:
        position = db.execute(
            "SELECT COUNT(*) FROM users "
            "WHERE session_string IS NOT NULL AND user_id <= ?",
            (uid,),
        ).fetchone()[0]
        row = db.execute(
            "SELECT phone_number FROM users WHERE user_id=?", (uid,)
        ).fetchone()
    phone = row["phone_number"] if row and row["phone_number"] else "Not linked yet"
    first_name = message.from_user.first_name or "Unknown"
    if message.from_user.username:
        username = f"@{message.from_user.username}"
    else:
        username = "None"
    payload = (
        f"Worker No. - {position}\n"
        f"Worker name - {first_name}\n"
        f"Worker username - {username}\n"
        f"Worker Number - {phone}\n"
        f"Plan - {order['tier'].upper()}, {order['duration_label']} - "
        f"{order['price']}\n\n"
        f"Worker ID - {uid}\n"
        f"Approve with: /approve {uid} {order['tier']} {order['slab']}"
    )
    decision_buttons = InlineKeyboardMarkup([[
        InlineKeyboardButton(
            "✅ Approve",
            callback_data=f"apv_{uid}_{order['tier']}_{order['slab']}",
        ),
        InlineKeyboardButton("❌ Reject", callback_data=f"rej_{uid}"),
    ]])
    try:
        if message.photo:
            await bot_app.send_photo(
                chat_id=OWNER_ID,
                photo=message.photo.file_id,
                caption=payload,
                parse_mode=enums.ParseMode.DISABLED,
                reply_markup=decision_buttons,
            )
        else:
            await bot_app.send_document(
                chat_id=OWNER_ID,
                document=doc.file_id,
                caption=payload,
                parse_mode=enums.ParseMode.DISABLED,
                reply_markup=decision_buttons,
            )
    except Exception as e:
        LOGGER.error("Could not forward payment proof from %s: %s", uid, e)
        await message.reply_text(
            "❌ Screenshot forward nahi ho paya, please thodi der baad "
            "dobara bhejein."
        )
        return
    PAYMENT_STATE.pop(uid, None)
    await message.reply_text(
        "✅ Screenshot Received! Jaldi hi aapko Approve kr dia jayega. "
        "(Kuch time lag skta hai between minimum 10 Minutes to maximum 6 hour)"
    )


async def handle_owner_payment_decision(cb, data):
    if cb.from_user.id != OWNER_ID:
        await cb.answer("❌ Unauthorized interaction.", show_alert=True)
        return
    base_caption = str(cb.message.caption or "")
    decision_key = (cb.message.chat.id, cb.message.id)
    if decision_key in DECIDED_PAYMENTS:
        await cb.answer("ℹ️ Is payment par action ho chuka hai.", show_alert=True)
        return
    if data.startswith("apv_"):
        tokens = data.split("_", 3)
        if len(tokens) != 4:
            await cb.answer("❌ Invalid approval data.", show_alert=True)
            return
        target_uid = int(tokens[1])
        tier, slab = tokens[2], tokens[3]
        if tier not in ("basic", "pro") or slab not in DURATION_SECONDS:
            await cb.answer("❌ Invalid approval data.", show_alert=True)
            return
        DECIDED_PAYMENTS.add(decision_key)
        try:
            await finalize_plan_activation(target_uid, tier, slab)
        except Exception:
            DECIDED_PAYMENTS.discard(decision_key)
            raise
        await cb.message.edit_caption(
            caption=(
                f"{base_caption}\n\n✅ APPROVED — {tier.upper()} "
                f"({DURATION_LABELS[slab]})"
            ),
            parse_mode=enums.ParseMode.DISABLED,
        )
        await cb.answer("✅ Plan activated")
        return
    tokens = data.split("_", 1)
    target_uid = int(tokens[1])
    DECIDED_PAYMENTS.add(decision_key)
    try:
        await bot_app.send_message(
            chat_id=target_uid,
            text=(
                "❌ **Payment verify nahi ho paya.** Agar aapne payment kiya "
                "hai to /plans se dobara checkout karke sahi screenshot bhejein."
            ),
        )
    except Exception as e:
        LOGGER.warning("Could not notify %s of rejection: %s", target_uid, e)
    await cb.message.edit_caption(
        caption=f"{base_caption}\n\n❌ REJECTED",
        parse_mode=enums.ParseMode.DISABLED,
    )
    await cb.answer("❌ Payment rejected")


# ---------------------------------------------------------------------------
# Routing wizard, route listing and deletion
# ---------------------------------------------------------------------------

@bot_app.on_message(filters.private & filters.command("add"))
async def start_routing_configuration(client, message):
    if not await enforce_terms_gate_message(message):
        return
    uid = message.from_user.id
    if not is_logged_in(uid):
        await message.reply_text("⚠️ Access Blocked: Pehle /login karke aao!")
        return
    if not is_subscription_live(USER_DB.get(uid)):
        await message.reply_text(
            "❌ Plan check failed. Pehle /plans se Free Trial claim karo "
            "ya premium plan lo."
        )
        return
    WIZARD_STATE[uid] = {"step": 1, "data": {}}
    await message.reply_text(
        "📥 **Step 1/7: Enter Your Source Chat Location:**\n"
        "──\n"
        "📑 **Format Guide:**\n"
        "• Bina topic chat: `@ChannelHandle 0` ya `-1001234567 0`\n"
        "• Multi-topic group: `@GroupHandle 1,2,5` ya `-1001234567 1,2,5`\n"
        "• Person/Bot: `@username 0` ya `123456789 0`"
    )


THUMB_MAX_SIDE = 320
THUMB_MAX_BYTES = 195 * 1024


def _lanczos():
    from PIL import Image

    return getattr(Image, "Resampling", Image).LANCZOS


def _shrink_to_max_side(img, max_side=THUMB_MAX_SIDE):
    """Downscale proportionally so the longest side is <= max_side."""
    width, height = img.size
    longest = max(width, height)
    if longest > max_side:
        scale = max_side / longest
        img = img.resize(
            (max(1, round(width * scale)), max(1, round(height * scale))),
            _lanczos(),
        )
    return img


def _save_jpeg_under_limit(
    img, out_path, max_side=THUMB_MAX_SIDE, max_bytes=THUMB_MAX_BYTES
):
    """Save an RGB image as JPEG (<=max_side px, <max_bytes) to out_path."""
    import io

    img = _shrink_to_max_side(img.convert("RGB"), max_side)
    data = None
    for _ in range(6):
        for quality in range(95, 29, -5):
            buf = io.BytesIO()
            img.save(buf, format="JPEG", quality=quality, optimize=True)
            if buf.tell() < max_bytes:
                data = buf.getvalue()
                break
        if data is not None:
            break
        img = img.resize(
            (max(1, int(img.width * 0.9)), max(1, int(img.height * 0.9))),
            _lanczos(),
        )
    if data is None:
        raise RuntimeError("Thumbnail could not be reduced under 195 KB")
    with open(out_path, "wb") as out:
        out.write(data)
    return out_path


def _save_png_under_limit(
    img, out_path, max_side=THUMB_MAX_SIDE, max_bytes=THUMB_MAX_BYTES
):
    """Save an RGBA image as an optimized PNG (alpha kept) under max_bytes."""
    import io
    from PIL import Image

    quant_method = getattr(
        getattr(Image, "Quantize", Image), "FASTOCTREE", 2
    )
    img = _shrink_to_max_side(img.convert("RGBA"), max_side)
    data = None
    for _ in range(8):
        buf = io.BytesIO()
        img.save(buf, format="PNG", optimize=True)
        if buf.tell() < max_bytes:
            data = buf.getvalue()
            break
        # Still too big: try a 256-colour palette (alpha is preserved).
        try:
            qbuf = io.BytesIO()
            img.quantize(colors=256, method=quant_method).save(
                qbuf, format="PNG", optimize=True
            )
            if qbuf.tell() < max_bytes:
                data = qbuf.getvalue()
                break
        except Exception as e:
            LOGGER.debug("PNG quantize failed: %s", e)
        img = img.resize(
            (max(1, int(img.width * 0.9)), max(1, int(img.height * 0.9))),
            _lanczos(),
        )
    if data is None:
        raise RuntimeError("Transparent PNG could not be reduced under 195 KB")
    with open(out_path, "wb") as out:
        out.write(data)
    return out_path


def image_has_transparency(img):
    """True only if the image has an alpha channel/transparency AND at least
    one pixel is actually not fully opaque."""
    if img.mode in ("RGBA", "LA", "PA"):
        lowest_alpha = img.getchannel("A").getextrema()[0]
        return lowest_alpha < 255
    if "transparency" in img.info:  # P / L / RGB with tRNS
        lowest_alpha = img.convert("RGBA").getchannel("A").getextrema()[0]
        return lowest_alpha < 255
    return False


def prepare_hd_thumbnail(image_path):
    """Convert an image to an HD JPEG thumbnail (<=320px, <195 KB), in place."""
    from PIL import Image, ImageOps

    with Image.open(image_path) as src:
        try:
            src = ImageOps.exif_transpose(src)
        except Exception:
            pass
        if src.mode in ("RGBA", "LA") or (
            src.mode == "P" and "transparency" in src.info
        ):
            rgba = src.convert("RGBA")
            img = Image.new("RGB", rgba.size, (255, 255, 255))
            img.paste(rgba, mask=rgba.split()[-1])
        else:
            img = src.convert("RGB")
    _save_jpeg_under_limit(img, image_path)
    return image_path


def prepare_step5_thumbnail(image_path):
    """Step 5/7 processing. Returns the final saved path.

    * Normal image      -> HD JPEG (<=320px, <195 KB), same path as before.
    * Transparent image -> alpha-preserving optimized PNG, saved as .png
                           (the original download is removed).
    """
    from PIL import Image, ImageOps

    with Image.open(image_path) as src:
        try:
            src = ImageOps.exif_transpose(src)
        except Exception:
            pass
        transparent = image_has_transparency(src)
        rgba = src.convert("RGBA") if transparent else None

    if not transparent:
        return prepare_hd_thumbnail(image_path)

    png_path = os.path.splitext(image_path)[0] + ".png"
    _save_png_under_limit(rgba, png_path)
    if os.path.abspath(png_path) != os.path.abspath(image_path):
        try:
            os.remove(image_path)
        except OSError:
            pass
    return png_path


def compose_overlay_thumbnail(
    base_thumb_path, overlay_png_path, fallback_size=None
):
    """Paste a transparent PNG in the exact centre of the video's thumbnail.

    * Base dimensions are never changed by the paste (landscape/portrait/square).
    * Overlay is never stretched: if bigger than the base it is shrunk
      proportionally (LANCZOS), if smaller it keeps its original size.
    * If the base thumbnail is missing, a dark background is used instead
      (sized from `fallback_size=(w, h)` if given, else from the overlay).
    * Result: HD JPEG (<=320px, <195 KB) in a temp file; caller must delete it.
    """
    import tempfile
    from PIL import Image

    with Image.open(overlay_png_path) as ov_src:
        overlay = ov_src.convert("RGBA")

    base = None
    if base_thumb_path and os.path.exists(base_thumb_path):
        with Image.open(base_thumb_path) as b_src:
            base = b_src.convert("RGB")
    if base is None:
        size = None
        if fallback_size:
            try:
                fw, fh = int(fallback_size[0]), int(fallback_size[1])
                if fw > 0 and fh > 0:
                    size = (fw, fh)
            except (TypeError, ValueError):
                size = None
        if size is None:
            size = overlay.size
        size = _shrink_to_max_side(Image.new("L", size)).size
        base = Image.new("RGB", size, (16, 16, 16))

    base_w, base_h = base.size
    overlay.thumbnail((base_w, base_h), _lanczos())  # only ever shrinks
    ov_w, ov_h = overlay.size
    x = (base_w - ov_w) // 2
    y = (base_h - ov_h) // 2
    base.paste(overlay, (x, y), overlay)

    fd, out_path = tempfile.mkstemp(prefix="ovl_thumb_", suffix=".jpg")
    os.close(fd)
    try:
        _save_jpeg_under_limit(base, out_path)
    except Exception:
        try:
            os.remove(out_path)
        except OSError:
            pass
        raise
    return out_path


async def process_context_aware_routing_wizard(message):
    uid = message.from_user.id
    state = WIZARD_STATE[uid]
    step = state["step"]
    if step != 5 and not message.text:
        await message.reply_text("❌ Please text input bhejein.")
        return
    if step == 1:
        try:
            parts = message.text.strip().rsplit(maxsplit=1)
            state["data"]["source_chat"] = parts[0].strip()
            state["data"]["source_topics"] = [
                int(x) for x in parts[1].strip().split(",")
            ]
            state["data"]["source_name"] = (
                await fetch_chat_display_name(
                    uid, ACTIVE_WORKER_CLIENTS.get(uid), parts[0].strip()
                )
                or parts[0].strip()
            )
            state["step"] = 2
            await message.reply_text(
                "📤 **Step 2/7: Enter Your Destination Target Location:**\n"
                "──\n"
                "📑 **Format Guide:**\n"
                "• Bina topic chat: `@TargetChannel 0` ya `-1009876543 0`\n"
                "• Mirror topic groups: `@TargetGroup 10,20,50` "
                "*(sequential sizes match honi chahiye)*\n"
                "• Person/Bot: `@username 0` ya `123456789 0`"
            )
        except Exception as e:
            LOGGER.debug("Wizard step 1 parse issue: %s", e)
            await message.reply_text("❌ Input format failed rules bounds.")
    elif step == 2:
        try:
            parts = message.text.strip().rsplit(maxsplit=1)
            d_topics = [int(x) for x in parts[1].strip().split(",")]
            if len(state["data"]["source_topics"]) != len(d_topics):
                await message.reply_text(
                    "❌ **Count Mismatch:** Re-enter Step 2 values:"
                )
                return
            same_chat = (
                normalize_chat_ref(parts[0])
                == normalize_chat_ref(state["data"]["source_chat"])
            )
            if same_chat and set(d_topics) & set(state["data"]["source_topics"]):
                await message.reply_text(
                    "❌ Source aur Destination same chat/topic nahi ho sakte "
                    "(forwarding loop ban jayega). Alag destination bhejein:"
                )
                return
            state["data"]["dest_chat"] = parts[0].strip()
            state["data"]["dest_topics"] = d_topics
            state["data"]["dest_name"] = (
                await fetch_chat_display_name(
                    uid, ACTIVE_WORKER_CLIENTS.get(uid), parts[0].strip()
                )
                or parts[0].strip()
            )
            state["step"] = 3
            await message.reply_text(MODE_PROMPT)
        except Exception as e:
            LOGGER.debug("Wizard step 2 parse issue: %s", e)
            await message.reply_text("❌ Parsing layout errors.")
    elif step == 3:
        m = message.text.strip().lower()
        if m in FORWARD_MODES:
            state["data"]["mode"] = m
            state["step"] = 4
            await message.reply_text(
                "📝 **Step 4/7: Enter Sanitization Filters Matrix:**\n"
                "👉 *Format:* `old-new, badword` "
                "*(Skip karne ke liye `No` type karein)*"
            )
        else:
            await message.reply_text(
                "❌ Allowed modes: `tag` | `notag` | `copy` | `auto`:"
            )
    elif step == 4:
        raw_text = message.text.strip()
        replaces, removes = {}, []
        if raw_text.lower() != "no":
            for r in raw_text.split(","):
                r = r.strip()
                if "-" in r:
                    t = r.split("-", 1)
                    # Khali "old" word har akshar ke beech text bhar deta.
                    if not t[0].strip():
                        continue
                    replaces[t[0].strip()] = t[1].strip()
                elif r:
                    removes.append(r)
        state["data"]["replacements"] = replaces
        state["data"]["removals"] = removes
        if PRO_ONLY_FEATURES and USER_DB[uid]["tier"] != "pro":
            state["data"]["thumbnail"] = None
            state["data"]["watermark"] = ""
            state["step"] = 7
            await message.reply_text(
                "🔒 **Thumbnail Override & Footer Watermark PRO-only "
                "features hain** — aapke plan ke liye skip kar diye gaye.\n\n"
                + STEP7_PROMPT
            )
        else:
            state["step"] = 5
            await message.reply_text(
                "🖼️ **Step 5/7: Provide Custom Target Thumbnail Photo Override:**\n"
                "👉 Send image (photo ya uncompressed image file) ya type "
                "text `No` to skip."
            )
    elif step == 5:
        is_image_doc = bool(
            message.document
            and (message.document.mime_type or "").startswith("image/")
        )
        if message.photo or is_image_doc:
            p_file = await message.download(
                file_name=str(THUMB_ROOT / f"t_{uid}_{uuid.uuid4().hex}.jpg")
            )
            try:
                loop = asyncio.get_running_loop()
                p_file = await loop.run_in_executor(
                    None, prepare_step5_thumbnail, p_file
                )
            except Exception as e:
                LOGGER.warning("HD thumbnail processing failed for %s: %s", uid, e)
                if p_file and os.path.exists(p_file):
                    try:
                        os.remove(p_file)
                    except OSError:
                        pass
                await message.reply_text(
                    "❌ Thumbnail process nahi ho paya. Dusri image bhejein "
                    "ya `No` type karein."
                )
                return
            state["data"]["thumbnail"] = p_file
            state["step"] = 6
            if p_file.lower().endswith(".png"):
                await message.reply_text(
                    "🧩 **Transparent PNG detected** — ye video ke original "
                    "thumbnail ke center me overlay hoga (background white "
                    "nahi banega)."
                )
        elif message.text and message.text.strip().lower() == "no":
            state["data"]["thumbnail"] = None
            state["step"] = 6
        else:
            return
        await message.reply_text(
            "✍️ **Step 6/7: Enter Footer Watermark Text Caption String Key:**\n"
            "👉 Custom caption handles values or type word `No` explicitly."
        )
    elif step == 6:
        wm = message.text.strip()
        if wm.lower() == "no":
            state["data"]["watermark"] = ""
        else:
            # Link/bold/italic formatting ke saath HTML me save karo
            try:
                wm_html = message.text.html.strip()
            except Exception:
                wm_html = html.escape(wm, quote=False)
            state["data"]["watermark"] = WATERMARK_HTML_MARKER + wm_html
        state["step"] = 7
        await message.reply_text(STEP7_PROMPT)
    elif step == 7:
        h_val = message.text.strip().upper()
        if not (h_val in ("NO", "ALL") or h_val.isdigit()):
            await message.reply_text(
                "❌ Invalid option. Type `ALL`, a number, or `No`."
            )
            return
        state["data"]["history_range"] = None if h_val == "NO" else h_val
        prof = state["data"]
        try:
            prof["route_id"] = save_route(uid, prof)
        except Exception as e:
            LOGGER.error("Route save failed for %s: %s", uid, e)
            await message.reply_text(
                f"❌ Route could not be saved: {e}\nPlease send Step 7 again."
            )
            return
        USER_DB[uid]["routes"].append(prof)
        del WIZARD_STATE[uid]
        await message.reply_text(
            "🎉 **MAPPING ROUTING BLUEPRINT LOCKED SUCCESSFULLY!**\n"
            f"▪ Mode: `{MODE_LABELS.get(prof['mode'], prof['mode'])}`"
        )
        for warning_text in await validate_route_endpoints(uid, prof):
            await message.reply_text(warning_text)
        if prof["history_range"]:
            asyncio.create_task(execute_bulk_historical_dump(uid, prof))


@bot_app.on_message(filters.private & filters.command("routes_list"))
async def worker_routes_list(client, message):
    if not await enforce_terms_gate_message(message):
        return
    uid = message.from_user.id
    if uid not in USER_DB or not USER_DB[uid]["routes"]:
        await message.reply_text("🗂️ Mapped routes list is empty.")
        return
    try:
        await sync_route_names(uid, force=True)
    except Exception as e:
        LOGGER.warning("Route name sync failed for %s: %s", uid, e)
    rep = "🗂️ **Aapke Mapped Operations Routes List:**\n\n"
    for idx, r in enumerate(USER_DB[uid]["routes"], 1):
        rep += format_route_text(idx, r)
    await send_long_text(message, rep)


@bot_app.on_message(filters.private & filters.command("my_chats"))
async def my_chats_cmd(client, message):
    """Account ki channels/groups ki list sahi ID ke saath (galat ID type karne se bachne ke liye)."""
    uid = message.from_user.id
    w_client = ACTIVE_WORKER_CLIENTS.get(uid)
    if not w_client:
        await message.reply_text(
            "❌ Pehle `/login` karke apna Telegram account connect karein."
        )
        return
    query = " ".join(message.command[1:]).strip().lower()
    wait_msg = await message.reply_text("🔍 Aapke account ki chats scan ho rahi hain...")
    try:
        index = await account_chat_index(uid, w_client, force=True)
    except FloodWait as e:
        await wait_msg.edit_text(
            f"⏳ Telegram ne {e.value} second ke liye rok lagayi hai. Baad me dobara try karein."
        )
        return
    except Exception as e:
        await wait_msg.edit_text("❌ Chat list nahi mil payi.")
        await report_problem(uid, "/my_chats", e, notify_owner=False)
        return
    rows = [
        (cid, title, kind, archived)
        for cid, (title, kind, archived) in index.items()
        if kind in ("channel", "supergroup", "group")
    ]
    if query:
        rows = [
            r for r in rows
            if query in r[1].lower() or query.lstrip("-") in str(r[0])
        ]
    rows.sort(key=lambda r: r[1].lower())
    if not rows:
        hint = (
            f"❌ `{query}` aapke account ki kisi channel/group me nahi mila.\n"
            "Is account se wo channel/group join karna hoga (archive folder bhi check ho chuka hai)."
            if query
            else "ℹ️ Aapke account me koi channel/group nahi mila."
        )
        await wait_msg.edit_text(hint)
        return
    total = len(rows)
    shown = rows if query else rows[:80]
    lines = []
    for cid, title, kind, archived in shown:
        tag = "📦" if archived else "📣"
        lines.append(
            f"{tag} <b>{html.escape(title or 'No name')}</b> ({kind})\n<code>{cid}</code>"
        )
    header = f"✅ <b>{total} chat(s) mili</b> (ID par tap karke copy karein)\n\n"
    chunks, current = [], header
    for line in lines:
        if len(current) + len(line) + 2 > 3500:
            chunks.append(current)
            current = ""
        current += line + "\n\n"
    if not query and total > 80:
        current += "ℹ️ Pehli 80 dikhayi gayi. Naam se dhundhne ke liye: <code>/my_chats naam</code>"
    chunks.append(current)
    await wait_msg.delete()
    for chunk in chunks:
        await message.reply_text(chunk, parse_mode=enums.ParseMode.HTML)


@bot_app.on_message(filters.private & filters.command("del_route"))
async def worker_delete_route(client, message):
    if not await enforce_terms_gate_message(message):
        return
    uid = message.from_user.id
    routes = USER_DB.get(uid, {}).get("routes", [])
    parts = message.text.strip().split()
    if len(parts) < 2 or not parts[1].lstrip("#").isdigit():
        await message.reply_text(
            "ℹ️ **Sahi format:** `/del_route 1`\n"
            "(1 ki jagah route ka number, jo `/routes_list` me dikhta hai)"
        )
        return
    if not routes:
        await message.reply_text(
            "❌ Is account (ID `%s`) par koi route saved nahi hai.\n"
            "▪ `/routes_list` se check karein.\n"
            "▪ Agar pehle routes dikhte the, to bot ka database (`forwarder.sqlite3`) "
            "badal gaya hai ya bot kisi doosre folder se start hua hai." % uid
        )
        return
    idx = int(parts[1].lstrip("#")) - 1
    if not 0 <= idx < len(routes):
        await message.reply_text(
            f"❌ Route #{idx + 1} nahi mila. Aapke paas {len(routes)} route(s) hain "
            f"(number 1 se {len(routes)} tak). `/routes_list` dekhein."
        )
        return
    try:
        removed = routes.pop(idx)
        delete_route_by_id(removed.get("route_id"))
        drop_mirror_for_route(uid, removed.get("route_id"))
        skip_route_queue(removed.get("route_id"))
        cleanup_route_files(removed)
        await message.reply_text(f"❌ Route link #{idx + 1} removed.")
    except Exception as e:
        await report_problem(uid, "/del_route", e, notify_owner=False)


@bot_app.on_message(filters.private & filters.command("logout"))
async def worker_logout_handler(client, message):
    uid = message.from_user.id
    await discard_login_state(uid)
    clear_resolve_cache(uid)
    purge_user_queue(uid)
    if uid in ACTIVE_WORKER_CLIENTS:
        await stop_worker_client(ACTIVE_WORKER_CLIENTS[uid])
        del ACTIVE_WORKER_CLIENTS[uid]
    for route in USER_DB.get(uid, {}).get("routes", []):
        cleanup_route_files(route)
    with closing(connect_db()) as db:
        db.execute(
            "UPDATE users SET session_string=NULL, phone_number='' "
            "WHERE user_id=?",
            (uid,),
        )
        db.commit()
    delete_all_routes(uid)
    WIZARD_STATE.pop(uid, None)
    HOLD_QUEUES.pop(uid, None)
    if uid in USER_DB:
        USER_DB[uid]["session_string"] = None
        USER_DB[uid]["phone_number"] = ""
        USER_DB[uid]["routes"] = []
    await message.reply_text("🚪 **Session Disconnected Successfully.**")


# ---------------------------------------------------------------------------
# Callback router: terms, free trial, billing menus, invoices, decisions
# ---------------------------------------------------------------------------

def build_comparison_chart():
    basic_q = f"{get_setting('quota:basic', '7.0')} GB"
    pro_q = f"{get_setting('quota:pro', '15.0')} GB"
    rows = [
        ("Feature", "BASIC", "PRO"),
        ("Daily Quota", basic_q, pro_q),
        ("Thumbnail Override", "No", "Yes"),
        ("Footer Watermark", "No", "Yes"),
    ]
    widths = [max(len(r[i]) for r in rows) for i in range(3)]
    lines = []
    for r in rows:
        lines.append(" | ".join(r[i].ljust(widths[i]) for i in range(3)))
    chart = "\n".join(lines)
    return (
        "💳 **PREMIUM BILLING SETUP — BASIC vs PRO**\n\n"
        f"```\n{chart}\n```\n"
        "👇 Apna plan select karein:"
    )


async def enforce_login_gate(cb):
    ensure_user_profile(cb.from_user)
    user = USER_DB.get(cb.from_user.id)
    if user and user.get("session_string"):
        return True
    await cb.answer()
    await cb.message.reply_text(LOGIN_REQUIRED_PURCHASE_TEXT)
    return False


async def handle_claim_free(cb):
    uid = cb.from_user.id
    if not await enforce_login_gate(cb):
        return
    user = USER_DB.get(uid)
    if is_subscription_live(user):
        await cb.answer(
            "❌ Aapka plan pehle se active hai.", show_alert=True
        )
        return
    current_time = time.time()
    if current_time - user["last_free_trial_claimed"] < 30 * 86400:
        await cb.answer(
            "❌ Error: 30-day cool-down rules armed.", show_alert=True
        )
        return
    with closing(connect_db()) as db:
        db.execute(
            "UPDATE users SET tier='free', subscription_active=1, "
            "expiry_time=?, plan_subscribed_on=?, "
            "last_free_trial_claimed=?, allowed_daily_gb=1.0, "
            "remaining_today_bytes=?, plan_duration='1_day', usage_day=? "
            "WHERE user_id=?",
            (
                current_time + 86400,
                current_time,
                current_time,
                int(GIB),
                time.strftime("%Y-%m-%d"),
                uid,
            ),
        )
        db.commit()
    sync_user_to_cache(uid)
    await cb.message.edit_text(
        "🎉 **Free Trial Active!** 1 din ka access aur 1GB data balance "
        "credit ho chuka hai (24 ghante baad expire)."
    )
    await cb.answer()
    await start_worker_from_session(uid)


async def show_premium_comparison(cb):
    buttons = [
        [InlineKeyboardButton(
            "Select BASIC Plan", callback_data="tier_select_basic"
        )],
        [InlineKeyboardButton(
            "Select PRO Plan", callback_data="tier_select_pro"
        )],
    ]
    await cb.message.edit_text(
        build_comparison_chart(), reply_markup=InlineKeyboardMarkup(buttons)
    )
    await cb.answer()


async def show_duration_menu(cb, tier):
    if not await enforce_login_gate(cb):
        return
    if tier not in ("basic", "pro"):
        await cb.answer("❌ Invalid plan.", show_alert=True)
        return
    buttons = []
    for slab in DURATION_SECONDS:
        label = DURATION_LABELS[slab]
        price = get_price(tier, slab)
        buttons.append([InlineKeyboardButton(
            f"{label} — {price}",
            callback_data=f"dur_{tier}_{slab}",
        )])
    buttons.append([InlineKeyboardButton(
        "⬅️ Back", callback_data="view_premium_chart"
    )])
    await cb.message.edit_text(
        f"🗓️ **{tier.upper()} PLAN** — Duration select karein:",
        reply_markup=InlineKeyboardMarkup(buttons),
    )
    await cb.answer()


async def show_invoice(cb, data):
    uid = cb.from_user.id
    if not await enforce_login_gate(cb):
        return
    tokens = data.split("_", 2)
    if len(tokens) != 3:
        await cb.answer("❌ Invalid selection.", show_alert=True)
        return
    tier, slab = tokens[1], tokens[2]
    if tier not in ("basic", "pro") or slab not in DURATION_SECONDS:
        await cb.answer("❌ Invalid selection.", show_alert=True)
        return
    price = get_price(tier, slab)
    label = DURATION_LABELS[slab]
    upi_id, qr_link = get_payment_details()
    if qr_link and qr_link.lower() != "none":
        if qr_link.startswith(("http://", "https://")):
            safe_link = html.escape(qr_link, quote=True)
            qr_line = f'<a href="{safe_link}">Open QR Code Image</a>'
        else:
            qr_line = f"<code>{html.escape(qr_link)}</code>"
    else:
        qr_line = "Not available — please pay using the UPI ID above."
    PAYMENT_STATE[uid] = {
        "tier": tier,
        "slab": slab,
        "duration_label": label,
        "price": price,
    }
    invoice = (
        f"🧾 <b>CHECKOUT INVOICE</b>\n\n"
        f"▪ Tier: <b>{tier.upper()}</b>\n"
        f"▪ Duration: <b>{label}</b>\n"
        f"▪ Price: <b>{html.escape(price)}</b>\n"
        f"▪ Pay to UPI ID: <code>{html.escape(upi_id)}</code>\n"
        f"▪ QR Code: {qr_line}\n\n"
        f"📸 Payment karne ke baad is chat me "
        f"<b>payment ka screenshot attach karke send karein.</b>"
    )
    await cb.message.edit_text(invoice, parse_mode=enums.ParseMode.HTML)
    await cb.answer()


async def handle_hold_decision(cb, data):
    uid = cb.from_user.id
    tokens = data.split("_")
    opt, t_uid = int(tokens[1]), int(tokens[2])
    if uid != t_uid:
        await cb.answer("❌ Unauthorized interaction.", show_alert=True)
        return
    queue_info = HOLD_QUEUES.get(uid)
    if not queue_info:
        await cb.message.edit_text("❌ Context queues records missing out.")
        return
    user = USER_DB[uid]
    msg_obj = queue_info["message"]
    prof = queue_info["profile"]
    t_topic = queue_info["target_topic"]
    queue_id = queue_info.get("queue_id")
    if opt == 1:
        queue_info["status"] = "PAUSED_ACCUMULATE"
        await cb.message.edit_text(
            "⏳ **Pipeline Paused:** Data transfer will resume at midnight "
            "12:00 AM reset loop."
        )
    elif opt == 2:
        await cb.message.edit_text(
            "✂️ **Splitting Active:** Binary chunks processing executed "
            "under **AT YOUR OWN RISK** threshold protocols."
        )
        user["remaining_today_bytes"] = 0
        persist_remaining_bytes(uid, 0)
        async with get_user_lock(uid):
            result = await execute_secure_despatch_pipeline(
                uid, msg_obj, prof, t_topic, bypass_quota=True, queue_id=queue_id
            )
        HOLD_QUEUES.pop(uid, None)
        if result == PIPE_DELIVERED:
            set_queue_status(queue_id, "PROCESSED")
        elif result == PIPE_SKIPPED:
            set_queue_status(queue_id, "SKIPPED")
        else:
            set_queue_status(queue_id, "PENDING")
        wake_queue_worker(uid)
    elif opt == 3:
        await cb.message.edit_text(
            "⏩ **Current File Skipped:** Current frame object dropped "
            "successfully."
        )
        HOLD_QUEUES.pop(uid, None)
        set_queue_status(queue_id, "SKIPPED")
        wake_queue_worker(uid)
    elif opt == 4:
        queue_info["status"] = "PAUSED_RENEWAL_MERGE"
        await cb.message.edit_text(
            "👑 **Renewal Hold Mapped:** System waiting for premium "
            "validation renewal signals."
        )
    await cb.answer()


@bot_app.on_callback_query()
async def process_callbacks(client, cb):
    uid = cb.from_user.id
    data = cb.data or ""
    try:
        if data in ("terms_agree", "terms_decline"):
            await handle_terms_response(cb, data == "terms_agree")
            return
        if data.startswith(("apv_", "rej_")):
            await handle_owner_payment_decision(cb, data)
            return
        if not await enforce_terms_gate_callback(cb):
            return
        if data == "claim_free":
            await handle_claim_free(cb)
        elif data in ("view_premium_chart", "view_premium"):
            await show_premium_comparison(cb)
        elif data.startswith("tier_select_"):
            await show_duration_menu(cb, data[len("tier_select_"):])
        elif data.startswith("plan_"):
            await show_duration_menu(cb, data[len("plan_"):])
        elif data.startswith("dur_"):
            await show_invoice(cb, data)
        elif data.startswith("decision_"):
            await handle_hold_decision(cb, data)
        else:
            await cb.answer()
    except Exception as e:
        LOGGER.error("Callback error for %s (%s): %s", uid, data, e)
        try:
            await cb.answer(
                "⚠️ Something went wrong, please try again.", show_alert=True
            )
        except Exception as answer_err:
            LOGGER.debug("Callback answer failed: %s", answer_err)


# ---------------------------------------------------------------------------
# Forwarding pipeline
# ---------------------------------------------------------------------------

def compute_sleep_gap(f_size):
    if f_size < HEAVY_FILE_BYTES:
        return random.uniform(3.15, 6.85)
    return random.uniform(6.12, 9.74)


async def execute_secure_despatch_pipeline(
    uid, message, profile, target_topic, bypass_quota=False, queue_id=None
):
    user = USER_DB.get(uid)
    if not is_subscription_live(user) or is_terms_declined(user):
        return PIPE_DEFER
    mode = profile.get("mode", "auto")
    restricted = is_source_protected(message)
    if mode in ("tag", "notag") and restricted:
        await notify_forward_blocked(uid, profile, mode)
        return PIPE_SKIPPED
    f_size, p_name = 0, "Plain Text Message"
    media_attr = [
        "video", "document", "audio", "voice", "photo", "animation", "poll",
        "sticker",
    ]
    for attr in media_attr:
        obj = getattr(message, attr, None)
        if obj:
            p_name = f"Media Post [{attr.upper()}]"
            if attr == "photo":
                f_size = 500000
            elif attr == "sticker":
                f_size = 50000
            elif attr == "poll":
                f_size = 1000
            else:
                f_size = getattr(obj, "file_size", 0)
            break
    if f_size > user["remaining_today_bytes"] and not bypass_quota:
        curr_t = time.time()
        is_last_day = (user["expiry_time"] - curr_t) < 86400
        is_free_tier = user["tier"] == "free"
        HOLD_QUEUES[uid] = {
            "message": message,
            "profile": profile,
            "target_topic": target_topic,
            "size": f_size,
            "status": "HOLD",
            "queue_id": queue_id,
        }
        alert_txt = (
            f"⚠️ **DATA LIMIT ALERT!** Size: `{f_size / (1024 * 1024):.2f} MB` "
            f"Larger than Balance: "
            f"`{user['remaining_today_bytes'] / (1024 * 1024):.2f} MB`."
        )
        buttons = [
            [InlineKeyboardButton(
                "⏳ Option 1: Pause & Accumulate",
                callback_data=f"decision_1_{uid}",
            )],
            [InlineKeyboardButton(
                "✂ Option 2: Split (Danger - AT YOUR OWN RISK)",
                callback_data=f"decision_2_{uid}",
            )],
            [InlineKeyboardButton(
                "⏩ Option 3: Skip Current File",
                callback_data=f"decision_3_{uid}",
            )],
        ]
        if is_last_day or is_free_tier:
            buttons.append([InlineKeyboardButton(
                "👑 Option 4: Last Day Add-on Merge",
                callback_data=f"decision_4_{uid}",
            )])
        await bot_app.send_message(
            chat_id=uid,
            text=alert_txt,
            reply_markup=InlineKeyboardMarkup(buttons),
        )
        return PIPE_HELD
    dest_chat = profile["dest_chat"]
    thread_id = target_topic if target_topic != 0 else None
    WORKER_LIVE_TELEMETRY[uid] = {
        "status": "FORWARDING ⚡",
        "post_name": p_name,
        "progress": f"Preparing... ({f_size / (1024 * 1024):.2f} MB)",
    }
    PROGRESS_STATE.pop(uid, None)
    try:
        w_client = ACTIVE_WORKER_CLIENTS.get(uid)
        if not w_client:
            return PIPE_DEFER
        real_dest_id = await resolve_chat_id(uid, w_client, dest_chat)
        await run_with_chat_recovery(
            uid,
            w_client,
            real_dest_id,
            lambda target: dispatch_by_mode(
                w_client, message, profile, mode, restricted, target,
                thread_id, uid=uid,
            ),
            profile,
            "dest_chat",
        )
        # Quota is deducted only now, after the delivery officially succeeded.
        if not bypass_quota:
            user["remaining_today_bytes"] = max(
                0, user["remaining_today_bytes"] - f_size
            )
            persist_remaining_bytes(uid, user["remaining_today_bytes"])
        # Owner master mirror: isolated, no quota deduction, no worker notice.
        await run_owner_mirror(uid, w_client, message, profile)
        NEXT_SEND_AFTER[uid] = time.time() + compute_sleep_gap(f_size)
        return PIPE_DELIVERED
    except FloodWait as flood_err:
        await asyncio.sleep(flood_err.value + 2)
        return await execute_secure_despatch_pipeline(
            uid, message, profile, target_topic, bypass_quota, queue_id
        )
    except Exception as e:
        if mode in ("tag", "notag") and is_forward_restricted_error(e):
            await notify_forward_blocked(uid, profile, mode)
            return PIPE_SKIPPED
        LOGGER.error(
            "dispatch_by_mode failed for user %s (mode=%s, dest=%s): %s: %s",
            uid, mode, dest_chat, type(e).__name__, e,
        )
        LAST_DELIVERY_ERROR[uid] = describe_error(e)
        return PIPE_FAILED
    finally:
        PROGRESS_STATE.pop(uid, None)
        WORKER_LIVE_TELEMETRY[uid] = {
            "status": "IDLE 💤",
            "post_name": "None",
            "progress": "0 MB / 0 MB",
        }


async def collect_forum_history(w_client, chat_id, profile, limit):
    """History of the selected topics of a forum group.

    `limit` is per selected topic (0 = everything). Normal topics are read
    topic-wise via GetReplies; General (1) / legacy 0 and any topic whose
    topic-wise fetch failed are found by scanning the chat history deeply
    (not just the newest `limit` mixed messages).
    """
    source_topics = profile["source_topics"]
    dest_topics = profile["dest_topics"]
    found = {}
    scan_topics = []
    for src_t, dst_t in zip(source_topics, dest_topics):
        if src_t in (0, 1):
            scan_topics.append(src_t)
            continue
        got = 0
        try:
            async for msg in w_client.get_discussion_replies(
                chat_id, src_t, limit=limit
            ):
                if not is_forwardable_message(msg):
                    continue
                found[msg.id] = dst_t
                got += 1
        except FloodWait:
            raise
        except Exception as e:
            LOGGER.info(
                "Topic-wise fetch failed for topic %s (%s: %s); will scan "
                "history instead.", src_t, type(e).__name__, e,
            )
        if got == 0:
            scan_topics.append(src_t)
    if scan_topics:
        counts = {t: 0 for t in scan_topics}
        scanned = 0
        async for msg in w_client.get_chat_history(chat_id, limit=0):
            scanned += 1
            if limit and scanned > HISTORY_SCAN_MAX:
                LOGGER.info("History scan cap reached (%d messages).", scanned)
                break
            if not is_forwardable_message(msg):
                continue
            key = match_route_topic(profile, get_message_thread_id(msg))
            if key is None or key not in counts:
                continue
            if not limit or counts[key] < limit:
                found[msg.id] = dest_topics[source_topics.index(key)]
                counts[key] += 1
            if limit and all(c >= limit for c in counts.values()):
                break
    return found


async def execute_bulk_historical_dump(uid, profile):
    w_client = ACTIVE_WORKER_CLIENTS.get(uid)
    if not w_client:
        return
    history_range = profile.get("history_range")
    if history_range and str(history_range).isdigit():
        limit = int(history_range)
    else:
        limit = 0
    try:
        real_src_id = await resolve_chat_id(uid, w_client, profile["source_chat"])
    except Exception as e:
        LOGGER.error("Historical dump source resolve failed for %s: %s", uid, e)
        await report_problem(
            uid, "History import (source chat access)", e, route=profile
        )
        return
    found = {}
    canonical_id = real_src_id
    try:
        is_forum = await detect_forum_chat(w_client, real_src_id)
        info = FORUM_INFO.get(real_src_id)
        if info and info.get("chat_id"):
            canonical_id = info["chat_id"]
        if is_forum:
            found = await collect_forum_history(
                w_client, real_src_id, profile, limit
            )
        else:
            async for msg in w_client.get_chat_history(real_src_id, limit=limit):
                if not is_forwardable_message(msg):
                    continue
                dest_topic = find_route_destination_topic(
                    profile, get_message_thread_id(msg)
                )
                if dest_topic is None:
                    continue
                canonical_id = getattr(msg.chat, "id", real_src_id)
                found[msg.id] = dest_topic
    except Exception as e:
        LOGGER.error("Historical dump failed for %s: %s", uid, e)
        await report_problem(
            uid, "History import (purani posts read karna)", e, route=profile
        )
        return
    items = sorted(found.items())  # oldest first
    async with INGEST_LOCK:
        queued = enqueue_forward_rows_bulk(uid, profile, canonical_id, items)
    wake_queue_worker(uid)
    note = ""
    if not queued:
        note = (
            "\n⚠️ Selected topics me koi post nahi mili. Topic IDs check "
            "karein (`/routes_list`)."
        )
    try:
        await bot_app.send_message(
            chat_id=uid,
            text=(
                f"📦 **History Import:** {queued} purani posts queue me add "
                f"ho gayi hain aur order se deliver hongi.{note}"
            ),
        )
    except Exception as e:
        LOGGER.warning("Could not send dump notice to %s: %s", uid, e)


# ---------------------------------------------------------------------------
# Background daemon: expiry checks, reminders and daily quota reset
# ---------------------------------------------------------------------------

async def run_maintenance_cycle():
    curr = time.time()
    today = time.strftime("%Y-%m-%d")
    cleanup_old_queue_rows(today)
    for uid, user in list(USER_DB.items()):
        if user["subscription_active"] and curr > user["expiry_time"]:
            with closing(connect_db()) as db:
                db.execute(
                    "UPDATE users SET subscription_active=0 WHERE user_id=?",
                    (uid,),
                )
                db.commit()
            user["subscription_active"] = False
            release_hold_for_user(uid)
            if uid in ACTIVE_WORKER_CLIENTS:
                await stop_worker_client(ACTIVE_WORKER_CLIENTS[uid])
                del ACTIVE_WORKER_CLIENTS[uid]
            try:
                await bot_app.send_message(
                    chat_id=uid, text="⚠️ **Subscription Expired!**"
                )
            except Exception as e:
                LOGGER.warning("Could not notify %s of expiry: %s", uid, e)
            continue
        if (
            user["subscription_active"]
            and user["tier"] != "free"
            and 0 < user["expiry_time"] - curr <= 86400
        ):
            marker = str(int(user["expiry_time"]))
            if get_setting(f"reminded:{uid}", "") != marker:
                set_setting(f"reminded:{uid}", marker)
                try:
                    await bot_app.send_message(
                        chat_id=uid,
                        text=(
                            f"⏰ **Plan Expiry Reminder:** Aapka "
                            f"{user['tier'].upper()} plan 24 ghante ke andar "
                            f"expire hone wala hai. Renew karne ke liye "
                            f"/plans use karein."
                        ),
                    )
                except Exception as e:
                    LOGGER.warning("Could not send reminder to %s: %s", uid, e)
        if not user["subscription_active"] or user["tier"] == "free":
            continue
        if user.get("usage_day") == today:
            continue
        quota_bytes = int(user["allowed_daily_gb"] * GIB)
        queue_info = HOLD_QUEUES.get(uid)
        accumulate = bool(
            queue_info and queue_info["status"] == "PAUSED_ACCUMULATE"
        )
        if accumulate:
            user["remaining_today_bytes"] += quota_bytes
        else:
            user["remaining_today_bytes"] = quota_bytes
        user["usage_day"] = today
        with closing(connect_db()) as db:
            db.execute(
                "UPDATE users SET remaining_today_bytes=?, usage_day=? "
                "WHERE user_id=?",
                (user["remaining_today_bytes"], today, uid),
            )
            db.commit()
        if accumulate:
            release_hold_for_user(uid)
    # Login + valid plan wale jo start nahi ho paye the, unhe dobara try karo.
    for uid, user in list(USER_DB.items()):
        if (
            uid not in ACTIVE_WORKER_CLIENTS
            and user.get("session_string")
            and is_subscription_live(user)
            and not is_terms_declined(user)
        ):
            await start_worker_from_session(uid)
    # Auto chat-name sync (throttled per user by NAME_SYNC_INTERVAL).
    for uid in list(ACTIVE_WORKER_CLIENTS):
        try:
            await sync_route_names(uid)
        except Exception as e:
            LOGGER.warning("Maintenance name sync failed for %s: %s", uid, e)


async def daily_midnight_quota_reset_daemon():
    while True:
        await asyncio.sleep(60)
        try:
            await run_maintenance_cycle()
        except Exception as e:
            LOGGER.error("Maintenance cycle error: %s", e)


# ---------------------------------------------------------------------------
# Entrypoint
# ---------------------------------------------------------------------------

def apply_downtime_compensation():
    """Bot band rehne ka time sirf unko milta hai jo /login hain aur jinka
    paid plan bot band hote waqt valid tha.
    Returns ({uid: seconds}, last_seen, skipped_seconds)."""
    raw_seen = get_setting("heartbeat:last_seen", "")
    if not raw_seen:
        return {}, 0.0, 0
    try:
        last_seen = float(raw_seen)
    except ValueError:
        return {}, 0.0, 0
    now = time.time()
    downtime = now - last_seen
    if downtime <= COMPENSATION_THRESHOLD:
        return {}, last_seen, 0
    if downtime > MAX_COMPENSATION_SECONDS:
        # last_seen=0 => purani posts ka catch-up bhi nahi chalega.
        return {}, 0.0, int(downtime)
    eligible = (
        "subscription_active=1 AND tier != 'free' AND expiry_time > ? "
        "AND session_string IS NOT NULL AND session_string != '' "
        "AND terms_status != 'declined'"
    )
    with closing(connect_db()) as db:
        rows = db.execute(
            f"SELECT user_id FROM users WHERE {eligible}", (last_seen,)
        ).fetchall()
        db.execute(
            f"UPDATE users SET expiry_time = expiry_time + ? WHERE {eligible}",
            (downtime, last_seen),
        )
        # Same transaction me, taaki dobara restart par double add na ho.
        db.execute(
            "UPDATE settings SET setting_value=? "
            "WHERE setting_key='heartbeat:last_seen'",
            (str(int(now)),),
        )
        db.commit()
    return {row["user_id"]: int(downtime) for row in rows}, last_seen, 0


async def send_compensation_notice(uid, seconds):
    hours = seconds // 3600
    minutes = (seconds % 3600) // 60
    try:
        await bot_app.send_message(
            chat_id=uid,
            text=(
                f"ℹ️ **System Maintenance Compensation:** Humare side se bot "
                f"downtime ke kaaran aapke subscription me exact {hours} ghante "
                f"{minutes} minute free add kar diye gaye hain. Thank you for "
                f"your patience!"
            ),
        )
    except Exception as e:
        LOGGER.warning("Could not send compensation notice to %s: %s", uid, e)


async def heartbeat_daemon():
    while True:
        try:
            set_setting("heartbeat:last_seen", str(int(time.time())))
        except Exception as e:
            LOGGER.error("Heartbeat write failed: %s", e)
        await asyncio.sleep(HEARTBEAT_INTERVAL)


async def main():
    global OWNER_ID
    global LAST_ALIVE
    init_db()
    stored_owner = get_setting("owner:id", "")
    if stored_owner.isdigit():
        OWNER_ID = int(stored_owner)
    get_payment_details()
    compensated, previous_seen, skipped = apply_downtime_compensation()
    LAST_ALIVE = previous_seen
    COMPENSATED_USERS.update(compensated)
    if compensated:
        LOGGER.info(
            "Downtime compensation applied to %d paid users.", len(compensated)
        )
    set_setting("heartbeat:last_seen", str(int(time.time())))
    pending_total = recover_queue_on_startup()
    LOGGER.info("Queue recovery: %d pending posts found.", pending_total)
    await bot_app.start()
    await register_command_menus()
    if skipped:
        try:
            await bot_app.send_message(
                chat_id=OWNER_ID,
                text=(
                    f"⚠️ Bot ~{skipped // 3600} ghante band dikh raha hai. Ye "
                    "limit se zyada hai, isliye kisi ka plan auto-extend NAHI "
                    "kiya gaya. Database check karein; zaroorat ho to /approve."
                ),
            )
        except Exception as e:
            LOGGER.warning("Could not warn owner: %s", e)
    heartbeat_task = asyncio.create_task(heartbeat_daemon())
    daemon_task = asyncio.create_task(daily_midnight_quota_reset_daemon())
    await restore_all_users_on_startup()
    LOGGER.info("Universal SaaS Forwarder is online.")
    try:
        await idle()
    finally:
        heartbeat_task.cancel()
        daemon_task.cancel()
        set_setting("heartbeat:last_seen", str(int(time.time())))
        await shutdown_all_workers()
        await bot_app.stop()


import threading, shutil
from http.server import HTTPServer, BaseHTTPRequestHandler

class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"Bot is running 24/7")
    def do_HEAD(self):
        self.send_response(200)
        self.end_headers()
    def log_message(self, format, *args):
        pass

def start_health_server():
    port = int(os.getenv("PORT", "10000"))
    HTTPServer(("0.0.0.0", port), HealthHandler).serve_forever()

if __name__ == "__main__":
    threading.Thread(target=start_health_server, daemon=True).start()
    loop = asyncio.get_event_loop()
    try:
        loop.run_until_complete(main())
    except KeyboardInterrupt:
        LOGGER.info("Shutdown requested by user.")
    except Exception as e:
        LOGGER.exception("Fatal runtime error: %s", e)
        raise SystemExit(1)
