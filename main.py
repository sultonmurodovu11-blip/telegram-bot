
from __future__ import annotations

import asyncio
import html
import importlib
import logging
import os
import re
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from functools import partial
from typing import TYPE_CHECKING

try:
    from keep_alive import keep_alive, set_health_state
except ImportError:
    from .keep_alive import keep_alive, set_health_state

BOT_TOKEN = os.environ.get("BOT_TOKEN", "").strip()
# Bir nechta admin: Render'da ADMIN_ID = "7632259162,6102256074" (vergul yoki bo'shliq bilan)
_admin_id_list = [int(x) for x in re.findall(r"\d+", os.environ.get("ADMIN_ID", ""))] or [7632259162, 6102256074]
ADMIN_IDS = set(_admin_id_list)
ADMIN_ID = _admin_id_list[0]  # asosiy admin (ichki ro'yxatlar kaliti uchun)
DEFAULT_INSTAGRAM_URL = "https://www.instagram.com/kinotop.bot/"
INSTAGRAM_CHANNEL_URL = os.environ.get("INSTAGRAM_CHANNEL_URL", "").strip() or DEFAULT_INSTAGRAM_URL

VERIFICATION_BOT_URL = os.environ.get("VERIFICATION_BOT_URL", "https://t.me/gram_prbot?start=6102256074").strip()
VERIFICATION_WAIT_SECONDS = 15

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s:%(name)s:%(message)s",
)
logger = logging.getLogger(__name__)

if TYPE_CHECKING:
    from telegram import Update
    from telegram.ext import ContextTypes

ApplicationBuilder = None
CallbackQueryHandler = None
CommandHandler = None
ContextTypes = None
ConversationHandler = None
MessageHandler = None
filters = None
InlineKeyboardButton = None
InlineKeyboardMarkup = None
ReplyKeyboardMarkup = None
ReplyKeyboardRemove = None
MongoClient = None
PyMongoError = Exception


def ensure_telegram_imports():
    global ApplicationBuilder, CallbackQueryHandler, CommandHandler, ContextTypes
    global ConversationHandler, MessageHandler, filters
    global InlineKeyboardButton, InlineKeyboardMarkup, ReplyKeyboardMarkup, ReplyKeyboardRemove
    if ApplicationBuilder is not None:
        return

    telegram = importlib.import_module("telegram")
    telegram_ext = importlib.import_module("telegram.ext")
    InlineKeyboardButton = telegram.InlineKeyboardButton
    InlineKeyboardMarkup = telegram.InlineKeyboardMarkup
    ReplyKeyboardMarkup = telegram.ReplyKeyboardMarkup
    ReplyKeyboardRemove = telegram.ReplyKeyboardRemove
    ApplicationBuilder = telegram_ext.ApplicationBuilder
    CallbackQueryHandler = telegram_ext.CallbackQueryHandler
    CommandHandler = telegram_ext.CommandHandler
    ContextTypes = telegram_ext.ContextTypes
    ConversationHandler = telegram_ext.ConversationHandler
    MessageHandler = telegram_ext.MessageHandler
    filters = telegram_ext.filters


def ensure_pymongo_imports():
    global MongoClient, PyMongoError
    if MongoClient is not None and PyMongoError is not Exception:
        return

    pymongo = importlib.import_module("pymongo")
    pymongo_errors = importlib.import_module("pymongo.errors")
    MongoClient = pymongo.MongoClient
    PyMongoError = pymongo_errors.PyMongoError


MONGO_URL = os.environ.get("MONGO_URL", "").strip()
client = None
db = None
movies_col = None
series_col = None
folders_col = None
users_col = None
channels_col = None
SERVICE_UNAVAILABLE_TEXT = "Serverda vaqtincha muammo bor. Keyinroq yana urinib ko'ring."
BOT_STARTED_AT = time.time()
DEFAULT_SIFAT = os.environ.get("DEFAULT_SIFAT", "720p").strip() or "720p"
DEFAULT_TIL = os.environ.get("DEFAULT_TIL", "O'zbek").strip() or "O'zbek"
DEFAULT_VAQT = os.environ.get("DEFAULT_VAQT", "-").strip() or "-"
KEEP_PREVIOUS_TEXT = "♻️ Oldingisini qoldirish"
CONFIRM_SAVE_TEXT = "✅ Saqlash"
CONFIRM_CANCEL_TEXT = "❌ Bekor qilish"
FOLDER_SKIP_TEXT = "❌ Yo'q, oddiy saqlash"
FOLDER_CREATE_TEXT = "🆕 Yangi jild yaratish"
FOLDER_ADD_EXISTING_TEXT = "📂 Mavjud jildga qo'shish"
FOLDER_BACK_TEXT = "🔙 Orqaga"
JILD_FINISH_TEXT = "✅ Tugatish"
JILD_CLEAR_TEXT = "🧹 Tozalash"
DURATION_CONFIRM_TEXT = "✅ Vaqtni tasdiqlash"
DURATION_BACKSPACE_TEXT = "⌫ O'chirish"
DURATION_CLEAR_TEXT = "🧹 Tozalash"
DURATION_ALLOWED_CHARS = set("0123456789:")
DURATION_MAX_LENGTH = 10
SERIES_CALLBACK_PREFIX = "series_part:"

_broadcast_active = False
_background_tasks = set()  # fondagi vazifalar (havolasi saqlanmasa Python ularni yo'qotishi mumkin)
_broadcast_status_message_id = None
_admin_sent_messages = {}  # {ADMIN_ID: [{"msg_id": int, "chat_id": int, "preview": str}]}


def reset_db_connection():
    global client, db, movies_col, series_col, folders_col, users_col, channels_col
    if client is not None:
        try:
            client.close()
        except Exception:
            pass
    client = None
    db = None
    movies_col = None
    series_col = None
    folders_col = None
    users_col = None
    channels_col = None
    set_health_state(db="disconnected")


_db_lock = threading.Lock()


def get_movies_col():
    global client, db, movies_col, series_col, folders_col, users_col, channels_col
    if movies_col is not None:
        return movies_col
    # Bir nechta oqim bir vaqtda ulanmasin (baza so'rovlari alohida oqimlarda bajariladi)
    with _db_lock:
        if movies_col is not None:
            return movies_col
        ensure_pymongo_imports()
        if not MONGO_URL:
            set_health_state(db="error", last_error="MONGO_URL topilmadi")
            raise RuntimeError("MONGO_URL topilmadi. Environment variable sifatida sozlang.")
        try:
            client = MongoClient(
                MONGO_URL,
                serverSelectionTimeoutMS=5000,
                connectTimeoutMS=5000,
                socketTimeoutMS=5000,
                maxPoolSize=50,
            )
            client.admin.command("ping")
            db = client["moviebot"]
            series_col = db["series_groups"]
            folders_col = db["movie_folders"]
            users_col = db["users"]
            channels_col = db["required_channels"]
            movies_col = db["movies"]  # oxirida: boshqa oqimlar tayyor kolleksiyalarni ko'rsin
            set_health_state(db="connected", last_error="")
            return movies_col
        except Exception as exc:
            reset_db_connection()
            set_health_state(db="error", last_error=f"MongoDB: {exc}")
            raise


# Baza uchun alohida oqimlar hovuzi: standart hovuz kichik serverda atigi ~5 ta oqim bo'ladi
_DB_EXECUTOR = ThreadPoolExecutor(max_workers=32, thread_name_prefix="db")


async def db_call(fn, *args, **kwargs):
    """Sinxron MongoDB chaqiruvini alohida oqimda bajaradi — bot boshqa foydalanuvchilarni kutib qolmaydi."""
    return await asyncio.get_running_loop().run_in_executor(_DB_EXECUTOR, partial(fn, *args, **kwargs))


def run_in_background(fn, *args):
    """Javobni kutmasdan fonda bajarish (statistika, ko'rishlar soni). fn o'z xatolarini o'zi ushlashi kerak."""
    try:
        asyncio.get_running_loop().run_in_executor(_DB_EXECUTOR, partial(fn, *args))
    except RuntimeError:
        fn(*args)


def ensure_indexes():
    """Tez qidiruv uchun indekslar (bir marta, fonda). Bor bo'lsa hech narsa qilmaydi."""
    try:
        get_movies_col()
        movies_col.create_index("code")
        movies_col.create_index("file_id")
        movies_col.create_index([("views", -1)])
        users_col.create_index("user_id")
        folders_col.create_index("codes")
        folders_col.create_index("name")
        series_col.create_index([("start_code_num", 1), ("end_code_num", 1)])
        db["join_requests"].create_index([("user_id", 1), ("chat_id", 1)])
        logger.info("MongoDB indekslari tayyor")
    except Exception:
        logger.exception("MongoDB indekslarini yaratishda xato (bot baribir ishlaydi)")


def save_join_request(chat_id, user_id):
    """Zayafka: foydalanuvchi kanalga qo'shilish so'rovi yubordi."""
    get_movies_col()
    db["join_requests"].update_one(
        {"chat_id": chat_id, "user_id": user_id},
        {"$set": {"at": int(time.time())}},
        upsert=True,
    )


def get_join_requested_chat_ids(user_id, chat_ids):
    get_movies_col()
    return {
        doc["chat_id"]
        for doc in db["join_requests"].find(
            {"user_id": user_id, "chat_id": {"$in": list(chat_ids)}}, {"chat_id": 1, "_id": 0}
        )
    }


def run_db(operation):
    col = get_movies_col()
    try:
        return operation(col)
    except PyMongoError as exc:
        reset_db_connection()
        set_health_state(db="error", last_error=f"MongoDB: {exc}")
        raise


def get_users_col():
    global users_col
    if users_col is not None:
        return users_col
    get_movies_col()
    return users_col


def run_users_db(operation):
    col = get_users_col()
    try:
        return operation(col)
    except PyMongoError as exc:
        reset_db_connection()
        set_health_state(db="error", last_error=f"MongoDB: {exc}")
        raise


def get_series_col():
    global series_col
    if series_col is not None:
        return series_col
    get_movies_col()
    return series_col


def run_series_db(operation):
    col = get_series_col()
    try:
        return operation(col)
    except PyMongoError as exc:
        reset_db_connection()
        set_health_state(db="error", last_error=f"MongoDB: {exc}")
        raise


def get_folders_col():
    global folders_col
    if folders_col is not None:
        return folders_col
    get_movies_col()
    return folders_col


def run_folders_db(operation):
    col = get_folders_col()
    try:
        return operation(col)
    except PyMongoError as exc:
        reset_db_connection()
        set_health_state(db="error", last_error=f"MongoDB: {exc}")
        raise


def get_channels_col():
    global channels_col
    if channels_col is not None:
        return channels_col
    get_movies_col()
    return channels_col


def run_channels_db(operation):
    col = get_channels_col()
    try:
        return operation(col)
    except PyMongoError as exc:
        reset_db_connection()
        set_health_state(db="error", last_error=f"MongoDB: {exc}")
        raise


_invalid_channel_docs = 0  # bazadagi tushunib bo'lmaydigan kanal yozuvlari soni


def _normalize_channel(doc):
    """Bazadagi kanal yozuvini yagona ko'rinishga keltiradi.
    Eski versiyalar boshqa maydon nomlarini ishlatgan bo'lishi mumkin (channel_id, id, channel, url...)."""
    raw_ref = doc.get("chat_id", doc.get("channel_id", doc.get("id", doc.get("channel"))))
    username = str(doc.get("username") or doc.get("channel_username") or "").strip().lstrip("@")
    if isinstance(raw_ref, str):
        ref = raw_ref.strip()
        if "t.me/" in ref and "/+" not in ref and "joinchat" not in ref:
            ref = "@" + ref.rstrip("/").rsplit("/", 1)[-1]
        if ref.startswith("@"):
            username = username or ref[1:]
            raw_ref = None
        elif ref.lstrip("-").isdigit():
            raw_ref = int(ref)
        else:
            raw_ref = None
    if isinstance(raw_ref, bool) or not isinstance(raw_ref, int):
        raw_ref = None
    stored_link = str(doc.get("link") or doc.get("url") or doc.get("invite_link") or "").strip()
    if not username and raw_ref is None and "t.me/" in stored_link and "/+" not in stored_link and "joinchat" not in stored_link:
        username = stored_link.rstrip("/").rsplit("/", 1)[-1].lstrip("@")
    chat_id = raw_ref if raw_ref is not None else (f"@{username}" if username else None)
    link = stored_link or (f"https://t.me/{username}" if username else None)
    if chat_id is None or not link:
        return None
    return {
        "doc_id": str(doc.get("_id", "")),
        "chat_id": chat_id,
        "title": str(doc.get("title") or doc.get("name") or (f"@{username}" if username else chat_id)),
        "username": username,
        "link": str(link),
        "join_request": bool(doc.get("join_request")),
    }


def set_channel_join_link(doc_id, chat_id, link):
    key = doc_id
    try:
        key = importlib.import_module("bson").ObjectId(doc_id)
    except Exception:
        pass
    run_channels_db(
        lambda col: col.update_one(
            {"_id": key}, {"$set": {"chat_id": chat_id, "link": link, "join_request": True}}
        )
    )


def channels_needing_join_link(channels):
    """Yopiq kanal (username yo'q), lekin hali oddiy havola bilan saqlangan."""
    return [
        c for c in channels
        if isinstance(c["chat_id"], int) and not c.get("username") and not c.get("join_request")
    ]


def get_required_channels():
    global _invalid_channel_docs
    docs = run_channels_db(lambda col: list(col.find({})))
    channels = []
    invalid = 0
    for doc in docs:
        channel = _normalize_channel(doc)
        if channel is None:
            invalid += 1
            logger.warning("Kanal yozuvini tushunib bo'lmadi, e'tiborga olinmadi: %r", doc)
        else:
            channels.append(channel)
    _invalid_channel_docs = invalid
    return channels


def delete_invalid_channel_docs():
    docs = run_channels_db(lambda col: list(col.find({})))
    bad_ids = [doc["_id"] for doc in docs if _normalize_channel(doc) is None and "_id" in doc]
    if bad_ids:
        run_channels_db(lambda col: col.delete_many({"_id": {"$in": bad_ids}}))
    return len(bad_ids)


def save_required_channel(doc):
    run_channels_db(
        lambda col: col.update_one(
            {"chat_id": doc["chat_id"]},
            {"$set": doc, "$setOnInsert": {"added_at": int(time.time())}},
            upsert=True,
        )
    )


def delete_required_channel(doc_id):
    """Kanal yozuvini MongoDB _id bo'yicha o'chiradi (eski formatdagi yozuvlar ham o'chadi)."""
    key = doc_id
    try:
        key = importlib.import_module("bson").ObjectId(doc_id)
    except Exception:
        pass
    run_channels_db(lambda col: col.delete_one({"_id": key}))


def save_movie(code, data):
    run_db(lambda col: col.update_one({"code": code}, {"$set": {**data, "code": code}}, upsert=True))


def delete_movie_db(code):
    run_db(lambda col: col.delete_one({"code": code}))


def movie_exists(code):
    return run_db(lambda col: col.find_one({"code": code}) is not None)


def get_movie_by_file_id(file_id):
    doc = run_db(lambda col: col.find_one({"file_id": file_id}, {"code": 1, "nom": 1, "_id": 0}))
    if not doc:
        return None
    return {
        "code": doc.get("code", "-"),
        "nom": doc.get("nom", "-"),
    }


def get_last_and_next_movie_code():
    def operation(col):
        pipeline = [
            {
                "$addFields": {
                    "code_num": {
                        "$convert": {"input": "$code", "to": "int", "onError": None, "onNull": None}
                    }
                }
            },
            {
                "$match": {
                    "code_num": {
                        "$ne": None,
                        "$lt": 1000000
                    }
                }
            },
            # Eng katta kod: keyingi tavsiya (katta+1) hech qachon band bo'lmaydi
            {"$sort": {"code_num": -1}},
            {"$limit": 1},
        ]
        latest = next(col.aggregate(pipeline), None)
        if latest:
            last_code_num = int(latest["code_num"])
            return str(last_code_num), str(last_code_num + 1)
        return "yo'q", "1"

    return run_db(operation)


def get_movie(code):
    doc = run_db(lambda col: col.find_one({"code": code}))
    if not doc:
        return None
    return {
        "type": doc["type"],
        "file_id": doc["file_id"],
        "nom": doc.get("nom", "-"),
        "sifat": doc.get("sifat", "-"),
        "til": doc.get("til", "-"),
        "vaqt": doc.get("vaqt", "-"),
    }


def parse_numeric_code(value):
    if not value or not value.isdigit():
        return None
    return int(value)


def get_series_range_by_code(code):
    code_num = parse_numeric_code(code)
    if code_num is None:
        return None

    def operation(col):
        cursor = col.find(
            {
                "start_code_num": {"$lte": code_num},
                "end_code_num": {"$gte": code_num},
            },
            {"_id": 0},
        ).sort("start_code_num", 1).limit(1)
        return next(cursor, None)

    return run_series_db(operation)


def get_all_series_ranges():
    return run_series_db(lambda col: list(col.find({}, {"_id": 0}).sort("start_code_num", 1)))


def get_movies_in_range(start_code_num, end_code_num):
    def operation(col):
        pipeline = [
            {
                "$addFields": {
                    "code_num": {
                        "$convert": {"input": "$code", "to": "int", "onError": None, "onNull": None}
                    }
                }
            },
            {
                "$match": {
                    "code_num": {
                        "$ne": None,
                        "$gte": start_code_num,
                        "$lte": end_code_num,
                    }
                }
            },
            {"$sort": {"code_num": 1}},
            {"$project": {"_id": 0, "code": 1, "nom": 1, "code_num": 1}},
        ]
        return list(col.aggregate(pipeline))

    return run_db(operation)


def get_all_folder_names():
    return run_folders_db(lambda col: [item["name"] for item in col.find({}, {"_id": 0, "name": 1}).sort("name", 1)])


def folder_exists_by_name(name):
    return run_folders_db(lambda col: col.find_one({"name": name}, {"_id": 1}) is not None)


def get_folder_by_code(code):
    return run_folders_db(lambda col: col.find_one({"codes": code}, {"_id": 0, "name": 1, "codes": 1}))


def add_movie_to_folder(folder_name, code):
    run_folders_db(
        lambda col: col.update_one(
            {"name": folder_name},
            {
                "$set": {"name": folder_name, "name_lower": folder_name.lower()},
                "$addToSet": {"codes": code},
                "$setOnInsert": {"created_at": int(time.time())},
            },
            upsert=True,
        )
    )


def add_movies_to_folder(folder_name, codes):
    unique_codes = sort_codes_for_folder(list(set(codes)))
    if not unique_codes:
        return
    run_folders_db(
        lambda col: col.update_one(
            {"name": folder_name},
            {
                "$set": {"name": folder_name, "name_lower": folder_name.lower()},
                "$addToSet": {"codes": {"$each": unique_codes}},
                "$setOnInsert": {"created_at": int(time.time())},
            },
            upsert=True,
        )
    )


def get_existing_movie_codes(codes):
    if not codes:
        return []
    return run_db(
        lambda col: [item["code"] for item in col.find({"code": {"$in": codes}}, {"_id": 0, "code": 1})]
    )


def sort_codes_for_folder(codes):
    numeric = []
    non_numeric = []
    for code in codes:
        parsed = parse_numeric_code(code)
        if parsed is None:
            non_numeric.append(code)
        else:
            numeric.append((parsed, code))
    numeric.sort(key=lambda item: item[0])
    non_numeric.sort()
    return [item[1] for item in numeric] + non_numeric


def get_movies_for_folder(folder_name):
    folder = run_folders_db(lambda col: col.find_one({"name": folder_name}, {"_id": 0, "codes": 1}))
    if not folder:
        return []
    codes = sort_codes_for_folder(folder.get("codes", []))
    if not codes:
        return []
    code_to_movie = {
        movie["code"]: movie
        for movie in run_db(lambda col: list(col.find({"code": {"$in": codes}}, {"_id": 0, "code": 1, "nom": 1})))
    }
    return [code_to_movie[code] for code in codes if code in code_to_movie]


def get_all_user_ids():
    raw = run_users_db(
        lambda col: [
            item["user_id"]
            for item in col.find(
                {"is_admin": {"$ne": True}, "blocked": {"$ne": True}}, {"_id": 0, "user_id": 1}
            )
        ]
    )
    result = []
    for uid in raw:
        try:
            result.append(int(uid))
        except Exception:
            pass
    return result


def get_user_profile(user_id):
    try:
        return run_users_db(lambda col: col.find_one(
            {"user_id": user_id},
            {"_id": 0, "first_name": 1, "last_name": 1, "username": 1, "first_seen_at": 1, "started_at": 1}
        ))
    except Exception:
        return None


def get_latest_movies(limit=10):
    def operation(col):
        return list(col.find({}, {"_id": 0, "code": 1, "nom": 1}).sort("_id", -1).limit(limit))
    return run_db(operation)


def search_movies_by_name(query):
    def operation(col):
        return list(col.find(
            {"nom": {"$regex": re.escape(query), "$options": "i"}},
            {"_id": 0, "code": 1, "nom": 1}
        ).limit(10))
    return run_db(operation)


# ===================== SEVIMLILAR =====================

def add_to_favorites(user_id, code):
    run_users_db(
        lambda col: col.update_one(
            {"user_id": user_id},
            {"$addToSet": {"favorites": code}},
            upsert=True,
        )
    )


def remove_from_favorites(user_id, code):
    run_users_db(
        lambda col: col.update_one(
            {"user_id": user_id},
            {"$pull": {"favorites": code}},
        )
    )


def get_favorites(user_id):
    try:
        doc = run_users_db(lambda col: col.find_one({"user_id": user_id}, {"favorites": 1, "_id": 0}))
        if doc and "favorites" in doc:
            return doc["favorites"]
        return []
    except Exception:
        return []


def is_favorite(user_id, code):
    try:
        doc = run_users_db(lambda col: col.find_one(
            {"user_id": user_id, "favorites": code}, {"_id": 1}
        ))
        return doc is not None
    except Exception:
        return False


# ===================== VERIFICATION =====================

def mark_user_started(user_id):
    run_users_db(
        lambda col: col.update_one(
            {"user_id": user_id, "started_at": {"$exists": False}},
            {"$set": {"started_at": int(time.time())}},
            upsert=True,
        )
    )


def get_user_started_at(user_id):
    try:
        doc = run_users_db(lambda col: col.find_one({"user_id": user_id}, {"started_at": 1, "_id": 0}))
        if doc and "started_at" in doc:
            return doc["started_at"]
        return None
    except Exception:
        return None


def get_verification_keyboard():
    return InlineKeyboardMarkup(
        [[InlineKeyboardButton("✅ Botga o'tish", url=VERIFICATION_BOT_URL)]]
    )


# ===================== MOVIE HELPERS =====================

def get_movie_reply_markup(code, user_id=None, in_fav=None):
    rows = []
    if user_id is not None and user_id not in ADMIN_IDS:
        if in_fav is None:
            try:
                in_fav = is_favorite(user_id, code)
            except Exception:
                in_fav = False
        fav_text = "❤️ Sevimlilardan chiqarish" if in_fav else "🤍 Sevimlilarga qo'shish"
        rows.append([InlineKeyboardButton(fav_text, callback_data=f"fav:{code}")])
    if INSTAGRAM_CHANNEL_URL:
        rows.append([InlineKeyboardButton("📲 Boshqa kino kodlari", url=INSTAGRAM_CHANNEL_URL)])
    if not rows:
        return None
    return InlineKeyboardMarkup(rows)


def esc(value):
    """Foydalanuvchi/baza matnini HTML xabar ichida xavfsiz ko'rsatish."""
    return html.escape(str(value if value is not None else "-"))


def build_movie_caption(code, data):
    return (
        f"🎬 <b>{esc(data.get('nom', '-'))}</b>\n\n"
        f"🎥 Sifat: {esc(data.get('sifat', '-'))}\n"
        f"🌐 Til: {esc(data.get('til', '-'))}\n"
        f"⏱ Davomiylik: {esc(data.get('vaqt', '-'))}\n"
        f"🆔 Kod: <code>{esc(code)}</code>"
    )


def build_movie_list_keyboard(movies, limit=50):
    """Kinolar ro'yxati — har biri bosiladigan tugma (kod yozish shart emas)."""
    rows = []
    for index, movie in enumerate(movies[:limit], start=1):
        code = str(movie.get("code", ""))
        callback_data = f"{SERIES_CALLBACK_PREFIX}{code}"
        if not code or len(callback_data.encode("utf-8")) > 64:
            continue
        nom = str(movie.get("nom") or "-")
        if len(nom) > 32:
            nom = nom[:31] + "…"
        rows.append([InlineKeyboardButton(f"{index}. {nom} · {code}", callback_data=callback_data)])
    return InlineKeyboardMarkup(rows)


def movie_not_found_text(code):
    return (
        f"😕 <b>{esc(code)}</b> kodli kino topilmadi.\n\n"
        "Kodni tekshirib qayta yuboring yoki 🔍 <b>Kino qidirish</b> orqali nomini yozing."
    )


def get_series_parts_keyboard(series_data, movies):
    rows = []
    row = []
    start_code_num = series_data["start_code_num"]
    for movie in movies:
        part_number = (movie["code_num"] - start_code_num) + 1
        row.append(
            InlineKeyboardButton(
                f"{part_number}-qism",
                callback_data=f"{SERIES_CALLBACK_PREFIX}{movie['code']}",
            )
        )
        if len(row) == 3:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    return InlineKeyboardMarkup(rows)


def get_folder_parts_keyboard(movies):
    rows = []
    row = []
    for index, movie in enumerate(movies, start=1):
        row.append(
            InlineKeyboardButton(
                f"{index}-qism",
                callback_data=f"{SERIES_CALLBACK_PREFIX}{movie['code']}",
            )
        )
        if len(row) == 3:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    return InlineKeyboardMarkup(rows)


async def _fav_lookup(user_id, code):
    if user_id is None or user_id in ADMIN_IDS:
        return None
    return await db_call(is_favorite, user_id, code)


async def send_movie_to_chat(target_message, code, data, user_id=None, in_fav=None):
    caption = build_movie_caption(code, data)
    if in_fav is None:
        in_fav = await _fav_lookup(user_id, code)
    reply_markup = get_movie_reply_markup(code, user_id=user_id, in_fav=in_fav)
    file_id = data["file_id"]
    if data["type"] == "video":
        await target_message.reply_video(
            video=file_id, caption=caption, reply_markup=reply_markup, parse_mode="HTML"
        )
    else:
        await target_message.reply_document(
            document=file_id, caption=caption, reply_markup=reply_markup, parse_mode="HTML"
        )


async def send_series_parts_prompt(target_message, series_data, movies):
    await target_message.reply_text(
        f"🎞 <b>{esc(series_data['title'])}</b>\n"
        f"📚 {len(movies)} ta qism  ·  kodlar {series_data['start_code_num']}–{series_data['end_code_num']}\n\n"
        "Qismni tanlang 👇",
        reply_markup=get_series_parts_keyboard(series_data, movies),
        parse_mode="HTML",
    )


async def send_folder_parts_prompt(target_message, folder_data, movies):
    await target_message.reply_text(
        f"🎞 <b>{esc(folder_data['name'])}</b>\n"
        f"📚 {len(movies)} ta qism\n\n"
        "Qismni tanlang 👇",
        reply_markup=get_folder_parts_keyboard(movies),
        parse_mode="HTML",
    )


def track_user(user):
    if user is None:
        return
    now = int(time.time())
    run_users_db(
        lambda col: col.update_one(
            {"user_id": user.id},
            {
                "$set": {
                    "user_id": user.id,
                    "username": user.username or "",
                    "first_name": user.first_name or "",
                    "last_name": user.last_name or "",
                    "is_admin": user.id in ADMIN_IDS,
                    "last_seen_at": now,
                    "blocked": False,  # yozdi — demak botni bloklamagan
                },
                "$setOnInsert": {"first_seen_at": now},
            },
            upsert=True,
        )
    )


def get_tracked_user_count():
    return run_users_db(lambda col: col.count_documents({"is_admin": {"$ne": True}}))


def get_blocked_user_count():
    return run_users_db(lambda col: col.count_documents({"is_admin": {"$ne": True}, "blocked": True}))


def mark_users_blocked(user_ids):
    if user_ids:
        run_users_db(lambda col: col.update_many({"user_id": {"$in": list(user_ids)}}, {"$set": {"blocked": True}}))


TRACK_INTERVAL_SECONDS = 600  # bitta foydalanuvchi 10 daqiqada bir marta yoziladi
_last_tracked = {}


def _track_user_safe(user):
    try:
        track_user(user)
    except Exception:
        logger.exception("Foydalanuvchini saqlashda xato yuz berdi")
    try:
        record_daily_active(user.id)
    except Exception:
        logger.debug("Kunlik faollikni yozib bo'lmadi", exc_info=True)


def remember_user(update):
    """Foydalanuvchini fonda saqlaydi — javobni kechiktirmaydi."""
    user = update.effective_user
    if user is None:
        return
    now = time.time()
    today = report_date_str()
    last = _last_tracked.get(user.id)
    # 10 daqiqada bir marta yoziladi, lekin yangi kun boshlansa darhol (kunlik hisobot uchun)
    if last and last[1] == today and now - last[0] < TRACK_INTERVAL_SECONDS:
        return
    _last_tracked[user.id] = (now, today)
    run_in_background(_track_user_safe, user)


# ===================== KUNLIK HISOBOT =====================

REPORT_TZ = timezone(timedelta(hours=5))  # Toshkent vaqti (UTC+5)


def report_date_str(dt=None):
    return (dt or datetime.now(REPORT_TZ)).strftime("%Y-%m-%d")


def record_daily_active(user_id):
    get_movies_col()
    db["daily_active"].update_one(
        {"date": report_date_str(), "user_id": user_id},
        {"$setOnInsert": {"at": int(time.time())}},
        upsert=True,
    )


def record_daily_view(code):
    get_movies_col()
    db["daily_views"].update_one(
        {"date": report_date_str(), "code": code}, {"$inc": {"count": 1}}, upsert=True
    )


def build_daily_report(date_str):
    """Bir kunlik statistika (bazadan)."""
    get_movies_col()
    day_start = datetime.strptime(date_str, "%Y-%m-%d").replace(tzinfo=REPORT_TZ)
    ts0 = int(day_start.timestamp())
    ts1 = ts0 + 86400
    active = db["daily_active"].count_documents({"date": date_str, "user_id": {"$nin": list(ADMIN_IDS)}})
    new_users = users_col.count_documents(
        {"first_seen_at": {"$gte": ts0, "$lt": ts1}, "is_admin": {"$ne": True}}
    )
    total = next(
        db["daily_views"].aggregate([
            {"$match": {"date": date_str}},
            {"$group": {"_id": None, "sum": {"$sum": "$count"}}},
        ]),
        {"sum": 0},
    )["sum"]
    top = list(db["daily_views"].find({"date": date_str}, {"_id": 0, "code": 1, "count": 1}).sort("count", -1).limit(5))
    names = {
        m["code"]: m.get("nom", "-")
        for m in movies_col.find({"code": {"$in": [t["code"] for t in top]}}, {"_id": 0, "code": 1, "nom": 1})
    }
    for item in top:
        item["nom"] = names.get(item["code"], "o'chirilgan kino")
    return {"date": date_str, "active": active, "new_users": new_users, "total_views": total, "top": top}


def format_daily_report(report, title="Kunlik hisobot"):
    day = datetime.strptime(report["date"], "%Y-%m-%d").strftime("%d.%m.%Y")
    lines = [
        f"📊 <b>{title}</b> — {day}\n",
        f"👥 Botdan foydalanganlar: <b>{report['active']}</b> ta odam",
        f"🆕 Yangi qo'shilganlar: <b>{report['new_users']}</b> ta",
        f"🎬 Yuborilgan kinolar: <b>{report['total_views']}</b> ta",
    ]
    top = report["top"]
    if top:
        best = top[0]
        lines.append(
            f"\n🏆 Eng ko'p kod yozilgan kino:\n«{esc(best['nom'])}» (kod <code>{esc(best['code'])}</code>) — "
            f"<b>{best['count']}</b> ta"
        )
        if len(top) > 1:
            lines.append("\n<b>Top 5:</b>")
            for index, item in enumerate(top, start=1):
                lines.append(f"{index}. {esc(item['nom'])} ({esc(item['code'])}) — {item['count']} ta")
    else:
        lines.append("\nBu kunda hali kino so'ralmagan.")
    return "\n".join(lines)


def claim_report_send(date_str):
    """Shu kun hisoboti hali yuborilmagan bo'lsa True (bir nechta nusxa/qayta ishga tushishda takrorlanmaydi)."""
    get_movies_col()
    result = db["daily_reports"].update_one(
        {"date": date_str}, {"$setOnInsert": {"sent_at": int(time.time())}}, upsert=True
    )
    return result.upserted_id is not None


async def send_daily_report(bot, date_str, only_if_activity=False):
    try:
        report = await db_call(build_daily_report, date_str)
        if only_if_activity and not (report["active"] or report["total_views"]):
            return
        if not await db_call(claim_report_send, date_str):
            return  # bu kun hisoboti allaqachon yuborilgan
    except Exception:
        logger.exception("Kunlik hisobotni tayyorlashda xato")
        return
    text = format_daily_report(report)
    for admin_id in ADMIN_IDS:
        try:
            await bot.send_message(chat_id=admin_id, text=text, parse_mode="HTML")
        except Exception:
            logger.warning("Kunlik hisobotni %s ga yuborib bo'lmadi", admin_id)


async def daily_report_loop(app):
    """Har kuni 00:00 da (Toshkent) o'tgan kun hisobotini adminlarga yuboradi."""
    # Bot 00:00 da ishlamay turgan bo'lsa (uxlagan/qayta ishga tushgan) — kechagi hisobotni hozir yuboramiz
    yesterday = report_date_str(datetime.now(REPORT_TZ) - timedelta(days=1))
    await send_daily_report(app.bot, yesterday, only_if_activity=True)
    while True:
        now = datetime.now(REPORT_TZ)
        next_midnight = (now + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
        await asyncio.sleep((next_midnight - now).total_seconds() + 2)
        await send_daily_report(app.bot, report_date_str(next_midnight - timedelta(days=1)))


async def _post_init(app):
    app.bot_data["report_task"] = asyncio.create_task(daily_report_loop(app))


async def _post_shutdown(app):
    task = app.bot_data.get("report_task")
    if task is not None:
        task.cancel()


async def admin_today_report(update, context):
    if update.effective_user.id not in ADMIN_IDS:
        return
    try:
        report = await db_call(build_daily_report, report_date_str())
    except Exception:
        logger.exception("Bugungi hisobotni olishda xato")
        await reply_service_unavailable(update)
        return
    await update.message.reply_text(
        format_daily_report(report, title="Bugungi hisobot (hozirgacha)")
        + "\n\n<i>To'liq hisobot har kuni 00:00 da keladi.</i>",
        parse_mode="HTML",
    )


# ===================== TUGMALAR =====================

def get_sifat_keyboard():
    return ReplyKeyboardMarkup(
        [
            ["480p", "720p", "1080p"],
            ["1080p Full HD"],
            [KEEP_PREVIOUS_TEXT],
        ],
        resize_keyboard=True,
        one_time_keyboard=True,
    )


def get_til_keyboard():
    return ReplyKeyboardMarkup(
        [
            ["🇺🇿 O'zbek", "🇷🇺 Rus", "🇬🇧 Ingliz"],
            [KEEP_PREVIOUS_TEXT],
        ],
        resize_keyboard=True,
        one_time_keyboard=True,
    )


def get_confirm_keyboard():
    return ReplyKeyboardMarkup(
        [[CONFIRM_SAVE_TEXT, CONFIRM_CANCEL_TEXT]],
        resize_keyboard=True,
        one_time_keyboard=True,
    )


def get_folder_choice_keyboard():
    return ReplyKeyboardMarkup(
        [
            [FOLDER_SKIP_TEXT],
            [FOLDER_CREATE_TEXT, FOLDER_ADD_EXISTING_TEXT],
        ],
        resize_keyboard=True,
        one_time_keyboard=True,
    )


def build_folder_list_keyboard(folder_names):
    rows = []
    row = []
    for name in folder_names:
        row.append(name)
        if len(row) == 2:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    rows.append([FOLDER_BACK_TEXT, FOLDER_SKIP_TEXT])
    return ReplyKeyboardMarkup(rows, resize_keyboard=True, one_time_keyboard=True)


def get_jild_codes_keyboard():
    return ReplyKeyboardMarkup(
        [[JILD_FINISH_TEXT, JILD_CLEAR_TEXT]],
        resize_keyboard=True,
        one_time_keyboard=False,
    )


def get_kod_suggestion_keyboard(next_code):
    return ReplyKeyboardMarkup(
        [[next_code, KEEP_PREVIOUS_TEXT]],
        resize_keyboard=True,
        one_time_keyboard=True,
    )


def get_user_menu_keyboard():
    return ReplyKeyboardMarkup(
        [
            ["🔍 Kino qidirish", "🎬 Yangi filmlar"],
            ["❤️ Sevimlilar", "👤 Profil"],
            ["📞 Aloqa", "💰 Reklama narxlari"],
        ],
        resize_keyboard=True,
        one_time_keyboard=False,
        input_field_placeholder="Kino kodini yozing...",
    )


# Admin menyusi tugmalari (matnlari handlerlarda ham ishlatiladi)
ADM_ADD = "🎬 Kino qo'shish"
ADM_EDIT = "✏️ Tahrirlash"
ADM_DELETE = "🗑 Kino o'chirish"
ADM_JILD = "📁 Jild yaratish"
ADM_BROADCAST = "📢 Xabar yuborish"
ADM_BC_DELETE = "🧹 Xabarni o'chirish"
ADM_CHANNELS = "🔒 Majburiy kanallar"
ADM_SERIES = "🎞 Seriallar"
ADM_STAT = "📊 Statistika"
ADM_TOP = "🏆 Top kinolar"
ADM_HELP = "ℹ️ Yordam"
ADM_REPORT = "📈 Bugungi hisobot"
ADMIN_BUTTONS = [
    ADM_ADD, ADM_EDIT, ADM_DELETE, ADM_JILD, ADM_BROADCAST, ADM_BC_DELETE,
    ADM_CHANNELS, ADM_SERIES, ADM_STAT, ADM_TOP, ADM_HELP, ADM_REPORT,
]


def get_admin_menu_keyboard():
    return ReplyKeyboardMarkup(
        [
            [ADM_ADD, ADM_EDIT],
            [ADM_DELETE, ADM_JILD],
            [ADM_BROADCAST, ADM_BC_DELETE],
            [ADM_CHANNELS, ADM_SERIES],
            [ADM_STAT, ADM_TOP],
            [ADM_REPORT, ADM_HELP],
        ],
        resize_keyboard=True,
        one_time_keyboard=False,
        input_field_placeholder="Bo'limni tanlang yoki video yuboring...",
    )


def get_broadcast_stop_keyboard():
    return InlineKeyboardMarkup(
        [[InlineKeyboardButton("⛔ Yuborishni to'xtatish", callback_data="stop_broadcast")]]
    )


def get_bc_ask_button_keyboard():
    return ReplyKeyboardMarkup(
        [["✅ Ha, tugma qo'shish", "❌ Yo'q, shunchaki yuborish"]],
        resize_keyboard=True,
        one_time_keyboard=True,
    )


def get_bc_cancel_keyboard():
    return ReplyKeyboardMarkup(
        [["❌ Bekor qilish"]],
        resize_keyboard=True,
        one_time_keyboard=True,
    )


def get_bc_media_skip_keyboard():
    return ReplyKeyboardMarkup(
        [["⏭ Media qo'shmasdan o'tish"]],
        resize_keyboard=True,
        one_time_keyboard=True,
    )


# ====================================================

MAX_CODE_RANGE = 1000


def parse_codes_input(raw_value):
    normalized = (
        raw_value.replace(",", " ")
        .replace(";", " ")
        .replace("\n", " ")
        .strip()
    )
    if not normalized:
        return [], ["bo'sh qiymat"]

    parsed_codes = set()
    invalid_tokens = []
    for token in normalized.split():
        value = token.strip()
        if not value:
            continue
        if "-" in value:
            parts = value.split("-", 1)
            if len(parts) == 2 and parts[0].isdigit() and parts[1].isdigit():
                start_num = int(parts[0])
                end_num = int(parts[1])
                # Juda katta oraliq (masalan 9-99999999) botni qotirib qo'ymasin
                if start_num <= end_num and end_num - start_num <= MAX_CODE_RANGE:
                    for code_num in range(start_num, end_num + 1):
                        parsed_codes.add(str(code_num))
                    continue
        elif value.isdigit():
            parsed_codes.add(value)
            continue
        invalid_tokens.append(value)
    return sort_codes_for_folder(list(parsed_codes)), invalid_tokens


def format_codes_for_text(codes, limit=20):
    if not codes:
        return "-"
    if len(codes) <= limit:
        return ", ".join(codes)
    preview = ", ".join(codes[:limit])
    return f"{preview} ... (jami {len(codes)} ta)"


async def send_confirm_prompt(update, data):
    await update.message.reply_text(
        f"📋 Tekshirib chiqing:\n\n"
        f"🆔 Kod: {data['kod']}\n"
        f"🎬 Nom: {data['nom']}\n"
        f"🎥 Sifat: {data['sifat']}\n"
        f"🌐 Til: {data['til']}\n"
        f"⏱️ Davomiylik: {data['vaqt']}\n\n"
        f"Saqlaymizmi?",
        reply_markup=get_confirm_keyboard(),
    )


# State raqamlari
KOD_VAQT, NOM, SIFAT, TIL, VAQT, CONFIRM, FOLDER_CHOICE, FOLDER_CREATE, FOLDER_PICK = range(9)
EDIT_KOD, EDIT_NOM, EDIT_SIFAT, EDIT_TIL, EDIT_VAQT = range(9, 14)
JILD_CODES, JILD_NAME = range(14, 16)
# Broadcast states
BC_GET_TEXT, BC_GET_MEDIA, BC_ASK_BUTTON, BC_GET_URL, BC_GET_BTN_NAME, BC_CONFIRM = range(16, 22)
# Majburiy obuna: kanal qo'shish
CH_ADD = 22
# Admin: kino o'chirish (kod so'rash)
DEL_KOD = 23


def _instance_name():
    import socket
    return os.environ.get("RENDER_INSTANCE_ID") or socket.gethostname()


CONFLICT_NOTICE_SECONDS = 600
_last_conflict_notice = 0.0
BENIGN_ERRORS = (
    "query is too old",
    "query id is invalid",
    "message is not modified",
    "message to edit not found",
    "message can't be deleted",
    "message to delete not found",
)


async def notify_conflict(bot):
    """'Conflict' = bot boshqa joyda ham ishlayapti: kutubxona har urinishda 30 soniyagacha kutadi
    va javoblar kechikadi — adminlarni ogohlantiramiz (10 daqiqada bir marta)."""
    global _last_conflict_notice
    now = time.time()
    if now - _last_conflict_notice < CONFLICT_NOTICE_SECONDS:
        return
    _last_conflict_notice = now
    text = (
        "⚠️ DIQQAT: bot boshqa joyda ham ishlayapti (Telegram: Conflict).\n"
        f"Bu nusxa: {_instance_name()}\n\n"
        "Shu sabab javoblar 20–30 soniya kechikadi.\n"
        "Yechim: ortiqcha Render servisini to'xtating yoki @BotFather'da tokenni "
        "almashtirib (Revoke), yangisini faqat bitta servisga qo'ying."
    )
    for admin_id in ADMIN_IDS:
        try:
            await bot.send_message(chat_id=admin_id, text=text)
        except Exception:
            logger.warning("Conflict ogohlantirishini %s ga yuborib bo'lmadi", admin_id)


async def log_error(update: object, context):
    # Telegram'dan xabar olishdagi xatolar ham shu yerga keladi (update = None)
    if update is None and type(context.error).__name__ == "Conflict":
        logger.error("Conflict: bot boshqa joyda ham ishlayapti")
        await notify_conflict(context.bot)
        return
    # Zararsiz xatolar (eski tugma bosildi, xabar o'zgarmadi...) — adminni bezovta qilmaymiz
    err_text = str(context.error).lower()
    if any(s in err_text for s in BENIGN_ERRORS):
        logger.warning("Zararsiz xato: %s", context.error)
        return
    logger.exception("Telegram handler error", exc_info=context.error)
    # Admin bosgan tugmada xato bo'lsa — xatoni to'g'ridan-to'g'ri Telegram'da ko'rsatamiz
    try:
        user = getattr(update, "effective_user", None)
        chat = getattr(update, "effective_chat", None)
        if user is not None and chat is not None and user.id in ADMIN_IDS:
            await context.bot.send_message(
                chat_id=chat.id,
                text=(
                    f"⚠️ Xato yuz berdi ({_instance_name()}):\n"
                    f"{type(context.error).__name__}: {str(context.error)[:500]}"
                ),
            )
    except Exception:
        logger.exception("Xato haqidagi xabarni yuborib bo'lmadi")


async def log_incoming_update(update, context):
    """Har bir kelgan xabar Render loglarida ko'rinadi (qaysi nusxaga tushgani bilan)."""
    user = update.effective_user
    msg = update.effective_message
    logger.info(
        "Update keldi [%s]: user=%s text=%r callback=%r",
        _instance_name(),
        user.id if user else None,
        msg.text if msg is not None else None,
        update.callback_query.data if update.callback_query else None,
    )


async def reply_service_unavailable(update):
    # except bloki ichidan chaqiriladi: adminlarga xatoning aniq sababi ham ko'rsatiladi
    exc = sys.exc_info()[1]
    text = SERVICE_UNAVAILABLE_TEXT
    user = getattr(update, "effective_user", None)
    if exc is not None and user is not None and user.id in ADMIN_IDS:
        text += f"\n\n🛠 Admin uchun ({_instance_name()}):\n{type(exc).__name__}: {str(exc)[:400]}"
    if update.message:
        await update.message.reply_text(text)
    elif update.callback_query and update.callback_query.message:
        await update.callback_query.message.reply_text(text)


# ===================== START =====================

def movie_deep_link(bot, code):
    """Kinoni to'g'ridan-to'g'ri ochadigan havola: t.me/bot?start=125"""
    return f"https://t.me/{bot.username}?start={code}"


async def start(update, context):
    remember_user(update)
    user_id = update.message.from_user.id
    # t.me/bot?start=125 havolasi orqali kelgan bo'lsa — kinoni darhol beramiz
    args = getattr(context, "args", None) or []
    payload = (args[0] if args else "").strip()
    match = re.fullmatch(r"(?:kino_?)?(\d{1,12})", payload)
    deep_code = match.group(1) if match else None

    if user_id in ADMIN_IDS:
        await update.message.reply_text(
            "👋 <b>Salom, Admin!</b>\n\n"
            "Pastdagi menyudan kerakli bo'limni tanlang.\n"
            "Kino qo'shish uchun video yoki faylni shu yerga yuboring.",
            reply_markup=get_admin_menu_keyboard(),
            parse_mode="HTML",
        )
    elif deep_code:
        await update.message.reply_text(
            "🎬 <b>Movie HD</b> — kinongiz tayyorlanmoqda 👇",
            reply_markup=get_user_menu_keyboard(),
            parse_mode="HTML",
        )
    else:
        first_name = update.message.from_user.first_name or "do'stim"
        await update.message.reply_text(
            f"🎬 <b>Movie HD</b> botiga xush kelibsiz, {esc(first_name)}!\n\n"
            "Kino olish juda oson:\n"
            "1️⃣ Kino kodini yuboring — masalan <code>125</code>\n"
            "2️⃣ Yoki 🔍 <b>Kino qidirish</b> orqali nomini yozing\n\n"
            f"📲 Yangi kodlar: <a href=\"{esc(INSTAGRAM_CHANNEL_URL)}\">Instagram sahifamiz</a>",
            reply_markup=get_user_menu_keyboard(),
            parse_mode="HTML",
            disable_web_page_preview=True,
        )

    if deep_code:
        missing = await get_unsubscribed_channels(context.bot, user_id)
        if missing:
            await send_subscription_prompt(update.message, missing, deep_code, kind="c")
            return
        await deliver_code(update, update.message, deep_code, user_id)


async def unknown_command(update, context):
    await update.message.reply_text("❓ Bu komanda mavjud emas. Kino kodini yozing.")


def seconds_to_hhmmss(seconds: int) -> str:
    if not seconds or seconds <= 0:
        return "-"
    hours = seconds // 3600
    minutes = (seconds % 3600) // 60
    secs = seconds % 60
    if hours > 0:
        return f"{hours}:{minutes:02d}:{secs:02d}"
    else:
        return f"{minutes}:{secs:02d}"


# ===================== BROADCAST =====================

async def _remove_broadcast_stop_button(bot, chat_id, message_id):
    global _broadcast_status_message_id
    if message_id is None:
        return
    try:
        await bot.edit_message_reply_markup(
            chat_id=chat_id,
            message_id=message_id,
            reply_markup=None,
        )
    except Exception:
        pass
    _broadcast_status_message_id = None


async def admin_broadcast_start(update, context):
    remember_user(update)
    user_id = update.message.from_user.id
    if user_id not in ADMIN_IDS:
        return ConversationHandler.END

    if _broadcast_active:
        await update.message.reply_text("⚠️ Hozir yuborish jarayoni faol. Kuting yoki /cancel bosing.")
        return ConversationHandler.END

    await update.message.reply_text(
        "📢 Ommaviy xabar yozish\n\n"
        "Yubormoqchi bo'lgan matnni kiriting.\n"
        "Formatlash ishlaydi:\n"
        "  *qalin matn*\n"
        "  _kursiv matn_\n"
        "  `kod`\n"
        "  [Tugma nomi](https://link.com)\n\n"
        "❌ Bekor qilish uchun /cancel",
        reply_markup=get_bc_cancel_keyboard(),
    )
    return BC_GET_TEXT


async def bc_get_text(update, context):
    text = update.message.text.strip()

    if text in ("❌ Bekor qilish", "/cancel"):
        await update.message.reply_text("❌ Bekor qilindi.", reply_markup=get_admin_menu_keyboard())
        return ConversationHandler.END

    if not text:
        await update.message.reply_text("Matn bo'sh bo'lmasin. Qayta yuboring:")
        return BC_GET_TEXT

    context.user_data["bc_text"] = text
    context.user_data["bc_media"] = None
    context.user_data["bc_media_type"] = None

    await update.message.reply_text(
        "🖼 Xabarga rasm, GIF yoki video qo'shmoqchimisiz?\n\n"
        "Rasm, GIF yoki video yuboring.\n"
        "Yoki o'tkazib yuborish uchun tugmani bosing:",
        reply_markup=get_bc_media_skip_keyboard(),
    )
    return BC_GET_MEDIA


async def bc_get_media(update, context):
    msg = update.message

    if msg.text and msg.text.strip() in ("⏭ Media qo'shmasdan o'tish", "❌ Bekor qilish", "/cancel"):
        if msg.text.strip() in ("❌ Bekor qilish", "/cancel"):
            await msg.reply_text("❌ Bekor qilindi.", reply_markup=get_admin_menu_keyboard())
            return ConversationHandler.END
        context.user_data["bc_media"] = None
        context.user_data["bc_media_type"] = None
        await msg.reply_text(
            "🔗 Xabarga inline tugma qo'shmoqchimisiz?\n\n"
            "Tugma bosilganda foydalanuvchi siz bergan linkka o'tadi.",
            reply_markup=get_bc_ask_button_keyboard(),
        )
        return BC_ASK_BUTTON

    if msg.photo:
        file_id = msg.photo[-1].file_id
        context.user_data["bc_media"] = file_id
        context.user_data["bc_media_type"] = "photo"
        media_label = "🖼 Rasm"
    elif msg.animation:
        file_id = msg.animation.file_id
        context.user_data["bc_media"] = file_id
        context.user_data["bc_media_type"] = "animation"
        media_label = "🎞 GIF"
    elif msg.video:
        file_id = msg.video.file_id
        context.user_data["bc_media"] = file_id
        context.user_data["bc_media_type"] = "video"
        media_label = "🎬 Video"
    else:
        await msg.reply_text(
            "⚠️ Faqat rasm, GIF yoki video yuboring.\n"
            "O'tkazib yuborish uchun tugmani bosing:",
            reply_markup=get_bc_media_skip_keyboard(),
        )
        return BC_GET_MEDIA

    await msg.reply_text(
        f"✅ {media_label} qabul qilindi!\n\n"
        "🔗 Xabarga inline tugma qo'shmoqchimisiz?\n\n"
        "Tugma bosilganda foydalanuvchi siz bergan linkka o'tadi.",
        reply_markup=get_bc_ask_button_keyboard(),
    )
    return BC_ASK_BUTTON


async def bc_ask_button(update, context):
    choice = update.message.text.strip()

    if choice in ("❌ Bekor qilish", "/cancel"):
        await update.message.reply_text("❌ Bekor qilindi.", reply_markup=get_admin_menu_keyboard())
        return ConversationHandler.END

    if choice == "✅ Ha, tugma qo'shish":
        await update.message.reply_text(
            "🌐 Tugma URL manzilini yuboring:\n\n"
            "Misol: https://t.me/kanalim\n"
            "yoki: https://example.com",
            reply_markup=get_bc_cancel_keyboard(),
        )
        return BC_GET_URL

    if choice == "❌ Yo'q, shunchaki yuborish":
        context.user_data["bc_url"] = None
        context.user_data["bc_btn_name"] = None
        return await _bc_show_preview(update, context)

    await update.message.reply_text(
        "Tugmalardan birini tanlang.",
        reply_markup=get_bc_ask_button_keyboard(),
    )
    return BC_ASK_BUTTON


async def bc_get_url(update, context):
    url = update.message.text.strip()

    if url in ("❌ Bekor qilish", "/cancel"):
        await update.message.reply_text("❌ Bekor qilindi.", reply_markup=get_admin_menu_keyboard())
        return ConversationHandler.END

    if not (url.startswith("http://") or url.startswith("https://") or url.startswith("tg://")):
        await update.message.reply_text(
            "⚠️ URL noto'g'ri formatda.\n\n"
            "https:// yoki http:// bilan boshlang.\n"
            "Misol: https://t.me/kanalim",
            reply_markup=get_bc_cancel_keyboard(),
        )
        return BC_GET_URL

    context.user_data["bc_url"] = url
    await update.message.reply_text(
        "✏️ Tugma ustida ko'rinadigan matnni yuboring:\n\n"
        "Misol: 📢 Kanalga o'tish",
        reply_markup=get_bc_cancel_keyboard(),
    )
    return BC_GET_BTN_NAME


async def bc_get_btn_name(update, context):
    btn_name = update.message.text.strip()

    if btn_name in ("❌ Bekor qilish", "/cancel"):
        await update.message.reply_text("❌ Bekor qilindi.", reply_markup=get_admin_menu_keyboard())
        return ConversationHandler.END

    if not btn_name:
        await update.message.reply_text("Tugma nomi bo'sh bo'lmasin. Qayta yuboring:")
        return BC_GET_BTN_NAME

    context.user_data["bc_btn_name"] = btn_name
    return await _bc_show_preview(update, context)


BC_PARSE_MODE = "Markdown"


def _is_markdown_error(exc):
    # Telegram: "Can't parse entities: ..." — yopilmagan _ * ` [ belgilari
    return "parse entities" in str(exc).lower()


def _build_bc_user_markup(d):
    if d.get("bc_url") and d.get("bc_btn_name"):
        return InlineKeyboardMarkup([[InlineKeyboardButton(d["bc_btn_name"], url=d["bc_url"])]])
    return None


async def _bc_show_preview(update, context):
    d = context.user_data
    bc_text = d.get("bc_text", "")
    bc_media = d.get("bc_media")
    bc_media_type = d.get("bc_media_type")
    user_markup = _build_bc_user_markup(d)
    chat_id = update.effective_chat.id

    await update.message.reply_text(
        "👁 Foydalanuvchilar quyidagi xabarni oladi:",
        reply_markup=ReplyKeyboardRemove(),
    )

    # Ko'rinish — foydalanuvchilarga boradigan xabarning aynan o'zi.
    d["bc_parse_mode"] = BC_PARSE_MODE
    try:
        try:
            await _send_bc_message_to_user(
                context.bot, chat_id, bc_text, bc_media, bc_media_type, user_markup, BC_PARSE_MODE
            )
        except Exception as exc:
            if not _is_markdown_error(exc):
                raise
            d["bc_parse_mode"] = None
            await _send_bc_message_to_user(
                context.bot, chat_id, bc_text, bc_media, bc_media_type, user_markup, None
            )
            await update.message.reply_text(
                "⚠️ Matnda formatlash xatosi bor (masalan, yopilmagan _ yoki * belgisi).\n"
                "Xabar formatlashsiz — yuqoridagi ko'rinishda yuboriladi.\n"
                "Tuzatmoqchi bo'lsangiz ✏️ Qayta tugmasini bosing."
            )
    except Exception as exc:
        logger.exception("Broadcast ko'rinishini yuborishda xato")
        await update.message.reply_text(
            f"⚠️ Xabarni yuborib bo'lmadi: {exc}\n\n"
            "Matnni qayta yuboring yoki /cancel bosing:",
            reply_markup=get_bc_cancel_keyboard(),
        )
        return BC_GET_TEXT

    confirm_markup = InlineKeyboardMarkup([
        [
            InlineKeyboardButton("✅ Yuborish", callback_data="bc_yes"),
            InlineKeyboardButton("✏️ Qayta", callback_data="bc_edit"),
            InlineKeyboardButton("❌ Bekor", callback_data="bc_cancel"),
        ]
    ])
    await update.message.reply_text("Yuborishni tasdiqlaysizmi?", reply_markup=confirm_markup)
    return BC_CONFIRM


async def _send_bc_message_to_user(bot, uid, bc_text, bc_media, bc_media_type, user_markup, parse_mode=BC_PARSE_MODE):
    if bc_media and bc_media_type == "photo":
        return await bot.send_photo(
            chat_id=uid, photo=bc_media, caption=bc_text,
            reply_markup=user_markup, parse_mode=parse_mode,
        )
    if bc_media and bc_media_type == "animation":
        return await bot.send_animation(
            chat_id=uid, animation=bc_media, caption=bc_text,
            reply_markup=user_markup, parse_mode=parse_mode,
        )
    if bc_media and bc_media_type == "video":
        return await bot.send_video(
            chat_id=uid, video=bc_media, caption=bc_text,
            reply_markup=user_markup, parse_mode=parse_mode,
        )
    return await bot.send_message(
        chat_id=uid, text=bc_text,
        reply_markup=user_markup, parse_mode=parse_mode,
    )


async def bc_confirm_callback(update, context):
    global _broadcast_active, _broadcast_status_message_id, _admin_sent_messages
    query = update.callback_query
    if query is None:
        return
    await query.answer()

    if update.effective_user.id not in ADMIN_IDS:
        return

    if query.data == "bc_cancel":
        await query.message.edit_reply_markup(reply_markup=None)
        await query.message.reply_text("❌ Bekor qilindi.", reply_markup=get_admin_menu_keyboard())
        return ConversationHandler.END

    if query.data == "bc_edit":
        await query.message.edit_reply_markup(reply_markup=None)
        await query.message.reply_text(
            "Yangi matnni yuboring:",
            reply_markup=get_bc_cancel_keyboard(),
        )
        return BC_GET_TEXT

    if query.data == "bc_yes":
        await query.message.edit_reply_markup(reply_markup=None)

        d = context.user_data
        bc_text = d.get("bc_text", "")
        bc_media = d.get("bc_media")
        bc_media_type = d.get("bc_media_type")
        parse_mode = d.get("bc_parse_mode", BC_PARSE_MODE)
        user_markup = _build_bc_user_markup(d)

        try:
            user_ids = await db_call(get_all_user_ids)
        except Exception:
            logger.exception("Foydalanuvchilar ro'yxatini olishda xato")
            await reply_service_unavailable(update)
            return ConversationHandler.END

        if not user_ids:
            await query.message.reply_text(
                "Bazada foydalanuvchilar topilmadi.",
                reply_markup=get_admin_menu_keyboard(),
            )
            return ConversationHandler.END

        total = len(user_ids)
        taxminiy = max(1, round(total * 0.06 / 60))
        chat_id = update.effective_chat.id

        try:
            preview_msg = await _send_bc_message_to_user(
                context.bot, chat_id, bc_text, bc_media, bc_media_type, user_markup, parse_mode
            )

            if ADMIN_ID not in _admin_sent_messages:
                _admin_sent_messages[ADMIN_ID] = []
            short_preview = bc_text[:50].replace("\n", " ")
            _admin_sent_messages[ADMIN_ID].append({
                "msg_id": preview_msg.message_id,
                "chat_id": chat_id,
                "preview": short_preview,
            })
        except Exception:
            logger.exception("Admin preview xabarini yuborishda xato")

        status_msg = await context.bot.send_message(
            chat_id=chat_id,
            text=(
                f"📢 Yuborish boshlandi!\n"
                f"Jami: {total} ta foydalanuvchi\n"
                f"Taxminiy vaqt: ~{taxminiy} daqiqa\n\n"
                f"✅ Bot ishlashda davom etadi."
            ),
            reply_markup=get_broadcast_stop_keyboard(),
        )
        _broadcast_status_message_id = status_msg.message_id
        _broadcast_active = True

        bot = context.bot

        async def do_send():
            global _broadcast_active, _broadcast_status_message_id
            sent = 0
            failed = 0
            blocked_ids = []

            async def send_one(uid):
                await _send_bc_message_to_user(
                    bot, int(uid), bc_text, bc_media, bc_media_type, user_markup, parse_mode
                )

            for uid in user_ids:
                if not _broadcast_active:
                    break
                try:
                    try:
                        await send_one(uid)
                    except Exception as e:
                        if type(e).__name__ != "RetryAfter":
                            raise
                        # Telegram "sekinroq" dedi — aytilgan vaqt kutib, qayta urinamiz
                        ra = getattr(e, "_retry_after", None)
                        wait = ra.total_seconds() if hasattr(ra, "total_seconds") else float(getattr(e, "retry_after", 5) or 5)
                        await asyncio.sleep(wait + 1)
                        await send_one(uid)
                    sent += 1
                except Exception as e:
                    err = str(e).lower()
                    if type(e).__name__ == "Forbidden" or any(
                        k in err for k in ["blocked", "deactivated", "chat not found", "user not found"]
                    ):
                        blocked_ids.append(int(uid))
                    else:
                        logger.warning(f"Xabar yuborishda xato (user_id={uid}): {e}")
                        failed += 1
                await asyncio.sleep(0.05)

            blocked = len(blocked_ids)
            if blocked_ids:
                # Keyingi safar ularga yuborilmaydi; qayta yozishsa — avtomatik qaytadi
                try:
                    await db_call(mark_users_blocked, blocked_ids)
                except Exception:
                    logger.exception("Bloklaganlarni belgilashda xato")

            await _remove_broadcast_stop_button(bot, chat_id, _broadcast_status_message_id)
            stopped_early = not _broadcast_active
            _broadcast_active = False

            lines = ["⛔ Broadcast to'xtatildi!" if stopped_early else "✅ Broadcast tugadi!"]
            lines.append(f"Muvaffaqiyatli: {sent} ta")
            if blocked:
                lines.append(f"Bot bloklagan: {blocked} ta")
            if failed:
                lines.append(f"Boshqa xato: {failed} ta")

            try:
                await bot.send_message(
                    chat_id=chat_id,
                    text="\n".join(lines),
                    reply_markup=get_admin_menu_keyboard(),
                )
            except Exception:
                pass

        task = asyncio.create_task(do_send())
        _background_tasks.add(task)  # havola saqlanmasa, Python vazifani yo'qotib qo'yishi mumkin
        task.add_done_callback(_background_tasks.discard)
        return ConversationHandler.END

    return BC_CONFIRM


async def admin_broadcast_stop_callback(update, context):
    global _broadcast_active, _broadcast_status_message_id
    query = update.callback_query
    if query is None:
        return
    await query.answer("⛔ To'xtatilmoqda...", show_alert=False)

    if update.effective_user.id not in ADMIN_IDS:
        return

    _broadcast_active = False

    try:
        await query.message.edit_reply_markup(reply_markup=None)
    except Exception:
        pass
    _broadcast_status_message_id = None

    await query.message.reply_text(
        "⛔ Ommaviy xabar to'xtatildi.",
        reply_markup=get_admin_menu_keyboard(),
    )


# ===================== O'CHIRISH =====================

async def admin_delete_menu(update, context):
    global _admin_sent_messages
    remember_user(update)
    user_id = update.message.from_user.id
    if user_id not in ADMIN_IDS:
        return

    msgs = _admin_sent_messages.get(ADMIN_ID, [])
    if not msgs:
        await update.message.reply_text(
            "📭 O'chiriladigan xabar yo'q.\n\n"
            f"Faqat «{ADM_BROADCAST}» orqali yuborilgan xabarlar ko'rinadi.\n"
            "(Bot qayta ishga tushsa ro'yxat tozalanadi)",
            reply_markup=get_admin_menu_keyboard(),
        )
        return

    lines = ["🗑 Qaysi xabarni o'chirasiz?\n"]
    for i, m in enumerate(msgs, start=1):
        lines.append(f"{i}. {m['preview']}...")

    buttons = []
    for i, m in enumerate(msgs):
        buttons.append([InlineKeyboardButton(
            f"{i+1}. {m['preview'][:25]}...",
            callback_data=f"del_bc:{i}"
        )])
    buttons.append([InlineKeyboardButton("🧹 Barchasini o'chirish", callback_data="del_bc:all")])
    buttons.append([InlineKeyboardButton("❌ Bekor", callback_data="del_bc:cancel")])

    await update.message.reply_text(
        "\n".join(lines),
        reply_markup=InlineKeyboardMarkup(buttons),
    )


async def admin_delete_bc_callback(update, context):
    global _admin_sent_messages
    query = update.callback_query
    await query.answer()

    if update.effective_user.id not in ADMIN_IDS:
        return

    msgs = _admin_sent_messages.get(ADMIN_ID, [])
    action = query.data.split(":", 1)[1]

    if action == "cancel":
        await query.message.edit_reply_markup(reply_markup=None)
        return

    if action == "all":
        deleted = 0
        for m in msgs:
            try:
                await context.bot.delete_message(
                    chat_id=m["chat_id"],
                    message_id=m["msg_id"],
                )
                deleted += 1
            except Exception as e:
                logger.warning(f"Xabarni o'chirishda xato: {e}")
        _admin_sent_messages[ADMIN_ID] = []
        await query.message.edit_reply_markup(reply_markup=None)
        await query.message.reply_text(
            f"🗑 {deleted} ta xabar o'chirildi.",
            reply_markup=get_admin_menu_keyboard(),
        )
        return

    try:
        idx = int(action)
    except ValueError:
        return

    if 0 <= idx < len(msgs):
        m = msgs[idx]
        try:
            await context.bot.delete_message(
                chat_id=m["chat_id"],
                message_id=m["msg_id"],
            )
            _admin_sent_messages[ADMIN_ID].pop(idx)
            await query.message.edit_reply_markup(reply_markup=None)
            await query.message.reply_text(
                "✅ Xabar o'chirildi.",
                reply_markup=get_admin_menu_keyboard(),
            )
        except Exception as e:
            await query.message.edit_reply_markup(reply_markup=None)
            await query.message.reply_text(
                f"⚠️ O'chirishda xato: {e}\n"
                "(Xabar juda eski bo'lishi mumkin — Telegram 48 soatdan eski xabarlarni o'chirishga ruxsat bermaydi)",
                reply_markup=get_admin_menu_keyboard(),
            )
    else:
        await query.message.edit_reply_markup(reply_markup=None)


# ===================== ADMIN HELP & STAT =====================

async def admin_help(update, context):
    remember_user(update)
    user_id = update.message.from_user.id
    if user_id not in ADMIN_IDS:
        return

    help_text = (
        "ℹ️ <b>Admin menyusi</b>\n\n"
        f"<b>{ADM_ADD}</b> — video yoki fayl yuborasiz, bot kod, nom, sifat va tilni so'raydi\n"
        f"<b>{ADM_EDIT}</b> — kino ma'lumotlarini o'zgartirish\n"
        f"<b>{ADM_DELETE}</b> — kodini yuborib, tasdiqlab o'chirish\n"
        f"<b>{ADM_JILD}</b> — bir nechta kinoni bitta kod ostida qismlar qilish\n"
        f"<b>{ADM_SERIES}</b> — serial diapazonlari ro'yxati\n\n"
        f"<b>{ADM_BROADCAST}</b> — barcha foydalanuvchilarga matn, rasm, video yuborish\n"
        f"<b>{ADM_BC_DELETE}</b> — yuborilgan xabarning sizdagi nusxasini o'chirish\n\n"
        f"<b>{ADM_CHANNELS}</b> — majburiy obuna kanallarini qo'shish va o'chirish\n"
        f"<b>{ADM_STAT}</b> — foydalanuvchilar, kinolar va kanallar soni\n"
        f"<b>{ADM_TOP}</b> — eng ko'p ko'rilgan 20 ta kino\n"
        f"<b>{ADM_REPORT}</b> — bugun hozirgacha; to'liq hisobot har kuni 00:00 da o'zi keladi\n\n"
        "🔗 Kino havolasi: <code>t.me/BOTINGIZ?start=125</code> — bosgan odam kinoni darhol oladi "
        "(kino saqlanganda havola ko'rsatiladi)\n\n"
        "Istalgan amalni to'xtatish: /cancel"
    )

    await update.message.reply_text(help_text, reply_markup=get_admin_menu_keyboard(), parse_mode="HTML")


async def admin_stat(update, context):
    remember_user(update)
    user_id = update.message.from_user.id
    if user_id not in ADMIN_IDS:
        return

    try:
        (total_users, total_movies, total_folders, total_series,
         (last_code, next_code)) = await asyncio.gather(
            db_call(get_tracked_user_count),
            db_call(run_db, lambda col: col.count_documents({})),
            db_call(run_folders_db, lambda col: col.count_documents({})),
            db_call(run_series_db, lambda col: col.count_documents({})),
            db_call(get_last_and_next_movie_code),
        )
    except Exception:
        logger.exception("Statistikani olishda xato")
        await reply_service_unavailable(update)
        return

    try:
        total_channels = len(await db_call(get_required_channels))
    except Exception:
        total_channels = "?"
    try:
        blocked_users = await db_call(get_blocked_user_count)
    except Exception:
        blocked_users = "?"

    await update.message.reply_text(
        f"📊 <b>Bot statistikasi</b>\n\n"
        f"👥 Foydalanuvchilar: <b>{total_users}</b>\n"
        f"🚫 Botni bloklaganlar: <b>{blocked_users}</b> (ommaviy xabar paytida aniqlanadi)\n"
        f"🎬 Kinolar: <b>{total_movies}</b>\n"
        f"📁 Jildlar: <b>{total_folders}</b>\n"
        f"🎞 Serial diapazonlari: <b>{total_series}</b>\n"
        f"🔒 Majburiy kanallar: <b>{total_channels}</b>\n\n"
        f"🆔 Eng katta kod: <code>{esc(last_code)}</code>\n"
        f"➡️ Keyingi tavsiya: <code>{esc(next_code)}</code>",
        parse_mode="HTML",
    )


# ===================== VIDEO/DOCUMENT QABUL QILISH =====================

async def handle_video(update, context):
    user_id = update.message.from_user.id
    if user_id not in ADMIN_IDS:
        return

    context.user_data["file_id"] = update.message.video.file_id
    context.user_data["file_type"] = "video"

    try:
        existing_movie = get_movie_by_file_id(context.user_data["file_id"])
    except Exception:
        logger.exception("Dublikat videoni tekshirishda xato yuz berdi")
        await reply_service_unavailable(update)
        return ConversationHandler.END

    if existing_movie:
        await update.message.reply_text(
            f"⚠️ Bu fayl allaqachon bazada bor.\n"
            f"Kod: {existing_movie['code']}\n"
            f"Nom: {existing_movie['nom']}\n\n"
            f"Boshqa kino faylini yuboring."
        )
        return ConversationHandler.END

    duration_seconds = update.message.video.duration or 0
    if duration_seconds > 0:
        auto_vaqt = seconds_to_hhmmss(duration_seconds)
        context.user_data["vaqt"] = auto_vaqt
        context.user_data["vaqt_auto"] = True
    else:
        context.user_data["vaqt"] = DEFAULT_VAQT
        context.user_data["vaqt_auto"] = False

    context.user_data.pop("vaqt_draft", None)
    context.user_data.pop("vaqt_locked", None)

    try:
        last_code, next_code = get_last_and_next_movie_code()
    except Exception:
        last_code, next_code = "?", "?"

    vaqt_info = f"\n⏱️ Davomiylik avtomatik aniqlandi: {context.user_data['vaqt']}" if context.user_data["vaqt_auto"] else ""

    await update.message.reply_text(
        f"Eng katta kod: {last_code}\n"
        f"Tavsiya etilayotgan kod: {next_code}{vaqt_info}\n\n"
        f"Kodini kiriting yoki quyidagi tugmani bosing:",
        reply_markup=get_kod_suggestion_keyboard(next_code),
    )
    return KOD_VAQT


async def handle_document(update, context):
    user_id = update.message.from_user.id
    if user_id not in ADMIN_IDS:
        return

    context.user_data["file_id"] = update.message.document.file_id
    context.user_data["file_type"] = "document"
    context.user_data["vaqt_auto"] = False
    context.user_data.pop("vaqt_draft", None)
    context.user_data.pop("vaqt_locked", None)

    try:
        existing_movie = get_movie_by_file_id(context.user_data["file_id"])
    except Exception:
        logger.exception("Dublikat faylni tekshirishda xato yuz berdi")
        await reply_service_unavailable(update)
        return ConversationHandler.END

    if existing_movie:
        await update.message.reply_text(
            f"⚠️ Bu fayl allaqachon bazada bor.\n"
            f"Kod: {existing_movie['code']}\n"
            f"Nom: {existing_movie['nom']}\n\n"
            f"Boshqa kino faylini yuboring."
        )
        return ConversationHandler.END

    try:
        last_code, next_code = get_last_and_next_movie_code()
    except Exception:
        last_code, next_code = "?", "?"

    await update.message.reply_text(
        f"Eng katta kod: {last_code}\n"
        f"Tavsiya etilayotgan kod: {next_code}\n\n"
        f"Kodini kiriting yoki quyidagi tugmani bosing:",
        reply_markup=get_kod_suggestion_keyboard(next_code),
    )
    return KOD_VAQT


# ===================== CONVERSATION STATES =====================

async def get_kod_vaqt(update, context):
    d = context.user_data
    raw = update.message.text.strip()

    if raw == KEEP_PREVIOUS_TEXT:
        try:
            _, next_code = get_last_and_next_movie_code()
        except Exception:
            next_code = "?"
        await update.message.reply_text(
            "Kodini kiriting yoki tavsiyani tanlang:",
            reply_markup=get_kod_suggestion_keyboard(next_code),
        )
        return KOD_VAQT

    code = raw
    if not code or not code.isdigit():
        try:
            _, next_code = get_last_and_next_movie_code()
        except Exception:
            next_code = "?"
        await update.message.reply_text(
            f"Kod faqat raqamlardan iborat bo'lsin.\n"
            f"Tavsiya: {next_code}",
            reply_markup=get_kod_suggestion_keyboard(next_code),
        )
        return KOD_VAQT

    try:
        exists = movie_exists(code)
    except Exception:
        logger.exception("Kino kodini tekshirishda xato yuz berdi")
        await reply_service_unavailable(update)
        return ConversationHandler.END

    if exists:
        try:
            _, next_code = get_last_and_next_movie_code()
        except Exception:
            next_code = "?"
        await update.message.reply_text(
            f"⚠️ {code} kodi allaqachon mavjud! Boshqa kod kiriting.\n"
            f"Tavsiya: {next_code}",
            reply_markup=get_kod_suggestion_keyboard(next_code),
        )
        return KOD_VAQT

    d["kod"] = code
    await update.message.reply_text(
        "Kino nomini kiriting:",
        reply_markup=ReplyKeyboardRemove(),
    )
    return NOM


async def get_nom(update, context):
    context.user_data["nom"] = update.message.text.strip()
    await update.message.reply_text(
        "Sifatini tanlang yoki qo'lda yozing:",
        reply_markup=get_sifat_keyboard(),
    )
    return SIFAT


async def get_sifat(update, context):
    raw = update.message.text.strip()
    if raw == KEEP_PREVIOUS_TEXT:
        context.user_data["sifat"] = context.user_data.get("last_sifat") or DEFAULT_SIFAT
    else:
        context.user_data["sifat"] = raw or DEFAULT_SIFAT

    await update.message.reply_text(
        "Tilini tanlang yoki qo'lda yozing:",
        reply_markup=get_til_keyboard(),
    )
    return TIL


async def get_til(update, context):
    d = context.user_data
    raw = update.message.text.strip()
    if raw == KEEP_PREVIOUS_TEXT:
        d["til"] = d.get("last_til") or DEFAULT_TIL
    else:
        value = raw
        for prefix in ["🇺🇿 ", "🇷🇺 ", "🇬🇧 "]:
            if value.startswith(prefix):
                value = value[len(prefix):]
                break
        d["til"] = value or DEFAULT_TIL

    if d.get("vaqt_auto"):
        await send_confirm_prompt(update, d)
        return CONFIRM
    else:
        await update.message.reply_text(
            "Davomiyligini kiriting (masalan: 1:57:36 yoki shunchaki tire - ):",
            reply_markup=ReplyKeyboardRemove(),
        )
        return VAQT


async def get_vaqt(update, context):
    d = context.user_data
    d["vaqt"] = update.message.text.strip() or DEFAULT_VAQT
    await send_confirm_prompt(update, d)
    return CONFIRM


async def confirm_save(update, context):
    choice = update.message.text.strip()
    if choice == CONFIRM_CANCEL_TEXT:
        await update.message.reply_text("❌ Bekor qilindi.", reply_markup=get_admin_menu_keyboard())
        return ConversationHandler.END
    if choice != CONFIRM_SAVE_TEXT:
        await update.message.reply_text("Iltimos, tugmadan birini tanlang: ✅ Saqlash yoki ❌ Bekor qilish.")
        return CONFIRM

    d = context.user_data
    code = d["kod"]
    data = {
        "type": d["file_type"],
        "file_id": d["file_id"],
        "nom": d["nom"],
        "sifat": d["sifat"],
        "til": d["til"],
        "vaqt": d["vaqt"],
    }
    try:
        save_movie(code, data)
    except Exception:
        logger.exception("Kinoni saqlashda xato yuz berdi")
        await reply_service_unavailable(update)
        return ConversationHandler.END

    d["last_sifat"] = d["sifat"]
    d["last_til"] = d["til"]
    d["last_vaqt"] = d["vaqt"]
    d.pop("vaqt_locked", None)
    d.pop("vaqt_draft", None)
    d.pop("vaqt_auto", None)

    await update.message.reply_text(
        "📁 Jildga saqlashni xohlaysizmi?",
        reply_markup=get_folder_choice_keyboard(),
    )
    return FOLDER_CHOICE


async def finish_movie_save(update, context, folder_note=None):
    d = context.user_data
    note_text = f"\n{folder_note}\n" if folder_note else "\n"
    await update.message.reply_text(
        f"✅ Saqlandi.\n\n"
        f"Kod: {d['kod']}\n"
        f"Nom: {d['nom']}\n"
        f"Sifat: {d['sifat']}\n"
        f"Til: {d['til']}\n"
        f"Davomiylik: {d['vaqt']}\n"
        f"🔗 To'g'ridan-to'g'ri havola (Instagram uchun): {movie_deep_link(context.bot, d['kod'])}\n"
        f"{note_text}"
        f"Keyingi kino uchun yana video yoki fayl yuboring.",
        reply_markup=get_admin_menu_keyboard(),
    )
    return ConversationHandler.END


def get_part_number_in_movies(movies, code):
    for idx, movie in enumerate(movies, start=1):
        if movie["code"] == code:
            return idx
    return None


async def save_to_folder_and_finish(update, context, folder_name):
    d = context.user_data
    code = d["kod"]
    try:
        add_movie_to_folder(folder_name, code)
        movies = get_movies_for_folder(folder_name)
    except Exception:
        logger.exception("Jildga kinoni saqlashda xato yuz berdi")
        await reply_service_unavailable(update)
        return ConversationHandler.END

    part_number = get_part_number_in_movies(movies, code)
    if part_number is None:
        folder_note = f"Jild: {folder_name}"
    else:
        folder_note = f"Jild: {folder_name}\nQism: {part_number}/{len(movies)}"
    return await finish_movie_save(update, context, folder_note=folder_note)


async def handle_folder_choice(update, context):
    choice = update.message.text.strip()
    if choice == FOLDER_SKIP_TEXT:
        return await finish_movie_save(update, context)

    if choice == FOLDER_CREATE_TEXT:
        await update.message.reply_text(
            "Yangi jild nomini yozing:",
            reply_markup=ReplyKeyboardRemove(),
        )
        return FOLDER_CREATE

    if choice == FOLDER_ADD_EXISTING_TEXT:
        try:
            folder_names = get_all_folder_names()
        except Exception:
            logger.exception("Jildlar ro'yxatini olishda xato yuz berdi")
            await reply_service_unavailable(update)
            return ConversationHandler.END
        if not folder_names:
            await update.message.reply_text(
                "Hali jildlar yo'q. Avval yangi jild yarating yoki oddiy saqlang.",
                reply_markup=get_folder_choice_keyboard(),
            )
            return FOLDER_CHOICE
        await update.message.reply_text(
            "Jildni tanlang:",
            reply_markup=build_folder_list_keyboard(folder_names),
        )
        return FOLDER_PICK

    await update.message.reply_text(
        "Iltimos, tugmalardan birini tanlang.",
        reply_markup=get_folder_choice_keyboard(),
    )
    return FOLDER_CHOICE


async def handle_folder_create(update, context):
    folder_name = update.message.text.strip()
    if not folder_name:
        await update.message.reply_text("Jild nomi bo'sh bo'lmasin. Qayta kiriting:")
        return FOLDER_CREATE
    try:
        exists = folder_exists_by_name(folder_name)
    except Exception:
        logger.exception("Jild nomini tekshirishda xato yuz berdi")
        await reply_service_unavailable(update)
        return ConversationHandler.END
    if exists:
        await update.message.reply_text(
            "⚠️ Bu nomli jild bor. Boshqa nom kiriting yoki mavjud jildga qo'shishdan foydalaning:"
        )
        return FOLDER_CREATE
    return await save_to_folder_and_finish(update, context, folder_name)


async def handle_folder_pick(update, context):
    value = update.message.text.strip()
    if value == FOLDER_BACK_TEXT:
        await update.message.reply_text(
            "Jildga saqlashni xohlaysizmi?",
            reply_markup=get_folder_choice_keyboard(),
        )
        return FOLDER_CHOICE
    if value == FOLDER_SKIP_TEXT:
        return await finish_movie_save(update, context)
    try:
        folder_names = get_all_folder_names()
    except Exception:
        logger.exception("Jildlar ro'yxatini tekshirishda xato yuz berdi")
        await reply_service_unavailable(update)
        return ConversationHandler.END
    if value not in folder_names:
        await update.message.reply_text(
            "Ro'yxatdan jild tanlang.",
            reply_markup=build_folder_list_keyboard(folder_names),
        )
        return FOLDER_PICK
    return await save_to_folder_and_finish(update, context, value)


# ===================== JILD =====================

async def jild_start(update, context):
    remember_user(update)
    user_id = update.message.from_user.id
    if user_id not in ADMIN_IDS:
        return ConversationHandler.END

    context.user_data["jild_codes"] = []
    await update.message.reply_text(
        "Jild yaratish boshlandi.\n"
        "Kino kodlarini yuboring (masalan: 9 yoki 9 10 11 yoki 9-16).\n"
        f"Tayyor bo'lganda {JILD_FINISH_TEXT} tugmasini bosing.",
        reply_markup=get_jild_codes_keyboard(),
    )
    return JILD_CODES


async def jild_get_codes(update, context):
    value = update.message.text.strip()
    d = context.user_data
    current_codes = set(d.get("jild_codes", []))

    if value == JILD_CLEAR_TEXT:
        d["jild_codes"] = []
        await update.message.reply_text(
            "Kodlar ro'yxati tozalandi. Yangi kodlarni yuboring.",
            reply_markup=get_jild_codes_keyboard(),
        )
        return JILD_CODES

    if value == JILD_FINISH_TEXT:
        if not current_codes:
            await update.message.reply_text(
                "Hali birorta kod kiritilmadi. Avval kod yuboring.",
                reply_markup=get_jild_codes_keyboard(),
            )
            return JILD_CODES
        d["jild_codes"] = sort_codes_for_folder(list(current_codes))
        await update.message.reply_text(
            "Endi jild nomini yozing:",
            reply_markup=ReplyKeyboardRemove(),
        )
        return JILD_NAME

    parsed_codes, invalid_tokens = parse_codes_input(value)
    if not parsed_codes and invalid_tokens:
        await update.message.reply_text(
            f"Noto'g'ri qiymat(lar): {', '.join(invalid_tokens)}\n"
            f"To'g'ri misol: 9 yoki 9 10 11 yoki 9-16 (bir oraliqda ko'pi bilan {MAX_CODE_RANGE} ta kod)",
            reply_markup=get_jild_codes_keyboard(),
        )
        return JILD_CODES
    if not parsed_codes:
        await update.message.reply_text(
            "Kodlarni kiriting.",
            reply_markup=get_jild_codes_keyboard(),
        )
        return JILD_CODES

    try:
        existing_codes = set(get_existing_movie_codes(parsed_codes))
    except Exception:
        logger.exception("Jild uchun kodlarni tekshirishda xato yuz berdi")
        await reply_service_unavailable(update)
        return ConversationHandler.END

    missing_codes = [code for code in parsed_codes if code not in existing_codes]
    new_codes = [code for code in parsed_codes if code in existing_codes and code not in current_codes]
    current_codes.update(existing_codes)
    d["jild_codes"] = sort_codes_for_folder(list(current_codes))

    message_lines = [
        f"✅ Qo'shildi: {len(new_codes)} ta",
        f"Jami yig'ilgan kodlar: {len(d['jild_codes'])} ta",
        f"Ro'yxat: {format_codes_for_text(d['jild_codes'])}",
    ]
    if missing_codes:
        message_lines.append(f"⚠️ Topilmagan kodlar: {', '.join(missing_codes)}")
    if invalid_tokens:
        message_lines.append(f"⚠️ Noto'g'ri qiymat(lar): {', '.join(invalid_tokens)}")
    message_lines.append(f"Tayyor bo'lsa {JILD_FINISH_TEXT} tugmasini bosing.")
    await update.message.reply_text(
        "\n".join(message_lines),
        reply_markup=get_jild_codes_keyboard(),
    )
    return JILD_CODES


async def jild_get_name(update, context):
    folder_name = update.message.text.strip()
    if not folder_name:
        await update.message.reply_text("Jild nomi bo'sh bo'lmasin. Qayta yozing:")
        return JILD_NAME

    d = context.user_data
    codes = d.get("jild_codes", [])
    if not codes:
        await update.message.reply_text(
            f"Kodlar topilmadi. «{ADM_JILD}» tugmasini qayta bosing.",
            reply_markup=get_admin_menu_keyboard(),
        )
        return ConversationHandler.END

    try:
        existed_before = folder_exists_by_name(folder_name)
        add_movies_to_folder(folder_name, codes)
        folder_movies = get_movies_for_folder(folder_name)
    except Exception:
        logger.exception("Jildni saqlashda xato yuz berdi")
        await reply_service_unavailable(update)
        return ConversationHandler.END

    d.pop("jild_codes", None)
    action_text = "yangilandi" if existed_before else "yaratildi"
    await update.message.reply_text(
        f"✅ Jild {action_text}.\n"
        f"Nomi: {folder_name}\n"
        f"Jilddagi kinolar: {len(folder_movies)} ta\n"
        f"Kodlar: {format_codes_for_text([movie['code'] for movie in folder_movies])}",
        reply_markup=get_admin_menu_keyboard(),
    )
    return ConversationHandler.END


async def cancel(update, context):
    await update.message.reply_text("❌ Bekor qilindi.", reply_markup=get_admin_menu_keyboard())
    return ConversationHandler.END


# ===================== EDIT =====================

async def edit_start(update, context):
    remember_user(update)
    user_id = update.message.from_user.id
    if user_id not in ADMIN_IDS:
        return
    await update.message.reply_text("Tahrirlash uchun kino kodini kiriting:")
    return EDIT_KOD


async def edit_get_kod(update, context):
    code = update.message.text.strip()
    try:
        data = get_movie(code)
    except Exception:
        logger.exception("Kinoni qidirishda xato yuz berdi")
        await reply_service_unavailable(update)
        return ConversationHandler.END
    if not data:
        await update.message.reply_text(f"❌ {code} kodli kino topilmadi.")
        return ConversationHandler.END
    context.user_data['edit_code'] = code
    context.user_data['current_data'] = data
    await update.message.reply_text(
        f"Joriy ma'lumotlar:\n"
        f"Nom: {data['nom']}\n"
        f"Sifat: {data['sifat']}\n"
        f"Til: {data['til']}\n"
        f"Davomiylik: {data['vaqt']}\n\n"
        f"Yangi nomni kiriting yoki «{KEEP_PREVIOUS_TEXT}» tugmasini bosing:",
        reply_markup=get_keep_keyboard(),
    )
    return EDIT_NOM


def get_keep_keyboard():
    return ReplyKeyboardMarkup([[KEEP_PREVIOUS_TEXT]], resize_keyboard=True, one_time_keyboard=True)


async def edit_get_nom(update, context):
    new_nom = update.message.text.strip()
    if new_nom and new_nom != KEEP_PREVIOUS_TEXT:
        context.user_data['nom'] = new_nom
    else:
        context.user_data['nom'] = context.user_data['current_data']['nom']
    await update.message.reply_text(
        f"Yangi sifatni tanlang yoki «{KEEP_PREVIOUS_TEXT}» tugmasini bosing:",
        reply_markup=get_sifat_keyboard(),
    )
    return EDIT_SIFAT


async def edit_get_sifat(update, context):
    new_sifat = update.message.text.strip()
    if new_sifat and new_sifat != KEEP_PREVIOUS_TEXT:
        context.user_data['sifat'] = new_sifat
    else:
        context.user_data['sifat'] = context.user_data['current_data']['sifat']
    await update.message.reply_text(
        f"Yangi tilni tanlang yoki «{KEEP_PREVIOUS_TEXT}» tugmasini bosing:",
        reply_markup=get_til_keyboard(),
    )
    return EDIT_TIL


async def edit_get_til(update, context):
    new_til = update.message.text.strip()
    if new_til and new_til != KEEP_PREVIOUS_TEXT:
        for prefix in ["🇺🇿 ", "🇷🇺 ", "🇬🇧 "]:
            if new_til.startswith(prefix):
                new_til = new_til[len(prefix):]
                break
        context.user_data['til'] = new_til
    else:
        context.user_data['til'] = context.user_data['current_data']['til']
    await update.message.reply_text(
        f"Yangi davomiylikni kiriting (masalan 1:57:36) yoki «{KEEP_PREVIOUS_TEXT}» tugmasini bosing:",
        reply_markup=get_keep_keyboard(),
    )
    return EDIT_VAQT


async def edit_get_vaqt(update, context):
    new_vaqt = update.message.text.strip()
    if new_vaqt and new_vaqt != KEEP_PREVIOUS_TEXT:
        context.user_data['vaqt'] = new_vaqt
    else:
        context.user_data['vaqt'] = context.user_data['current_data']['vaqt']
    d = context.user_data
    code = d['edit_code']
    data = {
        "type": d['current_data']['type'],
        "file_id": d['current_data']['file_id'],
        "nom": d['nom'],
        "sifat": d['sifat'],
        "til": d['til'],
        "vaqt": d['vaqt'],
    }
    try:
        save_movie(code, data)
    except Exception:
        logger.exception("Kinoni tahrirlashda xato yuz berdi")
        await reply_service_unavailable(update)
        return ConversationHandler.END
    await update.message.reply_text(
        "✅ Tahrirlandi!",
        reply_markup=get_admin_menu_keyboard(),
    )
    return ConversationHandler.END


# ===================== DELETE / FOYDALANUVCHI =====================

async def delete_movie(update, context):
    user_id = update.message.from_user.id
    if user_id not in ADMIN_IDS:
        return
    if not context.args:
        await update.message.reply_text(f"Ishlatish: /delete 125 — yoki menyudagi «{ADM_DELETE}» tugmasi.")
        return
    code = context.args[0]
    try:
        exists = movie_exists(code)
    except Exception:
        logger.exception("Kinoni o'chirish uchun DB tekshiruvda xato yuz berdi")
        await reply_service_unavailable(update)
        return
    if not exists:
        await update.message.reply_text(f"❌ {code} kodli kino topilmadi.")
        return
    try:
        delete_movie_db(code)
    except Exception:
        logger.exception("Kinoni o'chirishda xato yuz berdi")
        await reply_service_unavailable(update)
        return
    await update.message.reply_text(f"🗑️ {code} kodli kino o'chirildi.")


async def admin_delete_start(update, context):
    if update.message.from_user.id not in ADMIN_IDS:
        return ConversationHandler.END
    await update.message.reply_text(
        "🗑 O'chiriladigan kino kodini yuboring:",
        reply_markup=get_bc_cancel_keyboard(),
    )
    return DEL_KOD


async def admin_delete_get_kod(update, context):
    code = update.message.text.strip()
    if code == "❌ Bekor qilish":
        await update.message.reply_text("❌ Bekor qilindi.", reply_markup=get_admin_menu_keyboard())
        return ConversationHandler.END
    try:
        data = get_movie(code)
    except Exception:
        logger.exception("O'chirish uchun kinoni qidirishda xato")
        await reply_service_unavailable(update)
        return ConversationHandler.END
    if not data:
        await update.message.reply_text(
            f"❌ {code} kodli kino topilmadi. Boshqa kod yuboring yoki «❌ Bekor qilish» ni bosing:",
            reply_markup=get_bc_cancel_keyboard(),
        )
        return DEL_KOD

    await update.message.reply_text("Tasdiqlang 👇", reply_markup=get_admin_menu_keyboard())
    await update.message.reply_text(
        f"🎬 <b>{esc(data.get('nom', '-'))}</b>\n🆔 Kod: <code>{esc(code)}</code>\n\nShu kino o'chirilsinmi?",
        reply_markup=InlineKeyboardMarkup([[
            InlineKeyboardButton("✅ Ha, o'chirish", callback_data=f"delm:yes:{code}"),
            InlineKeyboardButton("❌ Yo'q", callback_data="delm:no:"),
        ]]),
        parse_mode="HTML",
    )
    return ConversationHandler.END


async def admin_delete_movie_callback(update, context):
    query = update.callback_query
    await query.answer()
    if update.effective_user.id not in ADMIN_IDS:
        return
    _, action, code = query.data.split(":", 2)
    if action != "yes":
        await query.message.edit_text("❌ O'chirish bekor qilindi.")
        return
    try:
        delete_movie_db(code)
    except Exception:
        logger.exception("Kinoni o'chirishda xato yuz berdi")
        await query.message.edit_text(SERVICE_UNAVAILABLE_TEXT)
        return
    await query.message.edit_text(f"🗑 {code} kodli kino o'chirildi.")


async def admin_add_hint(update, context):
    await update.message.reply_text(
        "📤 Kino videosini yoki faylini shu yerga yuboring.\n\n"
        "Bot ketma-ket kod, nom, sifat va tilni so'raydi.",
        reply_markup=get_admin_menu_keyboard(),
    )


async def instance_status(update, context):
    """/holat — qaysi server nusxasi javob berayotganini ko'rsatadi (ikki nusxa ishlasa bilinadi)."""
    import socket
    from datetime import datetime, timezone

    uid = update.effective_user.id
    host = socket.gethostname()
    started = datetime.fromtimestamp(BOT_STARTED_AT, timezone.utc).strftime("%d.%m %H:%M:%S")
    await update.message.reply_text(
        "🛠 <b>Bot holati</b>\n\n"
        f"🖥 Servis: <code>{esc(os.environ.get('RENDER_SERVICE_NAME') or host)}</code>\n"
        f"🔢 Nusxa: <code>{esc(os.environ.get('RENDER_INSTANCE_ID') or host)}</code>\n"
        f"📦 Kod versiyasi: <code>{esc((os.environ.get('RENDER_GIT_COMMIT') or '-')[:7])}</code>\n"
        f"⏱ Ishga tushgan: {started} (UTC)\n\n"
        f"👤 Sizning ID: <code>{uid}</code>\n"
        f"🔑 Admin: {'ha ✅' if uid in ADMIN_IDS else 'yoq ❌'}\n"
        f"👥 Bu nusxadagi adminlar soni: {len(ADMIN_IDS)}",
        parse_mode="HTML",
    )


async def cancel_any(update, context):
    """Hech qanday jarayon bo'lmaganda ham /cancel javob bersin."""
    is_admin = update.effective_user.id in ADMIN_IDS
    await update.message.reply_text(
        "❌ Bekor qilindi.",
        reply_markup=get_admin_menu_keyboard() if is_admin else get_user_menu_keyboard(),
    )


async def show_user_count(update, context):
    user_id = update.message.from_user.id
    if user_id not in ADMIN_IDS:
        return
    if not context.args or context.args[0] != "777":
        await update.message.reply_text("Ishlatish: /foydalanuvchi 777")
        return
    try:
        total_users = get_tracked_user_count()
    except Exception:
        logger.exception("Foydalanuvchilar sonini olishda xato yuz berdi")
        await reply_service_unavailable(update)
        return
    await update.message.reply_text(f"Foydalanuvchilar soni: {total_users}")


# ===================== SERIAL LIST =====================

async def list_series_ranges(update, context):
    remember_user(update)
    user_id = update.message.from_user.id
    if user_id not in ADMIN_IDS:
        return

    try:
        ranges = get_all_series_ranges()
    except Exception:
        logger.exception("Serial diapazonlari ro'yxatini olishda xato yuz berdi")
        await reply_service_unavailable(update)
        return

    if not ranges:
        await update.message.reply_text("Hali birorta ham serial diapazon saqlanmagan.")
        return

    lines = ["Serial diapazonlari:"]
    for item in ranges:
        lines.append(f"{item['start_code_num']}-{item['end_code_num']} | {item['title']}")
    await update.message.reply_text("\n".join(lines))


# ===================== CALLBACKS =====================

async def handle_series_part_callback(update, context):
    remember_user(update)
    query = update.callback_query
    if query is None or query.message is None:
        return

    await query.answer()
    code = query.data[len(SERIES_CALLBACK_PREFIX):]
    user_id = update.effective_user.id if update.effective_user else None

    if user_id is not None:
        missing = await get_unsubscribed_channels(context.bot, user_id)
        if missing:
            await send_subscription_prompt(query.message, missing, code, kind="m")
            return

    await deliver_movie(update, query.message, code, user_id)


async def handle_favorite_callback(update, context):
    remember_user(update)
    query = update.callback_query
    if query is None:
        return

    user_id = update.effective_user.id
    code = query.data[len("fav:"):]

    try:
        in_fav = await db_call(is_favorite, user_id, code)
        if in_fav:
            await db_call(remove_from_favorites, user_id, code)
            new_text = "🤍 Sevimlilarga qo'shish"
            notice = "Sevimlilardan olib tashlandi."
        else:
            await db_call(add_to_favorites, user_id, code)
            new_text = "❤️ Sevimlilardan chiqarish"
            notice = "❤️ Sevimlilarga qo'shildi!"
    except Exception:
        logger.exception("Sevimlilarni yangilashda xato")
        await query.answer("Xato yuz berdi. Keyinroq urinib ko'ring.", show_alert=True)
        return

    try:
        old_markup = query.message.reply_markup
        if old_markup:
            new_rows = []
            for row in old_markup.inline_keyboard:
                new_row = []
                for btn in row:
                    if btn.callback_data == query.data:
                        new_row.append(InlineKeyboardButton(new_text, callback_data=query.data))
                    else:
                        new_row.append(btn)
                new_rows.append(new_row)
            await query.message.edit_reply_markup(InlineKeyboardMarkup(new_rows))
    except Exception:
        pass

    await query.answer(notice, show_alert=True)


# ===================== SEVIMLILAR =====================

async def show_favorites(update, context):
    remember_user(update)
    user_id = update.message.from_user.id

    try:
        fav_codes = await db_call(get_favorites, user_id)
    except Exception:
        logger.exception("Sevimlilarni olishda xato")
        await reply_service_unavailable(update)
        return

    if not fav_codes:
        await update.message.reply_text(
            "Sevimlilar ro'yxatingiz hali bo'sh.\n\n"
            "Kino ko'rganingizda pastdagi 🤍 tugmani bosib qo'shing!"
        )
        return

    try:
        movies_info = await db_call(
            run_db,
            lambda col: list(col.find(
                {"code": {"$in": fav_codes}},
                {"_id": 0, "code": 1, "nom": 1}
            )),
        )
    except Exception:
        logger.exception("Sevimli kinolar ma'lumotlarini olishda xato")
        await reply_service_unavailable(update)
        return

    code_to_nom = {m["code"]: m.get("nom", "-") for m in movies_info}

    fav_movies = [{"code": c, "nom": code_to_nom[c]} for c in fav_codes if c in code_to_nom]
    if not fav_movies:
        await update.message.reply_text(
            "❤️ Sevimlilar ro'yxatingiz hali bo'sh.\n\n"
            "Kino ostidagi 🤍 tugmasini bosib qo'shing."
        )
        return
    extra = f"\n<i>Birinchi 50 tasi ko'rsatildi.</i>" if len(fav_movies) > 50 else ""
    await update.message.reply_text(
        f"❤️ <b>Sevimlilar</b> — {len(fav_movies)} ta kino{extra}\n\nKinoni tanlang 👇",
        reply_markup=build_movie_list_keyboard(fav_movies),
        parse_mode="HTML",
    )


# ===================== USER MENU HANDLERS =====================

async def handle_profil(update, context):
    remember_user(update)
    user = update.effective_user
    name = user.first_name or ""
    if user.last_name:
        name += f" {user.last_name}"

    try:
        profile, fav_codes = await asyncio.gather(
            db_call(get_user_profile, user.id),
            db_call(get_favorites, user.id),
        )
    except Exception:
        profile, fav_codes = None, []

    first_seen = None
    if profile:
        first_seen = profile.get("first_seen_at") or profile.get("started_at")

    if first_seen:
        from datetime import datetime
        date_str = datetime.fromtimestamp(first_seen, REPORT_TZ).strftime("%d.%m.%Y")
    else:
        date_str = "Noma'lum"

    username = f"@{user.username}" if user.username else "Yo'q"

    fav_count = len(fav_codes or [])
    await update.message.reply_text(
        f"👤 <b>Profil</b>\n\n"
        f"📛 Ism: {esc(name.strip() or '-')}\n"
        f"🔗 Username: {esc(username)}\n"
        f"🆔 ID: <code>{user.id}</code>\n"
        f"❤️ Sevimlilar: {fav_count} ta\n"
        f"📅 Botga qo'shilgan: {esc(date_str)}",
        parse_mode="HTML",
    )


async def handle_yangi_filmlar(update, context):
    try:
        movies = await db_call(get_latest_movies, 10)
    except Exception:
        await reply_service_unavailable(update)
        return

    if not movies:
        await update.message.reply_text("Hali kinolar yo'q.")
        return

    await update.message.reply_text(
        "🆕 <b>Yangi qo'shilgan kinolar</b>\n\nKo'rish uchun kinoni tanlang 👇",
        reply_markup=build_movie_list_keyboard(movies),
        parse_mode="HTML",
    )


async def handle_aloqa(update, context):
    await update.message.reply_text(
        "📞 Admin bilan bog'lanish:\n\n"
        "@Ulugbeck_dev"
    )


async def handle_reklama(update, context):
    await update.message.reply_text(
        "Assalomu alaykum 👋\n\n"
        "Reklama narxlari 💰\n\n"
        "Telegram kanallar va guruhlar uchun :\n"
        "1000 ta obunachi — 100 ming 💸\n"
        "3000 ta obunachi — 280 ming 💸\n"
        "5000 ta obunachi — 450 ming 💸\n\n"
        "Instagram uchun 🌐:\n"
        "1000 ta obunachi — 200 ming 💸\n"
        "2000 ta obunachi — 380 ming 💸\n"
        "3000 ta obunachi — 550 ming 💸\n\n"
        "YOUTUBE uchun 📲:\n"
        "1000 ta obunachi — 250 ming 💸\n"
        "2000 ta obunachi — 450 ming\n\n"
        "100% jonli obunachilar (Uzb obunachilar)\n"
        "Kanalga qarab narxlar o'zgarishi mumkin ⚙️\n\n"
        "Zayafka kanal ham qilib beramiz 🛠 10K 600 ming💸\n\n"
        "Narxlar bilan tanishib keyin adminga yozing 📩\n\n"
        "Admin : @Ulugbeck_dev"
    )


async def handle_kino_search(update, context, query):
    if len(query) < 2:
        await update.message.reply_text("Kamida 2 ta harf yozing.")
        return
    try:
        movies = await db_call(search_movies_by_name, query)
    except Exception:
        await reply_service_unavailable(update)
        return

    if not movies:
        await update.message.reply_text(
            f"😕 «{esc(query)}» bo'yicha hech narsa topilmadi.\n\n"
            "Boshqacha yozib ko'ring yoki kino kodini yuboring.",
            parse_mode="HTML",
        )
        return
    await update.message.reply_text(
        f"🔍 «<b>{esc(query)}</b>» bo'yicha {len(movies)} ta natija\n\nKinoni tanlang 👇",
        reply_markup=build_movie_list_keyboard(movies),
        parse_mode="HTML",
    )


# ===================== KO'RILISH SONI =====================

def increment_view_count(code):
    try:
        run_db(lambda col: col.update_one(
            {"code": code},
            {"$inc": {"views": 1}},
        ))
    except Exception:
        pass
    try:
        record_daily_view(code)  # kunlik hisobot uchun
    except Exception:
        logger.debug("Kunlik ko'rishni yozib bo'lmadi", exc_info=True)


async def admin_top_movies(update, context):
    remember_user(update)
    user_id = update.message.from_user.id
    if user_id not in ADMIN_IDS:
        return

    limit = 20
    if context.args:
        try:
            limit = min(int(context.args[0]), 200)
        except ValueError:
            pass

    try:
        def operation(col):
            pipeline = [
                {"$match": {"views": {"$gt": 0}}},
                {"$sort": {"views": -1}},
                {"$limit": limit},
                {"$project": {"_id": 0, "code": 1, "nom": 1, "views": 1}},
            ]
            return list(col.aggregate(pipeline))

        top_movies = run_db(operation)
    except Exception:
        logger.exception("Top kinolarni olishda xato")
        await reply_service_unavailable(update)
        return

    if not top_movies:
        await update.message.reply_text("Hali birorta ham kino ko'rilmagan.")
        return

    lines = [f"Eng ko'p ko'rilgan {len(top_movies)} ta kino:\n"]
    for i, movie in enumerate(top_movies, start=1):
        nom = movie.get("nom", "-")
        code = movie.get("code", "-")
        views = movie.get("views", 0)
        lines.append(f"{i}. {nom}  |  Kod: {code}  |  {views} marta")

    text = "\n".join(lines)
    if len(text) <= 4096:
        await update.message.reply_text(text)
    else:
        chunks = []
        chunk = ""
        for line in lines:
            if len(chunk) + len(line) + 1 > 4096:
                chunks.append(chunk)
                chunk = line
            else:
                chunk += "\n" + line if chunk else line
        if chunk:
            chunks.append(chunk)
        for chunk in chunks:
            await update.message.reply_text(chunk)


# ===================== MAJBURIY OBUNA =====================
# Bot har bir kanalda ADMIN bo'lishi shart — aks holda a'zolikni tekshira olmaydi.

SUB_OK_STATUSES = {"creator", "administrator", "member"}
SUB_CACHE_SECONDS = 300  # obuna tasdiqlangach 5 daqiqa qayta tekshirilmaydi
_sub_cache = {}  # {user_id: oxirgi muvaffaqiyatli tekshiruv vaqti}


CHANNELS_CACHE_SECONDS = 60
_channels_cache = {"at": 0.0, "data": None}


def get_required_channels_cached():
    """Kanallar ro'yxati 1 daqiqa xotirada turadi — har bir kod uchun bazaga borilmaydi."""
    data = _channels_cache["data"]
    if data is not None and time.time() - _channels_cache["at"] < CHANNELS_CACHE_SECONDS:
        return data
    data = get_required_channels()
    _channels_cache["data"] = data
    _channels_cache["at"] = time.time()
    return data


def invalidate_subscription_caches():
    _sub_cache.clear()
    _channels_cache["data"] = None


async def get_unsubscribed_channels(bot, user_id):
    """Foydalanuvchi obuna bo'lmagan majburiy kanallar ro'yxati."""
    checked_at = _sub_cache.get(user_id)
    if checked_at and time.time() - checked_at < SUB_CACHE_SECONDS:
        return []
    try:
        channels = await db_call(get_required_channels_cached)
    except Exception:
        logger.exception("Majburiy kanallarni olishda xato")
        return []  # baza ishlamasa foydalanuvchini bloklamaymiz
    if not channels:
        return []

    # Barcha kanallar bir vaqtda tekshiriladi
    results = await asyncio.gather(
        *(bot.get_chat_member(channel["chat_id"], user_id) for channel in channels),
        return_exceptions=True,
    )
    missing = []
    for channel, member in zip(channels, results):
        if isinstance(member, BaseException):
            # Bot kanaldan chiqarilgan bo'lsa — bu kanal tufayli foydalanuvchini to'xtatmaymiz
            logger.warning("Obunani tekshirib bo'lmadi (kanal=%s): %s", channel.get("chat_id"), member)
            continue
        status = str(member.status)
        if status in SUB_OK_STATUSES or (status == "restricted" and getattr(member, "is_member", False)):
            continue
        missing.append(channel)

    # Zayafka kanallar: qo'shilish so'rovi yuborgan foydalanuvchi obuna bo'lgan hisoblanadi
    numeric_ids = [c["chat_id"] for c in missing if isinstance(c["chat_id"], int)]
    if numeric_ids:
        try:
            requested = await db_call(get_join_requested_chat_ids, user_id, numeric_ids)
        except Exception:
            logger.exception("Zayafkalarni tekshirishda xato")
            requested = set()
        missing = [c for c in missing if c["chat_id"] not in requested]

    if not missing:
        _sub_cache[user_id] = time.time()
    return missing


async def handle_join_request(update, context):
    """Kanalga qo'shilish so'rovi (zayafka) keldi — saqlab qo'yamiz. So'rov tasdiqlanmaydi, kanalda kutib turadi."""
    req = update.chat_join_request
    if req is None:
        return
    try:
        await db_call(save_join_request, req.chat.id, req.from_user.id)
        logger.info("Zayafka: user=%s kanal=%s", req.from_user.id, req.chat.id)
    except Exception:
        logger.exception("Zayafkani saqlashda xato")


def get_subscription_keyboard(channels, kind, code):
    rows = [
        [InlineKeyboardButton(f"📢 {channel.get('title') or 'Kanal'}", url=channel["link"])]
        for channel in channels
        if channel.get("link")
    ]
    callback_data = f"sub_check:{kind}:{code}"
    if len(callback_data.encode("utf-8")) > 64:
        callback_data = f"sub_check:{kind}:"
    rows.append([InlineKeyboardButton("✅ Obuna bo'ldim — tekshirish", callback_data=callback_data)])
    return InlineKeyboardMarkup(rows)


async def send_subscription_prompt(target_message, channels, code, kind):
    await target_message.reply_text(
        "🔒 <b>Kinoni olish uchun kanallarimizga obuna bo'ling</b>\n\n"
        "Quyidagi kanallarga obuna bo'ling (yopiq kanalda «Qo'shilish so'rovi»ni yuborish kifoya), "
        "so'ng «✅ Obuna bo'ldim» tugmasini bosing 👇",
        reply_markup=get_subscription_keyboard(channels, kind, code),
        parse_mode="HTML",
    )


async def deliver_movie(update, target_message, code, user_id, data=None, in_fav=None, preloaded=False):
    """Bitta kinoni yuborish (kod aniq kino kodi bo'lganda)."""
    if not preloaded:
        try:
            data, in_fav = await asyncio.gather(db_call(get_movie, code), _fav_lookup(user_id, code))
        except Exception:
            logger.exception("Kinoni olishda xato yuz berdi")
            await reply_service_unavailable(update)
            return

    if not data:
        await target_message.reply_text(movie_not_found_text(code), parse_mode="HTML")
        return

    run_in_background(increment_view_count, code)
    await send_movie_to_chat(target_message, code, data, user_id=user_id, in_fav=in_fav)


async def deliver_code(update, target_message, code, user_id):
    """Foydalanuvchi yozgan kod: jild -> serial -> oddiy kino tartibida.
    Hamma so'rovlar BIR VAQTDA yuboriladi (ketma-ket emas) — javob tezroq keladi."""
    try:
        folder_data, series_data, data, in_fav = await asyncio.gather(
            db_call(get_folder_by_code, code),
            db_call(get_series_range_by_code, code),
            db_call(get_movie, code),
            _fav_lookup(user_id, code),
        )
    except Exception:
        logger.exception("Kodni qidirishda xato yuz berdi")
        await reply_service_unavailable(update)
        return

    if folder_data is not None:
        try:
            folder_movies = await db_call(get_movies_for_folder, folder_data["name"])
        except Exception:
            logger.exception("Jilddagi kinolarni olishda xato yuz berdi")
            await reply_service_unavailable(update)
            return
        if folder_movies:
            await send_folder_parts_prompt(target_message, folder_data, folder_movies)
            return

    if series_data is not None:
        try:
            movies = await db_call(
                get_movies_in_range, series_data["start_code_num"], series_data["end_code_num"]
            )
        except Exception:
            logger.exception("Qismlar guruhidagi kinolarni olishda xato yuz berdi")
            await reply_service_unavailable(update)
            return
        if movies:
            await send_series_parts_prompt(target_message, series_data, movies)
            return

    await deliver_movie(update, target_message, code, user_id, data=data, in_fav=in_fav, preloaded=True)


async def handle_sub_check_callback(update, context):
    remember_user(update)
    query = update.callback_query
    if query is None or query.message is None:
        return
    user_id = update.effective_user.id
    parts = query.data.split(":", 2)
    kind = parts[1] if len(parts) > 1 else "c"
    code = parts[2] if len(parts) > 2 else ""

    _sub_cache.pop(user_id, None)
    missing = await get_unsubscribed_channels(context.bot, user_id)
    if missing:
        await query.answer("❗ Hali barcha kanallarga obuna bo'lmagansiz.", show_alert=True)
        try:
            await query.message.edit_reply_markup(get_subscription_keyboard(missing, kind, code))
        except Exception:
            pass  # tugmalar o'zgarmagan bo'lsa Telegram xato beradi — muhim emas
        return

    await query.answer("✅ Obuna tasdiqlandi!")
    try:
        await query.message.edit_text("✅ Obuna tasdiqlandi! Rahmat.")
    except Exception:
        pass

    if not code:
        await query.message.reply_text("Endi kino kodini qayta yuboring.")
        return
    if kind == "m":
        await deliver_movie(update, query.message, code, user_id)
    else:
        await deliver_code(update, query.message, code, user_id)


# ---------- Admin: kanallarni boshqarish ----------

def _channels_view(channels):
    lines = ["🔒 <b>Majburiy obuna kanallari</b>"]
    if channels:
        lines[0] += f" — {len(channels)} ta\n"
        for index, channel in enumerate(channels, start=1):
            show_uname = channel.get("username") and channel.get("title") != f"@{channel['username']}"
            uname = f" (@{esc(channel['username'])})" if show_uname else ""
            badge = " 🔐 zayafka" if channel.get("join_request") else ""
            lines.append(f"{index}. {esc(channel.get('title') or channel['chat_id'])}{uname}{badge}")
        lines.append("\nO'chirish uchun ❌ tugmasini bosing.")
    else:
        lines.append("\nHali kanal qo'shilmagan.")
    if _invalid_channel_docs:
        lines.append(
            f"\n⚠️ Bazada {_invalid_channel_docs} ta eski/noto'g'ri yozuv bor — ular tekshirilmaydi."
        )

    rows = [
        [InlineKeyboardButton(
            f"❌ {index}. {str(channel.get('title') or channel['chat_id'])[:30]}",
            callback_data=f"ch_del:{channel.get('doc_id') or channel['chat_id']}",
        )]
        for index, channel in enumerate(channels, start=1)
    ]
    need_join = channels_needing_join_link(channels)
    if need_join:
        lines.append(
            f"\n⚠️ {len(need_join)} ta yopiq kanalda oddiy havola turibdi — foydalanuvchi so'rovsiz kirib ketadi."
        )
        rows.append([InlineKeyboardButton(
            f"🔄 Yopiq kanallarni zayafkaga o'tkazish ({len(need_join)})", callback_data="ch_zayafka"
        )])
    if _invalid_channel_docs:
        rows.append([InlineKeyboardButton("🧹 Noto'g'ri yozuvlarni o'chirish", callback_data="ch_clean")])
    rows.append([InlineKeyboardButton("➕ Kanal qo'shish", callback_data="ch_add")])
    return "\n".join(lines), InlineKeyboardMarkup(rows)


async def admin_channels(update, context):
    remember_user(update)
    if update.message.from_user.id not in ADMIN_IDS:
        return
    try:
        channels = await db_call(get_required_channels)
    except Exception:
        logger.exception("Kanallar ro'yxatini olishda xato")
        await reply_service_unavailable(update)
        return
    text, markup = _channels_view(channels)
    await update.message.reply_text(text, reply_markup=markup, parse_mode="HTML")


async def admin_channel_delete_callback(update, context):
    query = update.callback_query
    if update.effective_user.id not in ADMIN_IDS:
        await query.answer()
        return
    try:
        if query.data == "ch_clean":
            removed = delete_invalid_channel_docs()
            notice = f"🧹 {removed} ta noto'g'ri yozuv o'chirildi."
        else:
            delete_required_channel(query.data.split(":", 1)[1])
            notice = "🗑 Kanal o'chirildi."
        channels = get_required_channels()
    except Exception:
        logger.exception("Kanalni o'chirishda xato")
        await query.answer("Xato yuz berdi.", show_alert=True)
        return
    invalidate_subscription_caches()
    await query.answer(notice)
    text, markup = _channels_view(channels)
    try:
        await query.message.edit_text(text, reply_markup=markup, parse_mode="HTML")
    except Exception:
        pass


async def admin_channels_zayafka_callback(update, context):
    """Avval oddiy havola bilan saqlangan yopiq kanallarga zayafka havolasini yaratib qo'yadi."""
    query = update.callback_query
    if update.effective_user.id not in ADMIN_IDS:
        await query.answer()
        return
    await query.answer("⏳ Havolalar yaratilmoqda...")
    try:
        channels = await db_call(get_required_channels)
    except Exception:
        logger.exception("Kanallarni olishda xato")
        await reply_service_unavailable(update)
        return

    done, failed = 0, []
    for channel in channels_needing_join_link(channels):
        try:
            invite = await context.bot.create_chat_invite_link(
                channel["chat_id"], name="Majburiy obuna (bot)", creates_join_request=True
            )
            await db_call(set_channel_join_link, channel["doc_id"], channel["chat_id"], invite.invite_link)
            done += 1
        except Exception as exc:
            failed.append(f"• {channel.get('title')}: {exc}")

    invalidate_subscription_caches()
    report = f"🔄 Zayafkaga o'tkazildi: {done} ta."
    if failed:
        report += (
            "\n\nO'tkazib bo'lmadi:\n" + "\n".join(failed)
            + f"\n\n@{context.bot.username} shu kanallarda admin va «Invite users via link» huquqi borligini tekshiring."
        )
    await query.message.reply_text(report)
    try:
        channels = await db_call(get_required_channels)
        text, markup = _channels_view(channels)
        await query.message.reply_text(text, reply_markup=markup, parse_mode="HTML")
    except Exception:
        logger.exception("Kanallar ro'yxatini yangilashda xato")


async def ch_add_start(update, context):
    if update.effective_user.id not in ADMIN_IDS:
        if update.callback_query:
            await update.callback_query.answer()
        return ConversationHandler.END
    if update.callback_query:
        await update.callback_query.answer()
        target = update.callback_query.message
    else:
        target = update.message
    await target.reply_text(
        "➕ <b>Kanal qo'shish</b>\n\n"
        f"1. Aynan shu botni — <b>@{esc(context.bot.username)}</b> — kanalga <b>admin</b> qiling.\n"
        "2. Keyin quyidagilardan birini yuboring:\n"
        "• kanal username'i — <code>@kanalim</code>\n"
        "• kanal ID'si — <code>-1001234567890</code>\n"
        "• yoki kanaldan istalgan postni shu yerga forward qiling (yopiq kanal uchun)\n\n"
        "❌ Bekor qilish uchun /cancel",
        reply_markup=get_bc_cancel_keyboard(),
        parse_mode="HTML",
    )
    return CH_ADD


async def ch_add_receive(update, context):
    msg = update.message
    ref = None

    origin = getattr(msg, "forward_origin", None)
    origin_chat = getattr(origin, "chat", None) if origin is not None else None
    if origin_chat is not None:
        ref = origin_chat.id
    elif msg.text:
        value = msg.text.strip()
        if value == "❌ Bekor qilish":
            await msg.reply_text("❌ Bekor qilindi.", reply_markup=get_admin_menu_keyboard())
            return ConversationHandler.END
        if "t.me/+" in value or "joinchat" in value:
            await msg.reply_text(
                "Yopiq kanal havolasidan kanalni aniqlab bo'lmaydi.\n"
                "Kanaldan biror postni forward qiling yoki ID'sini (-100...) yuboring."
            )
            return CH_ADD
        if "t.me/" in value:
            value = "@" + value.rstrip("/").rsplit("/", 1)[-1]
        if value.lstrip("-").isdigit():
            ref = int(value)
        elif value.startswith("@") and len(value) > 1:
            ref = value

    if ref is None:
        await msg.reply_text(
            "⚠️ Kanalni aniqlab bo'lmadi.\n"
            "@username, -100... ID yuboring yoki kanaldan post forward qiling."
        )
        return CH_ADD

    try:
        chat = await context.bot.get_chat(ref)
        me = await context.bot.get_chat_member(chat.id, context.bot.id)
    except Exception as exc:
        await msg.reply_text(
            f"⚠️ @{context.bot.username} bu kanalga qo'shilmagan.\n({exc})\n\n"
            f"Kanal → Administrators → Add Admin → @{context.bot.username} ni admin qiling "
            "(boshqa botni emas), keyin postni qayta yuboring yoki /cancel bosing."
        )
        return CH_ADD

    if str(me.status) not in ("administrator", "creator"):
        await msg.reply_text(
            f"⚠️ @{context.bot.username} bu kanalda oddiy a'zo, admin emas. "
            "Uni admin qiling, keyin qayta yuboring."
        )
        return CH_ADD

    join_request = False
    if chat.username:
        link = f"https://t.me/{chat.username}"
    else:
        # Yopiq kanal: "Qo'shilish so'rovi" (zayafka) havolasi — foydalanuvchi to'g'ridan-to'g'ri kirmaydi
        try:
            invite = await context.bot.create_chat_invite_link(
                chat.id, name="Majburiy obuna (bot)", creates_join_request=True
            )
            link = invite.invite_link
            join_request = True
        except Exception as exc:
            await msg.reply_text(
                f"⚠️ Zayafka havolasini yaratib bo'lmadi: {exc}\n\n"
                f"@{context.bot.username} ga kanalda «Invite users via link» huquqini bering va qayta yuboring."
            )
            return CH_ADD

    try:
        save_required_channel({
            "chat_id": chat.id,
            "title": chat.title or "",
            "username": chat.username or "",
            "link": link,
            "join_request": join_request,
        })
        channels = get_required_channels()
    except Exception:
        logger.exception("Kanalni saqlashda xato")
        await reply_service_unavailable(update)
        return ConversationHandler.END

    invalidate_subscription_caches()
    kind_text = "zayafka (qo'shilish so'rovi) havolasi bilan" if join_request else "ochiq havola bilan"
    await msg.reply_text(
        f"✅ «{chat.title}» kanali qo'shildi — {kind_text}.\n{link}",
        reply_markup=get_admin_menu_keyboard(),
        disable_web_page_preview=True,
    )
    text, markup = _channels_view(channels)
    await msg.reply_text(text, reply_markup=markup, parse_mode="HTML")
    return ConversationHandler.END


# ===================== ASOSIY MESSAGE HANDLER =====================

USER_MENU_KEYWORDS = ("profil", "qidirish", "yangi filmlar", "aloqa", "sevimlilar", "reklama")


async def non_text_hint(update, context):
    """Rasm, stiker, ovozli xabar va h.k. — jim qolmaymiz, nima qilish kerakligini aytamiz."""
    remember_user(update)
    if update.effective_user.id in ADMIN_IDS:
        await update.message.reply_text(
            "Kino qo'shish uchun video yoki fayl (document) yuboring. Boshqa amallar — pastdagi menyuda.",
            reply_markup=get_admin_menu_keyboard(),
        )
        return
    await update.message.reply_text(
        "🎬 Kino olish uchun kino kodini raqam bilan yuboring (masalan: <code>125</code>) "
        "yoki 🔍 <b>Kino qidirish</b> tugmasini bosing.",
        reply_markup=get_user_menu_keyboard(),
        parse_mode="HTML",
    )


async def handle_message(update, context):
    remember_user(update)
    user_id = update.message.from_user.id
    text = update.message.text.strip()

    if context.user_data.pop("awaiting_search", False):
        # Qidiruv kutilayotganda menyu tugmasi yoki kod yozilsa — qidiruv emas, o'sha amal bajariladi
        tl0 = text.lower()
        if not text.isdigit() and not any(k in tl0 for k in USER_MENU_KEYWORDS):
            await handle_kino_search(update, context, text)
            return

    if not text.isdigit():
        tl = text.lower()
        if "profil" in tl:
            await handle_profil(update, context)
        elif "qidirish" in tl:
            context.user_data["awaiting_search"] = True
            await update.message.reply_text(
                "🔍 Kino nomini yozing:\n\n<i>Masalan: Avatar</i>", parse_mode="HTML"
            )
        elif "yangi filmlar" in tl:
            await handle_yangi_filmlar(update, context)
        elif "aloqa" in tl:
            await handle_aloqa(update, context)
        elif "sevimlilar" in tl:
            await show_favorites(update, context)
        elif "reklama" in tl:
            await handle_reklama(update, context)
        else:
            menu = get_admin_menu_keyboard() if user_id in ADMIN_IDS else get_user_menu_keyboard()
            await update.message.reply_text(
                "🤔 Tushunmadim.\n\n"
                "Kino kodini yuboring (masalan: <code>125</code>) yoki pastdagi menyudan foydalaning.",
                reply_markup=menu,
                parse_mode="HTML",
            )
        return

    code = text
    missing = await get_unsubscribed_channels(context.bot, user_id)
    if missing:
        await send_subscription_prompt(update.message, missing, code, kind="c")
        return

    await deliver_code(update, update.message, code, user_id)


# ===================== BUILD APPLICATION =====================

def build_application():
    ensure_telegram_imports()
    if not BOT_TOKEN:
        raise RuntimeError("BOT_TOKEN topilmadi. Environment variable sifatida sozlang.")

    # concurrent_updates: bir vaqtda ko'p foydalanuvchiga javob beradi (bittalab navbat kutmaydi)
    app = (
        ApplicationBuilder()
        .token(BOT_TOKEN)
        .concurrent_updates(64)
        .post_init(_post_init)          # kunlik hisobot (00:00) shu yerda ishga tushadi
        .post_shutdown(_post_shutdown)
        .build()
    )
    app.add_error_handler(log_error)
    telegram_module = importlib.import_module("telegram")
    app.add_handler(
        importlib.import_module("telegram.ext").TypeHandler(telegram_module.Update, log_incoming_update),
        group=-1,
    )

    admin_filter = filters.User(user_id=ADMIN_IDS)
    # Suhbat ichidagi matn: menyu tugmalari bu yerga tushmaydi (ular o'z handleriga ketadi)
    admin_input = filters.TEXT & ~filters.COMMAND & ~filters.Text(ADMIN_BUTTONS) & admin_filter

    def admin_button(text):
        return filters.Text([text]) & admin_filter

    # Kino qo'shish conversation
    conv = ConversationHandler(
        entry_points=[
            MessageHandler(filters.VIDEO & filters.User(user_id=ADMIN_IDS), handle_video),
            MessageHandler(filters.Document.ALL & filters.User(user_id=ADMIN_IDS), handle_document),
        ],
        states={
            KOD_VAQT: [MessageHandler(admin_input, get_kod_vaqt)],
            NOM:       [MessageHandler(admin_input, get_nom)],
            SIFAT:     [MessageHandler(admin_input, get_sifat)],
            TIL:       [MessageHandler(admin_input, get_til)],
            VAQT:      [MessageHandler(admin_input, get_vaqt)],
            CONFIRM:   [MessageHandler(admin_input, confirm_save)],
            FOLDER_CHOICE: [MessageHandler(admin_input, handle_folder_choice)],
            FOLDER_CREATE: [MessageHandler(admin_input, handle_folder_create)],
            FOLDER_PICK:   [MessageHandler(admin_input, handle_folder_pick)],
        },
        fallbacks=[CommandHandler("cancel", cancel)],
        per_message=False,
        allow_reentry=True,
    )

    # Tahrirlash conversation
    edit_conv = ConversationHandler(
        entry_points=[
            CommandHandler("edit", edit_start),
            MessageHandler(admin_button(ADM_EDIT), edit_start),
        ],
        states={
            EDIT_KOD:  [MessageHandler(admin_input, edit_get_kod)],
            EDIT_NOM:  [MessageHandler(admin_input, edit_get_nom)],
            EDIT_SIFAT:[MessageHandler(admin_input, edit_get_sifat)],
            EDIT_TIL:  [MessageHandler(admin_input, edit_get_til)],
            EDIT_VAQT: [MessageHandler(admin_input, edit_get_vaqt)],
        },
        fallbacks=[CommandHandler("cancel", cancel)],
        allow_reentry=True,
    )

    # Jild conversation
    jild_conv = ConversationHandler(
        entry_points=[
            CommandHandler("jild", jild_start),
            MessageHandler(admin_button(ADM_JILD), jild_start),
        ],
        states={
            JILD_CODES: [MessageHandler(admin_input, jild_get_codes)],
            JILD_NAME:  [MessageHandler(admin_input, jild_get_name)],
        },
        fallbacks=[CommandHandler("cancel", cancel)],
        allow_reentry=True,
    )

    # Broadcast conversation
    broadcast_conv = ConversationHandler(
        entry_points=[
            CommandHandler("adminlik", admin_broadcast_start),
            MessageHandler(admin_button(ADM_BROADCAST), admin_broadcast_start),
        ],
        states={
            BC_GET_TEXT: [
                MessageHandler(admin_input, bc_get_text),
            ],
            BC_GET_MEDIA: [
                MessageHandler(admin_input, bc_get_media),
                MessageHandler(filters.PHOTO & filters.User(user_id=ADMIN_IDS), bc_get_media),
                MessageHandler(filters.ANIMATION & filters.User(user_id=ADMIN_IDS), bc_get_media),
                MessageHandler(filters.VIDEO & filters.User(user_id=ADMIN_IDS), bc_get_media),
            ],
            BC_ASK_BUTTON: [
                MessageHandler(admin_input, bc_ask_button),
            ],
            BC_GET_URL: [
                MessageHandler(admin_input, bc_get_url),
            ],
            BC_GET_BTN_NAME: [
                MessageHandler(admin_input, bc_get_btn_name),
            ],
            BC_CONFIRM: [
                CallbackQueryHandler(bc_confirm_callback, pattern="^bc_"),
            ],
        },
        fallbacks=[CommandHandler("cancel", cancel)],
        allow_reentry=True,
    )

    # Majburiy obuna: kanal qo'shish conversation
    channel_conv = ConversationHandler(
        entry_points=[
            CallbackQueryHandler(ch_add_start, pattern="^ch_add$"),
            CommandHandler("kanal_qosh", ch_add_start),
        ],
        states={
            CH_ADD: [
                MessageHandler(admin_input | (filters.FORWARDED & admin_filter), ch_add_receive),
            ],
        },
        fallbacks=[CommandHandler("cancel", cancel)],
        allow_reentry=True,
    )

    # Kino o'chirish conversation (kod so'raydi, keyin tasdiqlatadi)
    delete_conv = ConversationHandler(
        entry_points=[MessageHandler(admin_button(ADM_DELETE), admin_delete_start)],
        states={
            DEL_KOD: [MessageHandler(admin_input, admin_delete_get_kod)],
        },
        fallbacks=[CommandHandler("cancel", cancel)],
        allow_reentry=True,
    )

    # Commandlar
    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("holat", instance_status))
    app.add_handler(CommandHandler("kanallar", admin_channels))
    app.add_handler(CommandHandler("delete", delete_movie))
    app.add_handler(CommandHandler("foydalanuvchi", show_user_count))
    app.add_handler(CommandHandler("seriallist", list_series_ranges))
    app.add_handler(CommandHandler("sevimli", show_favorites))
    app.add_handler(CommandHandler("top", admin_top_movies))
    app.add_handler(CommandHandler("help", admin_help))
    app.add_handler(CommandHandler("stat", admin_stat))
    app.add_handler(CommandHandler("ochirish", admin_delete_menu))

    # Admin menyusi tugmalari (suhbat ichida bosilsa ham ishlaydi)
    app.add_handler(MessageHandler(admin_button(ADM_ADD), admin_add_hint))
    app.add_handler(MessageHandler(admin_button(ADM_BC_DELETE), admin_delete_menu))
    app.add_handler(MessageHandler(admin_button(ADM_CHANNELS), admin_channels))
    app.add_handler(MessageHandler(admin_button(ADM_SERIES), list_series_ranges))
    app.add_handler(MessageHandler(admin_button(ADM_STAT), admin_stat))
    app.add_handler(MessageHandler(admin_button(ADM_TOP), admin_top_movies))
    app.add_handler(MessageHandler(admin_button(ADM_HELP), admin_help))
    app.add_handler(MessageHandler(admin_button(ADM_REPORT), admin_today_report))
    app.add_handler(CommandHandler("hisobot", admin_today_report))

    # Conversation handlerlar
    # broadcast_conv birinchi turadi: aks holda ommaviy xabar uchun yuborilgan
    # video/GIF'ni kino qo'shish suhbati (conv) ilib oladi.
    # channel_conv eng oldinda: kanaldan forward qilingan video kino qo'shishga ketib qolmasin
    app.add_handler(channel_conv)
    app.add_handler(broadcast_conv)
    app.add_handler(conv)
    app.add_handler(edit_conv)
    app.add_handler(jild_conv)
    app.add_handler(delete_conv)
    app.add_handler(CommandHandler("cancel", cancel_any))

    # Callback handlerlar
    app.add_handler(CallbackQueryHandler(handle_series_part_callback, pattern=f"^{SERIES_CALLBACK_PREFIX}"))
    app.add_handler(CallbackQueryHandler(handle_favorite_callback, pattern="^fav:"))
    app.add_handler(CallbackQueryHandler(admin_delete_movie_callback, pattern="^delm:"))
    app.add_handler(CallbackQueryHandler(admin_broadcast_stop_callback, pattern="^stop_broadcast$"))
    app.add_handler(CallbackQueryHandler(admin_delete_bc_callback, pattern="^del_bc:"))
    app.add_handler(CallbackQueryHandler(handle_sub_check_callback, pattern="^sub_check:"))
    app.add_handler(importlib.import_module("telegram.ext").ChatJoinRequestHandler(handle_join_request))
    app.add_handler(CallbackQueryHandler(admin_channel_delete_callback, pattern="^(ch_del:|ch_clean$)"))
    app.add_handler(CallbackQueryHandler(admin_channels_zayafka_callback, pattern="^ch_zayafka$"))

    # Oxirgi handlerlar
    # Faqat shaxsiy chatda: guruhga qo'shilsa har bir xabarga javob berib, spam qilmasin
    private = filters.ChatType.PRIVATE
    app.add_handler(MessageHandler(private & filters.COMMAND, unknown_command))
    app.add_handler(MessageHandler(private & filters.TEXT & ~filters.COMMAND, handle_message))
    app.add_handler(MessageHandler(
        private & ~filters.TEXT & ~filters.COMMAND & ~filters.StatusUpdate.ALL, non_text_hint
    ))
    return app


def run_bot_forever():
    while True:
        try:
            asyncio.set_event_loop(asyncio.new_event_loop())
            set_health_state(bot="starting", last_error="")
            app = build_application()
            logger.info("Bot ishga tushdi...")
            set_health_state(bot="running", last_error="")
            app.run_polling(
                bootstrap_retries=-1,
                # chat_join_request — zayafkalarni olish uchun shart
                allowed_updates=["message", "callback_query", "chat_join_request"],
            )
            logger.warning("Polling to'xtadi. 5 soniyadan keyin qayta ishga tushadi.")
            set_health_state(bot="stopped")
        except Exception as exc:
            logger.exception("Bot ishida xato yuz berdi. 5 soniyadan keyin qayta urinish bo'ladi.")
            set_health_state(bot="error", last_error=str(exc))
        time.sleep(5)


def main():
    if os.environ.get("PORT"):
        keep_alive()
        set_health_state(service="running", bot="starting", db="unknown", last_error="")
    else:
        logger.info("PORT topilmadi. Bot worker rejimida ishga tushmoqda.")
        set_health_state(service="worker", bot="starting", db="unknown", last_error="")

    # Indekslar fonda yaratiladi — bot ishga tushishini kutdirmaydi
    threading.Thread(target=ensure_indexes, daemon=True).start()
    run_bot_forever()


if __name__ == "__main__":
    main()
