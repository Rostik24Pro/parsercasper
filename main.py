import asyncio
import gzip
import io
import math
import os
import re
import secrets
import time
from dataclasses import dataclass
from typing import Dict, List, Optional, Set, Tuple
from urllib.parse import unquote

import aiohttp
from aiohttp import web
import aiosqlite
from aiogram import Bot, Dispatcher, F, Router
from aiogram.filters import CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import (
    BufferedInputFile,
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    LinkPreviewOptions,
    Message,
)
from telethon import TelegramClient
from telethon.errors import ChatAdminRequiredError, FloodWaitError
from telethon.tl.functions.channels import JoinChannelRequest
from telethon.tl.functions.messages import ImportChatInviteRequest

# ================= НАСТРОЙКИ =================
BASE_DIR = os.path.dirname(os.path.abspath(__file__))

# Обязательно задай актуальный BOT_TOKEN в Environment на Render (или вставь свой валидный токен ниже)
BOT_TOKEN = os.environ.get("BOT_TOKEN", "8827078512:AAGuQQ8ql4ZQuD-lchKZ6snZcZ7TbQkj9E0").strip()

ADMIN_IDS = {
    int(x.strip())
    for x in os.environ.get("ADMIN_IDS", "8996556086,8840936607").split(",")
    if x.strip().isdigit()
}

# Акция: 1 день парсера = 15 звёзд
PROMO_PRICE_STARS = 15
PROMO_DAYS = 1
ADMIN_CONTACT_URL = os.environ.get("ADMIN_CONTACT_URL", "https://t.me/RBF66").strip()

# MTProto данные
API_ID = int(os.environ.get("API_ID", "28104922"))
API_HASH = os.environ.get("API_HASH", "64bb1fb27955fa5f717269697d4c5b32").strip()
_raw_session = os.environ.get("SESSION_NAME", "twink_nft_session").strip()
SESSION_NAME = _raw_session if os.path.isabs(_raw_session) else os.path.join(BASE_DIR, _raw_session)

# Лимиты и таймауты сканирования
MAX_PARTICIPANTS = int(os.environ.get("MAX_PARTICIPANTS", "1500"))
HISTORY_FALLBACK_MESSAGES = int(os.environ.get("HISTORY_FALLBACK_MESSAGES", "2000"))
SCAN_CONCURRENCY = int(os.environ.get("SCAN_CONCURRENCY", "6"))
REQUEST_TIMEOUT = float(os.environ.get("REQUEST_TIMEOUT", "12.0"))

_raw_db = os.environ.get("DB_PATH", "nft_group_scanner_v10.db").strip()
DB_PATH = _raw_db if os.path.isabs(_raw_db) else os.path.join(BASE_DIR, _raw_db)

CODE_PATTERN = re.compile(r"^NFT1D-[0-9A-Fa-f]{6,12}$")
# =============================================


@dataclass
class GroupFilter:
    group_link: Optional[str] = None
    collection: Optional[str] = None
    model: Optional[str] = None
    symbol: Optional[str] = None
    backdrop: Optional[str] = None
    min_stars: Optional[int] = None
    max_stars: Optional[int] = None
    premium_only: Optional[bool] = None  # None = все, True = только Premium, False = без Premium


class BotStates(StatesGroup):
    waiting_group_link = State()
    waiting_filter_value = State()
    waiting_activation_code = State()


EXPIRED_SUB_MESSAGE = (
    "Ваш срок подписки истек.\n"
    "Купите подписку для пользования ботом.\n"
    f"Для покупки подписки вам нужно связаться с администратором парсера - {ADMIN_CONTACT_URL}"
)

user_filters: Dict[int, GroupFilter] = {}
user_results: Dict[int, List[dict]] = {}
user_ui_msgs: Dict[int, List[int]] = {}


def _now_ts() -> int:
    return int(time.time())


async def safe_answer(callback: CallbackQuery, text: Optional[str] = None, show_alert: bool = False) -> None:
    try:
        await callback.answer(text=text, show_alert=show_alert)
    except Exception:
        pass


async def safe_delete_msg(bot: Bot, chat_id: int, message_id: Optional[int]) -> None:
    if not message_id:
        return
    try:
        await bot.delete_message(chat_id=chat_id, message_id=message_id)
    except Exception:
        pass


async def cleanup_user_ui(bot: Bot, chat_id: int, uid: int) -> None:
    tracked = user_ui_msgs.pop(uid, [])
    for mid in tracked:
        await safe_delete_msg(bot, chat_id, mid)


def track_ui_msg(uid: int, message_id: int) -> None:
    lst = user_ui_msgs.setdefault(uid, [])
    if message_id not in lst:
        lst.append(message_id)


# ================= БАЗА ДАННЫХ =================
def _connect_db():
    db_dir = os.path.dirname(DB_PATH)
    if db_dir:
        os.makedirs(db_dir, exist_ok=True)
    return aiosqlite.connect(DB_PATH, timeout=15.0)


async def init_db() -> None:
    async with _connect_db() as db:
        await db.execute("PRAGMA journal_mode=WAL;")
        await db.execute("PRAGMA busy_timeout=10000;")
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS users (
                user_id INTEGER PRIMARY KEY,
                username TEXT,
                sub_until INTEGER DEFAULT 0,
                had_sub INTEGER DEFAULT 0,
                viewed_count INTEGER DEFAULT 0
            )
            """
        )
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS activation_codes (
                code TEXT PRIMARY KEY,
                created_by INTEGER,
                created_at INTEGER,
                used INTEGER DEFAULT 0,
                used_by INTEGER,
                used_at INTEGER
            )
            """
        )
        await db.commit()


async def get_user(user_id: int, username: Optional[str] = None) -> dict:
    async with _connect_db() as db:
        await db.execute("PRAGMA busy_timeout=10000;")
        db.row_factory = aiosqlite.Row
        async with db.execute("SELECT * FROM users WHERE user_id = ?", (user_id,)) as cur:
            row = await cur.fetchone()
        if row:
            if username and row["username"] != username:
                await db.execute(
                    "UPDATE users SET username = ? WHERE user_id = ?",
                    (username, user_id),
                )
                await db.commit()
            return dict(row)

        await db.execute(
            "INSERT OR IGNORE INTO users (user_id, username, sub_until, had_sub, viewed_count) VALUES (?, ?, 0, 0, 0)",
            (user_id, username or ""),
        )
        await db.commit()
        async with db.execute("SELECT * FROM users WHERE user_id = ?", (user_id,)) as cur:
            row = await cur.fetchone()
        return dict(row)


def is_subscription_active(user: dict, now: Optional[int] = None) -> bool:
    ts = now if now is not None else _now_ts()
    sub_until = int(user.get("sub_until") or 0)
    return sub_until > ts


def format_sub_status(user: dict) -> str:
    now = _now_ts()
    sub_until = int(user.get("sub_until") or 0)
    if sub_until > now:
        rem_sec = sub_until - now
        hours_left = max(1, math.ceil(rem_sec / 3600))
        if hours_left >= 24:
            days_left = math.ceil(rem_sec / 86400)
            return f"Активна ({days_left} дн.)"
        return f"Активна ({hours_left} ч.)"
    if int(user.get("had_sub") or 0) == 1:
        return "Истекла"
    return "Не активна"


async def reset_viewed(user_id: int) -> None:
    async with _connect_db() as db:
        await db.execute("PRAGMA busy_timeout=10000;")
        await db.execute("UPDATE users SET viewed_count = 0 WHERE user_id = ?", (user_id,))
        await db.commit()


async def add_viewed(user_id: int, delta: int = 1) -> None:
    async with _connect_db() as db:
        await db.execute("PRAGMA busy_timeout=10000;")
        await db.execute(
            "UPDATE users SET viewed_count = viewed_count + ? WHERE user_id = ?",
            (delta, user_id),
        )
        await db.commit()


async def create_one_day_code(admin_id: int) -> str:
    now = _now_ts()
    code = f"NFT1D-{secrets.token_hex(4).upper()}"
    async with _connect_db() as db:
        await db.execute("PRAGMA busy_timeout=10000;")
        await db.execute(
            """
            INSERT INTO activation_codes (code, created_by, created_at, used)
            VALUES (?, ?, ?, 0)
            """,
            (code, admin_id, now),
        )
        await db.commit()
    return code


async def redeem_one_day_code(user_id: int, username: Optional[str], raw_code: str) -> Tuple[bool, str, Optional[int]]:
    code = raw_code.strip().upper()
    now = _now_ts()
    one_day_sec = PROMO_DAYS * 86400

    async with _connect_db() as db:
        await db.execute("PRAGMA busy_timeout=10000;")
        db.row_factory = aiosqlite.Row

        async with db.execute("SELECT * FROM activation_codes WHERE code = ?", (code,)) as cur:
            row = await cur.fetchone()

        if not row:
            return False, "Код активации не найден (если сервис перезапускался — создайте новый код).", None

        if int(row["used"] or 0) != 0:
            return False, "Этот код уже был использован другим пользователем.", None

        await db.execute(
            """
            INSERT OR IGNORE INTO users (user_id, username, sub_until, had_sub, viewed_count)
            VALUES (?, ?, 0, 0, 0)
            """,
            (user_id, username or ""),
        )

        async with db.execute("SELECT sub_until FROM users WHERE user_id = ?", (user_id,)) as u_cur:
            u_row = await u_cur.fetchone()

        prev_until = int(u_row["sub_until"] or 0) if u_row else 0
        base_ts = prev_until if prev_until > now else now
        new_until = base_ts + one_day_sec

        cur_upd = await db.execute(
            """
            UPDATE activation_codes
            SET used = 1, used_by = ?, used_at = ?
            WHERE code = ? AND used = 0
            """,
            (user_id, now, code),
        )
        if cur_upd.rowcount != 1:
            await db.rollback()
            return False, "Код уже активирован.", None

        await db.execute(
            """
            UPDATE users
            SET sub_until = ?, had_sub = 1, username = CASE WHEN ? != '' THEN ? ELSE username END
            WHERE user_id = ?
            """,
            (new_until, username or "", username or "", user_id),
        )
        await db.commit()
        return True, "Код активирован! Доступ выдан на 1 день.", new_until


# ================= MTProto СЕССИЯ И ПАРСИНГ ПОДАРКОВ =================
tg_client: Optional[TelegramClient] = None
session_lock = asyncio.Lock()
anim_cache: Dict[str, Tuple[bytes, str]] = {}
photo_cache: Dict[str, bytes] = {}


def _build_client() -> TelegramClient:
    return TelegramClient(
        SESSION_NAME,
        int(API_ID),
        str(API_HASH),
        timeout=REQUEST_TIMEOUT,
        request_retries=2,
        connection_retries=2,
        flood_sleep_threshold=30,
    )


async def ensure_session() -> Tuple[Optional[TelegramClient], Optional[str]]:
    global tg_client
    if not API_ID or not API_HASH:
        return None, "Не заданы API_ID и API_HASH."

    async with session_lock:
        if tg_client is None:
            tg_client = _build_client()

        try:
            if not tg_client.is_connected():
                await asyncio.wait_for(tg_client.connect(), timeout=REQUEST_TIMEOUT)
            authorized = await asyncio.wait_for(tg_client.is_user_authorized(), timeout=REQUEST_TIMEOUT)
            if not authorized:
                return None, "Сессия не авторизована. Проверьте файл .session в репозитории."
            return tg_client, None
        except asyncio.TimeoutError:
            return None, "Превышено время подключения к Telegram MTProto."
        except Exception as e:
            return None, f"Ошибка сессии: {e}"


async def check_session_status() -> Tuple[bool, str]:
    client, err = await ensure_session()
    if client is None:
        return False, err or "Сессия не готова."
    try:
        me = await asyncio.wait_for(client.get_me(), timeout=REQUEST_TIMEOUT)
        uname = f"@{me.username}" if getattr(me, "username", None) else f"ID {me.id}"
        return True, f"Сессия активна ({uname})."
    except Exception as e:
        return False, f"Ошибка проверки сессии: {e}"


def normalize_group_link(raw: str) -> Optional[str]:
    raw = raw.strip()
    if re.fullmatch(r"@?[A-Za-z0-9_]{4,}", raw):
        return "@" + raw.lstrip("@")
    m = re.search(r"(?:https?://)?t\.me/(\+?[A-Za-z0-9_]+)", raw)
    if m:
        return f"https://t.me/{m.group(1)}"
    return None


def _extract_rarity_pct(attr) -> Optional[float]:
    permille = getattr(attr, "rarity_permille", None)
    if permille is not None:
        return round(float(permille) / 10.0, 1)

    rarity_obj = getattr(attr, "rarity", None)
    if rarity_obj is not None:
        p2 = getattr(rarity_obj, "permille", None) or getattr(rarity_obj, "rarity_permille", None)
        if p2 is not None:
            return round(float(p2) / 10.0, 1)
        pct2 = getattr(rarity_obj, "percent", None)
        if pct2 is not None:
            return round(float(pct2), 1)

    pct = getattr(attr, "rarity_percent", None)
    if pct is not None:
        return round(float(pct), 1)
    return None


def _extract_stars_price(item, gift_obj) -> int:
    for obj in (gift_obj, item):
        if obj is None:
            continue
        s = getattr(obj, "stars", None)
        if isinstance(s, int) and s > 0:
            return s
        r_min = getattr(obj, "resell_min_stars", None)
        if isinstance(r_min, int) and r_min > 0:
            return r_min
        resell_list = getattr(obj, "resell_amount", None) or []
        for amt in resell_list:
            if type(amt).__name__.lower().find("stars") != -1:
                val = getattr(amt, "amount", None)
                if isinstance(val, int) and val > 0:
                    return val
        conv = getattr(obj, "convert_stars", None)
        if isinstance(conv, int) and conv > 0:
            return conv
    return 0


def _extract_gift_data(item) -> Optional[dict]:
    gift_obj = getattr(item, "gift", None) or item
    title = getattr(gift_obj, "title", None)
    if not title:
        return None

    gift_id = getattr(gift_obj, "id", None) or getattr(item, "msg_id", None)
    num = int(getattr(gift_obj, "num", 0) or 0)
    slug = getattr(gift_obj, "slug", None)
    stars = _extract_stars_price(item, gift_obj)
    minted = int(getattr(gift_obj, "availability_issued", 0) or 0)
    supply = int(getattr(gift_obj, "availability_total", 0) or 0)

    model_name, model_pct = "—", None
    symbol_name, symbol_pct = "—", None
    backdrop_name, backdrop_pct = "—", None
    model_media = None

    for attr in getattr(gift_obj, "attributes", []) or []:
        cls_name = type(attr).__name__.lower()
        name = getattr(attr, "name", None) or getattr(attr, "title", None)
        pct = _extract_rarity_pct(attr)

        if "model" in cls_name:
            if name:
                model_name = str(name)
            model_pct = pct
            model_media = getattr(attr, "document", None) or getattr(attr, "sticker", None)
        elif "pattern" in cls_name or "symbol" in cls_name:
            if name:
                symbol_name = str(name)
            symbol_pct = pct
        elif "backdrop" in cls_name:
            if name:
                backdrop_name = str(name)
            backdrop_pct = pct

    media_doc = (
        model_media
        or getattr(gift_obj, "document", None)
        or getattr(gift_obj, "sticker", None)
        or getattr(gift_obj, "photo", None)
    )

    if slug:
        nft_url = f"https://t.me/nft/{slug}"
    elif num > 0:
        clean_slug_name = re.sub(r"[^A-Za-z0-9]", "", str(title))
        nft_url = f"https://t.me/nft/{clean_slug_name}-{num}"
    else:
        nft_url = ""

    return {
        "gift_uid": str(slug or gift_id or f"{title}_{num}"),
        "title": str(title),
        "num": num,
        "slug": slug,
        "nft_url": nft_url,
        "model": model_name,
        "model_pct": model_pct,
        "symbol": symbol_name,
        "symbol_pct": symbol_pct,
        "backdrop": backdrop_name,
        "backdrop_pct": backdrop_pct,
        "minted": minted,
        "supply": supply,
        "price_stars": stars,
        "media_obj": media_doc,
    }


async def _fetch_user_gifts_full(client: TelegramClient, user_id: int) -> List[dict]:
    from telethon.tl.functions import payments as payments_fns

    req_cls = getattr(payments_fns, "GetSavedStarGiftsRequest", None) or getattr(
        payments_fns, "GetUserStarGiftsRequest", None
    )
    if req_cls is None:
        return []

    all_gifts: List[dict] = []
    seen_gift_keys: Set[str] = set()
    offset = ""

    try:
        peer = await asyncio.wait_for(client.get_input_entity(user_id), timeout=REQUEST_TIMEOUT)
    except Exception:
        return []

    for _ in range(10):
        try:
            res = await asyncio.wait_for(
                client(req_cls(peer=peer, offset=offset, limit=100)),
                timeout=REQUEST_TIMEOUT,
            )
        except FloodWaitError as fw:
            if fw.seconds <= 15:
                await asyncio.sleep(fw.seconds + 1)
                continue
            break
        except asyncio.TimeoutError:
            break
        except Exception:
            break

        batch = getattr(res, "gifts", []) or []
        for raw_item in batch:
            parsed = _extract_gift_data(raw_item)
            if parsed and parsed["gift_uid"] not in seen_gift_keys:
                seen_gift_keys.add(parsed["gift_uid"])
                all_gifts.append(parsed)

        next_offset = getattr(res, "next_offset", None)
        if not next_offset or next_offset == offset or not batch:
            break
        offset = str(next_offset)

    return all_gifts


def _matches_filter(gift: dict, flt: GroupFilter) -> bool:
    if flt.collection and flt.collection.lower() not in gift["title"].lower():
        return False
    if flt.model and flt.model.lower() not in gift["model"].lower():
        return False
    if flt.symbol and flt.symbol.lower() not in gift["symbol"].lower():
        return False
    if flt.backdrop and flt.backdrop.lower() not in gift["backdrop"].lower():
        return False
    if flt.min_stars is not None and gift["price_stars"] < flt.min_stars:
        return False
    if flt.max_stars is not None and gift["price_stars"] > flt.max_stars:
        return False
    return True


async def scan_full_group(
    flt: GroupFilter, progress_cb=None
) -> Tuple[List[dict], Optional[str]]:
    norm_link = normalize_group_link(flt.group_link or "")
    if not norm_link:
        return [], "Укажите корректную ссылку на группу."

    client, err = await ensure_session()
    if client is None:
        return [], err

    invite_match = re.search(r"t\.me/\+([A-Za-z0-9_-]+)", norm_link)
    try:
        if invite_match:
            try:
                updates = await asyncio.wait_for(
                    client(ImportChatInviteRequest(invite_match.group(1))),
                    timeout=REQUEST_TIMEOUT,
                )
                entity = updates.chats[0]
            except Exception:
                entity = await asyncio.wait_for(client.get_entity(norm_link), timeout=REQUEST_TIMEOUT)
        else:
            entity = await asyncio.wait_for(client.get_entity(norm_link), timeout=REQUEST_TIMEOUT)
            try:
                await asyncio.wait_for(client(JoinChannelRequest(entity)), timeout=REQUEST_TIMEOUT)
            except Exception:
                pass
    except Exception as e:
        return [], f"Не удалось открыть чат: {e}"

    if progress_cb:
        await progress_cb("collect", 0, MAX_PARTICIPANTS, 0)

    users_by_id: Dict[int, object] = {}

    try:
        async for p in client.iter_participants(entity, limit=MAX_PARTICIPANTS):
            if getattr(p, "bot", False) or getattr(p, "deleted", False):
                continue
            users_by_id[p.id] = p
            if progress_cb and len(users_by_id) % 100 == 0:
                await progress_cb("collect", len(users_by_id), MAX_PARTICIPANTS, 0)
    except ChatAdminRequiredError:
        pass
    except FloodWaitError as fw:
        if fw.seconds <= 15:
            await asyncio.sleep(fw.seconds + 1)
    except Exception:
        pass

    if len(users_by_id) < 200:
        try:
            async for m in client.iter_messages(entity, limit=HISTORY_FALLBACK_MESSAGES):
                if len(users_by_id) >= MAX_PARTICIPANTS:
                    break
                sender = getattr(m, "sender", None)
                if sender is None:
                    continue
                if getattr(sender, "bot", False) or getattr(sender, "deleted", False):
                    continue
                if hasattr(sender, "first_name"):
                    users_by_id[sender.id] = sender
        except Exception:
            pass

    candidates = []
    for _, p in users_by_id.items():
        is_prem = bool(getattr(p, "premium", False))
        if flt.premium_only is True and not is_prem:
            continue
        if flt.premium_only is False and is_prem:
            continue
        candidates.append((p, is_prem))

    total_p = len(candidates)
    if total_p == 0:
        return [], "Не удалось получить список участников (возможно, участники скрыты или чат пуст)."

    if progress_cb:
        await progress_cb("scan", 0, total_p, 0)

    found: List[dict] = []
    seen_owners: Set[int] = set()
    checked = 0
    lock = asyncio.Lock()
    sem = asyncio.Semaphore(SCAN_CONCURRENCY)

    async def worker(p, is_prem: bool) -> None:
        nonlocal checked
        async with sem:
            gifts = await _fetch_user_gifts_full(client, p.id)
            matched_gifts = [g for g in gifts if _matches_filter(g, flt)]
            full_name = (
                " ".join(filter(None, [getattr(p, "first_name", None), getattr(p, "last_name", None)])).strip()
                or "Без имени"
            )

            async with lock:
                checked += 1
                if matched_gifts and p.id not in seen_owners:
                    seen_owners.add(p.id)
                    best_gift = matched_gifts[0]
                    found.append(
                        {
                            "owner_id": p.id,
                            "username": getattr(p, "username", None),
                            "full_name": full_name,
                            "is_premium": is_prem,
                            **best_gift,
                        }
                    )
                if progress_cb and (checked % 25 == 0 or checked == total_p):
                    await progress_cb("scan", checked, total_p, len(found))

    await asyncio.gather(*(worker(p, pr) for p, pr in candidates))
    return found, None


def _render_tgs_to_gif(raw_bytes: bytes) -> Optional[bytes]:
    try:
        import lottie
        from lottie.exporters.gif import export_gif

        json_str = gzip.decompress(raw_bytes).decode("utf-8", errors="ignore")
        anim = lottie.parsers.tgs.parse_tgs_json(json_str)
        gif_buf = io.BytesIO()
        export_gif(anim, gif_buf, width=512, height=512, fps=30)
        data = gif_buf.getvalue()
        return data if data else None
    except Exception:
        return None


async def fetch_real_gift_animation(item: dict) -> Tuple[Optional[bytes], str]:
    cache_key = str(item.get("gift_uid") or "")
    if cache_key and cache_key in anim_cache:
        return anim_cache[cache_key]

    client, _ = await ensure_session()
    media_obj = item.get("media_obj")
    if client is None or media_obj is None:
        return None, ""

    try:
        raw_buf = io.BytesIO()
        await asyncio.wait_for(client.download_media(media_obj, file=raw_buf), timeout=REQUEST_TIMEOUT)
        raw_bytes = raw_buf.getvalue()
        if not raw_bytes:
            return None, ""

        if raw_bytes[:4] == b"\x1a\x45\xdf\xa3" or b"ftyp" in raw_bytes[:16]:
            res = (raw_bytes, "mp4")
            if cache_key:
                anim_cache[cache_key] = res
            return res

        if raw_bytes[:2] == b"\x1f\x8b":
            gif_data = await asyncio.to_thread(_render_tgs_to_gif, raw_bytes)
            if gif_data:
                res = (gif_data, "gif")
                if cache_key:
                    anim_cache[cache_key] = res
                return res
    except Exception:
        pass

    return None, ""


async def fetch_real_gift_image(item: dict) -> Optional[bytes]:
    cache_key = str(item.get("gift_uid") or "")
    if cache_key and cache_key in photo_cache:
        return photo_cache[cache_key]

    nft_url = item.get("nft_url") or ""
    if nft_url.startswith("http"):
        try:
            headers = {"User-Agent": "Mozilla/5.0"}
            timeout = aiohttp.ClientTimeout(total=8)
            async with aiohttp.ClientSession(timeout=timeout, headers=headers) as session:
                async with session.get(nft_url) as resp:
                    if resp.status == 200:
                        html = await resp.text()
                        m = re.search(
                            r'<meta[^>]+property=["\']og:image["\'][^>]+content=["\']([^"\']+)["\']',
                            html,
                            re.I,
                        )
                        if m:
                            img_url = unquote(m.group(1))
                            async with session.get(img_url) as r_img:
                                if r_img.status == 200:
                                    data = await r_img.read()
                                    if data:
                                        if cache_key:
                                            photo_cache[cache_key] = data
                                        return data
        except Exception:
            pass

    client, _ = await ensure_session()
    media_obj = item.get("media_obj")
    if client is not None and media_obj is not None:
        try:
            buf = io.BytesIO()
            await asyncio.wait_for(client.download_media(media_obj, file=buf, thumb=-1), timeout=REQUEST_TIMEOUT)
            data = buf.getvalue()
            if data:
                if cache_key:
                    photo_cache[cache_key] = data
                return data
        except Exception:
            pass

    return None


# ================= КЛАВИАТУРЫ =================
def main_menu_kb(user_id: int) -> InlineKeyboardMarkup:
    rows = [
        [
            InlineKeyboardButton(text="▸ Сканировать группу", callback_data="scan_start"),
            InlineKeyboardButton(text="◈ Профиль", callback_data="profile"),
        ],
        [
            InlineKeyboardButton(text="🔑 Ввести код активации", callback_data="enter_code"),
            InlineKeyboardButton(text="▪ Инфо", callback_data="info"),
        ],
    ]
    if user_id in ADMIN_IDS:
        rows.append(
            [
                InlineKeyboardButton(text="+ Создать код активации", callback_data="admin_create_code"),
                InlineKeyboardButton(text="↻ Статус сессии", callback_data="admin_check_session"),
            ]
        )
    return InlineKeyboardMarkup(inline_keyboard=rows)


def filter_setup_kb(flt: GroupFilter) -> InlineKeyboardMarkup:
    prem_txt = "Все" if flt.premium_only is None else ("Только Premium" if flt.premium_only else "Без Premium")
    stars_txt = (
        f"{flt.min_stars or 0}–{flt.max_stars if flt.max_stars is not None else '∞'} ★"
        if (flt.min_stars is not None or flt.max_stars is not None)
        else "Любая"
    )
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text=f"Группа: {flt.group_link or 'не задана'}", callback_data="set_group"),
            ],
            [
                InlineKeyboardButton(text=f"Коллекция: {flt.collection or 'Любая'}", callback_data="set_flt:collection"),
                InlineKeyboardButton(text=f"Модель: {flt.model or 'Любая'}", callback_data="set_flt:model"),
            ],
            [
                InlineKeyboardButton(text=f"Символ: {flt.symbol or 'Любой'}", callback_data="set_flt:symbol"),
                InlineKeyboardButton(text=f"Фон: {flt.backdrop or 'Любой'}", callback_data="set_flt:backdrop"),
            ],
            [
                InlineKeyboardButton(text=f"Звёзды: {stars_txt}", callback_data="set_flt:stars"),
                InlineKeyboardButton(text=f"Premium: {prem_txt}", callback_data="cycle_prem"),
            ],
            [
                InlineKeyboardButton(text="▸ Запустить сканирование", callback_data="run_group_scan"),
            ],
            [
                InlineKeyboardButton(text="‹ Назад", callback_data="back_main"),
            ],
        ]
    )


def profile_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="↻ Обнулить счётчик", callback_data="reset_viewed")],
            [InlineKeyboardButton(text="🔑 Ввести код активации", callback_data="enter_code")],
            [InlineKeyboardButton(text="‹ Назад", callback_data="back_main")],
        ]
    )


def expired_sub_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="🔑 Ввести код активации", callback_data="enter_code")],
            [InlineKeyboardButton(text="‹ В меню", callback_data="back_main")],
        ]
    )


def back_kb(target: str = "back_main") -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[[InlineKeyboardButton(text="‹ Назад", callback_data=target)]]
    )


def card_kb(item: dict, idx: int, total: int) -> InlineKeyboardMarkup:
    prev_idx = (idx - 1) % total
    next_idx = (idx + 1) % total

    chat_url = (
        f"https://t.me/{item['username']}"
        if item.get("username")
        else f"tg://openmessage?user_id={item['owner_id']}"
    )

    rows = [
        [InlineKeyboardButton(text="↗ Открыть чат с владельцем", url=chat_url)],
    ]
    if item.get("nft_url"):
        rows.append([InlineKeyboardButton(text="◈ Открыть подарок в Telegram", url=item["nft_url"])])

    rows.append(
        [
            InlineKeyboardButton(text="‹ Пред.", callback_data=f"card:{prev_idx}"),
            InlineKeyboardButton(text=f"{idx + 1} / {total}", callback_data="noop"),
            InlineKeyboardButton(text="След. ›", callback_data=f"card:{next_idx}"),
        ]
    )
    rows.append([InlineKeyboardButton(text="‹ В меню", callback_data="back_main")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


# ================= РОУТЕР И ХЕНДЛЕРЫ =================
router = Router()


def get_flt(uid: int) -> GroupFilter:
    if uid not in user_filters:
        user_filters[uid] = GroupFilter()
    return user_filters[uid]


def _fmt_attr(name: str, pct: Optional[float]) -> str:
    if pct is not None and pct > 0:
        return f"<b>{name}</b> ({pct:.1f}%)"
    return f"<b>{name}</b>"


def render_card_caption(item: dict, idx: int, total: int) -> str:
    uname = f"@{item['username']}" if item.get("username") else "не указан"
    prem = "Да" if item.get("is_premium") else "Нет"
    num_formatted = f"#{item['num']:,}".replace(",", " ") if item.get("num") else "—"
    supply_str = (
        f"{item['minted']:,} / {item['supply']:,}".replace(",", " ")
        if item.get("supply")
        else "—"
    )
    stars_str = f"~{item['price_stars']} ★" if item.get("price_stars") else "нет данных"

    return (
        f"<b>{item['title']} {num_formatted}</b>  •  <i>{idx + 1} / {total}</i>\n"
        f"────────────────────────────\n"
        f"▸ Владелец: <b>{item['full_name']}</b> ({uname})\n"
        f"▸ ID: <code>{item['owner_id']}</code>  •  Premium: <b>{prem}</b>\n"
        f"▸ Номер NFT: <code>{num_formatted}</code>\n"
        f"▸ Модель: {_fmt_attr(item['model'], item.get('model_pct'))}\n"
        f"▸ Символ: {_fmt_attr(item['symbol'], item.get('symbol_pct'))}\n"
        f"▸ Фон: {_fmt_attr(item['backdrop'], item.get('backdrop_pct'))}\n"
        f"▸ Тираж: <code>{supply_str}</code>\n"
        f"▸ Стоимость: <b>{stars_str}</b>"
    )


async def send_main_menu(bot: Bot, chat_id: int, uid: int) -> None:
    await cleanup_user_ui(bot, chat_id, uid)
    u = await get_user(uid)
    msg = await bot.send_message(
        chat_id=chat_id,
        text=(
            "<b>NFT GROUP SCANNER</b>\n"
            "────────────────────────────\n"
            f"▸ Подписка: <b>{format_sub_status(u)}</b>\n"
            f"▸ Акция: <b>{PROMO_DAYS} день = {PROMO_PRICE_STARS} ★</b>\n"
            f"▸ Просмотрено профилей: <b>{u['viewed_count']}</b>"
        ),
        parse_mode="HTML",
        reply_markup=main_menu_kb(uid),
    )
    track_ui_msg(uid, msg.message_id)


async def show_expired_message(bot: Bot, chat_id: int, uid: int) -> None:
    await cleanup_user_ui(bot, chat_id, uid)
    msg = await bot.send_message(
        chat_id=chat_id,
        text=EXPIRED_SUB_MESSAGE,
        reply_markup=expired_sub_kb(),
    )
    track_ui_msg(uid, msg.message_id)


@router.message(CommandStart())
async def cmd_start(message: Message, state: FSMContext, bot: Bot) -> None:
    await state.clear()
    await get_user(message.from_user.id, message.from_user.username)
    await safe_delete_msg(bot, message.chat.id, message.message_id)
    await send_main_menu(bot, message.chat.id, message.from_user.id)


@router.callback_query(F.data == "back_main")
async def cb_back_main(callback: CallbackQuery, state: FSMContext, bot: Bot) -> None:
    await safe_answer(callback)
    await state.clear()
    await send_main_menu(bot, callback.message.chat.id, callback.from_user.id)


@router.callback_query(F.data == "admin_create_code")
async def cb_admin_create_code(callback: CallbackQuery, bot: Bot) -> None:
    if callback.from_user.id not in ADMIN_IDS:
        await safe_answer(callback, "Доступ запрещён", show_alert=True)
        return
    await safe_answer(callback, "Код создан")
    code = await create_one_day_code(callback.from_user.id)
    await cleanup_user_ui(bot, callback.message.chat.id, callback.from_user.id)
    msg = await callback.message.answer(
        "<b>НОВЫЙ КОД АКТИВАЦИИ (1 ДЕНЬ)</b>\n"
        "────────────────────────────\n"
        f"▸ Код: <code>{code}</code>\n"
        "▸ Срок действия доступа: <b>1 день</b>\n"
        "▸ Лимит активаций: <b>1 человек</b>",
        parse_mode="HTML",
        reply_markup=back_kb("back_main"),
    )
    track_ui_msg(callback.from_user.id, msg.message_id)


@router.callback_query(F.data == "enter_code")
async def cb_enter_code(callback: CallbackQuery, state: FSMContext, bot: Bot) -> None:
    await safe_answer(callback)
    uid = callback.from_user.id
    await state.set_state(BotStates.waiting_activation_code)
    await cleanup_user_ui(bot, callback.message.chat.id, uid)
    msg = await callback.message.answer(
        "<b>ВВОД КОДА АКТИВАЦИИ</b>\n"
        "────────────────────────────\n"
        "Отправьте одноразовый код активации (выдаёт доступ на 1 день):",
        parse_mode="HTML",
        reply_markup=back_kb("back_main"),
    )
    track_ui_msg(uid, msg.message_id)


async def _process_code_input(message: Message, state: FSMContext, bot: Bot, raw_code: str) -> None:
    uid = message.from_user.id
    await safe_delete_msg(bot, message.chat.id, message.message_id)
    cleaned = raw_code.strip()
    if not cleaned:
        return

    try:
        ok, status_text, _ = await redeem_one_day_code(uid, message.from_user.username, cleaned)
    except Exception as e:
        print(f"[ERR] redeem_one_day_code failed for {uid}: {e}")
        ok, status_text = False, "Ошибка при проверке кода. Попробуйте ещё раз."

    await state.clear()
    await cleanup_user_ui(bot, message.chat.id, uid)

    prefix = "✓" if ok else "✕"
    msg = await message.answer(
        f"{prefix} <b>{status_text}</b>",
        parse_mode="HTML",
        reply_markup=main_menu_kb(uid),
    )
    track_ui_msg(uid, msg.message_id)


@router.message(BotStates.waiting_activation_code)
async def msg_activation_code(message: Message, state: FSMContext, bot: Bot) -> None:
    await _process_code_input(message, state, bot, message.text or "")


@router.message(F.text.regexp(CODE_PATTERN))
async def msg_direct_activation_code(message: Message, state: FSMContext, bot: Bot) -> None:
    await _process_code_input(message, state, bot, message.text or "")


@router.callback_query(F.data == "admin_check_session")
async def cb_admin_check_session(callback: CallbackQuery, bot: Bot) -> None:
    if callback.from_user.id not in ADMIN_IDS:
        await safe_answer(callback, "Доступ запрещён", show_alert=True)
        return
    await safe_answer(callback, "Проверяю сессию...")
    ok, status_txt = await check_session_status()
    await cleanup_user_ui(bot, callback.message.chat.id, callback.from_user.id)
    prefix = "✓" if ok else "✕"
    res_msg = await callback.message.answer(
        f"{prefix} {status_txt}",
        reply_markup=main_menu_kb(callback.from_user.id),
    )
    track_ui_msg(callback.from_user.id, res_msg.message_id)


@router.callback_query(F.data == "scan_start")
async def cb_scan_start(callback: CallbackQuery, bot: Bot) -> None:
    await safe_answer(callback)
    uid = callback.from_user.id
    u = await get_user(uid, callback.from_user.username)
    if not is_subscription_active(u):
        await show_expired_message(bot, callback.message.chat.id, uid)
        return

    flt = get_flt(uid)
    await cleanup_user_ui(bot, callback.message.chat.id, uid)
    msg = await callback.message.answer(
        "<b>СКАНИРОВАНИЕ ГРУППЫ</b>\n"
        "────────────────────────────\n"
        "Настройте параметры или укажите ссылку на группу:",
        parse_mode="HTML",
        reply_markup=filter_setup_kb(flt),
    )
    track_ui_msg(uid, msg.message_id)


@router.callback_query(F.data == "set_group")
async def cb_set_group(callback: CallbackQuery, state: FSMContext, bot: Bot) -> None:
    await safe_answer(callback)
    uid = callback.from_user.id
    await state.set_state(BotStates.waiting_group_link)
    await cleanup_user_ui(bot, callback.message.chat.id, uid)
    msg = await callback.message.answer(
        "<b>ССЫЛКА НА ГРУППУ</b>\n"
        "────────────────────────────\n"
        "Отправьте ссылку (<code>https://t.me/...</code> или <code>@username</code>):",
        parse_mode="HTML",
        reply_markup=back_kb("scan_start"),
    )
    track_ui_msg(uid, msg.message_id)


@router.message(BotStates.waiting_group_link)
async def msg_group_link(message: Message, state: FSMContext, bot: Bot) -> None:
    uid = message.from_user.id
    await safe_delete_msg(bot, message.chat.id, message.message_id)
    raw = (message.text or "").strip()
    norm = normalize_group_link(raw)
    if not norm:
        err_m = await message.answer("Некорректная ссылка. Укажите https://t.me/group или @group.")
        track_ui_msg(uid, err_m.message_id)
        return

    flt = get_flt(uid)
    flt.group_link = norm
    await state.clear()
    await cleanup_user_ui(bot, message.chat.id, uid)
    msg = await message.answer(
        "<b>СКАНИРОВАНИЕ ГРУППЫ</b>\n"
        "────────────────────────────\n"
        f"▸ Выбрана группа: <b>{norm}</b>",
        parse_mode="HTML",
        reply_markup=filter_setup_kb(flt),
    )
    track_ui_msg(uid, msg.message_id)


@router.callback_query(F.data == "cycle_prem")
async def cb_cycle_prem(callback: CallbackQuery) -> None:
    await safe_answer(callback)
    flt = get_flt(callback.from_user.id)
    order = [None, True, False]
    flt.premium_only = order[(order.index(flt.premium_only) + 1) % len(order)]
    try:
        await callback.message.edit_reply_markup(reply_markup=filter_setup_kb(flt))
    except Exception:
        pass


@router.callback_query(F.data.startswith("set_flt:"))
async def cb_set_flt(callback: CallbackQuery, state: FSMContext, bot: Bot) -> None:
    await safe_answer(callback)
    uid = callback.from_user.id
    field = callback.data.split(":", 1)[1]
    await state.update_data(flt_field=field)
    await state.set_state(BotStates.waiting_filter_value)
    await cleanup_user_ui(bot, callback.message.chat.id, uid)

    prompts = {
        "collection": "Введите название коллекции (или <code>-</code> для сброса):",
        "model": "Введите название модели (или <code>-</code> для сброса):",
        "symbol": "Введите название символа (или <code>-</code> для сброса):",
        "backdrop": "Введите название фона (или <code>-</code> для сброса):",
        "stars": "Введите диапазон звёзд, например <code>500-5000</code> (или <code>-</code> для сброса):",
    }
    msg = await callback.message.answer(
        prompts.get(field, "Введите значение (или <code>-</code> для сброса):"),
        parse_mode="HTML",
        reply_markup=back_kb("scan_start"),
    )
    track_ui_msg(uid, msg.message_id)


@router.message(BotStates.waiting_filter_value)
async def msg_filter_value(message: Message, state: FSMContext, bot: Bot) -> None:
    uid = message.from_user.id
    await safe_delete_msg(bot, message.chat.id, message.message_id)
    data = await state.get_data()
    field = data.get("flt_field")
    raw = (message.text or "").strip()
    flt = get_flt(uid)

    reset = raw in ("-", "сброс", "пусто")
    if field == "collection":
        flt.collection = None if reset else raw
    elif field == "model":
        flt.model = None if reset else raw
    elif field == "symbol":
        flt.symbol = None if reset else raw
    elif field == "backdrop":
        flt.backdrop = None if reset else raw
    elif field == "stars":
        if reset:
            flt.min_stars = None
            flt.max_stars = None
        else:
            nums = re.findall(r"\d+", raw)
            if len(nums) >= 2:
                flt.min_stars = int(nums[0])
                flt.max_stars = int(nums[1])
            elif len(nums) == 1:
                flt.min_stars = int(nums[0])
                flt.max_stars = None

    await state.clear()
    await cleanup_user_ui(bot, message.chat.id, uid)
    msg = await message.answer(
        "<b>СКАНИРОВАНИЕ ГРУППЫ</b>\n"
        "────────────────────────────\n"
        "Параметры обновлены:",
        parse_mode="HTML",
        reply_markup=filter_setup_kb(flt),
    )
    track_ui_msg(uid, msg.message_id)


async def _show_nft_card(bot: Bot, chat_id: int, uid: int, item: dict, idx: int, total: int) -> None:
    await cleanup_user_ui(bot, chat_id, uid)
    caption = render_card_caption(item, idx, total)
    kb = card_kb(item, idx, total)

    anim_bytes, ext = await fetch_real_gift_animation(item)
    if anim_bytes:
        anim_file = BufferedInputFile(anim_bytes, filename=f"nft_{item['owner_id']}_{idx + 1}.{ext}")
        msg = await bot.send_animation(
            chat_id=chat_id,
            animation=anim_file,
            caption=caption,
            parse_mode="HTML",
            reply_markup=kb,
        )
        track_ui_msg(uid, msg.message_id)
        return

    photo_bytes = await fetch_real_gift_image(item)
    if photo_bytes:
        photo = BufferedInputFile(photo_bytes, filename=f"nft_{item['owner_id']}_{idx + 1}.jpg")
        msg = await bot.send_photo(
            chat_id=chat_id,
            photo=photo,
            caption=caption,
            parse_mode="HTML",
            reply_markup=kb,
        )
        track_ui_msg(uid, msg.message_id)
        return

    if item.get("nft_url"):
        preview = LinkPreviewOptions(
            url=item["nft_url"],
            prefer_large_media=True,
            show_above_text=True,
        )
        msg = await bot.send_message(
            chat_id=chat_id,
            text=caption,
            parse_mode="HTML",
            link_preview_options=preview,
            reply_markup=kb,
        )
        track_ui_msg(uid, msg.message_id)
        return

    msg = await bot.send_message(
        chat_id=chat_id,
        text=caption,
        parse_mode="HTML",
        reply_markup=kb,
    )
    track_ui_msg(uid, msg.message_id)


@router.callback_query(F.data == "run_group_scan")
async def cb_run_group_scan(callback: CallbackQuery, state: FSMContext, bot: Bot) -> None:
    await safe_answer(callback)
    uid = callback.from_user.id
    u = await get_user(uid, callback.from_user.username)
    if not is_subscription_active(u):
        await state.clear()
        await show_expired_message(bot, callback.message.chat.id, uid)
        return

    flt = get_flt(uid)
    if not flt.group_link:
        await state.set_state(BotStates.waiting_group_link)
        await cleanup_user_ui(bot, callback.message.chat.id, uid)
        msg = await callback.message.answer(
            "Сначала укажите ссылку на группу (<code>https://t.me/...</code> или <code>@username</code>):",
            parse_mode="HTML",
            reply_markup=back_kb("scan_start"),
        )
        track_ui_msg(uid, msg.message_id)
        return

    await cleanup_user_ui(bot, callback.message.chat.id, uid)
    status_msg = await callback.message.answer(
        f"<b>СКАНИРОВАНИЕ ГРУППЫ</b>\n"
        f"────────────────────────────\n"
        f"▸ Цель: <b>{flt.group_link}</b>\n"
        f"▸ Сбор участников...",
        parse_mode="HTML",
    )

    async def on_progress(stage: str, checked: int, total_p: int, found_cnt: int) -> None:
        try:
            if stage == "collect":
                txt = (
                    f"<b>СКАНИРОВАНИЕ ГРУППЫ</b>\n"
                    f"────────────────────────────\n"
                    f"▸ Цель: <b>{flt.group_link}</b>\n"
                    f"▸ Собрано участников: <code>{checked} / {total_p}</code>"
                )
            else:
                txt = (
                    f"<b>СКАНИРОВАНИЕ ГРУППЫ</b>\n"
                    f"────────────────────────────\n"
                    f"▸ Цель: <b>{flt.group_link}</b>\n"
                    f"▸ Проверено: <code>{checked} / {total_p}</code>\n"
                    f"▸ Найдено владельцев NFT: <b>{found_cnt}</b>"
                )
            await status_msg.edit_text(txt, parse_mode="HTML")
        except Exception:
            pass

    try:
        found, err_msg = await scan_full_group(flt, progress_cb=on_progress)
    except Exception as e:
        await safe_delete_msg(bot, callback.message.chat.id, status_msg.message_id)
        m = await callback.message.answer(
            f"Ошибка сканирования: <code>{e}</code>",
            parse_mode="HTML",
            reply_markup=main_menu_kb(uid),
        )
        track_ui_msg(uid, m.message_id)
        return

    await safe_delete_msg(bot, callback.message.chat.id, status_msg.message_id)

    if not found:
        text_empty = err_msg or "В указанной группе владельцы NFT по заданным параметрам не найдены."
        m = await callback.message.answer(
            text_empty,
            parse_mode="HTML",
            reply_markup=filter_setup_kb(flt),
        )
        track_ui_msg(uid, m.message_id)
        return

    user_results[uid] = found
    await add_viewed(uid, 1)
    await _show_nft_card(bot, callback.message.chat.id, uid, found[0], 0, len(found))


@router.callback_query(F.data.startswith("card:"))
async def cb_card_nav(callback: CallbackQuery, bot: Bot) -> None:
    await safe_answer(callback)
    uid = callback.from_user.id
    u = await get_user(uid, callback.from_user.username)
    if not is_subscription_active(u):
        await show_expired_message(bot, callback.message.chat.id, uid)
        return

    items = user_results.get(uid, [])
    if not items:
        await send_main_menu(bot, callback.message.chat.id, uid)
        return
    idx = int(callback.data.split(":", 1)[1]) % len(items)
    await add_viewed(uid, 1)
    await _show_nft_card(bot, callback.message.chat.id, uid, items[idx], idx, len(items))


@router.callback_query(F.data == "profile")
async def cb_profile(callback: CallbackQuery, bot: Bot) -> None:
    await safe_answer(callback)
    uid = callback.from_user.id
    u = await get_user(uid, callback.from_user.username)
    uname = f"@{u['username']}" if u["username"] else "не указан"
    await cleanup_user_ui(bot, callback.message.chat.id, uid)
    msg = await callback.message.answer(
        "<b>ПРОФИЛЬ</b>\n"
        "────────────────────────────\n"
        f"▸ ID: <code>{u['user_id']}</code>\n"
        f"▸ Username: {uname}\n"
        f"▸ Подписка: <b>{format_sub_status(u)}</b>\n"
        f"▸ Акция: <b>{PROMO_DAYS} день = {PROMO_PRICE_STARS} ★</b>\n"
        f"▸ Просмотрено профилей: <b>{u['viewed_count']}</b>",
        parse_mode="HTML",
        reply_markup=profile_kb(),
    )
    track_ui_msg(uid, msg.message_id)


@router.callback_query(F.data == "reset_viewed")
async def cb_reset_viewed(callback: CallbackQuery, bot: Bot) -> None:
    await reset_viewed(callback.from_user.id)
    await safe_answer(callback, "Счётчик обнулён")
    await cb_profile(callback, bot)


@router.callback_query(F.data == "info")
async def cb_info(callback: CallbackQuery, bot: Bot) -> None:
    await safe_answer(callback)
    uid = callback.from_user.id
    await cleanup_user_ui(bot, callback.message.chat.id, uid)
    msg = await callback.message.answer(
        "<b>ИНФОРМАЦИЯ</b>\n"
        "────────────────────────────\n"
        "▸ <b>Сканирование группы</b> — проверяет участников указанной группы и показывает каждого владельца NFT без повторов.\n"
        f"▸ <b>Акция</b> — подписка на <b>{PROMO_DAYS} день</b> стоит <b>{PROMO_PRICE_STARS} звёзд</b>.\n"
        f"▸ <b>Покупка подписки</b> — свяжитесь с администратором: {ADMIN_CONTACT_URL}\n"
        "▸ <b>Коды активации</b> — одноразовый код выдаёт доступ ровно на <b>1 день</b>.",
        parse_mode="HTML",
        reply_markup=back_kb("back_main"),
    )
    track_ui_msg(uid, msg.message_id)


@router.callback_query(F.data == "noop")
async def cb_noop(callback: CallbackQuery) -> None:
    await safe_answer(callback)


async def start_keepalive_server() -> None:
    app = web.Application()
    app.router.add_get("/", lambda request: web.Response(text="OK"))
    runner = web.AppRunner(app)
    await runner.setup()
    port = int(os.environ.get("PORT", 8080))
    site = web.TCPSite(runner, "0.0.0.0", port)
    await site.start()


async def main() -> None:
    await init_db()
    await start_keepalive_server()
    bot = Bot(token=BOT_TOKEN)
    await bot.delete_webhook(drop_pending_updates=True)
    dp = Dispatcher()
    dp.include_router(router)
    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())

