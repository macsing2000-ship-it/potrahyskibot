import asyncio
import os
import json
import hmac
import random
import logging
import time
from contextvars import ContextVar
from pathlib import Path
from contextlib import contextmanager
from typing import Any

import httpx
import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from fastapi import FastAPI, Request, HTTPException
from fastapi.responses import JSONResponse
from star_battle_logic import rank_unique_entries
import mirror_platform

TENANT_SCHEMA = mirror_platform.tenant_schema
TENANT_TOKEN = mirror_platform.tenant_token
TENANT_OWNER_ID = mirror_platform.tenant_owner_id
TENANT_SLUG = mirror_platform.tenant_slug

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("potrahyskibot")

BOT_TOKEN = os.environ["BOT_TOKEN"].strip()
DATABASE_URL = os.environ["DATABASE_URL"].strip()
WEBHOOK_SECRET = os.environ["WEBHOOK_SECRET"].strip()
WEBHOOK_URL = (os.getenv("WEBHOOK_URL") or os.getenv("RENDER_EXTERNAL_URL") or "").strip().rstrip("/")
GROUP_CHAT_USERNAME = os.getenv("GROUP_CHAT_USERNAME", "RollVSchat").strip().lstrip("@").lower()
CHANNEL_USERNAME = os.getenv("CHANNEL_USERNAME", "RollVS").strip().lstrip("@").lower()
AD_BUTTON_URL = "https://t.me/StFlow_bot?start=_tgr_4CwjyisxNDky"
AD_BUTTON_TEXT = os.getenv("AD_BUTTON_TEXT", "Дешёвые звёзды")
ADMIN_IDS = {
    int(x.strip()) for x in os.getenv("ADMIN_IDS", "5258510791").split(",")
    if x.strip()
}
DEFAULT_WIN_CHANCE = float(os.getenv("WIN_CHANCE", "0.01"))
DEFAULT_DAILY_WIN_LIMIT = 5
BEAR_IMAGE = Path(__file__).with_name("bear.png")
HEART_IMAGE = Path(__file__).with_name("heart.jpg")
if not 0 <= DEFAULT_WIN_CHANCE <= 1:
    raise RuntimeError("WIN_CHANCE must be between 0 and 1")

API = f"https://api.telegram.org/bot{BOT_TOKEN}"
app = FastAPI(title="potrahyskibot")
star_battle_wakeup = asyncio.Event()
MIRROR_TIMER_TASKS = {}

def db_connect():
    conn = psycopg.connect(DATABASE_URL, row_factory=dict_row, connect_timeout=10)
    schema = TENANT_SCHEMA.get()
    if schema:
        if not schema.startswith('tenant_') or not schema[7:].isalnum():
            conn.close()
            raise RuntimeError('Invalid tenant schema')
        conn.execute('SET search_path TO ' + chr(34) + schema + chr(34))
    return conn

def init_db():
    with db_connect() as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS processed_updates (
                update_id BIGINT PRIMARY KEY,
                processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS wins (
                id BIGSERIAL PRIMARY KEY,
                telegram_user_id BIGINT NOT NULL,
                username TEXT,
                first_name TEXT,
                chat_id BIGINT NOT NULL,
                chat_title TEXT,
                message_id BIGINT NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending',
                is_test BOOLEAN NOT NULL DEFAULT FALSE,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """)
        conn.execute("""
            ALTER TABLE wins
            ADD COLUMN IF NOT EXISTS is_test BOOLEAN NOT NULL DEFAULT FALSE
        """)
        conn.execute("""
            ALTER TABLE wins
            ADD COLUMN IF NOT EXISTS prize_type TEXT NOT NULL DEFAULT 'bear'
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS bot_settings (
                key TEXT PRIMARY KEY,
                value JSONB NOT NULL,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS admin_sessions (
                admin_id BIGINT PRIMARY KEY,
                action TEXT NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS payment_support_sessions (
                user_id BIGINT PRIMARY KEY,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS star_battle_events (
                id BIGSERIAL PRIMARY KEY, chat_id BIGINT NOT NULL,
                status TEXT NOT NULL DEFAULT 'active', timer_seconds INTEGER NOT NULL,
                winners_count INTEGER NOT NULL, prize_label TEXT NOT NULL DEFAULT 'NFT',
                deadline_at TIMESTAMPTZ NOT NULL, start_message_id BIGINT,
                timer_message_id BIGINT, finish_message_id BIGINT,
                event_text TEXT NOT NULL DEFAULT '', created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), ended_at TIMESTAMPTZ
            )
        """)
        conn.execute("ALTER TABLE star_battle_events ADD COLUMN IF NOT EXISTS event_text TEXT NOT NULL DEFAULT ''")
        conn.execute("CREATE UNIQUE INDEX IF NOT EXISTS one_active_star_battle_per_chat ON star_battle_events(chat_id) WHERE status='active'")
        conn.execute("""
            CREATE TABLE IF NOT EXISTS star_battle_entries (
                id BIGSERIAL PRIMARY KEY,
                event_id BIGINT NOT NULL REFERENCES star_battle_events(id) ON DELETE CASCADE,
                telegram_user_id BIGINT NOT NULL, username TEXT, first_name TEXT,
                message_id BIGINT NOT NULL, paid_star_count INTEGER NOT NULL,
                status_message_id BIGINT,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), UNIQUE(event_id, message_id)
            )
        """)
        conn.execute("ALTER TABLE star_battle_entries ADD COLUMN IF NOT EXISTS status_message_id BIGINT")
        conn.execute("ALTER TABLE star_battle_entries ADD COLUMN IF NOT EXISTS status_bucket INTEGER")
        conn.execute("CREATE INDEX IF NOT EXISTS star_battle_entries_rank_idx ON star_battle_entries(event_id, created_at DESC, id DESC)")
        conn.execute("""
            CREATE TABLE IF NOT EXISTS raffle_activity (
                id BIGSERIAL PRIMARY KEY, telegram_user_id BIGINT NOT NULL,
                chat_id BIGINT NOT NULL, message_id BIGINT NOT NULL,
                normalized_text TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                UNIQUE(chat_id, message_id)
            )
        """)
        conn.execute("CREATE INDEX IF NOT EXISTS raffle_activity_user_time_idx ON raffle_activity(chat_id, telegram_user_id, created_at DESC)")

async def tg(method: str, payload: dict[str, Any]):
    api = 'https://api.telegram.org/bot' + TENANT_TOKEN.get() if TENANT_TOKEN.get() else API
    async with httpx.AsyncClient(timeout=20) as client:
        response = await client.post(f"{api}/{method}", json=payload)
        response.raise_for_status()
        data = response.json()
        if not data.get("ok"):
            raise RuntimeError(f"Telegram {method} failed: {data}")
        return data.get("result")

async def safe_tg(method: str, payload: dict[str, Any]):
    try:
        return await tg(method, payload)
    except Exception as exc:
        # Telegram HTTP errors can include the full bot API URL, which contains the token.
        log.warning("Telegram API call failed: %s (%s)", method, type(exc).__name__)
        return None

def is_admin(user_id: int) -> bool:
    owner_id = TENANT_OWNER_ID.get()
    return user_id == owner_id if owner_id is not None else user_id in ADMIN_IDS

async def send_admins(text: str, keyboard=None):
    tenant_owner = TENANT_OWNER_ID.get()
    recipients = [tenant_owner] if tenant_owner is not None else list(ADMIN_IDS)
    for admin_id in recipients:
        payload = {"chat_id": admin_id, "text": text}
        if keyboard:
            payload["reply_markup"] = keyboard
        await safe_tg("sendMessage", payload)


async def send_prize_photo(chat_id: int, image_path: Path, filename: str, fallback_emoji: str,
                           caption: str = "", caption_entities=None, keyboard=None, reply_to_message_id=None):
    """Send a bundled prize image while preserving Telegram formatting and inline buttons."""
    if not image_path.exists():
        log.error("Prize image is missing: %s", image_path)
        fallback = {"chat_id": chat_id, "text": caption or fallback_emoji}
        if caption_entities:
            fallback["entities"] = caption_entities
        if keyboard:
            fallback["reply_markup"] = keyboard
        if reply_to_message_id:
            fallback["reply_parameters"] = {"message_id": reply_to_message_id}
        return await safe_tg("sendMessage", fallback)

    data = {"chat_id": str(chat_id)}
    if caption and len(caption) <= 1024:
        data["caption"] = caption
        if caption_entities:
            data["caption_entities"] = json.dumps(caption_entities, ensure_ascii=False)
    if keyboard:
        data["reply_markup"] = json.dumps(keyboard, ensure_ascii=False)
    if reply_to_message_id:
        data["reply_parameters"] = json.dumps({"message_id": reply_to_message_id})

    try:
        async with httpx.AsyncClient(timeout=30) as client:
            photo_api = "https://api.telegram.org/bot" + TENANT_TOKEN.get() if TENANT_TOKEN.get() else API
            with image_path.open("rb") as image_file:
                response = await client.post(
                    f"{photo_api}/sendPhoto",
                    data=data,
                    files={"photo": (filename, image_file, "image/jpeg" if image_path.suffix.lower() in (".jpg", ".jpeg") else "image/png")},
                )
            try:
                result = response.json()
            except Exception:
                result = {"description": response.text[:1000]}
            if response.status_code >= 400 or not result.get("ok"):
                raise RuntimeError(f"Telegram sendPhoto failed ({response.status_code}): {result}")
        photo_message = result.get("result")
        if caption and len(caption) > 1024:
            payload = {"chat_id": chat_id, "text": caption}
            if caption_entities:
                payload["entities"] = caption_entities
            # The inline keyboard is already attached to the photo above.
            # Keep it there only once; this text is a continuation for long captions.
            if photo_message and photo_message.get("message_id"):
                payload["reply_parameters"] = {"message_id": photo_message["message_id"]}
            elif reply_to_message_id:
                payload["reply_parameters"] = {"message_id": reply_to_message_id}
            await safe_tg("sendMessage", payload)
        # Return the photo message: callers use its ID to pin the actual prize image.
        return photo_message
    except Exception as exc:
        if TENANT_TOKEN.get():
            # Never expose a tenant bot token through HTTP exception URLs or tracebacks.
            log.error("Mirror prize image failed: bot=%s chat=%s (%s)",
                      TENANT_SLUG.get(), chat_id, type(exc).__name__)
            await send_admins(
                f"⚠️ Не удалось отправить изображение приза в чат {chat_id}. "
                "Проверь права бота и доступность Telegram."
            )
        else:
            log.exception("Could not send prize image %s to chat %s", filename, chat_id)
            await send_admins(
                f"⚠️ Telegram не принял изображение приза {filename} для чата {chat_id}. "
                f"Причина: {str(exc)[:500]}"
            )
        fallback = {"chat_id": chat_id, "text": caption or fallback_emoji}
        if caption_entities:
            fallback["entities"] = caption_entities
        if keyboard:
            fallback["reply_markup"] = keyboard
        if reply_to_message_id:
            fallback["reply_parameters"] = {"message_id": reply_to_message_id}
        return await safe_tg("sendMessage", fallback)


async def send_bear_photo(chat_id: int, caption: str = "", caption_entities=None, keyboard=None, reply_to_message_id=None):
    return await send_prize_photo(
        chat_id, BEAR_IMAGE, "bear.png", "🧸",
        caption, caption_entities, keyboard, reply_to_message_id
    )


async def send_heart_photo(chat_id: int, caption: str = "", caption_entities=None, keyboard=None, reply_to_message_id=None):
    return await send_prize_photo(
        chat_id, HEART_IMAGE, "heart.jpg", "💝",
        caption, caption_entities, keyboard, reply_to_message_id
    )


async def send_prize_message(chat_id: int, prize_type: str, caption: str = "", caption_entities=None,
                             keyboard=None, reply_to_message_id=None):
    """Send the matching Teddy Bear or Heart artwork with the winner announcement."""
    sender = send_heart_photo if prize_type == "heart" else send_bear_photo
    return await sender(chat_id, caption, caption_entities, keyboard, reply_to_message_id)


async def run_admin_test_win(message: dict):
    """Run a clearly marked, non-redeemable test through the real prize-message flow."""
    admin = message.get("from") or {}
    admin_id = int(admin.get("id", 0))
    command_chat_id = int((message.get("chat") or {}).get("id", 0))
    if not is_admin(admin_id):
        return

    if TENANT_SCHEMA.get():
        with db_connect() as conn:
            linked = conn.execute("SELECT chat_id FROM tenant_chat LIMIT 1").fetchone()
        group_id = int(linked["chat_id"]) if linked else None
    else:
        saved_chat = get_setting("group_chat_id") or {}
        group_id = int(saved_chat.get("id", 0)) if saved_chat.get("id") else None

    if not group_id:
        await safe_tg("sendMessage", {
            "chat_id": command_chat_id,
            "text": "⚠️ Не нашёл подключённый чат. Сначала убедись, что бот видит сообщения в группе, затем повтори /testwin."
        })
        return

    chat_info = await safe_tg("getChat", {"chat_id": group_id}) or {}
    chat_title = chat_info.get("title") or chat_info.get("username") or str(group_id)
    prize_type = random.choice(("bear", "heart"))
    display = user_label(admin)
    with db_connect() as conn:
        row = conn.execute("""
            INSERT INTO wins
                (telegram_user_id, username, first_name, chat_id, chat_title, message_id, is_test, prize_type)
            VALUES (%s, %s, %s, %s, %s, 0, TRUE, %s)
            RETURNING id
        """, (admin_id, admin.get("username"), admin.get("first_name"),
              group_id, chat_title, prize_type)).fetchone()
        win_id = int(row["id"])

    custom = get_custom_win_message()
    if custom:
        announcement, entities = prepare_custom_win_message(custom, admin, prize_type)
        test_prefix = "🧪 ТЕСТОВАЯ ПОБЕДА\\n"
        prefix_units = len(test_prefix.encode("utf-16-le")) // 2
        announcement = test_prefix + announcement
        entities = [
            {**entity, "offset": int(entity.get("offset", 0)) + prefix_units}
            for entity in entities
        ]
        entities = add_selected_custom_emoji_entities(
            announcement, entities,
            {
                "🎉": "5208541126583136130",
                "🧸": "5280598054901145762" if prize_type == "bear" else "5283228279988309088",
                "💝": "5283228279988309088",
                "⭐": "5388742170318499884",
            },
        )
    else:
        prize_line = "Тебе выпал Мишка 🧸!" if prize_type == "bear" else "Тебе выпало Сердце 💝!"
        announcement = (
            f"🧪 ТЕСТОВАЯ ПОБЕДА\n🎉 Поздравляем, {display}!\n"
            f"{prize_line} Это проверка бота — реальный подарок не выдаётся."
        )
        entities = add_selected_custom_emoji_entities(
            announcement, [],
            {"🎉": "5208541126583136130", "🧸": "5280598054901145762",
             "💝": "5283228279988309088"},
        )

    winner_message = await send_prize_message(
        group_id, prize_type, announcement, entities,
        keyboard={"inline_keyboard": [[{"text": AD_BUTTON_TEXT, "url": AD_BUTTON_URL, "style": "success", "icon_custom_emoji_id": "5388742170318499884"}]]}
    )
    group_photo_ok = bool(winner_message and winner_message.get("photo"))
    if group_photo_ok and winner_message.get("message_id"):
        await pin_chat_message(group_id, int(winner_message["message_id"]))

    keyboard = {"inline_keyboard": [[
        {"text": "✅ Одобрить", "callback_data": f"win:approve:{win_id}"},
        {"text": "❌ Отклонить", "callback_data": f"win:reject:{win_id}"}
    ]]}
    admin_caption = (
        "🧪 ТЕСТОВАЯ ЗАЯВКА — РЕАЛЬНЫЙ ПОДАРОК НЕ ВЫДАЁТСЯ\n"
        f"Заявка №{win_id}\nПриз: {prize_name(prize_type)} {prize_emoji(prize_type)}\n"
        f"Победитель: {display}\nЧат: {chat_title}\nСтатус: ожидает решения"
    )
    admin_entities = add_selected_custom_emoji_entities(
        admin_caption, [],
        {"🧸": "5280598054901145762", "💝": "5283228279988309088"}
    )
    recipients = [TENANT_OWNER_ID.get()] if TENANT_OWNER_ID.get() is not None else list(ADMIN_IDS)
    admin_photo_ok = True
    for recipient in recipients:
        notice = await send_prize_message(
            int(recipient), prize_type, admin_caption, admin_entities, keyboard=keyboard
        )
        admin_photo_ok = admin_photo_ok and bool(notice and notice.get("photo"))

    result_lines = [
        f"🧪 Тестовая заявка №{win_id} создана.",
        f"Победное фото в группе: {'отправлено' if group_photo_ok else 'НЕ ПОЛУЧЕНО'}",
        f"Фото заявки администратору: {'отправлено' if admin_photo_ok else 'НЕ ПОЛУЧЕНО'}",
        "Проверь кнопки одобрения/отклонения. Одобрение тестовой заявки не выдаёт подарок."
    ]
    if not group_photo_ok or not admin_photo_ok:
        result_lines.append("⚠️ Telegram не вернул фотографию в одном из сообщений. Проверь журнал Render.")
    await safe_tg("sendMessage", {"chat_id": command_chat_id, "text": "\n".join(result_lines)})


async def send_custom_emoji_pack_previews(chat_id: int):
    """Send numbered previews of the supplied Premium Emoji packs to the main bot admin."""
    pack_names = (
        "gifts_emoji_by_gifts_changes_bot",
        "CrayonsEmoji",
        "AttractiveEmoji",
    )
    for pack_name in pack_names:
        sticker_set = await safe_tg("getStickerSet", {"name": pack_name})
        if not sticker_set:
            await safe_tg("sendMessage", {
                "chat_id": chat_id,
                "text": f"Не удалось получить набор {pack_name}. Проверь ссылку/название набора."
            })
            continue

        stickers = [
            sticker for sticker in sticker_set.get("stickers", [])
            if sticker.get("type") == "custom_emoji" and sticker.get("custom_emoji_id")
        ]
        if not stickers:
            await safe_tg("sendMessage", {
                "chat_id": chat_id,
                "text": f"В наборе {pack_name} не найдены Premium Emoji."
            })
            continue

        # Keep each message short and attach one custom_emoji entity to each numbered marker.
        for start in range(0, len(stickers), 24):
            chunk = stickers[start:start + 24]
            text_value = f"Набор: {sticker_set.get('title') or pack_name}\n"
            entities = []
            for index, sticker in enumerate(chunk, start=start + 1):
                prefix = f"{index:02d} "
                marker = "⭐"
                fallback = sticker.get("emoji") or ""
                offset = len((text_value + prefix).encode("utf-16-le")) // 2
                emoji_id = sticker["custom_emoji_id"]
                text_value += prefix + marker + f"  ID: {emoji_id}" + (f"  {fallback}" if fallback else "") + "\n"
                entities.append({
                    "type": "custom_emoji",
                    "offset": offset,
                    "length": 1,
                    "custom_emoji_id": sticker["custom_emoji_id"],
                })
            await safe_tg("sendMessage", {
                "chat_id": chat_id,
                "text": text_value,
                "entities": entities,
            })


def replace_text_preserving_entities(text_value: str, entities: list, old: str, new: str):
    """Replace text while keeping Telegram UTF-16 entity offsets aligned."""
    result = [dict(item) for item in (entities or [])]
    search_from = 0
    while True:
        position = text_value.find(old, search_from)
        if position < 0:
            break
        start_units = len(text_value[:position].encode("utf-16-le")) // 2
        old_units = len(old.encode("utf-16-le")) // 2
        delta = len(new.encode("utf-16-le")) // 2 - old_units
        for entity in result:
            start = int(entity.get("offset", 0))
            end = start + int(entity.get("length", 0))
            if start >= start_units + old_units:
                entity["offset"] = start + delta
            elif start < start_units + old_units and end > start_units:
                entity["length"] = max(0, int(entity.get("length", 0)) + delta)
        text_value = text_value[:position] + new + text_value[position + len(old):]
        search_from = position + len(new)
    return text_value, result


def prepare_custom_win_message(custom: dict, user: dict, prize_type: str):
    text_value, entities = personalize_win_message(custom, user)

    # The StFlow promotion is now a real inline button. Remove the old
    # manually typed "⭐ дешёвые звёзды — тут" line from saved templates.
    for line in text_value.splitlines():
        if "дешёвые звёзды" in line.casefold():
            text_value, entities = replace_text_preserving_entities(
                text_value, entities, line, ""
            )
    # Collapse excess blank lines created when the legacy promo line is removed.
    while "\n\n\n" in text_value:
        text_value, entities = replace_text_preserving_entities(
            text_value, entities, "\n\n\n", "\n\n"
        )
    entities = [item for item in entities if int(item.get("length", 0)) > 0]

    if prize_type == "heart":
        for old, new in (
            ("Тебе выпал Мишка", "Тебе выпало Сердце"),
            ("Тебе выпала Мишка", "Тебе выпало Сердце"),
            ("Мишкой", "Сердцем"),
            ("Мишке", "Сердцу"),
            ("Мишку", "Сердце"),
            ("Мишка", "Сердце"),
            ("🧸", "💝"),
        ):
            text_value, entities = replace_text_preserving_entities(text_value, entities, old, new)
        for entity in entities:
            if entity.get("type") == "custom_emoji" and entity.get("custom_emoji_id") == "5280598054901145762":
                entity["custom_emoji_id"] = "5283228279988309088"
    return text_value, entities


def prize_name(prize_type: str, case: str = "accusative") -> str:
    if prize_type == "heart":
        return {"nominative": "Сердце", "accusative": "Сердце", "genitive": "Сердца"}.get(case, "Сердце")
    return {"nominative": "Мишка", "accusative": "Мишку", "genitive": "Мишки"}.get(case, "Мишку")


def prize_emoji(prize_type: str) -> str:
    return "💝" if prize_type == "heart" else "🧸"


def get_custom_win_message():
    with db_connect() as conn:
        row = conn.execute("SELECT value FROM bot_settings WHERE key='win_message'").fetchone()
    return row["value"] if row else None


def save_custom_win_message(message: dict):
    text_value = message.get("text") or message.get("caption") or ""
    entities = message.get("entities") or message.get("caption_entities") or []
    if not text_value.strip():
        return False
    value = {"text": text_value, "entities": entities}
    with db_connect() as conn:
        conn.execute("""
            INSERT INTO bot_settings(key, value, updated_at)
            VALUES ('win_message', %s, NOW())
            ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value, updated_at=NOW()
        """, (Jsonb(value),))
    return True

def get_setting(key: str):
    with db_connect() as conn:
        row = conn.execute("SELECT value FROM bot_settings WHERE key=%s", (key,)).fetchone()
    return row["value"] if row else None


def save_setting(key: str, value: dict):
    with db_connect() as conn:
        conn.execute("""
            INSERT INTO bot_settings(key, value, updated_at) VALUES (%s, %s, NOW())
            ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value, updated_at=NOW()
        """, (key, Jsonb(value)))


def get_win_chance() -> float:
    setting = get_setting("win_chance")
    try:
        value = float(setting.get("percent")) / 100 if setting else DEFAULT_WIN_CHANCE
    except (TypeError, ValueError, AttributeError):
        value = DEFAULT_WIN_CHANCE
    return min(1.0, max(0.0, value))


def get_daily_win_limit() -> int:
    setting = get_setting("daily_win_limit")
    try:
        value = int(setting.get("limit", DEFAULT_DAILY_WIN_LIMIT)) if setting else DEFAULT_DAILY_WIN_LIMIT
    except (TypeError, ValueError, AttributeError):
        value = DEFAULT_DAILY_WIN_LIMIT
    return max(1, value)


def daily_real_wins_count(conn) -> int:
    # The daily counter resets at 00:00 UTC, independent of the database server timezone.
    row = conn.execute("""
        SELECT COUNT(*) AS n FROM wins
        WHERE is_test=FALSE
          AND created_at >= ((NOW() AT TIME ZONE 'UTC')::date::timestamp AT TIME ZONE 'UTC')
          AND created_at < (((NOW() AT TIME ZONE 'UTC')::date + 1)::timestamp AT TIME ZONE 'UTC')
    """).fetchone()
    return int(row["n"])


def add_selected_custom_emoji_entities(text_value: str, entities: list, emoji_ids: dict):
    """Attach the selected Premium Emoji IDs to matching fallback emoji without disturbing saved formatting."""
    result = [dict(item) for item in (entities or [])]
    existing_custom_offsets = {
        int(item.get("offset", -1))
        for item in result
        if item.get("type") == "custom_emoji"
    }
    for emoji, emoji_id in emoji_ids.items():
        search_from = 0
        while True:
            position = text_value.find(emoji, search_from)
            if position < 0:
                break
            offset = len(text_value[:position].encode("utf-16-le")) // 2
            if offset not in existing_custom_offsets:
                result.append({
                    "type": "custom_emoji",
                    "offset": offset,
                    "length": len(emoji.encode("utf-16-le")) // 2,
                    "custom_emoji_id": emoji_id,
                })
                existing_custom_offsets.add(offset)
            search_from = position + len(emoji)
    return result


def personalize_win_message(custom: dict, user: dict):
    """Replace @username in the saved text while keeping Telegram entity offsets aligned."""
    text_value = custom.get("text", "")
    username = user.get("username")
    replacement = f"@{username}" if username else (user.get("first_name") or "Победитель")
    token = "@username"
    entities = [dict(item) for item in (custom.get("entities") or [])]
    search_from = 0
    while token in text_value:
        position = text_value.find(token, search_from)
        # Telegram entity offsets are measured in UTF-16 code units, not Python characters.
        position_units = len(text_value[:position].encode("utf-16-le")) // 2
        token_units = len(token)
        delta = len(replacement.encode("utf-16-le")) // 2 - token_units
        text_value = text_value[:position] + replacement + text_value[position + len(token):]
        for entity in entities:
            start = int(entity.get("offset", 0))
            end = start + int(entity.get("length", 0))
            if start >= position_units + token_units:
                entity["offset"] = start + delta
            elif start < position_units + token_units and end >= position_units + token_units:
                entity["length"] = int(entity.get("length", 0)) + delta
        search_from = position + len(replacement)
    return text_value, entities


async def send_ad_comment(message: dict):
    """Reply to Telegram's automatic channel-post forward in its linked discussion group."""
    sender_chat = message.get("sender_chat") or {}
    if not message.get("is_automatic_forward"):
        return False
    if (sender_chat.get("username") or "").lower() != CHANNEL_USERNAME:
        return False
    ad = get_setting("ad_message")
    if not ad or not ad.get("text", "").strip():
        log.info("Channel post detected, but ad text is not configured")
        return True
    keyboard = {"inline_keyboard": [[{"text": AD_BUTTON_TEXT, "url": AD_BUTTON_URL, "style": "success", "icon_custom_emoji_id": "5388742170318499884"}]]}
    payload = {
        "chat_id": message["chat"]["id"],
        "text": ad.get("text", ""),
        "reply_markup": keyboard,
        "reply_parameters": {"message_id": message["message_id"]}
    }
    if ad.get("entities"):
        payload["entities"] = ad["entities"]
    await safe_tg("sendMessage", payload)
    return True


def user_label(user: dict) -> str:
    name = " ".join(x for x in [user.get("first_name"), user.get("last_name")] if x)
    username = f"@{user['username']}" if user.get("username") else "без username"
    return f"{name or 'Пользователь'} ({username}), ID: {user.get('id')}"



def get_group_chat_id():
    setting = get_setting("group_chat_id")
    try:
        if setting and setting.get("id"):
            return int(setting["id"])
    except (TypeError, ValueError, AttributeError):
        pass
    with db_connect() as conn:
        row = conn.execute("SELECT chat_id FROM wins ORDER BY id DESC LIMIT 1").fetchone()
    return int(row["chat_id"]) if row else None


async def resolve_public_chat_id(username: str):
    chat = await safe_tg("getChat", {"chat_id": f"@{username}"})
    return int(chat["id"]) if chat and chat.get("id") else None


def get_star_battle_config():
    timer, winners, prize = (
        get_setting("star_battle_timer"),
        get_setting("star_battle_winners"),
        get_setting("star_battle_prize")
    )
    try:
        seconds = int(timer.get("seconds", 90)) if timer else 90
    except (TypeError, ValueError, AttributeError):
        seconds = 90
    try:
        count = int(winners.get("count", 1)) if winners else 1
    except (TypeError, ValueError, AttributeError):
        count = 1
    return {
        "timer_seconds": min(840, max(15, seconds)),
        "winners_count": min(10, max(1, count)),
        "prize_label": str((prize.get("label") if prize else "NFT (ссылка на него)\nАлмаз") or "NFT (ссылка на него)\nАлмаз")[:160]
    }


def antispam_is_enabled():
    setting = get_setting("antispam_enabled")
    return bool(setting.get("enabled", True)) if setting else True


def allow_raffle_message(message: dict) -> bool:
    """Limit counted raffle messages to 5 per rolling 10 minutes and block consecutive duplicates."""
    if not antispam_is_enabled():
        return True
    user, chat = message.get("from") or {}, message.get("chat") or {}
    normalized = " ".join((message.get("text") or message.get("caption") or "").casefold().split())
    if not normalized:
        return False
    user_id, chat_id, message_id = int(user["id"]), int(chat["id"]), int(message["message_id"])
    with db_connect() as conn:
        conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 735192847))", (f"{chat_id}:{user_id}",))
        previous = conn.execute("""
            SELECT normalized_text, created_at FROM raffle_activity
            WHERE chat_id=%s AND telegram_user_id=%s
            ORDER BY created_at DESC, id DESC LIMIT 1
        """, (chat_id, user_id)).fetchone()
        if previous and previous["normalized_text"] == normalized:
            return False
        count = conn.execute("""
            SELECT COUNT(*) AS n FROM raffle_activity
            WHERE chat_id=%s AND telegram_user_id=%s
              AND created_at >= NOW() - INTERVAL '10 minutes'
        """, (chat_id, user_id)).fetchone()["n"]
        if int(count) >= 5:
            return False
        conn.execute("""
            INSERT INTO raffle_activity(telegram_user_id, chat_id, message_id, normalized_text)
            VALUES (%s, %s, %s, %s) ON CONFLICT (chat_id, message_id) DO NOTHING
        """, (user_id, chat_id, message_id, normalized))
        if message_id % 200 == 0:
            conn.execute("DELETE FROM raffle_activity WHERE created_at < NOW() - INTERVAL '2 days'")
    return True


async def pin_chat_message(chat_id: int, message_id: int):
    """Pin the exact announcement and report failures instead of silently ignoring them."""
    result = await safe_tg("pinChatMessage", {
        "chat_id": chat_id, "message_id": message_id, "disable_notification": True
    })
    if result is not None:
        return True
    await send_admins(
        f"⚠️ Не удалось закрепить сообщение о победе. Чат ID: {chat_id}, "
        f"сообщение ID: {message_id}. Проверь, что бот администратор и имеет право "
        "«Закреплять сообщения»."
    )
    return False


async def start_star_battle(chat_id: int | None = None):
    chat_id = int(chat_id or get_group_chat_id() or 0)
    if not chat_id:
        return False, "Не удалось определить чат для запуска гонки."
    cfg = get_star_battle_config()
    announcement = get_setting("star_battle_event_text") or {}
    event_text = str(announcement.get("text") or "").strip()
    event_entities = announcement.get("entities") or []
    if not event_text:
        return False, "Сначала задай текст объявления кнопкой «Изменить текст объявления»."
    bot_info = await safe_tg("getMe", {})
    if not bot_info:
        return False, "Не удалось проверить права бота в группе."
    member = await safe_tg("getChatMember", {"chat_id": chat_id, "user_id": bot_info["id"]})
    if not member or member.get("status") != "administrator" or not member.get("can_pin_messages"):
        return False, f"Для запуска «Гонки» сделай бота администратором в чате {chat_id} и выдай право закреплять сообщения."
    try:
        with db_connect() as conn:
            conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 735192848))", (str(chat_id),))
            active = conn.execute(
                "SELECT id FROM star_battle_events WHERE chat_id=%s AND status='active' FOR UPDATE",
                (chat_id,)
            ).fetchone()
            if active:
                return False, "Ивент уже запущен."
            row = conn.execute("""
                INSERT INTO star_battle_events(chat_id, timer_seconds, winners_count, prize_label, event_text, deadline_at)
                VALUES (%s, %s, %s, %s, %s, NOW() + (%s * INTERVAL '1 second')) RETURNING id
            """, (chat_id, cfg["timer_seconds"], cfg["winners_count"], cfg["prize_label"], event_text, cfg["timer_seconds"])).fetchone()
            event_id = int(row["id"])
    except Exception:
        log.exception("Could not create STAR BATTLE event")
        return False, "Не удалось создать ивент. Проверь подключение к базе."

    start_payload = {"chat_id": chat_id, "text": event_text}
    if event_entities:
        start_payload["entities"] = event_entities
    start = await safe_tg("sendMessage", start_payload)
    if not start:
        with db_connect() as conn:
            conn.execute("UPDATE star_battle_events SET status='cancelled', ended_at=NOW() WHERE id=%s", (event_id,))
        return False, "Не удалось отправить стартовое сообщение. Проверь права бота."
    await pin_chat_message(chat_id, int(start["message_id"]))
    with db_connect() as conn:
        conn.execute("UPDATE star_battle_events SET start_message_id=%s WHERE id=%s",
                     (start["message_id"], event_id))
    star_battle_wakeup.set()
    return True, "Гонка запущена в группе!"


async def process_star_battle_message(message: dict, paid_stars: int):
    chat, user = message.get('chat') or {}, message.get('from') or {}
    chat_id = int(chat['id'])
    expired_id = None
    previous_status_message_id = None
    previous_user_id = None
    with db_connect() as conn:
        conn.execute('SELECT pg_advisory_xact_lock(hashtextextended(%s, 735192848))', (str(chat_id),))
        event = conn.execute('SELECT * FROM star_battle_events WHERE chat_id=%s AND status=\'active\' ORDER BY id DESC LIMIT 1 FOR UPDATE', (chat_id,)).fetchone()
        if not event:
            return
        expired = conn.execute('SELECT deadline_at <= NOW() AS v FROM star_battle_events WHERE id=%s', (event['id'],)).fetchone()['v']
        if expired:
            expired_id = int(event['id'])
        else:
            previous = conn.execute('SELECT telegram_user_id, status_message_id FROM star_battle_entries WHERE event_id=%s ORDER BY created_at DESC, id DESC LIMIT 1', (event['id'],)).fetchone()
            if previous:
                previous_user_id = int(previous['telegram_user_id'])
                previous_status_message_id = previous['status_message_id']
            inserted = conn.execute('INSERT INTO star_battle_entries(event_id, telegram_user_id, username, first_name, message_id, paid_star_count) VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT (event_id, message_id) DO NOTHING RETURNING id', (event['id'], user['id'], user.get('username'), user.get('first_name'), message['message_id'], paid_stars)).fetchone()
            if not inserted:
                return
            conn.execute('UPDATE star_battle_events SET deadline_at=NOW() + (timer_seconds * INTERVAL \'1 second\') WHERE id=%s', (event['id'],))
    if expired_id:
        await finalize_star_battle(expired_id)
        return
    if previous_status_message_id:
        previous_text = ('❌ Ты потерял лидерство. Тебя перебили!' if previous_user_id != int(user['id']) else '⏱ Ты обновил лидерство новым сообщением. Следи за таймером под последним сообщением.')
        await safe_tg('editMessageText', {'chat_id': chat_id, 'message_id': previous_status_message_id, 'text': previous_text})
    seconds = get_star_battle_config()['timer_seconds']
    status = await safe_tg('sendMessage', {'chat_id': chat_id, 'reply_parameters': {'message_id': message['message_id']}, 'text': f'⚡ Ты лидер! До конца таймера: {seconds // 60}:{seconds % 60:02d}'})
    if status:
        with db_connect() as conn:
            conn.execute('UPDATE star_battle_entries SET status_message_id=%s, status_bucket=%s WHERE event_id=%s AND message_id=%s',
                         (status['message_id'], (seconds + 9) // 10, event['id'], message['message_id']))
    star_battle_wakeup.set()


async def finalize_star_battle(event_id: int, force: bool = False):
    with db_connect() as conn:
        event_chat = conn.execute("SELECT chat_id FROM star_battle_events WHERE id=%s", (event_id,)).fetchone()
        if not event_chat:
            return False
        conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 735192848))", (str(event_chat["chat_id"]),))
        event = conn.execute("SELECT * FROM star_battle_events WHERE id=%s FOR UPDATE", (event_id,)).fetchone()
        if not event or event["status"] != "active":
            return False
        if not force:
            expired = conn.execute("SELECT deadline_at <= NOW() AS v FROM star_battle_events WHERE id=%s",
                                   (event_id,)).fetchone()["v"]
            if not expired:
                return False
        conn.execute("UPDATE star_battle_events SET status='finished', ended_at=NOW() WHERE id=%s", (event_id,))
        entries = conn.execute("""
            SELECT telegram_user_id, username, first_name, created_at, id, status_message_id
            FROM star_battle_entries
            WHERE event_id=%s
            ORDER BY created_at DESC, id DESC
        """, (event_id,)).fetchall()
        winners = rank_unique_entries(entries, int(event["winners_count"]))

    star_battle_wakeup.set()
    if winners:
        lines = []
        for i, w in enumerate(winners, 1):
            label = f"@{w['username']}" if w.get("username") else (w.get("first_name") or "Участник")
            lines.append(f"{i}. {label} — ID {w['telegram_user_id']}")
        result_text = ("🏁 ГОНКА ЗАВЕРШЕНА!\n\n" + "\n".join(lines) +
                       f"\n\n🎁 Приз: {event['prize_label']}.\nАдминистратор свяжется с победителями для выдачи NFT.")
    else:
        result_text = "🏁 Гонка завершена. Платных сообщений не было — победителей нет."
    if winners and winners[0].get("status_message_id"):
        await safe_tg("editMessageText", {"chat_id": event["chat_id"], "message_id": winners[0]["status_message_id"], "text": "🏆 Ты победил! Таймер истёк — первое место твоё!"})
    result = await safe_tg("sendMessage", {"chat_id": event["chat_id"], "text": result_text})
    if result:
        await pin_chat_message(int(event["chat_id"]), int(result["message_id"]))
        with db_connect() as conn:
            conn.execute("UPDATE star_battle_events SET finish_message_id=%s WHERE id=%s", (result["message_id"], event_id))
    if event.get("timer_message_id"):
        await safe_tg("editMessageText", {"chat_id": event["chat_id"],
            "message_id": event["timer_message_id"], "text": "🏁 Гонка завершена. Итог закреплён в чате."})
    if winners:
        await send_admins("🏆 STAR BATTLE: нужно вручную выдать NFT победителям.\n" + "\n".join(
            f"{i}. ID {w['telegram_user_id']} — @{w['username']}" if w.get("username")
            else f"{i}. ID {w['telegram_user_id']} — {w.get('first_name') or 'Участник'}"
            for i, w in enumerate(winners, 1)))
    return True


async def star_battle_timer_loop():
    """Keep leader replies alive; edit at 10-second boundaries, not every second."""
    while True:
        try:
            owner_id = TENANT_OWNER_ID.get()
            if owner_id is not None and not mirror_platform.subscription_has_access(int(owner_id)):
                return
            with db_connect() as conn:
                rows = conn.execute('''
                    SELECT e.id, e.chat_id,
                           GREATEST(0, CEIL(EXTRACT(EPOCH FROM (e.deadline_at - NOW()))))::INTEGER AS remaining,
                           leader.status_message_id, leader.message_id AS paid_message_id,
                           leader.telegram_user_id, leader.status_bucket
                    FROM star_battle_events e
                    LEFT JOIN LATERAL (
                        SELECT status_message_id, message_id, telegram_user_id, status_bucket
                        FROM star_battle_entries
                        WHERE event_id=e.id ORDER BY created_at DESC, id DESC LIMIT 1
                    ) leader ON TRUE
                    WHERE e.status='active' ORDER BY e.deadline_at LIMIT 20
                ''').fetchall()
            for row in rows:
                seconds = int(row['remaining'])
                if seconds <= 0:
                    await finalize_star_battle(int(row['id']))
                    continue
                bucket = (seconds + 9) // 10
                status_id = row['status_message_id']
                if not status_id:
                    # A transient Telegram failure on the first reply must not leave the leader without a timer.
                    status = await safe_tg('sendMessage', {
                        'chat_id': row['chat_id'],
                        'reply_parameters': {'message_id': row['paid_message_id']},
                        'text': f'⚡ Ты лидер! До конца таймера: {seconds // 60}:{seconds % 60:02d}'
                    })
                    if status:
                        with db_connect() as conn:
                            conn.execute('UPDATE star_battle_entries SET status_message_id=%s, status_bucket=%s WHERE event_id=%s AND message_id=%s',
                                         (status['message_id'], bucket, row['id'], row['paid_message_id']))
                    continue
                if row['status_bucket'] != bucket:
                    edited = await safe_tg('editMessageText', {
                        'chat_id': row['chat_id'], 'message_id': status_id,
                        'text': f'⚡ Ты лидер! До конца таймера: {seconds // 60}:{seconds % 60:02d}'
                    })
                    if edited:
                        with db_connect() as conn:
                            conn.execute('UPDATE star_battle_entries SET status_bucket=%s WHERE event_id=%s AND message_id=%s',
                                         (bucket, row['id'], row['paid_message_id']))
            try:
                await asyncio.wait_for(star_battle_wakeup.wait(), timeout=1.0)
                star_battle_wakeup.clear()
            except asyncio.TimeoutError:
                pass
        except Exception as exc:
            log.warning('STAR BATTLE timer loop failed (%s)', type(exc).__name__)
            await asyncio.sleep(2)


def render_panel_keyboard(section: str):
    menus = {
        "main": [
            [{"text": "🎁 Обычный розыгрыш", "callback_data": "panel:raffle"}],
            [{"text": "🏁 Гонка", "callback_data": "panel:star"}],
            [{"text": "📊 Статистика", "callback_data": "panel:stats"}],
            [{"text": "⚙️ Настройки", "callback_data": "panel:settings"}]
        ],
        "star": [
            [{"text": "▶️ Запустить гонку в RollVS", "callback_data": "panel:star:start_main"}],
            [{"text": "⏹ Завершить гонку в RollVS", "callback_data": "panel:star:stop_main"}],
            [{"text": "✍️ Изменить текст объявления", "callback_data": "panel:star:text_set"}],
            [{"text": "📣 Создать объявление", "callback_data": "panel:star:announcement_set"}],
            [{"text": "🏆 Победителей −1", "callback_data": "panel:winners:down"},
             {"text": "🏆 Победителей +1", "callback_data": "panel:winners:up"}],
            [{"text": "⏱ Таймер −15 сек", "callback_data": "panel:timer:down"},
             {"text": "⏱ Таймер +15 сек", "callback_data": "panel:timer:up"}],
            [{"text": "🎁 Изменить приз", "callback_data": "panel:star:prize_set"}],
            [{"text": "⬅️ Назад", "callback_data": "panel:main"}]
        ],
        "timer": [
            [{"text": "−15 секунд", "callback_data": "panel:timer:down"},
             {"text": "+15 секунд", "callback_data": "panel:timer:up"}],
            [{"text": "⬅️ Назад", "callback_data": "panel:main"}]
        ],
        "antispam": [
            [{"text": "🔁 Переключить антиспам", "callback_data": "panel:antispam:toggle"}],
            [{"text": "⬅️ Назад", "callback_data": "panel:main"}]
        ],
        "raffle": [
            [{"text": "Шанс −0.5%", "callback_data": "panel:raffle:chance_down"},
             {"text": "Шанс +0.5%", "callback_data": "panel:raffle:chance_up"}],
            [{"text": "✏️ Указать шанс", "callback_data": "panel:raffle:chance_set"}],
            [{"text": "Лимит −1", "callback_data": "panel:raffle:limit_down"},
             {"text": "Лимит +1", "callback_data": "panel:raffle:limit_up"}],
            [{"text": "✏️ Указать лимит", "callback_data": "panel:raffle:limit_set"}],
            [{"text": "🛡 Антиспам: вкл/выкл", "callback_data": "panel:antispam:toggle"}],
            [{"text": "📊 Статистика", "callback_data": "panel:stats"}],
            [{"text": "⬅️ Назад", "callback_data": "panel:main"}]
        ],
        "stats": [[{"text": "⬅️ Назад", "callback_data": "panel:main"}]],
        "settings": [
            [{"text": "✍️ Изменить текст победы", "callback_data": "panel:settings:wintext_set"}],
            [{"text": "👁 Предпросмотр текста", "callback_data": "panel:settings:wintext_preview"},
             {"text": "↩️ Сбросить текст", "callback_data": "panel:settings:wintext_reset"}],
            [{"text": "📢 Изменить рекламу", "callback_data": "panel:settings:ad_set"}],
            [{"text": "👁 Предпросмотр рекламы", "callback_data": "panel:settings:ad_preview"},
             {"text": "🗑 Удалить рекламу", "callback_data": "panel:settings:ad_reset"}],
            [{"text": "🎁 Отметить подарок выданным", "callback_data": "panel:settings:issued_start"}],
            [{"text": "⬅️ Назад", "callback_data": "panel:main"}]
        ]
    }
    return {"inline_keyboard": menus.get(section, menus["main"])}


async def render_admin_panel(chat_id: int, section: str = "main", message_id=None):
    cfg = get_star_battle_config()
    with db_connect() as conn:
        active = conn.execute("SELECT id FROM star_battle_events WHERE status='active' ORDER BY id DESC LIMIT 1").fetchone()
    texts = {
        "main": "🛠 ПАНЕЛЬ УПРАВЛЕНИЯ\nВыбери раздел:",
        "star": ("🏁 ГОНКА\n" + f"Статус: {'активна (№' + str(active['id']) + ')' if active else 'не запущена'}\n"
                 + f"Таймер: {cfg['timer_seconds']} сек.\nПобедителей: {cfg['winners_count']}\nПриз: {cfg['prize_label']}\n"
                 + "Текст объявления меняется отдельной кнопкой."),
        "timer": f"⏱ НАСТРОЙКА ТАЙМЕРА\nТекущая длительность: {cfg['timer_seconds']} сек.",
        "antispam": ("🛡 АНТИСПАМ\n" + f"Статус: {'включён' if antispam_is_enabled() else 'выключен'}\n"
                     + "Лимит: 5 учитываемых сообщений за 10 минут.\n"
                     + "Одинаковые сообщения подряд не учитываются."),
        "raffle": f"🎁 ОБЫЧНЫЙ РОЗЫГРЫШ\nШанс: {get_win_chance() * 100:g}%\nДневной лимит: {get_daily_win_limit()} реальных побед.\nАнтиспам: {'включён' if antispam_is_enabled() else 'выключен'}.",
        "settings": f"⚙️ НАСТРОЙКИ\nГруппа: @{GROUP_CHAT_USERNAME}\nПриз STAR BATTLE: NFT (выдача подтверждается администратором).\n\nЗдесь можно менять тексты победы и рекламы, смотреть предпросмотр и отмечать выдачу подарков."
    }
    if section == "stats":
        with db_connect() as conn:
            rows = conn.execute("SELECT status, COUNT(*) AS n FROM wins WHERE is_test=FALSE GROUP BY status").fetchall()
            total = sum(int(r["n"]) for r in rows)
            today = daily_real_wins_count(conn)
            events = conn.execute("SELECT COUNT(*) AS n FROM star_battle_events WHERE status='finished'").fetchone()["n"]
        counts = {r["status"]: int(r["n"]) for r in rows}
        texts["stats"] = (f"📊 СТАТИСТИКА\nЗаявок на подарки: {total}\nОжидают: {counts.get('pending', 0)}\n"
                          f"Одобрены: {counts.get('approved', 0)}\nВыданы: {counts.get('issued', 0)}\n"
                          f"Отклонены: {counts.get('rejected', 0)}\nПобед сегодня: {today}\n"
                          f"Завершённых гонок: {events}")
    payload = {"chat_id": chat_id, "text": texts.get(section, texts["main"]),
               "reply_markup": render_panel_keyboard(section)}
    if message_id:
        payload["message_id"] = message_id
        await safe_tg("editMessageText", payload)
    else:
        await safe_tg("sendMessage", payload)


async def process_panel_callback(callback: dict):
    parts = callback.get("data", "").split(":")
    section = parts[1] if len(parts) > 1 else "main"
    action = parts[2] if len(parts) > 2 else ""
    if section == "cancel":
        with db_connect() as conn:
            conn.execute("DELETE FROM admin_sessions WHERE admin_id=%s", (int((callback.get("from") or {}).get("id", 0)),))
        await safe_tg("answerCallbackQuery", {"callback_query_id": callback["id"], "text": "Ввод отменён."})
        await render_admin_panel(int((callback.get("from") or {}).get("id", 0)), "main", (callback.get("message") or {}).get("message_id"))
        return
    msg = callback.get("message") or {}
    chat_id = int((msg.get("chat") or {}).get("id") or (callback.get("from") or {}).get("id"))
    message_id = msg.get("message_id")
    answer, target = "Готово", section
    if section == "star" and action in ("start", "start_main"):
        _, answer = await start_star_battle(get_group_chat_id())
        target = "star"
    elif section == "star" and action == "text_set":
        with db_connect() as conn:
            conn.execute("INSERT INTO admin_sessions(admin_id, action, created_at) VALUES (%s, 'set_event_text', NOW()) ON CONFLICT (admin_id) DO UPDATE SET action='set_event_text', created_at=NOW()", (chat_id,))
        await safe_tg("sendMessage", {"chat_id": chat_id, "text": "✍️ Пришли новый текст объявления «Гонки». Он сохранится для следующих ивентов.", "reply_markup": {"inline_keyboard": [[{"text": "Отмена", "callback_data": "panel:cancel"}]]}})
        answer = "Жду новый текст."
    elif section == "star" and action == "announcement_set":
        with db_connect() as conn:
            conn.execute("INSERT INTO admin_sessions(admin_id, action, created_at) VALUES (%s, 'set_announcement_text', NOW()) ON CONFLICT (admin_id) DO UPDATE SET action='set_announcement_text', created_at=NOW()", (chat_id,))
        await safe_tg("sendMessage", {"chat_id": chat_id, "text": "✍️ Пришли свой текст объявления. Бот добавит к нему сохранённый приз и отправит готовый вариант на проверку. В группу ничего не уйдёт, пока ты не нажмёшь «Опубликовать в чате».", "reply_markup": {"inline_keyboard": [[{"text": "Отмена", "callback_data": "panel:cancel"}]]}})
        answer = "Жду текст объявления."
    elif section == "announcement" and action == "publish":
        draft = get_setting("star_battle_announcement_draft")
        if not draft or not (draft.get("text") or "").strip():
            answer = "Черновик не найден или уже опубликован."
        else:
            payload = {"chat_id": get_group_chat_id(), "text": draft["text"]}
            if draft.get("entities"):
                payload["entities"] = draft["entities"]
            sent = await safe_tg("sendMessage", payload)
            if sent:
                with db_connect() as conn:
                    conn.execute("DELETE FROM bot_settings WHERE key='star_battle_announcement_draft'")
                answer = "✅ Объявление опубликовано в чате."
            else:
                answer = "Не удалось опубликовать. Проверь права бота."
    elif section == "announcement" and action == "cancel":
        with db_connect() as conn:
            conn.execute("DELETE FROM bot_settings WHERE key='star_battle_announcement_draft'")
        answer = "Черновик отменён."
    elif section == "star" and action == "prize_set":
        with db_connect() as conn:
            conn.execute("INSERT INTO admin_sessions(admin_id, action, created_at) VALUES (%s, 'set_prize', NOW()) ON CONFLICT (admin_id) DO UPDATE SET action='set_prize', created_at=NOW()", (chat_id,))
        await safe_tg("sendMessage", {"chat_id": chat_id, "text": "🎁 Пришли приз в формате:\nНазвание NFT | ссылка на NFT\n\nНапример:\nRare Gift | https://t.me/nft/Example\n\nЕсли ссылки нет — просто пришли название."})
        answer = "Жду призы."
    elif section == "star" and action in ("stop", "stop_main"):
        destination = get_group_chat_id()
        with db_connect() as conn:
            row = conn.execute("SELECT id FROM star_battle_events WHERE chat_id=%s AND status='active' ORDER BY id DESC LIMIT 1", (destination,)).fetchone() if destination else None
        if row:
            await finalize_star_battle(int(row["id"]), force=True)
            answer = "Ивент завершён."
        else:
            answer = "В этом чате активного ивента нет."
        target = "star"
    elif section == "timer" and action in ("up", "down"):
        cfg = get_star_battle_config()
        seconds = min(840, max(15, cfg["timer_seconds"] + (15 if action == "up" else -15)))
        save_setting("star_battle_timer", {"seconds": seconds})
        answer, target = f"Таймер: {seconds} сек.", "timer"
    elif section == "winners" and action in ("up", "down"):
        cfg = get_star_battle_config()
        count = min(10, max(1, cfg["winners_count"] + (1 if action == "up" else -1)))
        save_setting("star_battle_winners", {"count": count})
        answer, target = f"Победителей: {count}.", "star"
    elif section == "antispam" and action == "toggle":
        enabled = not antispam_is_enabled()
        save_setting("antispam_enabled", {"enabled": enabled})
        answer = "Антиспам включён." if enabled else "Антиспам выключен."
    elif section == "raffle" and action in ("chance_up", "chance_down"):
        chance = min(100.0, max(0.01, round(get_win_chance() * 100 + (0.5 if action == "chance_up" else -0.5), 2)))
        save_setting("win_chance", {"percent": chance})
        answer = f"Шанс: {chance:g}%."
    elif section == "raffle" and action in ("limit_up", "limit_down"):
        limit = min(1000, max(1, get_daily_win_limit() + (1 if action == "limit_up" else -1)))
        save_setting("daily_win_limit", {"limit": limit})
        answer = f"Дневной лимит: {limit}."
    elif section == "raffle" and action in ("chance_set", "limit_set"):
        session_action = "set_chance" if action == "chance_set" else "set_limit"
        with db_connect() as conn:
            conn.execute("INSERT INTO admin_sessions(admin_id, action, created_at) VALUES (%s, %s, NOW()) ON CONFLICT (admin_id) DO UPDATE SET action=EXCLUDED.action, created_at=NOW()", (chat_id, session_action))
        await safe_tg("sendMessage", {"chat_id": chat_id, "text": "Введи шанс в процентах (0.01–100)." if action == "chance_set" else "Введи дневной лимит (1–1000)."})
        answer = "Жду значение."
    elif section == "settings" and action == "wintext_set":
        with db_connect() as conn:
            conn.execute("""
                INSERT INTO admin_sessions(admin_id, action, created_at)
                VALUES (%s, 'set_win_message', NOW())
                ON CONFLICT (admin_id) DO UPDATE SET action='set_win_message', created_at=NOW()
            """, (chat_id,))
        await safe_tg("sendMessage", {"chat_id": chat_id,
            "text": "✍️ Отправь следующим сообщением новый текст победы. Форматирование и Premium Emoji сохраняются. Для ника победителя используй @username."})
        answer = "Жду новый текст победы."
    elif section == "settings" and action == "wintext_preview":
        custom = get_custom_win_message()
        if custom:
            await send_bear_photo(chat_id, custom.get("text", ""), custom.get("entities"))
        else:
            await send_bear_photo(chat_id, "🎉 Поздравляем!\nТебе выпал Мишка! Администратор свяжется с тобой для выдачи подарка.")
        answer = "Предпросмотр отправлен."
    elif section == "settings" and action == "wintext_reset":
        with db_connect() as conn:
            conn.execute("DELETE FROM bot_settings WHERE key='win_message'")
        answer = "Возвращён стандартный текст победы."
    elif section == "settings" and action == "ad_set":
        with db_connect() as conn:
            conn.execute("""
                INSERT INTO admin_sessions(admin_id, action, created_at)
                VALUES (%s, 'set_ad_message', NOW())
                ON CONFLICT (admin_id) DO UPDATE SET action='set_ad_message', created_at=NOW()
            """, (chat_id,))
        await safe_tg("sendMessage", {"chat_id": chat_id,
            "text": "📢 Отправь следующим сообщением рекламный текст. Форматирование сохранится. Кнопка покупки добавится автоматически."})
        answer = "Жду рекламный текст."
    elif section == "settings" and action == "ad_preview":
        ad = get_setting("ad_message")
        if not ad:
            answer = "Рекламный текст ещё не задан."
        else:
            keyboard = {"inline_keyboard": [[{"text": AD_BUTTON_TEXT, "url": AD_BUTTON_URL, "style": "success", "icon_custom_emoji_id": "5388742170318499884"}]]}
            payload = {"chat_id": chat_id, "text": ad.get("text", ""), "reply_markup": keyboard}
            if ad.get("entities"):
                payload["entities"] = ad["entities"]
            await safe_tg("sendMessage", payload)
            answer = "Предпросмотр рекламы отправлен."
    elif section == "settings" and action == "ad_reset":
        with db_connect() as conn:
            conn.execute("DELETE FROM bot_settings WHERE key='ad_message'")
        answer = "Рекламный текст удалён."
    elif section == "settings" and action == "issued_start":
        with db_connect() as conn:
            conn.execute("""
                INSERT INTO admin_sessions(admin_id, action, created_at)
                VALUES (%s, 'set_issued_id', NOW())
                ON CONFLICT (admin_id) DO UPDATE SET action='set_issued_id', created_at=NOW()
            """, (chat_id,))
        await safe_tg("sendMessage", {"chat_id": chat_id,
            "text": "🎁 Пришли номер одобренной заявки, подарок по которой уже выдан."})
        answer = "Жду номер заявки."
    await safe_tg("answerCallbackQuery", {"callback_query_id": callback["id"], "text": answer,
        "show_alert": section == "star" and action == "start" and answer != "STAR BATTLE запущен в группе!"})
    await render_admin_panel(chat_id, target, message_id)


async def process_message(message: dict):
    # Telegram forwards each channel post into its linked discussion group automatically.
    if await send_ad_comment(message):
        return
    chat = message.get("chat") or {}
    if chat.get("type") not in ("group", "supergroup"):
        return
    chat_username = (chat.get("username") or "").lower()
    if TENANT_SCHEMA.get():
        with db_connect() as conn:
            linked = conn.execute('SELECT chat_id FROM tenant_chat WHERE chat_id=%s', (int(chat['id']),)).fetchone()
        if not linked:
            return
    elif GROUP_CHAT_USERNAME and chat_username != GROUP_CHAT_USERNAME:
        return

    if not TENANT_SCHEMA.get() and chat_username == GROUP_CHAT_USERNAME and not get_setting("group_chat_id"):
        save_setting("group_chat_id", {"id": int(chat["id"])})

    user = message.get("from") or {}
    if not user or user.get("is_bot") or not user.get("id"):
        return
    text_value = message.get("text") or message.get("caption") or ""
    # Public heartbeat/help reply: exact standalone "бот" only, not substrings.
    if text_value.strip().casefold() == "бот":
        await safe_tg("sendMessage", {
            "chat_id": chat["id"],
            "reply_parameters": {"message_id": message["message_id"]},
            "text": (
                "🤖 Я на связи! Бот работает и сообщения получает.\n\n"
                "📊 Как учитываются сообщения в обычном розыгрыше:\n"
                "• Учитываются обычные текстовые сообщения и подписи к медиа.\n"
                "• Не более 5 учитываемых сообщений за скользящие 10 минут.\n"
                "• Одинаковый текст подряд повторно не учитывается.\n"
                "• Команды и сообщения ботов не учитываются.\n"
                "• Каждое подходящее сообщение после этих проверок получает установленный шанс на победу."
            )
        })
        return
    if text_value.startswith("/"):
        command = text_value.split()[0].split("@")[0]
        if command == "/stats" and is_admin(int(user["id"])):
            await show_stats(int(user["id"]))
        elif command == "/panel" and is_admin(int(user["id"])):
            await render_admin_panel(int(user["id"]))
        return

    paid_stars = int(message.get("paid_star_count") or 0)
    if paid_stars > 0:
        await process_star_battle_message(message, paid_stars)
        return

    if not (message.get("text") or message.get("caption")):
        return
    if not allow_raffle_message(message):
        return

    # Every eligible message, including messages from former test accounts, uses the normal win chance.
    is_test = False
    if random.random() >= get_win_chance():
        return

    prize_type = random.choice(("bear", "heart"))
    with db_connect() as conn:
        # Serialize real-win inserts so simultaneous messages cannot exceed the daily cap.
        conn.execute("SELECT pg_advisory_xact_lock(735192846)")
        daily_limit = get_daily_win_limit()
        if daily_real_wins_count(conn) >= daily_limit:
            return
        row = conn.execute("""
            INSERT INTO wins
                (telegram_user_id, username, first_name, chat_id, chat_title, message_id, is_test, prize_type)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            RETURNING id
        """, (
            user["id"], user.get("username"), user.get("first_name"),
            chat["id"], chat.get("title"), message["message_id"], is_test, prize_type
        )).fetchone()
        win_id = row["id"]

    display = user_label(user)
    custom = get_custom_win_message()
    if custom:
        personalized_text, personalized_entities = prepare_custom_win_message(custom, user, prize_type)
        personalized_entities = add_selected_custom_emoji_entities(
            personalized_text,
            personalized_entities,
            {
                "🎉": "5208541126583136130",
                "🧸": "5280598054901145762" if prize_type == "bear" else "5283228279988309088",
                "💝": "5283228279988309088",
                "⭐": "5388742170318499884",
            },
        )
        winner_message = await send_prize_message(
            chat["id"], prize_type, personalized_text, personalized_entities,
            keyboard={"inline_keyboard": [[{"text": AD_BUTTON_TEXT, "url": AD_BUTTON_URL, "style": "success", "icon_custom_emoji_id": "5388742170318499884"}]]},
            reply_to_message_id=message["message_id"]
        )
    else:
        prize_line = "Тебе выпал Мишка 🧸!" if prize_type == "bear" else "Тебе выпало Сердце 💝!"
        announcement = (
            f"🎉 Поздравляем, {display}!\n"
            f"{prize_line} Администратор свяжется с тобой для выдачи подарка."
        )
        emoji_entities = []
        for emoji, emoji_id in (
            ("🎉", "5208541126583136130"),
            ("🧸", "5280598054901145762"),
            ("💝", "5283228279988309088"),
        ):
            position = announcement.find(emoji)
            if position >= 0:
                emoji_entities.append({
                    "type": "custom_emoji",
                    "offset": len(announcement[:position].encode("utf-16-le")) // 2,
                    "length": len(emoji.encode("utf-16-le")) // 2,
                    "custom_emoji_id": emoji_id,
                })
        winner_message = await send_prize_message(
            chat["id"], prize_type, announcement, emoji_entities,
            keyboard={"inline_keyboard": [[{"text": AD_BUTTON_TEXT, "url": AD_BUTTON_URL, "style": "success", "icon_custom_emoji_id": "5388742170318499884"}]]},
            reply_to_message_id=message["message_id"]
        )

    # Закрепляем именно сообщение объявления о победе, а не исходное сообщение участника.
    if winner_message and winner_message.get("message_id"):
        await pin_chat_message(int(chat["id"]), int(winner_message["message_id"]))
    else:
        await send_admins(
            f"⚠️ Бот не смог отправить объявление о победе в чат {chat.get('title') or chat['id']}."
        )

    # Личное уведомление победителю возможно только если он ранее запускал бота.
    await safe_tg("sendMessage", {
            "chat_id": user["id"],
            "text": f"🎉 Поздравляем! Ты выиграл {prize_name(prize_type)} в чате {chat.get('title') or GROUP_CHAT_USERNAME}.\n"
                    "Администратор проверит заявку и выдаст подарок."
        })

    keyboard = {
        "inline_keyboard": [[
            {"text": "✅ Одобрить", "callback_data": f"win:approve:{win_id}"},
            {"text": "❌ Отклонить", "callback_data": f"win:reject:{win_id}"}
        ]]
    }
    admin_caption = (
        f"{'🧪 ТЕСТОВАЯ ЗАЯВКА — ПОДАРОК НЕ ВЫДАЁТСЯ' if is_test else '🎁 Новая заявка на выдачу ' + prize_name(prize_type, 'genitive')}\n"
        f"Заявка №{win_id}\n"
        f"Приз: {prize_name(prize_type)} {prize_emoji(prize_type)}\n"
        f"Победитель: {display}\n"
        f"Чат: {chat.get('title') or chat_username}\n"
        f"Сообщение: {message['message_id']}\n"
        "Статус: ожидает решения"
    )
    admin_caption_entities = add_selected_custom_emoji_entities(
        admin_caption, [],
        {"🧸": "5280598054901145762", "💝": "5283228279988309088"}
    )
    recipients = [TENANT_OWNER_ID.get()] if TENANT_OWNER_ID.get() is not None else list(ADMIN_IDS)
    for admin_id in recipients:
        await send_prize_message(
            admin_id, prize_type, admin_caption, admin_caption_entities, keyboard=keyboard
        )

async def show_stats(chat_id: int):
    with db_connect() as conn:
        rows = conn.execute("""
            SELECT status, COUNT(*) AS n FROM wins WHERE is_test=FALSE GROUP BY status
        """).fetchall()
        total = sum(r["n"] for r in rows)
    counts = {r["status"]: r["n"] for r in rows}
    await safe_tg("sendMessage", {
        "chat_id": chat_id,
        "text": (
            "📊 Статистика розыгрыша\n"
            f"Всего заявок: {total}\n"
            f"Ожидают: {counts.get('pending', 0)}\n"
            f"Одобрены: {counts.get('approved', 0)}\n"
            f"Выданы: {counts.get('issued', 0)}\n"
            f"Отклонены: {counts.get('rejected', 0)}"
        )
    })

async def update_win_admin_status_message(message: dict, status_label: str):
    """Update the saved status in the admin's original prize-request notification."""
    caption = message.get("caption")
    text_value = message.get("text")
    current = caption if caption is not None else text_value
    if not current:
        return
    entities_key = "caption_entities" if caption is not None else "entities"
    entities = message.get(entities_key) or []
    updated = current
    for old_status in ("ожидает решения", "одобрено", "отклонено", "выдано"):
        old = f"Статус: {old_status}"
        if old in updated:
            updated, entities = replace_text_preserving_entities(
                updated, entities, old, f"Статус: {status_label}"
            )
            break
    else:
        log.warning("Could not find status text in admin prize notification")
        return

    payload = {
        "chat_id": message["chat"]["id"],
        "message_id": message["message_id"],
    }
    if caption is not None:
        payload["caption"] = updated
        if entities:
            payload["caption_entities"] = entities
        await safe_tg("editMessageCaption", payload)
    else:
        payload["text"] = updated
        if entities:
            payload["entities"] = entities
        await safe_tg("editMessageText", payload)


async def process_callback(callback: dict):
    data = callback.get("data", "")
    actor = callback.get("from") or {}
    if not is_admin(int(actor.get("id", 0))):
        await safe_tg("answerCallbackQuery", {
            "callback_query_id": callback["id"],
            "text": "Нет доступа",
            "show_alert": True
        })
        return

    if data.startswith("panel:"):
        await process_panel_callback(callback)
        return

    parts = data.split(":")
    if len(parts) != 3 or parts[0] != "win" or parts[1] not in ("approve", "reject", "issued"):
        await safe_tg("answerCallbackQuery", {
            "callback_query_id": callback["id"],
            "text": "Неизвестное действие. Открой заявку заново.",
            "show_alert": True
        })
        return
    try:
        win_id = int(parts[2])
        if win_id <= 0:
            raise ValueError("win_id must be positive")
    except (TypeError, ValueError):
        await safe_tg("answerCallbackQuery", {
            "callback_query_id": callback["id"],
            "text": "Некорректный номер заявки.",
            "show_alert": True
        })
        return
    action = parts[1]

    if action == "issued":
        with db_connect() as conn:
            row = conn.execute(
                "UPDATE wins SET status='issued', updated_at=NOW() "
                "WHERE id=%s AND status='approved' AND is_test=FALSE "
                "RETURNING telegram_user_id", (win_id,)
            ).fetchone()
        if row:
            await safe_tg("sendMessage", {
                "chat_id": row["telegram_user_id"],
                "text": "🎁 Твой подарок отмечен администратором как выданный. Поздравляем!"
            })
            answer = f"✅ Выдача по заявке №{win_id} подтверждена."
        else:
            answer = f"Заявка №{win_id} не найдена, уже выдана или является тестовой."
        callback_message = callback.get("message") or {}
        if row and callback_message.get("chat") and callback_message.get("message_id"):
            await update_win_admin_status_message(callback_message, "выдано")
        if callback_message.get("chat") and callback_message.get("message_id"):
            await safe_tg("editMessageReplyMarkup", {
                "chat_id": callback_message["chat"]["id"],
                "message_id": callback_message["message_id"],
                "reply_markup": {"inline_keyboard": []}
            })
        await safe_tg("answerCallbackQuery", {
            "callback_query_id": callback["id"], "text": answer, "show_alert": True
        })
        return

    status = "approved" if action == "approve" else "rejected"

    with db_connect() as conn:
        row = conn.execute(
            "SELECT id, status, telegram_user_id, is_test, prize_type FROM wins WHERE id=%s FOR UPDATE",
            (win_id,)
        ).fetchone()
        if row and row["status"] == "pending":
            conn.execute(
                "UPDATE wins SET status=%s, updated_at=NOW() WHERE id=%s",
                (status, win_id)
            )
            changed = True
        else:
            changed = False

    if changed and status == "approved":
        if row["is_test"]:
            answer = f"ТЕСТ: заявка №{win_id} одобрена. Реальный подарок не выдаётся."
            next_keyboard = {"inline_keyboard": []}
        else:
            answer = f"Заявка №{win_id} одобрена. После фактической выдачи нажми кнопку подтверждения."
            next_keyboard = {"inline_keyboard": [[
                {"text": "🎁 Подтвердить выдачу", "callback_data": f"win:issued:{win_id}"}
            ]]}
            await safe_tg("sendMessage", {
                "chat_id": row["telegram_user_id"],
                "text": f"🎁 Твоя заявка на {prize_name(row['prize_type'])} одобрена! Администратор скоро выдаст подарок."
            })
    elif changed:
        answer = f"{'Тестовая заявка' if row and row['is_test'] else 'Заявка'} №{win_id} отклонена."
        next_keyboard = {"inline_keyboard": []}
    else:
        answer = f"Заявка №{win_id} уже обработана или не найдена."
        next_keyboard = None

    callback_message = callback.get("message") or {}
    if changed and callback_message.get("chat") and callback_message.get("message_id"):
        await update_win_admin_status_message(
            callback_message, "одобрено" if status == "approved" else "отклонено"
        )
    if next_keyboard is not None and callback_message.get("chat") and callback_message.get("message_id"):
        await safe_tg("editMessageReplyMarkup", {
            "chat_id": callback_message["chat"]["id"],            "message_id": callback_message["message_id"],
            "reply_markup": next_keyboard
        })

    await safe_tg("answerCallbackQuery", {
        "callback_query_id": callback["id"],
        "text": answer,
        "show_alert": True
    })

async def process_private_command(message: dict):
    user = message.get("from") or {}
    admin_id = int(user.get("id", 0))
    if not is_admin(admin_id):
        return

    chat_id = message["chat"]["id"]
    text_value = (message.get("text") or "").strip()

    # If /settext was used, the next private text/caption from this admin becomes the win message.
    with db_connect() as conn:
        session = conn.execute(
            "SELECT action FROM admin_sessions WHERE admin_id=%s", (admin_id,)
        ).fetchone()
    if session and session["action"] in ("set_win_message", "set_ad_message", "set_issued_id", "set_event_text", "set_chance", "set_limit", "set_prize", "set_announcement_text") and not text_value.startswith("/"):
        action = session["action"]
        content = message.get("text") or message.get("caption") or ""
        entities = message.get("entities") or message.get("caption_entities") or []
        if action == "set_announcement_text":
            if content.strip():
                prize = get_setting("star_battle_prize") or {}
                prize_label = str(prize.get("label") or "NFT")
                prize_link = str(prize.get("link") or "")
                final_text = content.strip() + f"\n\n🎁 Приз: {prize_label}"
                if prize_link:
                    final_text += f"\n{prize_link}"
                save_setting("star_battle_announcement_draft", {"text": final_text, "entities": entities})
                with db_connect() as conn:
                    conn.execute("DELETE FROM admin_sessions WHERE admin_id=%s", (admin_id,))
                await safe_tg("sendMessage", {
                    "chat_id": chat_id, "text": final_text,
                    "entities": entities,
                    "reply_markup": {"inline_keyboard": [[
                        {"text": "🚀 Опубликовать в чате", "callback_data": "panel:announcement:publish"},
                        {"text": "✖️ Отменить", "callback_data": "panel:announcement:cancel"}
                    ]]}
                })
            else:
                await safe_tg("sendMessage", {"chat_id": chat_id, "text": "Текст не может быть пустым. Пришли объявление ещё раз."})
            return
        if action == "set_event_text":
            if content.strip():
                save_setting("star_battle_event_text", {"text": content, "entities": entities})
                with db_connect() as conn:
                    conn.execute("DELETE FROM admin_sessions WHERE admin_id=%s", (admin_id,))
                await safe_tg("sendMessage", {"chat_id": chat_id, "text": "✅ Текст объявления для «Гонки» сохранён. Теперь запуск использует его."})
                await render_admin_panel(chat_id, "star")
            else:
                await safe_tg("sendMessage", {"chat_id": chat_id, "text": "Текст не может быть пустым. Пришли объявление ещё раз."})
            return
        if action in ("set_chance", "set_limit"):
            try:
                value = float(content.strip().replace(",", ".")) if action == "set_chance" else int(content.strip())
            except (ValueError, TypeError):
                value = -1
            valid = (0.01 <= value <= 100) if action == "set_chance" else (1 <= value <= 1000)
            if valid:
                save_setting("win_chance" if action == "set_chance" else "daily_win_limit",
                             {"percent": value} if action == "set_chance" else {"limit": value})
                with db_connect() as conn:
                    conn.execute("DELETE FROM admin_sessions WHERE admin_id=%s", (admin_id,))
                await safe_tg("sendMessage", {"chat_id": chat_id, "text": "✅ Настройка сохранена."})
                await render_admin_panel(chat_id, "raffle")
            else:
                await safe_tg("sendMessage", {"chat_id": chat_id, "text": "Некорректное значение. Проверь диапазон и отправь ещё раз."})
            return
        if action == "set_prize":
            if content.strip():
                raw_prize = content.strip()[:500]
                if "|" in raw_prize:
                    prize_label, prize_link = [part.strip() for part in raw_prize.split("|", 1)]
                else:
                    parts = raw_prize.rsplit(None, 1)
                    if len(parts) == 2 and parts[1].startswith(("https://", "http://")):
                        prize_label, prize_link = parts[0], parts[1]
                    else:
                        prize_label, prize_link = raw_prize, ""
                if prize_link and not prize_link.startswith(("https://", "http://")):
                    prize_link = ""
                save_setting("star_battle_prize", {"label": (prize_label or "NFT")[:160], "link": prize_link[:500]})
                with db_connect() as conn:
                    conn.execute("DELETE FROM admin_sessions WHERE admin_id=%s", (admin_id,))
                await safe_tg("sendMessage", {"chat_id": chat_id, "text": "✅ Призы сохранены."})
                await render_admin_panel(chat_id, "star")
            else:
                await safe_tg("sendMessage", {"chat_id": chat_id, "text": "Название приза не может быть пустым."})
            return
        if action == "set_issued_id":
            if content.strip().isdigit():
                win_id = int(content.strip())
                with db_connect() as conn:
                    row = conn.execute(
                        "UPDATE wins SET status='issued', updated_at=NOW() "
                        "WHERE id=%s AND status='approved' AND is_test=FALSE RETURNING telegram_user_id",
                        (win_id,)
                    ).fetchone()
                    conn.execute("DELETE FROM admin_sessions WHERE admin_id=%s", (admin_id,))
                if row:
                    await safe_tg("sendMessage", {"chat_id": row["telegram_user_id"],
                        "text": "🎁 Твой подарок отмечен администратором как выданный. Поздравляем!"})
                    confirmation = f"✅ Заявка №{win_id} отмечена как выданная."
                else:
                    confirmation = "Не нашёл одобренную реальную заявку с таким номером."
                await safe_tg("sendMessage", {"chat_id": chat_id, "text": confirmation})
            else:
                await safe_tg("sendMessage", {"chat_id": chat_id, "text": "Пришли только номер заявки цифрами или /cancel."})
            return
        if content.strip():
            if action == "set_win_message":
                save_custom_win_message(message)
                confirmation = "✅ Текст победы сохранён! Проверить: /preview"
            else:
                save_setting("ad_message", {"text": content, "entities": entities})
                confirmation = "✅ Рекламный текст сохранён! Он будет публиковаться под каждым новым постом канала. Проверить: /previewad"
            with db_connect() as conn:
                conn.execute("DELETE FROM admin_sessions WHERE admin_id=%s", (admin_id,))
            await safe_tg("sendMessage", {"chat_id": chat_id, "text": confirmation})
        else:
            await safe_tg("sendMessage", {"chat_id": chat_id, "text": "Пришли непустое текстовое сообщение или подпись к фото."})
        return

    command = text_value.split()[0].split("@")[0] if text_value else ""
    if command == "/testwin":
        await run_admin_test_win(message)
        return
    if command == "/emojipreview":
        await send_custom_emoji_pack_previews(chat_id)
        return
    if command == "/refundmirror":
        if TENANT_SCHEMA.get() is not None or admin_id not in ADMIN_IDS:
            await safe_tg("sendMessage", {"chat_id": chat_id, "text": "⛔ Эта команда доступна только администратору основного бота."})
            return
        parts = text_value.split()
        if len(parts) != 2:
            await safe_tg("sendMessage", {"chat_id": chat_id, "text": "Формат: /refundmirror TELEGRAM_CHARGE_ID"})
            return
        charge_id = parts[1]
        with mirror_platform.db() as conn:
            conn.execute("SET search_path TO public")
            payment = conn.execute(
                """UPDATE mirror_payments SET status='refunding'
                   WHERE telegram_charge_id=%s AND status IN ('paid','refund_pending')
                   RETURNING owner_id""",
                (charge_id,)
            ).fetchone()
            existing = None if payment else conn.execute(
                "SELECT status FROM mirror_payments WHERE telegram_charge_id=%s", (charge_id,)
            ).fetchone()
        if not payment:
            if not existing:
                answer = "Платёж с таким Telegram charge ID не найден."
            elif existing["status"] == "refunded":
                answer = "Этот платёж уже отмечен как возвращённый."
            else:
                answer = "По этому платежу уже выполняется или требует проверки возврат."
            await safe_tg("sendMessage", {"chat_id": chat_id, "text": answer})
            return
        if payment["payment_type"] == "subscription":
            sub = mirror_platform.get_subscription(int(payment["owner_id"]))
            if sub and sub["status"] != "canceled":
                canceled = await safe_tg("editUserStarSubscription", {
                    "user_id": int(payment["owner_id"]),
                    "telegram_payment_charge_id": sub["telegram_charge_id"],
                    "is_canceled": True
                })
                if not canceled:
                    with mirror_platform.db() as conn:
                        conn.execute("SET search_path TO public")
                        conn.execute("UPDATE mirror_payments SET status='paid' WHERE telegram_charge_id=%s AND status='refunding'", (charge_id,))
                    await safe_tg("sendMessage", {"chat_id": chat_id,
                        "text": "Не удалось отменить автопродление подписки. Возврат не выполнялся, чтобы не оставить активное списание. Попробуй позже."})
                    return
                with mirror_platform.db() as conn:
                    conn.execute("SET search_path TO public")
                    conn.execute("UPDATE mirror_subscriptions SET status='canceled',updated_at=NOW() WHERE owner_id=%s",
                                 (int(payment["owner_id"]),))
        refunded = await safe_tg("refundStarPayment", {
            "user_id": int(payment["owner_id"]),
            "telegram_payment_charge_id": charge_id
        })
        with mirror_platform.db() as conn:
            conn.execute("SET search_path TO public")
            conn.execute(
                "UPDATE mirror_payments SET status=%s WHERE telegram_charge_id=%s AND status='refunding'",
                ("refunded" if refunded else "refund_pending", charge_id)
            )
            if refunded and payment["payment_type"] == "subscription":
                conn.execute(
                    "UPDATE mirror_subscriptions SET status='refunded',expires_at=NOW(),updated_at=NOW() WHERE owner_id=%s",
                    (int(payment["owner_id"]),)
                )
        if not refunded:
            await safe_tg("sendMessage", {"chat_id": chat_id, "text": "Telegram не подтвердил возврат. Платёж возвращён в статус ожидания; проверь charge ID и повтори позже."})
            return
        await safe_tg("sendMessage", {"chat_id": chat_id, "text": f"✅ Возврат {charge_id} подтверждён Telegram."})
        return
    if command == "/mirrorsubprice":
        if TENANT_SCHEMA.get() is not None or admin_id not in ADMIN_IDS:
            await safe_tg("sendMessage", {"chat_id": chat_id, "text": "⛔ Эта команда доступна только администратору основного бота."})
            return
        parts = text_value.split()
        if len(parts) == 1:
            await safe_tg("sendMessage", {"chat_id": chat_id,
                "text": f"💫 Текущая ежемесячная цена: {mirror_platform.get_subscription_price()} ⭐ / 30 дней.\nИзменить: /mirrorsubprice 100"})
            return
        if len(parts) != 2 or not parts[1].isdigit():
            await safe_tg("sendMessage", {"chat_id": chat_id, "text": "Используй: /mirrorsubprice 100"})
            return
        try:
            price = mirror_platform.set_subscription_price(int(parts[1]))
            await safe_tg("sendMessage", {"chat_id": chat_id,
                "text": f"✅ Ежемесячная цена подписки изменена: {price} ⭐. Новая цена применяется к новым подпискам; действующие подписки сохраняют свою цену."})
        except Exception as exc:
            await safe_tg("sendMessage", {"chat_id": chat_id, "text": str(exc)})
        return
    if command == "/mirrorprice":
        if TENANT_SCHEMA.get() is not None or admin_id not in ADMIN_IDS:
            await safe_tg("sendMessage", {"chat_id": chat_id, "text": "⛔ Эта команда доступна только владельцу основного бота."})
            return
        parts = text_value.split()
        if len(parts) == 1:
            await safe_tg("sendMessage", {"chat_id": chat_id,
                "text": f"💫 Текущая цена создания зеркала: {mirror_platform.get_price()} ⭐.\nЧтобы изменить: /mirrorprice 50"})
            return
        if len(parts) != 2 or not parts[1].isdigit():
            await safe_tg("sendMessage", {"chat_id": chat_id, "text": "Используй: /mirrorprice 50"})
            return
        try:
            price = mirror_platform.set_price(int(parts[1]))
            await safe_tg("sendMessage", {"chat_id": chat_id,
                "text": f"✅ Цена создания зеркала изменена: {price} ⭐. Новая цена действует для следующих оплат."})
        except Exception as exc:
            await safe_tg("sendMessage", {"chat_id": chat_id, "text": str(exc)})
        return
    if command == "/start":
        await safe_tg("sendMessage", {"chat_id": chat_id, "text": "Привет! Я бот розыгрыша Мишки в чате @RollVSchat.\n\nОткрой /panel — все настройки и действия доступны через инлайн-кнопки."})
    elif command == "/panel":
        await render_admin_panel(chat_id)
    elif command == "/stats":
        await show_stats(chat_id)
    elif command == "/settext":
        with db_connect() as conn:
            conn.execute("""
                INSERT INTO admin_sessions(admin_id, action, created_at)
                VALUES (%s, 'set_win_message', NOW())
                ON CONFLICT (admin_id) DO UPDATE SET action='set_win_message', created_at=NOW()
            """, (admin_id,))
        await safe_tg("sendMessage", {
            "chat_id": chat_id,
            "text": "✍️ Отправь следующим сообщением текст, который бот будет публиковать при реальной победе.\n\n"
                    "Можно использовать форматирование и Premium Emoji. Они сохранятся.\n"
                    "Чтобы автоматически вставить ник победителя, добавь в текст @username.\n"
                    "Для отмены отправь /cancel."
        })
    elif command == "/chance":
        chance = get_win_chance() * 100
        await safe_tg("sendMessage", {"chat_id": chat_id, "text": f"🎲 Текущий шанс выпадения Мишки: {chance:g}%."})
    elif command == "/setchance":
        parts = text_value.split()
        try:
            percent = float(parts[1].replace(",", ".")) if len(parts) == 2 else -1
        except ValueError:
            percent = -1
        if not 0 < percent <= 100:
            await safe_tg("sendMessage", {"chat_id": chat_id, "text": "Формат: /setchance ПРОЦЕНТ (от 0.01 до 100). Например: /setchance 5"})
            return
        save_setting("win_chance", {"percent": percent})
        await safe_tg("sendMessage", {"chat_id": chat_id, "text": f"✅ Шанс выпадения Мишки установлен: {percent:g}%. Проверить: /chance"})
    elif command == "/limit":
        with db_connect() as conn:
            used_today = daily_real_wins_count(conn)
        daily_limit = get_daily_win_limit()
        await safe_tg("sendMessage", {"chat_id": chat_id, "text": f"📊 Дневной лимит: {daily_limit} реальных побед.\nСегодня использовано: {used_today}/{daily_limit}.\nТестовые победы не учитываются."})
    elif command == "/setlimit":
        parts = text_value.split()
        if len(parts) != 2 or not parts[1].isdigit() or not 1 <= int(parts[1]) <= 1000:
            await safe_tg("sendMessage", {"chat_id": chat_id, "text": "Формат: /setlimit ЧИСЛО (от 1 до 1000). Например: /setlimit 5"})
            return
        new_limit = int(parts[1])
        save_setting("daily_win_limit", {"limit": new_limit})
        await safe_tg("sendMessage", {"chat_id": chat_id, "text": f"✅ Дневной лимит установлен: {new_limit} реальных побед в сутки.\nПроверить: /limit"})
    elif command == "/setad":
        with db_connect() as conn:
            conn.execute("""
                INSERT INTO admin_sessions(admin_id, action, created_at)
                VALUES (%s, 'set_ad_message', NOW())
                ON CONFLICT (admin_id) DO UPDATE SET action='set_ad_message', created_at=NOW()
            """, (admin_id,))
        await safe_tg("sendMessage", {"chat_id": chat_id, "text": "✍️ Отправь следующим сообщением рекламный текст. Можно с форматированием и Premium Emoji. Он будет публиковаться в комментариях под каждым новым постом @RollVS.\n\nКнопка со ссылкой на StFlow добавится автоматически. Для отмены: /cancel"})
    elif command == "/previewad":
        ad = get_setting("ad_message")
        if not ad:
            await safe_tg("sendMessage", {"chat_id": chat_id, "text": "Рекламный текст ещё не задан. Используй /setad."})
        else:
            keyboard = {"inline_keyboard": [[{"text": AD_BUTTON_TEXT, "url": AD_BUTTON_URL, "style": "success", "icon_custom_emoji_id": "5388742170318499884"}]]}
            payload = {"chat_id": chat_id, "text": ad.get("text", ""), "reply_markup": keyboard}
            if ad.get("entities"):
                payload["entities"] = ad["entities"]
            await safe_tg("sendMessage", payload)
    elif command == "/resetad":
        with db_connect() as conn:
            conn.execute("DELETE FROM bot_settings WHERE key='ad_message'")
        await safe_tg("sendMessage", {"chat_id": chat_id, "text": "Рекламный текст удалён. Автопубликация приостановлена до следующей настройки через /setad."})
    elif command == "/cancel":
        with db_connect() as conn:
            conn.execute("DELETE FROM admin_sessions WHERE admin_id=%s", (admin_id,))
        await safe_tg("sendMessage", {"chat_id": chat_id, "text": "Ожидание нового текста отменено."})
    elif command == "/resettext":
        with db_connect() as conn:
            conn.execute("DELETE FROM bot_settings WHERE key='win_message'")
        await safe_tg("sendMessage", {"chat_id": chat_id, "text": "↩️ Возвращён стандартный текст победы."})
    elif command == "/preview":
        custom = get_custom_win_message()
        if custom:
            await send_bear_photo(chat_id, custom.get("text", ""), custom.get("entities"))
        else:
            await send_bear_photo(chat_id,
                "🎉 Поздравляем!\nТебе выпал Мишка! Администратор свяжется с тобой для выдачи подарка.")
    elif command == "/issued":
        parts = text_value.split()
        if len(parts) != 2 or not parts[1].isdigit():
            await safe_tg("sendMessage", {
                "chat_id": chat_id,
                "text": "Формат: /issued НОМЕР_ЗАЯВКИ"
            })
            return
        win_id = int(parts[1])
        with db_connect() as conn:
            row = conn.execute(
                "UPDATE wins SET status='issued', updated_at=NOW() "
                "WHERE id=%s AND status='approved' AND is_test=FALSE RETURNING telegram_user_id",
                (win_id,)
            ).fetchone()
        reply = f"✅ Заявка №{win_id} отмечена как выданная." if row else (
            "Не нашёл одобренную заявку с таким номером."
        )
        await safe_tg("sendMessage", {"chat_id": chat_id, "text": reply})

async def handle_update(update: dict):
    if "subscription" in update:
        subscription = update["subscription"]
        user_id = int((subscription.get("user") or {}).get("id", 0))
        payload = subscription.get("invoice_payload", "")
        state = subscription.get("state", "")
        try:
            prefix, owner_value, _price = str(payload).split(":")
            payload_owner = int(owner_value)
        except (TypeError, ValueError):
            payload_owner = 0
            prefix = ""
        if prefix == "mirror_subscribe" and payload_owner == user_id and state in ("active", "canceled", "failed"):
            with mirror_platform.db() as conn:
                conn.execute("SET search_path TO public")
                conn.execute(
                    """UPDATE mirror_subscriptions SET status=%s,updated_at=NOW()
                       WHERE owner_id=%s AND invoice_payload=%s""",
                    (state, user_id, payload)
                )
            labels = {
                "active": "Автопродление подписки снова включено.",
                "canceled": "Автопродление отменено. Доступ сохранится до конца оплаченного периода.",
                "failed": "Telegram не смог списать оплату за продление. Доступ сохранится до даты окончания текущего периода."
            }
            await safe_tg("sendMessage", {"chat_id": user_id, "text": labels[state]})
        return
    if "pre_checkout_query" in update:
        query = update["pre_checkout_query"]
        user_id = int((query.get("from") or {}).get("id", 0))
        payload = query.get("invoice_payload", "")
        is_subscription = mirror_platform.validate_subscription_payment(
            payload, user_id, query.get("currency", ""), query.get("total_amount", 0)
        )
        is_legacy_setup = mirror_platform.validate_mirror_payment(
            payload, user_id, query.get("currency", ""), query.get("total_amount", 0)
        )
        valid = bool((is_subscription or is_legacy_setup) and mirror_platform.encryption_ready())
        if valid and is_subscription:
            current = mirror_platform.get_subscription(user_id)
            valid = not current or current["expires_at"].timestamp() <= __import__("time").time()
        if valid and is_legacy_setup and (mirror_platform.find_owner_bot(user_id) or mirror_platform.get_state(user_id)):
            valid = False
        await safe_tg("answerPreCheckoutQuery", {"pre_checkout_query_id": query["id"], "ok": valid,
            "error_message": "Подписка уже активна либо подключение не завершено. Повторная оплата не требуется." if not valid else None})
        return
    if "callback_query" in update:
        callback = update["callback_query"]
        data = callback.get("data", "")
        actor_id = int((callback.get("from") or {}).get("id", 0))
        if data == "mirror:buy" and TENANT_SCHEMA.get() is None:
            if not mirror_platform.encryption_ready():
                await safe_tg("sendMessage", {"chat_id": actor_id,
                    "text": "Создание зеркал пока не включено: администратору нужно добавить MIRROR_TOKEN_ENCRYPTION_KEY в Render. Оплату пока не принимаю."})
                await safe_tg("answerCallbackQuery", {"callback_query_id": callback["id"], "text": "Настройка сервера ещё не завершена."})
                return
            link = await mirror_platform.create_invoice(BOT_TOKEN, actor_id)
            setup_price = mirror_platform.get_price()
            await safe_tg("sendMessage", {"chat_id": actor_id,
                "text": f"Разовая оплата подключения зеркала: {setup_price} ⭐.",
                "reply_markup": {"inline_keyboard": [[{"text": f"Оплатить {setup_price} ⭐", "url": link}]]}})
            await safe_tg("answerCallbackQuery", {"callback_query_id": callback["id"]})
            return
        if data == "mirror:subscription" and TENANT_SCHEMA.get() is None:
            if not mirror_platform.encryption_ready():
                await safe_tg("answerCallbackQuery", {"callback_query_id": callback["id"], "text": "Подключение временно недоступно. Напиши /paysupport."})
                return
            if not mirror_platform.find_owner_bot(actor_id):
                await safe_tg("answerCallbackQuery", {"callback_query_id": callback["id"], "text": "Сначала подключи зеркало через /start."})
                return
            sub = mirror_platform.get_subscription(actor_id)
            if sub and sub["expires_at"].timestamp() > time.time():
                expiry_text = sub["expires_at"].strftime("%d.%m.%Y")
                if sub["status"] == "canceled":
                    state_label = "автопродление отключено"
                    buttons = [[{"text": "Включить автопродление", "callback_data": "mirror:subscription_resume"}]]
                elif sub["status"] == "failed":
                    state_label = "Telegram не смог списать оплату за продление"
                    buttons = []
                else:
                    state_label = "автопродление включено"
                    buttons = [[{"text": "Отменить автопродление", "callback_data": "mirror:subscription_cancel"}]]
                await safe_tg("sendMessage", {"chat_id": actor_id,
                    "text": f"📅 Подписка действует до {expiry_text}.\nСтатус: {state_label}. Доступ сохранится до окончания оплаченного периода.",
                    "reply_markup": {"inline_keyboard": buttons}})
            else:
                link = await mirror_platform.create_subscription_invoice(BOT_TOKEN, actor_id)
                price = mirror_platform.get_subscription_price()
                await safe_tg("sendMessage", {"chat_id": actor_id,
                    "text": f"Подключи зеркало за {price} ⭐ на 30 дней. Подписка будет автоматически продлеваться каждый месяц.",
                    "reply_markup": {"inline_keyboard": [[{"text": f"Оформить подписку — {price} ⭐", "url": link}]]}})
            await safe_tg("answerCallbackQuery", {"callback_query_id": callback["id"]})
            return
        if data == "mirror:subscription_resume" and TENANT_SCHEMA.get() is None:
            sub = mirror_platform.get_subscription(actor_id)
            if not sub or sub["expires_at"].timestamp() <= time.time():
                await safe_tg("answerCallbackQuery", {"callback_query_id": callback["id"], "text": "Подписка уже закончилась. Оформи новую через /start."})
                return
            result = await safe_tg("editUserStarSubscription", {
                "user_id": actor_id,
                "telegram_payment_charge_id": sub["telegram_charge_id"],
                "is_canceled": False
            })
            if result:
                with mirror_platform.db() as conn:
                    conn.execute("SET search_path TO public")
                    conn.execute("UPDATE mirror_subscriptions SET status='active',updated_at=NOW() WHERE owner_id=%s", (actor_id,))
                await safe_tg("answerCallbackQuery", {"callback_query_id": callback["id"], "text": "Автопродление снова включено."})
            else:
                await safe_tg("answerCallbackQuery", {"callback_query_id": callback["id"], "text": "Не удалось включить автопродление. Напиши /paysupport."})
            return
        if data == "mirror:subscription_cancel" and TENANT_SCHEMA.get() is None:
            sub = mirror_platform.get_subscription(actor_id)
            if not sub or sub["expires_at"].timestamp() <= time.time():
                await safe_tg("answerCallbackQuery", {"callback_query_id": callback["id"], "text": "Активная подписка не найдена."})
                return
            result = await safe_tg("editUserStarSubscription", {
                "user_id": actor_id,
                "telegram_payment_charge_id": sub["telegram_charge_id"],
                "is_canceled": True
            })
            if result:
                with mirror_platform.db() as conn:
                    conn.execute("SET search_path TO public")
                    conn.execute("UPDATE mirror_subscriptions SET status='canceled',updated_at=NOW() WHERE owner_id=%s", (actor_id,))
                await safe_tg("answerCallbackQuery", {"callback_query_id": callback["id"], "text": "Автопродление отменено. Доступ сохранится до конца оплаченного периода."})
            else:
                await safe_tg("answerCallbackQuery", {"callback_query_id": callback["id"], "text": "Не удалось отменить автопродление. Напиши /paysupport."})
            return
        if data == "mirror:connect" and TENANT_SCHEMA.get():
            await safe_tg("answerCallbackQuery", {"callback_query_id": callback["id"]})
            await safe_tg("sendMessage", {"chat_id": actor_id,
                "text": "Добавь своего бота в нужную группу, назначь администратором, затем отправь в этой группе команду /connect."})
            return
        if data == "mirror:cancel" and TENANT_SCHEMA.get() is None:
            row = mirror_platform.find_owner_bot(actor_id)
            if not row:
                await safe_tg("answerCallbackQuery", {"callback_query_id": callback["id"], "text": "Активное зеркало не найдено."})
                return
            await safe_tg("answerCallbackQuery", {"callback_query_id": callback["id"]})
            await safe_tg("sendMessage", {"chat_id": actor_id,
                "text": f"⚠️ Полностью удалить зеркало @{row['username']}? Будут удалены настройки, статистика, розыгрыши и все данные. Бот покинет подключённые группы. Это действие необратимо.",
                "reply_markup": {"inline_keyboard": [[{"text": "🗑 Да, удалить полностью", "callback_data": "mirror:cancel_confirm"}], [{"text": "↩️ Нет, оставить", "callback_data": "mirror:cancel_back"}]]}})
            return
        if data == "mirror:cancel_back" and TENANT_SCHEMA.get() is None:
            await safe_tg("answerCallbackQuery", {"callback_query_id": callback["id"], "text": "Удаление отменено."})
            return
        if data == "mirror:cancel_confirm" and TENANT_SCHEMA.get() is None:
            await safe_tg("answerCallbackQuery", {"callback_query_id": callback["id"], "text": "Удаляю зеркало..."})
            row = mirror_platform.find_owner_bot(actor_id)
            if not row:
                await safe_tg("sendMessage", {"chat_id": actor_id, "text": "Активное зеркало не найдено."})
                return
            bot_id = int(row["bot_id"])
            task = MIRROR_TIMER_TASKS.pop(bot_id, None)
            if task and not task.done():
                task.cancel()
            try:
                sub = mirror_platform.get_subscription(actor_id)
                if sub and sub["status"] != "canceled" and sub["expires_at"].timestamp() > time.time():
                    canceled = await safe_tg("editUserStarSubscription", {
                        "user_id": actor_id,
                        "telegram_payment_charge_id": sub["telegram_charge_id"],
                        "is_canceled": True
                    })
                    if not canceled:
                        raise RuntimeError("Не удалось отключить автопродление подписки. Удаление остановлено.")
                    with mirror_platform.db() as conn:
                        conn.execute("SET search_path TO public")
                        conn.execute("UPDATE mirror_subscriptions SET status='canceled',updated_at=NOW() WHERE owner_id=%s",
                                     (actor_id,))
                await mirror_platform.delete_mirror(actor_id)
                await safe_tg("sendMessage", {"chat_id": actor_id,
                    "text": f"🗑 Зеркало @{row['username']} полностью удалено. Все его данные удалены, бот отключён от подключённых групп. Создать новое можно через /start."})
            except Exception as exc:
                # If deletion was aborted before registry removal, restore its timer.
                remaining = mirror_platform.find_bot(bot_id)
                if remaining:
                    start_mirror_timer(remaining)
                log.error("Mirror deletion failed for owner %s (%s)", actor_id, type(exc).__name__)
                await safe_tg("sendMessage", {"chat_id": actor_id,
                    "text": "Не удалось полностью удалить зеркало. Данные не следует считать удалёнными; обратись к администратору для проверки."})
            return
        await process_callback(callback)
        return
    message = update.get("message")
    if not message:
        return
    user_id = int((message.get("from") or {}).get("id", 0))
    text_value = (message.get("text") or "").strip()
    if message.get("chat", {}).get("type") == "private" and TENANT_SCHEMA.get() is None and not message.get("successful_payment"):
        command = text_value.split()[0].split("@")[0] if text_value else ""
        if command == "/paysupport":
            with db_connect() as conn:
                conn.execute("""INSERT INTO payment_support_sessions(user_id) VALUES(%s)
                    ON CONFLICT(user_id) DO UPDATE SET created_at=NOW()""", (user_id,))
            await safe_tg("sendMessage", {"chat_id": message["chat"]["id"],
                "text": "💬 Опиши проблему с оплатой следующим сообщением. Я передам обращение администратору. Для отмены отправь /cancel."})
            return
        with db_connect() as conn:
            support = conn.execute("SELECT user_id FROM payment_support_sessions WHERE user_id=%s", (user_id,)).fetchone()
            if support:
                conn.execute("DELETE FROM payment_support_sessions WHERE user_id=%s", (user_id,))
        if support and (not text_value.startswith("/") or command == "/cancel"):
            if command == "/cancel":
                await safe_tg("sendMessage", {"chat_id": message["chat"]["id"], "text": "Обращение отменено."})
                return
            sender = message.get("from") or {}
            label = f"Обращение по оплате от user_id={user_id}"
            if sender.get("username"):
                label += f" (@{sender['username']})"
            delivered = False
            for admin_id in ADMIN_IDS:
                notice = await safe_tg("sendMessage", {"chat_id": admin_id, "text": label})
                copied = await safe_tg("copyMessage", {
                    "chat_id": admin_id, "from_chat_id": message["chat"]["id"],
                    "message_id": message["message_id"]
                })
                delivered = delivered or bool(notice and copied)
            await safe_tg("sendMessage", {"chat_id": message["chat"]["id"],
                "text": "✅ Обращение передано администратору." if delivered else
                        "Не удалось доставить обращение автоматически. Попробуй позже или отправь /paysupport ещё раз."})
            return
    if message.get("successful_payment") and TENANT_SCHEMA.get() is None:
        payment = message["successful_payment"]
        invoice_payload = payment.get("invoice_payload", "")
        if mirror_platform.validate_subscription_payment(
            invoice_payload, user_id, payment.get("currency", ""), payment.get("total_amount", 0)
        ):
            charge_id = payment.get("telegram_payment_charge_id")
            expires_unix = payment.get("subscription_expiration_date")
            if not payment.get("is_recurring") or not expires_unix or not charge_id:
                log.error("Subscription payment missing recurring metadata (owner=%s)", user_id)
                with mirror_platform.db() as conn:
                    conn.execute("SET search_path TO public")
                    conn.execute(
                        """INSERT INTO mirror_payments(owner_id,telegram_charge_id,provider_charge_id,stars,status,payment_type)
                           VALUES(%s,%s,%s,%s,'needs_review','subscription')
                           ON CONFLICT(telegram_charge_id) DO NOTHING""",
                        (user_id, charge_id or f"missing-{user_id}-{int(time.time())}",
                         payment.get("provider_payment_charge_id"), int(payment.get("total_amount", 0)))
                    )
                await safe_tg("sendMessage", {"chat_id": message["chat"]["id"],
                    "text": "Платёж получен, но Telegram не передал данные подписки. Напиши /paysupport — мы проверим оплату вручную."})
                return
            existing_bot = mirror_platform.find_owner_bot(user_id)
            if not existing_bot:
                refunded = await safe_tg("refundStarPayment", {
                    "user_id": user_id, "telegram_payment_charge_id": charge_id
                })
                await safe_tg("sendMessage", {"chat_id": message["chat"]["id"],
                    "text": "Подписка оформляется только для уже подключённого зеркала. "
                            + ("Оплата автоматически возвращена." if refunded else
                               "Не удалось подтвердить возврат. Напиши /paysupport.")})
                return
            duplicate = False
            duplicate_subscription = False
            is_first = bool(payment.get("is_first_recurring"))
            expiry = int(expires_unix)
            _, owner_value, price_value = invoice_payload.split(":")
            price = int(price_value)
            with mirror_platform.db() as conn:
                conn.execute("SET search_path TO public")
                conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 81472531))", (str(user_id),))
                current_sub = conn.execute(
                    "SELECT expires_at FROM mirror_subscriptions WHERE owner_id=%s FOR UPDATE",
                    (user_id,)
                ).fetchone()
                duplicate_subscription = bool(
                    is_first and current_sub and current_sub["expires_at"].timestamp() > time.time()
                )
                inserted = conn.execute(
                    """INSERT INTO mirror_payments(owner_id,telegram_charge_id,provider_charge_id,stars,status,payment_type)
                       VALUES(%s,%s,%s,%s,%s,'subscription')
                       ON CONFLICT(telegram_charge_id) DO NOTHING RETURNING id""",
                    (user_id, charge_id, payment.get("provider_payment_charge_id"),
                     int(payment["total_amount"]), "refund_pending" if duplicate_subscription else "paid")
                ).fetchone()
                if inserted and not duplicate_subscription:
                    conn.execute(
                        """INSERT INTO mirror_subscriptions(owner_id,invoice_payload,telegram_charge_id,status,expires_at,price_stars)
                           VALUES(%s,%s,%s,'active',to_timestamp(%s),%s)
                           ON CONFLICT(owner_id) DO UPDATE SET
                             invoice_payload=EXCLUDED.invoice_payload,
                             telegram_charge_id=CASE WHEN %s THEN EXCLUDED.telegram_charge_id
                                                     ELSE mirror_subscriptions.telegram_charge_id END,
                             status='active',
                             expires_at=GREATEST(mirror_subscriptions.expires_at,EXCLUDED.expires_at),
                             price_stars=EXCLUDED.price_stars,
                             notice_sent_at=NULL, updated_at=NOW()""",
                        (user_id, invoice_payload, charge_id, expiry, price, is_first)
                    )
                    existing_bot = conn.execute(
                        "SELECT id FROM mirror_bots WHERE owner_id=%s AND status='active' LIMIT 1",
                        (user_id,)
                    ).fetchone()
                    onboarding = conn.execute(
                        "SELECT state FROM mirror_onboarding WHERE owner_id=%s", (user_id,)
                    ).fetchone()
                    if not existing_bot and not onboarding:
                        conn.execute(
                            """INSERT INTO mirror_onboarding(owner_id,state,payload)
                               VALUES(%s,'await_bot_token','{}'::jsonb)
                               ON CONFLICT(owner_id) DO UPDATE SET state='await_bot_token',
                               payload='{}'::jsonb,updated_at=NOW()""",
                            (user_id,)
                        )
                else:
                    duplicate = True
            if duplicate:
                await safe_tg("sendMessage", {"chat_id": message["chat"]["id"],
                    "text": "Этот платёж за подписку уже был обработан."})
                return
            if duplicate_subscription:
                canceled = await safe_tg("editUserStarSubscription", {
                    "user_id": user_id,
                    "telegram_payment_charge_id": charge_id,
                    "is_canceled": True
                })
                refunded = await safe_tg("refundStarPayment", {
                    "user_id": user_id, "telegram_payment_charge_id": charge_id
                }) if canceled else False
                with mirror_platform.db() as conn:
                    conn.execute("SET search_path TO public")
                    conn.execute(
                        "UPDATE mirror_payments SET status=%s WHERE telegram_charge_id=%s",
                        ("refunded" if refunded else "refund_pending", charge_id)
                    )
                await safe_tg("sendMessage", {"chat_id": message["chat"]["id"],
                    "text": "Похоже, была оформлена вторая параллельная подписка. "
                            + ("Лишняя подписка отменена, оплата возвращена." if refunded else
                               "Не удалось автоматически отменить и вернуть лишнюю подписку. Напиши /paysupport.")})
                return
            existing_bot = mirror_platform.find_owner_bot(user_id)
            if existing_bot:
                start_mirror_timer(existing_bot)
                expiry_text = __import__("datetime").datetime.fromtimestamp(expiry).strftime("%d.%m.%Y")
                await safe_tg("sendMessage", {"chat_id": message["chat"]["id"],
                    "text": f"✅ Подписка активирована до {expiry_text}. Зеркало @{existing_bot['username']} теперь работает. Открой бота и подключи свою группу.",
                    "reply_markup": {"inline_keyboard": [[{"text": "Открыть своё зеркало", "url": f"https://t.me/{existing_bot['username']}?start=connect"}]]}})
            return
        if not mirror_platform.validate_mirror_payment(
            payment.get("invoice_payload", ""), user_id,
            payment.get("currency", ""), payment.get("total_amount", 0)
        ):
            log.warning("Rejected mirror payment with invalid owner, currency or amount (user=%s)", user_id)
            return
        charge_id = payment["telegram_payment_charge_id"]
        duplicate_payment = False
        with mirror_platform.db() as conn:
            conn.execute("SET search_path TO public")
            # Serialize payments for one owner so two invoices cannot create two paid onboardings.
            conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 81472531))", (str(user_id),))
            owned = conn.execute(
                "SELECT id FROM mirror_bots WHERE owner_id=%s AND status='active' LIMIT 1",
                (user_id,)
            ).fetchone()
            state = conn.execute(
                "SELECT state FROM mirror_onboarding WHERE owner_id=%s",
                (user_id,)
            ).fetchone()
            duplicate_payment = bool(owned or (state and state["state"] == "await_bot_token"))
            inserted = conn.execute(
                """INSERT INTO mirror_payments(owner_id,telegram_charge_id,provider_charge_id,stars,status)
                   VALUES(%s,%s,%s,%s,%s) ON CONFLICT(telegram_charge_id) DO NOTHING
                   RETURNING id""",
                (user_id, charge_id, payment.get("provider_payment_charge_id"),
                 int(payment["total_amount"]), "refund_pending" if duplicate_payment else "paid")
            ).fetchone()
            if inserted and not duplicate_payment:
                conn.execute(
                    """INSERT INTO mirror_onboarding(owner_id,state,payload)
                       VALUES(%s,'await_bot_token','{}'::jsonb)
                       ON CONFLICT(owner_id) DO UPDATE SET state=EXCLUDED.state,
                       payload=EXCLUDED.payload,updated_at=NOW()""",
                    (user_id,)
                )
        if not inserted:
            # A previous notification may have failed after the payment was committed.
            state = mirror_platform.get_state(user_id)
            if state and state["state"] == "await_bot_token" and not mirror_platform.find_owner_bot(user_id):
                await safe_tg("sendMessage", {"chat_id": message["chat"]["id"],
                    "text": "⭐ Оплата уже учтена. Пришли токен своего бота из @BotFather одним сообщением. Сообщение с токеном будет удалено."})
            else:
                await safe_tg("sendMessage", {"chat_id": message["chat"]["id"],
                    "text": "Этот платёж уже был обработан."})
            return
        if duplicate_payment:
            refunded = await safe_tg("refundStarPayment", {
                "user_id": user_id, "telegram_payment_charge_id": charge_id
            })
            with mirror_platform.db() as conn:
                conn.execute("SET search_path TO public")
                conn.execute(
                    "UPDATE mirror_payments SET status=%s WHERE telegram_charge_id=%s",
                    ("refunded" if refunded else "refund_pending", charge_id)
                )
            await safe_tg("sendMessage", {"chat_id": message["chat"]["id"],
                "text": "У тебя уже есть активное зеркало или ранее оплачено подключение. "
                        + ("Повторный платёж автоматически возвращён." if refunded else
                           "Не удалось автоматически подтвердить возврат. Напиши /paysupport; платёж сохранён для проверки.")})
            return
        await safe_tg("sendMessage", {"chat_id": message["chat"]["id"],
            "text": "⭐ Оплата получена! Пришли токен своего бота из @BotFather одним сообщением. Я проверю его и подключу зеркало. Сообщение с токеном будет удалено; если оно останется в чате, удали его вручную и перевыпусти токен в BotFather."})
        return
    if message.get("chat", {}).get("type") == "private" and TENANT_SCHEMA.get() is None:
        state = mirror_platform.get_state(user_id)
        if state and state["state"] == "await_bot_token":
            # Delete the incoming secret before making any network/API calls with it.
            deleted = await safe_tg("deleteMessage", {
                "chat_id": message["chat"]["id"],
                "message_id": message["message_id"]
            })
            if not deleted:
                await safe_tg("sendMessage", {"chat_id": message["chat"]["id"],
                    "text": "Не удалось безопасно удалить сообщение с токеном, поэтому я не буду его обрабатывать. Удали сообщение вручную, отзови этот токен через @BotFather и пришли новый после повторного запуска подключения."})
                return
            if not text_value:
                await safe_tg("sendMessage", {"chat_id": message["chat"]["id"],
                    "text": "Не вижу токен в сообщении. Пришли токен из @BotFather одним текстовым сообщением."})
                return
            try:
                info, schema = await mirror_platform.register_bot(user_id, text_value)
                mirror_platform.clear_state(user_id)
                mirror_row = mirror_platform.find_bot(int(info["id"]))
                if mirror_platform.subscription_has_access(user_id):
                    start_mirror_timer(mirror_row)
                    sub = mirror_platform.get_subscription(user_id)
                    expiry_text = sub["expires_at"].strftime("%d.%m.%Y")
                    await safe_tg("sendMessage", {"chat_id": message["chat"]["id"],
                        "text": f"✅ Бот @{info.get('username')} подключён! Твоя подписка уже действует до {expiry_text}. Можешь подключать группу.",
                        "reply_markup": {"inline_keyboard": [[
                            {"text": "Открыть своё зеркало", "url": f"https://t.me/{info.get('username')}?start=connect"}
                        ]]}})
                else:
                    sub_link = await mirror_platform.create_subscription_invoice(BOT_TOKEN, user_id)
                    monthly_price = mirror_platform.get_subscription_price()
                    await safe_tg("sendMessage", {"chat_id": message["chat"]["id"],
                        "text": f"✅ Бот @{info.get('username')} подключён!\n\nОстался последний шаг — оформить подписку: {monthly_price} ⭐ за 30 дней. Автопродление можно отменить в любой момент. После оплаты откроется подключение группы.",
                        "reply_markup": {"inline_keyboard": [
                            [{"text": f"Оформить подписку — {monthly_price} ⭐ / 30 дней", "url": sub_link}],
                            [{"text": "Открыть своё зеркало", "url": f"https://t.me/{info.get('username')}?start=connect"}]
                        ]}})
            except Exception as exc:
                # Never log or echo exception text: HTTP client errors may contain the bot token URL.
                log.error("Mirror bot registration failed for owner %s (%s)", user_id, type(exc).__name__)
                try:
                    preserved = mirror_platform.find_owner_bot(user_id)
                except Exception:
                    preserved = None
                if preserved:
                    reply = ("Запись зеркала сохранена. Не отправляй токен повторно. "
                             "Открой /start, чтобы проверить состояние зеркала и получить ссылку подписки; "
                             "если проблема останется, напиши /paysupport.")
                else:
                    reply = ("Не получилось подключить бота. Проверь токен в @BotFather и пришли его ещё раз. "
                             "Если сообщение с токеном осталось в чате, удали его и перевыпусти токен в BotFather.")
                await safe_tg("sendMessage", {"chat_id": message["chat"]["id"], "text": reply})
            return
        if text_value.startswith("/start"):
            state = mirror_platform.get_state(user_id)
            if state and state["state"] == "await_bot_token" and not mirror_platform.find_owner_bot(user_id):
                await safe_tg("sendMessage", {"chat_id": message["chat"]["id"],
                    "text": "⭐ Оплата создания зеркала уже учтена. Пришли токен своего бота из @BotFather одним сообщением. Сообщение с токеном будет удалено автоматически."})
                return
            owned = mirror_platform.find_owner_bot(user_id)
            chat_button = {"text": "💬 Наш чат", "url": f"https://t.me/{GROUP_CHAT_USERNAME}"}
            stars_button = {"text": AD_BUTTON_TEXT, "url": AD_BUTTON_URL, "style": "success", "icon_custom_emoji_id": "5388742170318499884"}
            if owned:
                sub = mirror_platform.get_subscription(user_id)
                has_access = mirror_platform.subscription_has_access(user_id)
                if has_access:
                    expiry_text = sub["expires_at"].strftime("%d.%m.%Y")
                    intro = (
                        f"🤖 Твоё зеркало @{owned['username']} подключено.\n"
                        f"📅 Подписка действует до {expiry_text}.\n\n"
                        "Здесь можно управлять подпиской или удалить зеркало."
                    )
                    subscription_label = "⚙️ Управление подпиской"
                else:
                    if sub:
                        reason = "срок подписки закончился"
                    else:
                        reason = "подписка ещё не оформлена"
                    intro = (
                        f"🤖 Твоё зеркало @{owned['username']} сохранено, но {reason}.\n\n"
                        "Оформи подписку, чтобы пользоваться зеркалом. Все данные сохранены."
                    )
                    subscription_label = "🔄 Оформить / возобновить подписку"
                buttons = [
                    [{"text": subscription_label, "callback_data": "mirror:subscription"}],
                    [{"text": "🗑 Отменить и удалить зеркало", "callback_data": "mirror:cancel"}],
                    [chat_button],
                    [stars_button],
                ]
                await safe_tg("sendMessage", {"chat_id": message["chat"]["id"],
                    "text": intro, "reply_markup": {"inline_keyboard": buttons}})
            else:
                price = mirror_platform.get_price()
                buttons = [
                    [{"text": f"🟢 Создать своего бота — {price} ⭐",
                      "callback_data": "mirror:buy", "style": "success", "icon_custom_emoji_id": "5388742170318499884"}],
                    [chat_button],
                    [stars_button],
                ]
                intro = (
                    f'<tg-emoji emoji-id="5255850874248399164">🐶</tg-emoji> Привет! Я бот для розыгрыша подарков в чате @{GROUP_CHAT_USERNAME}.\n\n'
                    'Общайся в чате — возможно, именно тебе улыбнётся удача! '
                    '<tg-emoji emoji-id="5195111279244619776">🍀</tg-emoji>\n\n'
                    '----------------------------------------\n\n'
                    '📌 Хочешь создать собственное зеркало?\n\n'
                    '<blockquote expandable>У зеркала будет отдельное управление и свои настройки. '
                    'Подключи своего бота, добавь его администратором в свою группу — и можно пользоваться!</blockquote>\n\n'
                    f'Разовая стоимость подключения: {price} <tg-emoji emoji-id="5388742170318499884">⭐</tg-emoji>. После подключения потребуется подписка на обслуживание.'
                )
                await safe_tg("sendMessage", {"chat_id": message["chat"]["id"],
                    "text": intro, "parse_mode": "HTML",
                    "reply_markup": {"inline_keyboard": buttons}})
            return

    if TENANT_SCHEMA.get() and message.get("chat", {}).get("type") in ("group", "supergroup"):
        if text_value and text_value.split()[0].split("@")[0] == "/connect":
            try:
                await mirror_platform.link_chat(message["chat"], user_id, int(TENANT_SLUG.get()))
                await safe_tg("sendMessage", {"chat_id": message["chat"]["id"],
                    "text": "✅ Этот чат подключён к зеркалу! Управление доступно владельцу в личном чате с ботом."})
            except ValueError as exc:
                await safe_tg("sendMessage", {"chat_id": message["chat"]["id"], "text": str(exc)[:300]})
            except Exception as exc:
                log.warning("Mirror chat linking failed: bot=%s (%s)",
                            TENANT_SLUG.get(), type(exc).__name__)
                await safe_tg("sendMessage", {"chat_id": message["chat"]["id"],
                    "text": "Не удалось проверить подключение группы через Telegram. Проверь права бота и попробуй ещё раз."})
            return
    if message.get("chat", {}).get("type") == "private":
        if TENANT_SCHEMA.get() and text_value.startswith("/start"):
            await safe_tg("sendMessage", {"chat_id": message["chat"]["id"],
                "text": "Добро пожаловать в твоё зеркало! Подключи свою группу, чтобы начать работу.",
                "reply_markup": {"inline_keyboard": [[{"text": "➕ Подключить свой чат", "callback_data": "mirror:connect"}]]}})
            return
        await process_private_command(message)
    else:
        await process_message(message)

async def run_mirror_timer(row):
    tokens = mirror_platform.tenant_context(row)
    try:
        await star_battle_timer_loop()
    finally:
        mirror_platform.reset_context(tokens)

def start_mirror_timer(row):
    if not mirror_platform.subscription_has_access(int(row["owner_id"])):
        return None
    bot_id = int(row["bot_id"])
    previous = MIRROR_TIMER_TASKS.get(bot_id)
    if previous and not previous.done():
        previous.cancel()
    task = asyncio.create_task(run_mirror_timer(row))
    MIRROR_TIMER_TASKS[bot_id] = task
    return task


@app.on_event("startup")
async def startup():
    init_db()
    if not WEBHOOK_URL:
        raise RuntimeError("Set WEBHOOK_URL or deploy on Render with RENDER_EXTERNAL_URL available")
    mirror_platform.init_registry()
    await tg("setWebhook", {
        "url": f"{WEBHOOK_URL}/telegram/webhook",
        "secret_token": WEBHOOK_SECRET,
        "allowed_updates": ["message", "channel_post", "callback_query", "pre_checkout_query", "subscription"],
        "drop_pending_updates": False
    })
    asyncio.create_task(star_battle_timer_loop())
    mirror_admin_commands = [
        {"command": "start", "description": "Открыть меню бота"},
        {"command": "panel", "description": "Панель управления"}
    ]
    for mirror_row in mirror_platform.list_active_bots():
        # Expired or unpaid mirrors remain stored but their features and timers stay disabled.
        if not mirror_platform.subscription_has_access(int(mirror_row["owner_id"])):
            continue
        # Track timer tasks so mirror deletion can cancel them deterministically.
        start_mirror_timer(mirror_row)
        # Keep each mirror's Telegram command menu in sync with the shared app.
        mirror_tokens = mirror_platform.tenant_context(mirror_row)
        try:
            await safe_tg("setMyCommands", {
                "commands": mirror_admin_commands,
                "scope": {"type": "chat", "chat_id": int(mirror_row["owner_id"])}
            })
        except Exception as exc:
            log.warning("Could not sync command menu for mirror %s (%s)",
                        mirror_row["bot_id"], type(exc).__name__)
        finally:
            mirror_platform.reset_context(mirror_tokens)

    # Payment support is available to every user; admin commands remain scoped below.
    await safe_tg("setMyCommands", {"commands": [
        {"command": "start", "description": "Открыть меню бота"},
        {"command": "paysupport", "description": "Помощь с оплатой"}
    ]})
    # Show the admin command menu in each configured administrator's private chat.
    admin_commands = [
        {"command": "start", "description": "Открыть меню администратора"},
        {"command": "panel", "description": "Открыть панель управления"},
        {"command": "mirrorprice", "description": "Изменить разовую цену подключения (админ)"},
        {"command": "mirrorsubprice", "description": "Изменить цену подписки (админ)"},
        {"command": "refundmirror", "description": "Вернуть оплату зеркала (админ)"},
        {"command": "emojipreview", "description": "Показать Premium Emoji из наборов"}
    ]
    for admin_id in ADMIN_IDS:
        await safe_tg("setMyCommands", {
            "commands": admin_commands,
            "scope": {"type": "chat", "chat_id": admin_id}
        })

    log.info("Webhook registered; admin commands configured for %s chats", len(ADMIN_IDS))

@app.get("/")
async def root():
    return {"ok": True, "service": "potrahyskibot"}

@app.get("/health")
async def health():
    return {"ok": True}

@app.post("/telegram/webhook")
async def telegram_webhook(request: Request):
    supplied = request.headers.get("X-Telegram-Bot-Api-Secret-Token", "")
    if not hmac.compare_digest(supplied, WEBHOOK_SECRET):
        raise HTTPException(status_code=403, detail="Invalid webhook secret")

    update = await request.json()
    update_id = update.get("update_id")
    if update_id is None:
        return JSONResponse({"ok": True})

    # Telegram may retry updates; the primary key prevents duplicate raffle draws.
    with db_connect() as conn:
        inserted = conn.execute(
            "INSERT INTO processed_updates(update_id) VALUES (%s) "
            "ON CONFLICT DO NOTHING RETURNING update_id",
            (update_id,)
        ).fetchone()

    if inserted:
        try:
            await handle_update(update)
        except Exception:
            # Remove the idempotency marker so Telegram's retry can process it again.
            with db_connect() as conn:
                conn.execute("DELETE FROM processed_updates WHERE update_id=%s", (update_id,))
            log.exception("Update processing failed: %s", update_id)
            raise HTTPException(status_code=500, detail="Update processing failed")

    return JSONResponse({"ok": True})

@app.post("/telegram/mirror/{bot_id}")
async def mirror_telegram_webhook(bot_id: str, request: Request):
    row = mirror_platform.bot_from_slug(bot_id)
    if not row:
        raise HTTPException(status_code=404, detail="Unknown mirror bot")
    supplied = request.headers.get("X-Telegram-Bot-Api-Secret-Token", "")
    if not hmac.compare_digest(supplied, row["webhook_secret"]):
        raise HTTPException(status_code=403, detail="Invalid webhook secret")
    if not mirror_platform.subscription_has_access(int(row["owner_id"])):
        if mirror_platform.claim_expired_subscription_notice(int(row["owner_id"])):
            await safe_tg("sendMessage", {"chat_id": int(row["owner_id"]),
                "text": "⏳ Срок подписки на зеркало закончился. Бот временно приостановлен, данные сохранены. Оформи подписку через /start, чтобы продолжить работу."})
        return JSONResponse({"ok": True})
    tokens = mirror_platform.tenant_context(row)
    try:
        update = await request.json()
        update_id = update.get("update_id")
        if update_id is None:
            return JSONResponse({"ok": True})
        with db_connect() as conn:
            inserted = conn.execute(
                "INSERT INTO processed_updates(update_id) VALUES (%s) ON CONFLICT DO NOTHING RETURNING update_id",
                (update_id,)
            ).fetchone()
        if inserted:
            try:
                await handle_update(update)
            except Exception:
                with db_connect() as conn:
                    conn.execute("DELETE FROM processed_updates WHERE update_id=%s", (update_id,))
                # Do not print tracebacks from tenant handlers: Telegram exceptions may
                # contain the mirror bot token in their request URL.
                log.error("Mirror update processing failed: bot=%s update=%s (%s)",
                          bot_id, update_id, type(__import__("sys").exc_info()[1]).__name__)
                raise HTTPException(status_code=500, detail="Mirror update processing failed")
        return JSONResponse({"ok": True})
    finally:
        mirror_platform.reset_context(tokens)
