import os
import json
import hmac
import random
import logging
from pathlib import Path
from contextlib import contextmanager
from typing import Any

import httpx
import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from fastapi import FastAPI, Request, HTTPException
from fastapi.responses import JSONResponse

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("potrahyskibot")

BOT_TOKEN = os.environ["BOT_TOKEN"].strip()
DATABASE_URL = os.environ["DATABASE_URL"].strip()
WEBHOOK_SECRET = os.environ["WEBHOOK_SECRET"].strip()
WEBHOOK_URL = (os.getenv("WEBHOOK_URL") or os.getenv("RENDER_EXTERNAL_URL") or "").strip().rstrip("/")
GROUP_CHAT_USERNAME = os.getenv("GROUP_CHAT_USERNAME", "RollVSchat").strip().lstrip("@").lower()
CHANNEL_USERNAME = os.getenv("CHANNEL_USERNAME", "RollVS").strip().lstrip("@").lower()
AD_BUTTON_URL = "https://t.me/StFlow_bot?start=_tgr_4CwjyisxNDky"
AD_BUTTON_TEXT = os.getenv("AD_BUTTON_TEXT", "⭐ Купить звёзды")
ADMIN_IDS = {
    int(x.strip()) for x in os.getenv("ADMIN_IDS", "5258510791").split(",")
    if x.strip()
}
DEFAULT_WIN_CHANCE = float(os.getenv("WIN_CHANCE", "0.01"))
TEST_USERNAME = os.getenv("TEST_USERNAME", "rydolf111").strip().lstrip("@").lower()
DEFAULT_DAILY_WIN_LIMIT = 5
BEAR_IMAGE = Path(__file__).with_name("bear.png")
if not 0 <= DEFAULT_WIN_CHANCE <= 1:
    raise RuntimeError("WIN_CHANCE must be between 0 and 1")

API = f"https://api.telegram.org/bot{BOT_TOKEN}"
app = FastAPI(title="potrahyskibot")

def db_connect():
    return psycopg.connect(DATABASE_URL, row_factory=dict_row, connect_timeout=10)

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

async def tg(method: str, payload: dict[str, Any]):
    async with httpx.AsyncClient(timeout=20) as client:
        response = await client.post(f"{API}/{method}", json=payload)
        response.raise_for_status()
        data = response.json()
        if not data.get("ok"):
            raise RuntimeError(f"Telegram {method} failed: {data}")
        return data.get("result")

async def safe_tg(method: str, payload: dict[str, Any]):
    try:
        return await tg(method, payload)
    except Exception:
        log.exception("Telegram API call failed: %s", method)
        return None

def is_admin(user_id: int) -> bool:
    return user_id in ADMIN_IDS

async def send_admins(text: str, keyboard=None):
    for admin_id in ADMIN_IDS:
        payload = {"chat_id": admin_id, "text": text}
        if keyboard:
            payload["reply_markup"] = keyboard
        await safe_tg("sendMessage", payload)


async def send_bear_photo(chat_id: int, caption: str = "", caption_entities=None, keyboard=None, reply_to_message_id=None):
    """Send the bundled mascot image, preserving Telegram formatting/custom emoji entities."""
    if not BEAR_IMAGE.exists():
        log.error("Bear image is missing: %s", BEAR_IMAGE)
        return await safe_tg("sendMessage", {"chat_id": chat_id, "text": caption or "🧸"})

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
            with BEAR_IMAGE.open("rb") as image_file:
                response = await client.post(
                    f"{API}/sendPhoto",
                    data=data,
                    files={"photo": ("bear.png", image_file, "image/png")},
                )
            response.raise_for_status()
            result = response.json()
            if not result.get("ok"):
                raise RuntimeError(f"Telegram sendPhoto failed: {result}")
        # Telegram captions are limited to 1024 characters. Send longer text separately.
        if caption and len(caption) > 1024:
            payload = {"chat_id": chat_id, "text": caption}
            if caption_entities:
                payload["entities"] = caption_entities
            await safe_tg("sendMessage", payload)
        return result.get("result")
    except Exception:
        log.exception("Could not send bear image to chat %s", chat_id)
        return await safe_tg("sendMessage", {"chat_id": chat_id, "text": caption or "🧸"})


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
    keyboard = {"inline_keyboard": [[{"text": AD_BUTTON_TEXT, "url": AD_BUTTON_URL}]]}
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

async def process_message(message: dict):
    # Telegram forwards each channel post into its linked discussion group automatically.
    if await send_ad_comment(message):
        return
    chat = message.get("chat") or {}
    if chat.get("type") not in ("group", "supergroup"):
        return
    chat_username = (chat.get("username") or "").lower()
    if GROUP_CHAT_USERNAME and chat_username != GROUP_CHAT_USERNAME:
        return

    user = message.get("from") or {}
    if not user or user.get("is_bot") or not user.get("id"):
        return
    text_value = message.get("text") or message.get("caption") or ""
    if text_value.startswith("/"):
        if text_value.split()[0].split("@")[0] == "/stats" and is_admin(int(user["id"])):
            await show_stats(int(user["id"]))
        return
    if not (message.get("text") or message.get("caption")):
        return

    # @rydolf111 is a dedicated test account: every eligible message wins in test mode.
    # Test claims are marked separately and never count against the daily real-win limit.
    is_test = (user.get("username") or "").strip().lstrip("@").lower() == TEST_USERNAME
    if not is_test and random.random() >= get_win_chance():
        return

    with db_connect() as conn:
        # Serialize real-win inserts so simultaneous messages cannot exceed the daily cap.
        if not is_test:
            conn.execute("SELECT pg_advisory_xact_lock(735192846)")
            daily_limit = get_daily_win_limit()
            if daily_real_wins_count(conn) >= daily_limit:
                return
        row = conn.execute("""
            INSERT INTO wins
                (telegram_user_id, username, first_name, chat_id, chat_title, message_id, is_test)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            RETURNING id
        """, (
            user["id"], user.get("username"), user.get("first_name"),
            chat["id"], chat.get("title"), message["message_id"], is_test
        )).fetchone()
        win_id = row["id"]

    display = user_label(user)
    if is_test:
        announcement = (
            f"🧪 ТЕСТОВАЯ ПОБЕДА, {display}!\n"
            "Проверка работы розыгрыша. Реальный подарок не начисляется."
        )
        await send_bear_photo(
            chat["id"], announcement,
            reply_to_message_id=message["message_id"]
        )
    else:
        custom = get_custom_win_message()
        if custom:
            personalized_text, personalized_entities = personalize_win_message(custom, user)
            await send_bear_photo(
                chat["id"], personalized_text, personalized_entities,
                reply_to_message_id=message["message_id"]
            )
        else:
            announcement = (
                f"🎉 Поздравляем, {display}!\n"
                "Тебе выпал Мишка! Администратор свяжется с тобой для выдачи подарка."
            )
            await send_bear_photo(
                chat["id"], announcement,
                reply_to_message_id=message["message_id"]
            )

    # Личное уведомление обычному победителю возможно только если он ранее запускал бота.
    if not is_test:
        await safe_tg("sendMessage", {
            "chat_id": user["id"],
            "text": f"🎉 Поздравляем! Ты выиграл Мишку в чате {chat.get('title') or GROUP_CHAT_USERNAME}.\n"
                    "Администратор проверит заявку и выдаст подарок."
        })

    keyboard = {
        "inline_keyboard": [[
            {"text": "✅ Одобрить", "callback_data": f"win:approve:{win_id}"},
            {"text": "❌ Отклонить", "callback_data": f"win:reject:{win_id}"}
        ]]
    }
    admin_caption = (
        f"{'🧪 ТЕСТОВАЯ ЗАЯВКА — ПОДАРОК НЕ ВЫДАЁТСЯ' if is_test else '🎁 Новая заявка на выдачу Мишки'}\n"
        f"Заявка №{win_id}\n"
        f"Победитель: {display}\n"
        f"Чат: {chat.get('title') or chat_username}\n"
        f"Сообщение: {message['message_id']}\n"
        "Статус: ожидает решения"
    )
    for admin_id in ADMIN_IDS:
        await send_bear_photo(admin_id, admin_caption, keyboard=keyboard)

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

    parts = data.split(":")
    if len(parts) != 3 or parts[0] != "win" or parts[1] not in ("approve", "reject", "issued"):
        return
    action, win_id = parts[1], int(parts[2])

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
            "SELECT id, status, telegram_user_id, is_test FROM wins WHERE id=%s FOR UPDATE",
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
                "text": "🎁 Твоя заявка на Мишку одобрена! Администратор скоро выдаст подарок."
            })
    elif changed:
        answer = f"{'Тестовая заявка' if row and row['is_test'] else 'Заявка'} №{win_id} отклонена."
        next_keyboard = {"inline_keyboard": []}
    else:
        answer = f"Заявка №{win_id} уже обработана или не найдена."
        next_keyboard = None

    callback_message = callback.get("message") or {}
    if next_keyboard is not None and callback_message.get("chat") and callback_message.get("message_id"):
        await safe_tg("editMessageReplyMarkup", {
            "chat_id": callback_message["chat"]["id"],
            "message_id": callback_message["message_id"],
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
    if session and session["action"] in ("set_win_message", "set_ad_message") and not text_value.startswith("/"):
        action = session["action"]
        content = message.get("text") or message.get("caption") or ""
        entities = message.get("entities") or message.get("caption_entities") or []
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
    if command == "/start":
        await safe_tg("sendMessage", {"chat_id": chat_id, "text": "Привет! Я бот розыгрыша Мишки в чате @RollVSchat.\n\n"
            "Команды администратора:\n/stats — статистика\n/settext — задать текст победы\n"
            "/preview — посмотреть сообщение\n/resettext — вернуть стандартный текст\n"
            "/limit — текущий дневной лимит и сколько побед сегодня\n/setlimit ЧИСЛО — изменить лимит побед в день\n"
            "/setad — задать рекламный текст\n/previewad — предпросмотр рекламы\n/resetad — удалить рекламный текст\n"
            "/issued НОМЕР — отметить подарок выданным\n"
            "/chance — текущий шанс выпадения\n/setchance ПРОЦЕНТ — изменить шанс (например, /setchance 5)"})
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
            keyboard = {"inline_keyboard": [[{"text": AD_BUTTON_TEXT, "url": AD_BUTTON_URL}]]}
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
    if "callback_query" in update:
        await process_callback(update["callback_query"])
        return
    message = update.get("message")
    if not message:
        return
    if message.get("chat", {}).get("type") == "private":
        await process_private_command(message)
    else:
        await process_message(message)

@app.on_event("startup")
async def startup():
    init_db()
    if not WEBHOOK_URL:
        raise RuntimeError("Set WEBHOOK_URL or deploy on Render with RENDER_EXTERNAL_URL available")
    await tg("setWebhook", {
        "url": f"{WEBHOOK_URL}/telegram/webhook",
        "secret_token": WEBHOOK_SECRET,
        "allowed_updates": ["message", "channel_post", "callback_query"],
        "drop_pending_updates": False
    })

    # Show the admin command menu in each configured administrator's private chat.
    admin_commands = [
        {"command": "start", "description": "Показать меню администратора"},
        {"command": "stats", "description": "Статистика розыгрыша"},
        {"command": "chance", "description": "Текущий шанс выпадения Мишки"},
        {"command": "setchance", "description": "Изменить шанс выпадения"},
        {"command": "limit", "description": "Дневной лимит побед"},
        {"command": "setlimit", "description": "Изменить дневной лимит"},
        {"command": "settext", "description": "Изменить текст победы"},
        {"command": "preview", "description": "Предпросмотр сообщения победы"},
        {"command": "resettext", "description": "Сбросить текст победы"},
        {"command": "setad", "description": "Изменить рекламный текст"},
        {"command": "previewad", "description": "Предпросмотр рекламы"},
        {"command": "resetad", "description": "Сбросить рекламный текст"},
        {"command": "issued", "description": "Отметить подарок выданным"},
        {"command": "cancel", "description": "Отменить ввод текста"}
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
