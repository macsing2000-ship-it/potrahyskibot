import os
import json
import hmac
import random
import logging
from contextlib import contextmanager
from typing import Any

import httpx
import psycopg
from psycopg.rows import dict_row
from fastapi import FastAPI, Request, HTTPException
from fastapi.responses import JSONResponse

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("potrahyskibot")

BOT_TOKEN = os.environ["BOT_TOKEN"].strip()
DATABASE_URL = os.environ["DATABASE_URL"].strip()
WEBHOOK_SECRET = os.environ["WEBHOOK_SECRET"].strip()
WEBHOOK_URL = (os.getenv("WEBHOOK_URL") or os.getenv("RENDER_EXTERNAL_URL") or "").strip().rstrip("/")
GROUP_CHAT_USERNAME = os.getenv("GROUP_CHAT_USERNAME", "RollVSchat").strip().lstrip("@").lower()
ADMIN_IDS = {
    int(x.strip()) for x in os.getenv("ADMIN_IDS", "5258510791").split(",")
    if x.strip()
}
WIN_CHANCE = float(os.getenv("WIN_CHANCE", "0.01"))
TEST_USERNAME = os.getenv("TEST_USERNAME", "rydolf111").strip().lstrip("@").lower()
if not 0 <= WIN_CHANCE <= 1:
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

def user_label(user: dict) -> str:
    name = " ".join(x for x in [user.get("first_name"), user.get("last_name")] if x)
    username = f"@{user['username']}" if user.get("username") else "без username"
    return f"{name or 'Пользователь'} ({username}), ID: {user.get('id')}"

async def process_message(message: dict):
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
    # Test claims are marked separately and never count as real gifts/statistics.
    is_test = (user.get("username") or "").strip().lstrip("@").lower() == TEST_USERNAME
    if not is_test and random.random() >= WIN_CHANCE:
        return

    with db_connect() as conn:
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
    else:
        announcement = (
            f"🎉 Поздравляем, {display}!\n"
            "Тебе выпал Мишка! Администратор свяжется с тобой для выдачи подарка."
        )
    await safe_tg("sendMessage", {
        "chat_id": chat["id"],
        "text": announcement,
        "reply_parameters": {"message_id": message["message_id"]}
    })

    # Личное уведомление обычному победителю возможно только если он ранее запускал бота.
    # Тестовому аккаунту личное сообщение не отправляем: проверяем объявление и админ-заявку.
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
    await send_admins(
        f"{'🧪 ТЕСТОВАЯ ЗАЯВКА — ПОДАРОК НЕ ВЫДАЁТСЯ' if is_test else '🎁 Новая заявка на выдачу Мишки'}\n"
        f"Заявка №{win_id}\n"
        f"Победитель: {display}\n"
        f"Чат: {chat.get('title') or chat_username}\n"
        f"Сообщение: {message['message_id']}\n"
        f"Статус: ожидает решения",
        keyboard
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
    if len(parts) != 3 or parts[0] != "win" or parts[1] not in ("approve", "reject"):
        return
    action, win_id = parts[1], int(parts[2])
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
        else:
            answer = f"Заявка №{win_id} одобрена. Выдай Мишку вручную, затем отправь /issued {win_id}."
            await safe_tg("sendMessage", {
                "chat_id": row["telegram_user_id"],
                "text": "🎁 Твоя заявка на Мишку одобрена! Администратор скоро выдаст подарок."
            })
    elif changed:
        answer = f"{'Тестовая заявка' if row and row['is_test'] else 'Заявка'} №{win_id} отклонена."
    else:
        answer = f"Заявка №{win_id} уже обработана или не найдена."

    await safe_tg("answerCallbackQuery", {
        "callback_query_id": callback["id"],
        "text": answer,
        "show_alert": True
    })

async def process_private_command(message: dict):
    user = message.get("from") or {}
    if not is_admin(int(user.get("id", 0))):
        return
    text_value = (message.get("text") or "").strip()
    if text_value.startswith("/start"):
        await safe_tg("sendMessage", {"chat_id": message["chat"]["id"], "text": "Привет! Я бот розыгрыша Мишки в чате @RollVSchat. Если ты выиграешь, я постараюсь прислать уведомление сюда."})
    elif text_value.startswith("/stats"):
        await show_stats(message["chat"]["id"])
    elif text_value.startswith("/issued"):
        parts = text_value.split()
        if len(parts) != 2 or not parts[1].isdigit():
            await safe_tg("sendMessage", {
                "chat_id": message["chat"]["id"],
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
        await safe_tg("sendMessage", {"chat_id": message["chat"]["id"], "text": reply})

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
        "allowed_updates": ["message", "callback_query"],
        "drop_pending_updates": False
    })
    log.info("Webhook registered")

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
