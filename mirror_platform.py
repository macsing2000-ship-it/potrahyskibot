"""Mirror-bot tenancy, Stars billing, and per-bot webhook registry.

Tenant data lives in a dedicated PostgreSQL schema. Bot tokens are encrypted at rest.
"""
import os, re, secrets, hashlib, logging
from contextvars import ContextVar
from cryptography.fernet import Fernet, InvalidToken
import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

log = logging.getLogger("mirror_platform")
tenant_schema = ContextVar("tenant_schema", default=None)
tenant_token = ContextVar("tenant_token", default=None)
tenant_owner_id = ContextVar("tenant_owner_id", default=None)
tenant_slug = ContextVar("tenant_slug", default=None)

DATABASE_URL = os.environ["DATABASE_URL"].strip()
PUBLIC_WEBHOOK_URL = (os.getenv("WEBHOOK_URL") or os.getenv("RENDER_EXTERNAL_URL") or "").strip().rstrip("/")
ENCRYPTION_KEY = os.getenv("MIRROR_TOKEN_ENCRYPTION_KEY", "").strip()
MIRROR_PRICE_STARS = max(1, int(os.getenv("MIRROR_PRICE_STARS", "50")))

def cipher():
    if not ENCRYPTION_KEY:
        raise RuntimeError("MIRROR_TOKEN_ENCRYPTION_KEY is required before mirror onboarding")
    return Fernet(ENCRYPTION_KEY.encode())

def encryption_ready() -> bool:
    try:
        cipher()
        return True
    except Exception:
        return False

def encrypt_token(token: str) -> str:
    return cipher().encrypt(token.encode()).decode()

def decrypt_token(value: str) -> str:
    return cipher().decrypt(value.encode()).decode()

def db():
    conn = psycopg.connect(DATABASE_URL, row_factory=dict_row, connect_timeout=10)
    schema = tenant_schema.get()
    if schema:
        if not re.fullmatch(r"tenant_[a-f0-9]{16}", schema):
            conn.close()
            raise RuntimeError("Invalid tenant schema")
        conn.execute(f'SET search_path TO "{schema}"')
    return conn

def init_registry():
    # The mirror registry is global and must never inherit a tenant search_path.
    with db() as c:
        c.execute("SET search_path TO public")
        c.execute("""
        CREATE TABLE IF NOT EXISTS mirror_bots (
          id BIGSERIAL PRIMARY KEY, owner_id BIGINT NOT NULL,
          bot_id BIGINT NOT NULL UNIQUE, username TEXT NOT NULL,
          display_name TEXT NOT NULL, token_ciphertext TEXT NOT NULL,
          webhook_secret TEXT NOT NULL UNIQUE, schema_name TEXT NOT NULL UNIQUE,
          status TEXT NOT NULL DEFAULT 'active', created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )""")
        c.execute("""
        CREATE TABLE IF NOT EXISTS mirror_payments (
          id BIGSERIAL PRIMARY KEY, owner_id BIGINT NOT NULL,
          telegram_charge_id TEXT UNIQUE NOT NULL, provider_charge_id TEXT,
          stars INTEGER NOT NULL, status TEXT NOT NULL DEFAULT 'paid',
          created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )""")
        c.execute("""
        CREATE TABLE IF NOT EXISTS mirror_onboarding (
          owner_id BIGINT PRIMARY KEY, state TEXT NOT NULL,
          payload JSONB NOT NULL DEFAULT '{}'::jsonb, updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )""")
        c.execute("""
        CREATE TABLE IF NOT EXISTS mirror_config (
          key TEXT PRIMARY KEY, value TEXT NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )""")
        c.execute("""
        CREATE TABLE IF NOT EXISTS mirror_subscriptions (
          owner_id BIGINT PRIMARY KEY,
          invoice_payload TEXT NOT NULL UNIQUE,
          telegram_charge_id TEXT NOT NULL,
          status TEXT NOT NULL DEFAULT 'active',
          expires_at TIMESTAMPTZ NOT NULL,
          price_stars INTEGER NOT NULL,
          created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
          updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
          notice_sent_at TIMESTAMPTZ
        )""")
        c.execute("ALTER TABLE mirror_subscriptions ADD COLUMN IF NOT EXISTS notice_sent_at TIMESTAMPTZ")
        c.execute("ALTER TABLE mirror_payments ADD COLUMN IF NOT EXISTS payment_type TEXT NOT NULL DEFAULT 'setup'")
        c.execute("""
        INSERT INTO mirror_config(key, value) VALUES ('subscription_price_stars', '100')
        ON CONFLICT(key) DO NOTHING
        """)
        c.execute("""
        INSERT INTO mirror_config(key, value) VALUES ('price_stars', %s)
        ON CONFLICT(key) DO NOTHING
        """, (str(MIRROR_PRICE_STARS),))

def set_state(owner_id: int, state: str, payload=None):
    with db() as c:
        c.execute("SET search_path TO public")
        c.execute("""INSERT INTO mirror_onboarding(owner_id,state,payload) VALUES(%s,%s,%s)
        ON CONFLICT(owner_id) DO UPDATE SET state=EXCLUDED.state,payload=EXCLUDED.payload,updated_at=NOW()""",
        (owner_id, state, Jsonb(payload or {})))

def get_state(owner_id: int):
    with db() as c:
        c.execute("SET search_path TO public")
        return c.execute("SELECT state,payload FROM mirror_onboarding WHERE owner_id=%s", (owner_id,)).fetchone()

def clear_state(owner_id: int):
    with db() as c:
        c.execute("SET search_path TO public")
        c.execute("DELETE FROM mirror_onboarding WHERE owner_id=%s", (owner_id,))

async def telegram(token: str, method: str, payload: dict):
    import httpx
    async with httpx.AsyncClient(timeout=25) as client:
        r = await client.post(f"https://api.telegram.org/bot{token}/{method}", json=payload)
        r.raise_for_status()
        data = r.json()
        if not data.get("ok"):
            raise RuntimeError(f"Telegram {method}: {data}")
        return data.get("result")

def get_price() -> int:
    with db() as c:
        c.execute("SET search_path TO public")
        row = c.execute("SELECT value FROM mirror_config WHERE key='price_stars'").fetchone()
    return max(1, int(row["value"])) if row else MIRROR_PRICE_STARS

def set_price(value: int) -> int:
    value = int(value)
    if value < 1 or value > 100000:
        raise ValueError("Цена должна быть от 1 до 100000 звёзд.")
    with db() as c:
        c.execute("SET search_path TO public")
        c.execute("""INSERT INTO mirror_config(key,value) VALUES('price_stars',%s)
        ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value,updated_at=NOW()""", (str(value),))
    return value

def validate_mirror_payment(payload: str, user_id: int, currency: str, total_amount: int) -> bool:
    """Validate the owner and exact Stars amount encoded in a mirror invoice."""
    try:
        prefix, owner_value, price_value = str(payload).split(":")
        owner_id = int(owner_value)
        expected_price = int(price_value)
        actual_user_id = int(user_id)
        actual_amount = int(total_amount)
    except (TypeError, ValueError):
        return False
    return (
        prefix == "mirror_create"
        and owner_id == actual_user_id
        and expected_price >= 1
        and currency == "XTR"
        and actual_amount == expected_price
    )


async def create_invoice(main_token: str, owner_id: int):
    price = get_price()
    return await telegram(main_token, "createInvoiceLink", {
      "title":"Создание личного бота", "description":"Подключение собственного зеркала бота",
      "payload":f"mirror_create:{owner_id}:{price}", "provider_token":"", "currency":"XTR",
      "prices":[{"label":"Создание зеркала","amount":price}]
    })

SUBSCRIPTION_PERIOD_SECONDS = 30 * 24 * 60 * 60


def get_subscription_price() -> int:
    with db() as c:
        c.execute("SET search_path TO public")
        row = c.execute(
            "SELECT value FROM mirror_config WHERE key='subscription_price_stars'"
        ).fetchone()
    return max(1, min(10000, int(row["value"]))) if row else 100


def set_subscription_price(value: int) -> int:
    value = int(value)
    if value < 1 or value > 10000:
        raise ValueError("Цена подписки должна быть от 1 до 10000 звёзд.")
    with db() as c:
        c.execute("SET search_path TO public")
        c.execute(
            """INSERT INTO mirror_config(key,value) VALUES('subscription_price_stars',%s)
               ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value,updated_at=NOW()""",
            (str(value),)
        )
    return value


def validate_subscription_payment(payload: str, user_id: int, currency: str, total_amount: int) -> bool:
    try:
        prefix, owner_value, price_value = str(payload).split(":")
        owner_id, expected_price = int(owner_value), int(price_value)
        actual_user_id, actual_amount = int(user_id), int(total_amount)
    except (TypeError, ValueError):
        return False
    return (
        prefix == "mirror_subscribe"
        and owner_id == actual_user_id
        and 1 <= expected_price <= 10000
        and currency == "XTR"
        and actual_amount == expected_price
    )


async def create_subscription_invoice(main_token: str, owner_id: int):
    price = get_subscription_price()
    payload = f"mirror_subscribe:{int(owner_id)}:{price}"
    return await telegram(main_token, "createInvoiceLink", {
        "title": "Зеркало бота — 30 дней",
        "description": "Доступ к личному зеркалу на 30 дней с автопродлением",
        "payload": payload,
        "provider_token": "",
        "currency": "XTR",
        "prices": [{"label": "Подписка на 30 дней", "amount": price}],
        "subscription_period": SUBSCRIPTION_PERIOD_SECONDS
    })


def get_subscription(owner_id: int):
    with db() as c:
        c.execute("SET search_path TO public")
        return c.execute(
            "SELECT * FROM mirror_subscriptions WHERE owner_id=%s", (int(owner_id),)
        ).fetchone()


def subscription_has_access(owner_id: int) -> bool:
    with db() as c:
        c.execute("SET search_path TO public")
        row = c.execute(
            """SELECT 1 FROM mirror_subscriptions
               WHERE owner_id=%s AND status IN ('active','canceled','failed')
                 AND expires_at > NOW()""",
            (int(owner_id),)
        ).fetchone()
    return bool(row)


def claim_expired_subscription_notice(owner_id: int) -> bool:
    with db() as c:
        c.execute("SET search_path TO public")
        row = c.execute(
            """UPDATE mirror_subscriptions SET notice_sent_at=NOW(), updated_at=NOW()
               WHERE owner_id=%s AND expires_at <= NOW() AND notice_sent_at IS NULL
               RETURNING owner_id""",
            (int(owner_id),)
        ).fetchone()
    return bool(row)


async def register_bot(owner_id: int, token: str):
    if not PUBLIC_WEBHOOK_URL:
        raise RuntimeError("WEBHOOK_URL / RENDER_EXTERNAL_URL is not configured")
    info = await telegram(token, "getMe", {})
    if not info or not info.get("is_bot"):
        raise ValueError("Этот токен не принадлежит боту")
    with db() as c:
        c.execute("SET search_path TO public")
        c.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 81472531))", (str(owner_id),))
        owner_exists = c.execute(
            "SELECT id FROM mirror_bots WHERE owner_id=%s AND status='active' LIMIT 1",
            (owner_id,)
        ).fetchone()
        if owner_exists:
            raise ValueError("У тебя уже подключено зеркало. Сначала удали его в меню /start.")
        exists = c.execute("SELECT id FROM mirror_bots WHERE bot_id=%s", (info["id"],)).fetchone()
        if exists: raise ValueError("Этот бот уже подключён")
        # Stable opaque schema, no owner data in schema name.
        schema = "tenant_" + hashlib.sha256(f"{owner_id}:{info['id']}".encode()).hexdigest()[:16]
        secret = secrets.token_urlsafe(32)[:64]
        c.execute("INSERT INTO mirror_bots(owner_id,bot_id,username,display_name,token_ciphertext,webhook_secret,schema_name) VALUES(%s,%s,%s,%s,%s,%s,%s)",
          (owner_id, info["id"], info.get("username") or "", info.get("first_name") or info.get("username") or "Mirror bot",
           encrypt_token(token), secret, schema))
        c.execute("CREATE SCHEMA IF NOT EXISTS " + chr(34) + schema + chr(34))
    try:
        create_tenant_tables(schema)
        # The registry row exists before Telegram can deliver webhook updates.
        await telegram(token, "setWebhook", {
          "url":f"{PUBLIC_WEBHOOK_URL}/telegram/mirror/{info['id']}",
          "secret_token":secret, "allowed_updates":["message","channel_post","callback_query","pre_checkout_query"]
        })
    except Exception:
        # Never drop tenant data if Telegram may still have the webhook configured.
        # HTTP errors may contain the token-bearing API URL, so log only the bot ID.
        try:
            await telegram(token, "deleteWebhook", {"drop_pending_updates": True})
        except Exception as cleanup_exc:
            log.warning("Mirror provisioning webhook cleanup failed for bot_id=%s (%s)",
                        info["id"], type(cleanup_exc).__name__)
            raise RuntimeError(
                "Подключение не завершилось, но Telegram не подтвердил отключение webhook. "
                "Данные сохранены для безопасного восстановления; обратись к администратору."
            ) from None
        try:
            with db() as cleanup:
                cleanup.execute("SET search_path TO public")
                cleanup.execute("DROP SCHEMA IF EXISTS " + chr(34) + schema + chr(34) + " CASCADE")
                cleanup.execute("DELETE FROM mirror_bots WHERE bot_id=%s AND owner_id=%s", (info["id"], owner_id))
        except Exception:
            log.error("Mirror provisioning rollback failed for bot_id=%s", info["id"])
            raise RuntimeError("Не удалось завершить подключение или очистить его. Обратись к администратору.") from None
        raise RuntimeError("Не удалось подключить бота. Проверь токен и попробуй ещё раз.") from None
    return info, schema


def find_bot(bot_id: int):
    # Registry always lives in public schema, even when called from a tenant webhook.
    previous = tenant_schema.set(None)
    try:
        with db() as c:
            c.execute("SET search_path TO public")
            return c.execute("SELECT * FROM mirror_bots WHERE bot_id=%s AND status='active'", (bot_id,)).fetchone()
    finally:
        tenant_schema.reset(previous)

def bot_from_slug(slug: str):
    if not slug.isdigit(): return None
    return find_bot(int(slug))

def tenant_context(row):
    return (tenant_schema.set(row["schema_name"]), tenant_token.set(decrypt_token(row["token_ciphertext"])),
            tenant_owner_id.set(int(row["owner_id"])), tenant_slug.set(str(row["bot_id"])))

def reset_context(tokens):
    tenant_schema.reset(tokens[0]); tenant_token.reset(tokens[1]); tenant_owner_id.reset(tokens[2]); tenant_slug.reset(tokens[3])

def create_tenant_tables(schema: str):
    # Run existing application's schema initializer with the tenant search_path.
    token = tenant_schema.set(schema)
    try:
        import bot
        bot.init_db()
        with db() as c:
            c.execute("""CREATE TABLE IF NOT EXISTS tenant_config(
              key TEXT PRIMARY KEY, value JSONB NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW())""")
            c.execute("""CREATE TABLE IF NOT EXISTS tenant_chat(
              chat_id BIGINT PRIMARY KEY, title TEXT, username TEXT, linked_by BIGINT NOT NULL,
              linked_at TIMESTAMPTZ NOT NULL DEFAULT NOW())""")
    finally:
        tenant_schema.reset(token)

async def link_chat(chat: dict, actor_id: int, current_bot_id: int):
    if chat.get("type") not in ("group","supergroup"):
        raise ValueError("Подключить можно только группу")
    row = find_bot(current_bot_id)
    if not row or int(row["owner_id"]) != actor_id:
        raise ValueError("Подключить чат может только владелец зеркала")
    tokens = tenant_context(row)
    try:
        me = await telegram(decrypt_token(row["token_ciphertext"]), "getMe", {})
        member = await telegram(decrypt_token(row["token_ciphertext"]), "getChatMember",
                                {"chat_id":chat["id"],"user_id":me["id"]})
        if member.get("status") not in ("administrator","creator"):
            raise ValueError("Сначала назначь своего бота администратором группы")
        with db() as c:
            c.execute("""INSERT INTO tenant_chat(chat_id,title,username,linked_by) VALUES(%s,%s,%s,%s)
            ON CONFLICT(chat_id) DO UPDATE SET title=EXCLUDED.title,username=EXCLUDED.username,linked_by=EXCLUDED.linked_by,linked_at=NOW()""",
              (chat["id"],chat.get("title"),chat.get("username"),actor_id))
            c.execute("INSERT INTO bot_settings(key,value) VALUES('group_chat_id',%s) ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value",
                      (Jsonb({"id":int(chat["id"])}),))
    finally:
        reset_context(tokens)

def list_active_bots():
    with db() as c:
        c.execute("SET search_path TO public")
        return c.execute("SELECT * FROM mirror_bots WHERE status='active'").fetchall()


def find_owner_bot(owner_id: int):
    with db() as conn:
        conn.execute("SET search_path TO public")
        return conn.execute(
            "SELECT * FROM mirror_bots WHERE owner_id=%s AND status='active' ORDER BY created_at DESC LIMIT 1",
            (owner_id,)
        ).fetchone()


async def delete_mirror(owner_id: int):
    """Permanently delete an owner's mirror and its isolated tenant schema."""
    row = find_owner_bot(owner_id)
    if not row:
        raise ValueError("Активное зеркало не найдено.")
    token = decrypt_token(row["token_ciphertext"])
    schema = row["schema_name"]

    tenant = tenant_schema.set(schema)
    try:
        with db() as conn:
            chats = conn.execute("SELECT chat_id FROM tenant_chat").fetchall()
    finally:
        tenant_schema.reset(tenant)

    # Do not destroy tenant data while Telegram may still be delivering updates.
    # A failed deleteWebhook leaves the mirror intact so deletion can be retried safely.
    try:
        await telegram(token, "deleteWebhook", {"drop_pending_updates": True})
    except Exception as exc:
        log.warning("Mirror webhook removal failed for bot_id=%s (%s)",
                    row["bot_id"], type(exc).__name__)
        raise RuntimeError("Не удалось отключить webhook зеркала. Данные сохранены; повтори удаление позже.") from None
    failed_chats = []
    for item in chats:
        chat_id = int(item["chat_id"])
        try:
            await telegram(token, "leaveChat", {"chat_id": chat_id})
        except Exception as leave_exc:
            # A previous partial attempt may already have removed the bot.
            try:
                member = await telegram(token, "getChatMember", {
                    "chat_id": chat_id, "user_id": int(row["bot_id"])
                })
                if member.get("status") not in ("left", "kicked"):
                    failed_chats.append(chat_id)
            except Exception:
                failed_chats.append(chat_id)
            log.warning("Mirror leaveChat failed for bot_id=%s chat_id=%s (%s)",
                        row["bot_id"], chat_id, type(leave_exc).__name__)
    if failed_chats:
        # Restore delivery so a failed deletion does not leave a registered but inert bot.
        try:
            await telegram(token, "setWebhook", {
                "url": f"{PUBLIC_WEBHOOK_URL}/telegram/mirror/{row['bot_id']}",
                "secret_token": row["webhook_secret"],
                "allowed_updates": ["message", "channel_post", "callback_query", "pre_checkout_query"]
            })
        except Exception as restore_exc:
            log.error("Mirror webhook restore failed for bot_id=%s (%s)",
                      row["bot_id"], type(restore_exc).__name__)
        raise RuntimeError(
            "Не удалось вывести бота из всех подключённых групп. Данные сохранены; повтори удаление позже."
        ) from None

    if not re.fullmatch(r"tenant_[a-f0-9]{16}", schema):
        raise RuntimeError("Invalid tenant schema name")
    try:
        with db() as conn:
            conn.execute("SET search_path TO public")
            current = conn.execute(
                "SELECT id,schema_name FROM mirror_bots WHERE id=%s AND owner_id=%s AND status='active' FOR UPDATE",
                (row["id"], owner_id)
            ).fetchone()
            if not current or current["schema_name"] != schema:
                raise ValueError("Зеркало уже отключено или изменилось.")
            conn.execute('DROP SCHEMA "' + schema + '" CASCADE')
            conn.execute("DELETE FROM mirror_bots WHERE id=%s", (row["id"],))
            conn.execute("DELETE FROM mirror_onboarding WHERE owner_id=%s", (owner_id,))
    except Exception as delete_exc:
        # The webhook was disabled above; restore it if the database transaction rolls back.
        try:
            await telegram(token, "setWebhook", {
                "url": f"{PUBLIC_WEBHOOK_URL}/telegram/mirror/{row['bot_id']}",
                "secret_token": row["webhook_secret"],
                "allowed_updates": ["message", "channel_post", "callback_query", "pre_checkout_query"]
            })
        except Exception as restore_exc:
            log.error("Mirror webhook restore after DB delete failure failed for bot_id=%s (%s)",
                      row["bot_id"], type(restore_exc).__name__)
        log.error("Mirror database deletion failed for bot_id=%s (%s)",
                  row["bot_id"], type(delete_exc).__name__)
        raise RuntimeError(
            "Не удалось завершить удаление в базе. Запись зеркала сохранена; "
            "возможно, бота потребуется повторно добавить в группу."
        ) from None
    return row
