import os, sqlite3, random, logging
from datetime import datetime, timezone, timedelta
from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.constants import ChatType
from telegram.ext import Application, CommandHandler, MessageHandler, CallbackQueryHandler, ContextTypes, filters

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("potrahyskibot")
TOKEN = os.environ["BOT_TOKEN"]
ADMINS = {int(x) for x in os.getenv("ADMIN_IDS", "5258510791").split(",") if x.strip()}
GROUP = os.getenv("GROUP_USERNAME", "@RollVSchat")
CHANCE = float(os.getenv("WIN_CHANCE", "0.01"))
USER_CD = int(os.getenv("USER_COOLDOWN_SECONDS", "30"))
GLOBAL_CD = int(os.getenv("GLOBAL_COOLDOWN_SECONDS", "600"))
DB = os.getenv("DB_PATH", "data.sqlite3")

def connect():
    c = sqlite3.connect(DB); c.row_factory = sqlite3.Row; return c
def now(): return datetime.now(timezone.utc)
def init():
    with connect() as c:
        c.execute("""CREATE TABLE IF NOT EXISTS wins(id INTEGER PRIMARY KEY AUTOINCREMENT,chat_id INTEGER,message_id INTEGER,user_id INTEGER,username TEXT,name TEXT,created TEXT,status TEXT DEFAULT 'pending',UNIQUE(chat_id,message_id))""")
        c.execute("CREATE TABLE IF NOT EXISTS state(k TEXT PRIMARY KEY,v TEXT)")
        c.execute("CREATE TABLE IF NOT EXISTS activity(user_id INTEGER PRIMARY KEY,last TEXT)")
        c.execute("INSERT OR IGNORE INTO state(k,v) VALUES('last_win','')")
def get(k):
    with connect() as c:
        r=c.execute("SELECT v FROM state WHERE k=?",(k,)).fetchone()
        return r["v"] if r else ""
def put(k,v):
    with connect() as c:
        c.execute("INSERT INTO state(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v",(k,v))

async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.effective_message.reply_text("Привет! Я бот розыгрышей Lucky Stars. В чате @RollVSchat можно случайно выиграть мишку 🧸.")

async def stats(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id not in ADMINS: return
    with connect() as c:
        total=c.execute("SELECT COUNT(*) n FROM wins").fetchone()["n"]
        pending=c.execute("SELECT COUNT(*) n FROM wins WHERE status='pending'").fetchone()["n"]
        issued=c.execute("SELECT COUNT(*) n FROM wins WHERE status='issued'").fetchone()["n"]
    await update.effective_message.reply_text(f"Заявок: {total}\nОжидают: {pending}\nВыдано: {issued}\nШанс: {CHANCE*100:g}%")

async def group_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    m=update.effective_message; u=update.effective_user; chat=update.effective_chat
    if not m or not u or u.is_bot or chat.type not in (ChatType.GROUP,ChatType.SUPERGROUP): return
    if chat.username and chat.username.lower()!=GROUP.lstrip("@").lower(): return
    body=(m.text or m.caption or "").strip()
    if len(body)<2 or body.startswith("/"): return
    t=now()
    with connect() as c:
        row=c.execute("SELECT last FROM activity WHERE user_id=?",(u.id,)).fetchone()
        if row:
            try:
                if t-datetime.fromisoformat(row["last"])<timedelta(seconds=USER_CD): return
            except ValueError: pass
        c.execute("INSERT INTO activity(user_id,last) VALUES(?,?) ON CONFLICT(user_id) DO UPDATE SET last=excluded.last",(u.id,t.isoformat()))
    last=get("last_win")
    if last:
        try:
            if t-datetime.fromisoformat(last)<timedelta(seconds=GLOBAL_CD): return
        except ValueError: pass
    if random.random()>=CHANCE: return
    try:
        with connect() as c:
            cur=c.execute("INSERT INTO wins(chat_id,message_id,user_id,username,name,created,status) VALUES(?,?,?,?,?,?,'pending')",(chat.id,m.message_id,u.id,u.username,u.full_name,t.isoformat()))
            wid=cur.lastrowid
    except sqlite3.IntegrityError: return
    put("last_win",t.isoformat())
    mention="@"+u.username if u.username else u.full_name
    await m.reply_text(f"🎉 Поздравляем, {mention}!\n\nТебе выпал Мишка 🧸 за активность в чате Lucky Stars!\nЗаявка на получение подарка отправлена администрации.")
    keys=InlineKeyboardMarkup([[InlineKeyboardButton("✅ Одобрить",callback_data=f"approve:{wid}"),InlineKeyboardButton("❌ Отклонить",callback_data=f"reject:{wid}")]])
    for aid in ADMINS:
        try:
            await context.bot.send_message(aid,f"🧸 Новая заявка #{wid}\nПобедитель: {u.full_name} ({mention})\nUser ID: {u.id}\nЧат: {chat.title or chat.id}\nСтатус: ожидает решения.",reply_markup=keys)
        except Exception: log.exception("Admin notification failed")

async def decision(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q=update.callback_query
    if q.from_user.id not in ADMINS:
        await q.answer("Нет доступа",show_alert=True); return
    await q.answer()
    action, raw=q.data.split(":"); wid=int(raw)
    status="approved" if action=="approve" else "rejected"
    with connect() as c:
        r=c.execute("SELECT status FROM wins WHERE id=?",(wid,)).fetchone()
        if not r: await q.edit_message_text("Заявка не найдена."); return
        if r["status"]!="pending": await q.edit_message_text(f"Заявка уже обработана: {r['status']}"); return
        c.execute("UPDATE wins SET status=? WHERE id=?",(status,wid))
    msg=f"Заявка #{wid} одобрена. Отправь подарок вручную, затем выполни /issued {wid}." if status=="approved" else f"Заявка #{wid} отклонена."
    await q.edit_message_text(msg)

async def issued(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id not in ADMINS: return
    if not context.args or not context.args[0].isdigit():
        await update.effective_message.reply_text("Использование: /issued НОМЕР"); return
    wid=int(context.args[0])
    with connect() as c:
        cur=c.execute("UPDATE wins SET status='issued' WHERE id=? AND status='approved'",(wid,))
    await update.effective_message.reply_text(f"Заявка #{wid} отмечена как выданная 🧸" if cur.rowcount else "Не найдена одобренная заявка.")

async def post_init(app):
    init()
    try:
        ch=await app.bot.get_chat(GROUP)
        log.info("Group resolved: %s (%s)",ch.title,ch.id)
    except Exception: log.exception("Не удалось разрешить группу по username")

def main():
    app=Application.builder().token(TOKEN).post_init(post_init).build()
    app.add_handler(CommandHandler("start",start))
    app.add_handler(CommandHandler("stats",stats))
    app.add_handler(CommandHandler("issued",issued))
    app.add_handler(CallbackQueryHandler(decision,pattern=r"^(approve|reject):\d+$"))
    app.add_handler(MessageHandler(filters.ChatType.GROUPS & (filters.TEXT | filters.CAPTION),group_message))
    app.run_polling(allowed_updates=Update.ALL_TYPES)
if __name__=="__main__": main()
