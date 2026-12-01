"""
UZB Donate — BOT + API (Render uchun). Sayt (Vercel) alohida.

Render -> Environment Variables:
    BOT_TOKEN    = @BotFather tokeni
    ADMIN_IDS    = admin raqamli ID (vergul bilan bir nechta)
    WEBAPP_URL   = Vercel sayt manzili, masalan https://mening-saytim.vercel.app
    CARD         = karta raqami
    PYTHON_VERSION = 3.12.7
    DB_PATH      = (ixtiyoriy) doimiy disk yo'li, masalan /data/donate.db
Build Command: pip install -r requirements.txt
Start Command: python main.py
"""
import asyncio, hashlib, hmac, json, os, random, re, shutil, sqlite3, time
from datetime import datetime, timedelta, timezone
from urllib.parse import parse_qsl

import aiohttp
from aiohttp import web
from aiogram import Bot, Dispatcher, F
from aiogram.filters import Command, CommandObject, CommandStart
from aiogram.types import (CallbackQuery, InlineKeyboardButton,
                           InlineKeyboardMarkup, MenuButtonWebApp, Message, WebAppInfo)

TOKEN = os.getenv("BOT_TOKEN", "9298225086:AAEUwbt9ZyyZ4g2ZLolVMPvvXyb1nqKkVD4")
ADMINS = [int(x) for x in os.getenv("ADMIN_IDS", "").replace(" ", "").split(",") if x]
WEBAPP_URL = os.getenv("WEBAPP_URL", "https://uzbgamedonate.vercel.app/").rstrip("/")     # Vercel sayt manzili
ORIGIN = os.getenv("ALLOWED_ORIGIN", WEBAPP_URL or "*")   # CORS: saytga ruxsat
CARD = os.getenv("CARD", "9860 0000 0000 0000")
DB_PATH = os.getenv("DB_PATH", "donate.db")
PORT = int(os.getenv("PORT", "8080"))
SUPPORT = "Guest5214"          # yordam / aloqa / admin
REF_PERCENT = 1                # referal foizi
STAR_PRICE, GIFT_STAR_PRICE = 200, 190

ROBUX = {80: 14000, 160: 28000, 200: 36000, 240: 42000, 320: 56000, 500: 67000, 1000: 130000,
         1500: 197000, 2000: 257000, 2500: 325000, 3000: 385000, 3500: 450000, 4000: 510000,
         4500: 575000, 5250: 622000, 11000: 1290000, 24000: 2560000}
ROBUX_CODE = {50: 14000, 100: 27000, 275: 45000, 360: 55000, 555: 75000, 1000: 140000,
              2500: 330000, 5250: 650000, 11000: 1290000}
STARS = [50, 75, 100, 150, 250, 350, 500, 750, 1000, 1500, 2500, 5000]
PREMIUM = {3: 160000, 6: 222000, 12: 403000}
GIFTS = [("💝", 15), ("🧸", 15), ("🎁", 25), ("🌹", 25), ("🎂", 50), ("💐", 50),
         ("🚀", 50), ("🍾", 50), ("🏆", 100), ("💍", 100), ("💎", 100)]

# ---------------------------------------------------------------- DB
db = sqlite3.connect(DB_PATH, check_same_thread=False)
db.row_factory = sqlite3.Row
db.executescript("""
CREATE TABLE IF NOT EXISTS users(id INTEGER PRIMARY KEY, name TEXT, username TEXT,
  balance INTEGER DEFAULT 0, ref_balance INTEGER DEFAULT 0, ref_by INTEGER, created INTEGER);
CREATE TABLE IF NOT EXISTS payments(id INTEGER PRIMARY KEY AUTOINCREMENT, uid INTEGER, amount INTEGER,
  status TEXT DEFAULT 'pending', created INTEGER);
CREATE TABLE IF NOT EXISTS orders(id INTEGER PRIMARY KEY AUTOINCREMENT, uid INTEGER, title TEXT,
  price INTEGER, data TEXT, status TEXT DEFAULT 'pending', created INTEGER);
""")


def q(sql, *a, one=False):
    cur = db.execute(sql, a)
    db.commit()
    return (cur.fetchone() if one else cur.fetchall()) if sql.lstrip().upper().startswith("SELECT") else cur


def upsert_user(u, ref=None):
    row = q("SELECT * FROM users WHERE id=?", u["id"], one=True)
    name = (u.get("first_name", "") + " " + u.get("last_name", "")).strip() or "User"
    if not row:
        ref = ref if ref and ref != u["id"] and q("SELECT 1 FROM users WHERE id=?", ref, one=True) else None
        q("INSERT INTO users(id,name,username,ref_by,created) VALUES(?,?,?,?,?)",
          u["id"], name, u.get("username"), ref, int(time.time()))
    else:
        q("UPDATE users SET name=?, username=? WHERE id=?", name, u.get("username"), u["id"])
    return q("SELECT * FROM users WHERE id=?", u["id"], one=True)


def fdate(ts):
    return (datetime.fromtimestamp(ts, timezone.utc) + timedelta(hours=5)).strftime("%d.%m.%Y %H:%M")  # UTC+5


def som(n):
    return f"{n:,}".replace(",", " ") + " so'm"


bot = Bot(TOKEN) if TOKEN else None
dp = Dispatcher()


async def notify_admins(text, kb=None):
    for a in ADMINS:
        try:
            await bot.send_message(a, text, reply_markup=kb, parse_mode="HTML")
        except Exception:
            pass


def uname(u):
    return f'<a href="tg://user?id={u["id"]}">{u["name"]}</a> (<code>{u["id"]}</code>)'


# ---------------------------------------------------------------- BOT
def main_kb():
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🛍 Do'konni ochish", web_app=WebAppInfo(url=WEBAPP_URL))],
        [InlineKeyboardButton(text="💬 Yordam / Aloqa", url=f"https://t.me/{SUPPORT}")]])


@dp.message(CommandStart())
async def start(m: Message, command: CommandObject):
    ref = None
    if command.args and command.args.startswith("ref") and command.args[3:].isdigit():
        ref = int(command.args[3:])
    u = upsert_user(m.from_user.model_dump(), ref)
    await m.answer(f"👋 Assalomu alaykum, xush kelibsiz <b>{u['name']}</b>!\n🎮 <b>UZB Roblox Donate</b>\n"
                   f"────────────\n💰 Balans: <b>{som(u['balance'])}</b>\n🆔 ID raqamingiz: <code>{u['id']}</code>\n"
                   f"────────────\nDo'konni ochish uchun tugmani bosing 👇", reply_markup=main_kb(), parse_mode="HTML")


@dp.message(F.photo)
async def check_photo(m: Message):
    p = q("SELECT * FROM payments WHERE uid=? AND status='pending' ORDER BY id DESC LIMIT 1", m.from_user.id, one=True)
    if not p:
        return await m.answer("Avval mini ilovada «Balans to'ldirish» orqali summani kiriting.")
    u = q("SELECT * FROM users WHERE id=?", m.from_user.id, one=True)
    kb = InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="✅ Tasdiqlash", callback_data=f"pay:ok:{p['id']}"),
        InlineKeyboardButton(text="❌ Rad etish", callback_data=f"pay:no:{p['id']}")]])
    for a in ADMINS:
        try:
            await bot.send_photo(a, m.photo[-1].file_id, parse_mode="HTML", reply_markup=kb,
                                 caption=f"💳 To'lov #{p['id']}\n{uname(u)}\nSumma: <b>{som(p['amount'])}</b>")
        except Exception:
            pass
    await m.answer("✅ Chek adminga yuborildi. Tasdiqlangach balansingiz to'ldiriladi.")


@dp.callback_query(F.data.startswith("pay:"))
async def pay_cb(c: CallbackQuery):
    if c.from_user.id not in ADMINS:
        return await c.answer("Ruxsat yo'q", show_alert=True)
    _, act, pid = c.data.split(":")
    p = q("SELECT * FROM payments WHERE id=?", int(pid), one=True)
    if not p or p["status"] != "pending":
        return await c.answer("Allaqachon ko'rib chiqilgan", show_alert=True)
    if act == "ok":
        q("UPDATE payments SET status='ok' WHERE id=?", p["id"])
        q("UPDATE users SET balance=balance+? WHERE id=?", p["amount"], p["uid"])
        u = q("SELECT * FROM users WHERE id=?", p["uid"], one=True)
        if u["ref_by"]:
            q("UPDATE users SET ref_balance=ref_balance+? WHERE id=?", p["amount"] * REF_PERCENT // 100, u["ref_by"])
        await bot.send_message(p["uid"], f"✅ Balansingiz <b>{som(p['amount'])}</b> ga to'ldirildi!", parse_mode="HTML")
    else:
        q("UPDATE payments SET status='no' WHERE id=?", p["id"])
        await bot.send_message(p["uid"], f"❌ To'lov #{p['id']} rad etildi. Savol bo'lsa: @{SUPPORT}")
    await c.message.edit_caption(caption=(c.message.caption or "") + f"\n\n{'✅ Tasdiqlandi' if act == 'ok' else '❌ Rad etildi'}")
    await c.answer("Tayyor")


@dp.callback_query(F.data.startswith("ord:"))
async def ord_cb(c: CallbackQuery):
    if c.from_user.id not in ADMINS:
        return await c.answer("Ruxsat yo'q", show_alert=True)
    _, act, oid = c.data.split(":")
    o = q("SELECT * FROM orders WHERE id=?", int(oid), one=True)
    if not o or o["status"] != "pending":
        return await c.answer("Allaqachon ko'rib chiqilgan", show_alert=True)
    if act == "ok":
        q("UPDATE orders SET status='ok' WHERE id=?", o["id"])
        await bot.send_message(o["uid"], f"✅ Buyurtma #{o['id']} ({o['title']}) bajarildi!")
    else:
        q("UPDATE orders SET status='no' WHERE id=?", o["id"])
        q("UPDATE users SET balance=balance+? WHERE id=?", o["price"], o["uid"])
        await bot.send_message(o["uid"], f"❌ Buyurtma #{o['id']} bekor qilindi, {som(o['price'])} balansga qaytarildi.")
    await c.message.edit_text(c.message.html_text + f"\n\n{'✅ Bajarildi' if act == 'ok' else '❌ Bekor qilindi (qaytarildi)'}",
                              parse_mode="HTML")
    await c.answer("Tayyor")


@dp.message(Command("admin"))
async def admin(m: Message):
    if m.from_user.id not in ADMINS:
        return
    n = q("SELECT COUNT(*) c, COALESCE(SUM(balance),0) b FROM users", one=True)
    pp = q("SELECT COUNT(*) c FROM payments WHERE status='pending'", one=True)["c"]
    op = q("SELECT COUNT(*) c FROM orders WHERE status='pending'", one=True)["c"]
    rev = q("SELECT COALESCE(SUM(price),0) s FROM orders WHERE status='ok'", one=True)["s"]
    await m.answer(f"🛠 <b>Admin panel</b>\n👥 Foydalanuvchilar: {n['c']}\n💰 Umumiy balans: {som(n['b'])}\n"
                   f"⏳ Kutilayotgan to'lovlar: {pp}\n⏳ Kutilayotgan buyurtmalar: {op}\n📈 Bajarilgan savdo: {som(rev)}\n\n"
                   f"/addbalance ID SUMMA — balans qo'shish\n/broadcast MATN — hammaga xabar", parse_mode="HTML")


@dp.message(Command("addbalance"))
async def addbalance(m: Message, command: CommandObject):
    if m.from_user.id not in ADMINS:
        return
    try:
        uid, amt = map(int, command.args.split())
        q("UPDATE users SET balance=balance+? WHERE id=?", amt, uid)
        await m.answer("✅ Bajarildi")
        await bot.send_message(uid, f"💰 Balansingiz {som(amt)} ga o'zgartirildi.")
    except Exception:
        await m.answer("Format: /addbalance 123456789 50000")


@dp.message(Command("broadcast"))
async def broadcast(m: Message, command: CommandObject):
    if m.from_user.id not in ADMINS or not command.args:
        return
    ok = 0
    for r in q("SELECT id FROM users"):
        try:
            await bot.send_message(r["id"], command.args)
            ok += 1
            await asyncio.sleep(0.05)
        except Exception:
            pass
    await m.answer(f"📣 Yuborildi: {ok}")


# ---------------------------------------------------------------- API
def verify(init):
    try:
        d = dict(parse_qsl(init, strict_parsing=True))
        h = d.pop("hash")
        s = "\n".join(f"{k}={v}" for k, v in sorted(d.items()))
        key = hmac.new(b"WebAppData", TOKEN.encode(), hashlib.sha256).digest()
        if hmac.compare_digest(hmac.new(key, s.encode(), hashlib.sha256).hexdigest(), h) and time.time() - int(d["auth_date"]) < 86400:
            return json.loads(d["user"])
    except Exception:
        pass


def price_of(kind, key):
    try:
        if kind == "robux": return ROBUX[int(key)], f"{int(key)} Robux (gamepass)"
        if kind == "robux_code": return ROBUX_CODE[int(key)], f"{int(key)} Robux (kod)"
        if kind == "stars":
            n = int(key)
            if 50 <= n <= 1000000: return n * STAR_PRICE, f"{n} Telegram Stars"
        if kind == "premium": return PREMIUM[int(key)], f"Telegram Premium {int(key)} oy"
        if kind == "gift":
            e, s = GIFTS[int(key)]
            return s * GIFT_STAR_PRICE, f"Sovg'a {e} ({s}⭐)"
    except Exception:
        pass
    return None, None


async def api_me(r):
    b = await r.json()
    tu = verify(b.get("init", ""))
    if not tu:
        return web.json_response({"error": "auth"}, status=401)
    u = upsert_user(tu)
    pays = [dict(id=x["id"], amount=x["amount"], status=x["status"], date=fdate(x["created"]))
            for x in q("SELECT * FROM payments WHERE uid=? ORDER BY id DESC LIMIT 30", u["id"])]
    ords = [dict(id=x["id"], title=x["title"], price=x["price"], status=x["status"], date=fdate(x["created"]))
            for x in q("SELECT * FROM orders WHERE uid=? ORDER BY id DESC LIMIT 30", u["id"])]
    me = await bot.get_me()
    refs = q("SELECT COUNT(*) c FROM users WHERE ref_by=?", u["id"], one=True)["c"]
    return web.json_response(dict(
        user=dict(id=u["id"], name=u["name"], username=u["username"], balance=u["balance"], ref_balance=u["ref_balance"]),
        payments=pays, orders=ords, refs=refs, ref_link=f"https://t.me/{me.username}?start=ref{u['id']}",
        catalog=dict(robux=ROBUX, robux_code=ROBUX_CODE, stars=STARS, premium=PREMIUM,
                     gifts=[dict(e=e, s=s, price=s * GIFT_STAR_PRICE) for e, s in GIFTS], star_price=STAR_PRICE),
        support=SUPPORT, card=CARD))


async def api_order(r):
    b = await r.json()
    tu = verify(b.get("init", ""))
    if not tu:
        return web.json_response({"error": "auth"}, status=401)
    u = upsert_user(tu)
    price, title = price_of(b.get("kind"), b.get("key"))
    target = str(b.get("data", "")).strip()[:100]
    if not price:
        return web.json_response({"error": "Noto'g'ri mahsulot"})
    if b["kind"] != "robux_code" and len(target) < 3:
        return web.json_response({"error": "Username/akkaunt ma'lumotini kiriting"})
    cur = q("UPDATE users SET balance=balance-? WHERE id=? AND balance>=?", price, u["id"], price)
    if cur.rowcount == 0:
        return web.json_response({"error": "Balans yetarli emas"})
    oid = q("INSERT INTO orders(uid,title,price,data,created) VALUES(?,?,?,?,?)", u["id"], title, price, target, int(time.time())).lastrowid
    kb = InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="✅ Bajarildi", callback_data=f"ord:ok:{oid}"),
        InlineKeyboardButton(text="❌ Bekor+qaytarish", callback_data=f"ord:no:{oid}")]])
    await notify_admins(f"🛒 <b>Yangi buyurtma #{oid}</b>\n{uname(u)}\n📦 {title}\n💵 {som(price)}\n📝 Ma'lumot: <code>{target or '-'}</code>", kb)
    return web.json_response({"ok": True, "id": oid})


async def api_topup(r):
    b = await r.json()
    tu = verify(b.get("init", ""))
    if not tu:
        return web.json_response({"error": "auth"}, status=401)
    u = upsert_user(tu)
    try:
        amt = int(b["amount"])
        assert 5000 <= amt <= 50_000_000
    except Exception:
        return web.json_response({"error": "Summa 5 000 so'mdan kam bo'lmasin"})
    pid = q("INSERT INTO payments(uid,amount,created) VALUES(?,?,?)", u["id"], amt, int(time.time())).lastrowid
    await bot.send_message(u["id"], f"💳 To'lov #{pid}\nKarta: <code>{CARD}</code>\nSumma: <b>{som(amt)}</b>\n\n"
                                    f"O'tkazgach <b>chek rasmini shu yerga yuboring</b> 📸", parse_mode="HTML")
    return web.json_response({"ok": True, "id": pid, "card": CARD})


# NOTE: "Avto-to'lov (HUMO)" uchun to'lov provayderi (Click/Payme/HUMO API) kerak.
# Provayder callback'ida: q("UPDATE users SET balance=balance+? ...") chaqirib balansni avtomatik to'ldiring.




@web.middleware
async def cors(request, handler):
    resp = web.Response() if request.method == "OPTIONS" else await handler(request)
    resp.headers["Access-Control-Allow-Origin"] = ORIGIN
    resp.headers["Access-Control-Allow-Methods"] = "POST, GET, OPTIONS"
    resp.headers["Access-Control-Allow-Headers"] = "Content-Type"
    return resp


async def health(_):
    return web.Response(text="UZB Donate bot ishlayapti ✅")


async def keep_alive():
    """Render bepul rejimida uxlab qolmasligi uchun o'zini har 10 daqiqada chaqiradi."""
    url = os.getenv("RENDER_EXTERNAL_URL")
    if not url:
        return
    async with aiohttp.ClientSession() as ses:
        while True:
            await asyncio.sleep(600)
            try:
                await ses.get(url)
            except Exception:
                pass


async def main():
    if not TOKEN:
        raise SystemExit("BOT_TOKEN kiritilmagan (Render -> Environment).")
    if not WEBAPP_URL.startswith("https://"):
        raise SystemExit("WEBAPP_URL kiritilmagan: Vercel sayt manzili (https://...) kerak.")
    app = web.Application(middlewares=[cors])
    app.add_routes([web.get("/", health), web.post("/api/me", api_me),
                    web.post("/api/order", api_order), web.post("/api/topup", api_topup)])
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "0.0.0.0", PORT).start()
    await bot.delete_webhook(drop_pending_updates=True)
    await bot.set_chat_menu_button(menu_button=MenuButtonWebApp(text="🛍 Do'kon", web_app=WebAppInfo(url=WEBAPP_URL)))
    asyncio.create_task(keep_alive())
    print(f"✅ Bot ishga tushdi | API port {PORT} | Sayt: {WEBAPP_URL}")
    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())