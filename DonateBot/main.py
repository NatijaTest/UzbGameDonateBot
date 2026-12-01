"""
UZB Donate — SAYT + BOT + API, hammasi BITTA main.py da.

Render:  Build: pip install -r requirements.txt   |   Start: python main.py
Environment Variables:
    BOT_TOKEN     = @BotFather tokeni (YANGI token)
    ADMIN_IDS     = admin raqamli ID (vergul bilan bir nechta)
    CARD          = karta raqami
    DATABASE_URL  = Neon (postgresql://...) — doimiy baza. Bo'lmasa SQLite ishlaydi (Render'da o'chib ketadi!)
    WEBAPP_URL    = QO'YMANG (Render o'zi beradi). Eski Vercel manzili bo'lsa — o'chiring.
"""
import asyncio, hashlib, hmac, json, math, os, re, sqlite3, time
from datetime import datetime, timedelta, timezone
from urllib.parse import parse_qsl

import aiohttp
from aiohttp import web
from aiogram import Bot, Dispatcher, F
from aiogram.filters import Command, CommandObject, CommandStart
from aiogram.types import (CallbackQuery, InlineKeyboardButton,
                           InlineKeyboardMarkup, MenuButtonWebApp, Message, WebAppInfo)

if os.path.exists(".env"):
    for _l in open(".env", encoding="utf-8"):
        _l = _l.strip()
        if _l and not _l.startswith("#") and "=" in _l:
            _k, _v = _l.split("=", 1)
            os.environ.setdefault(_k.strip(), _v.strip().strip('"').strip("'"))

TOKEN = os.getenv("BOT_TOKEN", "")
ADMINS = [int(x) for x in os.getenv("ADMIN_IDS", "").replace(" ", "").split(",") if x]
WEBAPP_URL = (os.getenv("WEBAPP_URL") or os.getenv("RENDER_EXTERNAL_URL") or "").rstrip("/")
ORIGIN = os.getenv("ALLOWED_ORIGIN", WEBAPP_URL or "*")
CARD = os.getenv("CARD", "9860 0000 0000 0000")
DATABASE_URL = os.getenv("DATABASE_URL", "")
DB_PATH = os.getenv("DB_PATH", "donate.db")
PORT = int(os.getenv("PORT", "8080"))
SUPPORT = "Guest5214"
REF_PERCENT = 1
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

# ---------------------------------------------------------------- DB (Postgres yoki SQLite)
PG = DATABASE_URL.startswith("postgres")


class Res:
    def __init__(self, rows=None, rowcount=0, lastrowid=None):
        self.rows, self.rowcount, self.lastrowid = rows, rowcount, lastrowid


if PG:
    import psycopg
    from psycopg.rows import dict_row

    _conn = None

    def _c():
        global _conn
        if _conn is None or _conn.closed:
            _conn = psycopg.connect(DATABASE_URL, autocommit=True, row_factory=dict_row)
        return _conn

    PG_SCHEMA = """
    CREATE TABLE IF NOT EXISTS users(id BIGINT PRIMARY KEY, name TEXT, username TEXT,
      balance BIGINT DEFAULT 0, ref_balance BIGINT DEFAULT 0, ref_by BIGINT, created BIGINT);
    CREATE TABLE IF NOT EXISTS payments(id SERIAL PRIMARY KEY, uid BIGINT, amount BIGINT,
      status TEXT DEFAULT 'pending', created BIGINT);
    CREATE TABLE IF NOT EXISTS orders(id SERIAL PRIMARY KEY, uid BIGINT, title TEXT,
      price BIGINT, data TEXT, status TEXT DEFAULT 'pending', created BIGINT);
    CREATE TABLE IF NOT EXISTS codes(id SERIAL PRIMARY KEY, kind TEXT, code TEXT,
      used INTEGER DEFAULT 0, order_id INTEGER);
    """
    for stmt in PG_SCHEMA.split(";"):
        if stmt.strip():
            _c().execute(stmt)

    def q(sql, *a, one=False):
        s = sql.lstrip().upper()
        sql2 = sql.replace("?", "%s")
        if s.startswith("INSERT") and "RETURNING" not in s:
            sql2 += " RETURNING id"
        for attempt in (0, 1):
            try:
                cur = _c().execute(sql2, a)
                break
            except psycopg.OperationalError:
                global _conn
                _conn = None
                if attempt:
                    raise
        if s.startswith("SELECT"):
            return cur.fetchone() if one else cur.fetchall()
        lid = cur.fetchone()["id"] if s.startswith("INSERT") else None
        return Res(rowcount=cur.rowcount, lastrowid=lid)
else:
    db = sqlite3.connect(DB_PATH, check_same_thread=False)
    db.row_factory = sqlite3.Row
    db.executescript("""
    CREATE TABLE IF NOT EXISTS users(id INTEGER PRIMARY KEY, name TEXT, username TEXT,
      balance INTEGER DEFAULT 0, ref_balance INTEGER DEFAULT 0, ref_by INTEGER, created INTEGER);
    CREATE TABLE IF NOT EXISTS payments(id INTEGER PRIMARY KEY AUTOINCREMENT, uid INTEGER, amount INTEGER,
      status TEXT DEFAULT 'pending', created INTEGER);
    CREATE TABLE IF NOT EXISTS orders(id INTEGER PRIMARY KEY AUTOINCREMENT, uid INTEGER, title TEXT,
      price INTEGER, data TEXT, status TEXT DEFAULT 'pending', created INTEGER);
    CREATE TABLE IF NOT EXISTS codes(id INTEGER PRIMARY KEY AUTOINCREMENT, kind TEXT, code TEXT,
      used INTEGER DEFAULT 0, order_id INTEGER);
    """)

    def q(sql, *a, one=False):
        cur = db.execute(sql, a)
        db.commit()
        if sql.lstrip().upper().startswith("SELECT"):
            return cur.fetchone() if one else cur.fetchall()
        return Res(rowcount=cur.rowcount, lastrowid=cur.lastrowid)


def upsert_user(u, ref=None):
    row = q("SELECT * FROM users WHERE id=?", u["id"], one=True)
    name = ((u.get("first_name") or "") + " " + (u.get("last_name") or "")).strip() or "User"
    if not row:
        ref = ref if ref and ref != u["id"] and q("SELECT 1 AS x FROM users WHERE id=?", ref, one=True) else None
        q("INSERT INTO users(id,name,username,ref_by,created) VALUES(?,?,?,?,?)",
          u["id"], name, u.get("username"), ref, int(time.time()))
    else:
        q("UPDATE users SET name=?, username=? WHERE id=?", name, u.get("username"), u["id"])
    return q("SELECT * FROM users WHERE id=?", u["id"], one=True)


def fdate(ts):
    return (datetime.fromtimestamp(ts, timezone.utc) + timedelta(hours=5)).strftime("%d.%m.%Y %H:%M")


def som(n):
    return f"{int(n):,}".replace(",", " ") + " so'm"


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
    # bir marta bajarilishini kafolatlaymiz
    new = "ok" if act == "ok" else "no"
    r = q("UPDATE payments SET status=? WHERE id=? AND status='pending'", new, int(pid))
    if r.rowcount == 0:
        return await c.answer("Allaqachon ko'rib chiqilgan", show_alert=True)
    p = q("SELECT * FROM payments WHERE id=?", int(pid), one=True)
    if act == "ok":
        q("UPDATE users SET balance=balance+? WHERE id=?", p["amount"], p["uid"])
        u = q("SELECT * FROM users WHERE id=?", p["uid"], one=True)
        if u["ref_by"]:
            q("UPDATE users SET ref_balance=ref_balance+? WHERE id=?", p["amount"] * REF_PERCENT // 100, u["ref_by"])
        await bot.send_message(p["uid"], f"✅ Balansingiz <b>{som(p['amount'])}</b> ga to'ldirildi!", parse_mode="HTML")
    else:
        await bot.send_message(p["uid"], f"❌ To'lov #{p['id']} rad etildi. Savol bo'lsa: @{SUPPORT}")
    await c.message.edit_caption(caption=(c.message.caption or "") + f"\n\n{'✅ Tasdiqlandi' if act == 'ok' else '❌ Rad etildi'}")
    await c.answer("Tayyor")


@dp.callback_query(F.data.startswith("ord:"))
async def ord_cb(c: CallbackQuery):
    if c.from_user.id not in ADMINS:
        return await c.answer("Ruxsat yo'q", show_alert=True)
    _, act, oid = c.data.split(":")
    new = "ok" if act == "ok" else "no"
    r = q("UPDATE orders SET status=? WHERE id=? AND status='pending'", new, int(oid))
    if r.rowcount == 0:
        return await c.answer("Allaqachon ko'rib chiqilgan", show_alert=True)
    o = q("SELECT * FROM orders WHERE id=?", int(oid), one=True)
    if act == "ok":
        await bot.send_message(o["uid"], f"✅ Buyurtma #{o['id']} ({o['title']}) bajarildi!")
    else:
        q("UPDATE users SET balance=balance+? WHERE id=?", o["price"], o["uid"])
        await bot.send_message(o["uid"], f"❌ Buyurtma #{o['id']} bekor qilindi, {som(o['price'])} balansga qaytarildi.")
    await c.message.edit_text(c.message.html_text + f"\n\n{'✅ Bajarildi' if act == 'ok' else '❌ Bekor qilindi (qaytarildi)'}",
                              parse_mode="HTML")
    await c.answer("Tayyor")


@dp.message(Command("admin"))
async def admin(m: Message):
    if m.from_user.id not in ADMINS:
        return
    n = q("SELECT COUNT(*) AS c, COALESCE(SUM(balance),0) AS b FROM users", one=True)
    pp = q("SELECT COUNT(*) AS c FROM payments WHERE status='pending'", one=True)["c"]
    op = q("SELECT COUNT(*) AS c FROM orders WHERE status='pending'", one=True)["c"]
    rev = q("SELECT COALESCE(SUM(price),0) AS s FROM orders WHERE status='ok'", one=True)["s"]
    await m.answer(f"🛠 <b>Admin panel</b>\n👥 Foydalanuvchilar: {n['c']}\n💰 Umumiy balans: {som(n['b'])}\n"
                   f"⏳ Kutilayotgan to'lovlar: {pp}\n⏳ Kutilayotgan buyurtmalar: {op}\n📈 Bajarilgan savdo: {som(rev)}\n\n"
                   f"/addbalance ID SUMMA — balans qo'shish\n/broadcast MATN — hammaga xabar\n"
                   f"/stock — Robux kodlar ombori\n"
                   f"/addcodes MIQDOR (keyingi qatorlarda kodlar) — kod qo'shish", parse_mode="HTML")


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


@dp.message(Command("addcodes"))
async def addcodes(m: Message, command: CommandObject):
    """/addcodes 100
    CODE1
    CODE2   — 100 Robux kodlarini omborga qo'shadi"""
    if m.from_user.id not in ADMINS:
        return
    try:
        lines = [x.strip() for x in (command.args or "").splitlines() if x.strip()]
        amount = int(lines[0].split()[0])
        rest = lines[0].split()[1:] + lines[1:]
        if amount not in ROBUX_CODE or not rest:
            raise ValueError
        for code in rest:
            q("INSERT INTO codes(kind,code) VALUES(?,?)", f"robux_code:{amount}", code)
        await m.answer(f"✅ {len(rest)} ta {amount} Robux kodi qo'shildi.")
    except Exception:
        await m.answer("Format:\n/addcodes 100\nKOD1\nKOD2\n\nMiqdor: " + ", ".join(map(str, ROBUX_CODE)))


@dp.message(Command("stock"))
async def stock(m: Message):
    if m.from_user.id not in ADMINS:
        return
    rows = q("SELECT kind, COUNT(*) AS c FROM codes WHERE used=0 GROUP BY kind")
    have = {r["kind"]: r["c"] for r in rows}
    txt = "📦 <b>Robux kodlar ombori</b>\n" + "\n".join(f"{a} Robux: <b>{have.get(f'robux_code:{a}', 0)}</b> ta" for a in ROBUX_CODE)
    await m.answer(txt, parse_mode="HTML")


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
        calc = hmac.new(key, s.encode(), hashlib.sha256).hexdigest()
        if hmac.compare_digest(calc, h) and time.time() - int(d["auth_date"]) < 86400:
            return json.loads(d["user"])
    except Exception:
        pass
    return None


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


async def check_gamepass(target, robux):
    """Gamepass havolasini tekshiradi. Qaytaradi: (xato_matni|None, izoh)."""
    mt = re.search(r"(?:game-pass(?:es)?/|^)(\d{5,})", target)
    if not mt:
        return "Gamepass havolasi noto'g'ri. Misol: roblox.com/game-pass/12345678/nom", ""
    gid = mt.group(1)
    need = math.ceil(robux / 0.7)  # Roblox 30% oladi
    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=8)) as ses:
            async with ses.get(f"https://apis.roblox.com/game-passes/v1/game-passes/{gid}/product-info") as r:
                if r.status == 404:
                    return "Bunday gamepass topilmadi", ""
                if r.status != 200:
                    return None, f"⚠️ Roblox tekshiruvi ishlamadi (HTTP {r.status}), qo'lda tekshiring. Kerakli narx: {need}"
                d = await r.json()
        price = d.get("PriceInRobux")
        if not d.get("IsForSale") or price is None:
            return "Gamepass sotuvda emas (narxini qo'ying)", ""
        if int(price) != need:
            return f"Gamepass narxi {need} Robux bo'lishi kerak (hozir {price}). Roblox 30% oladi.", ""
        owner = (d.get("Creator") or {}).get("Name", "?")
        return None, f"✅ Gamepass #{gid}: narx {price} R, egasi {owner}"
    except Exception:
        return None, f"⚠️ Roblox tekshiruvi ishlamadi, qo'lda tekshiring. Kerakli narx: {need}"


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
    refs = q("SELECT COUNT(*) AS c FROM users WHERE ref_by=?", u["id"], one=True)["c"]
    return web.json_response(dict(
        user=dict(id=u["id"], name=u["name"], username=u["username"], balance=int(u["balance"]), ref_balance=int(u["ref_balance"])),
        payments=pays, orders=ords, refs=refs, ref_link=f"https://t.me/{me.username}?start=ref{u['id']}",
        catalog=dict(robux=ROBUX, robux_code=ROBUX_CODE, stars=STARS, premium=PREMIUM,
                     gifts=[dict(e=e, s=s, price=s * GIFT_STAR_PRICE) for e, s in GIFTS], star_price=STAR_PRICE),
        support=SUPPORT, card=CARD))


async def deliver_code(oid, uid, kind_key, title, price, u):
    """Robux (kod): omborda kod bo'lsa — avtomatik yuboradi."""
    q("UPDATE codes SET used=1, order_id=? WHERE id=(SELECT id FROM codes WHERE kind=? AND used=0 ORDER BY id LIMIT 1)",
      oid, kind_key)
    row = q("SELECT code FROM codes WHERE order_id=?", oid, one=True)
    if not row:
        return False
    q("UPDATE orders SET status='ok', data=? WHERE id=?", "AVTO", oid)
    await bot.send_message(uid, f"✅ Buyurtma #{oid} ({title}) tayyor!\n\n🔑 Kodingiz:\n<code>{row['code']}</code>\n\n"
                                f"Kodni roblox.com/redeem sahifasida kiriting.", parse_mode="HTML")
    await notify_admins(f"🤖 Avto-yetkazildi #{oid}: {title}\n{uname(u)}\n💵 {som(price)}")
    return True


async def api_order(r):
    b = await r.json()
    tu = verify(b.get("init", ""))
    if not tu:
        return web.json_response({"error": "auth"}, status=401)
    u = upsert_user(tu)
    kind = b.get("kind")
    price, title = price_of(kind, b.get("key"))
    target = str(b.get("data", "")).strip()[:150]
    if not price:
        return web.json_response({"error": "Noto'g'ri mahsulot"})
    if kind != "robux_code" and len(target) < 3:
        return web.json_response({"error": "Kerakli ma'lumotni kiriting"})

    note = ""
    if kind == "robux":
        err, note = await check_gamepass(target, int(b["key"]))
        if err:
            return web.json_response({"error": err})
    if kind == "robux_code":
        have = q("SELECT COUNT(*) AS c FROM codes WHERE kind=? AND used=0", f"robux_code:{int(b['key'])}", one=True)["c"]
        if not have:
            return web.json_response({"error": "Bu kod hozir omborda yo'q. Boshqa miqdor tanlang yoki adminga yozing."})

    cur = q("UPDATE users SET balance=balance-? WHERE id=? AND balance>=?", price, u["id"], price)
    if cur.rowcount == 0:
        return web.json_response({"error": "Balans yetarli emas"})
    oid = q("INSERT INTO orders(uid,title,price,data,created) VALUES(?,?,?,?,?)",
            u["id"], title, price, target, int(time.time())).lastrowid

    if kind == "robux_code":
        if await deliver_code(oid, u["id"], f"robux_code:{int(b['key'])}", title, price, u):
            return web.json_response({"ok": True, "id": oid})

    kb = InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="✅ Bajarildi", callback_data=f"ord:ok:{oid}"),
        InlineKeyboardButton(text="❌ Bekor+qaytarish", callback_data=f"ord:no:{oid}")]])
    await notify_admins(f"🛒 <b>Yangi buyurtma #{oid}</b>\n{uname(u)}\n📦 {title}\n💵 {som(price)}\n"
                        f"📝 Ma'lumot: <code>{target or '-'}</code>\n{note}", kb)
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


@web.middleware
async def cors(request, handler):
    resp = web.Response() if request.method == "OPTIONS" else await handler(request)
    resp.headers["Access-Control-Allow-Origin"] = ORIGIN
    resp.headers["Access-Control-Allow-Methods"] = "POST, GET, OPTIONS"
    resp.headers["Access-Control-Allow-Headers"] = "Content-Type"
    return resp


async def health(_):
    return web.Response(text="UZB Donate bot ishlayapti ✅")


# ------------------------------------------------------------ SAYT (frontend)
SITE_HTML = r"""<!doctype html>
<html lang="uz">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
  <meta name="theme-color" content="#0c0a1c">
  <title>UZB Donate</title>
  <script src="https://telegram.org/js/telegram-web-app.js"></script>
  <link rel="stylesheet" href="style.css">
</head>
<body>
  <div id="app"><div class="card center">Yuklanmoqda…</div></div>

  <div class="sheet" id="sheet">
    <div class="sheet-body">
      <div class="grab"></div>
      <div id="sheetContent"></div>
    </div>
  </div>

  <div class="toast" id="toast"></div>
  <script src="script.js"></script>
</body>
</html>
"""
SITE_CSS = r""":root{
  --bg:#0c0a1c; --glass:rgba(255,255,255,.07); --line:rgba(255,255,255,.15);
  --text:#fff; --muted:#b9b3d9; --accent:#7c5cf0; --ok:#6ee7a0; --bad:#ff7a8a;
}
*{box-sizing:border-box;-webkit-tap-highlight-color:transparent}
html,body{margin:0}
body{
  font-family:system-ui,-apple-system,"Segoe UI",Roboto,sans-serif;color:var(--text);
  background:radial-gradient(circle at 15% 0,#2d1560 0,transparent 55%),
             radial-gradient(circle at 100% 40%,#3a0f45 0,transparent 45%),var(--bg);
  min-height:100vh;padding:14px 14px calc(40px + env(safe-area-inset-bottom));
  padding-top:calc(14px + env(safe-area-inset-top));
}
#app{max-width:520px;margin:0 auto}
.center{text-align:center;color:var(--muted)}

.card{background:var(--glass);border:1px solid var(--line);border-radius:18px;padding:16px;backdrop-filter:blur(10px)}
.hero{background:linear-gradient(135deg,#8b3dff,#e0287a);border:0}
.hero .sub{color:#f1e9ff}
.top{display:flex;justify-content:space-between;align-items:center;gap:10px}
.big{font-size:44px;font-weight:800;line-height:1.1;margin-top:6px}
.big small{font-size:18px;font-weight:600;opacity:.85}
h3{margin:20px 2px 10px;font-size:15px;color:#e8e3ff}
.sub{color:var(--muted);font-size:12px}

.grid{display:grid;grid-template-columns:1fr 1fr;gap:10px}
.g3{grid-template-columns:repeat(3,1fr)}
.item{cursor:pointer;transition:transform .12s,border-color .12s}
.item:active{transform:scale(.97)}
.item:hover{border-color:#a78bfa}
.item b{display:block;font-size:16px;margin-top:2px}
.ic{width:44px;height:44px;border-radius:13px;display:grid;place-items:center;font-size:22px;font-weight:800;
    margin-bottom:10px;background:linear-gradient(135deg,#ff7a45,#f5a623)}
.ic.pink{background:linear-gradient(135deg,#ff4d8d,#8b5cf6)}
.ic.blue{background:linear-gradient(135deg,#4f7cff,#8b5cf6)}
.ic.green{background:linear-gradient(135deg,#1fb561,#0f8a48)}
.ic.card-ic{background:linear-gradient(135deg,#ffc83d,#ff9f1a)}
.wide{margin-bottom:10px;background:linear-gradient(135deg,rgba(124,92,240,.35),rgba(255,255,255,.05))}
.wide b{font-size:26px;letter-spacing:.5px}

.btn{width:100%;padding:14px;border:0;border-radius:14px;font-weight:700;font-size:15px;color:#fff;
     background:var(--accent);margin-top:10px;cursor:pointer}
.btn.green{background:linear-gradient(#1a9b4b,#107a38)}
.btn.ghost{background:var(--glass);border:1px solid var(--line)}
.btn.sm{width:auto;padding:9px 16px;margin:0;background:rgba(255,255,255,.22)}
.btn:disabled{opacity:.5}

.sheet{position:fixed;inset:0;background:rgba(0,0,0,.6);display:none;align-items:flex-end;z-index:20}
.sheet.open{display:flex}
.sheet-body{background:#15112e;border-radius:24px 24px 0 0;padding:10px 16px calc(20px + env(safe-area-inset-bottom));
            width:100%;max-width:520px;margin:0 auto;max-height:90vh;overflow:auto;animation:up .2s ease-out}
@keyframes up{from{transform:translateY(40px);opacity:0}to{transform:none;opacity:1}}
.grab{width:46px;height:4px;border-radius:4px;background:var(--line);margin:0 auto 14px}
.head{display:flex;gap:12px;align-items:center;margin-bottom:14px}
.head .ic{margin:0}.head b{font-size:20px}

.opt{text-align:center;padding:12px 4px}
.opt b{font-size:15px}.opt .sub{display:block;margin-top:3px}
.opt.emoji span{font-size:34px;display:block}

input{width:100%;padding:13px;border-radius:12px;border:1px solid var(--line);background:var(--glass);
      color:#fff;font-size:16px;margin-top:6px;outline:none}
input:focus{border-color:#a78bfa}
label{display:block;margin-top:12px;font-size:14px}
.row{display:flex;justify-content:space-between;align-items:center;padding:6px 0;gap:10px}
.good{color:var(--ok)}.bad{color:var(--bad)}
.tag{font-size:12px;padding:5px 10px;border-radius:10px;white-space:nowrap}
.tag.ok{background:#1f6f3d}.tag.no{background:#6b2230;color:#ffb3bd}.tag.pending{background:#6b5a1f}
.tabs{display:grid;grid-template-columns:1fr 1fr;gap:8px;margin-bottom:6px}
.tabs .btn{margin:0}
.link{word-break:break-all;font-size:14px}

.toast{position:fixed;left:50%;bottom:30px;transform:translateX(-50%) translateY(20px);background:#241d4d;border:1px solid var(--line);
       padding:12px 18px;border-radius:14px;opacity:0;pointer-events:none;transition:.25s;z-index:30;max-width:90%;text-align:center}
.toast.show{opacity:1;transform:translateX(-50%)}
"""
SITE_JS = r"""const API_URL = "";   // sayt va bot bir serverda

const tg = window.Telegram && window.Telegram.WebApp;
if (tg) { tg.ready(); tg.expand(); }
const DEMO = !tg || !tg.initData;

const $ = s => document.querySelector(s);
const esc = s => String(s ?? "").replace(/[&<>"']/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const fm = n => String(n).replace(/\B(?=(\d{3})+(?!\d))/g, " ") + " so'm";
let S = null;
let curKind = "robux";

const DEMO_DATA = {
  user: { id: 123456789, name: "Demo Foydalanuvchi", username: "demo_user", balance: 0, ref_balance: 0 },
  payments: [], orders: [], refs: 0,
  ref_link: "https://t.me/your_bot?start=ref123456789",
  support: "Guest5214", card: "9860 0000 0000 0000",
  catalog: {
    robux: { 80: 14000, 160: 28000, 200: 36000, 240: 42000, 320: 56000, 500: 67000, 1000: 130000, 1500: 197000, 2000: 257000, 2500: 325000, 3000: 385000, 3500: 450000, 4000: 510000, 4500: 575000, 5250: 622000, 11000: 1290000, 24000: 2560000 },
    robux_code: { 50: 14000, 100: 27000, 275: 45000, 360: 55000, 555: 75000, 1000: 140000, 2500: 330000, 5250: 650000, 11000: 1290000 },
    stars: [50, 75, 100, 150, 250, 350, 500, 750, 1000, 1500, 2500, 5000],
    premium: { 3: 160000, 6: 222000, 12: 403000 },
    gifts: [["💝", 15], ["🧸", 15], ["🎁", 25], ["🌹", 25], ["🎂", 50], ["💐", 50], ["🚀", 50], ["🍾", 50], ["🏆", 100], ["💍", 100], ["💎", 100]]
      .map(([e, s]) => ({ e, s, price: s * 190 })),
    star_price: 200
  }
};

function toast(msg) {
  const t = $("#toast"); t.textContent = msg; t.classList.add("show");
  clearTimeout(toast.t); toast.t = setTimeout(() => t.classList.remove("show"), 3200);
}
function openS(html) { $("#sheetContent").innerHTML = html; $("#sheet").classList.add("open"); }
function closeS() { $("#sheet").classList.remove("open"); }
$("#sheet").addEventListener("click", e => { if (e.target.id === "sheet") closeS(); });

function openSupport() {
  const url = "https://t.me/" + (S ? S.support : "Guest5214");
  if (tg && tg.openTelegramLink) tg.openTelegramLink(url); else window.open(url, "_blank");
}

async function api(path, body = {}) {
  if (DEMO) return path === "me" ? DEMO_DATA : { error: "Demo rejim: buyurtma va to'lov faqat Telegram ichida ishlaydi" };
  try {
    const r = await fetch(API_URL + "/api/" + path, {
      method: "POST", headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ ...body, init: tg.initData })
    });
    const txt = await r.text();
    try { return JSON.parse(txt); }
    catch { return { error: "Server xatosi (HTTP " + r.status + ")" }; }
  } catch (e) { return { error: "Server bilan aloqa yo'q" }; }
}

async function load() {
  S = await api("me");
  if (!S || S.error) { $("#app").innerHTML = '<div class="card center">Xatolik: ' + esc(S && S.error || "server javob bermadi") + '<br>Botdan qayta oching.</div>'; return; }
  render();
}

function render() {
  const u = S.user;
  $("#app").innerHTML = `
  <div class="card hero">
    <div class="top">
      <div><b>${esc(u.name)}</b><div class="sub">${u.username ? "@" + esc(u.username) : "ID: " + u.id}</div></div>
      <button class="btn sm" onclick="topup()">+ Balans</button>
    </div>
    <div class="sub" style="margin-top:16px">💰 Hamyon balansingiz</div>
    <div class="big">${fm(u.balance).replace(" so'm", "")} <small>so'm</small></div>
    <div class="sub" style="margin-top:6px">Buyurtmalar: ${S.orders.length}${DEMO ? " · DEMO rejim" : ""}</div>
  </div>

  <h3>🛒 Mahsulotlar</h3>
  <div class="card item wide" onclick="openSupport()">
    <div class="ic pink">💎</div><b>NFT IJARA</b>
    <div class="sub">Kolleksion sovg'ani ijaraga oling ✨ (admin bilan bog'lanish)</div>
  </div>
  <div class="grid">
    <div class="card item" onclick="robuxMenu()"><div class="ic pink">R</div><b>Robux</b><div class="sub">Usulni tanlang · gamepass / kod</div></div>
    <div class="card item" onclick="starsMenu()"><div class="ic">⭐</div><b>Telegram Stars</b><div class="sub">Darhol · username</div></div>
    <div class="card item" onclick="premMenu()"><div class="ic blue">💠</div><b>Telegram Premium</b><div class="sub">3 / 6 / 12 oy</div></div>
    <div class="card item" onclick="giftMenu()"><div class="ic">🎁</div><b>Sovg'a</b><div class="sub">Telegram sovg'asi</div></div>
  </div>

  <h3>⚡ Tezkor</h3>
  <div class="grid">
    <div class="card item" onclick="acc('p')"><div class="ic blue">👤</div><b>Hisobim</b><div class="sub">Balans · tarix · buyurtma</div></div>
    <div class="card item" onclick="topup()"><div class="ic card-ic">💳</div><b>Balans to'ldirish</b><div class="sub">Karta · chek</div></div>
    <div class="card item" onclick="earn()"><div class="ic green">💵</div><b>Pul ishlash</b><div class="sub">Taklif qiling — 1% ishlang</div></div>
    <div class="card item" onclick="openSupport()"><div class="ic pink">💬</div><b>Yordam / Aloqa</b><div class="sub">@${esc(S.support)}</div></div>
  </div>`;
}

const head = (ic, t, s) => `<div class="head"><div class="ic">${ic}</div><div><b>${t}</b><div class="sub">${s}</div></div></div>`;
const opts = (list, fn) => `<div class="grid g3">` + list.map(x =>
  `<div class="card item opt" onclick="${fn}('${x[0]}')"><b>${x[1]}</b><span class="sub">${x[2]}</span></div>`).join("") + `</div>`;

function robuxMenu() {
  openS(head("R", "Robux", "Usulni tanlang") +
    `<button class="btn" onclick="robuxList('robux')">🎮 Gamepass orqali</button>
     <button class="btn ghost" onclick="robuxList('robux_code')">🔑 Kod orqali (avtomatik, akkauntsiz)</button>`);
}
function robuxList(kind) {
  curKind = kind;
  const c = S.catalog[kind];
  openS(head("R", kind === "robux" ? "Robux" : "Robux (kod)", kind === "robux" ? "Gamepass orqali" : "Kod orqali · darhol") +
    opts(Object.entries(c).map(([a, p]) => [a, a + " Robux", fm(p)]), "pickRobux"));
}
function pickRobux(a) { buy(curKind, a); }

function starsMenu() {
  openS(head("⭐", "Telegram Stars", "Darhol · username") +
    opts(S.catalog.stars.map(n => [n, n + " Stars", fm(n * S.catalog.star_price)]), "pickStars") +
    `<button class="btn ghost" onclick="customStars()">✏️ Boshqa miqdor</button>`);
}
function pickStars(n) { buy("stars", n); }
function customStars() {
  openS(head("⭐", "Stars miqdori", "50 – 1 000 000") +
    `<label>Nechta Stars?</label><input id="qty" type="number" inputmode="numeric" placeholder="masalan: 300">
     <button class="btn" onclick="buy('stars', $('#qty').value)">Davom etish</button>`);
}

function premMenu() {
  openS(head("💠", "Telegram Premium", "3 / 6 / 12 oy") +
    opts(Object.entries(S.catalog.premium).map(([m, p]) => [m, m + " oylik", fm(p)]), "pickPrem"));
}
function pickPrem(m) { buy("premium", m); }
function giftMenu() {
  openS(head("🎁", "Telegram sovg'asi", "@username'ga tushadi") + `<div class="grid g3">` +
    S.catalog.gifts.map((g, i) => `<div class="card item opt emoji" onclick="buy('gift',${i})"><span>${g.e}</span><b>${g.s} ⭐</b><span class="sub">${fm(g.price)}</span></div>`).join("") + `</div>`);
}

function priceOf(kind, key) {
  const c = S.catalog;
  if (kind === "robux" || kind === "robux_code") return c[kind][key];
  if (kind === "stars") return key * c.star_price;
  if (kind === "premium") return c.premium[key];
  return c.gifts[key].price;
}
const TITLES = { robux: "Robux (gamepass)", robux_code: "Robux (kod)", stars: "Telegram Stars", premium: "Telegram Premium", gift: "Telegram sovg'asi" };

function buy(kind, key) {
  key = Number(key);
  if (kind === "stars" && !(key >= 50 && key <= 1000000)) return toast("50 dan 1 000 000 gacha kiriting");
  const p = priceOf(kind, key), bal = S.user.balance, enough = bal >= p;
  const needTarget = kind !== "robux_code";
  const label = kind === "robux" ? "Gamepass havolasi" : "Telegram username (@ belgisiz)";
  const ph = kind === "robux" ? "roblox.com/game-pass/12345678/..." : "username";
  const hint = kind === "robux"
    ? `<div class="sub" style="margin-top:10px">⚠️ Gamepass narxini <b>${Math.ceil(key / 0.7)} Robux</b> qilib qo'ying (Roblox 30% oladi) va sotuvda bo'lsin.</div>` : "";
  const sub = kind === "stars" ? key + " Stars" : kind.startsWith("robux") ? key + " Robux" : kind === "premium" ? key + " oy" : "Buyurtma";
  openS(head("🧾", TITLES[kind], sub) +
    `<div class="card">
       <div class="row"><span class="sub">Narx</span><b>${fm(p)}</b></div>
       <div class="row"><span class="sub">Balansingiz</span><b class="${enough ? "good" : "bad"}">${fm(bal)}</b></div>
     </div>` + hint +
    (needTarget ? `<label>${label}</label><input id="target" placeholder="${ph}" autocapitalize="off" autocomplete="off">`
                : `<div class="sub" style="margin-top:12px">Kod to'lovdan so'ng darhol botga yuboriladi.</div>`) +
    (enough ? `<button class="btn green" id="buyBtn" onclick="doBuy('${kind}',${key})">✅ Sotib olish</button>`
            : `<button class="btn" onclick="topup()">💳 Balans to'ldirish</button>`));
}
async function doBuy(kind, key) {
  const btn = $("#buyBtn"); btn.disabled = true;
  const t = $("#target");
  const r = await api("order", { kind, key, data: t ? t.value.trim().replace(/^@/, "") : "" });
  btn.disabled = false;
  if (r.error) return toast(r.error);
  closeS(); toast("✅ Buyurtma #" + r.id + " qabul qilindi!"); load();
}

function topup() {
  openS(head("💳", "Balans to'ldirish", "Karta orqali · chek") +
    `<div class="card sub">💡 Summani kiriting — karta raqami botga yuboriladi. O'tkazgach chek rasmini botga yuboring, admin tasdiqlaydi.</div>
     <label>Summa (so'm)</label><input id="amount" type="number" inputmode="numeric" placeholder="masalan: 50000">
     <button class="btn green" id="topBtn" onclick="doTop()">Davom etish</button>
     <button class="btn ghost" onclick="openSupport()">💬 Yordam</button>`);
}
async function doTop() {
  const btn = $("#topBtn"); btn.disabled = true;
  const r = await api("topup", { amount: $("#amount").value });
  btn.disabled = false;
  if (r.error) return toast(r.error);
  openS(head("✅", "To'lov #" + r.id, "Botga qayting") +
    `<div class="card"><div class="sub">Karta raqami</div><b style="font-size:20px">${esc(r.card)}</b></div>
     <div class="sub" style="margin:12px 2px">Pulni o'tkazib, <b>chek rasmini botga</b> yuboring.</div>
     <button class="btn" onclick="tg ? tg.close() : closeS()">Botga qaytish</button>`);
}
function acc(tab) {
  const st = { ok: "✅ Bajarildi", no: "❌ Rad etildi", pending: "⏳ Kutilmoqda" };
  const list = tab === "p" ? S.payments.map(x => ["Balans", x.date, x.amount, x.status]) : S.orders.map(x => [x.title, x.date, x.price, x.status]);
  openS(head("👤", esc(S.user.name), "ID: " + S.user.id) +
    `<div class="card hero" style="margin-bottom:12px"><div class="sub">Hozirgi balans</div><div class="big">${fm(S.user.balance)}</div></div>
     <div class="tabs"><button class="btn ${tab === "p" ? "" : "ghost"}" onclick="acc('p')">💳 To'lovlar</button>
     <button class="btn ${tab === "o" ? "" : "ghost"}" onclick="acc('o')">🧾 Buyurtmalar</button></div>` +
    (list.length ? list.map(x => `<div class="card row" style="margin-top:8px"><div><b>${esc(x[0])}</b><div class="sub">${esc(x[1])} · ${fm(x[2])}</div></div><span class="tag ${x[3]}">${st[x[3]]}</span></div>`).join("")
                 : `<div class="sub center" style="padding:18px">Hozircha bo'sh</div>`) +
    `<button class="btn ghost" onclick="openSupport()">💬 Yordam / Aloqa</button>`);
}
function earn() {
  openS(head("💵", "Pul ishlash", "Taklif qiling — 1% ishlang") +
    `<div class="card sub">Do'stlaringiz balans to'ldirsa, sizga 1% tushadi. Bu pul alohida hisobda turadi.</div>
     <h3>🔗 Havolangiz</h3><div class="card link">${esc(S.ref_link)}</div>
     <button class="btn" onclick="copyRef()">Havolani nusxalash</button>
     <div class="card row" style="margin-top:12px"><span>👥 Takliflar</span><b>${S.refs} ta</b></div>
     <div class="card row" style="margin-top:8px"><span>💰 Referal hisob</span><b>${fm(S.user.ref_balance)}</b></div>`);
}
function copyRef() {
  const done = () => toast("Nusxalandi ✅");
  if (navigator.clipboard) navigator.clipboard.writeText(S.ref_link).then(done, () => prompt("Nusxalang:", S.ref_link));
  else prompt("Nusxalang:", S.ref_link);
}

load();
"""


def page(body, ctype):
    async def h(_):
        return web.Response(text=body, content_type=ctype, charset="utf-8", headers={"Cache-Control": "no-cache"})
    return h


def make_app():
    app = web.Application(middlewares=[cors])
    app.add_routes([web.get("/", page(SITE_HTML, "text/html")), web.get("/index.html", page(SITE_HTML, "text/html")),
                    web.get("/style.css", page(SITE_CSS, "text/css")), web.get("/script.js", page(SITE_JS, "application/javascript")),
                    web.get("/health", health), web.post("/api/me", api_me),
                    web.post("/api/order", api_order), web.post("/api/topup", api_topup)])
    return app


async def keep_alive():
    """Render bepul rejimida uxlab qolmasligi uchun o'zini har 10 daqiqada chaqiradi."""
    url = os.getenv("RENDER_EXTERNAL_URL")
    if not url:
        return
    async with aiohttp.ClientSession() as ses:
        while True:
            await asyncio.sleep(600)
            try:
                await ses.get(url + "/health")
            except Exception:
                pass


async def main():
    if not TOKEN:
        raise SystemExit("BOT_TOKEN kiritilmagan (Render -> Environment).")
    if not WEBAPP_URL.startswith("https://"):
        raise SystemExit("Sayt manzili topilmadi. Render'da avtomatik bo'ladi; boshqa hostingda WEBAPP_URL=https://domen yozing.")
    runner = web.AppRunner(make_app())
    await runner.setup()
    await web.TCPSite(runner, "0.0.0.0", PORT).start()
    await bot.delete_webhook(drop_pending_updates=True)
    await bot.set_chat_menu_button(menu_button=MenuButtonWebApp(text="🛍 Do'kon", web_app=WebAppInfo(url=WEBAPP_URL)))
    asyncio.create_task(keep_alive())
    print(f"✅ Bot ishga tushdi | port {PORT} | Sayt: {WEBAPP_URL} | Baza: {'Postgres' if PG else 'SQLite (DOIMIY EMAS!)'}")
    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())
