"""
UZB Donate — SAYT + BOT + API, hammasi BITTA main.py da.  (AVTOMATIK versiya)

Render:  Build: pip install -r requirements.txt   |   Start: python main.py
requirements.txt:  aiogram>=3.4  aiohttp  psycopg[binary]

Environment Variables:
    BOT_TOKEN      = @BotFather tokeni
    ADMIN_IDS      = admin raqamli ID (vergul bilan bir nechta)
    CARD           = karta raqami
    DATABASE_URL   = Neon (postgresql://...) — doimiy baza. Bo'lmasa SQLite (Render'da o'chib ketadi!)
    WEBAPP_URL     = QO'YMANG (Render o'zi beradi)

    --- AVTOMATIK TO'LOV (ixtiyoriy, lekin tavsiya) ---
    SMS_SECRET     = maxfiy kalit. Karta telefoniga "SMS forwarder" ilova o'rnating va u SMS matnini
                     POST  https://SAYTINGIZ/api/sms?key=SMS_SECRET   ga yuborsin (JSON {"text": "..."} yoki oddiy matn).
                     Summa mos kelsa balans AVTOMATIK to'ldiriladi.
    SMS_KEYWORDS   = (ixtiyoriy) vergul bilan so'zlar; SMS shulardan birini o'z ichiga olsa qabul qilinadi.

    --- AVTOMATIK YETKAZISH (ixtiyoriy) ---
    FULFILL_URL    = Stars/Premium/Gift/Robux uchun tashqi provayder API manzili (POST JSON qabul qiladi)
    FULFILL_KEY    = provayderga Authorization: Bearer ... sifatida yuboriladi
    FULFILL_SECRET = provayder natijani  POST /api/fulfill_cb?key=FULFILL_SECRET  ga qaytarishi uchun
"""
import asyncio, csv, hashlib, hmac, html, io, json, math, os, random, re, sqlite3, time, zipfile
from datetime import datetime, timedelta, timezone
from urllib.parse import parse_qsl

import aiohttp
from aiohttp import web
from aiogram import Bot, Dispatcher, F
from aiogram.filters import Command, CommandObject, CommandStart
from aiogram.types import (BufferedInputFile, CallbackQuery, ErrorEvent, InlineKeyboardButton,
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
SMS_SECRET = os.getenv("SMS_SECRET", "")
SMS_KEYWORDS = [x.strip().lower() for x in os.getenv("SMS_KEYWORDS", "").split(",") if x.strip()]
FULFILL_URL = os.getenv("FULFILL_URL", "")
FULFILL_KEY = os.getenv("FULFILL_KEY", "")
FULFILL_SECRET = os.getenv("FULFILL_SECRET", "")
SUPPORT = "Guest5214"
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
    CREATE TABLE IF NOT EXISTS logs(id SERIAL PRIMARY KEY, ts BIGINT, level TEXT, kind TEXT, uid BIGINT, text TEXT);
    CREATE TABLE IF NOT EXISTS settings(k TEXT PRIMARY KEY, v TEXT);
    """
    for stmt in PG_SCHEMA.split(";"):
        if stmt.strip():
            _c().execute(stmt)

    def q(sql, *a, one=False):
        global _conn
        s = sql.lstrip().upper()
        sql2 = sql.replace("?", "%s")
        ret = s.startswith("INSERT") and "RETURNING" not in s and "ON CONFLICT" not in s
        if ret:
            sql2 += " RETURNING id"
        for attempt in (0, 1):
            try:
                cur = _c().execute(sql2, a)
                break
            except psycopg.OperationalError:
                _conn = None
                if attempt:
                    raise
        if s.startswith("SELECT"):
            return cur.fetchone() if one else cur.fetchall()
        lid = cur.fetchone()["id"] if ret else None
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
    CREATE TABLE IF NOT EXISTS logs(id INTEGER PRIMARY KEY AUTOINCREMENT, ts INTEGER, level TEXT, kind TEXT, uid INTEGER, text TEXT);
    CREATE TABLE IF NOT EXISTS settings(k TEXT PRIMARY KEY, v TEXT);
    """)

    def q(sql, *a, one=False):
        cur = db.execute(sql, a)
        db.commit()
        if sql.lstrip().upper().startswith("SELECT"):
            return cur.fetchone() if one else cur.fetchall()
        return Res(rowcount=cur.rowcount, lastrowid=cur.lastrowid)


def migrate():
    """Eski bazaga yangi ustunlarni qo'shadi (xato bo'lsa — allaqachon bor)."""
    for tbl, col, typ in [("users", "banned", "INTEGER DEFAULT 0"), ("payments", "method", "TEXT"),
                          ("orders", "done_by", "TEXT"), ("orders", "finished", "BIGINT")]:
        try:
            q(f"ALTER TABLE {tbl} ADD COLUMN {col} {typ}")
        except Exception:
            pass
    try:
        q("CREATE INDEX IF NOT EXISTS logs_ts ON logs(ts)")
    except Exception:
        pass


migrate()

# ---------------------------------------------------------------- SOZLAMALAR (admin o'zgartira oladi)
DEFAULTS = {"maintenance": "0", "order_ttl_h": "24", "pay_ttl_min": "30", "min_topup": "5000",
            "max_topup": "50000000", "ref_percent": "1", "notify_auto": "1", "daily_report": "1",
            "log_keep_days": "90"}
SET = dict(DEFAULTS)
SET_HELP = {"maintenance": "1 = texnik ishlar (faqat adminlar kira oladi)",
            "order_ttl_h": "Kutilayotgan buyurtma necha soatdan so'ng AVTO bekor+qaytariladi (0 = o'chiq)",
            "pay_ttl_min": "To'lov so'rovi necha daqiqada tugaydi",
            "min_topup": "Minimal to'ldirish summasi", "max_topup": "Maksimal to'ldirish summasi",
            "ref_percent": "Referal foizi", "notify_auto": "1 = avto-yetkazishlar haqida adminga xabar",
            "daily_report": "1 = har kuni hisobot + zaxira nusxa adminga",
            "log_keep_days": "Loglar necha kun saqlanadi"}


def load_settings():
    for r in q("SELECT k, v FROM settings"):
        SET[r["k"]] = r["v"]


def set_set(k, v):
    q("INSERT INTO settings(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v", k, str(v))
    SET[k] = str(v)


def gi(k):
    try:
        return int(SET.get(k, DEFAULTS.get(k, "0")))
    except ValueError:
        return int(DEFAULTS.get(k, "0"))


def save_catalog():
    set_set("catalog", json.dumps(dict(robux=ROBUX, robux_code=ROBUX_CODE, premium=PREMIUM,
                                       star_price=STAR_PRICE, gift_star_price=GIFT_STAR_PRICE)))


def load_catalog():
    global STAR_PRICE, GIFT_STAR_PRICE
    raw = SET.get("catalog")
    if not raw:
        return
    d = json.loads(raw)
    for name, target in (("robux", ROBUX), ("robux_code", ROBUX_CODE), ("premium", PREMIUM)):
        if name in d:
            target.clear()
            target.update({int(k): int(v) for k, v in d[name].items()})
    STAR_PRICE = int(d.get("star_price", STAR_PRICE))
    GIFT_STAR_PRICE = int(d.get("gift_star_price", GIFT_STAR_PRICE))


def admin_ids():
    extra = []
    try:
        extra = [int(x) for x in json.loads(SET.get("extra_admins", "[]"))]
    except Exception:
        pass
    return list(dict.fromkeys(ADMINS + extra))


def is_admin(uid):
    return uid in admin_ids()


load_settings()
load_catalog()

# ---------------------------------------------------------------- LOG
def fdate(ts):
    return (datetime.fromtimestamp(int(ts), timezone.utc) + timedelta(hours=5)).strftime("%d.%m.%Y %H:%M")


def fdate_s(ts):
    return (datetime.fromtimestamp(int(ts), timezone.utc) + timedelta(hours=5)).strftime("%Y-%m-%d %H:%M:%S")


def som(n):
    return f"{int(n):,}".replace(",", " ") + " so'm"


def esc(s):
    return html.escape(str(s if s is not None else ""))


def log(kind, text, uid=None, level="INFO"):
    """Hamma muhim voqea bazaga yoziladi (admin /logs, /logfile orqali ko'radi)."""
    text = str(text)[:2000]
    print(f"[{level}] {kind} uid={uid} {text}", flush=True)
    try:
        q("INSERT INTO logs(ts,level,kind,uid,text) VALUES(?,?,?,?,?)", int(time.time()), level, kind, uid, text)
    except Exception as e:
        print("LOG XATO:", e, flush=True)


def logs_text(days=None, uid=None, limit=100000):
    sql, conds, params = "SELECT * FROM logs", [], []
    if days:
        conds.append("ts>=?")
        params.append(int(time.time()) - int(days) * 86400)
    if uid:
        conds.append("uid=?")
        params.append(int(uid))
    if conds:
        sql += " WHERE " + " AND ".join(conds)
    sql += " ORDER BY id ASC LIMIT ?"
    params.append(limit)
    rows = q(sql, *params)
    return "\n".join(f"{fdate_s(r['ts'])} | {r['level']} | {r['kind']} | uid={r['uid'] or '-'} | "
                     f"{(r['text'] or '').replace(chr(10), ' ')}" for r in rows), len(rows)


# ---------------------------------------------------------------- Yordamchilar
def upsert_user(u, ref=None):
    row = q("SELECT * FROM users WHERE id=?", u["id"], one=True)
    name = ((u.get("first_name") or "") + " " + (u.get("last_name") or "")).strip() or "User"
    if not row:
        ref = ref if ref and ref != u["id"] and q("SELECT 1 AS x FROM users WHERE id=?", ref, one=True) else None
        q("INSERT INTO users(id,name,username,ref_by,created) VALUES(?,?,?,?,?)",
          u["id"], name, u.get("username"), ref, int(time.time()))
        log("user", f"Yangi foydalanuvchi {name} @{u.get('username')} ref={ref}", u["id"])
    else:
        q("UPDATE users SET name=?, username=? WHERE id=?", name, u.get("username"), u["id"])
    return q("SELECT * FROM users WHERE id=?", u["id"], one=True)


def add_balance(uid, delta, reason):
    q("UPDATE users SET balance=balance+? WHERE id=?", int(delta), uid)
    log("balance", f"{int(delta):+d} so'm | {reason}", uid)


def today_start():
    now = datetime.now(timezone.utc) + timedelta(hours=5)
    return int((now.replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(hours=5)).timestamp())


bot = Bot(TOKEN) if TOKEN else None
dp = Dispatcher()


async def safe_send(uid, text, **kw):
    try:
        await bot.send_message(uid, text, **kw)
        return True
    except Exception as e:
        log("send", f"Xabar yuborilmadi: {e}", uid, "WARN")
        return False


async def notify_admins(text, kb=None):
    for a in admin_ids():
        try:
            await bot.send_message(a, text, reply_markup=kb, parse_mode="HTML")
        except Exception:
            pass


def uname(u):
    return f'<a href="tg://user?id={u["id"]}">{esc(u["name"])}</a> (<code>{u["id"]}</code>)'


def main_kb():
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🛍 Do'konni ochish", web_app=WebAppInfo(url=WEBAPP_URL))],
        [InlineKeyboardButton(text="💬 Yordam / Aloqa", url=f"https://t.me/{SUPPORT}")]])


# ---------------------------------------------------------------- ASOSIY AMALLAR (avto va admin umumiy)
async def finish_payment(pid, ok, by, allow_expired=False):
    """To'lovni tasdiqlaydi/rad etadi. Faqat bir marta ishlaydi. by = admin:ID | sms | auto"""
    sts = "'pending','review'" + (",'expired'" if allow_expired else "")
    r = q(f"UPDATE payments SET status=?, method=? WHERE id=? AND status IN ({sts})", "ok" if ok else "no", by, int(pid))
    if r.rowcount == 0:
        return None
    p = q("SELECT * FROM payments WHERE id=?", int(pid), one=True)
    u = q("SELECT * FROM users WHERE id=?", p["uid"], one=True)
    if ok:
        add_balance(p["uid"], p["amount"], f"to'lov #{pid} tasdiqlandi ({by})")
        if u and u["ref_by"]:
            bonus = int(p["amount"]) * gi("ref_percent") // 100
            if bonus:
                q("UPDATE users SET ref_balance=ref_balance+? WHERE id=?", bonus, u["ref_by"])
                log("referal", f"+{bonus} so'm referal bonus (to'lov #{pid})", u["ref_by"])
        await safe_send(p["uid"], f"✅ Balansingiz <b>{som(p['amount'])}</b> ga to'ldirildi!", parse_mode="HTML")
    else:
        await safe_send(p["uid"], f"❌ To'lov #{pid} rad etildi. Savol bo'lsa: @{SUPPORT}")
    log("payment", f"#{pid} {'TASDIQLANDI' if ok else 'RAD ETILDI'} {som(p['amount'])} ({by})", p["uid"])
    return p


async def finish_order(oid, ok, by):
    """Buyurtmani bajarildi/bekor (pul qaytariladi) qiladi. Faqat bir marta ishlaydi."""
    r = q("UPDATE orders SET status=?, done_by=?, finished=? WHERE id=? AND status='pending'",
          "ok" if ok else "no", by, int(time.time()), int(oid))
    if r.rowcount == 0:
        return None
    o = q("SELECT * FROM orders WHERE id=?", int(oid), one=True)
    if ok:
        await safe_send(o["uid"], f"✅ Buyurtma #{o['id']} ({o['title']}) bajarildi!")
    else:
        add_balance(o["uid"], o["price"], f"buyurtma #{oid} bekor qilindi ({by})")
        await safe_send(o["uid"], f"❌ Buyurtma #{o['id']} bekor qilindi, {som(o['price'])} balansga qaytarildi.")
    log("order", f"#{oid} {'BAJARILDI' if ok else 'BEKOR+QAYTARILDI'} {o['title']} ({by})", o["uid"])
    return o


def order_text(o, u):
    return (f"🛒 <b>Buyurtma #{o['id']}</b>\n{uname(u)}\n📦 {esc(o['title'])}\n💵 {som(o['price'])}\n"
            f"📝 Ma'lumot: <code>{esc(o['data'] or '-')}</code>\n📌 Holat: {o['status']}\n🕒 {fdate(o['created'])}")


def order_kb(oid):
    return InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="✅ Bajarildi", callback_data=f"ord:ok:{oid}"),
        InlineKeyboardButton(text="❌ Bekor+qaytarish", callback_data=f"ord:no:{oid}")]])


def pay_kb(pid):
    return InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="✅ Tasdiqlash", callback_data=f"pay:ok:{pid}"),
        InlineKeyboardButton(text="❌ Rad etish", callback_data=f"pay:no:{pid}")]])


async def deliver_code(oid, uid, kind_key, title, price, u):
    """Robux (kod): omborda kod bo'lsa — avtomatik yuboradi."""
    lock = " FOR UPDATE SKIP LOCKED" if PG else ""
    q("UPDATE codes SET used=1, order_id=? WHERE id=(SELECT id FROM codes WHERE kind=? AND used=0 ORDER BY id LIMIT 1" + lock + ")",
      oid, kind_key)
    row = q("SELECT code FROM codes WHERE order_id=?", oid, one=True)
    if not row:
        return False
    q("UPDATE orders SET status='ok', data=?, done_by='auto', finished=? WHERE id=?", "AVTO", int(time.time()), oid)
    await bot.send_message(uid, f"✅ Buyurtma #{oid} ({title}) tayyor!\n\n🔑 Kodingiz:\n<code>{row['code']}</code>\n\n"
                                f"Kodni roblox.com/redeem sahifasida kiriting.", parse_mode="HTML")
    log("order", f"#{oid} kod AVTO yetkazildi: {title}", uid)
    if SET.get("notify_auto") == "1":
        await notify_admins(f"🤖 Avto-yetkazildi #{oid}: {esc(title)}\n{uname(u)}\n💵 {som(price)}")
    left = q("SELECT COUNT(*) AS c FROM codes WHERE kind=? AND used=0", kind_key, one=True)["c"]
    if left <= 3:
        await notify_admins(f"⚠️ Omborda <b>{kind_key.split(':')[1]} Robux</b> kodi tugayapti: <b>{left}</b> ta qoldi.\n/addcodes bilan to'ldiring.")
    return True


async def try_auto_fulfill(oid, kind, key, target, title):
    """FULFILL_URL berilgan bo'lsa buyurtmani tashqi provayderga yuboradi."""
    if not FULFILL_URL:
        return False
    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=25)) as ses:
            async with ses.post(FULFILL_URL, json=dict(order_id=oid, kind=kind, key=key, target=target, title=title),
                                headers={"Authorization": f"Bearer {FULFILL_KEY}"}) as r:
                d = await r.json(content_type=None)
        log("fulfill", f"#{oid} provayder javobi: {str(d)[:300]}")
        if d.get("ok") and not d.get("pending"):
            return await finish_order(oid, True, "provider") is not None
    except Exception as e:
        log("fulfill", f"#{oid} provayder xatosi: {e}", level="ERROR")
    return False


# ---------------------------------------------------------------- BOT: foydalanuvchi
@dp.message(CommandStart())
async def start(m: Message, command: CommandObject):
    ref = None
    if command.args and command.args.startswith("ref") and command.args[3:].isdigit():
        ref = int(command.args[3:])
    u = upsert_user(m.from_user.model_dump(), ref)
    if u["banned"]:
        return await m.answer("🚫 Siz bloklangansiz.")
    await m.answer(f"👋 Assalomu alaykum, xush kelibsiz <b>{esc(u['name'])}</b>!\n🎮 <b>UZB Roblox Donate</b>\n"
                   f"────────────\n💰 Balans: <b>{som(u['balance'])}</b>\n🆔 ID raqamingiz: <code>{u['id']}</code>\n"
                   f"────────────\nDo'konni ochish uchun tugmani bosing 👇", reply_markup=main_kb(), parse_mode="HTML")
    log("start", "/start", u["id"])


@dp.message(F.photo)
async def check_photo(m: Message):
    u = q("SELECT * FROM users WHERE id=?", m.from_user.id, one=True)
    if u and u["banned"]:
        return
    p = q("SELECT * FROM payments WHERE uid=? AND status='pending' ORDER BY id DESC LIMIT 1", m.from_user.id, one=True)
    if not p:
        return await m.answer("Aktiv to'lov so'rovi yo'q. Mini ilovada «Balans to'ldirish» orqali summani kiriting.")
    q("UPDATE payments SET status='review' WHERE id=? AND status='pending'", p["id"])
    for a in admin_ids():
        try:
            await bot.send_photo(a, m.photo[-1].file_id, parse_mode="HTML", reply_markup=pay_kb(p["id"]),
                                 caption=f"💳 To'lov #{p['id']} (chek)\n{uname(u)}\nSumma: <b>{som(p['amount'])}</b>")
        except Exception:
            pass
    log("payment", f"#{p['id']} chek yuborildi, admin tekshiruvida", m.from_user.id)
    await m.answer("✅ Chek adminga yuborildi. Tasdiqlangach balansingiz to'ldiriladi.")


async def mark(c: CallbackQuery, status_text):
    try:
        if c.message.photo or c.message.document:
            await c.message.edit_caption(caption=(c.message.html_caption or "") + f"\n\n{status_text}", parse_mode="HTML")
        else:
            await c.message.edit_text((c.message.html_text or "") + f"\n\n{status_text}", parse_mode="HTML")
    except Exception:
        pass


@dp.callback_query(F.data.startswith("pay:"))
async def pay_cb(c: CallbackQuery):
    if not is_admin(c.from_user.id):
        return await c.answer("Ruxsat yo'q", show_alert=True)
    _, act, pid = c.data.split(":")
    p = await finish_payment(int(pid), act == "ok", f"admin:{c.from_user.id}", allow_expired=True)
    if not p:
        return await c.answer("Allaqachon ko'rib chiqilgan", show_alert=True)
    await mark(c, "✅ Tasdiqlandi" if act == "ok" else "❌ Rad etildi")
    await c.answer("Tayyor")


@dp.callback_query(F.data.startswith("ord:"))
async def ord_cb(c: CallbackQuery):
    if not is_admin(c.from_user.id):
        return await c.answer("Ruxsat yo'q", show_alert=True)
    _, act, oid = c.data.split(":")
    o = await finish_order(int(oid), act == "ok", f"admin:{c.from_user.id}")
    if not o:
        return await c.answer("Allaqachon ko'rib chiqilgan", show_alert=True)
    await mark(c, "✅ Bajarildi" if act == "ok" else "❌ Bekor qilindi (qaytarildi)")
    await c.answer("Tayyor")


@dp.errors()
async def on_error(ev: ErrorEvent):
    log("error", f"{type(ev.exception).__name__}: {ev.exception}", level="ERROR")
    return True


# ---------------------------------------------------------------- BOT: ADMIN PANEL
def stats_text():
    n = q("SELECT COUNT(*) AS c, COALESCE(SUM(balance),0) AS b FROM users", one=True)
    t0 = today_start()
    g = lambda sql, *a: q(sql, *a, one=True)
    newu = g("SELECT COUNT(*) AS c FROM users WHERE created>=?", t0)["c"]
    banned = g("SELECT COUNT(*) AS c FROM users WHERE banned=1")["c"]
    pp = g("SELECT COUNT(*) AS c FROM payments WHERE status IN ('pending','review')")["c"]
    op = g("SELECT COUNT(*) AS c FROM orders WHERE status='pending'")["c"]
    rev = g("SELECT COALESCE(SUM(price),0) AS s FROM orders WHERE status='ok'")["s"]
    rev_t = g("SELECT COALESCE(SUM(price),0) AS s FROM orders WHERE status='ok' AND created>=?", t0)["s"]
    pay_t = g("SELECT COALESCE(SUM(amount),0) AS s FROM payments WHERE status='ok' AND created>=?", t0)["s"]
    errs = g("SELECT COUNT(*) AS c FROM logs WHERE level='ERROR' AND ts>=?", t0)["c"]
    return (f"🛠 <b>Admin panel</b>\n"
            f"👥 Foydalanuvchilar: <b>{n['c']}</b> (bugun +{newu}, bloklangan {banned})\n"
            f"💰 Umumiy balans: {som(n['b'])}\n"
            f"⏳ Kutilayotgan to'lovlar: <b>{pp}</b>\n⏳ Kutilayotgan buyurtmalar: <b>{op}</b>\n"
            f"📈 Bajarilgan savdo: {som(rev)} (bugun {som(rev_t)})\n"
            f"💳 Bugungi to'ldirishlar: {som(pay_t)}\n"
            f"⚠️ Bugungi xatolar: {errs}\n"
            f"🔧 Texnik ishlar: {'YOQILGAN' if SET.get('maintenance') == '1' else 'o‘chiq'}")


def admin_kb():
    b = lambda t, d: InlineKeyboardButton(text=t, callback_data=f"adm:{d}")
    return InlineKeyboardMarkup(inline_keyboard=[
        [b("📊 Statistika", "stats"), b("👥 Foydalanuvchilar", "users")],
        [b("💳 To'lovlar", "pays"), b("🧾 Buyurtmalar", "ords")],
        [b("📦 Ombor", "stock"), b("💰 Narxlar", "prices")],
        [b("⚙️ Sozlamalar", "set"), b("📖 Buyruqlar", "help")],
        [b("📜 Loglar", "logs"), b("📥 Log fayl", "logfile")],
        [b("🗂 Zaxira (ZIP)", "backup")]])


HELP = """🛠 ADMIN BUYRUQLARI

👤 Foydalanuvchi
/user ID yoki @username — ma'lumot
/users [sahifa] — ro'yxat
/addbalance ID SUMMA — balans qo'shish (manfiy = ayirish)
/setbalance ID SUMMA — balansni o'rnatish
/ban ID [sabab] · /unban ID
/sendto ID MATN — bitta odamga xabar
/broadcast MATN — hammaga xabar

🧾 To'lov / buyurtma
/order ID — buyurtma ma'lumoti
/done ID — buyurtmani bajarildi qilish
/cancel ID — bekor qilish + pul qaytarish
/approve ID — to'lovni tasdiqlash
/reject ID — to'lovni rad etish

📦 Ombor
/stock — kodlar soni
/addcodes MIQDOR (keyingi qatorlarda kodlar)

💰 Narxlar
/prices — hamma narxlar
/setprice robux|robux_code|premium KALIT NARX
/delprice robux|robux_code|premium KALIT
/setstar NARX — 1 Stars narxi
/setgift NARX — sovg'a 1⭐ narxi

⚙️ Tizim
/settings — sozlamalar
/set KALIT QIYMAT — masalan: /set maintenance 1
/addadmin ID · /deladmin ID

📜 Loglar
/logs [soni] — oxirgi loglar
/logfile [kun] — log faylini yuklab olish (kun berilmasa — hammasi)
/userlog ID — foydalanuvchi loglari (fayl)
/clearlogs KUN — N kundan eski loglarni o'chirish
/backup — hamma jadvallar ZIP (CSV)
/export users|orders|payments|codes|logs — bitta CSV"""


@dp.message(Command("admin"))
async def admin(m: Message):
    if not is_admin(m.from_user.id):
        return
    await m.answer(stats_text(), parse_mode="HTML", reply_markup=admin_kb())


@dp.message(Command("help"))
async def help_cmd(m: Message):
    if is_admin(m.from_user.id):
        await m.answer(HELP)


def logs_view(n=25):
    rows = q("SELECT * FROM logs ORDER BY id DESC LIMIT ?", n)[::-1]
    out = "\n".join(f"{fdate_s(r['ts'])[5:]} {r['level'][:1]} {r['kind']} {r['uid'] or '-'} {(r['text'] or '')[:150]}".replace("\n", " ")
                    for r in rows) or "Log yo'q"
    return "<pre>" + esc(out[-3800:]) + "</pre>"


def prices_text():
    f = lambda d: "\n".join(f"  {k}: {som(v)}" for k, v in sorted(d.items()))
    return (f"💰 <b>Narxlar</b>\n\n<b>Robux (gamepass)</b>\n{f(ROBUX)}\n\n<b>Robux (kod)</b>\n{f(ROBUX_CODE)}\n\n"
            f"<b>Premium (oy)</b>\n{f(PREMIUM)}\n\n⭐ 1 Stars: {som(STAR_PRICE)}\n🎁 Sovg'a 1⭐: {som(GIFT_STAR_PRICE)}")


def settings_text():
    lines = [f"<code>{k}</code> = <b>{esc(SET.get(k))}</b> — {SET_HELP[k]}" for k in DEFAULTS]
    return ("⚙️ <b>Sozlamalar</b>\n" + "\n".join(lines) +
            f"\n\nAdminlar: {', '.join(map(str, admin_ids()))}\nAvto-to'lov (SMS): {'✅ yoqilgan' if SMS_SECRET else '❌ SMS_SECRET yo‘q'}"
            f"\nAvto-yetkazish (provayder): {'✅ yoqilgan' if FULFILL_URL else '❌ FULFILL_URL yo‘q'}\n\n"
            f"O'zgartirish: /set KALIT QIYMAT")


def stock_text():
    rows = q("SELECT kind, COUNT(*) AS c FROM codes WHERE used=0 GROUP BY kind")
    have = {r["kind"]: r["c"] for r in rows}
    return "📦 <b>Robux kodlar ombori</b>\n" + "\n".join(f"{a} Robux: <b>{have.get(f'robux_code:{a}', 0)}</b> ta" for a in ROBUX_CODE)


def users_text(page=1):
    per = 15
    rows = q("SELECT * FROM users ORDER BY created DESC LIMIT ? OFFSET ?", per, (page - 1) * per)
    tot = q("SELECT COUNT(*) AS c FROM users", one=True)["c"]
    body = "\n".join(f"{'🚫' if r['banned'] else '👤'} <code>{r['id']}</code> {esc(r['name'])} — {som(r['balance'])}" for r in rows) or "Bo'sh"
    return f"👥 <b>Foydalanuvchilar</b> ({tot}) — sahifa {page}\n{body}\n\n/users {page + 1} — keyingi · /user ID"


def table_csv(name):
    if name not in ("users", "payments", "orders", "codes", "logs"):
        return None
    rows = q(f"SELECT * FROM {name} ORDER BY 1")
    buf = io.StringIO()
    if rows:
        w = csv.writer(buf)
        keys = list(dict(rows[0]).keys())
        w.writerow(keys)
        for r in rows:
            d = dict(r)
            w.writerow([d[k] for k in keys])
    return buf.getvalue()


def backup_zip():
    mem = io.BytesIO()
    with zipfile.ZipFile(mem, "w", zipfile.ZIP_DEFLATED) as z:
        for t in ("users", "payments", "orders", "codes", "logs"):
            z.writestr(f"{t}.csv", table_csv(t) or "")
        z.writestr("settings.json", json.dumps(SET, ensure_ascii=False, indent=1))
    return mem.getvalue()


async def send_log_file(chat, days=None, uid=None):
    txt, n = logs_text(days, uid)
    if not n:
        return await bot.send_message(chat, "Log topilmadi.")
    stamp = fdate_s(time.time()).replace(" ", "_").replace(":", "-")
    name = f"logs_{'user' + str(uid) + '_' if uid else ''}{stamp}.txt"
    await bot.send_document(chat, BufferedInputFile(txt.encode("utf-8"), filename=name), caption=f"📜 {n} ta log")


async def send_pending(chat, kind):
    if kind == "pays":
        rows = q("SELECT * FROM payments WHERE status IN ('pending','review') ORDER BY id DESC LIMIT 15")
        for p in rows:
            u = q("SELECT * FROM users WHERE id=?", p["uid"], one=True)
            await bot.send_message(chat, f"💳 To'lov #{p['id']} [{p['status']}]\n{uname(u)}\nSumma: <b>{som(p['amount'])}</b>\n🕒 {fdate(p['created'])}",
                                   parse_mode="HTML", reply_markup=pay_kb(p["id"]))
    else:
        rows = q("SELECT * FROM orders WHERE status='pending' ORDER BY id DESC LIMIT 15")
        for o in rows:
            u = q("SELECT * FROM users WHERE id=?", o["uid"], one=True)
            await bot.send_message(chat, order_text(o, u), parse_mode="HTML", reply_markup=order_kb(o["id"]))
    if not rows:
        await bot.send_message(chat, "Kutilayotgan yo'q ✅")


@dp.callback_query(F.data.startswith("adm:"))
async def adm_cb(c: CallbackQuery):
    if not is_admin(c.from_user.id):
        return await c.answer("Ruxsat yo'q", show_alert=True)
    act, chat = c.data[4:], c.from_user.id
    await c.answer()
    s = lambda t, **k: bot.send_message(chat, t, parse_mode="HTML", **k)
    if act == "stats":
        await s(stats_text(), reply_markup=admin_kb())
    elif act == "users":
        await s(users_text())
    elif act in ("pays", "ords"):
        await send_pending(chat, act)
    elif act == "stock":
        await s(stock_text())
    elif act == "prices":
        await s(prices_text())
    elif act == "set":
        await s(settings_text())
    elif act == "help":
        await bot.send_message(chat, HELP)
    elif act == "logs":
        await s(logs_view())
    elif act == "logfile":
        await send_log_file(chat)
    elif act == "backup":
        await bot.send_document(chat, BufferedInputFile(backup_zip(), filename=f"backup_{int(time.time())}.zip"), caption="🗂 Zaxira nusxa")


@dp.callback_query(F.data.startswith("usr:"))
async def usr_cb(c: CallbackQuery):
    if not is_admin(c.from_user.id):
        return await c.answer("Ruxsat yo'q", show_alert=True)
    _, act, uid = c.data.split(":")
    uid = int(uid)
    if act in ("ban", "unban"):
        q("UPDATE users SET banned=? WHERE id=?", 1 if act == "ban" else 0, uid)
        log("admin", f"{c.from_user.id} {act} qildi", uid)
        await c.answer("Bajarildi")
        await mark(c, "🚫 Bloklandi" if act == "ban" else "✅ Blokdan chiqarildi")
    elif act == "log":
        await c.answer()
        await send_log_file(c.from_user.id, uid=uid)


def find_user(arg):
    arg = (arg or "").strip()
    if arg.lstrip("-").isdigit():
        return q("SELECT * FROM users WHERE id=?", int(arg), one=True)
    return q("SELECT * FROM users WHERE LOWER(username)=?", arg.lstrip("@").lower(), one=True)


def admin_only(fn):
    async def w(m: Message, command: CommandObject):
        if not is_admin(m.from_user.id):
            return
        try:
            await fn(m, command)
        except Exception as e:
            log("error", f"admin buyruq {fn.__name__}: {e}", m.from_user.id, "ERROR")
            await m.answer(f"⚠️ Xato yoki noto'g'ri format. /help ga qarang.\n{e}")
    w.__name__ = fn.__name__
    return w


@dp.message(Command("user"))
@admin_only
async def cmd_user(m, command):
    u = find_user(command.args)
    if not u:
        return await m.answer("Topilmadi.")
    oc = q("SELECT COUNT(*) AS c, COALESCE(SUM(price),0) AS s FROM orders WHERE uid=? AND status='ok'", u["id"], one=True)
    pc = q("SELECT COALESCE(SUM(amount),0) AS s FROM payments WHERE uid=? AND status='ok'", u["id"], one=True)
    rc = q("SELECT COUNT(*) AS c FROM users WHERE ref_by=?", u["id"], one=True)["c"]
    b = lambda t, d: InlineKeyboardButton(text=t, callback_data=f"usr:{d}:{u['id']}")
    kb = InlineKeyboardMarkup(inline_keyboard=[[b("✅ Blokdan chiqarish", "unban") if u["banned"] else b("🚫 Bloklash", "ban"), b("📜 Loglari", "log")]])
    await m.answer(f"👤 {uname(u)}\n@{u['username'] or '-'}\n💰 Balans: <b>{som(u['balance'])}</b>\n💵 Referal: {som(u['ref_balance'])}\n"
                   f"👥 Takliflar: {rc} · Taklif qilgan: {u['ref_by'] or '-'}\n🧾 Bajarilgan buyurtmalar: {oc['c']} ({som(oc['s'])})\n"
                   f"💳 To'ldirgan jami: {som(pc['s'])}\n🕒 Ro'yxatdan: {fdate(u['created'])}\n🚫 Blok: {'ha' if u['banned'] else 'yo‘q'}",
                   parse_mode="HTML", reply_markup=kb)


@dp.message(Command("users"))
@admin_only
async def cmd_users(m, command):
    page = int(command.args) if command.args and command.args.isdigit() else 1
    await m.answer(users_text(max(page, 1)), parse_mode="HTML")


@dp.message(Command("addbalance"))
@admin_only
async def addbalance(m, command):
    uid, amt = map(int, command.args.split())
    if not q("SELECT 1 AS x FROM users WHERE id=?", uid, one=True):
        return await m.answer("Foydalanuvchi topilmadi.")
    add_balance(uid, amt, f"admin {m.from_user.id} o'zgartirdi")
    await m.answer("✅ Bajarildi")
    await safe_send(uid, f"💰 Balansingiz {som(amt)} ga o'zgartirildi.")


@dp.message(Command("setbalance"))
@admin_only
async def setbalance(m, command):
    uid, amt = map(int, command.args.split())
    q("UPDATE users SET balance=? WHERE id=?", amt, uid)
    log("balance", f"balans {amt} ga o'rnatildi (admin {m.from_user.id})", uid)
    await m.answer("✅ Bajarildi")


@dp.message(Command("ban"))
@admin_only
async def cmd_ban(m, command):
    parts = command.args.split(maxsplit=1)
    q("UPDATE users SET banned=1 WHERE id=?", int(parts[0]))
    log("admin", f"{m.from_user.id} BLOKLADI: {parts[1] if len(parts) > 1 else ''}", int(parts[0]))
    await m.answer("🚫 Bloklandi")


@dp.message(Command("unban"))
@admin_only
async def cmd_unban(m, command):
    q("UPDATE users SET banned=0 WHERE id=?", int(command.args))
    log("admin", f"{m.from_user.id} blokdan chiqardi", int(command.args))
    await m.answer("✅ Blokdan chiqarildi")


@dp.message(Command("sendto"))
@admin_only
async def cmd_sendto(m, command):
    uid, text = command.args.split(maxsplit=1)
    ok = await safe_send(int(uid), text)
    log("admin", f"{m.from_user.id} xabar yubordi: {text[:100]}", int(uid))
    await m.answer("✅ Yuborildi" if ok else "❌ Yuborilmadi")


@dp.message(Command("broadcast"))
@admin_only
async def broadcast(m, command):
    if not command.args:
        return await m.answer("Format: /broadcast MATN")
    ok = bad = 0
    for r in q("SELECT id FROM users WHERE COALESCE(banned,0)=0"):
        try:
            await bot.send_message(r["id"], command.args)
            ok += 1
        except Exception:
            bad += 1
        await asyncio.sleep(0.05)
    log("admin", f"{m.from_user.id} broadcast: ok={ok} xato={bad} | {command.args[:100]}")
    await m.answer(f"📣 Yuborildi: {ok}, xato: {bad}")


@dp.message(Command("order"))
@admin_only
async def cmd_order(m, command):
    o = q("SELECT * FROM orders WHERE id=?", int(command.args), one=True)
    if not o:
        return await m.answer("Topilmadi.")
    u = q("SELECT * FROM users WHERE id=?", o["uid"], one=True)
    await m.answer(order_text(o, u), parse_mode="HTML", reply_markup=order_kb(o["id"]) if o["status"] == "pending" else None)


@dp.message(Command("done"))
@admin_only
async def cmd_done(m, command):
    o = await finish_order(int(command.args), True, f"admin:{m.from_user.id}")
    await m.answer("✅ Bajarildi" if o else "Topilmadi yoki allaqachon yopilgan.")


@dp.message(Command("cancel"))
@admin_only
async def cmd_cancel(m, command):
    o = await finish_order(int(command.args), False, f"admin:{m.from_user.id}")
    await m.answer("❌ Bekor qilindi, pul qaytarildi" if o else "Topilmadi yoki allaqachon yopilgan.")


@dp.message(Command("approve"))
@admin_only
async def cmd_approve(m, command):
    p = await finish_payment(int(command.args), True, f"admin:{m.from_user.id}", allow_expired=True)
    await m.answer("✅ Tasdiqlandi" if p else "Topilmadi yoki allaqachon yopilgan.")


@dp.message(Command("reject"))
@admin_only
async def cmd_reject(m, command):
    p = await finish_payment(int(command.args), False, f"admin:{m.from_user.id}", allow_expired=True)
    await m.answer("❌ Rad etildi" if p else "Topilmadi yoki allaqachon yopilgan.")


@dp.message(Command("stock"))
@admin_only
async def stock(m, command):
    await m.answer(stock_text(), parse_mode="HTML")


@dp.message(Command("addcodes"))
@admin_only
async def addcodes(m, command):
    """/addcodes 100 <yangi qatorda kodlar>"""
    lines = [x.strip() for x in (command.args or "").splitlines() if x.strip()]
    first = lines[0].split()
    amount = int(first[0])
    rest = first[1:] + lines[1:]
    if amount not in ROBUX_CODE or not rest:
        return await m.answer("Format:\n/addcodes 100\nKOD1\nKOD2\n\nMiqdor: " + ", ".join(map(str, ROBUX_CODE)))
    for code in rest:
        q("INSERT INTO codes(kind,code) VALUES(?,?)", f"robux_code:{amount}", code)
    log("admin", f"{m.from_user.id} {len(rest)} ta {amount} Robux kodi qo'shdi")
    await m.answer(f"✅ {len(rest)} ta {amount} Robux kodi qo'shildi.")


@dp.message(Command("prices"))
@admin_only
async def cmd_prices(m, command):
    await m.answer(prices_text(), parse_mode="HTML")


@dp.message(Command("setprice"))
@admin_only
async def cmd_setprice(m, command):
    kind, key, price = command.args.split()
    tgt = {"robux": ROBUX, "robux_code": ROBUX_CODE, "premium": PREMIUM}[kind]
    tgt[int(key)] = int(price)
    save_catalog()
    log("admin", f"{m.from_user.id} narx: {kind} {key} = {price}")
    await m.answer(f"✅ {kind} {key} = {som(int(price))}")


@dp.message(Command("delprice"))
@admin_only
async def cmd_delprice(m, command):
    kind, key = command.args.split()
    tgt = {"robux": ROBUX, "robux_code": ROBUX_CODE, "premium": PREMIUM}[kind]
    tgt.pop(int(key), None)
    save_catalog()
    log("admin", f"{m.from_user.id} narx o'chirdi: {kind} {key}")
    await m.answer("✅ O'chirildi")


@dp.message(Command("setstar"))
@admin_only
async def cmd_setstar(m, command):
    global STAR_PRICE
    STAR_PRICE = int(command.args)
    save_catalog()
    log("admin", f"{m.from_user.id} Stars narxi = {STAR_PRICE}")
    await m.answer(f"✅ 1 Stars = {som(STAR_PRICE)}")


@dp.message(Command("setgift"))
@admin_only
async def cmd_setgift(m, command):
    global GIFT_STAR_PRICE
    GIFT_STAR_PRICE = int(command.args)
    save_catalog()
    log("admin", f"{m.from_user.id} Sovg'a 1⭐ narxi = {GIFT_STAR_PRICE}")
    await m.answer(f"✅ Sovg'a 1⭐ = {som(GIFT_STAR_PRICE)}")


@dp.message(Command("settings"))
@admin_only
async def cmd_settings(m, command):
    await m.answer(settings_text(), parse_mode="HTML")


@dp.message(Command("set"))
@admin_only
async def cmd_set(m, command):
    k, v = command.args.split(maxsplit=1)
    if k not in DEFAULTS:
        return await m.answer("Noma'lum kalit. /settings")
    int(v)
    set_set(k, v)
    log("admin", f"{m.from_user.id} sozlama: {k} = {v}")
    await m.answer(f"✅ {k} = {v}")


@dp.message(Command("addadmin"))
@admin_only
async def cmd_addadmin(m, command):
    uid = int(command.args)
    ex = [x for x in admin_ids() if x not in ADMINS] + [uid]
    set_set("extra_admins", json.dumps(list(dict.fromkeys(ex))))
    log("admin", f"{m.from_user.id} admin qo'shdi: {uid}")
    await m.answer(f"✅ {uid} admin bo'ldi")


@dp.message(Command("deladmin"))
@admin_only
async def cmd_deladmin(m, command):
    uid = int(command.args)
    if uid in ADMINS:
        return await m.answer("Bu admin ADMIN_IDS da turibdi — uni faqat Render Environment'dan olib tashlash mumkin.")
    ex = [x for x in admin_ids() if x not in ADMINS and x != uid]
    set_set("extra_admins", json.dumps(ex))
    log("admin", f"{m.from_user.id} admin o'chirdi: {uid}")
    await m.answer("✅ O'chirildi")


@dp.message(Command("logs"))
@admin_only
async def cmd_logs(m, command):
    n = int(command.args) if command.args and command.args.isdigit() else 25
    await m.answer(logs_view(min(n, 60)), parse_mode="HTML")


@dp.message(Command("logfile"))
@admin_only
async def cmd_logfile(m, command):
    days = int(command.args) if command.args and command.args.isdigit() else None
    await send_log_file(m.from_user.id, days=days)


@dp.message(Command("userlog"))
@admin_only
async def cmd_userlog(m, command):
    await send_log_file(m.from_user.id, uid=int(command.args))


@dp.message(Command("clearlogs"))
@admin_only
async def cmd_clearlogs(m, command):
    days = int(command.args)
    r = q("DELETE FROM logs WHERE ts<?", int(time.time()) - days * 86400)
    log("admin", f"{m.from_user.id} {days} kundan eski loglarni o'chirdi ({r.rowcount} ta)")
    await m.answer(f"🗑 {r.rowcount} ta log o'chirildi")


@dp.message(Command("backup"))
@admin_only
async def cmd_backup(m, command):
    await m.answer_document(BufferedInputFile(backup_zip(), filename=f"backup_{int(time.time())}.zip"), caption="🗂 Zaxira nusxa")


@dp.message(Command("export"))
@admin_only
async def cmd_export(m, command):
    data = table_csv((command.args or "").strip())
    if data is None:
        return await m.answer("Format: /export users|orders|payments|codes|logs")
    await m.answer_document(BufferedInputFile(data.encode("utf-8"), filename=f"{command.args.strip()}.csv"))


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


_last_call = {}


def throttled(uid):
    now = time.time()
    if now - _last_call.get(uid, 0) < 1.5:
        return True
    _last_call[uid] = now
    return False


async def auth(r):
    """(user, body, xato_javob)"""
    try:
        b = await r.json()
    except Exception:
        return None, None, web.json_response({"error": "Noto'g'ri so'rov"}, status=400)
    tu = verify(b.get("init", ""))
    if not tu:
        return None, None, web.json_response({"error": "auth"}, status=401)
    u = upsert_user(tu)
    if u["banned"]:
        return None, None, web.json_response({"error": "Siz bloklangansiz. Yordam: @" + SUPPORT})
    if SET.get("maintenance") == "1" and not is_admin(u["id"]):
        return None, None, web.json_response({"error": "🔧 Texnik ishlar ketmoqda. Birozdan so'ng urinib ko'ring."})
    return u, b, None


async def api_me(r):
    u, b, err = await auth(r)
    if err:
        return err
    pays = [dict(id=x["id"], amount=x["amount"], status=x["status"], date=fdate(x["created"]))
            for x in q("SELECT * FROM payments WHERE uid=? ORDER BY id DESC LIMIT 30", u["id"])]
    ords = [dict(id=x["id"], title=x["title"], price=x["price"], status=x["status"], date=fdate(x["created"]))
            for x in q("SELECT * FROM orders WHERE uid=? ORDER BY id DESC LIMIT 30", u["id"])]
    me = await bot.get_me()
    refs = q("SELECT COUNT(*) AS c FROM users WHERE ref_by=?", u["id"], one=True)["c"]
    return web.json_response(dict(
        user=dict(id=u["id"], name=u["name"], username=u["username"], balance=int(u["balance"]), ref_balance=int(u["ref_balance"])),
        payments=pays, orders=ords, refs=refs, ref_link=f"https://t.me/{me.username}?start=ref{u['id']}",
        ref_percent=gi("ref_percent"),
        catalog=dict(robux=ROBUX, robux_code=ROBUX_CODE, stars=STARS, premium=PREMIUM,
                     gifts=[dict(e=e, s=s, price=s * GIFT_STAR_PRICE) for e, s in GIFTS], star_price=STAR_PRICE),
        support=SUPPORT, card=CARD))


async def api_order(r):
    u, b, err = await auth(r)
    if err:
        return err
    if throttled(u["id"]):
        return web.json_response({"error": "Biroz sekinroq 🙂"})
    kind = b.get("kind")
    price, title = price_of(kind, b.get("key"))
    target = str(b.get("data", "")).strip()[:150]
    if not price:
        return web.json_response({"error": "Noto'g'ri mahsulot"})
    if kind != "robux_code" and len(target) < 3:
        return web.json_response({"error": "Kerakli ma'lumotni kiriting"})
    if kind in ("stars", "premium", "gift") and not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{4,31}", target):
        return web.json_response({"error": "Telegram username noto'g'ri (5–32 belgi, lotin harf/raqam/_)"})

    note = ""
    if kind == "robux":
        e, note = await check_gamepass(target, int(b["key"]))
        if e:
            return web.json_response({"error": e})
    kind_key = f"robux_code:{int(b['key'])}" if kind == "robux_code" else None
    if kind_key:
        have = q("SELECT COUNT(*) AS c FROM codes WHERE kind=? AND used=0", kind_key, one=True)["c"]
        if not have:
            return web.json_response({"error": "Bu kod hozir omborda yo'q. Boshqa miqdor tanlang yoki adminga yozing."})

    cur = q("UPDATE users SET balance=balance-? WHERE id=? AND balance>=?", price, u["id"], price)
    if cur.rowcount == 0:
        return web.json_response({"error": "Balans yetarli emas"})
    oid = q("INSERT INTO orders(uid,title,price,data,created) VALUES(?,?,?,?,?)",
            u["id"], title, price, target, int(time.time())).lastrowid
    log("order", f"#{oid} yaratildi: {title} | {som(price)} | {target}", u["id"])

    if kind_key:
        if await deliver_code(oid, u["id"], kind_key, title, price, u):
            return web.json_response({"ok": True, "id": oid})
        await finish_order(oid, False, "auto-nostock")   # ombor bo'shab qoldi — pul avtomatik qaytadi
        return web.json_response({"error": "Kod tugab qoldi, pul balansga qaytarildi."})

    if await try_auto_fulfill(oid, kind, b.get("key"), target, title):
        if SET.get("notify_auto") == "1":
            await notify_admins(f"🤖 Provayder orqali bajarildi #{oid}: {esc(title)}\n{uname(u)}\n💵 {som(price)}")
        return web.json_response({"ok": True, "id": oid})

    o = q("SELECT * FROM orders WHERE id=?", oid, one=True)
    await notify_admins(order_text(o, u) + (f"\n{esc(note)}" if note else ""), order_kb(oid))
    return web.json_response({"ok": True, "id": oid})


def unique_amount(base):
    """Har bir to'lovga noyob summa beradi, shunda SMS orqali avtomatik topiladi."""
    ttl = gi("pay_ttl_min") * 60 + 7200
    used = {int(r["amount"]) for r in q("SELECT amount FROM payments WHERE status IN ('pending','review','expired') AND created>?",
                                        int(time.time()) - ttl)}
    for k in random.sample(range(1, 100), 99):
        if base + k not in used:
            return base + k
    return base + random.randint(100, 999)


async def api_topup(r):
    u, b, err = await auth(r)
    if err:
        return err
    if throttled(u["id"]):
        return web.json_response({"error": "Biroz sekinroq 🙂"})
    try:
        base = int(b["amount"])
        assert gi("min_topup") <= base <= gi("max_topup")
    except Exception:
        return web.json_response({"error": f"Summa {gi('min_topup'):,}".replace(",", " ") + " so'mdan kam bo'lmasin"})
    q("UPDATE payments SET status='expired' WHERE uid=? AND status='pending'", u["id"])   # eskilari bekor
    amt = unique_amount(base)
    pid = q("INSERT INTO payments(uid,amount,created) VALUES(?,?,?)", u["id"], amt, int(time.time())).lastrowid
    log("payment", f"#{pid} so'rov: {som(amt)}", u["id"])
    ttl = gi("pay_ttl_min")
    tail = (f"✅ To'lov <b>avtomatik</b> tasdiqlanadi (1–2 daqiqa).\nAgar tushmasa — chek rasmini shu yerga yuboring 📸"
            if SMS_SECRET else "O'tkazgach <b>chek rasmini shu yerga yuboring</b> 📸")
    await safe_send(u["id"], f"💳 To'lov #{pid}\nKarta: <code>{CARD}</code>\nAniq summa: <b>{som(amt)}</b>\n"
                             f"⚠️ Aynan shu summani o'tkazing!\n⏱ {ttl} daqiqa ichida.\n\n{tail}", parse_mode="HTML")
    return web.json_response({"ok": True, "id": pid, "card": CARD, "amount": amt, "ttl": ttl, "auto": bool(SMS_SECRET)})


async def api_ref_withdraw(r):
    u, b, err = await auth(r)
    if err:
        return err
    amt = int(u["ref_balance"])
    if amt <= 0:
        return web.json_response({"error": "Referal hisobingiz bo'sh"})
    cur = q("UPDATE users SET balance=balance+?, ref_balance=ref_balance-? WHERE id=? AND ref_balance>=?", amt, amt, u["id"], amt)
    if cur.rowcount == 0:
        return web.json_response({"error": "Qayta urinib ko'ring"})
    log("referal", f"{som(amt)} referal hisobdan balansga o'tkazildi", u["id"])
    return web.json_response({"ok": True, "amount": amt})


# ---- avtomatik to'lov: SMS vebhuk
NUM_RE = re.compile(r"\d[\d \u00a0,.]*\d|\d")


def amounts_in(text):
    out = set()
    for tok in NUM_RE.findall(text):
        s = tok.replace("\u00a0", " ").strip()
        if re.search(r"[.,]\d{1,2}$", s):
            s = re.sub(r"[.,]\d{1,2}$", "", s)
        digits = re.sub(r"\D", "", s)
        if digits:
            out.add(int(digits))
    return out


async def api_sms(r):
    key = r.query.get("key", "")
    if not SMS_SECRET or not hmac.compare_digest(key, SMS_SECRET):
        return web.json_response({"error": "forbidden"}, status=403)
    raw = await r.text()
    text = raw
    try:
        d = json.loads(raw)
        if isinstance(d, dict):
            text = " ".join(str(d.get(k, "")) for k in ("text", "message", "body", "sms", "content")) or raw
    except Exception:
        pass
    low = text.lower()
    if SMS_KEYWORDS and not any(k in low for k in SMS_KEYWORDS):
        log("sms", f"kalit so'z yo'q, e'tiborsiz: {text[:200]}")
        return web.json_response({"matched": None})
    nums = amounts_in(text)
    rows = q("SELECT * FROM payments WHERE status IN ('pending','review','expired') AND created>? ORDER BY id DESC",
             int(time.time()) - gi("pay_ttl_min") * 60 - 7200)
    cands = [p for p in rows if int(p["amount"]) in nums]
    cands.sort(key=lambda p: (p["status"] == "expired", -p["id"]))
    for p in cands:
        done = await finish_payment(p["id"], True, "sms", allow_expired=True)
        if done:
            log("sms", f"SMS #{p['id']} to'lovga mos keldi: {som(p['amount'])}", p["uid"])
            await notify_admins(f"📲 Avto-tasdiqlandi: to'lov #{p['id']} — {som(p['amount'])} (SMS)") if SET.get("notify_auto") == "1" else None
            return web.json_response({"matched": p["id"]})
    log("sms", f"mos to'lov topilmadi. Summalar: {sorted(nums)[:6]} | {text[:150]}", level="WARN")
    return web.json_response({"matched": None})


async def api_fulfill_cb(r):
    key = r.query.get("key", "")
    if not FULFILL_SECRET or not hmac.compare_digest(key, FULFILL_SECRET):
        return web.json_response({"error": "forbidden"}, status=403)
    d = await r.json()
    o = await finish_order(int(d["order_id"]), bool(d.get("ok")), "provider")
    return web.json_response({"done": bool(o)})


@web.middleware
async def cors(request, handler):
    resp = web.Response() if request.method == "OPTIONS" else await handler(request)
    resp.headers["Access-Control-Allow-Origin"] = ORIGIN
    resp.headers["Access-Control-Allow-Methods"] = "POST, GET, OPTIONS"
    resp.headers["Access-Control-Allow-Headers"] = "Content-Type"
    return resp


@web.middleware
async def errors_mw(request, handler):
    try:
        return await handler(request)
    except web.HTTPException:
        raise
    except Exception as e:
        log("error", f"API {request.path}: {type(e).__name__}: {e}", level="ERROR")
        return web.json_response({"error": "Server xatosi"}, status=500)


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
.tag.expired{background:#444}.tag.review{background:#1f4f6b}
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
let poll = null;

const DEMO_DATA = {
  user: { id: 123456789, name: "Demo Foydalanuvchi", username: "demo_user", balance: 0, ref_balance: 0 },
  payments: [], orders: [], refs: 0, ref_percent: 1,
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
  if (!S || S.error) { $("#app").innerHTML = '<div class="card center">' + esc(S && S.error || "server javob bermadi") + '<br>Botdan qayta oching.</div>'; return; }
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
    <div class="card item" onclick="topup()"><div class="ic card-ic">💳</div><b>Balans to'ldirish</b><div class="sub">Karta · avtomatik</div></div>
    <div class="card item" onclick="earn()"><div class="ic green">💵</div><b>Pul ishlash</b><div class="sub">Taklif qiling — ${S.ref_percent || 1}% ishlang</div></div>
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
  openS(head("💳", "Balans to'ldirish", "Karta orqali · avtomatik") +
    `<div class="card sub">💡 Summani kiriting — sizga aniq to'lov summasi beriladi. Shuncha o'tkazsangiz balans <b>avtomatik</b> to'ldiriladi.</div>
     <label>Summa (so'm)</label><input id="amount" type="number" inputmode="numeric" placeholder="masalan: 50000">
     <button class="btn green" id="topBtn" onclick="doTop()">Davom etish</button>
     <button class="btn ghost" onclick="openSupport()">💬 Yordam</button>`);
}
function stopPoll() { if (poll) { clearInterval(poll); poll = null; } }
function startPoll() {
  stopPoll();
  const b0 = S.user.balance; let n = 0;
  poll = setInterval(async () => {
    if (++n > 400) return stopPoll();
    const d = await api("me");
    if (d && !d.error && d.user.balance > b0) { S = d; stopPoll(); closeS(); render(); toast("✅ Balans to'ldirildi!"); }
  }, 5000);
}
async function doTop() {
  const btn = $("#topBtn"); btn.disabled = true;
  const r = await api("topup", { amount: $("#amount").value });
  btn.disabled = false;
  if (r.error) return toast(r.error);
  openS(head("✅", "To'lov #" + r.id, r.ttl + " daqiqa ichida") +
    `<div class="card"><div class="sub">Karta raqami</div><b style="font-size:20px">${esc(r.card)}</b></div>
     <div class="card" style="margin-top:10px"><div class="sub">Aynan shu summani o'tkazing</div><b style="font-size:26px">${fm(r.amount)}</b></div>
     <div class="sub" style="margin:12px 2px">${r.auto ? "To'lov tushishi bilan balans <b>avtomatik</b> to'ldiriladi. Bu oynani yopib qo'yishingiz mumkin." : "Pulni o'tkazib, <b>chek rasmini botga</b> yuboring."}</div>
     <button class="btn" onclick="tg ? tg.close() : closeS()">${r.auto ? "Yopish" : "Botga qaytish"}</button>`);
  startPoll();
}
function acc(tab) {
  const st = { ok: "✅ Bajarildi", no: "❌ Rad etildi", pending: "⏳ Kutilmoqda", expired: "⌛ Muddati o'tdi", review: "🔎 Tekshirilmoqda" };
  const list = tab === "p" ? S.payments.map(x => ["Balans", x.date, x.amount, x.status]) : S.orders.map(x => [x.title, x.date, x.price, x.status]);
  openS(head("👤", esc(S.user.name), "ID: " + S.user.id) +
    `<div class="card hero" style="margin-bottom:12px"><div class="sub">Hozirgi balans</div><div class="big">${fm(S.user.balance)}</div></div>
     <div class="tabs"><button class="btn ${tab === "p" ? "" : "ghost"}" onclick="acc('p')">💳 To'lovlar</button>
     <button class="btn ${tab === "o" ? "" : "ghost"}" onclick="acc('o')">🧾 Buyurtmalar</button></div>` +
    (list.length ? list.map(x => `<div class="card row" style="margin-top:8px"><div><b>${esc(x[0])}</b><div class="sub">${esc(x[1])} · ${fm(x[2])}</div></div><span class="tag ${x[3]}">${st[x[3]] || x[3]}</span></div>`).join("")
                 : `<div class="sub center" style="padding:18px">Hozircha bo'sh</div>`) +
    `<button class="btn ghost" onclick="openSupport()">💬 Yordam / Aloqa</button>`);
}
function earn() {
  openS(head("💵", "Pul ishlash", "Taklif qiling — " + (S.ref_percent || 1) + "% ishlang") +
    `<div class="card sub">Do'stlaringiz balans to'ldirsa, sizga ${S.ref_percent || 1}% tushadi. Referal hisobingizni istalgan payt asosiy balansga o'tkazib, xarid qila olasiz.</div>
     <h3>🔗 Havolangiz</h3><div class="card link">${esc(S.ref_link)}</div>
     <button class="btn" onclick="copyRef()">Havolani nusxalash</button>
     <div class="card row" style="margin-top:12px"><span>👥 Takliflar</span><b>${S.refs} ta</b></div>
     <div class="card row" style="margin-top:8px"><span>💰 Referal hisob</span><b>${fm(S.user.ref_balance)}</b></div>` +
    (S.user.ref_balance > 0 ? `<button class="btn green" onclick="refWithdraw()">💸 Balansga o'tkazish</button>` : ""));
}
async function refWithdraw() {
  const r = await api("ref_withdraw");
  if (r.error) return toast(r.error);
  toast("✅ " + fm(r.amount) + " balansga o'tkazildi");
  closeS(); load();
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
    app = web.Application(middlewares=[errors_mw, cors])
    app.add_routes([web.get("/", page(SITE_HTML, "text/html")), web.get("/index.html", page(SITE_HTML, "text/html")),
                    web.get("/style.css", page(SITE_CSS, "text/css")), web.get("/script.js", page(SITE_JS, "application/javascript")),
                    web.get("/health", health), web.post("/api/me", api_me),
                    web.post("/api/order", api_order), web.post("/api/topup", api_topup),
                    web.post("/api/ref_withdraw", api_ref_withdraw),
                    web.post("/api/sms", api_sms), web.post("/api/fulfill_cb", api_fulfill_cb)])
    return app


# ---------------------------------------------------------------- FON ISHLARI (avtomatik)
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


async def daily_job():
    keep = gi("log_keep_days")
    if keep > 0:
        r = q("DELETE FROM logs WHERE ts<?", int(time.time()) - keep * 86400)
        log("system", f"Eski loglar tozalandi: {r.rowcount} ta")
    if gi("daily_report"):
        for a in admin_ids():
            try:
                await bot.send_message(a, "📅 <b>Kunlik hisobot</b>\n\n" + stats_text(), parse_mode="HTML")
                await bot.send_document(a, BufferedInputFile(backup_zip(), filename=f"backup_{int(time.time())}.zip"),
                                        caption="🗂 Kunlik zaxira nusxa")
            except Exception:
                pass


async def janitor():
    """Har daqiqada: muddati o'tgan to'lovlar, eskirgan buyurtmalar (avto-qaytarish), kunlik ish."""
    await asyncio.sleep(5)
    while True:
        try:
            now = int(time.time())
            for p in q("SELECT * FROM payments WHERE status='pending' AND created<?", now - gi("pay_ttl_min") * 60):
                if q("UPDATE payments SET status='expired' WHERE id=? AND status='pending'", p["id"]).rowcount:
                    log("payment", f"#{p['id']} muddati o'tdi", p["uid"])
                    await safe_send(p["uid"], f"⌛ To'lov #{p['id']} muddati o'tdi. Kerak bo'lsa yangi so'rov yarating.")
            oh = gi("order_ttl_h")
            if oh > 0:
                for o in q("SELECT id FROM orders WHERE status='pending' AND created<?", now - oh * 3600):
                    done = await finish_order(o["id"], False, "auto-timeout")
                    if done:
                        await notify_admins(f"⏰ Buyurtma #{o['id']} {oh} soatda bajarilmadi — avtomatik bekor qilinib, pul qaytarildi.")
            if now - int(SET.get("last_daily", "0")) >= 86400:
                set_set("last_daily", str(now))
                await daily_job()
        except Exception as e:
            log("error", f"janitor: {type(e).__name__}: {e}", level="ERROR")
        await asyncio.sleep(60)


async def main():
    if not TOKEN:
        raise SystemExit("BOT_TOKEN kiritilmagan (Render -> Environment).")
    if not WEBAPP_URL.startswith("https://"):
        raise SystemExit("Sayt manzili topilmadi. Render'da avtomatik bo'ladi; boshqa hostingda WEBAPP_URL=https://domen yozing.")
    if not ADMINS:
        print("⚠️ ADMIN_IDS bo'sh — admin buyruqlari ishlamaydi!", flush=True)
    runner = web.AppRunner(make_app())
    await runner.setup()
    await web.TCPSite(runner, "0.0.0.0", PORT).start()
    await bot.delete_webhook(drop_pending_updates=True)
    await bot.set_chat_menu_button(menu_button=MenuButtonWebApp(text="🛍 Do'kon", web_app=WebAppInfo(url=WEBAPP_URL)))
    asyncio.create_task(keep_alive())
    asyncio.create_task(janitor())
    log("system", f"Bot ishga tushdi | port {PORT} | {WEBAPP_URL} | baza: {'Postgres' if PG else 'SQLite (DOIMIY EMAS!)'} "
                  f"| SMS-avto: {bool(SMS_SECRET)} | provayder: {bool(FULFILL_URL)}")
    await notify_admins("✅ Bot ishga tushdi. /admin")
    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())
