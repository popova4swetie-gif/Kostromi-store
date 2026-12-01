import os, time, sqlite3, threading
import telebot
from telebot import types as T
from flask import Flask, request

TOKEN = os.getenv("BOT_TOKEN")
ADMINS = [int(x) for x in os.getenv("ADMIN_IDS", "0").split(",") if x.strip().isdigit()]
SHOP = "Kostromi store"
bot = telebot.TeleBot(TOKEN)
S = {}

# --- БАЗА ДАННЫХ (используем временную папку /tmp для Vercel) ---
DB_PATH = "/tmp/shop.db"
db = sqlite3.connect(DB_PATH, check_same_thread=False)
lock = threading.Lock()
db.executescript("""
CREATE TABLE IF NOT EXISTS users(id INTEGER PRIMARY KEY, name TEXT, username TEXT, promo TEXT, ts INTEGER, ref_by INTEGER, ref_bonus INTEGER DEFAULT 0, ref_rewarded INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS categories(id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT);
CREATE TABLE IF NOT EXISTS products(id INTEGER PRIMARY KEY AUTOINCREMENT, cat_id INTEGER, name TEXT, price INTEGER, descr TEXT, sizes TEXT, photo TEXT);
CREATE TABLE IF NOT EXISTS cart(user_id INTEGER, product_id INTEGER, size TEXT, qty INTEGER, PRIMARY KEY(user_id, product_id, size));
CREATE TABLE IF NOT EXISTS orders(id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER, items TEXT, total INTEGER, discount INTEGER, promo TEXT, name TEXT, phone TEXT, address TEXT, status TEXT, preorder INTEGER, ts INTEGER);
CREATE TABLE IF NOT EXISTS promos(code TEXT PRIMARY KEY, percent INTEGER, uses INTEGER);
CREATE TABLE IF NOT EXISTS news(id INTEGER PRIMARY KEY AUTOINCREMENT, text TEXT, photo TEXT, ts INTEGER);
CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS reviews(id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER, order_id INTEGER UNIQUE, rating INTEGER, text TEXT, name TEXT, status TEXT, reply TEXT, ts INTEGER, photo TEXT);
CREATE TABLE IF NOT EXISTS apps(id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER, name TEXT, username TEXT, text TEXT, status TEXT, ts INTEGER);
""")
REF_MAX, REF_FRIEND, REF_OWNER = 2000, 5, 10

TERMS = ("📦 Условия заказа и доставки\n\n1. Заказ оформляется в боте. Менеджер связывается с вами в Telegram.")
AGREEMENT = ("📄 Пользовательское соглашение\n\n1. Бот принадлежит магазину Kostromi store.")
PRIVACY = ("🔒 Политика конфиденциальности\n\n1. Мы не передаем ваши данные третьим лицам.")

for k, v in {"welcome": f"Добро пожаловать в {SHOP}! 👕\nВыбирай одежду в каталоге 👇",
             "terms": TERMS, "agreement": AGREEMENT, "privacy": PRIVACY, "hiring": "1"}.items():
    db.execute("INSERT OR IGNORE INTO settings VALUES(?,?)", (k, v))
db.commit()

def q(sql, a=()):
    with lock:
        cur = db.execute(sql, a); rows = cur.fetchall(); db.commit(); return rows

def qi(sql, a=()):
    with lock:
        cur = db.execute(sql, a); db.commit(); return cur.lastrowid

def setting(k):
    r = q("SELECT value FROM settings WHERE key=?", (k,))
    return r[0][0] if r else ""

M_CAT, M_CART, M_PRE, M_PROF = "🛍 Каталог", "🛒 Корзина", "🧵 Под заказ", "👤 Профиль"
M_NEWS, M_TERMS, M_SUP, M_ADM, M_REV = "📰 Новости", "📜 Условия и правила", "🆘 Поддержка", "⚙️ Админ-панель", "⭐ Отзывы"
M_REF, M_JOB = "🎁 Друзья и скидки", "💼 Стать менеджером"
MENU = [M_CAT, M_CART, M_PRE, M_PROF, M_NEWS, M_TERMS, M_SUP, M_ADM, M_REV, M_REF, M_JOB]
STAT = {"new": "🆕 Новый", "conf": "✅ Подтверждён", "ship": "🚚 Отправлен", "done": "📦 Выполнен", "cancel": "❌ Отменён"}

def menu(uid):
    kb = T.ReplyKeyboardMarkup(resize_keyboard=True)
    kb.row(M_CAT, M_CART); kb.row(M_PRE, M_PROF); kb.row(M_REV, M_NEWS); kb.row(M_REF, M_JOB); kb.row(M_TERMS, M_SUP)
    if uid in ADMINS: kb.row(M_ADM)
    return kb

def ikb(rows):
    kb = T.InlineKeyboardMarkup()
    for row in rows:
        kb.row(*[T.InlineKeyboardButton(t, callback_data=d) for t, d in row])
    return kb

def txt(m): return (m.text or m.caption or "").strip()

def reg(m):
    u = m.from_user
    q("INSERT OR IGNORE INTO users(id,name,username,ts) VALUES(?,?,?,?)", (u.id, u.first_name, u.username, int(time.time())))
    q("UPDATE users SET name=?, username=? WHERE id=?", (u.first_name, u.username, u.id))

_BU = []
def bot_username():
    if not _BU: _BU.append(bot.get_me().username)
    return _BU[0]

def swap(c, text, kb=None):
    try: bot.edit_message_text(text, c.message.chat.id, c.message.message_id, reply_markup=kb)
    except Exception:
        try: bot.delete_message(c.message.chat.id, c.message.message_id)
        except Exception: pass
        bot.send_message(c.message.chat.id, text, reply_markup=kb)

def safe_send(uid, text):
    try: bot.send_message(uid, text)
    except Exception as e: print("send fail", uid, e)

def notify_admins(text, kb=None, photo=None):
    for a in ADMINS:
        try:
            if photo: bot.send_photo(a, photo, caption=text[:1000], reply_markup=kb)
            else: bot.send_message(a, text, reply_markup=kb)
        except Exception as e: print("notify fail", a, e)

def broadcast(m):
    n = 0
    for (uid,) in q("SELECT id FROM users"):
        try: bot.copy_message(uid, m.chat.id, m.message_id); n += 1
        except Exception: pass
        time.sleep(0.05)
    return n

def send_cats(chat):
    cats = q("SELECT id,name FROM categories")
    if not cats: return bot.send_message(chat, "Каталог пока пуст 🙈")
    bot.send_message(chat, "Выбери категорию:", reply_markup=ikb([[(n, f"cat:{i}")] for i, n in cats]))

def cart_data(uid):
    rows = q("SELECT c.product_id,c.size,c.qty,p.name,p.price FROM cart c JOIN products p ON p.id=c.product_id WHERE c.user_id=?", (uid,))
    sub = sum(r[2] * r[4] for r in rows)
    u = q("SELECT promo,ref_by,ref_bonus FROM users WHERE id=?", (uid,))
    code, ref_by, bonus = u[0] if u else (None, None, 0)
    bonus = bonus or 0
    pct, label, kind = 0, None, None
    if code:
        p = q("SELECT percent,uses FROM promos WHERE code=?", (code,))
        if p and p[0][1] != 0: pct, label, kind = p[0][0], f"Промокод {code}", "promo"
    if rows and sub <= REF_MAX:
        rp = 0
        if bonus > 0: rp, rl, rk = REF_OWNER, "Бонус за приглашённого друга", "owner"
        elif ref_by and not q("SELECT 1 FROM orders WHERE user_id=? AND preorder=0 AND status!='cancel'", (uid,)):
            rp, rl, rk = REF_FRIEND, "Скидка по приглашению", "friend"
        if rp > pct: pct, label, kind = rp, rl, rk
    disc = sub * pct // 100
    return dict(rows=rows, sub=sub, pct=pct, disc=disc, total=sub - disc, code=code if kind == "promo" else None, label=label, kind=kind)

def cart_view(uid):
    d = cart_data(uid)
    if not d["rows"]:
        return "🛒 Корзина пуста", ikb([[("🛍 В каталог", "cats")]])
    lines = [f"• {n} ({s}) ×{qty} = {qty * pr} ₽" for _, s, qty, n, pr in d["rows"]]
    text = "🛒 Твоя корзина:\n\n" + "\n".join(lines) + f"\n\nСумма: {d['sub']} ₽"
    if d["disc"]: text += f"\n{d['label']} (-{d['pct']}%): -{d['disc']} ₽"
    text += f"\n💰 Итого: {d['total']} ₽"
    rows = []
    for pid, s, qty, n, pr in d["rows"]:
        rows.append([("➖", f"q:{pid}:{s}:-1"), (f"{n[:14]} {s} ×{qty}", "noop"), ("➕", f"q:{pid}:{s}:1"), ("❌", f"q:{pid}:{s}:0")])
    rows.append([("🎟 Промокод", "promo"), ("🗑 Очистить", "clear")])
    rows.append([("✅ Оформить заказ", "checkout")])
    return text, ikb(rows)

def order_card(oid):
    oid, uid, items, total, disc, promo, name, phone, addr, st, pre = q("SELECT id,user_id,items,total,discount,promo,name,phone,address,status,preorder FROM orders WHERE id=?", (oid,))[0]
    u = q("SELECT username FROM users WHERE id=?", (uid,))
    un = f"@{u[0][0]}" if u and u[0][0] else "—"
    head = f"{'🧵 ПОД ЗАКАЗ' if pre else '🆕 ЗАКАЗ'} #{oid} — {STAT[st]}"
    text = f"{head}\n👤 {name} ({un}, id {uid})\n\n{items}"
    if not pre: text += f"\n\nСкидка: {disc} ₽ ({promo or '—'})\n💰 Итого: {total} ₽"
    kb = ikb([[("✅ Подтвердить", f"st:{oid}:conf"), ("🚚 Отправлен", f"st:{oid}:ship")],
              [("📦 Выполнен", f"st:{oid}:done"), ("❌ Отменить", f"st:{oid}:cancel")],
              [("💬 Написать клиенту", f"reply:{uid}")]])
    return text, kb

def finish_checkout(uid, chat, name):
    d = cart_data(uid)
    if not d["rows"]: return bot.send_message(chat, "Корзина пуста", reply_markup=menu(uid))
    items = "\n".join(f"• {n} ({s}) ×{qty} = {qty * pr} ₽" for _, s, qty, n, pr in d["rows"])
    oid = qi("INSERT INTO orders(user_id,items,total,discount,promo,name,phone,address,status,preorder,ts) VALUES(?,?,?,?,?,?,'—','—','new',0,?)", (uid, items, d["total"], d["disc"], d["label"], name, int(time.time())))
    if d["kind"] == "promo": q("UPDATE promos SET uses=uses-1 WHERE code=? AND uses>0", (d["code"],))
    elif d["kind"] == "owner": q("UPDATE users SET ref_bonus=ref_bonus-1 WHERE id=? AND ref_bonus>0", (uid,))
    q("DELETE FROM cart WHERE user_id=?", (uid,))
    q("UPDATE users SET promo=NULL WHERE id=?", (uid,))
    bot.send_message(chat, f"✅ Заказ #{oid} оформлен!", reply_markup=menu(uid))
    t, kb = order_card(oid); notify_admins(t, kb)

@bot.message_handler(commands=["start"])
def start(m):
    uid = m.from_user.id
    S.pop(uid, None)
    known = q("SELECT 1 FROM users WHERE id=?", (uid,))
    reg(m)
    p = (m.text or "").split()
    if not known and len(p) > 1 and p[1].startswith("ref_") and p[1][4:].isdigit():
        rid = int(p[1][4:])
        if rid != uid and q("SELECT 1 FROM users WHERE id=?", (rid,)):
            q("UPDATE users SET ref_by=? WHERE id=?", (rid, uid))
            safe_send(rid, f"🎁 Друг пришёл по ссылке!")
            bot.send_message(m.chat.id, f"🎁 Скидка {REF_FRIEND}% на первый заказ.")
    bot.send_message(m.chat.id, setting("welcome"), reply_markup=menu(uid))

@bot.message_handler(commands=["cancel"])
def cancel(m):
    S.pop(m.from_user.id, None); bot.send_message(m.chat.id, "Отменено", reply_markup=menu(m.from_user.id))

def admin_kb():
    hire = "🟢 Набор открыт" if setting("hiring") == "1" else "🔴 Набор закрыт"
    return ikb([[("📦 Заказы", "adm:orders"), ("📊 Статистика", "adm:stats")],
        [("➕ Категория", "adm:addcat"), ("➕ Товар", "adm:addprod")],
        [("🗑 Товар", "adm:delprod"), ("🗑 Категория", "adm:delcat")],
        [("➕ Промокод", "adm:addpromo"), ("🎟 Промокоды", "adm:promos")],
        [("📰 Новость", "adm:news"), ("📢 Рассылка", "adm:bc")],
        [("⭐ Отзывы", "adm:reviews"), ("💼 Заявки", "adm:apps")],
        [(hire + " (нажми)", "adm:hiring")],
        [("📜 Тексты", "adm:txts")]])

def admin_menu(chat): bot.send_message(chat, "⚙️ Админ-панель", reply_markup=admin_kb())

@bot.message_handler(commands=["admin"])
def admin_cmd(m):
    if m.from_user.id in ADMINS: admin_menu(m.chat.id)

def show_reviews(chat, uid):
    cnt, avg = q("SELECT COUNT(*), AVG(rating) FROM reviews WHERE status='show'")[0]
    revs = q("SELECT rating,text,name,reply,photo FROM reviews WHERE status='show' ORDER BY id DESC LIMIT 5")
    head = f"⭐ Отзывы {SHOP}\n" + (f"Средняя: {avg:.1f}/5 ({cnt})" if cnt else "Пусто.")
    bot.send_message(chat, head)
    for r, tx, n, rep_, ph in reversed(revs):
        text = f"{'⭐' * r} {n}\n{tx}" + (f"\n\n💬 {rep_}" if rep_ else "")
        if ph: bot.send_photo(chat, ph, caption=text[:1000])
        else: bot.send_message(chat, text)
    pend = q("SELECT id FROM orders WHERE user_id=? AND status='done' AND id NOT IN (SELECT order_id FROM reviews)", (uid,))
    if pend: bot.send_message(chat, "У тебя есть заказ без отзыва 👇", reply_markup=ikb([[("✍️ Оставить отзыв", f"rvs:{pend[0][0]}")]]))
    else: bot.send_message(chat, "Оставить отзыв можно после получения.")

def job_start(chat, uid):
    if setting("hiring") != "1": return bot.send_message(chat, "💼 Набор закрыт.")
    if q("SELECT 1 FROM apps WHERE user_id=? AND status='new'", (uid,)): return bot.send_message(chat, "Заявка на рассмотрении ⏳")
    S[uid] = {"s": "job"}
    bot.send_message(chat, "💼 Заявка на менеджера\n\nПочему мы должны принять именно тебя? (одним сообщением). /cancel — отмена")

def menu_action(m, t):
    uid, cid = m.from_user.id, m.chat.id
    if t == M_CAT: send_cats(cid)
    elif t == M_CART:
        tx, kb = cart_view(uid); bot.send_message(cid, tx, reply_markup=kb)
    elif t == M_PRE:
        S[uid] = {"s": "pre"}
        bot.send_message(cid, "🧵 Опиши, что хочешь (модель, цвет, размер). Можно фото. /cancel — отмена")
    elif t == M_PROF:
        u = q("SELECT name,promo FROM users WHERE id=?", (uid,))
        orders = q("SELECT id,total,status,preorder FROM orders WHERE user_id=? ORDER BY id DESC LIMIT 5", (uid,))
        text = f"👤 Профиль\nИмя: {u[0][0]}\nID: {uid}\n" + (f"Промокод: {u[0][1]}\n" if u[0][1] else "")
        text += "\n📦 Заказы:\n" + ("\n".join(f"#{i} — {'под заказ' if p else str(tt) + ' ₽'} — {STAT[s]}" for i, tt, s, p in orders) or "пока нет")
        bot.send_message(cid, text)
    elif t == M_NEWS:
        news = q("SELECT text,photo FROM news ORDER BY id DESC LIMIT 5")
        if not news: return bot.send_message(cid, "Новостей нет")
        for tx, ph in reversed(news):
            if ph: bot.send_photo(cid, ph, caption=tx[:1000])
            else: bot.send_message(cid, tx)
    elif t == M_REV: show_reviews(cid, uid)
    elif t == M_TERMS:
        bot.send_message(cid, "📜 Документы:", reply_markup=ikb([[("📦 Условия", "doc:terms")], [("📄 Соглашение", "doc:agreement")], [("🔒 Политика", "doc:privacy")]]))
    elif t == M_REF:
        n = q("SELECT COUNT(*) FROM users WHERE ref_by=?", (uid,))[0][0]
        b = q("SELECT COALESCE(ref_bonus,0) FROM users WHERE id=?", (uid,))[0][0]
        bot.send_message(cid, f"🎁 Ссылка:\nhttps://t.me/{bot_username()}?start=ref_{uid}\n\nДруг: {REF_FRIEND}%, Ты: {REF_OWNER}% (до {REF_MAX} ₽)\nПриглашено: {n}\nБонусов: {b}")
    elif t == M_JOB: job_start(cid, uid)
    elif t == M_SUP:
        S[uid] = {"s": "sup"}; bot.send_message(cid, "🆘 Напиши вопрос (можно фото). /cancel — отмена")
    elif t == M_ADM and uid in ADMINS: admin_menu(cid)

def handle_state(m, st):
    uid, cid, t, s = m.from_user.id, m.chat.id, txt(m), st["s"]
    photo = m.photo[-1].file_id if m.photo else None
    def done(msg):
        S.pop(uid, None); bot.send_message(cid, msg, reply_markup=menu(uid))

    if s == "promo":
        code = t.upper()
        p = q("SELECT percent,uses FROM promos WHERE code=?", (code,))
        if not p or p[0][1] == 0: return done("❌ Промокод не найден")
        q("UPDATE users SET promo=? WHERE id=?", (code, uid))
        done(f"✅ Промокод: -{p[0][0]}%")
        tx, kb = cart_view(uid); bot.send_message(cid, tx, reply_markup=kb)
    elif s == "pre":
        oid = qi("INSERT INTO orders(user_id,items,total,discount,promo,name,phone,address,status,preorder,ts) VALUES(?,?,0,0,NULL,?,'—','—','new',1,?)", (uid, t or "[фото]", m.from_user.first_name, int(time.time())))
        done(f"✅ Заявка #{oid} отправлена!")
        tx, kb = order_card(oid); notify_admins(tx, kb, photo)
    elif s == "sup":
        u = m.from_user; un = f"@{u.username}" if u.username else "—"
        notify_admins(f"🆘 {u.first_name} ({un}, id {uid}):\n\n{t}", ikb([[("💬 Ответить", f"reply:{uid}")]]), photo)
        done("✅ Отправлено.")
    elif s == "rv_text":
        if q("SELECT 1 FROM reviews WHERE order_id=?", (st["order"],)): return done("Отзыв уже есть")
        body = "" if t == "-" else t
        rid = qi("INSERT INTO reviews(user_id,order_id,rating,text,name,status,reply,ts,photo) VALUES(?,?,?,?,?,'show','',?,?)", (uid, st["order"], st["rating"], body, m.from_user.first_name, int(time.time()), photo))
        done("Спасибо за отзыв! 💛")
        notify_admins(f"⭐ Отзыв #{rid}: {st['rating']}/5 от {m.from_user.first_name}\n{body}", ikb([[("👁 Скрыть/показать", f"rvh:{rid}"), ("🗑", f"rvd:{rid}")], [("💬 Ответить", f"rvr:{rid}")]]), photo)
    elif s == "job":
        if len(t) < 10: return bot.send_message(cid, "Напиши подробнее 🙏")
        u = m.from_user; un = f"@{u.username}" if u.username else "—"
        aid = qi("INSERT INTO apps(user_id,name,username,text,status,ts) VALUES(?,?,?,?,'new',?)", (uid, u.first_name, un, t, int(time.time())))
        done("✅ Заявка отправлена!")
        notify_admins(f"💼 Заявка #{aid} от {u.first_name} ({un}, id {uid})\n\n{t}", ikb([[("✅ Принять", f"ap:{aid}:ok"), ("❌ Отклонить", f"ap:{aid}:no")]]))
    elif uid not in ADMINS: S.pop(uid, None)
    elif s == "reply":
        try:
            if photo: bot.send_photo(st["to"], photo, caption="💬 " + SHOP + ":\n" + t)
            else: bot.send_message(st["to"], f"💬 {SHOP}:\n{t}")
            done("✅ Отправлено")
        except Exception: done("Не удалось отправить")
    elif s == "addcat":
        qi("INSERT INTO categories(name) VALUES(?)", (t,)); done("✅ Категория добавлена")
    elif s == "p_name": st.update(s="p_price", name=t); bot.send_message(cid, "Цена (число, ₽):")
    elif s == "p_price":
        if not t.isdigit(): return bot.send_message(cid, "Нужно число!")
        st.update(s="p_sizes", price=int(t)); bot.send_message(cid, "Размеры через запятую (S,M,L) или - :")
    elif s == "p_sizes": st.update(s="p_descr", sizes=t.replace(" ", "")); bot.send_message(cid, "Описание:")
    elif s == "p_descr": st.update(s="p_photo", descr=t); bot.send_message(cid, "Фото (или - ):")
    elif s == "p_photo":
        qi("INSERT INTO products(cat_id,name,price,descr,sizes,photo) VALUES(?,?,?,?,?,?)", (st["cat"], st["name"], st["price"], st["descr"], st["sizes"] or "-", photo))
        done("✅ Товар добавлен")
    elif s == "pr_code":
        st.update(s="pr_pct", code=t.upper().replace(" ", "")); bot.send_message(cid, "Скидка % (1-90):")
    elif s == "pr_pct":
        if not t.isdigit() or not 0 < int(t) <= 90: return bot.send_message(cid, "Число от 1 до 90")
        st.update(s="pr_uses", pct=int(t)); bot.send_message(cid, "Кол-во использований (или - ):")
    elif s == "pr_uses":
        uses = -1 if t == "-" else (int(t) if t.isdigit() else None)
        if uses is None: return bot.send_message(cid, "Число или -")
        q("INSERT OR REPLACE INTO promos VALUES(?,?,?)", (st["code"], st["pct"], uses))
        done(f"✅ {st['code']} на {st['pct']}% создан")
    elif s == "news":
        qi("INSERT INTO news(text,photo,ts) VALUES(?,?,?)", (t, photo, int(time.time())))
        n = broadcast(m); done(f"✅ Разослано ({n} чел.)")
    elif s == "txt":
        q("INSERT OR REPLACE INTO settings VALUES(?,?)", (st["key"], t)); done("✅ Текст обновлён")
    elif s == "bc":
        n = broadcast(m); done(f"✅ Разослано: {n}")
    elif s == "rv_reply":
        q("UPDATE reviews SET reply=? WHERE id=?", (t, st["rid"]))
        r = q("SELECT user_id FROM reviews WHERE id=?", (st["rid"],))
        done("✅ Ответ сохранён")
        if r: safe_send(r[0][0], f"💬 Магазин ответил:\n{t}")

@bot.message_handler(content_types=["text", "photo"])
def any_msg(m):
    if m.chat.type != "private": return
    uid, t = m.from_user.id, m.text or ""
    reg(m)
    if t in MENU:
        S.pop(uid, None); return menu_action(m, t)
    if uid in S: return handle_state(m, S[uid])
    bot.send_message(m.chat.id, "Выбери действие в меню 👇", reply_markup=menu(uid))

@bot.callback_query_handler(func=lambda c: True)
def cb(c):
    d = c.data.split(":"); a = d[0]; uid = c.from_user.id; chat = c.message.chat.id; toast = None
    if a == "cats":
        cats = q("SELECT id,name FROM categories")
        swap(c, "Выбери категорию:" if cats else "Пусто 🙈", ikb([[(n, f"cat:{i}")] for i, n in cats]))
    elif a == "cat":
        prods = q("SELECT id,name,price FROM products WHERE cat_id=?", (int(d[1]),))
        rows = [[(f"{n} — {p} ₽", f"prod:{i}")] for i, n, p in prods] + [[("⬅️ Назад", "cats")]]
        swap(c, "Товары:" if prods else "Пусто", ikb(rows))
    elif a == "prod":
        p = q("SELECT id,cat_id,name,price,descr,sizes,photo FROM products WHERE id=?", (int(d[1]),))
        if p:
            pid, cat, n, pr, ds, sz, ph = p[0]
            sizes = [x for x in sz.split(",") if x] or ["-"]
            text = f"{n}\n\n{ds}\n\n💰 {pr} ₽"
            if sizes != ["-"]: text += "\n📏 Размер:"
            btns = [(s if s != "-" else "🛒 В корзину", f"add:{pid}:{s}") for s in sizes]
            kb = ikb([btns[i:i + 4] for i in range(0, len(btns), 4)] + [[("🛒 Корзина", "cart"), ("⬅️ Назад", f"cat:{cat}")]])
            try: bot.delete_message(chat, c.message.message_id)
            except Exception: pass
            if ph: bot.send_photo(chat, ph, caption=text, reply_markup=kb)
            else: bot.send_message(chat, text, reply_markup=kb)
    elif a == "add":
        q("INSERT INTO cart VALUES(?,?,?,1) ON CONFLICT(user_id,product_id,size) DO UPDATE SET qty=qty+1", (uid, int(d[1]), d[2]))
        toast = "✅ В корзине"
    elif a == "cart":
        tx, kb = cart_view(uid); swap(c, tx, kb)
    elif a == "q":
        pid, s, dl = int(d[1]), d[2], int(d[3])
        if dl == 0: q("DELETE FROM cart WHERE user_id=? AND product_id=? AND size=?", (uid, pid, s))
        else:
            q("UPDATE cart SET qty=qty+? WHERE user_id=? AND product_id=? AND size=?", (dl, uid, pid, s))
            q("DELETE FROM cart WHERE user_id=? AND qty<=0", (uid,))
        tx, kb = cart_view(uid); swap(c, tx, kb)
    elif a == "clear":
        q("DELETE FROM cart WHERE user_id=?", (uid,)); tx, kb = cart_view(uid); swap(c, tx, kb)
    elif a == "promo":
        S[uid] = {"s": "promo"}; bot.send_message(chat, "🎟 Введи промокод:")
    elif a == "checkout":
        if not cart_data(uid)["rows"]: toast = "Пусто!"
        else: finish_checkout(uid, chat, c.from_user.first_name)
    elif a == "doc":
        if d[1] in ("terms", "agreement", "privacy"): bot.send_message(chat, setting(d[1]))
    elif a == "ap" and uid in ADMINS:
        aid, dec = int(d[1]), d[2]
        r = q("SELECT user_id,status FROM apps WHERE id=?", (aid,))
        if not r: toast = "Не найдена"
        elif r[0][1] != "new": toast = "Обработана"
        else:
            q("UPDATE apps SET status=? WHERE id=?", ("ok" if dec == "ok" else "no", aid))
            safe_send(r[0][0], "🎉 Принята!" if dec == "ok" else "❌ Отклонена.")
            toast = "✅" if dec == "ok" else "❌"
            try: bot.edit_message_reply_markup(chat, c.message.message_id, reply_markup=None)
            except Exception: pass
    elif a == "rvs": swap(c, "Оцени:", ikb([[(f"{i}⭐", f"rv:{d[1]}:{i}") for i in range(1, 6)]]))
    elif a == "rv":
        oid, n = int(d[1]), int(d[2])
        if not q("SELECT 1 FROM orders WHERE id=? AND user_id=? AND status='done'", (oid, uid)) or q("SELECT 1 FROM reviews WHERE order_id=?", (oid,)): toast = "Недоступно"
        else:
            S[uid] = {"s": "rv_text", "order": oid, "rating": n}
            bot.send_message(chat, f"{n}⭐. Напиши отзыв (или - ) и фото:")
    elif a == "rvh" and uid in ADMINS:
        q("UPDATE reviews SET status=CASE status WHEN 'show' THEN 'hide' ELSE 'show' END WHERE id=?", (int(d[1]),)); toast = "Изменено"
    elif a == "rvd" and uid in ADMINS:
        q("DELETE FROM reviews WHERE id=?", (int(d[1]),)); toast = "🗑"
    elif a == "rvr" and uid in ADMINS:
        S[uid] = {"s": "rv_reply", "rid": int(d[1])}; bot.send_message(chat, "✍️ Ответ на отзыв:")
    elif a == "st" and uid in ADMINS:
        oid, code = int(d[1]), d[2]
        q("UPDATE orders SET status=? WHERE id=?", (code, oid))
        cu = q("SELECT user_id FROM orders WHERE id=?", (oid,))[0][0]
        safe_send(cu, f"📦 Заказ #{oid}: {STAT[code]}")
        if code == "done":
            fr = q("SELECT ref_by, ref_rewarded FROM users WHERE id=?", (cu,))
            if fr and fr[0][0] and not fr[0][1]:
                q("UPDATE users SET ref_rewarded=1 WHERE id=?", (cu,))
                q("UPDATE users SET ref_bonus=COALESCE(ref_bonus,0)+1 WHERE id=?", (fr[0][0],))
                safe_send(fr[0][0], f"🎁 Друг выполнил заказ! Бонус {REF_OWNER}%.")
            try: bot.send_message(cu, "Спасибо за покупку! 💛 Оставь отзыв:", reply_markup=ikb([[("✍️ Отзыв", f"rvs:{oid}")]]))
            except Exception: pass
        t, kb = order_card(oid)
        try: bot.edit_message_text(t, chat, c.message.message_id, reply_markup=kb)
        except Exception:
            try: bot.edit_message_caption(t[:1000], chat, c.message.message_id, reply_markup=kb)
            except Exception: pass
        toast = f"Статус: {STAT[code]}"
    elif a == "reply" and uid in ADMINS:
        S[uid] = {"s": "reply", "to": int(d[1])}; bot.send_message(chat, "✍️ Ответ клиенту:")
    elif a == "apc" and uid in ADMINS:
        S[uid] = {"s": "p_name", "cat": int(d[1])}; bot.send_message(chat, "Название товара:")
    elif a == "dp" and uid in ADMINS:
        q("DELETE FROM products WHERE id=?", (int(d[1]),)); q("DELETE FROM cart WHERE product_id=?", (int(d[1]),)); toast = "🗑 Удалён"
    elif a == "dc" and uid in ADMINS:
        q("DELETE FROM products WHERE cat_id=?", (int(d[1]),)); q("DELETE FROM categories WHERE id=?", (int(d[1]),)); toast = "🗑 Удалена"
    elif a == "dpr" and uid in ADMINS:
        q("DELETE FROM promos WHERE code=?", (d[1],)); toast = "🗑"
    elif a == "adm" and uid in ADMINS:
        x = d[1]
        if x == "orders":
            ids = q("SELECT id FROM orders WHERE status NOT IN ('done','cancel') ORDER BY id DESC LIMIT 10")
            if not ids: bot.send_message(chat, "Активных нет")
            for (i,) in ids:
                t, kb = order_card(i); bot.send_message(chat, t, reply_markup=kb)
        elif x == "reviews":
            rs = q("SELECT id,rating,text,name,status,photo FROM reviews ORDER BY id DESC LIMIT 10")
            if not rs: bot.send_message(chat, "Нет отзывов")
            for i, r, tx, n, st_, ph in rs:
                t_ = f"⭐ #{i} {r}/5 — {n}\n{tx}"
                kb_ = ikb([[("👁 Скрыть/показать", f"rvh:{i}"), ("🗑", f"rvd:{i}")], [("💬 Ответить", f"rvr:{i}")]])
                if ph: bot.send_photo(chat, ph, caption=t_[:1000], reply_markup=kb_)
                else: bot.send_message(chat, t_, reply_markup=kb_)
        elif x == "stats":
            u = q("SELECT COUNT(*) FROM users")[0][0]
            o = q("SELECT COUNT(*), COALESCE(SUM(total),0) FROM orders WHERE preorder=0 AND status!='cancel'")[0]
            n = q("SELECT COUNT(*) FROM orders WHERE status='new'")[0][0]
            bot.send_message(chat, f"📊 Юзеров: {u}\nЗаказов: {o[0]} на {o[1]} ₽\nНовых: {n}")
        elif x == "addcat": S[uid] = {"s": "addcat"}; bot.send_message(chat, "Название категории:")
        elif x == "addprod":
            cats = q("SELECT id,name FROM categories")
            if not cats: bot.send_message(chat, "Сначала категорию")
            else: bot.send_message(chat, "Категория:", reply_markup=ikb([[(n, f"apc:{i}")] for i, n in cats]))
        elif x == "delprod":
            ps = q("SELECT id,name FROM products LIMIT 60")
            bot.send_message(chat, "Удалить:" if ps else "Пусто", reply_markup=ikb([[(n, f"dp:{i}")] for i, n in ps]))
        elif x == "delcat":
            cs = q("SELECT id,name FROM categories")
            bot.send_message(chat, "Удалить:" if cs else "Пусто", reply_markup=ikb([[(n, f"dc:{i}")] for i, n in cs]))
        elif x == "promos":
            ps = q("SELECT code,percent,uses FROM promos")
            text = "🎟 Промокоды:\n" + ("\n".join(f"{c_} — {p}% — {'∞' if u < 0 else u}" for c_, p, u in ps) or "Пусто")
            bot.send_message(chat, text, reply_markup=ikb([[(f"🗑 {c_}", f"dpr:{c_}")] for c_, _, _ in ps] + [[("➕ Создать", "adm:addpromo")]]))
        elif x == "addpromo": S[uid] = {"s": "pr_code"}; bot.send_message(chat, "Код (напр. SALE10):")
        elif x == "news": S[uid] = {"s": "news"}; bot.send_message(chat, "Текст новости (с фото уйдёт всем):")
        elif x == "txts":
            bot.send_message(chat, "Какой текст?", reply_markup=ikb([[("📦 Условия", "adm:txt:terms")], [("📄 Соглашение", "adm:txt:agreement")], [("🔒 Политика", "adm:txt:privacy")]]))
        elif x == "txt" and d[2] in ("terms", "agreement", "privacy"):
            S[uid] = {"s": "txt", "key": d[2]}
            bot.send_message(chat, "Сейчас:\n\n" + setting(d[2]) + "\n\nНовый текст:")
        elif x == "apps":
            ap = q("SELECT id,name,username,user_id,text FROM apps WHERE status='new' ORDER BY id DESC LIMIT 10")
            if not ap: bot.send_message(chat, "Новых нет")
            for i, n, un, u_, tx in ap:
                bot.send_message(chat, f"💼 #{i} {n} ({un}, id {u_})\n\n{tx}", reply_markup=ikb([[("✅", f"ap:{i}:ok"), ("❌", f"ap:{i}:no")]]))
        elif x == "hiring":
            q("INSERT OR REPLACE INTO settings VALUES('hiring',?)", ("0" if setting("hiring") == "1" else "1",))
            try: bot.edit_message_reply_markup(chat, c.message.message_id, reply_markup=admin_kb())
            except Exception: bot.send_message(chat, "⚙️ Админ-панель", reply_markup=admin_kb())
            toast = "Открыт" if setting("hiring") == "1" else "Закрыт"
        elif x == "bc": S[uid] = {"s": "bc"}; bot.send_message(chat, "Сообщение для рассылки:")
    try: bot.answer_callback_query(c.id, toast)
    except Exception: pass

# --- НАСТРОЙКА ВЕБХУКА ДЛЯ VERCEL ---
app = Flask(__name__)

@app.route('/', methods=['GET'])
def index():
    return "Bot is running", 200

@app.route('/api/webhook', methods=['POST'])
def webhook():
    if request.headers.get('content-type') == 'application/json':
        json_string = request.get_data().decode('utf-8')
        update = telebot.types.Update.de_json(json_string)
        bot.process_new_updates([update])
        return '', 200
    else:
        return '', 403
