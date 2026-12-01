import os, re, io, json, time, sqlite3, threading, random
import telebot
from telebot import types as T

TOKEN = os.getenv("BOT_TOKEN")
ADMINS = [int(x) for x in os.getenv("ADMIN_IDS", "0").split(",") if x.strip().isdigit()]
SHOP = "Kostromi store"
bot = telebot.TeleBot(TOKEN)
S = {}

# --- БАЗА ДАННЫХ: Postgres (если задан DATABASE_URL) или SQLite (локальный запуск) ---
DATABASE_URL = os.getenv("DATABASE_URL", "").strip()
DB_PATH = os.getenv("DB_PATH", "/tmp/shop.db")
PG = bool(DATABASE_URL)
lock = threading.Lock()
_conn = None

if PG:
    import psycopg2
else:
    psycopg2 = None

# для "INSERT OR REPLACE" в Postgres: таблица -> (ключ, остальные колонки)
_UPSERT = {"promos": ("code", ["percent", "uses"]),
           "settings": ("key", ["value"]),
           "blacklist": ("user_id", ["reason", "ts"])}

def _tr(sql):
    """Перевод SQLite-синтаксиса в Postgres."""
    if not PG:
        return sql
    s = sql
    if re.match(r"\s*(CREATE|ALTER)\b", s, re.I):
        s = re.sub(r"INTEGER\s+PRIMARY\s+KEY\s+AUTOINCREMENT", "BIGSERIAL PRIMARY KEY", s, flags=re.I)
        s = re.sub(r"\bINTEGER\b", "BIGINT", s, flags=re.I)   # Telegram ID не влезают в INT32
        s = re.sub(r"ADD COLUMN (?!IF NOT EXISTS)", "ADD COLUMN IF NOT EXISTS ", s)
        return s
    s = s.replace("?", "%s")
    s = re.sub(r"\bLIKE\b", "ILIKE", s)
    if re.match(r"\s*INSERT OR IGNORE INTO", s, re.I):
        s = re.sub(r"INSERT OR IGNORE INTO", "INSERT INTO", s, count=1, flags=re.I) + " ON CONFLICT DO NOTHING"
    m = re.match(r"\s*INSERT OR REPLACE INTO (\w+)", s, re.I)
    if m:
        pk, cols = _UPSERT[m.group(1)]
        s = re.sub(r"INSERT OR REPLACE INTO", "INSERT INTO", s, count=1, flags=re.I)
        s += f" ON CONFLICT ({pk}) DO UPDATE SET " + ", ".join(f"{c}=EXCLUDED.{c}" for c in cols)
    return s

def _connect():
    global _conn
    if PG:
        _conn = psycopg2.connect(DATABASE_URL, connect_timeout=15, keepalives=1,
                                 keepalives_idle=30, keepalives_interval=10, keepalives_count=5)
        _conn.autocommit = True
    else:
        _conn = sqlite3.connect(DB_PATH, check_same_thread=False)

def _exec(sql, a=()):
    """Возвращает (rows, lastrowid, колонки). Параметры ВСЕГДА передаются отдельно от SQL."""
    global _conn
    with lock:
        for attempt in (0, 1):
            try:
                if _conn is None or (PG and _conn.closed):
                    _connect()
                cur = _conn.cursor()
                cur.execute(_tr(sql), tuple(a))
                rows = cur.fetchall() if cur.description else []
                cols = [d[0] for d in cur.description] if cur.description else []
                last = cur.lastrowid if not PG else None
                cur.close()
                if not PG:
                    _conn.commit()
                return rows, last, cols
            except Exception as e:
                # Neon "засыпает" и рвёт соединение — переподключаемся и повторяем один раз
                if PG and attempt == 0 and isinstance(e, (psycopg2.OperationalError, psycopg2.InterfaceError)):
                    try: _conn.close()
                    except Exception: pass
                    _conn = None
                    continue
                if not PG:
                    try: _conn.rollback()
                    except Exception: pass
                raise

def q(sql, a=()):
    return _exec(sql, a)[0]

def qi(sql, a=()):
    """INSERT и получение id новой строки."""
    if PG:
        rows, _, _ = _exec(sql.rstrip().rstrip(";") + " RETURNING id", a)
        return rows[0][0]
    return _exec(sql, a)[1]

SCHEMA = [
"CREATE TABLE IF NOT EXISTS users(id INTEGER PRIMARY KEY, name TEXT, username TEXT, promo TEXT, ts INTEGER, ref_by INTEGER, ref_bonus INTEGER DEFAULT 0, ref_rewarded INTEGER DEFAULT 0, lang TEXT DEFAULT 'ru')",
"CREATE TABLE IF NOT EXISTS agreements(user_id INTEGER PRIMARY KEY)",
"CREATE TABLE IF NOT EXISTS categories(id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT, name_en TEXT)",
"CREATE TABLE IF NOT EXISTS products(id INTEGER PRIMARY KEY AUTOINCREMENT, cat_id INTEGER, name TEXT, name_en TEXT, price INTEGER, descr TEXT, descr_en TEXT, sizes TEXT, photo TEXT)",
"CREATE TABLE IF NOT EXISTS cart(user_id INTEGER, product_id INTEGER, size TEXT, qty INTEGER, PRIMARY KEY(user_id, product_id, size))",
"CREATE TABLE IF NOT EXISTS orders(id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER, items TEXT, total INTEGER, discount INTEGER, promo TEXT, name TEXT, phone TEXT, address TEXT, status TEXT, preorder INTEGER, ts INTEGER)",
"CREATE TABLE IF NOT EXISTS promos(code TEXT PRIMARY KEY, percent INTEGER, uses INTEGER)",
"CREATE TABLE IF NOT EXISTS news(id INTEGER PRIMARY KEY AUTOINCREMENT, text TEXT, text_en TEXT, photo TEXT, ts INTEGER)",
"CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY, value TEXT)",
"CREATE TABLE IF NOT EXISTS reviews(id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER, order_id INTEGER UNIQUE, rating INTEGER, text TEXT, name TEXT, status TEXT, reply TEXT, ts INTEGER, photo TEXT)",
"CREATE TABLE IF NOT EXISTS apps(id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER, name TEXT, username TEXT, text TEXT, status TEXT, ts INTEGER)",
"CREATE TABLE IF NOT EXISTS favorites(user_id INTEGER, product_id INTEGER, PRIMARY KEY(user_id, product_id))",
"CREATE TABLE IF NOT EXISTS blacklist(user_id INTEGER PRIMARY KEY, reason TEXT, ts INTEGER)",
]
for _s in SCHEMA:
    _exec(_s)

# Добавляем колонки для чека оплаты (безопасно)
for col, typ in [
    ("payment_proof", "TEXT"),
    ("proof_type", "TEXT"),
    ("manager_price", "INTEGER"),
    ("track", "TEXT"),
    ("client_ok", "INTEGER DEFAULT 0"),
]:
    try:
        _exec(f"ALTER TABLE orders ADD COLUMN {col} {typ}")
    except Exception:
        pass

def dump_all():
    """Бэкап всех таблиц в JSON (работает и для Postgres, и для SQLite)."""
    out = {}
    for t in ["users", "agreements", "categories", "products", "cart", "orders", "promos",
              "news", "settings", "reviews", "apps", "favorites", "blacklist"]:
        rows, _, cols = _exec(f"SELECT * FROM {t}")
        out[t] = [dict(zip(cols, r)) for r in rows]
    return out

# Фоновый поток: напоминание о брошенной корзине
def abandoned_cart_worker():
    while True:
        try:
            time.sleep(6 * 3600)
            now = int(time.time())
            rows = q("""
                SELECT DISTINCT c.user_id FROM cart c
                WHERE c.user_id NOT IN (
                    SELECT user_id FROM orders WHERE ts > ?
                )
            """, (now - 20 * 3600,))
            for (uid,) in rows:
                if q("SELECT 1 FROM cart WHERE user_id=? LIMIT 1", (uid,)):
                    lang = get_lang(uid)
                    try:
                        bot.send_message(uid,
                            "🛒 Вы забыли товары в корзине.\nЗагляните, пока они на месте 💛" if lang == 'ru' else
                            "🛒 You left items in your cart.\nCome back while they're still available 💛",
                            reply_markup=ikb([[("🛒 Корзина" if lang=='ru' else "🛒 Cart", "menu_cart")]]))
                    except Exception:
                        pass
        except Exception:
            time.sleep(60)

threading.Thread(target=abandoned_cart_worker, daemon=True).start()

# Напоминание менеджерам о старых заказах
def overdue_orders_worker():
    while True:
        try:
            time.sleep(3 * 3600)
            old = int(time.time()) - 3 * 3600
            rows = q("SELECT id, name, ts FROM orders WHERE status='new' AND ts < ?", (old,))
            if rows:
                text = "⏰ Заказы без ответа > 3ч:\n" + "\n".join(f"#{i} — {n}" for i, n, _ in rows[:15])
                notify_admins(text)
        except Exception:
            time.sleep(60)

threading.Thread(target=overdue_orders_worker, daemon=True).start()

REF_MAX, REF_FRIEND, REF_OWNER = 2000, 5, 10

# Словарь переводов
LANG = {
    'ru': {
        'welcome': "👋 Добро пожаловать в <b>{shop}</b>!\n\nПеред началом работы, пожалуйста, ознакомьтесь с нашими правилами.",
        'terms_btn': "📄 Условия и правила", 'accept_btn': "✅ Я согласен",
        'main_menu': ("🏠 <b>{shop}</b>\n━━━━━━━━━━━━━━\n"
                      "🛍 <b>Каталог</b> — готовая одежда\n"
                      "🧵 <b>Под заказ</b> — найдём вещь по фото\n"
                      "🛒 <b>Корзина</b> — ваши покупки\n"
                      "🎁 <b>Друзья и скидки</b> — бонусы за приглашения\n"
                      "⭐ <b>Отзывы</b> · 📰 <b>Новости</b>\n"
                      "🆘 <b>Поддержка</b> — ответим на вопросы\n"
                      "━━━━━━━━━━━━━━\nВыберите раздел кнопками внизу 👇"),
        'cat_btn': "🛍 Каталог", 'cart_btn': "🛒 Корзина", 'pre_btn': "🧵 Под заказ", 'prof_btn': "👤 Профиль",
        'rev_btn': "⭐ Отзывы", 'news_btn': "📰 Новости", 'ref_btn': "🎁 Друзья и скидки", 'job_btn': "💼 Стать менеджером",
        'terms_doc_btn': "📜 Документы", 'sup_btn': "🆘 Поддержка", 'adm_btn': "⚙️ Админ-панель", 'back_btn': "🔙 В меню",
        'fav_btn': "❤️ Избранное", 'search_btn': "🔍 Поиск",
        'maint_text': "🛠 <b>Ведутся технические работы.</b>\n\nБот временно недоступен. Пожалуйста, зайдите позже.",
        'choose_lang': "🌐 Please select your language / Пожалуйста, выберите язык:",
        'need_menu': "Выбери раздел кнопками внизу 👇"
    },
    'en': {
        'welcome': "👋 Welcome to <b>{shop}</b>!\n\nBefore you start, please read our rules.",
        'terms_btn': "📄 Terms & Conditions", 'accept_btn': "✅ I agree",
        'main_menu': ("🏠 <b>{shop}</b>\n━━━━━━━━━━━━━━\n"
                      "🛍 <b>Catalog</b> — ready-made clothes\n"
                      "🧵 <b>Custom Order</b> — we'll find an item by photo\n"
                      "🛒 <b>Cart</b> — your purchases\n"
                      "🎁 <b>Friends & Discounts</b> — invite bonuses\n"
                      "⭐ <b>Reviews</b> · 📰 <b>News</b>\n"
                      "🆘 <b>Support</b> — we'll answer your questions\n"
                      "━━━━━━━━━━━━━━\nChoose a section with the buttons below 👇"),
        'cat_btn': "🛍 Catalog", 'cart_btn': "🛒 Cart", 'pre_btn': "🧵 Custom Order", 'prof_btn': "👤 Profile",
        'rev_btn': "⭐ Reviews", 'news_btn': "📰 News", 'ref_btn': "🎁 Friends & Discounts", 'job_btn': "💼 Become a Manager",
        'terms_doc_btn': "📜 Documents", 'sup_btn': "🆘 Support", 'adm_btn': "⚙️ Admin Panel", 'back_btn': "🔙 Menu",
        'fav_btn': "❤️ Favorites", 'search_btn': "🔍 Search",
        'maint_text': "🛠 <b>Under Maintenance.</b>\n\nBot is temporarily unavailable. Please try again later.",
        'choose_lang': "🌐 Please select your language / Пожалуйста, выберите язык:",
        'need_menu': "Choose a section with the buttons below 👇"
    }
}

# --- ЮРИДИЧЕСКИЕ ТЕКСТЫ (152-ФЗ и GDPR) ---
TERMS_RU = """📦 <b>Условия заказа и доставки</b>

1. Оформляя заказ в боте, вы соглашаетесь с настоящими условиями.
2. Товар резервируется только после подтверждения менеджером и полной оплаты.
3. Сроки, стоимость и способ доставки согласовываются индивидуально с менеджером.
4. Возврат и обмен — в соответствии с Законом РФ «О защите прав потребителей».
5. Магазин не несёт ответственности за задержки службы доставки."""
TERMS_EN = """📦 <b>Terms of Order and Delivery</b>

1. By placing an order in the bot, you agree to these terms.
2. The item is reserved only after manager confirmation and full payment.
3. Delivery times, cost and method are agreed individually with the manager.
4. Returns and exchanges are carried out in accordance with Consumer Protection Law.
5. The store is not responsible for delays of the delivery service."""

AGREEMENT_RU = """📄 <b>Пользовательское соглашение</b>

1. Бот принадлежит магазину Kostromi store.
2. Используя бота, вы подтверждаете, что вам исполнилось 18 лет и вы ознакомились с условиями и политикой конфиденциальности.
3. Запрещается использовать бота для спама, мошенничества, нарушения законодательства или прав других лиц.
4. Магазин вправе изменять условия, публикуя новую версию в боте. Продолжение использования означает согласие с изменениями.
5. Все споры решаются путём переговоров, а при невозможности — в соответствии с законодательством РФ."""
AGREEMENT_EN = """📄 <b>User Agreement</b>

1. The bot belongs to Kostromi store.
2. By using the bot, you confirm that you are 18+ and familiar with the terms and privacy policy.
3. It is prohibited to use the bot for spam, fraud, or violation of the law or rights of others.
4. The store may change the terms by publishing a new version in the bot. Continued use means acceptance.
5. Disputes are resolved through negotiations, or according to applicable law."""

PRIVACY_RU = """🔒 <b>Политика конфиденциальности и защита данных</b>

<b>1. Какие данные мы собираем:</b>
- Ваш Telegram ID, имя и username.
- Номер телефона и адрес доставки (только при оформлении заказа).
- Текст ваших обращений в поддержку и отзывов.

<b>2. Зачем мы их собираем:</b>
- Для оформления, оплаты и доставки заказов.
- Для связи с вами по вопросам заказа.
- Для улучшения качества обслуживания.

<b>3. Кому мы передаем данные:</b>
- Строго для доставки (курьерским службам/Почте России).
- Мы НЕ продаем, НЕ передаем и НЕ сливаем ваши данные третьим лицам в маркетинговых целях.

<b>4. Как мы защищаем данные от слива:</b>
- Доступ к базе данных есть только у администраторов магазина.
- Все соединения с ботом защищены протоколом HTTPS (SSL/TLS).
- Мы не храним данные банковских карт.
- В случае утечки мы обязуемся уведомить вас в течение 24 часов.

<b>5. Ваши права:</b>
- Вы можете запросить удаление ваших данных, написав в поддержку.
- Вы можете отозвать согласие на обработку в любой момент.

Пользуясь ботом, вы даете согласие на обработку ваших данных в указанных целях."""
PRIVACY_EN = """🔒 <b>Privacy Policy and Data Protection</b>

<b>1. What data we collect:</b>
- Your Telegram ID, name, and username.
- Phone number and delivery address (only when placing an order).
- The text of your support requests and reviews.

<b>2. Why we collect it:</b>
- To process, pay for, and deliver orders.
- To contact you regarding your order.
- To improve the quality of service.

<b>3. Who we share data with:</b>
- Strictly for delivery (courier services/Post).
- We do NOT sell, share, or leak your data to third parties for marketing purposes.

<b>4. How we protect data from leaks:</b>
- Only store administrators have access to the database.
- All connections to the bot are secured with HTTPS (SSL/TLS).
- We do not store bank card data.
- In case of a leak, we are obliged to notify you within 24 hours.

<b>5. Your rights:</b>
- You can request the deletion of your data by contacting support.
- You can withdraw consent to processing at any time.

By using the bot, you consent to the processing of your data for the purposes stated above."""

for k, v in {"terms_ru": TERMS_RU, "terms_en": TERMS_EN, "agreement_ru": AGREEMENT_RU, "agreement_en": AGREEMENT_EN, "privacy_ru": PRIVACY_RU, "privacy_en": PRIVACY_EN, "hiring": "1", "maintenance": "0"}.items():
    q("INSERT OR IGNORE INTO settings VALUES(?,?)", (k, v))

def setting(k):
    r = q("SELECT value FROM settings WHERE key=?", (k,))
    return r[0][0] if r else ""

def get_lang(uid):
    r = q("SELECT lang FROM users WHERE id=?", (uid,))
    return (r[0][0] or 'ru') if r else 'ru'

def tr(uid, key, **kwargs):
    lang = get_lang(uid)
    text = LANG.get(lang, LANG['ru']).get(key, key)
    return text.format(shop=SHOP, **kwargs)

STAT = {"new": "🆕 Новый", "conf": "✅ Подтверждён", "paid": "💳 Оплачен", "ship": "🚚 Отправлен", "done": "📦 Выполнен", "cancel": "❌ Отменён"}
STAT_EN = {"new": "🆕 New", "conf": "✅ Confirmed", "paid": "💳 Paid", "ship": "🚚 Shipped", "done": "📦 Completed", "cancel": "❌ Cancelled"}

def get_stat(uid, code):
    lang = get_lang(uid)
    return (STAT if lang == 'ru' else STAT_EN).get(code, code)

# ====================== КАПЧА ======================
def make_captcha():
    a = random.randint(12, 37)
    b = random.randint(8, 29)
    op = random.choice(["+", "*", "-"])
    if op == "+":
        ans = a + b
        qtext = f"{a} + {b}"
    elif op == "*":
        ans = a * b
        qtext = f"{a} × {b}"
    else:
        if a < b:
            a, b = b, a
        ans = a - b
        qtext = f"{a} − {b}"
    return qtext, ans

def send_captcha(chat, uid):
    qtext, ans = make_captcha()
    S[uid] = {"s": "captcha", "ans": ans, "tries": 0}
    lang = get_lang(uid)
    text = (f"🛡 <b>Проверка</b>\n\nСколько будет: <b>{qtext}</b> ?\n\nНапишите только число."
            if lang == 'ru' else
            f"🛡 <b>Verification</b>\n\nWhat is: <b>{qtext}</b> ?\n\nWrite only the number.")
    bot.send_message(chat, text, parse_mode="HTML")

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

def dele(chat, mid):
    try: bot.delete_message(chat, mid)
    except Exception: pass

def swap(c, text, kb=None):
    try: bot.edit_message_text(text, c.message.chat.id, c.message.message_id, reply_markup=kb, parse_mode="HTML")
    except Exception:
        dele(c.message.chat.id, c.message.message_id)
        bot.send_message(c.message.chat.id, text, reply_markup=kb, parse_mode="HTML")

def safe_send(uid, text):
    try: bot.send_message(uid, text, parse_mode="HTML")
    except Exception: pass

def notify_admins(text, kb=None, photo=None):
    for a in ADMINS:
        try:
            if photo: bot.send_photo(a, photo, caption=text[:1000], reply_markup=kb, parse_mode="HTML")
            else: bot.send_message(a, text, reply_markup=kb, parse_mode="HTML")
        except Exception: pass

def broadcast(m, lang):
    n = 0
    for (uid,) in q("SELECT id FROM users WHERE lang=?", (lang,)):
        try: bot.copy_message(uid, m.chat.id, m.message_id); n += 1
        except Exception: pass
        time.sleep(0.05)
    return n

def send_cats(chat, uid):
    lang = get_lang(uid)
    cats = q("SELECT id, name, name_en FROM categories")
    if not cats:
        return bot.send_message(chat, "Каталог пуст 🙈" if lang == 'ru' else "Catalog is empty 🙈", reply_markup=ikb([[(tr(uid, 'back_btn'), "menu_back")]]))
    rows = []
    for i, n_ru, n_en in cats:
        name = n_ru if lang == 'ru' else (n_en or n_ru)
        rows.append([(name, f"cat:{i}")])
    rows.append([(tr(uid, 'back_btn'), "menu_back")])
    bot.send_message(chat, "🛍 <b>Каталог</b>\nВыбери категорию:" if lang == 'ru' else "🛍 <b>Catalog</b>\nChoose category:", parse_mode="HTML", reply_markup=ikb(rows))

def cart_data(uid):
    rows = q("SELECT c.product_id,c.size,c.qty,p.name,p.name_en,p.price FROM cart c JOIN products p ON p.id=c.product_id WHERE c.user_id=?", (uid,))
    sub = sum(r[2] * r[5] for r in rows)
    u = q("SELECT promo,ref_by,ref_bonus FROM users WHERE id=?", (uid,))
    code, ref_by, bonus = u[0] if u else (None, None, 0)
    bonus = bonus or 0
    pct, label, kind = 0, None, None
    if code:
        p = q("SELECT percent,uses FROM promos WHERE code=?", (code,))
        if p and p[0][1] != 0: pct, label, kind = p[0][0], f"Промокод {code}", "promo"
    if rows and sub <= REF_MAX:
        rp = 0
        if bonus > 0: rp, rl, rk = REF_OWNER, "Бонус за друга", "owner"
        elif ref_by and not q("SELECT 1 FROM orders WHERE user_id=? AND preorder=0 AND status!='cancel'", (uid,)):
            rp, rl, rk = REF_FRIEND, "Скидка по приглашению", "friend"
        if rp > pct: pct, label, kind = rp, rl, rk
    disc = sub * pct // 100
    return dict(rows=rows, sub=sub, pct=pct, disc=disc, total=sub - disc, code=code if kind == "promo" else None, label=label, kind=kind)

def cart_view(uid):
    lang = get_lang(uid)
    d = cart_data(uid)
    if not d["rows"]:
        return "🛒 Корзина пуста" if lang == 'ru' else "🛒 Cart is empty", ikb([[(tr(uid, 'cat_btn'), "menu_cat")], [(tr(uid, 'back_btn'), "menu_back")]])

    lines = []
    for _, s, qty, n_ru, n_en, pr in d["rows"]:
        name = n_ru if lang == 'ru' else (n_en or n_ru)
        lines.append(f"• {name} ({s}) ×{qty} = {qty * pr} ₽")

    text = ("🛒 <b>Твоя корзина:</b>\n\n" if lang == 'ru' else "🛒 <b>Your Cart:</b>\n\n") + "\n".join(lines) + f"\n\n{'Сумма' if lang == 'ru' else 'Subtotal'}: {d['sub']} ₽"
    if d["disc"]: text += f"\n{d['label']} (-{d['pct']}%): -{d['disc']} ₽"
    text += f"\n💰 <b>{'Итого' if lang == 'ru' else 'Total'}: {d['total']} ₽</b>"

    rows = []
    for pid, s, qty, n_ru, n_en, pr in d["rows"]:
        name = n_ru if lang == 'ru' else (n_en or n_ru)
        rows.append([("➖", f"q:{pid}:{s}:-1"), (f"{name[:14]} {s} ×{qty}", "noop"), ("➕", f"q:{pid}:{s}:1"), ("❌", f"q:{pid}:{s}:0")])

    rows.append([("🎟 Промокод" if lang == 'ru' else "🎟 Promo", "promo"), ("🗑 Очистить" if lang == 'ru' else "🗑 Clear", "clear")])
    rows.append([("✅ Оформить заказ" if lang == 'ru' else "✅ Checkout", "checkout")])
    rows.append([(tr(uid, 'back_btn'), "menu_back")])
    return text, ikb(rows)

def order_card(oid):
    row = q("""SELECT id,user_id,items,total,discount,promo,name,phone,address,status,preorder,
                      payment_proof,proof_type,manager_price,track,client_ok
               FROM orders WHERE id=?""", (oid,))
    if not row:
        return "Заказ не найден", None
    (oid, uid, items, total, disc, promo, name, phone, addr, st, pre,
     proof, ptype, mprice, track, client_ok) = row[0]
    u = q("SELECT username FROM users WHERE id=?", (uid,))
    un = f"@{u[0][0]}" if u and u[0][0] else "—"
    lang = get_lang(uid)
    head = f"{'🧵 ПОД ЗАКАЗ' if pre else '🆕 ЗАКАЗ'} #{oid} — {STAT[st]}"
    text = f"{head}\n👤 {name} ({un}, id {uid})\n\n{items}"
    if not pre:
        text += f"\n\nСкидка: {disc} ₽ ({promo or '—'})\n💰 Итого: {total} ₽"
    if mprice:
        text += f"\n💵 Цена от менеджера: <b>{mprice} ₽</b>"
        if client_ok == 1:
            text += " ✅ клиент согласился"
        elif client_ok == -1:
            text += " ❌ клиент отказался"
    if track:
        text += f"\n🚚 Трек: <code>{track}</code>"
    if proof:
        text += "\n\n📎 Чек об оплате прикреплён"
    kb_rows = [
        [("✅ Подтвердить", f"st:{oid}:conf"), ("💳 Оплачен", f"st:{oid}:paid")],
        [("🚚 Отправлен", f"st:{oid}:ship"), ("📦 Выполнен", f"st:{oid}:done")],
        [("❌ Отменить", f"st:{oid}:cancel"), ("💬 Написать", f"reply:{uid}")]
    ]
    kb_rows.append([("💵 Цена", f"set_price:{oid}"), ("💳 Реквизиты", f"send_req:{oid}"), ("🚚 Трек", f"set_track:{oid}")])
    if proof:
        kb_rows.append([("📎 Посмотреть чек", f"view_proof:{oid}")])
    kb_rows.append([("🚫 В ЧС", f"ban:{uid}")])
    return text, ikb(kb_rows)

def finish_checkout(uid, chat, name):
    lang = get_lang(uid)
    d = cart_data(uid)
    if not d["rows"]: return bot.send_message(chat, "Корзина пуста" if lang == 'ru' else "Cart empty", reply_markup=ikb([[(tr(uid, 'back_btn'), "menu_back")]]))
    items = "\n".join(f"• {n_ru if lang=='ru' else (n_en or n_ru)} ({s}) ×{qty} = {qty * pr} ₽" for _, s, qty, n_ru, n_en, pr in d["rows"])
    oid = qi("INSERT INTO orders(user_id,items,total,discount,promo,name,phone,address,status,preorder,ts) VALUES(?,?,?,?,?,?,'—','—','new',0,?)", (uid, items, d["total"], d["disc"], d["label"], name, int(time.time())))
    if d["kind"] == "promo": q("UPDATE promos SET uses=uses-1 WHERE code=? AND uses>0", (d["code"],))
    elif d["kind"] == "owner": q("UPDATE users SET ref_bonus=ref_bonus-1 WHERE id=? AND ref_bonus>0", (uid,))
    q("DELETE FROM cart WHERE user_id=?", (uid,))
    q("UPDATE users SET promo=NULL WHERE id=?", (uid,))
    bot.send_message(chat, f"✅ Заказ #{oid} оформлен!" if lang == 'ru' else f"✅ Order #{oid} placed!", reply_markup=ikb([[(tr(uid, 'back_btn'), "menu_back")]]))
    t, kb = order_card(oid); notify_admins(t, kb)

# ====================== ГЛАВНОЕ МЕНЮ (кнопки внизу) ======================
def main_kb(uid):
    kb = T.ReplyKeyboardMarkup(resize_keyboard=True, row_width=2)
    B = lambda k: T.KeyboardButton(tr(uid, k))
    kb.row(B('cat_btn'), B('cart_btn'))
    kb.row(B('pre_btn'), B('prof_btn'))
    kb.row(B('fav_btn'), B('search_btn'))
    kb.row(B('rev_btn'), B('news_btn'))
    kb.row(B('ref_btn'), B('job_btn'))
    kb.row(B('terms_doc_btn'), B('sup_btn'))
    if uid in ADMINS: kb.row(B('adm_btn'))
    return kb

def show_main_menu(chat, uid):
    bot.send_message(chat, tr(uid, 'main_menu'), reply_markup=main_kb(uid), parse_mode="HTML")

# ====================== РАЗДЕЛЫ ======================
def back_kb(uid): return ikb([[(tr(uid, 'back_btn'), "menu_back")]])

def open_cat(chat, uid): send_cats(chat, uid)

def open_cart(chat, uid):
    tx, kb = cart_view(uid)
    bot.send_message(chat, tx, reply_markup=kb, parse_mode="HTML")

def open_pre(chat, uid):
    lang = get_lang(uid)
    S[uid] = {"s": "pre_photo"}
    if lang == 'ru':
        text = ("🧵 <b>Заказ под заказ</b>\n━━━━━━━━━━━━━━\n"
                "1️⃣ Отправьте фото товара\n2️⃣ Напишите название\n"
                "3️⃣ Укажите размер (желательно рост и вес)\n4️⃣ Укажите бюджет в ₽\n"
                "5️⃣ Подтвердите заявку\n6️⃣ С вами свяжутся\n━━━━━━━━━━━━━━\n"
                "📸 <b>Шаг 1.</b> Отправьте фото товара\n\n/cancel — отмена")
    else:
        text = ("🧵 <b>Custom order</b>\n━━━━━━━━━━━━━━\n"
                "1️⃣ Send a photo of the item\n2️⃣ Write the name\n"
                "3️⃣ Your size (height and weight preferred)\n4️⃣ Your budget in ₽\n"
                "5️⃣ Confirm the request\n6️⃣ We will contact you\n━━━━━━━━━━━━━━\n"
                "📸 <b>Step 1.</b> Send a photo of the item\n\n/cancel — cancel")
    bot.send_message(chat, text, parse_mode="HTML", reply_markup=back_kb(uid))

def open_prof(chat, uid):
    lang = get_lang(uid)
    u = q("SELECT name,promo,ref_bonus FROM users WHERE id=?", (uid,))
    orders = q("SELECT id,total,status,preorder,payment_proof,items FROM orders WHERE user_id=? ORDER BY id DESC LIMIT 10", (uid,))
    text = f"👤 <b>{'Профиль' if lang=='ru' else 'Profile'}</b>\n"
    text += f"{'Имя' if lang=='ru' else 'Name'}: {u[0][0]}\n"
    text += f"ID: <code>{uid}</code>\n"
    if u[0][1]: text += f"{'Промокод' if lang=='ru' else 'Promo'}: {u[0][1]}\n"
    if u[0][2]: text += f"{'Бонусов' if lang=='ru' else 'Bonuses'}: {u[0][2]}\n"
    text += f"\n📦 <b>{'Заказы' if lang=='ru' else 'Orders'}:</b>\n"
    if not orders:
        text += "пока нет" if lang=='ru' else "none"
        bot.send_message(chat, text, parse_mode="HTML", reply_markup=back_kb(uid))
        return
    lines = []
    kb_rows = []
    for i, tt, s, p, proof, items in orders:
        status = get_stat(uid, s)
        line = f"#{i} — {'под заказ' if p else str(tt) + ' ₽'} — {status}"
        if proof: line += " 📎"
        lines.append(line)
        row_btns = []
        if s in ("conf", "paid") and not proof:
            row_btns.append((f"📎 Чек #{i}", f"send_proof:{i}"))
        if s in ("done", "ship") and not p:
            row_btns.append((f"🔄 Повторить #{i}", f"reorder:{i}"))
        row_btns.append((f"💬 По заказу #{i}", f"ask_order:{i}"))
        if row_btns:
            kb_rows.append(row_btns)
    text += "\n".join(lines)
    kb_rows.append([(tr(uid, 'back_btn'), "menu_back")])
    bot.send_message(chat, text, parse_mode="HTML", reply_markup=ikb(kb_rows))

def open_news(chat, uid):
    lang = get_lang(uid)
    news = q("SELECT text, text_en, photo FROM news ORDER BY id DESC LIMIT 5")
    if not news:
        bot.send_message(chat, "Новостей пока нет" if lang=='ru' else "No news yet", reply_markup=back_kb(uid))
    else:
        for tx_ru, tx_en, ph in reversed(news):
            tx = tx_ru if lang == 'ru' else (tx_en or tx_ru)
            if ph: bot.send_photo(chat, ph, caption=tx[:1000])
            else: bot.send_message(chat, tx)
        bot.send_message(chat, "Конец" if lang=='ru' else "End", reply_markup=back_kb(uid))

def open_docs(chat, uid):
    lang = get_lang(uid)
    bot.send_message(chat, "📜 Документы:" if lang=='ru' else "📜 Documents:", reply_markup=ikb([
        [("📦 Условия" if lang=='ru' else "📦 Terms", "doc:terms")],
        [("📄 Соглашение" if lang=='ru' else "📄 Agreement", "doc:agreement")],
        [("🔒 Политика" if lang=='ru' else "🔒 Privacy", "doc:privacy")],
        [(tr(uid, 'back_btn'), "menu_back")]
    ]))

def open_ref(chat, uid):
    lang = get_lang(uid)
    n = q("SELECT COUNT(*) FROM users WHERE ref_by=?", (uid,))[0][0]
    b = q("SELECT COALESCE(ref_bonus,0) FROM users WHERE id=?", (uid,))[0][0]
    text = f"🎁 Ссылка:\nhttps://t.me/{bot_username()}?start=ref_{uid}\n\nДруг: {REF_FRIEND}%, Ты: {REF_OWNER}% (до {REF_MAX} ₽)\nПриглашено: {n}\nБонусов: {b}" if lang=='ru' else f"🎁 Link:\nhttps://t.me/{bot_username()}?start=ref_{uid}\n\nFriend: {REF_FRIEND}%, You: {REF_OWNER}% (up to {REF_MAX} ₽)\nInvited: {n}\nBonuses: {b}"
    bot.send_message(chat, text, reply_markup=back_kb(uid))

def open_sup(chat, uid):
    S[uid] = {"s": "sup"}
    lang = get_lang(uid)
    bot.send_message(chat,
        "🆘 <b>Поддержка</b>\n\nНапишите ваш вопрос — менеджер ответит в ближайшее время.\n\n/cancel — отмена" if lang=='ru' else
        "🆘 <b>Support</b>\n\nWrite your question — manager will reply soon.\n\n/cancel — cancel",
        parse_mode="HTML", reply_markup=back_kb(uid))

def open_fav(chat, uid):
    lang = get_lang(uid)
    rows = q("""SELECT p.id, p.name, p.name_en, p.price, p.photo
                FROM favorites f JOIN products p ON p.id = f.product_id
                WHERE f.user_id=?""", (uid,))
    if not rows:
        bot.send_message(chat, "❤️ Избранное пусто" if lang=='ru' else "❤️ Favorites empty", reply_markup=back_kb(uid))
        return
    bot.send_message(chat, "❤️ <b>Избранное</b>" if lang=='ru' else "❤️ <b>Favorites</b>", parse_mode="HTML")
    for pid, n_ru, n_en, price, ph in rows:
        name = n_ru if lang=='ru' else (n_en or n_ru)
        text = f"<b>{name}</b>\n💰 {price} ₽"
        kb = ikb([[("🛒 Открыть", f"prod:{pid}"), ("💔 Убрать", f"unfav:{pid}")]])
        if ph:
            bot.send_photo(chat, ph, caption=text, parse_mode="HTML", reply_markup=kb)
        else:
            bot.send_message(chat, text, parse_mode="HTML", reply_markup=kb)
    bot.send_message(chat, "—", reply_markup=back_kb(uid))

def open_search(chat, uid):
    S[uid] = {"s": "search"}
    lang = get_lang(uid)
    bot.send_message(chat, "🔍 Напишите название товара (или часть):\n\n/cancel — отмена" if lang=='ru' else "🔍 Write product name (or part of it):\n\n/cancel — cancel", reply_markup=back_kb(uid))

def open_adm(chat, uid):
    if uid in ADMINS: admin_menu(chat)

def show_reviews(chat, uid):
    lang = get_lang(uid)
    cnt, avg = q("SELECT COUNT(*), AVG(rating) FROM reviews WHERE status='show'")[0]
    revs = q("SELECT rating,text,name,reply,photo FROM reviews WHERE status='show' ORDER BY id DESC LIMIT 5")
    head = f"⭐ <b>Отзывы {SHOP}</b>\n" if lang=='ru' else f"⭐ <b>Reviews {SHOP}</b>\n"
    head += (f"Средняя: {avg:.1f}/5 ({cnt})" if cnt else "Пусто.") if lang=='ru' else (f"Average: {avg:.1f}/5 ({cnt})" if cnt else "Empty.")
    bot.send_message(chat, head, parse_mode="HTML")
    for r, tx, n, rep_, ph in reversed(revs):
        text = f"{'⭐' * r} {n}\n{tx}" + (f"\n\n💬 {rep_}" if rep_ else "")
        if ph: bot.send_photo(chat, ph, caption=text[:1000])
        else: bot.send_message(chat, text)
    pend = q("SELECT id FROM orders WHERE user_id=? AND status='done' AND id NOT IN (SELECT order_id FROM reviews)", (uid,))
    if pend: bot.send_message(chat, "У тебя есть заказ без отзыва 👇" if lang=='ru' else "You have an order without a review 👇", reply_markup=ikb([[("✍️ Оставить отзыв" if lang=='ru' else "✍️ Leave a review", f"rvs:{pend[0][0]}")], [(tr(uid, 'back_btn'), "menu_back")]]))
    else: bot.send_message(chat, "Оставить отзыв можно после получения заказа." if lang=='ru' else "You can leave a review after receiving the order.", reply_markup=back_kb(uid))

def job_start(chat, uid):
    lang = get_lang(uid)
    if setting("hiring") != "1": return bot.send_message(chat, "💼 Набор закрыт." if lang=='ru' else "💼 Recruitment closed.", reply_markup=back_kb(uid))
    if q("SELECT 1 FROM apps WHERE user_id=? AND status='new'", (uid,)): return bot.send_message(chat, "Заявка на рассмотрении ⏳" if lang=='ru' else "Application under review ⏳", reply_markup=back_kb(uid))
    S[uid] = {"s": "job"}
    bot.send_message(chat, "💼 <b>Заявка на менеджера</b>\n\nПочему мы должны принять именно тебя? (одним сообщением). /cancel — отмена" if lang=='ru' else "💼 <b>Manager Application</b>\n\nWhy should we hire you? (one message). /cancel — cancel", parse_mode="HTML", reply_markup=back_kb(uid))

# Привязка кнопок: и нижних (текст), и инлайн (callback)
ACTIONS = {
    'cat': open_cat, 'cart': open_cart, 'pre': open_pre, 'prof': open_prof,
    'rev': show_reviews, 'news': open_news, 'ref': open_ref, 'job': job_start,
    'terms': open_docs, 'sup': open_sup, 'adm': open_adm,
    'fav': open_fav, 'search': open_search,
}
BTN_KEYS = {'cat_btn': 'cat', 'cart_btn': 'cart', 'pre_btn': 'pre', 'prof_btn': 'prof', 'rev_btn': 'rev',
            'news_btn': 'news', 'ref_btn': 'ref', 'job_btn': 'job', 'terms_doc_btn': 'terms', 'sup_btn': 'sup', 'adm_btn': 'adm',
            'fav_btn': 'fav', 'search_btn': 'search'}

def norm(s):
    return re.sub(r'^[^\w]+', '', s or '').strip().lower().replace('\ufe0f', '')

MENU_MAP = {}
for _lg in LANG.values():
    for _k, _a in BTN_KEYS.items():
        MENU_MAP[norm(_lg[_k])] = _a
# запасные названия (старые кнопки)
MENU_MAP.update({norm("Каталог одежды"): 'cat', norm("Условия и правила"): 'terms', norm("Terms & Conditions"): 'terms'})

def admin_kb():
    hire = "🟢 Набор открыт" if setting("hiring") == "1" else "🔴 Набор закрыт"
    maint = "🛠 Вкл. Техработы" if setting("maintenance") == "1" else "🛠 Выкл. Техработы"
    return ikb([
        [("📦 Заказы", "adm:orders"), ("📊 Статистика", "adm:stats")],
        [("👥 Пользователи", "adm:users"), ("💼 Заявки", "adm:apps")],
        [("➕ Категория", "adm:addcat"), ("➕ Товар", "adm:addprod")],
        [("🗑 Товар", "adm:delprod"), ("🗑 Категория", "adm:delcat")],
        [("➕ Промокод", "adm:addpromo"), ("🎟 Промокоды", "adm:promos")],
        [("📰 Новость", "adm:news"), ("📢 Рассылка", "adm:bc")],
        [("⭐ Отзывы", "adm:reviews")],
        [(hire, "adm:hiring")], [(maint, "adm:maint")],
        [("📜 Тексты", "adm:txts"), ("💾 Бэкап БД", "adm:backup")],
        [("🔙 В меню", "menu_back")]
    ])

def admin_menu(chat): bot.send_message(chat, "⚙️ <b>Админ-панель</b>", parse_mode="HTML", reply_markup=admin_kb())

def ask_lang(chat, uid):
    bot.send_message(chat, tr(uid, 'choose_lang'), reply_markup=ikb([[("🇷🇺 Русский", "set_lang_ru"), ("🇬🇧 English", "set_lang_en")]]))

@bot.message_handler(commands=["start"])
def start(m):
    uid = m.from_user.id
    S.pop(uid, None)
    if setting("maintenance") == "1" and uid not in ADMINS:
        return bot.send_message(m.chat.id, tr(uid, 'maint_text'), parse_mode="HTML")

    agreed = q("SELECT 1 FROM agreements WHERE user_id=?", (uid,))
    if not agreed:
        return ask_lang(m.chat.id, uid)

    known = q("SELECT 1 FROM users WHERE id=?", (uid,))
    reg(m)
    p = (m.text or "").split()
    if not known and len(p) > 1 and p[1].startswith("ref_") and p[1][4:].isdigit():
        rid = int(p[1][4:])
        if rid != uid and q("SELECT 1 FROM users WHERE id=?", (rid,)):
            q("UPDATE users SET ref_by=? WHERE id=?", (rid, uid))
            safe_send(rid, f"🎁 Друг пришёл по ссылке!")
    show_main_menu(m.chat.id, uid)

@bot.callback_query_handler(func=lambda c: c.data.startswith("set_lang_"))
def set_language(c):
    uid, chat = c.from_user.id, c.message.chat.id
    lang = c.data.split("_")[2]
    q("INSERT OR IGNORE INTO users(id, lang) VALUES(?,?)", (uid, lang))
    q("UPDATE users SET lang=? WHERE id=?", (lang, uid))
    try: bot.answer_callback_query(c.id)
    except Exception: pass
    # После выбора языка — капча
    dele(chat, c.message.message_id)
    send_captcha(chat, uid)

@bot.callback_query_handler(func=lambda c: c.data.startswith("onboard_") or c.data.startswith("menu_"))
def handle_menu_clicks(c):
    uid, chat, action = c.from_user.id, c.message.chat.id, c.data
    try: bot.answer_callback_query(c.id)
    except Exception: pass

    if action == "onboard_terms":
        lang = get_lang(uid)
        text = setting(f"terms_{lang}") + "\n\n" + setting(f"agreement_{lang}") + "\n\n" + setting(f"privacy_{lang}")
        swap(c, text, ikb([[(tr(uid, 'back_btn'), "onboard_back")]]))
    elif action == "onboard_back":
        swap(c, tr(uid, 'welcome'), ikb([[("📄 Условия" if get_lang(uid)=='ru' else "📄 Terms", "onboard_terms")], [("✅ Согласен" if get_lang(uid)=='ru' else "✅ I agree", "onboard_accept")]]))
    elif action == "onboard_accept":
        q("INSERT OR IGNORE INTO agreements(user_id) VALUES(?)", (uid,))
        reg(c)
        # Приветственный промокод (если есть)
        welcome = setting("welcome_promo")
        if welcome:
            p = q("SELECT percent,uses FROM promos WHERE code=?", (welcome,))
            if p and p[0][1] != 0:
                q("UPDATE users SET promo=? WHERE id=?", (welcome, uid))
                swap(c, f"✅ Вы согласились с правилами.\n\n🎁 Вам активирован промокод <b>{welcome}</b> (-{p[0][0]}%)" if get_lang(uid)=='ru' else f"✅ You agreed.\n\n🎁 Promo <b>{welcome}</b> (-{p[0][0]}%) activated", parse_mode="HTML")
            else:
                swap(c, "✅ Вы согласились с правилами." if get_lang(uid)=='ru' else "✅ You agreed to the rules.")
        else:
            swap(c, "✅ Вы согласились с правилами." if get_lang(uid)=='ru' else "✅ You agreed to the rules.")
        show_main_menu(chat, uid)
    elif action == "menu_back":
        S.pop(uid, None)
        dele(chat, c.message.message_id)
        show_main_menu(chat, uid)
    else:
        key = action[5:]
        fn = ACTIONS.get(key)
        if fn:
            if key == 'adm' and uid not in ADMINS: return
            dele(chat, c.message.message_id)
            fn(chat, uid)

def handle_state(m, st):
    uid, cid, t, s = m.from_user.id, m.chat.id, txt(m), st["s"]
    photo = m.photo[-1].file_id if m.photo else None
    doc = m.document.file_id if m.document else None
    lang = get_lang(uid)
    def done(msg):
        S.pop(uid, None); bot.send_message(cid, msg, reply_markup=back_kb(uid))

    # ---------- КАПЧА ----------
    if s == "captcha":
        if not t.isdigit():
            bot.send_message(cid, "Напишите только число 🔢" if lang == 'ru' else "Write only a number 🔢")
            return
        ans = int(t)
        if ans == st["ans"]:
            S.pop(uid, None)
            # Капча пройдена → показываем условия
            bot.send_message(cid, tr(uid, 'welcome'), reply_markup=ikb([
                [("📄 Условия" if lang == 'ru' else "📄 Terms", "onboard_terms")],
                [("✅ Согласен" if lang == 'ru' else "✅ I agree", "onboard_accept")]
            ]), parse_mode="HTML")
        else:
            st["tries"] = st.get("tries", 0) + 1
            if st["tries"] >= 4:
                S.pop(uid, None)
                bot.send_message(cid, "Слишком много попыток. Нажмите /start заново." if lang == 'ru' else "Too many attempts. Press /start again.")
            else:
                qtext, new_ans = make_captcha()
                st["ans"] = new_ans
                bot.send_message(cid, f"❌ Неверно. Попробуйте ещё раз.\n\nСколько будет: <b>{qtext}</b> ?" if lang == 'ru' else f"❌ Wrong. Try again.\n\nWhat is: <b>{qtext}</b> ?", parse_mode="HTML")
        return

    # ---------- ОТПРАВКА ЧЕКА ----------
    elif s == "send_proof":
        oid = st.get("oid")
        if not oid:
            return done("Ошибка" if lang == 'ru' else "Error")
        file_id = None
        ptype = None
        if photo:
            file_id = photo
            ptype = "photo"
        elif doc:
            # Разрешаем PDF и обычные документы
            file_id = doc
            ptype = "document"
        else:
            bot.send_message(cid, "Пришлите <b>фото</b> или <b>PDF</b> чека." if lang == 'ru' else "Send a <b>photo</b> or <b>PDF</b> of the check.", parse_mode="HTML")
            return
        q("UPDATE orders SET payment_proof=?, proof_type=? WHERE id=? AND user_id=?", (file_id, ptype, oid, uid))
        S.pop(uid, None)
        bot.send_message(cid, f"✅ Чек по заказу #{oid} принят. Спасибо!" if lang == 'ru' else f"✅ Check for order #{oid} received. Thank you!", reply_markup=back_kb(uid))
        # Уведомляем админов
        notify_admins(f"📎 Клиент прислал чек по заказу #{oid}", ikb([[("📎 Посмотреть", f"view_proof:{oid}"), ("📦 Заказ", f"st:{oid}:conf")]]), photo if ptype == "photo" else None)
        if ptype == "document":
            for a in ADMINS:
                try:
                    bot.send_document(a, file_id, caption=f"📎 Чек по заказу #{oid}")
                except Exception:
                    pass
        return

    # ---------- ПОИСК ----------
    elif s == "search":
        if len(t) < 2:
            return bot.send_message(cid, "Напишите хотя бы 2 буквы" if lang=='ru' else "Write at least 2 letters")
        like = f"%{t}%"
        rows = q("SELECT id, name, name_en, price FROM products WHERE name LIKE ? OR name_en LIKE ? LIMIT 15", (like, like))
        S.pop(uid, None)
        if not rows:
            bot.send_message(cid, "Ничего не найдено 🙈" if lang=='ru' else "Nothing found 🙈", reply_markup=back_kb(uid))
            return
        kb_rows = []
        for pid, n_ru, n_en, price in rows:
            name = n_ru if lang=='ru' else (n_en or n_ru)
            kb_rows.append([(f"{name} — {price} ₽", f"prod:{pid}")])
        kb_rows.append([(tr(uid, 'back_btn'), "menu_back")])
        bot.send_message(cid, f"🔍 Найдено: {len(rows)}" if lang=='ru' else f"🔍 Found: {len(rows)}", reply_markup=ikb(kb_rows))
        return

    # ---------- МЕНЕДЖЕР: ЦЕНА ----------
    elif s == "set_price" and uid in ADMINS:
        digits = re.sub(r'\D', '', t)
        if not digits:
            return bot.send_message(cid, "Напишите сумму цифрами, например 4500")
        price = int(digits)
        oid = st["oid"]
        q("UPDATE orders SET manager_price=?, client_ok=0 WHERE id=?", (price, oid))
        S.pop(uid, None)
        bot.send_message(cid, f"✅ Цена {price} ₽ установлена для заказа #{oid}")
        # Отправляем клиенту предложение
        r = q("SELECT user_id FROM orders WHERE id=?", (oid,))
        if r:
            cu = r[0][0]
            try:
                bot.send_message(cu,
                    f"💵 По заказу #{oid} менеджер предложил цену: <b>{price} ₽</b>\n\nСогласны?",
                    parse_mode="HTML",
                    reply_markup=ikb([
                        [("✅ Согласен", f"price_ok:{oid}"), ("❌ Отказаться", f"price_no:{oid}")]
                    ]))
            except Exception:
                pass
        return

    # ---------- РЕКВИЗИТЫ ----------
    elif s == "send_req" and uid in ADMINS:
        oid = st["oid"]
        r = q("SELECT user_id FROM orders WHERE id=?", (oid,))
        S.pop(uid, None)
        if r:
            cu = r[0][0]
            try:
                bot.send_message(cu, f"💳 <b>Реквизиты для оплаты заказа #{oid}</b>\n\n{t}\n\nПосле оплаты отправьте чек в Профиле.", parse_mode="HTML")
                bot.send_message(cid, f"✅ Реквизиты отправлены клиенту по заказу #{oid}")
            except Exception:
                bot.send_message(cid, "Не удалось отправить")
        return

    # ---------- МЕНЕДЖЕР: ТРЕК ----------
    elif s == "set_track" and uid in ADMINS:
        track = t.strip()
        if len(track) < 4:
            return bot.send_message(cid, "Введите трек-номер")
        oid = st["oid"]
        q("UPDATE orders SET track=? WHERE id=?", (track, oid))
        S.pop(uid, None)
        bot.send_message(cid, f"✅ Трек {track} сохранён для заказа #{oid}")
        r = q("SELECT user_id FROM orders WHERE id=?", (oid,))
        if r:
            cu = r[0][0]
            safe_send(cu, f"🚚 По заказу #{oid} трек-номер:\n<code>{track}</code>")
        return

    if s == "promo":
        code = t.upper()
        p = q("SELECT percent,uses FROM promos WHERE code=?", (code,))
        if not p or p[0][1] == 0: return done("❌ Промокод не найден" if lang=='ru' else "❌ Promo not found")
        q("UPDATE users SET promo=? WHERE id=?", (code, uid))
        bot.send_message(cid, f"✅ Промокод: -{p[0][0]}%" if lang=='ru' else f"✅ Promo: -{p[0][0]}%")
        tx, kb = cart_view(uid); bot.send_message(cid, tx, reply_markup=kb, parse_mode="HTML")
        S.pop(uid, None)

    # ---------- ЗАКАЗ ПОД ЗАКАЗ: пошагово ----------
    elif s == "pre_photo":
        if photo:
            st.update(s="pre_name", photo=photo)
            bot.send_message(cid, "✅ Фото получено!\n\n✏️ <b>Шаг 2.</b> Напишите название товара" if lang=='ru' else "✅ Photo received!\n\n✏️ <b>Step 2.</b> Write the item name", parse_mode="HTML")
        else:
            bot.send_message(cid, "📸 Пожалуйста, отправьте <b>фото</b> товара." if lang=='ru' else "📸 Please send a <b>photo</b> of the item.", parse_mode="HTML")
    elif s == "pre_name":
        if len(t) < 2: return bot.send_message(cid, "Напишите название текстом ✏️" if lang=='ru' else "Please write the name ✏️")
        st.update(s="pre_size", name=t)
        bot.send_message(cid, "📏 <b>Шаг 3.</b> Укажите размер (желательно рост и вес)\n\nНапример: <i>M, рост 175, вес 70</i>" if lang=='ru' else "📏 <b>Step 3.</b> Your size (height and weight preferred)\n\nExample: <i>M, 175 cm, 70 kg</i>", parse_mode="HTML")
    elif s == "pre_size":
        if len(t) < 1: return bot.send_message(cid, "Укажите размер 📏" if lang=='ru' else "Please enter size 📏")
        st.update(s="pre_budget", size=t)
        bot.send_message(cid, "💰 <b>Шаг 4.</b> Укажите бюджет в рублях (₽)\n\nНапример: <i>5000</i>" if lang=='ru' else "💰 <b>Step 4.</b> Your budget in rubles (₽)\n\nExample: <i>5000</i>", parse_mode="HTML")
    elif s == "pre_budget":
        digits = re.sub(r'\D', '', t)
        if not digits or len(digits) > 7: return bot.send_message(cid, "Напишите сумму цифрами, например 5000 💰" if lang=='ru' else "Write the amount in digits, e.g. 5000 💰")
        budget = int(digits)
        st.update(s="pre_ok", budget=budget)
        if lang == 'ru':
            text = f"📋 <b>Шаг 5. Проверьте заявку</b>\n━━━━━━━━━━━━━━\n🏷 Название: {st['name']}\n📏 Размер/рост/вес: {st['size']}\n💰 Бюджет: {budget} ₽\n━━━━━━━━━━━━━━\nВсё верно?"
            kb = ikb([[("✅ Подтвердить", "pre_ok"), ("❌ Отмена", "pre_no")]])
        else:
            text = f"📋 <b>Step 5. Check your request</b>\n━━━━━━━━━━━━━━\n🏷 Name: {st['name']}\n📏 Size/height/weight: {st['size']}\n💰 Budget: {budget} ₽\n━━━━━━━━━━━━━━\nIs everything correct?"
            kb = ikb([[("✅ Confirm", "pre_ok"), ("❌ Cancel", "pre_no")]])
        if st.get("photo"): bot.send_photo(cid, st["photo"], caption=text, parse_mode="HTML", reply_markup=kb)
        else: bot.send_message(cid, text, parse_mode="HTML", reply_markup=kb)
    elif s == "pre_ok":
        bot.send_message(cid, "Нажмите «Подтвердить» или «Отмена» 👆" if lang=='ru' else "Press Confirm or Cancel 👆")
    # ------------------------------------------------
    elif s == "sup":
        u = m.from_user; un = f"@{u.username}" if u.username else "—"
        order_ref = st.get("order_ref")
        extra = f"\n📦 По заказу #{order_ref}" if order_ref else ""
        notify_admins(
            f"🆘 <b>Сообщение от клиента</b>\n👤 {u.first_name} ({un})\nID: <code>{uid}</code>{extra}\n\n{t}",
            ikb([[("💬 Ответить", f"reply:{uid}")]]), photo
        )
        bot.send_message(cid, "✅ Сообщение отправлено менеджеру.\nОн ответит вам сюда же." if lang=='ru' else "✅ Sent to manager.", reply_markup=back_kb(uid))
        S.pop(uid, None)
    elif s == "job":
        if len(t) < 10: return bot.send_message(cid, "Напиши подробнее 🙏" if lang=='ru' else "Write more details 🙏")
        u = m.from_user; un = f"@{u.username}" if u.username else "—"
        aid = qi("INSERT INTO apps(user_id,name,username,text,status,ts) VALUES(?,?,?,?,'new',?)", (uid, u.first_name, un, t, int(time.time())))
        done("✅ Заявка отправлена!" if lang=='ru' else "✅ Application sent!")
        notify_admins(f"💼 Заявка #{aid} от {u.first_name} ({un}, id {uid})\n\n{t}", ikb([[("✅ Принять", f"ap:{aid}:ok"), ("❌ Отклонить", f"ap:{aid}:no")]]))
    elif s == "rv_text":
        if q("SELECT 1 FROM reviews WHERE order_id=?", (st["order"],)): return done("Отзыв уже есть" if lang=='ru' else "Review already exists")
        body = "" if t == "-" else t
        rid = qi("INSERT INTO reviews(user_id,order_id,rating,text,name,status,reply,ts,photo) VALUES(?,?,?,?,?,'show','',?,?)", (uid, st["order"], st["rating"], body, m.from_user.first_name, int(time.time()), photo))
        done("Спасибо за отзыв! 💛" if lang=='ru' else "Thanks for the review! 💛")
        notify_admins(f"⭐ Отзыв #{rid}: {st['rating']}/5 от {m.from_user.first_name}\n{body}", ikb([[("👁 Скрыть", f"rvh:{rid}"), ("🗑", f"rvd:{rid}")], [("💬 Ответить", f"rvr:{rid}")]]), photo)
    elif uid not in ADMINS: S.pop(uid, None)
    elif s == "reply":
        try:
            # Менеджер отвечает клиенту
            if photo:
                bot.send_photo(st["to"], photo, caption=f"💬 <b>{SHOP}</b>:\n{t}", parse_mode="HTML")
            else:
                bot.send_message(st["to"], f"💬 <b>{SHOP}</b>:\n{t}", parse_mode="HTML",
                    reply_markup=ikb([[("💬 Ответить", "menu_sup")]]))
            done("✅ Ответ отправлен клиенту")
        except Exception:
            done("Не удалось отправить")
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
        n = broadcast(m, 'ru') + broadcast(m, 'en'); done(f"✅ Разослано ({n} чел.)")
    elif s == "txt":
        q("INSERT OR REPLACE INTO settings VALUES(?,?)", (st["key"], t)); done("✅ Текст обновлён")
    elif s == "bc":
        n = broadcast(m, 'ru') + broadcast(m, 'en'); done(f"✅ Разослано: {n}")
    elif s == "rv_reply":
        q("UPDATE reviews SET reply=? WHERE id=?", (t, st["rid"]))
        r = q("SELECT user_id FROM reviews WHERE id=?", (st["rid"],))
        done("✅ Ответ сохранён")
        if r: safe_send(r[0][0], f"💬 Магазин ответил:\n{t}")

@bot.message_handler(commands=["cancel"])
def cancel(m):
    uid = m.from_user.id
    S.pop(uid, None)
    if q("SELECT 1 FROM agreements WHERE user_id=?", (uid,)):
        show_main_menu(m.chat.id, uid)
    else:
        ask_lang(m.chat.id, uid)

@bot.message_handler(content_types=["text", "photo", "document"])
def any_msg(m):
    if m.chat.type != "private": return
    uid = m.from_user.id

    if setting("maintenance") == "1" and uid not in ADMINS:
        return bot.send_message(m.chat.id, tr(uid, 'maint_text'), parse_mode="HTML")

    # Чёрный список
    if q("SELECT 1 FROM blacklist WHERE user_id=?", (uid,)) and uid not in ADMINS:
        return bot.send_message(m.chat.id, "🚫 Доступ ограничен.")

    # Капча должна работать даже если пользователь ещё не согласился с правилами
    if uid in S and S[uid].get("s") == "captcha":
        return handle_state(m, S[uid])

    if not q("SELECT 1 FROM agreements WHERE user_id=?", (uid,)):
        return ask_lang(m.chat.id, uid)

    reg(m)

    # нажатие на нижние кнопки меню
    act = MENU_MAP.get(norm(m.text)) if m.text else None
    if act:
        S.pop(uid, None)
        if act == 'adm' and uid not in ADMINS: return
        return ACTIONS[act](m.chat.id, uid)

    if uid in S: return handle_state(m, S[uid])
    bot.send_message(m.chat.id, tr(uid, 'need_menu'), reply_markup=main_kb(uid))

@bot.callback_query_handler(func=lambda c: not c.data.startswith("menu_") and not c.data.startswith("onboard_") and not c.data.startswith("set_lang_"))
def cb(c):
    d = c.data.split(":"); a = d[0]; uid = c.from_user.id; chat = c.message.chat.id; toast = None
    lang = get_lang(uid)

    if a == "pre_ok":
        st = S.get(uid)
        if not st or st["s"] != "pre_ok": toast = "Устарело" if lang=='ru' else "Expired"
        else:
            items = f"🏷 Название: {st['name']}\n📏 Размер/рост/вес: {st['size']}\n💰 Бюджет: {st['budget']} ₽"
            oid = qi("INSERT INTO orders(user_id,items,total,discount,promo,name,phone,address,status,preorder,ts) VALUES(?,?,0,0,NULL,?,'—','—','new',1,?)", (uid, items, c.from_user.first_name, int(time.time())))
            S.pop(uid, None)
            bot.send_message(chat, (f"✅ <b>Заявка #{oid} принята!</b>\n\n6️⃣ С вами свяжутся в ближайшее время 💛" if lang=='ru' else f"✅ <b>Request #{oid} accepted!</b>\n\n6️⃣ We will contact you soon 💛"), parse_mode="HTML", reply_markup=back_kb(uid))
            tx, kb = order_card(oid); notify_admins(tx, kb, st.get("photo"))
            try: bot.edit_message_reply_markup(chat, c.message.message_id, reply_markup=None)
            except Exception: pass
    elif a == "pre_no":
        S.pop(uid, None)
        try: bot.edit_message_reply_markup(chat, c.message.message_id, reply_markup=None)
        except Exception: pass
        bot.send_message(chat, "❌ Заявка отменена" if lang=='ru' else "❌ Request cancelled", reply_markup=back_kb(uid))

    # ---------- ЧЕК ОПЛАТЫ ----------
    elif a == "send_proof":
        oid = int(d[1])
        r = q("SELECT status, payment_proof FROM orders WHERE id=? AND user_id=?", (oid, uid))
        if not r:
            toast = "Заказ не найден" if lang == 'ru' else "Order not found"
        elif r[0][0] != "conf":
            toast = "Чек можно отправить только по подтверждённому заказу" if lang == 'ru' else "Only for confirmed orders"
        elif r[0][1]:
            toast = "Чек уже прикреплён" if lang == 'ru' else "Check already attached"
        else:
            S[uid] = {"s": "send_proof", "oid": oid}
            bot.send_message(chat, f"📎 Пришлите <b>фото</b> или <b>PDF</b> чека по заказу #{oid}\n\n/cancel — отмена" if lang == 'ru' else f"📎 Send a <b>photo</b> or <b>PDF</b> of the check for order #{oid}\n\n/cancel — cancel", parse_mode="HTML")
    elif a == "view_proof" and uid in ADMINS:
        oid = int(d[1])
        r = q("SELECT payment_proof, proof_type FROM orders WHERE id=?", (oid,))
        if not r or not r[0][0]:
            toast = "Чек не найден"
        else:
            proof, ptype = r[0]
            try:
                if ptype == "photo":
                    bot.send_photo(chat, proof, caption=f"📎 Чек по заказу #{oid}")
                else:
                    bot.send_document(chat, proof, caption=f"📎 Чек по заказу #{oid}")
            except Exception:
                toast = "Не удалось отправить файл"

    # ---------- ЦЕНА ОТ МЕНЕДЖЕРА ----------
    elif a == "set_price" and uid in ADMINS:
        oid = int(d[1])
        S[uid] = {"s": "set_price", "oid": oid}
        bot.send_message(chat, f"💵 Введите цену для заказа #{oid} (только цифры):")
    elif a == "set_track" and uid in ADMINS:
        oid = int(d[1])
        S[uid] = {"s": "set_track", "oid": oid}
        bot.send_message(chat, f"🚚 Введите трек-номер для заказа #{oid}:")
    elif a == "price_ok":
        oid = int(d[1])
        r = q("SELECT user_id, manager_price FROM orders WHERE id=?", (oid,))
        if r and r[0][0] == uid and r[0][1]:
            q("UPDATE orders SET client_ok=1 WHERE id=?", (oid,))
            bot.send_message(chat, f"✅ Вы согласились с ценой {r[0][1]} ₽ по заказу #{oid}.\nМенеджер скоро пришлёт реквизиты.")
            notify_admins(f"✅ Клиент согласился с ценой {r[0][1]} ₽ по заказу #{oid}")
            try: bot.edit_message_reply_markup(chat, c.message.message_id, reply_markup=None)
            except Exception: pass
        else:
            toast = "Недоступно"
    elif a == "price_no":
        oid = int(d[1])
        r = q("SELECT user_id FROM orders WHERE id=?", (oid,))
        if r and r[0][0] == uid:
            q("UPDATE orders SET client_ok=-1 WHERE id=?", (oid,))
            bot.send_message(chat, f"❌ Вы отказались от цены по заказу #{oid}.")
            notify_admins(f"❌ Клиент отказался от цены по заказу #{oid}")
            try: bot.edit_message_reply_markup(chat, c.message.message_id, reply_markup=None)
            except Exception: pass
        else:
            toast = "Недоступно"

    # ---------- РЕКВИЗИТЫ ----------
    elif a == "send_req" and uid in ADMINS:
        oid = int(d[1])
        S[uid] = {"s": "send_req", "oid": oid}
        bot.send_message(chat, f"💳 Введите реквизиты для заказа #{oid} (можно несколькими строками):")
    elif a == "ban" and uid in ADMINS:
        target = int(d[1])
        if target in ADMINS:
            toast = "Нельзя"
        else:
            q("INSERT OR REPLACE INTO blacklist(user_id, reason, ts) VALUES(?,?,?)", (target, "manual", int(time.time())))
            toast = f"🚫 {target} в ЧС"
            safe_send(target, "🚫 Ваш доступ к боту ограничен.")
    elif a == "unban" and uid in ADMINS:
        target = int(d[1])
        q("DELETE FROM blacklist WHERE user_id=?", (target,))
        toast = f"✅ {target} разбанен"
        safe_send(target, "✅ Доступ к боту восстановлен.")
    elif a == "reorder":
        oid = int(d[1])
        r = q("SELECT items, total FROM orders WHERE id=? AND user_id=? AND preorder=0", (oid, uid))
        if not r:
            toast = "Нельзя повторить"
        else:
            # Просто сообщаем, что нужно заново набрать — полноценный парсинг items сложный
            bot.send_message(chat, f"🔄 Чтобы повторить заказ #{oid}, откройте каталог и добавьте товары заново.\n\nСостав прошлого заказа:\n{r[0][0]}\n\nСумма была: {r[0][1]} ₽", parse_mode="HTML", reply_markup=ikb([[(tr(uid, 'cat_btn'), "menu_cat")]]))
    elif a == "ask_order":
        oid = int(d[1])
        r = q("SELECT 1 FROM orders WHERE id=? AND user_id=?", (oid, uid))
        if r:
            S[uid] = {"s": "sup", "order_ref": oid}
            bot.send_message(chat, f"💬 Напишите вопрос по заказу #{oid}:\n\n/cancel — отмена")

    elif a == "of" and uid in ADMINS:
        f = d[1]
        if f == "new":
            ids = q("SELECT id FROM orders WHERE status='new' ORDER BY id DESC LIMIT 12")
        elif f == "conf":
            ids = q("SELECT id FROM orders WHERE status='conf' ORDER BY id DESC LIMIT 12")
        elif f == "paid":
            ids = q("SELECT id FROM orders WHERE status='paid' ORDER BY id DESC LIMIT 12")
        elif f == "ship":
            ids = q("SELECT id FROM orders WHERE status='ship' ORDER BY id DESC LIMIT 12")
        elif f == "pre":
            ids = q("SELECT id FROM orders WHERE preorder=1 AND status NOT IN ('done','cancel') ORDER BY id DESC LIMIT 12")
        elif f == "proof":
            ids = q("SELECT id FROM orders WHERE payment_proof IS NOT NULL AND status NOT IN ('done','cancel') ORDER BY id DESC LIMIT 12")
        else:
            ids = q("SELECT id FROM orders WHERE status NOT IN ('done','cancel') ORDER BY id DESC LIMIT 12")
        if not ids:
            bot.send_message(chat, "Пусто")
        else:
            for (i,) in ids:
                t, kb = order_card(i)
                bot.send_message(chat, t, reply_markup=kb, parse_mode="HTML")

    elif a == "cat":
        prods = q("SELECT id,name,name_en,price FROM products WHERE cat_id=?", (int(d[1]),))
        rows = []
        for i, n_ru, n_en, p in prods:
            name = n_ru if lang=='ru' else (n_en or n_ru)
            rows.append([(f"{name} — {p} ₽", f"prod:{i}")])
        rows.append([(tr(uid, 'back_btn'), "menu_cat")])
        swap(c, "Товары:" if lang=='ru' else "Products:", ikb(rows))
    elif a == "prod":
        p = q("SELECT id,cat_id,name,name_en,price,descr,descr_en,sizes,photo FROM products WHERE id=?", (int(d[1]),))
        if p:
            pid, cat, n_ru, n_en, pr, ds_ru, ds_en, sz, ph = p[0]
            name = n_ru if lang=='ru' else (n_en or n_ru)
            desc = ds_ru if lang=='ru' else (ds_en or ds_ru)
            # Размеры: пустые/пробелы убираем — так можно "скрывать" отсутствующие размеры
            sizes = [x.strip() for x in (sz or "").split(",") if x.strip()] or ["-"]
            text = f"<b>{name}</b>\n\n{desc}\n\n💰 <b>{pr} ₽</b>"
            if sizes != ["-"]: text += "\n📏 Размер:" if lang=='ru' else "\n📏 Size:"
            btns = [(s if s != "-" else ("🛒 В корзину" if lang=='ru' else "🛒 Add to cart"), f"add:{pid}:{s}") for s in sizes]
            is_fav = q("SELECT 1 FROM favorites WHERE user_id=? AND product_id=?", (uid, pid))
            fav_btn = ("💔 Убрать" if is_fav else "❤️ В избранное", f"unfav:{pid}" if is_fav else f"fav:{pid}")
            photos = [x.strip() for x in (ph or "").split(",") if x.strip()]
            extra = []
            if len(photos) > 1:
                extra.append([("🖼 Ещё фото", f"gallery:{pid}:1")])
            kb = ikb([btns[i:i + 4] for i in range(0, len(btns), 4)] + 
                     [[fav_btn]] + extra + [[(tr(uid, 'cart_btn'), "menu_cart"), (tr(uid, 'back_btn'), f"cat:{cat}")]])
            dele(chat, c.message.message_id)
            if photos:
                bot.send_photo(chat, photos[0], caption=text, reply_markup=kb, parse_mode="HTML")
            else:
                bot.send_message(chat, text, reply_markup=kb, parse_mode="HTML")
    elif a == "gallery":
        pid, idx = int(d[1]), int(d[2])
        p = q("SELECT photo, name, name_en FROM products WHERE id=?", (pid,))
        if p and p[0][0]:
            photos = [x.strip() for x in p[0][0].split(",") if x.strip()]
            if 0 <= idx < len(photos):
                name = p[0][1] if lang=='ru' else (p[0][2] or p[0][1])
                next_idx = (idx + 1) % len(photos)
                kb = ikb([[(f"🖼 {idx+1}/{len(photos)} →", f"gallery:{pid}:{next_idx}")],
                          [("🔙 К товару", f"prod:{pid}")]])
                try:
                    bot.edit_message_media(
                        T.InputMediaPhoto(photos[idx], caption=f"<b>{name}</b>\n🖼 {idx+1}/{len(photos)}", parse_mode="HTML"),
                        chat, c.message.message_id, reply_markup=kb)
                except Exception:
                    bot.send_photo(chat, photos[idx], caption=f"<b>{name}</b>\n🖼 {idx+1}/{len(photos)}", parse_mode="HTML", reply_markup=kb)
    elif a == "fav":
        q("INSERT OR IGNORE INTO favorites(user_id, product_id) VALUES(?,?)", (uid, int(d[1])))
        toast = "❤️ Добавлено в избранное" if lang=='ru' else "❤️ Added to favorites"
    elif a == "unfav":
        q("DELETE FROM favorites WHERE user_id=? AND product_id=?", (uid, int(d[1])))
        toast = "Убрано из избранного" if lang=='ru' else "Removed from favorites"
    elif a == "add":
        q("INSERT INTO cart VALUES(?,?,?,1) ON CONFLICT(user_id,product_id,size) DO UPDATE SET qty=qty+1", (uid, int(d[1]), d[2]))
        toast = "✅ В корзине" if lang=='ru' else "✅ Added to cart"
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
        S[uid] = {"s": "promo"}; bot.send_message(chat, "🎟 Введи промокод:" if lang=='ru' else "🎟 Enter promo:")
    elif a == "checkout":
        if not cart_data(uid)["rows"]: toast = "Пусто!" if lang=='ru' else "Empty!"
        else: finish_checkout(uid, chat, c.from_user.first_name)
    elif a == "doc":
        if d[1] in ("terms", "agreement", "privacy"): swap(c, setting(f"{d[1]}_{lang}"), ikb([[(tr(uid, 'back_btn'), "menu_terms")]]))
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
    elif a == "rvs": swap(c, "Оцени:" if lang=='ru' else "Rate:", ikb([[(f"{i}⭐", f"rv:{d[1]}:{i}") for i in range(1, 6)]]))
    elif a == "rv":
        oid, n = int(d[1]), int(d[2])
        if not q("SELECT 1 FROM orders WHERE id=? AND user_id=? AND status='done'", (oid, uid)) or q("SELECT 1 FROM reviews WHERE order_id=?", (oid,)): toast = "Недоступно"
        else:
            S[uid] = {"s": "rv_text", "order": oid, "rating": n}
            bot.send_message(chat, f"{n}⭐. Напиши отзыв (или - ) и фото:" if lang=='ru' else f"{n}⭐. Write a review (or - ) and photo:")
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
        safe_send(cu, f"📦 Заказ #{oid}: {get_stat(cu, code)}")
        if code == "conf":
            try:
                bot.send_message(cu,
                    f"✅ Заказ #{oid} подтверждён.\n\n"
                    "Менеджер пришлёт вам реквизиты.\n"
                    "После оплаты зайдите в <b>Профиль</b> и отправьте чек (фото или PDF).",
                    parse_mode="HTML",
                    reply_markup=ikb([[("📎 Отправить чек", f"send_proof:{oid}")]]))
            except Exception:
                pass
        if code == "ship":
            # Сразу просим трек-номер
            S[uid] = {"s": "set_track", "oid": oid}
            bot.send_message(chat, f"🚚 Статус «Отправлен».\nВведите трек-номер для заказа #{oid}:")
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
        toast = f"Статус: {get_stat(uid, code)}"
    elif a == "reply" and uid in ADMINS:
        S[uid] = {"s": "reply", "to": int(d[1])}; bot.send_message(chat, "✍️ Ответ клиенту:")
    elif a == "apc" and uid in ADMINS:
        S[uid] = {"s": "p_name", "cat": int(d[1])}; bot.send_message(chat, "Название (RU):")
    elif a == "dp" and uid in ADMINS:
        q("DELETE FROM products WHERE id=?", (int(d[1]),)); q("DELETE FROM cart WHERE product_id=?", (int(d[1]),)); toast = "🗑 Удалён"
    elif a == "dc" and uid in ADMINS:
        q("DELETE FROM products WHERE cat_id=?", (int(d[1]),)); q("DELETE FROM categories WHERE id=?", (int(d[1]),)); toast = "🗑 Удалена"
    elif a == "dpr" and uid in ADMINS:
        q("DELETE FROM promos WHERE code=?", (d[1],)); toast = "🗑"
    elif a == "adm" and uid in ADMINS:
        x = d[1]
        if x == "orders":
            bot.send_message(chat, "📦 Фильтр заказов:", reply_markup=ikb([
                [("🆕 Новые", "of:new"), ("✅ Подтверждённые", "of:conf")],
                [("💳 Оплаченные", "of:paid"), ("🚚 Отправленные", "of:ship")],
                [("🧵 Под заказ", "of:pre"), ("📎 С чеком", "of:proof")],
                [("Все активные", "of:active")]
            ]))
        elif x == "users":
            total_u = q("SELECT COUNT(*) FROM users")[0][0]
            us = q("SELECT id, name, username, lang, ts FROM users ORDER BY ts DESC LIMIT 30")
            if not us:
                bot.send_message(chat, "Нет пользователей")
            else:
                bot.send_message(chat, f"👥 <b>Пользователи</b> (всего {total_u}, показаны последние 30):", parse_mode="HTML")
                for i, n, un, ln, ts in us:
                    u_str = f"@{un}" if un else "—"
                    flag = "🇷🇺" if ln == 'ru' else "🇬🇧"
                    cnt_ord = q("SELECT COUNT(*) FROM orders WHERE user_id=?", (i,))[0][0]
                    banned = "🚫" if q("SELECT 1 FROM blacklist WHERE user_id=?", (i,)) else ""
                    date = time.strftime("%d.%m.%Y", time.localtime(ts)) if ts else "—"
                    text = f"{flag}{banned} <b>{n}</b> | {u_str}\nID: <code>{i}</code> | Заказов: {cnt_ord} | {date}"
                    bot.send_message(chat, text, parse_mode="HTML", reply_markup=ikb([
                        [("💬 Написать", f"reply:{i}"), ("📦 Заказы", f"user_orders:{i}")],
                        [("🚫 В ЧС", f"ban:{i}") if not banned else ("✅ Разбан", f"unban:{i}")]
                    ]))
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
        elif x == "addcat": S[uid] = {"s": "addcat"}; bot.send_message(chat, "Название категории (RU):")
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
            bot.send_message(chat, "Какой текст?", reply_markup=ikb([[("📦 Условия", "adm:txt:terms")], [("📄 Соглашение", "adm:txt:agreement")], [("🔒 Политика", "adm:txt:privacy")], [("🔙 Назад", "menu_adm")]]))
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
        elif x == "maint":
            new_val = "0" if setting("maintenance") == "1" else "1"
            q("INSERT OR REPLACE INTO settings VALUES('maintenance',?)", (new_val,))
            try: bot.edit_message_reply_markup(chat, c.message.message_id, reply_markup=admin_kb())
            except Exception: bot.send_message(chat, "⚙️ Админ-панель", reply_markup=admin_kb())
            toast = "Тех. работы ВКЛ" if new_val == "1" else "Тех. работы ВЫКЛ"
        elif x == "bc": S[uid] = {"s": "bc"}; bot.send_message(chat, "Сообщение для рассылки:")
        elif x == "backup":
            try:
                buf = io.BytesIO(json.dumps(dump_all(), ensure_ascii=False, default=str, indent=1).encode("utf-8"))
                buf.name = f"backup_{time.strftime('%Y%m%d_%H%M')}.json"
                bot.send_document(chat, buf, caption=f"💾 Бэкап базы\n{time.strftime('%Y-%m-%d %H:%M')}")
                toast = "Бэкап отправлен"
            except Exception as e:
                toast = f"Ошибка: {e}"
    elif a == "user_orders" and uid in ADMINS:
        uid_ = int(d[1])
        orders = q("SELECT id,total,status,preorder,items,manager_price,track FROM orders WHERE user_id=? ORDER BY id DESC LIMIT 10", (uid_,))
        if not orders:
            bot.send_message(chat, f"У пользователя {uid_} нет заказов")
        else:
            bot.send_message(chat, f"📦 <b>История заказов</b> id <code>{uid_}</code>:", parse_mode="HTML")
            for i, tt, s, p, items, mprice, track in orders:
                text = f"<b>#{i}</b> — {get_stat(uid_, s)}\n"
                text += f"{'🧵 Под заказ' if p else '💰 ' + str(tt) + ' ₽'}\n"
                if mprice: text += f"Цена менеджера: {mprice} ₽\n"
                if track: text += f"Трек: <code>{track}</code>\n"
                text += f"\n{items[:400]}"
                bot.send_message(chat, text, parse_mode="HTML", reply_markup=ikb([
                    [("💬 Написать", f"reply:{uid_}"), ("📦 Карточка", f"st:{i}:conf")]
                ]))
    elif a == "menu_sup":
        open_sup(chat, uid)
    try: bot.answer_callback_query(c.id, toast)
    except Exception: pass

def _keepalive_server():
    """Мини-сервер: Render (Web Service) требует открытый порт, иначе убивает процесс."""
    from http.server import BaseHTTPRequestHandler, HTTPServer
    class H(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200); self.end_headers(); self.wfile.write(b"ok")
        def do_HEAD(self):
            self.send_response(200); self.end_headers()
        def log_message(self, *a): pass
    HTTPServer(("0.0.0.0", int(os.getenv("PORT", "10000"))), H).serve_forever()

threading.Thread(target=_keepalive_server, daemon=True).start()

if __name__ == "__main__":
    print(f"{SHOP}: бот запущен (Polling Mode)", flush=True)
    bot.infinity_polling(skip_pending=True)
