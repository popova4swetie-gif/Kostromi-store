import os, time, sqlite3, threading
import telebot
from telebot import types as T

TOKEN = os.getenv("BOT_TOKEN")
ADMINS = [int(x) for x in os.getenv("ADMIN_IDS", "0").split(",") if x.strip().isdigit()]
SHOP = "Kostromi store"
bot = telebot.TeleBot(TOKEN)
S = {}

# --- БАЗА ДАННЫХ (Временная папка /tmp для Render) ---
DB_PATH = "/tmp/shop.db"
db = sqlite3.connect(DB_PATH, check_same_thread=False)
lock = threading.Lock()
db.executescript("""
CREATE TABLE IF NOT EXISTS users(id INTEGER PRIMARY KEY, name TEXT, username TEXT, promo TEXT, ts INTEGER, ref_by INTEGER, ref_bonus INTEGER DEFAULT 0, ref_rewarded INTEGER DEFAULT 0, lang TEXT DEFAULT 'ru');
CREATE TABLE IF NOT EXISTS agreements(user_id INTEGER PRIMARY KEY);
CREATE TABLE IF NOT EXISTS categories(id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT, name_en TEXT);
CREATE TABLE IF NOT EXISTS products(id INTEGER PRIMARY KEY AUTOINCREMENT, cat_id INTEGER, name TEXT, name_en TEXT, price INTEGER, descr TEXT, descr_en TEXT, sizes TEXT, photo TEXT);
CREATE TABLE IF NOT EXISTS cart(user_id INTEGER, product_id INTEGER, size TEXT, qty INTEGER, PRIMARY KEY(user_id, product_id, size));
CREATE TABLE IF NOT EXISTS orders(id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER, items TEXT, total INTEGER, discount INTEGER, promo TEXT, name TEXT, phone TEXT, address TEXT, status TEXT, preorder INTEGER, ts INTEGER);
CREATE TABLE IF NOT EXISTS promos(code TEXT PRIMARY KEY, percent INTEGER, uses INTEGER);
CREATE TABLE IF NOT EXISTS news(id INTEGER PRIMARY KEY AUTOINCREMENT, text TEXT, text_en TEXT, photo TEXT, ts INTEGER);
CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS reviews(id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER, order_id INTEGER UNIQUE, rating INTEGER, text TEXT, name TEXT, status TEXT, reply TEXT, ts INTEGER, photo TEXT);
CREATE TABLE IF NOT EXISTS apps(id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER, name TEXT, username TEXT, text TEXT, status TEXT, ts INTEGER);
""")
REF_MAX, REF_FRIEND, REF_OWNER = 2000, 5, 10

# Словарь переводов
LANG = {
    'ru': {
        'welcome': "👋 Добро пожаловать в <b>{shop}</b>!\n\nПеред началом работы, пожалуйста, ознакомьтесь с нашими правилами.",
        'terms_btn': "📄 Условия и правила", 'accept_btn': "✅ Я согласен",
        'main_menu': "🏠 <b>Главное меню</b> — {shop}\n\nВыбери нужный раздел:",
        'cat_btn': "🛍 Каталог одежды", 'cart_btn': "🛒 Корзина", 'pre_btn': "🧵 Под заказ", 'prof_btn': "👤 Профиль",
        'rev_btn': "⭐ Отзывы", 'news_btn': "📰 Новости", 'ref_btn': "🎁 Друзья и скидки", 'job_btn': "💼 Стать менеджером",
        'terms_doc_btn': "📜 Документы", 'sup_btn': "🆘 Поддержка", 'adm_btn': "⚙️ Админ-панель", 'back_btn': "🔙 В меню",
        'maint_text': "🛠 <b>Ведутся технические работы.</b>\n\nБот временно недоступен. Пожалуйста, зайдите позже.",
        'choose_lang': "🌐 Please select your language / Пожалуйста, выберите язык:"
    },
    'en': {
        'welcome': "👋 Welcome to <b>{shop}</b>!\n\nBefore you start, please read our rules.",
        'terms_btn': "📄 Terms & Conditions", 'accept_btn': "✅ I agree",
        'main_menu': "🏠 <b>Main Menu</b> — {shop}\n\nChoose a section:",
        'cat_btn': "🛍 Catalog", 'cart_btn': "🛒 Cart", 'pre_btn': "🧵 Custom Order", 'prof_btn': "👤 Profile",
        'rev_btn': "⭐ Reviews", 'news_btn': "📰 News", 'ref_btn': "🎁 Friends & Discounts", 'job_btn': "💼 Become a Manager",
        'terms_doc_btn': "📜 Documents", 'sup_btn': "🆘 Support", 'adm_btn': "⚙️ Admin Panel", 'back_btn': "🔙 Menu",
        'maint_text': "🛠 <b>Under Maintenance.</b>\n\nBot is temporarily unavailable. Please try again later.",
        'choose_lang': "🌐 Please select your language / Пожалуйста, выберите язык:"
    }
}

# --- ЮРИДИЧЕСКИЕ ТЕКСТЫ (152-ФЗ и GDPR) ---
TERMS_RU = """📦 <b>Условия заказа и доставки</b>

1. Оформляя заказ в боте, вы соглашаетесь с настоящими условиями.
2. Товар резервируется после подтверждения менеджером и оплаты.
3. Сроки и способы доставки обсуждаются индивидуально с менеджером.
4. Возврат и обмен осуществляются согласно Закону «О защите прав потребителей»."""
TERMS_EN = """📦 <b>Terms of Order and Delivery</b>

1. By placing an order in the bot, you agree to these terms.
2. The item is reserved after confirmation by the manager and payment.
3. Delivery times and methods are discussed individually with the manager.
4. Returns and exchanges are carried out in accordance with Consumer Protection Law."""

AGREEMENT_RU = """📄 <b>Пользовательское соглашение</b>

1. Бот принадлежит магазину Kostromi store.
2. Используя бота, вы подтверждаете, что ознакомлены с условиями и политикой конфиденциальности.
3. Запрещается использовать бота для спама, мошенничества или нарушения прав других лиц.
4. Магазин вправе изменять условия, публикуя новую версию в боте."""
AGREEMENT_EN = """📄 <b>User Agreement</b>

1. The bot belongs to Kostromi store.
2. By using the bot, you confirm that you are familiar with the terms and privacy policy.
3. It is prohibited to use the bot for spam, fraud, or violation of the rights of others.
4. The store has the right to change the terms by publishing a new version in the bot."""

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

def get_lang(uid):
    r = q("SELECT lang FROM users WHERE id=?", (uid,))
    return r[0][0] if r else 'ru'

def tr(uid, key, **kwargs):
    lang = get_lang(uid)
    text = LANG.get(lang, LANG['ru']).get(key, key)
    return text.format(shop=SHOP, **kwargs)

STAT = {"new": "🆕 Новый", "conf": "✅ Подтверждён", "ship": "🚚 Отправлен", "done": "📦 Выполнен", "cancel": "❌ Отменён"}
STAT_EN = {"new": "🆕 New", "conf": "✅ Confirmed", "ship": "🚚 Shipped", "done": "📦 Completed", "cancel": "❌ Cancelled"}

def get_stat(uid, code):
    lang = get_lang(uid)
    return (STAT if lang == 'ru' else STAT_EN).get(code, code)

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
    try: bot.edit_message_text(text, c.message.chat.id, c.message.message_id, reply_markup=kb, parse_mode="HTML")
    except Exception:
        try: bot.delete_message(c.message.chat.id, c.message.message_id)
        except Exception: pass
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
    oid, uid, items, total, disc, promo, name, phone, addr, st, pre = q("SELECT id,user_id,items,total,discount,promo,name,phone,address,status,preorder FROM orders WHERE id=?", (oid,))[0]
    u = q("SELECT username FROM users WHERE id=?", (uid,))
    un = f"@{u[0][0]}" if u and u[0][0] else "—"
    lang = get_lang(uid)
    head = f"{'🧵 ПОД ЗАКАЗ' if pre else '🆕 ЗАКАЗ'} #{oid} — {STAT[st]}" if lang == 'ru' else f"{'🧵 CUSTOM' if pre else '🆕 ORDER'} #{oid} — {STAT_EN[st]}"
    text = f"{head}\n👤 {name} ({un}, id {uid})\n\n{items}"
    if not pre: text += f"\n\n{'Скидка' if lang == 'ru' else 'Discount'}: {disc} ₽ ({promo or '—'})\n💰 {'Итого' if lang == 'ru' else 'Total'}: {total} ₽"
    kb = ikb([[("✅ Подтвердить" if lang == 'ru' else "✅ Confirm", f"st:{oid}:conf"), ("🚚 Отправлен" if lang == 'ru' else "🚚 Shipped", f"st:{oid}:ship")],
              [("📦 Выполнен" if lang == 'ru' else "📦 Completed", f"st:{oid}:done"), ("❌ Отменить" if lang == 'ru' else "❌ Cancel", f"st:{oid}:cancel")],
              [("💬 Написать" if lang == 'ru' else "💬 Message", f"reply:{uid}")]])
    return text, kb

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

def show_main_menu(chat, uid):
    is_admin = uid in ADMINS
    rows = [
        [(tr(uid, 'cat_btn'), "menu_cat"), (tr(uid, 'cart_btn'), "menu_cart")],
        [(tr(uid, 'pre_btn'), "menu_pre"), (tr(uid, 'prof_btn'), "menu_prof")],
        [(tr(uid, 'rev_btn'), "menu_rev"), (tr(uid, 'news_btn'), "menu_news")],
        [(tr(uid, 'ref_btn'), "menu_ref"), (tr(uid, 'job_btn'), "menu_job")],
        [(tr(uid, 'terms_doc_btn'), "menu_terms"), (tr(uid, 'sup_btn'), "menu_sup")]
    ]
    if is_admin: rows.append([(tr(uid, 'adm_btn'), "menu_adm")])
    bot.send_message(chat, tr(uid, 'main_menu'), reply_markup=ikb(rows), parse_mode="HTML")

@bot.message_handler(commands=["start"])
def start(m):
    uid = m.from_user.id
    S.pop(uid, None)
    if setting("maintenance") == "1" and uid not in ADMINS:
        return bot.send_message(m.chat.id, tr(uid, 'maint_text'), parse_mode="HTML")

    agreed = q("SELECT 1 FROM agreements WHERE user_id=?", (uid,))
    if not agreed:
        bot.send_message(m.chat.id, tr(uid, 'choose_lang'), reply_markup=ikb([[("🇷🇺 Русский", "set_lang_ru"), ("🇬🇧 English", "set_lang_en")]]))
        return
    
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
    swap(c, tr(uid, 'welcome'), ikb([[("📄 Условия" if lang == 'ru' else "📄 Terms", "onboard_terms")], [("✅ Согласен" if lang == 'ru' else "✅ I agree", "onboard_accept")]]))
    
@bot.callback_query_handler(func=lambda c: c.data.startswith("onboard_") or c.data.startswith("menu_"))
def handle_menu_clicks(c):
    uid, chat, action = c.from_user.id, c.message.chat.id, c.data
    
    if action == "onboard_terms":
        lang = get_lang(uid)
        text = setting(f"terms_{lang}") + "\n\n" + setting(f"agreement_{lang}") + "\n\n" + setting(f"privacy_{lang}")
        swap(c, text, ikb([[(tr(uid, 'back_btn'), "onboard_back")]]))
    elif action == "onboard_back":
        swap(c, tr(uid, 'welcome'), ikb([[("📄 Условия" if get_lang(uid)=='ru' else "📄 Terms", "onboard_terms")], [("✅ Согласен" if get_lang(uid)=='ru' else "✅ I agree", "onboard_accept")]]))
    elif action == "onboard_accept":
        q("INSERT OR IGNORE INTO agreements(user_id) VALUES(?)", (uid,))
        reg(c)
        swap(c, "✅ Вы согласились с правилами." if get_lang(uid)=='ru' else "✅ You agreed to the rules.")
        show_main_menu(chat, uid)
    elif action == "menu_back":
        try: bot.delete_message(chat, c.message.message_id)
        except Exception: pass
        show_main_menu(chat, uid)
    elif action == "menu_cat":
        bot.delete_message(chat, c.message.message_id)
        send_cats(chat, uid)
    elif action == "menu_cart":
        bot.delete_message(chat, c.message.message_id)
        tx, kb = cart_view(uid)
        bot.send_message(chat, tx, reply_markup=kb, parse_mode="HTML")
    elif action == "menu_pre":
        bot.delete_message(chat, c.message.message_id)
        S[uid] = {"s": "pre"}
        bot.send_message(chat, "🧵 <b>Заказ под заказ</b>\nОпиши, что хочешь.\n\n/cancel — отмена" if get_lang(uid)=='ru' else "🧵 <b>Custom order</b>\nDescribe what you want.\n\n/cancel — cancel", parse_mode="HTML", reply_markup=ikb([[(tr(uid, 'back_btn'), "menu_back")]]))
    elif action == "menu_prof":
        bot.delete_message(chat, c.message.message_id)
        lang = get_lang(uid)
        u = q("SELECT name,promo,ref_bonus FROM users WHERE id=?", (uid,))
        orders = q("SELECT id,total,status,preorder FROM orders WHERE user_id=? ORDER BY id DESC LIMIT 5", (uid,))
        text = f"👤 <b>{'Профиль' if lang=='ru' else 'Profile'}</b>\n"
        text += f"{'Имя' if lang=='ru' else 'Name'}: {u[0][0]}\n"
        text += f"ID: <code>{uid}</code>\n"
        if u[0][1]: text += f"{'Промокод' if lang=='ru' else 'Promo'}: {u[0][1]}\n"
        if u[0][2]: text += f"Бонусов: {u[0][2]}\n"
        text += f"\n📦 <b>{'Заказы' if lang=='ru' else 'Orders'}:</b>\n" + ("\n".join(f"#{i} — {'под заказ' if p else str(tt) + ' ₽'} — {get_stat(uid, s)}" for i, tt, s, p in orders) or ("пока нет" if lang=='ru' else "none"))
        bot.send_message(chat, text, parse_mode="HTML", reply_markup=ikb([[(tr(uid, 'back_btn'), "menu_back")]]))
    elif action == "menu_news":
        bot.delete_message(chat, c.message.message_id)
        lang = get_lang(uid)
        news = q("SELECT text, text_en, photo FROM news ORDER BY id DESC LIMIT 5")
        if not news:
            bot.send_message(chat, "Новостей пока нет" if lang=='ru' else "No news yet", reply_markup=ikb([[(tr(uid, 'back_btn'), "menu_back")]]))
        else:
            for tx_ru, tx_en, ph in reversed(news):
                tx = tx_ru if lang == 'ru' else (tx_en or tx_ru)
                if ph: bot.send_photo(chat, ph, caption=tx[:1000])
                else: bot.send_message(chat, tx)
            bot.send_message(chat, "Конец" if lang=='ru' else "End", reply_markup=ikb([[(tr(uid, 'back_btn'), "menu_back")]]))
    elif action == "menu_rev":
        bot.delete_message(chat, c.message.message_id)
        show_reviews(chat, uid)
    elif action == "menu_terms":
        bot.delete_message(chat, c.message.message_id)
        lang = get_lang(uid)
        bot.send_message(chat, "📜 Документы:" if lang=='ru' else "📜 Documents:", reply_markup=ikb([
            [("📦 Условия" if lang=='ru' else "📦 Terms", "doc:terms")], 
            [("📄 Соглашение" if lang=='ru' else "📄 Agreement", "doc:agreement")], 
            [("🔒 Политика" if lang=='ru' else "🔒 Privacy", "doc:privacy")],
            [(tr(uid, 'back_btn'), "menu_back")]
        ]))
    elif action == "menu_ref":
        bot.delete_message(chat, c.message.message_id)
        lang = get_lang(uid)
        n = q("SELECT COUNT(*) FROM users WHERE ref_by=?", (uid,))[0][0]
        b = q("SELECT COALESCE(ref_bonus,0) FROM users WHERE id=?", (uid,))[0][0]
        text = f"🎁 Ссылка:\nhttps://t.me/{bot_username()}?start=ref_{uid}\n\nДруг: {REF_FRIEND}%, Ты: {REF_OWNER}% (до {REF_MAX} ₽)\nПриглашено: {n}\nБонусов: {b}" if lang=='ru' else f"🎁 Link:\nhttps://t.me/{bot_username()}?start=ref_{uid}\n\nFriend: {REF_FRIEND}%, You: {REF_OWNER}% (up to {REF_MAX} ₽)\nInvited: {n}\nBonuses: {b}"
        bot.send_message(chat, text, reply_markup=ikb([[(tr(uid, 'back_btn'), "menu_back")]]))
    elif action == "menu_job":
        bot.delete_message(chat, c.message.message_id)
        job_start(chat, uid)
    elif action == "menu_sup":
        bot.delete_message(chat, c.message.message_id)
        S[uid] = {"s": "sup"}
        bot.send_message(chat, "🆘 Напиши вопрос.\n\n/cancel — отмена" if get_lang(uid)=='ru' else "🆘 Write your question.\n\n/cancel — cancel", reply_markup=ikb([[(tr(uid, 'back_btn'), "menu_back")]]))
    elif action == "menu_adm" and uid in ADMINS:
        bot.delete_message(chat, c.message.message_id)
        admin_menu(chat)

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
    else: bot.send_message(chat, "Оставить отзыв можно после получения заказа." if lang=='ru' else "You can leave a review after receiving the order.", reply_markup=ikb([[(tr(uid, 'back_btn'), "menu_back")]]))

def job_start(chat, uid):
    lang = get_lang(uid)
    if setting("hiring") != "1": return bot.send_message(chat, "💼 Набор закрыт." if lang=='ru' else "💼 Recruitment closed.", reply_markup=ikb([[(tr(uid, 'back_btn'), "menu_back")]]))
    if q("SELECT 1 FROM apps WHERE user_id=? AND status='new'", (uid,)): return bot.send_message(chat, "Заявка на рассмотрении ⏳" if lang=='ru' else "Application under review ⏳", reply_markup=ikb([[(tr(uid, 'back_btn'), "menu_back")]]))
    S[uid] = {"s": "job"}
    bot.send_message(chat, "💼 <b>Заявка на менеджера</b>\n\nПочему мы должны принять именно тебя? (одним сообщением). /cancel — отмена" if lang=='ru' else "💼 <b>Manager Application</b>\n\nWhy should we hire you? (one message). /cancel — cancel", parse_mode="HTML", reply_markup=ikb([[(tr(uid, 'back_btn'), "menu_back")]]))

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
        [("📜 Тексты", "adm:txts")],
        [("🔙 В меню", "menu_back")]
    ])

def admin_menu(chat): bot.send_message(chat, "⚙️ <b>Админ-панель</b>", parse_mode="HTML", reply_markup=admin_kb())

def handle_state(m, st):
    uid, cid, t, s = m.from_user.id, m.chat.id, txt(m), st["s"]
    photo = m.photo[-1].file_id if m.photo else None
    lang = get_lang(uid)
    def done(msg):
        S.pop(uid, None); bot.send_message(cid, msg, reply_markup=ikb([[(tr(uid, 'back_btn'), "menu_back")]]))

    if s == "promo":
        code = t.upper()
        p = q("SELECT percent,uses FROM promos WHERE code=?", (code,))
        if not p or p[0][1] == 0: return done("❌ Промокод не найден" if lang=='ru' else "❌ Promo not found")
        q("UPDATE users SET promo=? WHERE id=?", (code, uid))
        bot.send_message(cid, f"✅ Промокод: -{p[0][0]}%" if lang=='ru' else f"✅ Promo: -{p[0][0]}%")
        tx, kb = cart_view(uid); bot.send_message(cid, tx, reply_markup=kb, parse_mode="HTML")
        S.pop(uid, None)
    elif s == "pre":
        oid = qi("INSERT INTO orders(user_id,items,total,discount,promo,name,phone,address,status,preorder,ts) VALUES(?,?,0,0,NULL,?,'—','—','new',1,?)", (uid, t or "[фото]", m.from_user.first_name, int(time.time())))
        done(f"✅ Заявка #{oid} отправлена!" if lang=='ru' else f"✅ Request #{oid} sent!")
        tx, kb = order_card(oid); notify_admins(tx, kb, photo)
    elif s == "sup":
        u = m.from_user; un = f"@{u.username}" if u.username else "—"
        notify_admins(f"🆘 {u.first_name} ({un}, id {uid}):\n\n{t}", ikb([[("💬 Ответить", f"reply:{uid}")]]), photo)
        done("✅ Отправлено." if lang=='ru' else "✅ Sent.")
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
    S.pop(m.from_user.id, None); show_main_menu(m.chat.id, m.from_user.id)

@bot.message_handler(content_types=["text", "photo"])
def any_msg(m):
    if m.chat.type != "private": return
    uid, t = m.from_user.id, m.text or ""
    
    if setting("maintenance") == "1" and uid not in ADMINS:
        return bot.send_message(m.chat.id, tr(uid, 'maint_text'), parse_mode="HTML")
        
    reg(m)
    if uid in S: return handle_state(m, S[uid])
    bot.send_message(m.chat.id, "Выбери действие в меню 👇" if get_lang(uid)=='ru' else "Choose an action in the menu 👇", reply_markup=ikb([[(tr(uid, 'back_btn'), "menu_back")]]))

@bot.callback_query_handler(func=lambda c: not c.data.startswith("menu_") and not c.data.startswith("onboard_") and not c.data.startswith("set_lang_"))
def cb(c):
    d = c.data.split(":"); a = d[0]; uid = c.from_user.id; chat = c.message.chat.id; toast = None
    lang = get_lang(uid)
    
    if a == "cat":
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
            sizes = [x for x in sz.split(",") if x] or ["-"]
            text = f"<b>{name}</b>\n\n{desc}\n\n💰 <b>{pr} ₽</b>"
            if sizes != ["-"]: text += "\n📏 Размер:" if lang=='ru' else "\n📏 Size:"
            btns = [(s if s != "-" else ("🛒 В корзину" if lang=='ru' else "🛒 Add to cart"), f"add:{pid}:{s}") for s in sizes]
            kb = ikb([btns[i:i + 4] for i in range(0, len(btns), 4)] + [[(tr(uid, 'cart_btn'), "menu_cart"), (tr(uid, 'back_btn'), f"cat:{cat}")]])
            try: bot.delete_message(chat, c.message.message_id)
            except Exception: pass
            if ph: bot.send_photo(chat, ph, caption=text, reply_markup=kb, parse_mode="HTML")
            else: bot.send_message(chat, text, reply_markup=kb, parse_mode="HTML")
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
            ids = q("SELECT id FROM orders WHERE status NOT IN ('done','cancel') ORDER BY id DESC LIMIT 10")
            if not ids: bot.send_message(chat, "Активных нет")
            for (i,) in ids:
                t, kb = order_card(i); bot.send_message(chat, t, reply_markup=kb)
        elif x == "users":
            us = q("SELECT id, name, username, lang FROM users ORDER BY ts DESC LIMIT 10")
            if not us: bot.send_message(chat, "Нет пользователей")
            else:
                bot.send_message(chat, f"👥 <b>Последние 10 пользователей:</b>", parse_mode="HTML")
                for i, n, un, ln in us:
                    u_str = f"@{un}" if un else "—"
                    flag = "🇷🇺" if ln == 'ru' else "🇬🇧"
                    cnt_ord = q("SELECT COUNT(*) FROM orders WHERE user_id=?", (i,))[0][0]
                    text = f"{flag} <b>{n}</b> ({u_str})\nID: <code>{i}</code> | Заказов: {cnt_ord}"
                    bot.send_message(chat, text, parse_mode="HTML", reply_markup=ikb([[("💬 Написать", f"reply:{i}")], [("📦 Заказы", f"user_orders:{i}")]]))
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
    elif a == "user_orders" and uid in ADMINS:
        uid_ = int(d[1])
        orders = q("SELECT id,total,status,preorder FROM orders WHERE user_id=? ORDER BY id DESC LIMIT 5", (uid_,))
        text = f"📦 <b>Заказы пользователя {uid_}:</b>\n" + ("\n".join(f"#{i} — {'под заказ' if p else str(tt) + ' ₽'} — {get_stat(uid_, s)}" for i, tt, s, p in orders) or "нет заказов")
        bot.send_message(chat, text, parse_mode="HTML")
    try: bot.answer_callback_query(c.id, toast)
    except Exception: pass

if __name__ == "__main__":
    print(f"{SHOP}: бот запущен (Polling Mode)")
    bot.infinity_polling(skip_pending=True)
