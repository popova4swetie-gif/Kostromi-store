import os, re, time, threading, random, html, traceback, io, csv, zipfile
import psycopg2
import telebot
from telebot import types as T

TOKEN = os.getenv("BOT_TOKEN")
ADMINS = [int(x) for x in os.getenv("ADMIN_IDS", "0").split(",") if x.strip().isdigit()]
SHOP = "Kostromi store"
bot = telebot.TeleBot(TOKEN, threaded=True, num_threads=8)  # было 2 потока -> бот "зависал"
S = {}
PENDING_REF = {}
CHECKOUT_LOCK = threading.Lock()

# --- БАЗА ДАННЫХ: PostgreSQL (Neon) ---
# Строка подключения берётся из переменной окружения DATABASE_URL (Render -> Environment).
DATABASE_URL = os.getenv("DATABASE_URL")
if not DATABASE_URL:
    raise SystemExit("Не задана переменная окружения DATABASE_URL (строка подключения Neon).")

lock = threading.RLock()
db = None

def _connect():
    """Открывает НОВОЕ соединение (старое, если было, закрывается). autocommit включён."""
    global db
    try:
        if db is not None: db.close()
    except Exception:
        pass
    c = psycopg2.connect(DATABASE_URL, sslmode='require', connect_timeout=15,
                         keepalives=1, keepalives_idle=30, keepalives_interval=10, keepalives_count=5)
    c.autocommit = True
    db = c
    return c

def connect_db(retries=8):
    """Подключение при старте: Neon может «просыпаться» несколько секунд — пробуем несколько раз."""
    last = None
    for i in range(retries):
        try:
            return _connect()
        except Exception as e:
            last = e
            print(f"[DB] не удалось подключиться ({i + 1}/{retries}): {e}")
            time.sleep(min(3 * (i + 1), 15))
    raise last

def _prep(sql, a=()):
    """SQLite-стиль -> psycopg2: '?' -> '%s'. Если параметров нет — отдаём SQL как есть (None вместо args)."""
    if a: return sql.replace("%", "%%").replace("?", "%s"), a
    return sql, None

def _run(sql, a=(), mode="rows"):
    """Выполняет запрос. При обрыве соединения (Neon уснул / сеть) — переподключается и повторяет.
    mode: 'rows' -> список строк, 'id' -> id вставленной строки, 'cols' -> (имена колонок, строки)."""
    sql, a = _prep(sql, a)
    if mode == "id":
        sql = sql.rstrip().rstrip(";")
        if "RETURNING" not in sql.upper(): sql += " RETURNING id"
    last = None
    for attempt in range(4):
        try:
            with lock:
                if db is None or db.closed: _connect()
                with db.cursor() as cur:
                    cur.execute(sql, a)
                    if mode == "id": return cur.fetchone()[0]
                    rows = cur.fetchall() if cur.description else []
                    if mode == "cols": return [x[0] for x in (cur.description or [])], rows
                    return rows
        except (psycopg2.InterfaceError, psycopg2.OperationalError) as e:
            last = e
            print(f"[DB] обрыв соединения ({type(e).__name__}): {e}; переподключаюсь (попытка {attempt + 1}/4)")
            time.sleep(1 + attempt)
            try:
                with lock: _connect()
            except Exception as e2:
                last = e2
    raise last

def q(sql, a=()):
    return _run(sql, a, "rows")

def qi(sql, a=()):
    """INSERT ... RETURNING id -> id новой записи."""
    return _run(sql, a, "id")

def _script(sql):
    """Выполнить несколько запросов подряд (создание таблиц), с переподключением."""
    last = None
    for attempt in range(4):
        try:
            with lock:
                if db is None or db.closed: _connect()
                with db.cursor() as cur: cur.execute(sql)
            return
        except (psycopg2.InterfaceError, psycopg2.OperationalError) as e:
            last = e
            print(f"[DB] обрыв при инициализации: {e}")
            time.sleep(1 + attempt)
            try:
                with lock: _connect()
            except Exception as e2:
                last = e2
    raise last

connect_db()
# Служебный счётчик seq (добавляется один раз): задаёт порядок позиций в корзине и «последних добавленных»
# в подборках — в PostgreSQL нет скрытого rowid, как был в SQLite.
_script("""
CREATE TABLE IF NOT EXISTS users(id BIGINT PRIMARY KEY, name TEXT, username TEXT, promo TEXT, ts BIGINT, ref_by BIGINT, ref_bonus INTEGER DEFAULT 0, ref_rewarded INTEGER DEFAULT 0, lang TEXT DEFAULT 'ru');
CREATE TABLE IF NOT EXISTS agreements(user_id BIGINT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS categories(id SERIAL PRIMARY KEY, name TEXT, name_en TEXT);
CREATE TABLE IF NOT EXISTS products(id SERIAL PRIMARY KEY, cat_id INTEGER, name TEXT, name_en TEXT, price INTEGER, descr TEXT, descr_en TEXT, sizes TEXT, photo TEXT);
CREATE TABLE IF NOT EXISTS cart(user_id BIGINT, product_id INTEGER, size TEXT, qty INTEGER, PRIMARY KEY(user_id, product_id, size));
CREATE TABLE IF NOT EXISTS orders(id SERIAL PRIMARY KEY, user_id BIGINT, items TEXT, total INTEGER, discount INTEGER, promo TEXT, name TEXT, phone TEXT, address TEXT, status TEXT, preorder INTEGER, ts BIGINT);
CREATE TABLE IF NOT EXISTS promos(code TEXT PRIMARY KEY, percent INTEGER, uses INTEGER);
CREATE TABLE IF NOT EXISTS news(id SERIAL PRIMARY KEY, text TEXT, text_en TEXT, photo TEXT, ts BIGINT);
CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS reviews(id SERIAL PRIMARY KEY, user_id BIGINT, order_id INTEGER UNIQUE, rating INTEGER, text TEXT, name TEXT, status TEXT, reply TEXT, ts BIGINT, photo TEXT);
CREATE TABLE IF NOT EXISTS apps(id SERIAL PRIMARY KEY, user_id BIGINT, name TEXT, username TEXT, text TEXT, status TEXT, ts BIGINT);

ALTER TABLE orders ADD COLUMN IF NOT EXISTS payment_proof TEXT;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS proof_type TEXT;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS manager_price INTEGER;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS track TEXT;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS client_ok INTEGER DEFAULT 0;
ALTER TABLE cart ADD COLUMN IF NOT EXISTS ts BIGINT;

CREATE TABLE IF NOT EXISTS stock(product_id INTEGER, size TEXT, qty INTEGER, PRIMARY KEY(product_id, size));
CREATE TABLE IF NOT EXISTS order_items(order_id INTEGER, product_id INTEGER, size TEXT, qty INTEGER);
CREATE TABLE IF NOT EXISTS tickets(id SERIAL PRIMARY KEY, user_id BIGINT, status TEXT, ts BIGINT, last_ts BIGINT);
CREATE TABLE IF NOT EXISTS ticket_msgs(id SERIAL PRIMARY KEY, ticket_id INTEGER, sender TEXT, admin_id BIGINT, text TEXT, ts BIGINT);
CREATE TABLE IF NOT EXISTS stock_subs(user_id BIGINT, product_id INTEGER, size TEXT, PRIMARY KEY(user_id, product_id, size));
CREATE TABLE IF NOT EXISTS favorites(user_id BIGINT, product_id INTEGER, PRIMARY KEY(user_id, product_id));
CREATE TABLE IF NOT EXISTS blacklist(user_id BIGINT PRIMARY KEY, reason TEXT, ts BIGINT, until BIGINT);
ALTER TABLE blacklist ADD COLUMN IF NOT EXISTS until BIGINT;

CREATE TABLE IF NOT EXISTS admin_log(id SERIAL PRIMARY KEY, ts BIGINT, admin_id BIGINT, admin_name TEXT, action TEXT, details TEXT);
CREATE TABLE IF NOT EXISTS collections(id SERIAL PRIMARY KEY, name TEXT, name_en TEXT);
CREATE TABLE IF NOT EXISTS collection_items(coll_id INTEGER, product_id INTEGER, PRIMARY KEY(coll_id, product_id));
CREATE TABLE IF NOT EXISTS faq(id SERIAL PRIMARY KEY, q_ru TEXT, q_en TEXT, a_ru TEXT, a_en TEXT, keywords TEXT, ts BIGINT);
CREATE TABLE IF NOT EXISTS managers(user_id BIGINT PRIMARY KEY, perms TEXT, added_by BIGINT, ts BIGINT);
CREATE TABLE IF NOT EXISTS wishes(id SERIAL PRIMARY KEY, user_id BIGINT, text TEXT, ts BIGINT);

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'cart' AND column_name = 'seq') THEN
        ALTER TABLE cart ADD COLUMN seq BIGSERIAL;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'collection_items' AND column_name = 'seq') THEN
        ALTER TABLE collection_items ADD COLUMN seq BIGSERIAL;
    END IF;
END $$;
""")

# Фоновый поток: напоминание о брошенной корзине
def abandoned_cart_worker():
    while True:
        try:
            time.sleep(3600)
            now = int(time.time())
            rows = q("SELECT DISTINCT user_id FROM cart WHERE ts IS NOT NULL AND ts < ? AND ts > ?", (now - 6 * 3600, now - 72 * 3600))
            for (uid,) in rows:
                key = f"cart_remind_{uid}"
                last = setting(key)
                if last and now - int(last) < 24 * 3600:
                    continue
                lang = get_lang(uid)
                try:
                    bot.send_message(uid,
                        "🛒 Вы забыли товары в корзине.\nЗагляните, пока они на месте 💛" if lang == 'ru' else
                        "🛒 You left items in your cart.\nCome back while they're still available 💛",
                        reply_markup=ikb([[("🛒 Корзина" if lang=='ru' else "🛒 Cart", "menu_cart")]]))
                except Exception:
                    pass
                q("INSERT INTO settings VALUES(?,?) ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value", (key, str(now)))
        except Exception:
            traceback.print_exc()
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
                text = "⏰ Заказы без ответа > 3ч:\n" + "\n".join(f"#{i} — {esc(n)}" for i, n, _ in rows[:15])
                notify_admins(text, perm="orders")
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
        'terms_doc_btn': "📜 Документы", 'sup_btn': "🆘 Поддержка", 'adm_btn': "⚙️ Админ-панель", 'mgr_btn': "🧑‍💼 Панель менеджера", 'back_btn': "🔙 В меню",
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
        'terms_doc_btn': "📜 Documents", 'sup_btn': "🆘 Support", 'adm_btn': "⚙️ Admin Panel", 'mgr_btn': "🧑‍💼 Manager Panel", 'back_btn': "🔙 Menu",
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

for k, v in {"terms_ru": TERMS_RU, "terms_en": TERMS_EN, "agreement_ru": AGREEMENT_RU, "agreement_en": AGREEMENT_EN, "privacy_ru": PRIVACY_RU, "privacy_en": PRIVACY_EN, "hiring": "1", "maintenance": "0", "faq_auto": "1"}.items():
    q("INSERT INTO settings VALUES(?,?) ON CONFLICT (key) DO NOTHING", (k, v))

# Стартовые подборки (один раз) — переименовываются/удаляются в админке
if not q("SELECT 1 FROM settings WHERE key='seed_collections'"):
    for _n, _ne in [("🆕 Новинки", "🆕 New arrivals"), ("🔥 Хиты", "🔥 Bestsellers"), ("💸 Скидки", "💸 Sale")]:
        q("INSERT INTO collections(name,name_en) VALUES(?,?)", (_n, _ne))
    q("INSERT INTO settings VALUES('seed_collections','1') ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value")

# Стартовые автоответы (один раз): тексты взяты из логики самого бота и из «Условий»; правятся в админке
if not q("SELECT 1 FROM settings WHERE key='seed_faq'"):
    _now = int(time.time())
    for _row in [
        ("Как оплатить заказ?", "How do I pay for an order?", "оплат, реквизит, карт, перевод, чек",
         "После оформления менеджер подтверждает заказ и присылает реквизиты прямо в этот чат. Оплатите и отправьте чек (фото или PDF) в разделе «Профиль» — кнопка «📎 Чек» у заказа.",
         "After you place an order, a manager confirms it and sends payment details to this chat. Pay and send the receipt (photo or PDF) in the Profile section — the \"📎 Check\" button next to the order."),
        ("Сроки и стоимость доставки", "Delivery time and cost", "достав, срок, курьер, почт",
         "Сроки, стоимость и способ доставки согласуются индивидуально с менеджером после подтверждения заказа.",
         "Delivery time, cost and method are agreed individually with the manager after the order is confirmed."),
        ("Как отследить заказ?", "How can I track my order?", "трек, отследить, где заказ, где мой, посылк",
         "Когда заказ будет отправлен, бот пришлёт одним сообщением статус и трек-номер. Статусы и трек всегда видны в разделе «Профиль».",
         "When your order ships, the bot sends the status and tracking number in one message. You can always see them in the Profile section."),
        ("Как заказать вещь, которой нет в каталоге?", "How do I order an item that is not in the catalog?", "под заказ, нет в каталоге, найти вещь",
         "Откройте «🧵 Под заказ»: отправьте фото, название, размер и бюджет — менеджер свяжется с вами.",
         "Open \"🧵 Custom Order\": send a photo, name, size and budget — a manager will contact you."),
        ("Возврат и обмен", "Returns and exchanges", "возврат, вернуть, обмен",
         "Возврат и обмен проходят в соответствии с Законом РФ «О защите прав потребителей». Подробности — «📜 Документы» → «📦 Условия».",
         "Returns and exchanges follow the Consumer Protection Law. Details: \"📜 Documents\" → \"📦 Terms\"."),
        ("Как применить промокод?", "How do I use a promo code?", "промокод, промо, скидк, купон",
         "Откройте «🛒 Корзина», нажмите «🎟 Промокод» и введите код — скидка применится к сумме заказа.",
         "Open \"🛒 Cart\", tap \"🎟 Promo\" and enter the code — the discount is applied to your order total."),
    ]:
        q("INSERT INTO faq(q_ru,q_en,keywords,a_ru,a_en,ts) VALUES(?,?,?,?,?,?)", (_row[0], _row[1], _row[2], _row[3], _row[4], _now))
    q("INSERT INTO settings VALUES('seed_faq','1') ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value")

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

# ====================== ЖУРНАЛ ДЕЙСТВИЙ АДМИНОВ ======================
LOG_TITLES = {
    "order_status": "📦 Статус заказа", "order_track": "🚚 Трек", "order_ship": "🚚 Отправка без трека",
    "order_price": "💵 Цена заказа", "order_req": "💳 Реквизиты",
    "reply": "💬 Ответ клиенту", "ban": "🚫 Бан", "unban": "✅ Разбан",
    "category_add": "➕ Категория", "category_del": "🗑 Категория", "product_add": "➕ Товар", "product_del": "🗑 Товар",
    "price": "✏️ Цена товара", "stock": "📦 Остатки", "promo_add": "🎟 Промокод", "promo_del": "🗑 Промокод", "promo_edit": "✏️ Промокод",
    "welcome_promo": "🎁 Приветств. промо", "news": "📰 Новость", "broadcast": "📢 Рассылка", "text": "📜 Текст",
    "review": "⭐ Отзыв", "app": "💼 Заявка", "hiring": "💼 Набор", "maintenance": "🛠 Техработы",
    "export": "📥 Экспорт заказов", "backup": "💾 Бэкап", "excel": "📥 Загрузка из Excel",
    "collection": "⭐ Подборка", "faq": "❓ Автоответ", "faq_auto": "🤖 Автоответы вкл/выкл",
    "restore": "♻️ Восстановление из бэкапа", "manager_add": "👔 Менеджер добавлен",
    "manager_perm": "👔 Права менеджера", "manager_del": "👔 Менеджер снят",
}
# ====================== МЕНЕДЖЕРЫ: ПРАВА ======================
# Какие права админ может выдать менеджеру (ключ -> название)
MGR_PERMS = {
    "orders":  "📦 Заказы",
    "support": "💬 Обращения клиентов",
    "reviews": "⭐ Отзывы",
    "users":   "👥 Пользователи",
    "apps":    "💼 Заявки",
    "stock":   "📦 Остатки",
    "stats":   "📊 Статистика",
}
MGR_DEFAULT = "orders,support"
# кнопка админ-панели (adm:X) -> какое право нужно менеджеру
ADM_PERM = {"orders": "orders", "users": "users", "reviews": "reviews",
            "apps": "apps", "stock": "stock", "stats": "stats"}

def mgr_perms(uid):
    """None — не менеджер; иначе множество выданных прав."""
    r = q("SELECT perms FROM managers WHERE user_id=?", (uid,))
    if not r: return None
    return {x for x in (r[0][0] or "").split(",") if x}

def is_staff(uid):
    return uid in ADMINS or mgr_perms(uid) is not None

def can(uid, *perms):
    """Админ может всё. Менеджер — если у него есть хотя бы одно из перечисленных прав."""
    if uid in ADMINS: return True
    p = mgr_perms(uid)
    return bool(p) and any(x in p for x in perms)

def staff_ids(perm=None):
    ids = list(ADMINS)
    if perm:
        for uid_, perms in q("SELECT user_id, perms FROM managers"):
            if uid_ not in ids and perm in (perms or "").split(","): ids.append(uid_)
    return ids

LOG_PAGE = 12

def log_action(uid, action, details=""):
    """Записать действие админа в журнал. Никогда не роняет основной код."""
    try:
        r = q("SELECT name FROM users WHERE id=?", (uid,))
        name = (r[0][0] if r and r[0][0] else "") or ""
        qi("INSERT INTO admin_log(ts,admin_id,admin_name,action,details) VALUES(?,?,?,?,?)",
           (int(time.time()), uid, name, action, str(details)[:500]))
    except Exception:
        traceback.print_exc()

def pname(pid):
    r = q("SELECT name FROM products WHERE id=?", (pid,))
    return r[0][0] if r and r[0][0] else f"#{pid}"

def log_view(offset=0):
    total = q("SELECT COUNT(*) FROM admin_log")[0][0]
    rows = q("SELECT ts,admin_id,admin_name,action,details FROM admin_log ORDER BY id DESC LIMIT ? OFFSET ?", (LOG_PAGE, offset))
    back = [("🔙 Админ-панель", "menu_adm")]
    if not rows:
        return "🧾 <b>Журнал действий</b>\n\nПока пусто.", ikb([back])
    lines = []
    for ts, aid, an, act, det in rows:
        when = time.strftime("%d.%m %H:%M", time.localtime(ts))
        who = esc(an or aid)
        line = f"<b>{when}</b> · {who} (<code>{aid}</code>)\n{LOG_TITLES.get(act, esc(act))}"
        if det: line += f": {esc(det[:120])}"
        lines.append(line)
    text = f"🧾 <b>Журнал действий</b> ({offset + 1}–{offset + len(rows)} из {total})\n\n" + "\n\n".join(lines)
    nav = []
    if offset + LOG_PAGE < total: nav.append(("⬅️ Старее", f"lg:{offset + LOG_PAGE}"))
    if offset > 0: nav.append(("Новее ➡️", f"lg:{max(offset - LOG_PAGE, 0)}"))
    kb = ([nav] if nav else []) + [[("📥 Скачать весь журнал", "lg:file")], back]
    return text, ikb(kb)

def export_log_file():
    sio = io.StringIO(); w = csv.writer(sio, delimiter=";")
    w.writerow(["Дата", "ID админа", "Админ", "Действие", "Детали"])
    for ts, aid, an, act, det in q("SELECT ts,admin_id,admin_name,action,details FROM admin_log ORDER BY id DESC"):
        w.writerow([time.strftime("%d.%m.%Y %H:%M:%S", time.localtime(ts)), aid, _safe_cell(an or ""),
                    LOG_TITLES.get(act, act), _safe_cell(det or "")])
    bio = io.BytesIO(sio.getvalue().encode("utf-8-sig")); bio.name = f"admin_log_{time.strftime('%Y%m%d_%H%M')}.csv"
    return bio

# ====================== СТАТУС ЗАКАЗА + ТРЕК ОДНИМ СООБЩЕНИЕМ ======================
SHIP_WAIT = set()   # заказы, у которых статус «Отправлен» ждёт трек, чтобы уйти клиенту одним сообщением
SHIP_WAIT_SECONDS = 15 * 60

def notify_order_status(oid):
    """Одно сообщение клиенту: текущий статус заказа (+ трек, если он есть)."""
    r = q("SELECT user_id,status,track FROM orders WHERE id=?", (oid,))
    if not r: return
    cu, st_, track = r[0]
    ru = get_lang(cu) == 'ru'
    text = f"📦 Заказ #{oid}: {get_stat(cu, st_)}" if ru else f"📦 Order #{oid}: {get_stat(cu, st_)}"
    if track:
        text += (f"\n🚚 Трек-номер: <code>{esc(track)}</code>\n<i>Нажмите на номер, чтобы скопировать.</i>" if ru else
                 f"\n🚚 Tracking number: <code>{esc(track)}</code>\n<i>Tap the number to copy it.</i>")
    safe_send(cu, text)

def _ship_fallback(admin_uid, oid):
    """Если менеджер не ввёл трек за 15 минут — клиент всё равно узнаёт, что заказ отправлен."""
    if oid not in SHIP_WAIT: return
    SHIP_WAIT.discard(oid)
    st_ = S.get(admin_uid)
    if st_ and st_.get("s") == "set_track" and st_.get("oid") == oid: S.pop(admin_uid, None)
    r = q("SELECT status FROM orders WHERE id=?", (oid,))
    if r and r[0][0] == "ship":
        notify_order_status(oid)
        safe_send(admin_uid, f"⏱ Трек по заказу #{oid} не введён за {SHIP_WAIT_SECONDS // 60} мин — клиенту отправлен только статус. "
                             f"Трек можно добавить кнопкой «🚚 Трек» в карточке заказа — клиент получит новое сообщение.")

def ship_wait_start(admin_uid, oid):
    SHIP_WAIT.add(oid)
    tm = threading.Timer(SHIP_WAIT_SECONDS, _ship_fallback, (admin_uid, oid)); tm.daemon = True; tm.start()

# ====================== АВТООТВЕТЫ (FAQ) ======================
FAQ_PENDING = {}   # uid -> {"text":..., "ts":...}: вопрос клиента, который можно переслать менеджеру, если автоответ не помог

def _fold(s): return re.sub(r"\s+", " ", (s or "").lower().replace("ё", "е")).strip()

def faq_match(text):
    """Находит автоответ по ключевым словам (подстрока, поэтому достаточно корней слов)."""
    tl = _fold(text)
    if len(tl) < 3 or len(tl) > 300: return None
    best, best_n = None, 0
    for row in q("SELECT id,q_ru,q_en,a_ru,a_en,keywords FROM faq ORDER BY id"):
        kws = [k.strip() for k in re.split(r"[,;\n]+", _fold(row[5])) if k.strip()]
        n = sum(1 for k in kws if k in tl)
        if n > best_n: best, best_n = row, n
    return best

def ticket_open(uid):
    """Открытое обращение клиента (или новое)."""
    r = q("SELECT id FROM tickets WHERE user_id=? AND status='open' ORDER BY id DESC LIMIT 1", (uid,))
    if r: return r[0][0]
    now = int(time.time())
    return qi("INSERT INTO tickets(user_id,status,ts,last_ts) VALUES(?,'open',?,?)", (uid, now, now))

def ticket_log(tid, sender, admin_id, text):
    now = int(time.time())
    q("INSERT INTO ticket_msgs(ticket_id,sender,admin_id,text,ts) VALUES(?,?,?,?,?)", (tid, sender, admin_id, (text or "")[:3000], now))
    q("UPDATE tickets SET last_ts=? WHERE id=?", (now, tid))

def ticket_history_text(tid, limit=15):
    t_ = q("SELECT user_id,status FROM tickets WHERE id=?", (tid,))
    if not t_: return "Обращение не найдено"
    rows = q("SELECT sender,text,ts FROM ticket_msgs WHERE ticket_id=? ORDER BY id DESC LIMIT ?", (tid, limit))[::-1]
    lines = []
    for snd, tx, ts in rows:
        when = time.strftime("%d.%m %H:%M", time.localtime(ts))
        who = "👤 Клиент" if snd == "c" else "🧑‍💼 Менеджер"
        lines.append(f"<b>{when}</b> {who}:\n{esc((tx or '')[:300])}")
    st_ = "🟢 открыто" if t_[0][1] == "open" else "⚪️ закрыто"
    return f"🎫 <b>Обращение #{tid}</b> ({st_})\nКлиент: <code>{t_[0][0]}</code>\n\n" + ("\n\n".join(lines) or "Сообщений нет")

def support_to_admins(uid, first_name, username, text, photo=None, order_ref=None):
    un = f"@{username}" if username else "—"
    extra = f"\n📦 По заказу #{order_ref}" if order_ref else ""
    tid = ticket_open(uid)
    ticket_log(tid, "c", None, (text or "") + (" [фото]" if photo and not text else "") + (f" (заказ #{order_ref})" if order_ref else ""))
    notify_admins(
        f"🆘 <b>Сообщение от клиента</b> · 🎫 #{tid}\n👤 {esc(first_name)} ({esc(un)})\nID: <code>{uid}</code>{extra}\n\n{esc((text or '')[:2500])}",
        ikb([[("💬 Ответить", f"reply:{uid}:{tid}")],
             [("📜 История", f"th:{tid}"), ("✅ Закрыть", f"tc:{tid}")]]), photo, perm="support")
    return tid

def faq_admin_view():
    rows = q("SELECT id,q_ru,keywords FROM faq ORDER BY id")
    on = setting("faq_auto") != "0"
    text = ("❓ <b>Автоответы</b>\n\nКлиент видит вопросы в «🆘 Поддержка». Если он пишет в поддержку сам и в тексте есть "
            "ключевые слова — бот сразу отвечает и предлагает позвать менеджера, если ответ не подошёл.\n\n")
    if rows:
        text += "\n".join(f"{n}. <b>{esc(qr)}</b>\n   🔑 {esc(kw)}" for n, (i, qr, kw) in enumerate(rows, 1))
    else:
        text += "Пока нет ни одного автоответа."
    kb = [[(f"🗑 {n}. {(qr or '')[:28]}", f"fa:del:{i}")] for n, (i, qr, kw) in enumerate(rows, 1)]
    kb.append([("➕ Добавить автоответ", "fa:add")])
    kb.append([("🤖 Автоответ на вопросы: " + ("ВКЛ ✅" if on else "ВЫКЛ ⛔"), "fa:tg")])
    kb.append([("🔙 Админ-панель", "menu_adm")])
    return text, ikb(kb)

# ====================== ПОДБОРКИ ======================
COL_PAGE = 40

def cols_admin_view():
    rows = q("SELECT c.id,c.name,(SELECT COUNT(*) FROM collection_items i WHERE i.coll_id=c.id) FROM collections c ORDER BY c.id")
    kb = [[(f"{n} ({cnt})", f"cm:{i}:0")] for i, n, cnt in rows]
    kb.append([("➕ Новая подборка", "cm:new")])
    kb.append([("🔙 Админ-панель", "menu_adm")])
    text = ("⭐ <b>Подборки</b>\n\nКлиенты видят их в «🛍 Каталог» над категориями (пустые подборки скрыты). "
            "Выберите подборку, чтобы отметить в ней товары.")
    return text, ikb(kb)

def col_admin_view(cid, page=0):
    r = q("SELECT name FROM collections WHERE id=?", (cid,))
    if not r: return None, None
    total = q("SELECT COUNT(*) FROM products")[0][0]
    prods = q("SELECT id,name FROM products ORDER BY id DESC LIMIT ? OFFSET ?", (COL_PAGE, page * COL_PAGE))
    inside = {x[0] for x in q("SELECT product_id FROM collection_items WHERE coll_id=?", (cid,))}
    kb = [[(("✅ " if pid in inside else "▫️ ") + (n or "")[:32], f"ct:{cid}:{pid}:{page}")] for pid, n in prods]
    nav = []
    if page > 0: nav.append(("⬅️", f"cm:{cid}:{page - 1}"))
    if (page + 1) * COL_PAGE < total: nav.append(("➡️", f"cm:{cid}:{page + 1}"))
    if nav: kb.append(nav)
    kb.append([("🧹 Очистить", f"cm:{cid}:clr"), ("🗑 Удалить подборку", f"cm:{cid}:del")])
    kb.append([("🔙 К подборкам", "adm:cols")])
    text = f"⭐ <b>{esc(r[0][0])}</b>\nТоваров в подборке: {len(inside)}\n\nНажимайте на товар: ✅ — в подборке, ▫️ — нет."
    if not prods: text += "\n\nТоваров пока нет."
    return text, ikb(kb)

# ====================== МАССОВАЯ ЗАГРУЗКА ИЗ EXCEL ======================
XL_MAX_ROWS = 2000
XL_COLS = [("Категория", "cat"), ("Категория EN", "cat_en"), ("Название", "name"), ("Название EN", "name_en"),
           ("Цена", "price"), ("Описание", "descr"), ("Описание EN", "descr_en"), ("Размеры", "sizes"),
           ("Остатки", "stock"), ("Фото", "photo"), ("Подборки", "cols")]
XL_ALIASES = {_h.lower(): _t for _h, _t in XL_COLS}
XL_ALIASES.update({"category": "cat", "category en": "cat_en", "name": "name", "товар": "name", "name en": "name_en",
                   "price": "price", "description": "descr", "description en": "descr_en", "sizes": "sizes",
                   "stock": "stock", "photo": "photo", "collections": "cols"})
XL_PENDING = {}   # uid -> разобранный файл, ждёт подтверждения «Применить»

XL_HELP = ("📥 <b>Массовая загрузка из Excel</b>\n\n"
           "1. Ниже файл с текущим каталогом (если каталог пуст — с примером).\n"
           "2. Измените или добавьте строки, сохраните как <b>.xlsx</b> (подойдёт и .csv).\n"
           "3. Отправьте файл сюда. Перед записью я покажу, что изменится.\n\n"
           "<b>Правила</b>\n"
           "• Товар определяется парой <b>Категория + Название</b>. Изменили название — создастся новый товар.\n"
           "• Обязательны Категория и Название; Цена нужна для новых товаров.\n"
           "• Пустая ячейка = «не менять».\n"
           "• Размеры — через запятую: <code>S, M, L</code> (или «-», если размеров нет).\n"
           "• Остатки: <code>S:5, M:0, L:3</code>. 0 = нет в наличии. Размер, которого нет в ячейке, — без лимита. "
           "Без размеров: <code>-:5</code> или просто <code>5</code>. «-» — снять лимит.\n"
           "• Фото — ссылка на картинку (https://…) или file_id; загрузить фото из Telegram через Excel нельзя.\n"
           "• Подборки — названия через запятую: <code>Новинки, Хиты</code>. Товар добавится в них (убрать — в «⭐ Подборки»).\n"
           "• Строки, где название начинается с «ПРИМЕР», пропускаются.\n\n"
           "/cancel — отмена")

def _xcell(v):
    if v is None: return ""
    if isinstance(v, float) and v.is_integer(): return str(int(v))
    return str(v).strip()

def xl_catalog_file():
    """Файл «каталог в формате загрузки»: его можно править и отправлять обратно."""
    head = [h for h, _ in XL_COLS]
    prods = q("""SELECT c.name,c.name_en,p.id,p.name,p.name_en,p.price,p.descr,p.descr_en,p.sizes,p.photo
                 FROM products p LEFT JOIN categories c ON c.id=p.cat_id ORDER BY c.id,p.id""")
    stock, cols = {}, {}
    for pid, sz, qt in q("SELECT product_id,size,qty FROM stock"): stock.setdefault(pid, []).append(f"{sz}:{qt}")
    for pid, n in q("SELECT i.product_id,c.name FROM collection_items i JOIN collections c ON c.id=i.coll_id"): cols.setdefault(pid, []).append(n)
    data = [[cn or "", cne or "", name or "", ne or "", price, d_ or "", de or "", sz or "-",
             ", ".join(stock.get(pid, [])), ph or "", ", ".join(cols.get(pid, []))]
            for cn, cne, pid, name, ne, price, d_, de, sz, ph in prods]
    if not data:
        data = [["Футболки", "T-shirts", "ПРИМЕР Футболка (удалите эту строку)", "Example T-shirt", 1990, "Хлопок 100%",
                 "100% cotton", "S, M, L", "S:5, M:3, L:0", "", "Новинки, Хиты"]]
    stamp = time.strftime("%Y%m%d_%H%M")
    try:
        import openpyxl
        wb = openpyxl.Workbook(); ws = wb.active; ws.title = "Товары"
        ws.append(head)
        for r in data: ws.append([_safe_cell(x) if isinstance(x, str) else x for x in r])
        for col, w in zip("ABCDEFGHIJK", [16, 14, 32, 24, 9, 36, 30, 14, 20, 30, 20]): ws.column_dimensions[col].width = w
        for row in ws.iter_rows(min_row=2, max_row=max(len(data) + 300, 400), min_col=8, max_col=11):
            for cell in row: cell.number_format = "@"   # текстовый формат: Excel не превратит «42:5» во время
        ws.freeze_panes = "A2"
        bio = io.BytesIO(); wb.save(bio); bio.seek(0); bio.name = f"catalog_{stamp}.xlsx"
        return bio
    except ImportError:
        sio = io.StringIO(); w = csv.writer(sio, delimiter=";"); w.writerow(head); w.writerows(data)
        bio = io.BytesIO(sio.getvalue().encode("utf-8-sig")); bio.name = f"catalog_{stamp}.csv"
        return bio

def xl_read_rows(data, filename):
    """Файл -> список строк (списки строк). .xlsx читается openpyxl, .csv — csv-модулем."""
    if (filename or "").lower().endswith(".csv"):
        try: s = data.decode("utf-8-sig")
        except UnicodeDecodeError: s = data.decode("cp1251")
        first = s.splitlines()[0] if s.strip() else ""
        delim = max(";,\t", key=first.count)
        return [[(c or "").strip() for c in r] for r in csv.reader(io.StringIO(s), delimiter=delim)]
    import openpyxl   # ImportError обрабатывает вызывающий код
    wb = openpyxl.load_workbook(io.BytesIO(data), read_only=True, data_only=True)
    try:
        out = []
        for r in wb.worksheets[0].iter_rows(values_only=True):
            out.append([_xcell(v) for v in r])
            if len(out) > XL_MAX_ROWS + 50 and not any(out[-1]): break
        return out
    finally:
        wb.close()

def _parse_price(s):
    s = str(s).replace("\xa0", "").replace(" ", "").replace(",", ".").replace("₽", "").lower().replace("руб.", "").replace("руб", "")
    try: v = int(round(float(s)))
    except ValueError: return None
    return v if v > 0 else None

def _parse_stock(s, sizes):
    s = s.strip()
    if s == "-": return {}
    canon = {x.lower(): x for x in sizes}
    if isnum(s):
        if sizes != ["-"]: raise ValueError("остатки по размерам укажите так: S:5, M:3")
        return {"-": int(s)}
    out = {}
    for part in re.split(r"[,\n;]+", s):
        if not part.strip(): continue
        if ":" not in part: raise ValueError(f"остатки: «{part.strip()}» — нужен формат S:5")
        k, v = part.rsplit(":", 1); k, v = k.strip(), v.strip()
        if not isnum(v): raise ValueError(f"остатки: «{part.strip()}» — после «:» нужно целое число")
        if k.lower() not in canon: raise ValueError(f"остатки: размера «{k}» нет в колонке «Размеры» ({', '.join(sizes)})")
        out[canon[k.lower()]] = int(v)
    return out

def xl_parse(rows):
    """Строки файла -> (plan, errors, skipped). Ничего не пишет в базу."""
    if not rows: raise ValueError("Файл пустой.")
    hdr = [XL_ALIASES.get(_fold(h)) for h in rows[0]]
    if "cat" not in hdr or "name" not in hdr:
        raise ValueError("Не нашёл колонки «Категория» и «Название» в первой строке. Скачайте шаблон кнопкой «📥 Загрузка Excel».")
    body = [r for r in rows[1:] if any(str(x).strip() for x in r)]
    if len(body) > XL_MAX_ROWS: raise ValueError(f"Слишком много строк ({len(body)}). За один раз — не больше {XL_MAX_ROWS}.")
    cats = {norm(n): i for i, n in q("SELECT id,name FROM categories")}
    prods = {(cid, (n or "").strip().lower()): (sizes or "-") for cid, n, sizes in q("SELECT cat_id,name,sizes FROM products")}
    plan, errors, seen, skipped = [], [], set(), 0
    for ln, r in enumerate(rows[1:], start=2):
        if not any(str(x).strip() for x in r): continue
        rec = {tag: _xcell(r[i]) for i, tag in enumerate(hdr) if tag and i < len(r)}
        name, cat = rec.get("name", "").strip(), rec.get("cat", "").strip()
        if name.upper().startswith("ПРИМЕР"): skipped += 1; continue
        if not name or not cat: errors.append((ln, "не заполнены Категория или Название")); continue
        key = (norm(cat), name.lower())
        if key in seen: errors.append((ln, f"дубль: «{name}» в категории «{cat}» уже есть выше в файле")); continue
        cid = cats.get(norm(cat))
        old_sizes = prods.get((cid, name.lower())) if cid else None
        exist = old_sizes is not None
        price = None
        if rec.get("price"):
            price = _parse_price(rec["price"])
            if price is None: errors.append((ln, f"цена «{rec['price']}» — нужно число больше 0")); continue
        if not exist and price is None: errors.append((ln, f"«{name}»: у нового товара нужна цена")); continue
        sizes = None
        if rec.get("sizes"):
            parts = [x.strip() for x in re.split(r"[,;]+", rec["sizes"]) if x.strip()]
            if any(":" in x for x in parts): errors.append((ln, "в размерах нельзя двоеточие")); continue
            sizes = ",".join(parts) or "-"
        eff = sizes if sizes is not None else (old_sizes if exist else "-")
        stock = None
        if rec.get("stock"):
            try: stock = _parse_stock(rec["stock"], prod_sizes(eff))
            except ValueError as e: errors.append((ln, str(e))); continue
        photo = None
        if rec.get("photo"):
            toks = [x for x in re.split(r"[\s;,]+", rec["photo"]) if x]
            if any(not (re.match(r"^https?://\S+$", x) or re.match(r"^[A-Za-z0-9_\-]{20,}$", x)) for x in toks):
                errors.append((ln, "фото: нужна ссылка https://… или file_id")); continue
            photo = ",".join(toks)
        cols = [x.strip() for x in re.split(r"[,;\n]+", rec.get("cols", "")) if x.strip()]
        seen.add(key)
        plan.append(dict(ln=ln, cat=cat, cat_en=rec.get("cat_en", ""), name=name, name_en=rec.get("name_en", ""), price=price,
                         descr=rec.get("descr", ""), descr_en=rec.get("descr_en", ""), sizes=sizes, stock=stock,
                         photo=photo, cols=cols, exist=exist, new_cat=cid is None))
    return plan, errors, skipped

def xl_apply(plan):
    """Записывает разобранный файл ОДНОЙ транзакцией: либо всё, либо ничего."""
    stats = dict(created=0, updated=0, cats=0, newcols=0, new_ids=[])
    restock, drops = [], []
    with lock:
        if db is None or db.closed: _connect()
        db.autocommit = False          # одна транзакция: либо всё, либо ничего
        try:
            cur = db.cursor()
            def ex(sql, args=()):
                sql_, a_ = _prep(sql, args); cur.execute(sql_, a_); return cur
            def ins(sql, args=()):
                sql_, a_ = _prep(sql, args); cur.execute(sql_ + " RETURNING id", a_); return cur.fetchone()[0]
            cats = {norm(n): i for i, n in ex("SELECT id,name FROM categories").fetchall()}
            prods = {(cid, (n or "").strip().lower()): pid for pid, cid, n in ex("SELECT id,cat_id,name FROM products").fetchall()}
            colls = {norm(n): i for i, n in ex("SELECT id,name FROM collections").fetchall()}
            for p in plan:
                ck = norm(p["cat"])
                if ck not in cats:
                    cats[ck] = ins("INSERT INTO categories(name,name_en) VALUES(?,?)", (p["cat"], p["cat_en"] or p["cat"]))
                    stats["cats"] += 1
                elif p["cat_en"]:
                    ex("UPDATE categories SET name_en=? WHERE id=?", (p["cat_en"], cats[ck]))
                cid = cats[ck]
                key = (cid, p["name"].lower())
                if key in prods:
                    pid = prods[key]
                    old_price = ex("SELECT price FROM products WHERE id=?", (pid,)).fetchone()[0]
                    sets, args = [], []
                    for col in ("price", "name_en", "descr", "descr_en", "sizes", "photo"):
                        if p[col] not in (None, ""): sets.append(f"{col}=?"); args.append(p[col])
                    if sets: ex(f"UPDATE products SET {', '.join(sets)} WHERE id=?", (*args, pid))
                    stats["updated"] += 1
                    if p["price"] is not None and old_price and p["price"] < old_price: drops.append((pid, old_price, p["price"]))
                else:
                    pid = ins("INSERT INTO products(cat_id,name,name_en,price,descr,descr_en,sizes,photo) VALUES(?,?,?,?,?,?,?,?)",
                                     (cid, p["name"], p["name_en"] or "", p["price"], p["descr"] or "", p["descr_en"] or "",
                                      p["sizes"] or "-", p["photo"] or None))
                    prods[key] = pid; stats["created"] += 1; stats["new_ids"].append(pid)
                if p["stock"] is not None:
                    old = dict(ex("SELECT size,qty FROM stock WHERE product_id=?", (pid,)).fetchall())
                    ex("DELETE FROM stock WHERE product_id=?", (pid,))
                    for k_, v_ in p["stock"].items(): ex("INSERT INTO stock VALUES(?,?,?)", (pid, k_, v_))
                    if any(v_ > 0 and old.get(k_, 1) <= 0 for k_, v_ in p["stock"].items()): restock.append(pid)
                for cn in p["cols"]:
                    k2 = norm(cn)
                    if k2 not in colls:
                        colls[k2] = ins("INSERT INTO collections(name,name_en) VALUES(?,?)", (cn, cn))
                        stats["newcols"] += 1
                    ex("INSERT INTO collection_items(coll_id, product_id) VALUES(?,?) ON CONFLICT (coll_id, product_id) DO NOTHING", (colls[k2], pid))
            db.commit()
        except Exception:
            try: db.rollback()
            except Exception: pass
            raise
        finally:
            try: db.autocommit = True
            except Exception: pass
    if restock or drops:   # уведомления «снова в наличии» / «подешевел» — по очереди, чтобы не упереться в лимиты Telegram
        def _notify():
            for pid in restock: notify_fav_bg(pid, "stock").join()
            for pid, o, n in drops: notify_fav_bg(pid, "price", o, n).join()
        threading.Thread(target=_notify, daemon=True).start()
    return stats

def xl_preview_text(fname, plan, errors, skipped):
    created = sum(1 for p in plan if not p["exist"])
    updated = len(plan) - created
    new_cats = sorted({norm(p["cat"]): p["cat"] for p in plan if p["new_cat"]}.values())   # «Худи» и «худи» — одна категория
    with_stock = sum(1 for p in plan if p["stock"] is not None)
    text = (f"📥 <b>Файл прочитан:</b> {esc(fname)}\n\n"
            f"➕ Новых товаров: <b>{created}</b>\n✏️ Обновится: <b>{updated}</b>\n📦 С остатками: {with_stock}\n")
    if new_cats: text += f"📁 Новые категории: {esc(', '.join(new_cats[:10]))}{'…' if len(new_cats) > 10 else ''}\n"
    if skipped: text += f"⏭ Примеров пропущено: {skipped}\n"
    if errors:
        text += f"\n⚠️ <b>Ошибок: {len(errors)}</b> — эти строки будут пропущены:\n"
        text += "\n".join(f"• строка {ln}: {esc(msg)}" for ln, msg in errors[:10])
        if len(errors) > 10: text += f"\n…и ещё {len(errors) - 10}"
    text += "\n\nПрименить?"
    return text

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

def esc(x): return html.escape(str(x if x is not None else ""), quote=False)

def _html_cut(s, limit=1000):
    """Обрезает HTML так, чтобы не рвать теги/entity — иначе Telegram: can't parse entities."""
    s = s or ""
    if len(s) <= limit:
        return s
    cut = s[:limit]
    lt, gt = cut.rfind("<"), cut.rfind(">")
    if lt > gt:
        cut = cut[:lt]
    amp = cut.rfind("&")
    if amp != -1 and ";" not in cut[amp:]:
        cut = cut[:amp]
    cut = cut.rstrip()
    for tag in ("b", "i", "code", "pre", "a"):
        opens = len(re.findall(rf"<{tag}\b", cut, flags=re.I))
        closes = len(re.findall(rf"</{tag}>", cut, flags=re.I))
        if opens > closes:
            cut += f"</{tag}>" * (opens - closes)
    return cut + "…"


def isnum(x): return x.isascii() and x.isdigit()

def sz_label(sz): return "" if sz == "-" else f" ({esc(sz)})"

ACTIVE_BAN_SQL = "SELECT user_id FROM blacklist WHERE until IS NULL OR until > EXTRACT(EPOCH FROM NOW())::INTEGER"
FLOOD = {}   # uid -> список времён последних действий
DURATIONS = [("1 час", 3600), ("1 день", 86400), ("7 дней", 7 * 86400), ("30 дней", 30 * 86400), ("Навсегда", 0)]

def is_banned(uid):
    """Возвращает (reason, until) если бан действует; истёкший бан снимается автоматически."""
    r = q("SELECT reason, until FROM blacklist WHERE user_id=?", (uid,))
    if not r: return None
    if r[0][1] and r[0][1] <= time.time():
        q("DELETE FROM blacklist WHERE user_id=?", (uid,))
        return None
    return r[0]

def ban_text(uid, r):
    ru = get_lang(uid) == 'ru'
    reason, until = r
    when = time.strftime("%d.%m.%Y %H:%M", time.localtime(until)) if until else None
    if ru:
        t_ = "🚫 <b>Доступ к боту ограничен</b>\n" + (f"До: {when}\n" if when else "Срок: бессрочно\n")
        if reason: t_ += f"Причина: {esc(reason)}\n"
        t_ += "\nЕсли это ошибка — можно подать обжалование."
    else:
        t_ = "🚫 <b>Your access is restricted</b>\n" + (f"Until: {when}\n" if when else "Duration: permanent\n")
        if reason: t_ += f"Reason: {esc(reason)}\n"
        t_ += "\nIf this is a mistake, you can appeal."
    return t_

def send_ban_notice(chat, uid, r):
    ru = get_lang(uid) == 'ru'
    bot.send_message(chat, ban_text(uid, r), parse_mode="HTML",
                     reply_markup=ikb([[("📩 Обжаловать" if ru else "📩 Appeal", "appeal")]]))

def apply_ban(target, secs, reason):
    now = int(time.time())
    q("INSERT INTO blacklist(user_id, reason, ts, until) VALUES(?,?,?,?) ON CONFLICT (user_id) DO UPDATE SET reason=EXCLUDED.reason, ts=EXCLUDED.ts, until=EXCLUDED.until",
      (target, reason or "", now, now + secs if secs else None))
    S.pop(target, None)
    r = is_banned(target)
    if r:
        try: send_ban_notice(target, target, r)
        except Exception: pass

def dur_label(secs):
    for n_, v_ in DURATIONS:
        if v_ == secs: return n_
    return f"{secs // 3600} ч."

def flood_hit(uid, limit=20, window=10):
    """True, если пользователь шлёт слишком много действий (>limit за window секунд)."""
    now = time.time()
    lst = [t_ for t_ in FLOOD.get(uid, []) if now - t_ < window]
    lst.append(now); FLOOD[uid] = lst
    return len(lst) > limit

def auto_ban_flood(uid, name=""):
    apply_ban(uid, 3600, "Флуд (авто-бан)")
    notify_admins(f"🤖 Авто-бан на 1 час за флуд: {esc(name)} (id <code>{uid}</code>)", ikb([[("✅ Разбанить", f"unban:{uid}")]]))

def guard_cb(fn):
    """Любая ошибка в обработчике кнопки -> пользователь получает ответ, а не вечную крутилку."""
    def w(c):
        uid = c.from_user.id
        try:
            try: touch_user(c.from_user)
            except Exception: traceback.print_exc()
            if not is_staff(uid):
                if setting("maintenance") == "1":
                    bot.answer_callback_query(c.id, "🛠 Технические работы", show_alert=True); return
                if is_banned(uid) and c.data != "appeal":
                    bot.answer_callback_query(c.id, "🚫 Доступ ограничен", show_alert=True); return
                if flood_hit(uid):
                    auto_ban_flood(uid, c.from_user.first_name)
                    bot.answer_callback_query(c.id, "🚫"); return
            fn(c)
        except Exception:
            traceback.print_exc()
            try: bot.answer_callback_query(c.id, "⚠️ Ошибка, попробуйте ещё раз")
            except Exception: pass
    w.__name__ = fn.__name__
    return w

def guard_msg(fn):
    def w(m):
        try: fn(m)
        except Exception:
            traceback.print_exc()
            try: bot.send_message(m.chat.id, "⚠️ Что-то пошло не так, попробуйте ещё раз.")
            except Exception: pass
    w.__name__ = fn.__name__
    return w

_SEEN = {}   # uid -> (имя, username), которые уже записаны в базу
def touch_user(u):
    """Держит в базе актуальные имя и @username (пишет только если что-то изменилось)."""
    key = (u.first_name, u.username)
    if _SEEN.get(u.id) == key: return
    q("INSERT INTO users(id,name,username,ts) VALUES(?,?,?,?) ON CONFLICT (id) DO UPDATE SET name=EXCLUDED.name, username=EXCLUDED.username, ts=COALESCE(users.ts, EXCLUDED.ts)",
      (u.id, u.first_name, u.username, int(time.time())))
    _SEEN[u.id] = key

def reg(m):
    u = m.from_user
    q("INSERT INTO users(id,name,username,ts) VALUES(?,?,?,?) ON CONFLICT (id) DO NOTHING", (u.id, u.first_name, u.username, int(time.time())))
    touch_user(u)

_BU = []
def bot_username():
    if not _BU: _BU.append(bot.get_me().username)
    return _BU[0]

def dele(chat, mid):
    try: bot.delete_message(chat, mid)
    except Exception: pass

def swap(c, text, kb=None, parse_mode="HTML"):
    try: bot.edit_message_text(text, c.message.chat.id, c.message.message_id, reply_markup=kb, parse_mode=parse_mode)
    except Exception as e:
        if "not modified" in str(e): return
        dele(c.message.chat.id, c.message.message_id)
        bot.send_message(c.message.chat.id, text, reply_markup=kb, parse_mode=parse_mode)

def safe_send(uid, text):
    try: bot.send_message(uid, text, parse_mode="HTML")
    except Exception: pass

def notify_admins(text, kb=None, photo=None, perm=None):
    """Админам всегда; если указано perm — ещё и менеджерам с этим правом."""
    for a in staff_ids(perm):
        try:
            if photo:
                bot.send_photo(a, photo, caption=_html_cut(text, 1000), reply_markup=kb, parse_mode="HTML")
            else:
                bot.send_message(a, text, reply_markup=kb, parse_mode="HTML")
        except Exception:
            try:
                if photo:
                    bot.send_photo(a, photo, caption=(text or "")[:1000], reply_markup=kb)
                else:
                    bot.send_message(a, text, reply_markup=kb)
            except Exception:
                pass

def broadcast(m, lang):
    n = 0
    for (uid,) in q("SELECT id FROM users WHERE lang=? AND id NOT IN (" + ACTIVE_BAN_SQL + ")", (lang,)):
        try: bot.copy_message(uid, m.chat.id, m.message_id); n += 1
        except Exception: pass
        time.sleep(0.05)
    return n

def stock_of(pid, size):
    """None = без лимита, число = остаток (0 = нет в наличии)."""
    r = q("SELECT qty FROM stock WHERE product_id=? AND size=?", (pid, size))
    return r[0][0] if r else None

def restore_stock(oid):
    rows_ = q("SELECT product_id,size,qty FROM order_items WHERE order_id=?", (oid,))
    for pid, size, qty in rows_:
        q("UPDATE stock SET qty=qty+? WHERE product_id=? AND size=?", (qty, pid, size))
    q("DELETE FROM order_items WHERE order_id=?", (oid,))
    for pid in {r[0] for r in rows_}:
        threading.Thread(target=notify_stock_subs, args=(pid,), daemon=True).start()

def notify_stock_subs(pid):
    """Пуш подписчикам на размер: если размер снова доступен, шлём и удаляем подписку."""
    p = q("SELECT name,name_en FROM products WHERE id=?", (pid,))
    if not p: return
    rows = q("SELECT user_id,size FROM stock_subs WHERE product_id=? AND user_id NOT IN (" + ACTIVE_BAN_SQL + ")", (pid,))
    for uid, size in rows:
        n_ = stock_of(pid, size)
        if n_ is not None and n_ <= 0: continue
        ru = get_lang(uid) == 'ru'
        name = esc(p[0][0] if ru else (p[0][1] or p[0][0]))
        sz = "" if size == "-" else f" ({esc(size)})"
        text = f"🔔 <b>{name}</b>{sz} снова в наличии!" if ru else f"🔔 <b>{name}</b>{sz} is back in stock!"
        try: bot.send_message(uid, text, parse_mode="HTML", reply_markup=ikb([[("🛍 Открыть" if ru else "🛍 Open", f"prod:{pid}")]]))
        except Exception: pass
        q("DELETE FROM stock_subs WHERE user_id=? AND product_id=? AND size=?", (uid, pid, size))
        time.sleep(0.05)

def also_bought(pid, limit=3):
    """Что чаще всего покупают вместе с товаром (только то, что есть в наличии)."""
    rows = q("""SELECT p.id, p.name, p.name_en, p.price, p.sizes, COUNT(DISTINCT b.order_id) AS c
                FROM order_items a JOIN order_items b ON b.order_id=a.order_id AND b.product_id<>a.product_id
                JOIN products p ON p.id=b.product_id
                WHERE a.product_id=?
                GROUP BY p.id, p.name, p.name_en, p.price, p.sizes ORDER BY c DESC LIMIT 8""", (pid,))
    res = []
    for i, n_ru, n_en, pr, sz, _c in rows:
        if any(stock_of(i, s_) is None or stock_of(i, s_) > 0 for s_ in prod_sizes(sz)):
            res.append((i, n_ru, n_en, pr))
        if len(res) >= limit: break
    return res

def notify_fav_bg(pid, kind, old=None, new=None):
    """Уведомить тех, у кого товар в избранном: 'stock' — снова в наличии, 'price' — подешевел."""
    def job():
        p = q("SELECT name,name_en FROM products WHERE id=?", (pid,))
        if not p: return
        for (uid,) in q("SELECT user_id FROM favorites WHERE product_id=? AND user_id NOT IN (" + ACTIVE_BAN_SQL + ")", (pid,)):
            ru = get_lang(uid) == 'ru'
            name = esc(p[0][0] if ru else (p[0][1] or p[0][0]))
            if kind == "stock":
                text = f"🔔 <b>{name}</b> снова в наличии!" if ru else f"🔔 <b>{name}</b> is back in stock!"
            else:
                text = f"💸 <b>{name}</b> подешевел: <s>{old} ₽</s> → <b>{new} ₽</b>" if ru else f"💸 <b>{name}</b> price drop: <s>{old} ₽</s> → <b>{new} ₽</b>"
            try: bot.send_message(uid, text, parse_mode="HTML", reply_markup=ikb([[("🛍 Открыть" if ru else "🛍 Open", f"prod:{pid}")]]))
            except Exception: pass
            time.sleep(0.05)
        if kind == "stock":
            try: notify_stock_subs(pid)
            except Exception: traceback.print_exc()
    th = threading.Thread(target=job, daemon=True); th.start()
    return th

def _safe_cell(v):
    if isinstance(v, str) and v[:1] in ("=", "+", "-", "@"): return "'" + v
    return v

def export_orders_file():
    head = ["№", "Дата", "Статус", "Тип", "Клиент", "Username", "Состав", "Итого ₽", "Скидка ₽", "Промо", "Цена менеджера ₽", "Трек"]
    rows = q("""SELECT o.id,o.ts,o.status,o.preorder,o.name,u.username,o.items,o.total,o.discount,o.promo,o.manager_price,o.track
                FROM orders o LEFT JOIN users u ON u.id=o.user_id ORDER BY o.id DESC""")
    data = []
    for i, ts, st_, pre, nm, un, items, tot, dis, pr, mp, tr_ in rows:
        data.append([i, time.strftime("%d.%m.%Y %H:%M", time.localtime(ts)) if ts else "", STAT.get(st_, st_),
                     "Под заказ" if pre else "Каталог", _safe_cell(nm), f"@{un}" if un else "", _safe_cell(items),
                     tot, dis, _safe_cell(pr or ""), mp or "", _safe_cell(tr_ or "")])
    stamp = time.strftime("%Y%m%d_%H%M")
    try:
        import openpyxl
        wb = openpyxl.Workbook(); ws = wb.active; ws.title = "Заказы"
        ws.append(head)
        for r in data: ws.append(r)
        for col, w in zip("ABCDEFGHIJKL", [6, 17, 16, 11, 18, 16, 50, 10, 10, 18, 16, 20]): ws.column_dimensions[col].width = w
        ws.freeze_panes = "A2"
        bio = io.BytesIO(); wb.save(bio); bio.seek(0); bio.name = f"orders_{stamp}.xlsx"
        return bio
    except ImportError:   # нет openpyxl -> CSV, который Excel тоже открывает
        sio = io.StringIO(); w = csv.writer(sio, delimiter=";"); w.writerow(head); w.writerows(data)
        bio = io.BytesIO(sio.getvalue().encode("utf-8-sig")); bio.name = f"orders_{stamp}.csv"
        return bio

def stats_text():
    now = int(time.time()); day = 86400
    u = q("SELECT COUNT(*) FROM users")[0][0]
    u_new = q("SELECT COUNT(*) FROM users WHERE ts>?", (now - 7 * day,))[0][0]
    o = q("SELECT COUNT(*), COALESCE(SUM(total),0) FROM orders WHERE preorder=0 AND status!='cancel'")[0]
    o30 = q("SELECT COUNT(*), COALESCE(SUM(total),0) FROM orders WHERE preorder=0 AND status!='cancel' AND ts>?", (now - 30 * day,))[0]
    n_new = q("SELECT COUNT(*) FROM orders WHERE status='new'")[0][0]
    avg = o[1] // o[0] if o[0] else 0
    rows = q("SELECT to_char(to_timestamp(ts), 'YYYY-MM-DD'), COUNT(*), COALESCE(SUM(total),0) FROM orders WHERE preorder=0 AND status!='cancel' AND ts>? GROUP BY 1", (now - 15 * day,))
    by = {d_: (c_, s_) for d_, c_, s_ in rows}
    mx = max([v[1] for v in by.values()] or [1]) or 1
    lines = []
    for i in range(13, -1, -1):
        t_ = now - i * day
        key = time.strftime("%Y-%m-%d", time.localtime(t_))
        c_, s_ = by.get(key, (0, 0))
        lines.append(f"{time.strftime('%d.%m', time.localtime(t_))} {'█' * int(round(s_ / mx * 10)) or '·':<10} {s_}₽")
    top = q("""SELECT p.name, SUM(oi.qty) FROM order_items oi JOIN products p ON p.id=oi.product_id
               GROUP BY p.id ORDER BY 2 DESC LIMIT 5""")
    text = (f"📊 <b>Статистика</b>\n👥 Пользователей: {u} (+{u_new} за 7 дн.)\n"
            f"📦 Заказов: {o[0]} на {o[1]} ₽ (средний чек {avg} ₽)\n"
            f"📅 За 30 дней: {o30[0]} на {o30[1]} ₽\n🆕 Новых без ответа: {n_new}\n\n"
            f"<b>Выручка за 14 дней</b>\n<code>" + "\n".join(lines) + "</code>")
    if top:
        text += "\n\n🏆 <b>Топ товаров</b>\n" + "\n".join(f"{i}. {esc(n)} — {c} шт." for i, (n, c) in enumerate(top, 1))
    return text

# ====================== БЭКАП: ZIP + ОБЛАКО (S3-совместимое: Cloudflare R2 / Backblaze B2 / AWS S3) ======================
# Переменные окружения для облака (всё необязательно; без них бэкап приходит только в Telegram):
#   S3_BUCKET, S3_ACCESS_KEY_ID, S3_SECRET_ACCESS_KEY  — обязательные для облака
#   S3_ENDPOINT  — адрес хранилища (R2: https://<account>.r2.cloudflarestorage.com ; B2: https://s3.<регион>.backblazeb2.com)
#   S3_REGION (по умолчанию auto), S3_PREFIX (папка, по умолчанию shop-backups/)
#   BACKUP_HOURS — как часто делать автобэкап (по умолчанию 24), BACKUP_KEEP — сколько копий хранить в облаке (по умолчанию 14)
S3_BUCKET = os.getenv("S3_BUCKET")
S3_ENDPOINT = os.getenv("S3_ENDPOINT") or None
S3_KEY_ID = os.getenv("S3_ACCESS_KEY_ID")
S3_SECRET = os.getenv("S3_SECRET_ACCESS_KEY")
S3_REGION = os.getenv("S3_REGION", "auto")
S3_PREFIX = os.getenv("S3_PREFIX", "shop-backups/")
BACKUP_HOURS = float(os.getenv("BACKUP_HOURS", "24"))
BACKUP_KEEP = int(os.getenv("BACKUP_KEEP", "14"))
TG_FILE_LIMIT = 49 * 1024 * 1024   # Telegram не принимает файлы больше 50 МБ

def _retry(fn):
    """Выполняет fn(connection) под блокировкой; при обрыве соединения переподключается и повторяет."""
    last = None
    for attempt in range(4):
        try:
            with lock:
                if db is None or db.closed: _connect()
                return fn(db)
        except (psycopg2.InterfaceError, psycopg2.OperationalError) as e:
            last = e
            print(f"[DB] обрыв соединения ({type(e).__name__}): {e}; повтор {attempt + 1}/4")
            time.sleep(1 + attempt)
            try:
                with lock: _connect()
            except Exception as e2:
                last = e2
    raise last

def make_backup_bytes():
    """ZIP со всеми таблицами: по одному CSV (COPY ... CSV HEADER). NULL и пустая строка различаются — для точного восстановления."""
    def work(conn):
        bio = io.BytesIO()
        with zipfile.ZipFile(bio, "w", zipfile.ZIP_DEFLATED) as z:
            with conn.cursor() as cur:
                cur.execute("SELECT table_name FROM information_schema.tables WHERE table_schema=current_schema() AND table_type='BASE TABLE' ORDER BY table_name")
                tables = [r[0] for r in cur.fetchall()]
                for t_ in tables:
                    buf = io.StringIO()
                    cur.copy_expert('COPY "%s" TO STDOUT WITH CSV HEADER' % t_.replace('"', ''), buf)
                    z.writestr(f"{t_}.csv", buf.getvalue().encode("utf-8"))
            z.writestr("_meta.txt", f"format=copy-csv-v1\ncreated={time.strftime('%Y-%m-%d %H:%M:%S')}\ntables={','.join(tables)}\n")
        return bio.getvalue()
    return _retry(work)

def backup_name():
    return f"shop_backup_{time.strftime('%Y%m%d_%H%M%S')}.zip"

def backup_file():
    f = io.BytesIO(make_backup_bytes()); f.name = backup_name(); return f

def cloud_enabled():
    return bool(S3_BUCKET and S3_KEY_ID and S3_SECRET)

def _s3():
    import boto3   # ImportError обрабатывается вызывающим кодом
    return boto3.client("s3", endpoint_url=S3_ENDPOINT, aws_access_key_id=S3_KEY_ID,
                        aws_secret_access_key=S3_SECRET, region_name=S3_REGION)

def cloud_list():
    """[(key, size, last_modified)] — свежие первыми."""
    c = _s3(); out = []
    for page in c.get_paginator("list_objects_v2").paginate(Bucket=S3_BUCKET, Prefix=S3_PREFIX):
        for o in page.get("Contents", []):
            if o["Key"].endswith(".zip"): out.append((o["Key"], o["Size"], o["LastModified"]))
    out.sort(key=lambda x: x[2], reverse=True)
    return out

def cloud_upload(data, name):
    c = _s3()
    c.put_object(Bucket=S3_BUCKET, Key=S3_PREFIX + name, Body=data)
    old = cloud_list()[BACKUP_KEEP:]          # ротация: храним только последние BACKUP_KEEP копий
    for key, _, _ in old:
        try: c.delete_object(Bucket=S3_BUCKET, Key=key)
        except Exception: traceback.print_exc()

def cloud_download(key):
    return _s3().get_object(Bucket=S3_BUCKET, Key=key)["Body"].read()

def do_backup(chat=None, manual=False):
    """Делает бэкап, кладёт в облако (если настроено) и шлёт ZIP в Telegram: в чат chat или всем админам."""
    data = make_backup_bytes(); name = backup_name()
    if cloud_enabled():
        try:
            cloud_upload(data, name); cloud = f"✅ загружено (хранится последних: {BACKUP_KEEP})"
        except Exception as e:
            traceback.print_exc(); cloud = f"⚠️ ошибка загрузки: {str(e)[:150]}"
    else:
        cloud = "не настроено (задайте S3_* в переменных окружения)"
    q("INSERT INTO settings VALUES('last_backup',?) ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value", (str(int(time.time())),))
    caption = f"💾 {'Бэкап' if manual else 'Автобэкап'} {time.strftime('%Y-%m-%d %H:%M')} · {max(1, len(data) // 1024)} КБ\n☁️ Облако: {cloud}"
    for a_ in ([chat] if chat else list(ADMINS)):
        try:
            if len(data) > TG_FILE_LIMIT:
                bot.send_message(a_, caption + "\n\n⚠️ Файл больше 50 МБ — в Telegram не отправлен.")
            else:
                f = io.BytesIO(data); f.name = name
                bot.send_document(a_, f, caption=caption)
        except Exception:
            traceback.print_exc()
    return cloud

def backup_worker():
    """Автобэкап раз в BACKUP_HOURS. Время последнего бэкапа хранится в базе — перезапуски Render его не сбрасывают."""
    time.sleep(90)
    while True:
        try:
            last = int(setting("last_backup") or 0)
            if time.time() - last >= BACKUP_HOURS * 3600: do_backup()
        except Exception:
            traceback.print_exc()
        time.sleep(600)

threading.Thread(target=backup_worker, daemon=True).start()

# ====================== ВОССТАНОВЛЕНИЕ ИЗ БЭКАПА ======================
RESTORE_PENDING = {}   # uid -> {"files": {таблица: csv-байты}, "src": откуда, "ts": время}
RESTORE_LIST = {}      # uid -> ключи облачных копий, показанные в списке
RESTORE_MAX_UNPACKED = 300 * 1024 * 1024   # защита от «zip-бомбы»

def _db_tables():
    return [r[0] for r in q("SELECT table_name FROM information_schema.tables WHERE table_schema=current_schema() AND table_type='BASE TABLE' ORDER BY table_name")]

def _table_cols(cur, t):
    cur.execute("SELECT column_name FROM information_schema.columns WHERE table_schema=current_schema() AND table_name=%s ORDER BY ordinal_position", (t,))
    return [r[0] for r in cur.fetchall()]

def parse_backup_zip(data):
    """ZIP бэкапа -> {таблица: csv-байты}. ValueError с понятным текстом, если это не бэкап этого бота."""
    try:
        z = zipfile.ZipFile(io.BytesIO(data))
    except zipfile.BadZipFile:
        raise ValueError("Это не ZIP-архив (или файл повреждён).")
    infos = [i for i in z.infolist() if i.filename.lower().endswith(".csv")]
    if sum(i.file_size for i in infos) > RESTORE_MAX_UNPACKED:
        raise ValueError("Архив слишком большой после распаковки.")
    known = set(_db_tables())
    files = {}
    for i in infos:
        t_ = i.filename.rsplit("/", 1)[-1][:-4]
        if t_ in known: files[t_] = z.read(i)
    if "users" not in files or len(files) < 3:
        raise ValueError("Это не бэкап этого бота: в архиве нет таблиц users, settings и других.")
    return files

def _csv_rows(raw):
    return max(0, sum(1 for _ in csv.reader(io.StringIO(raw.decode("utf-8-sig")))) - 1)

def restore_from_files(files):
    """Заменяет данные таблиц из files. ВСЁ в одной транзакции: при любой ошибке база остаётся как была."""
    def work(conn):
        counts = {}
        conn.autocommit = False
        try:
            with conn.cursor() as cur:
                meta = {}
                for t_, raw in files.items():           # 1) проверяем заголовки ДО удаления данных
                    text = raw.decode("utf-8-sig")
                    header = next(csv.reader(io.StringIO(text)), [])
                    bad = [c_ for c_ in header if c_ not in _table_cols(cur, t_)]
                    if not header or bad:
                        raise ValueError(f"Таблица {t_}: неизвестные колонки {bad or 'нет заголовка'} — бэкап от другой версии бота?")
                    meta[t_] = (text, header)
                names = sorted(files)
                cur.execute("TRUNCATE " + ", ".join(f'"{t_}"' for t_ in names) + " RESTART IDENTITY")
                for t_ in names:                         # 2) заливаем
                    text, header = meta[t_]
                    cur.copy_expert(f'COPY "{t_}" ({", ".join(chr(34) + c_ + chr(34) for c_ in header)}) FROM STDIN WITH CSV HEADER', io.StringIO(text))
                    cur.execute(f'SELECT COUNT(*) FROM "{t_}"'); counts[t_] = cur.fetchone()[0]
                for t_ in names:                         # 3) счётчики id/seq продолжаем с максимума
                    for c_ in _table_cols(cur, t_):
                        cur.execute("SELECT pg_get_serial_sequence(%s, %s)", (f'"{t_}"', c_))
                        seq_ = cur.fetchone()[0]
                        if seq_:
                            cur.execute(f'SELECT setval(%s, COALESCE((SELECT MAX("{c_}") FROM "{t_}"), 0) + 1, false)', (seq_,))
            conn.commit()
            return counts
        except Exception:
            try: conn.rollback()
            except Exception: pass
            raise
        finally:
            try: conn.autocommit = True
            except Exception: pass
    return _retry(work)

def restore_stage(uid, chat, data, src):
    """Разбирает ZIP, показывает что внутри и просит подтверждение."""
    try:
        files = parse_backup_zip(data)
    except ValueError as e:
        return bot.send_message(chat, f"❌ {e}", reply_markup=back_kb(uid))
    except Exception:
        traceback.print_exc()
        return bot.send_message(chat, "❌ Не удалось прочитать архив.", reply_markup=back_kb(uid))
    S.pop(uid, None)
    RESTORE_PENDING[uid] = {"files": files, "src": src, "ts": time.time()}
    lines = []
    for t_ in sorted(files):
        now_ = q(f'SELECT COUNT(*) FROM "{t_}"')[0][0]
        lines.append(f"• {t_}: {_csv_rows(files[t_])} (сейчас {now_})")
    bot.send_message(chat, f"♻️ <b>Бэкап: {esc(src)}</b>\n\nСтрок в файле (сейчас в базе):\n" + "\n".join(lines)
                     + "\n\n⚠️ Эти таблицы будут <b>полностью заменены</b> данными из файла. Перед заменой я пришлю копию текущей базы.\nВосстановить?",
                     parse_mode="HTML", reply_markup=ikb([[("♻️ Восстановить", "rs:go"), ("❌ Отмена", "rs:no")]]))

# ====================== «СООБЩИТЕ, КОГДА ПОЯВИТСЯ» ======================
WISH_PENDING = {}   # uid -> текст последнего поиска без результата
WISH_MAX = 5        # сколько ожиданий может быть у одного клиента

def wish_match(wish, hay):
    """Все слова пожелания (по основе слова) должны встретиться в названии товара/категории."""
    words = [w for w in re.split(r"\W+", _fold(wish)) if len(w) >= 3]
    if not words: return False
    h = _fold(hay)
    return all(w[:max(3, len(w) - 2)] in h for w in words)

def notify_wishes(pids):
    wishes = q("SELECT id,user_id,text FROM wishes")
    if not wishes: return
    for pid in pids:
        p = q("SELECT p.name,p.name_en,p.price,c.name,c.name_en FROM products p LEFT JOIN categories c ON c.id=p.cat_id WHERE p.id=?", (pid,))
        if not p: continue
        n_ru, n_en, price, c_ru, c_en = p[0]
        hay = " ".join(x or "" for x in (n_ru, n_en, c_ru, c_en))
        sent_to = set()
        for wid, wuid, wtext in wishes:
            if wuid in sent_to or not wish_match(wtext, hay): continue
            q("DELETE FROM wishes WHERE id=?", (wid,))
            if is_banned(wuid): continue
            sent_to.add(wuid)
            ru = get_lang(wuid) == 'ru'
            try:
                bot.send_message(wuid, (f"🔔 Появилось то, что вы ждали: <b>{esc(n_ru)}</b> — {price} ₽" if ru else f"🔔 What you were waiting for is here: <b>{esc(n_en or n_ru)}</b> — {price} ₽"),
                                 parse_mode="HTML", reply_markup=ikb([[("🛍 Открыть" if ru else "🛍 Open", f"prod:{pid}")]]))
            except Exception: pass
            time.sleep(0.05)

def notify_wishes_bg(pids):
    def job():
        try: notify_wishes(pids)
        except Exception: traceback.print_exc()
    threading.Thread(target=job, daemon=True).start()

def broadcast_bg(m, admin_chat):
    def job():
        n = broadcast(m, 'ru') + broadcast(m, 'en')
        safe_send(admin_chat, f"✅ Рассылка завершена: {n} чел.")
    threading.Thread(target=job, daemon=True).start()

def send_cats(chat, uid):
    lang = get_lang(uid)
    cats = q("SELECT id, name, name_en FROM categories")
    cols = q("SELECT c.id, c.name, c.name_en FROM collections c WHERE EXISTS (SELECT 1 FROM collection_items i WHERE i.coll_id=c.id) ORDER BY c.id")
    if not cats and not cols:
        return bot.send_message(chat, "Каталог пуст 🙈" if lang == 'ru' else "Catalog is empty 🙈", reply_markup=ikb([[(tr(uid, 'back_btn'), "menu_back")]]))
    rows = []
    col_btns = [((n_ru if lang == 'ru' else (n_en or n_ru)), f"col:{i}") for i, n_ru, n_en in cols]
    for k in range(0, len(col_btns), 2):   # подборки по две в ряд
        rows.append(col_btns[k:k + 2])
    for i, n_ru, n_en in cats:
        name = n_ru if lang == 'ru' else (n_en or n_ru)
        rows.append([(name, f"cat:{i}")])
    rows.append([(tr(uid, 'back_btn'), "menu_back")])
    if lang == 'ru': head = "🛍 <b>Каталог</b>\nВыбери подборку или категорию:" if cols else "🛍 <b>Каталог</b>\nВыбери категорию:"
    else: head = "🛍 <b>Catalog</b>\nChoose a collection or category:" if cols else "🛍 <b>Catalog</b>\nChoose category:"
    bot.send_message(chat, head, parse_mode="HTML", reply_markup=ikb(rows))

def cart_data(uid):
    rows = q("SELECT c.product_id,c.size,c.qty,p.name,p.name_en,p.price,c.seq FROM cart c JOIN products p ON p.id=c.product_id WHERE c.user_id=? ORDER BY c.seq", (uid,))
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

def cart_sync(uid):
    """Приводит корзину в порядок: убирает исчезнувшие товары/размеры и подрезает количество по остаткам.
    Возвращает список заметок для клиента (пустой, если всё в порядке)."""
    ru = get_lang(uid) == 'ru'
    notes = []
    rows = q("SELECT c.product_id,c.size,c.qty,p.name,p.name_en,p.sizes FROM cart c LEFT JOIN products p ON p.id=c.product_id WHERE c.user_id=? ORDER BY c.seq", (uid,))
    for pid, size, qty, n_ru, n_en, sizes in rows:
        name = (esc(n_ru if ru else (n_en or n_ru)) if n_ru else f"#{pid}") + sz_label(size)
        lim = stock_of(pid, size) if n_ru is not None else None
        if n_ru is None or size not in prod_sizes(sizes) or qty <= 0 or (lim is not None and lim <= 0):
            q("DELETE FROM cart WHERE user_id=? AND product_id=? AND size=?", (uid, pid, size))
            if qty > 0: notes.append(f"• {name} — " + ("недоступен, убран из корзины" if ru else "unavailable, removed from cart"))
        elif lim is not None and qty > lim:
            q("UPDATE cart SET qty=? WHERE user_id=? AND product_id=? AND size=?", (lim, uid, pid, size))
            notes.append(f"• {name} — " + (f"в наличии только {lim} шт." if ru else f"only {lim} in stock"))
    return notes

def cart_view(uid):
    lang = get_lang(uid)
    notes = cart_sync(uid)
    d = cart_data(uid)
    note_txt = (("⚠️ Корзина обновлена:\n" if lang == 'ru' else "⚠️ Cart updated:\n") + "\n".join(notes) + "\n\n") if notes else ""
    if not d["rows"]:
        return note_txt + ("🛒 Корзина пуста" if lang == 'ru' else "🛒 Cart is empty"), ikb([[(tr(uid, 'cat_btn'), "menu_cat")], [(tr(uid, 'back_btn'), "menu_back")]])

    lines = []
    for _, s, qty, n_ru, n_en, pr, _rid in d["rows"]:
        name = esc(n_ru if lang == 'ru' else (n_en or n_ru))
        lines.append(f"• {name}{sz_label(s)} ×{qty} = {qty * pr} ₽")

    text = note_txt + ("🛒 <b>Твоя корзина:</b>\n\n" if lang == 'ru' else "🛒 <b>Your Cart:</b>\n\n") + "\n".join(lines) + f"\n\n{'Сумма' if lang == 'ru' else 'Subtotal'}: {d['sub']} ₽"
    if d["disc"]: text += f"\n{d['label']} (-{d['pct']}%): -{d['disc']} ₽"
    text += f"\n💰 <b>{'Итого' if lang == 'ru' else 'Total'}: {d['total']} ₽</b>"

    rows = []
    for pid, s, qty, n_ru, n_en, pr, _seq in d["rows"]:
        name = n_ru if lang == 'ru' else (n_en or n_ru)
        label = f"{name[:14]}{'' if s == '-' else ' ' + s[:8]} ×{qty}"
        rows.append([("➖", f"q:{pid}:{s}:-1"), (label, "noop"), ("➕", f"q:{pid}:{s}:1"), ("❌", f"q:{pid}:{s}:0")])

    rows.append([(("🎟 Сменить промокод" if d["code"] else "🎟 Промокод") if lang == 'ru' else ("🎟 Change promo" if d["code"] else "🎟 Promo"), "promo"),
                 ("🗑 Очистить" if lang == 'ru' else "🗑 Clear", "clear")])
    if d["code"]: rows.append([("❌ Убрать промокод" if lang == 'ru' else "❌ Remove promo", "unpromo")])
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
    st_label = STAT.get(st, st or "?")
    head = f"{'🧵 ПОД ЗАКАЗ' if pre else '🆕 ЗАКАЗ'} #{oid} — {st_label}"
    items_txt = esc(items or "")
    if len(items_txt) > 2800:
        items_txt = _html_cut(items_txt, 2800)
    text = f"{head}\n👤 {esc(name)} ({esc(un)}, id {uid})\n\n{items_txt}"
    if not pre:
        text += f"\n\nСкидка: {disc or 0} ₽ ({esc(promo) or '—'})\n💰 Итого: {total or 0} ₽"
    if mprice:
        text += f"\n💵 Цена от менеджера: <b>{mprice} ₽</b>"
        try:
            cok = int(client_ok) if client_ok is not None else 0
        except (TypeError, ValueError):
            cok = 0
        if cok == 1:
            text += " ✅ клиент согласился"
        elif cok == -1:
            text += " ❌ клиент отказался"
    if track:
        text += f"\n🚚 Трек: <code>{esc(track)}</code>"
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
    with CHECKOUT_LOCK:
        return _finish_checkout(uid, chat, name)

def _finish_checkout(uid, chat, name):
    lang = get_lang(uid)
    notes = cart_sync(uid)   # убираем исчезнувшие товары и подрезаем по остаткам ДО оформления
    d = cart_data(uid)
    if notes or not d["rows"]:
        tx, kb = cart_view(uid)
        head = (("⚠️ Корзина изменилась:\n" if lang == 'ru' else "⚠️ Your cart changed:\n") + "\n".join(notes) + "\n\n") if notes else ""
        return bot.send_message(chat, head + tx, parse_mode="HTML", reply_markup=kb)
    items = "\n".join(f"• {n_ru if lang=='ru' else (n_en or n_ru)}{'' if s == '-' else ' (' + s + ')'} ×{qty} = {qty * pr} ₽" for _, s, qty, n_ru, n_en, pr, _rid in d["rows"])
    oid = qi("INSERT INTO orders(user_id,items,total,discount,promo,name,phone,address,status,preorder,ts) VALUES(?,?,?,?,?,?,'—','—','new',0,?)", (uid, items, d["total"], d["disc"], d["label"], name, int(time.time())))
    for pid_, s_, qty_, n_ru_, n_en_, pr_, _r in d["rows"]:
        q("INSERT INTO order_items VALUES(?,?,?,?)", (oid, pid_, s_, qty_))
        if stock_of(pid_, s_) is not None:
            q("UPDATE stock SET qty=GREATEST(qty-?,0) WHERE product_id=? AND size=?", (qty_, pid_, s_))
            if stock_of(pid_, s_) == 0:
                notify_admins(f"📦 Закончился: {esc(n_ru_)}{sz_label(s_)}", perm="stock")
    if d["kind"] == "promo": q("UPDATE promos SET uses=uses-1 WHERE code=? AND uses>0", (d["code"],))
    elif d["kind"] == "owner": q("UPDATE users SET ref_bonus=ref_bonus-1 WHERE id=? AND ref_bonus>0", (uid,))
    q("DELETE FROM cart WHERE user_id=?", (uid,))
    q("UPDATE users SET promo=NULL WHERE id=?", (uid,))
    summary = esc(items) + "\n\n" + (f"🎟 {esc(d['label'])}: -{d['disc']} ₽\n" if d["disc"] else "") + f"💰 <b>{'Итого' if lang == 'ru' else 'Total'}: {d['total']} ₽</b>"
    bot.send_message(chat, (f"✅ <b>Заказ #{oid} оформлен!</b>\n\n{summary}\n\nМенеджер скоро свяжется с вами 💛" if lang == 'ru'
                            else f"✅ <b>Order #{oid} placed!</b>\n\n{summary}\n\nA manager will contact you soon 💛"),
                     parse_mode="HTML", reply_markup=ikb([[("👤 Профиль" if lang == 'ru' else "👤 Profile", "menu_prof")], [(tr(uid, 'back_btn'), "menu_back")]]))
    t, kb = order_card(oid); notify_admins(t, kb, perm="orders")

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
    elif mgr_perms(uid) is not None: kb.row(B('mgr_btn'))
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

BOT_VERSION = "1.6.0"
CHANGELOG = {
    "1.6.0": ["Исправлена ошибка в карточке заказа (статус / длинный состав / HTML в caption)",
              "Версия бота и changelog — только админам, у клиентов в профиле не показывается",
              "Безопасная обрезка HTML при уведомлениях с фото"],
    "1.5.0": ["Поддержка: кнопка «🔍 Поиск по вопросам» — клиент ищет ответ среди частых вопросов",
              "Поиск: если ничего не найдено — кнопка «🔔 Сообщить, когда появится», бот напишет, когда добавят подходящий товар",
              "Журнал: понятные названия для действий с менеджерами и восстановлением"],
    "1.4.0": ["Админка: отдельная вкладка «Промокоды» (создание, скидка, лимит, приветственный, удаление, статистика)",
              "Пользователи: ID и @username в списке, карточка, поиск, листание",
              "Корзина: проверка остатков и наличия, убрать промокод, рабочий «Повторить заказ», итог после оформления"],
    "1.2.0": ["Диалог с менеджером: обращения с номерами, история переписки, закрытие",
              "Подписка на размер: пуш «снова в наличии»",
              "«С этим берут» под карточкой товара",
              "Исправлен /start (чёрный список)"],
}

def announce_version():
    """При смене версии шлёт ТОЛЬКО админам список изменений (один раз на версию). Клиентам не пишем."""
    try:
        if setting("bot_version") == BOT_VERSION: return
        items = CHANGELOG.get(BOT_VERSION, [])
        text = f"🤖 <b>Бот обновлён до v{BOT_VERSION}</b>\n\n" + "\n".join(f"• {esc(x)}" for x in items)
        for a_ in ADMINS:
            try: bot.send_message(a_, text, parse_mode="HTML")
            except Exception: pass
        q("INSERT INTO settings VALUES('bot_version',?) ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value", (BOT_VERSION,))
    except Exception:
        traceback.print_exc()

def open_prof(chat, uid):
    lang = get_lang(uid)
    u = q("SELECT name,promo,ref_bonus FROM users WHERE id=?", (uid,))
    if not u:
        reg_name, promo, bonus = "—", None, 0
    else:
        reg_name, promo, bonus = u[0][0], u[0][1], u[0][2]
    orders = q("SELECT id,total,status,preorder,payment_proof,items,track FROM orders WHERE user_id=? ORDER BY id DESC LIMIT 10", (uid,))
    text = f"👤 <b>{'Профиль' if lang=='ru' else 'Profile'}</b>\n"
    text += f"{'Имя' if lang=='ru' else 'Name'}: {esc(reg_name)}\n"
    # версию бота клиентам не показываем — только в админ-панели
    if promo: text += f"{'Промокод' if lang=='ru' else 'Promo'}: {esc(promo)}\n"
    if bonus: text += f"{'Бонусов' if lang=='ru' else 'Bonuses'}: {bonus}\n"
    text += f"\n📦 <b>{'Заказы' if lang=='ru' else 'Orders'}:</b>\n"
    if not orders:
        text += "пока нет" if lang=='ru' else "none"
        bot.send_message(chat, text, parse_mode="HTML", reply_markup=back_kb(uid))
        return
    lines = []
    kb_rows = []
    for i, tt, s, p, proof, items, trk in orders:
        status = get_stat(uid, s)
        line = f"#{i} — {'под заказ' if p else str(tt) + ' ₽'} — {status}"
        if proof: line += " 📎"
        if trk: line += f"\n    🚚 <code>{esc(trk)}</code>"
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
    faqs = q("SELECT id, q_ru, q_en FROM faq ORDER BY id LIMIT 12")
    rows = [[((a if lang == 'ru' else (b or a))[:60], f"faq:{i}")] for i, a, b in faqs]
    if faqs: rows.append([("🔍 Поиск по вопросам" if lang == 'ru' else "🔍 Search questions", "faq_s")])
    rows.append([(tr(uid, 'back_btn'), "menu_back")])
    hint_ru = "\n\n❓ Частые вопросы — кнопками ниже 👇" if faqs else ""
    hint_en = "\n\n❓ Frequent questions — tap below 👇" if faqs else ""
    bot.send_message(chat,
        f"🆘 <b>Поддержка</b>\n\nНапишите ваш вопрос — менеджер ответит в ближайшее время.{hint_ru}\n\n/cancel — отмена" if lang=='ru' else
        f"🆘 <b>Support</b>\n\nWrite your question — manager will reply soon.{hint_en}\n\n/cancel — cancel",
        parse_mode="HTML", reply_markup=ikb(rows))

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
        text = f"<b>{esc(name)}</b>\n💰 {price} ₽"
        kb = ikb([[("🛒 Открыть", f"prod:{pid}"), ("💔 Убрать", f"unfav:{pid}:l")]])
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

# ====================== ПАНЕЛЬ МЕНЕДЖЕРА ======================
MGR_PANEL_BTNS = [  # (право, кнопка, callback)
    ("orders",  "📦 Заказы",       "adm:orders"),
    ("users",   "👥 Пользователи", "adm:users"),
    ("reviews", "⭐ Отзывы",       "adm:reviews"),
    ("apps",    "💼 Заявки",       "adm:apps"),
    ("stock",   "📦 Остатки",      "adm:stock"),
    ("stats",   "📊 Статистика",   "adm:stats"),
]

def mgr_kb(uid):
    perms = mgr_perms(uid) or set()
    btns = [(t_, cb_) for p_, t_, cb_ in MGR_PANEL_BTNS if p_ in perms]
    rows = [btns[i:i + 2] for i in range(0, len(btns), 2)]
    rows.append([("🔙 В меню", "menu_back")])
    return ikb(rows)

def mgr_panel_text(uid):
    perms = mgr_perms(uid) or set()
    names = "\n".join(f"• {MGR_PERMS[p]}" for p in MGR_PERMS if p in perms) or "— пока ничего не выдано —"
    note = "\n\n💬 Сообщения клиентов приходят сюда — отвечайте кнопкой «Ответить»." if "support" in perms else ""
    return f"🧑‍💼 <b>Панель менеджера</b>\n\nВам доступно:\n{names}{note}"

def open_mgr(chat, uid):
    if mgr_perms(uid) is None: return
    bot.send_message(chat, mgr_panel_text(uid), parse_mode="HTML", reply_markup=mgr_kb(uid))

# ====================== АДМИН: УПРАВЛЕНИЕ МЕНЕДЖЕРАМИ ======================
def mgr_label(uid_):
    r = q("SELECT name, username FROM users WHERE id=?", (uid_,))
    if r: return f"{r[0][0] or '—'}" + (f" (@{r[0][1]})" if r[0][1] else "")
    return f"id {uid_}"

def mgrs_view():
    rows = q("SELECT user_id FROM managers ORDER BY ts")
    text = ("👔 <b>Менеджеры</b>\n\nМенеджер видит отдельную «Панель менеджера» только с теми разделами, "
            "которые вы ему выдали.\n\n" + (f"Сейчас менеджеров: {len(rows)}" if rows else "Пока никого нет."))
    kb = [[(f"👤 {mgr_label(i)}", f"mg:o:{i}")] for (i,) in rows]
    kb.append([("➕ Выдать панель", "mg:add")])
    kb.append([("🔙 Админ-панель", "menu_adm")])
    return text, ikb(kb)

def mgr_edit_view(uid_):
    perms = mgr_perms(uid_)
    if perms is None: return None, None
    text = (f"👤 <b>{esc(mgr_label(uid_))}</b>\nID: <code>{uid_}</code>\n\n"
            "Нажимайте на разделы, чтобы выдать (✅) или забрать (⬜) доступ:")
    kb = [[(("✅ " if p in perms else "⬜ ") + n, f"mg:t:{uid_}:{p}")] for p, n in MGR_PERMS.items()]
    kb.append([("🗑 Забрать панель полностью", f"mg:d:{uid_}")])
    kb.append([("🔙 К списку", "mg:l")])
    return text, ikb(kb)

def mgr_grant(admin_id, target):
    """Выдать панель менеджера. Возвращает текст ошибки или None."""
    if target in ADMINS: return "Это админ — у него и так полный доступ."
    if mgr_perms(target) is not None: return "Этот пользователь уже менеджер."
    q("INSERT INTO managers(user_id,perms,added_by,ts) VALUES(?,?,?,?) ON CONFLICT (user_id) DO UPDATE SET perms=EXCLUDED.perms, added_by=EXCLUDED.added_by, ts=EXCLUDED.ts", (target, MGR_DEFAULT, admin_id, int(time.time())))
    log_action(admin_id, "manager_add", f"id {target}")
    try:
        bot.send_message(target, "🎉 <b>Вам выдана панель менеджера!</b>\nКнопка «🧑‍💼 Панель менеджера» появилась в главном меню.",
                         parse_mode="HTML", reply_markup=main_kb(target))
    except Exception: pass
    return None

def show_reviews(chat, uid):
    lang = get_lang(uid)
    cnt, avg = q("SELECT COUNT(*), AVG(rating) FROM reviews WHERE status='show'")[0]
    revs = q("SELECT rating,text,name,reply,photo FROM reviews WHERE status='show' ORDER BY id DESC LIMIT 5")
    head = f"⭐ <b>Отзывы {SHOP}</b>\n" if lang=='ru' else f"⭐ <b>Reviews {SHOP}</b>\n"
    head += (f"Средняя: {avg:.1f}/5 ({cnt})" if cnt else "Пусто.") if lang=='ru' else (f"Average: {avg:.1f}/5 ({cnt})" if cnt else "Empty.")
    bot.send_message(chat, head, parse_mode="HTML")
    for r, tx, n, rep_, ph in reversed(revs):
        text = f"{'⭐' * r} {esc(n)}\n{esc(tx)}" + (f"\n\n💬 {esc(rep_)}" if rep_ else "")
        if ph: bot.send_photo(chat, ph, caption=_html_cut(text, 1000), parse_mode="HTML")
        else: bot.send_message(chat, text, parse_mode="HTML")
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
    'terms': open_docs, 'sup': open_sup, 'adm': open_adm, 'mgr': open_mgr,
    'fav': open_fav, 'search': open_search,
}
BTN_KEYS = {'cat_btn': 'cat', 'cart_btn': 'cart', 'pre_btn': 'pre', 'prof_btn': 'prof', 'rev_btn': 'rev',
            'news_btn': 'news', 'ref_btn': 'ref', 'job_btn': 'job', 'terms_doc_btn': 'terms', 'sup_btn': 'sup', 'adm_btn': 'adm', 'mgr_btn': 'mgr',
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
        [("🎟 Промокоды", "adm:promos")],
        [("📰 Новость", "adm:news"), ("📢 Рассылка", "adm:bc")],
        [("⭐ Отзывы", "adm:reviews")],
        [(hire, "adm:hiring")], [(maint, "adm:maint")],
        [("📦 Остатки", "adm:stock"), ("✏️ Цена", "adm:price")],
        [("📥 Экспорт заказов", "adm:export")],
        [("🚫 Бан-лист", "adm:banlist"), ("➕ Бан по ID", "adm:banid")],
        [("📜 Тексты", "adm:txts"), ("💾 Бэкап БД", "adm:backup")],
        [("♻️ Восстановить из бэкапа", "adm:restore")],
        [("📥 Загрузка Excel", "adm:xl"), ("⭐ Подборки", "adm:cols")],
        [("❓ Автоответы", "adm:faq"), ("🧾 Журнал", "adm:log")],
        [("👔 Менеджеры", "adm:mgrs")],
        [("🔙 В меню", "menu_back")]
    ])

def admin_menu(chat):
    bot.send_message(chat, f"⚙️ <b>Админ-панель</b>\n🤖 Версия бота: <code>v{BOT_VERSION}</code>",
                     parse_mode="HTML", reply_markup=admin_kb())

# ====================== АДМИНКА: ПОЛЬЗОВАТЕЛИ ======================
USERS_PAGE = 8
USER_SEARCH = {}   # id админа/менеджера -> строка поиска в разделе «Пользователи»

def _uname(un): return f"@{esc(un)}" if un else "нет username"

def users_view(uid, page=0):
    """Список пользователей: ID и @username видны сразу, по кнопке — карточка. Поиск по ID, @username и имени."""
    qs = USER_SEARCH.get(uid)
    if qs:
        like = f"%{qs}%"
        where, args = "WHERE id::text LIKE ? OR COALESCE(username,'') ILIKE ? OR COALESCE(name,'') ILIKE ?", (like, like, like)
    else:
        where, args = "", ()
    total_all = q("SELECT COUNT(*) FROM users")[0][0]
    total = q(f"SELECT COUNT(*) FROM users {where}", args)[0][0]
    pages = max(1, -(-total // USERS_PAGE))
    page = min(max(page, 0), pages - 1)
    rows = q(f"SELECT id,name,username,lang,ts FROM users {where} ORDER BY ts DESC NULLS LAST, id DESC LIMIT ? OFFSET ?", args + (USERS_PAGE, page * USERS_PAGE))
    head = f"👥 <b>Пользователи</b> — всего {total_all}"
    if qs: head += f"\n🔍 Поиск: «{esc(qs)}» — найдено {total}"
    lines, kb = [], []
    for n, (i, name, un, ln, ts) in enumerate(rows, page * USERS_PAGE + 1):
        ban = "🚫 " if is_banned(i) else ""
        lines.append(f"{n}. {ban}<b>{esc(name or '—')}</b>\n    🆔 <code>{i}</code> · {_uname(un)}")
        kb.append([(f"{ban}{'@' + un if un else (name or '—')} · {i}"[:60], f"uc:{i}:{page}")])
    text = head + "\n\n" + ("\n".join(lines) if lines else ("Ничего не найдено." if qs else "Пользователей пока нет."))
    nav = []
    if page > 0: nav.append(("⬅️", f"ul:{page - 1}"))
    nav.append((f"{page + 1}/{pages}", "noop"))
    if page + 1 < pages: nav.append(("➡️", f"ul:{page + 1}"))
    kb.append(nav)
    kb.append([("🔍 Поиск", "ul:s")] + ([("✖️ Сбросить поиск", "ul:x")] if qs else []))
    kb.append([("🔙 Админ-панель", "menu_adm")] if uid in ADMINS else [("🔙 Панель менеджера", "menu_mgr")])
    return text, ikb(kb)

def user_card(target, viewer, page=0):
    r = q("SELECT id,name,username,lang,ts FROM users WHERE id=?", (target,))
    if not r: return None, None
    i, name, un, ln, ts = r[0]
    cnt, spent = q("SELECT COUNT(*), COALESCE(SUM(CASE WHEN preorder=0 AND status!='cancel' THEN total ELSE 0 END),0) FROM orders WHERE user_id=?", (i,))[0]
    ban = is_banned(i)
    date = time.strftime("%d.%m.%Y", time.localtime(ts)) if ts else "—"
    text = (f"👤 <b>{esc(name or '—')}</b>\n🆔 ID: <code>{i}</code>\n🔗 Username: {_uname(un)}\n"
            f"🌐 Язык: {'🇷🇺 ru' if ln == 'ru' else '🇬🇧 en'}\n📅 В боте с: {date}\n📦 Заказов: {cnt} · на {spent} ₽\n"
            + '<a href="tg://user?id=%d">Открыть профиль в Telegram</a>' % i)
    if ban:
        when = time.strftime("%d.%m.%Y %H:%M", time.localtime(ban[1])) if ban[1] else "навсегда"
        text += f"\n\n🚫 <b>В бане</b>: до {when}" + (f"\nПричина: {esc(ban[0])}" if ban[0] else "")
    kb = [[("💬 Написать", f"reply:{i}"), ("📦 Заказы", f"user_orders:{i}")]]
    if viewer in ADMINS: kb.append([("✅ Разбанить", f"unban:{i}") if ban else ("🚫 В ЧС", f"ban:{i}")])
    kb.append([("🔙 К списку", f"ul:{page}")])
    return text, ikb(kb)

# ====================== АДМИНКА: ПРОМОКОДЫ ======================
PROMO_CODE_RE = re.compile(r"[A-Z0-9А-ЯЁ_\-]{3,20}")
PROMO_CODE_HINT = "🎟 Код промокода: 3–20 символов (буквы, цифры, «-» или «_», без пробелов), например SALE10\n\n/cancel — отмена"

def _cbd(*parts):
    """callback_data: у Telegram лимит 64 байта."""
    s_ = ":".join(str(p) for p in parts)
    return s_ if len(s_.encode()) <= 64 else "noop"

def uses_label(u): return "∞" if u < 0 else ("0 (выключен)" if u == 0 else str(u))

def promo_usage_map():
    rows = q("SELECT promo, COUNT(*) FROM orders WHERE promo LIKE 'Промокод %' AND status!='cancel' GROUP BY promo")
    return {p_[len("Промокод "):]: n_ for p_, n_ in rows}

def promos_view():
    ps = q("SELECT code,percent,uses FROM promos ORDER BY code LIMIT 40")
    wel = setting("welcome_promo"); used = promo_usage_map()
    lines, kb, row = [], [], []
    for code, pct, uses in ps:
        mark = "🎁 " if code == wel else ""
        lines.append(f"{mark}<b>{esc(code)}</b> · -{pct}% · осталось: {uses_label(uses)} · заказов: {used.get(code, 0)}")
        row.append((f"{mark}{code} · -{pct}%"[:40], _cbd("pm", "o", code)))
        if len(row) == 2: kb.append(row); row = []
    if row: kb.append(row)
    text = "🎟 <b>Промокоды</b>\n\n" + ("\n".join(lines) if lines else "Пока нет ни одного промокода.")
    if wel: text += f"\n\n🎁 Приветственный (получает каждый новый клиент): <b>{esc(wel)}</b>"
    text += "\n\nНажмите на промокод: изменить скидку или лимит, сделать приветственным, удалить."
    kb.append([("➕ Создать промокод", "pm:new")])
    if wel: kb.append([("🎁 Отключить приветственный", "pm:wel0")])
    kb.append([("🔙 Админ-панель", "menu_adm")])
    return text, ikb(kb)

def promo_card(code):
    r = q("SELECT percent,uses FROM promos WHERE code=?", (code,))
    if not r: return None, None
    pct, uses = r[0]
    n_, saved = q("SELECT COUNT(*), COALESCE(SUM(discount),0) FROM orders WHERE promo=? AND status!='cancel'", ("Промокод " + code,))[0]
    is_wel = setting("welcome_promo") == code
    text = (f"🎟 <b>{esc(code)}</b>\n\nСкидка: <b>{pct}%</b>\nОсталось использований: <b>{uses_label(uses)}</b>\n"
            f"Применён в заказах: {n_} (скидок на {saved} ₽)\n🎁 Приветственный: {'да' if is_wel else 'нет'}")
    kb = [[("✏️ Скидка %", _cbd("pm", "pct", code)), ("🔢 Использования", _cbd("pm", "uses", code))],
          [("🎁 Снять приветственный" if is_wel else "🎁 Сделать приветственным", _cbd("pm", "wel", code))],
          [("🗑 Удалить", _cbd("pm", "del", code))],
          [("🔙 К промокодам", "pm:l")]]
    return text, ikb(kb)

def ask_lang(chat, uid):
    bot.send_message(chat, tr(uid, 'choose_lang'), reply_markup=ikb([[("🇷🇺 Русский", "set_lang_ru"), ("🇬🇧 English", "set_lang_en")]]))

@bot.message_handler(commands=["start"])
@guard_msg
def start(m):
    uid = m.from_user.id
    S.pop(uid, None)
    if setting("maintenance") == "1" and not is_staff(uid):
        return bot.send_message(m.chat.id, tr(uid, 'maint_text'), parse_mode="HTML")

    br = is_banned(uid)
    if br and not is_staff(uid):
        return send_ban_notice(m.chat.id, uid, br)
    p = (m.text or "").split()
    if len(p) > 1 and p[1].startswith("ref_") and isnum(p[1][4:]):
        PENDING_REF[uid] = int(p[1][4:])  # запоминаем реферала до согласия с правилами
    if not q("SELECT 1 FROM agreements WHERE user_id=?", (uid,)):
        return ask_lang(m.chat.id, uid)
    reg(m)
    show_main_menu(m.chat.id, uid)

@bot.callback_query_handler(func=lambda c: c.data.startswith("set_lang_"))
@guard_cb
def set_language(c):
    uid, chat = c.from_user.id, c.message.chat.id
    lang = c.data.split("_")[2]
    q("INSERT INTO users(id, lang, ts) VALUES(?,?,?) ON CONFLICT (id) DO NOTHING", (uid, lang, int(time.time())))
    q("UPDATE users SET lang=? WHERE id=?", (lang, uid))
    try: bot.answer_callback_query(c.id)
    except Exception: pass
    # После выбора языка — капча
    dele(chat, c.message.message_id)
    send_captcha(chat, uid)

@bot.callback_query_handler(func=lambda c: c.data.startswith("onboard_") or c.data.startswith("menu_"))
@guard_cb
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
        q("INSERT INTO agreements(user_id) VALUES(?) ON CONFLICT (user_id) DO NOTHING", (uid,))
        reg(c)
        rid = PENDING_REF.pop(uid, None)
        if rid and rid != uid and q("SELECT 1 FROM users WHERE id=?", (rid,)) and not q("SELECT 1 FROM users WHERE id=? AND ref_by IS NOT NULL", (uid,)):
            q("UPDATE users SET ref_by=? WHERE id=?", (rid, uid))
            safe_send(rid, "🎁 Друг пришёл по ссылке!")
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
            if key == 'mgr' and mgr_perms(uid) is None: return
            fn(chat, uid)
            dele(chat, c.message.message_id)

def handle_state(m, st):
    uid, cid, t, s = m.from_user.id, m.chat.id, txt(m), st["s"]
    photo = m.photo[-1].file_id if m.photo else None
    doc = m.document.file_id if m.document else None
    lang = get_lang(uid)
    def done(msg):
        S.pop(uid, None); bot.send_message(cid, msg, reply_markup=back_kb(uid))

    # ---------- КАПЧА ----------
    if s == "captcha":
        if not isnum(t):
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
        notify_admins(f"📎 Клиент прислал чек по заказу #{oid}", ikb([[("📎 Посмотреть", f"view_proof:{oid}"), ("📦 Заказ", f"oc:{oid}")]]), photo if ptype == "photo" else None, perm="orders")
        if ptype == "document":
            for a in staff_ids("orders"):
                try:
                    bot.send_document(a, file_id, caption=f"📎 Чек по заказу #{oid}")
                except Exception:
                    pass
        return

    # ---------- ОБЖАЛОВАНИЕ БАНА ----------
    elif s == "appeal":
        key = f"appeal_{uid}"
        last = setting(key)
        if last and time.time() - int(last) < 24 * 3600:
            S.pop(uid, None)
            return bot.send_message(cid, "Вы уже подавали обжалование сегодня. Ответ придёт сюда." if lang == 'ru' else "You've already appealed today. We'll reply here.")
        if len(t) < 5:
            return bot.send_message(cid, "Опишите подробнее (минимум 5 символов)." if lang == 'ru' else "Please write at least 5 characters.")
        q("INSERT INTO settings VALUES(?,?) ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value", (key, str(int(time.time()))))
        S.pop(uid, None)
        u = m.from_user; br = is_banned(uid)
        notify_admins(f"📩 <b>Обжалование бана</b>\n👤 {esc(u.first_name)} (@{esc(u.username) if u.username else '—'}, id <code>{uid}</code>)\n"
                      f"Причина бана: {esc(br[0]) if br and br[0] else '—'}\n\n{esc(t[:2500])}",
                      ikb([[("✅ Разбанить", f"unban:{uid}"), ("💬 Ответить", f"reply:{uid}")]]))
        bot.send_message(cid, "✅ Обжалование отправлено. Мы ответим сюда." if lang == 'ru' else "✅ Appeal sent. We'll reply here.")
        return

    # ---------- ПОИСК ----------
    elif s == "search":
        if len(t) < 2:
            return bot.send_message(cid, "Напишите хотя бы 2 буквы" if lang=='ru' else "Write at least 2 letters")
        like = f"%{t}%"
        rows = q("SELECT id, name, name_en, price FROM products WHERE name ILIKE ? OR name_en ILIKE ? LIMIT 15", (like, like))
        S.pop(uid, None)
        if not rows:
            WISH_PENDING[uid] = t[:80]
            bot.send_message(cid, "Ничего не найдено 🙈\n\nМогу сообщить вам, когда такая вещь появится в каталоге." if lang=='ru' else "Nothing found 🙈\n\nI can let you know when it appears in the catalog.",
                             reply_markup=ikb([[("🔔 Сообщить, когда появится" if lang=='ru' else "🔔 Notify me", "wish")], [(tr(uid, 'back_btn'), "menu_back")]]))
            return
        kb_rows = []
        for pid, n_ru, n_en, price in rows:
            name = n_ru if lang=='ru' else (n_en or n_ru)
            kb_rows.append([(f"{name} — {price} ₽", f"prod:{pid}")])
        kb_rows.append([(tr(uid, 'back_btn'), "menu_back")])
        bot.send_message(cid, f"🔍 Найдено: {len(rows)}" if lang=='ru' else f"🔍 Found: {len(rows)}", reply_markup=ikb(kb_rows))
        return

    # ---------- ПОИСК ПО ВОПРОСАМ (FAQ) ----------
    elif s == "faq_search":
        words = [w for w in re.split(r"\W+", _fold(t)) if len(w) >= 3]
        if not words:
            return bot.send_message(cid, "Напишите хотя бы одно слово (от 3 букв)" if lang == 'ru' else "Write at least one word (3+ letters)")
        scored = []
        for fid, qr, qe, ar, ae, kw in q("SELECT id,q_ru,q_en,a_ru,a_en,keywords FROM faq ORDER BY id"):
            hay = _fold(" ".join(x or "" for x in (qr, qe, ar, ae, kw)))
            n_ = sum(1 for w in words if w[:max(3, len(w) - 2)] in hay)
            if n_: scored.append((n_, fid, qr, qe))
        scored.sort(key=lambda x: (-x[0], x[1]))
        S.pop(uid, None)
        if not scored:
            S[uid] = {"s": "sup"}   # ничего не нашли — следующее сообщение уйдёт менеджеру
            return bot.send_message(cid, "Похожих вопросов не нашлось 🙈\n\nНапишите свой вопрос — менеджер ответит.\n\n/cancel — отмена" if lang == 'ru'
                                    else "No similar questions found 🙈\n\nWrite your question — a manager will reply.\n\n/cancel — cancel", reply_markup=back_kb(uid))
        top = scored[:8]
        rows = [[((qr if lang == 'ru' else (qe or qr))[:60], f"faq:{fid}")] for _n, fid, qr, qe in top]
        rows.append([("✍️ Написать менеджеру" if lang == 'ru' else "✍️ Write to a manager", "menu_sup")])
        rows.append([(tr(uid, 'back_btn'), "menu_back")])
        bot.send_message(cid, f"🔍 Найдено: {len(top)}" if lang == 'ru' else f"🔍 Found: {len(top)}", reply_markup=ikb(rows))
        return

    # ---------- МЕНЕДЖЕР: ЦЕНА ----------
    elif s == "set_price" and can(uid, "orders"):
        digits = re.sub(r'\D', '', t)
        if not digits:
            return bot.send_message(cid, "Напишите сумму цифрами, например 4500")
        price = int(digits)
        oid = st["oid"]
        q("UPDATE orders SET manager_price=?, client_ok=0 WHERE id=?", (price, oid))
        log_action(uid, "order_price", f"заказ #{oid}: {price} ₽")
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
    elif s == "send_req" and can(uid, "orders"):
        oid = st["oid"]
        r = q("SELECT user_id FROM orders WHERE id=?", (oid,))
        S.pop(uid, None)
        if r:
            cu = r[0][0]
            try:
                bot.send_message(cu, f"💳 <b>Реквизиты для оплаты заказа #{oid}</b>\n\n{esc(t)}\n\nПосле оплаты отправьте чек в Профиле.", parse_mode="HTML")
                bot.send_message(cid, f"✅ Реквизиты отправлены клиенту по заказу #{oid}")
                log_action(uid, "order_req", f"заказ #{oid}")
            except Exception:
                bot.send_message(cid, "Не удалось отправить")
        return

    # ---------- МЕНЕДЖЕР: ТРЕК ----------
    elif s == "set_track" and can(uid, "orders"):
        track = t.strip()
        if len(track) < 4:
            return bot.send_message(cid, "Введите трек-номер")
        oid = st["oid"]
        q("UPDATE orders SET track=? WHERE id=?", (track, oid))
        S.pop(uid, None)
        SHIP_WAIT.discard(oid)
        bot.send_message(cid, f"✅ Трек {track} сохранён для заказа #{oid}. Клиент получил статус и трек одним сообщением.")
        log_action(uid, "order_track", f"заказ #{oid}: {track}")
        notify_order_status(oid)
        return

    if s == "promo":
        code = t.upper().replace(" ", "")
        p = q("SELECT percent,uses FROM promos WHERE code=?", (code,))
        S.pop(uid, None)
        if not p or p[0][1] == 0:
            bot.send_message(cid, "❌ Промокод не найден или закончился" if lang=='ru' else "❌ Promo not found or expired")
        else:
            q("UPDATE users SET promo=? WHERE id=?", (code, uid))
            bot.send_message(cid, f"✅ Промокод: -{p[0][0]}%" if lang=='ru' else f"✅ Promo: -{p[0][0]}%")
        tx, kb = cart_view(uid); bot.send_message(cid, tx, reply_markup=kb, parse_mode="HTML")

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
        u = m.from_user
        order_ref = st.get("order_ref")
        # Автоответ: только на обычные текстовые вопросы (не по конкретному заказу, не с фото/файлом)
        if not order_ref and not st.get("dialog") and not photo and not doc and t and setting("faq_auto") != "0":
            hit = faq_match(t)
            if hit:
                S.pop(uid, None)
                now_ = time.time()
                for k_ in [k_ for k_, v_ in FAQ_PENDING.items() if now_ - v_["ts"] > 3600]: FAQ_PENDING.pop(k_, None)
                FAQ_PENDING[uid] = {"text": t, "ts": now_}
                ru_ = lang == 'ru'
                qq = hit[1] if ru_ else (hit[2] or hit[1]); aa = hit[3] if ru_ else (hit[4] or hit[3])
                bot.send_message(cid, f"💡 <b>{esc(qq)}</b>\n\n{esc(aa)}\n\n" + ("Это ответ на ваш вопрос?" if ru_ else "Does this answer your question?"),
                                 parse_mode="HTML", reply_markup=ikb([
                                     [("✅ Да, спасибо" if ru_ else "✅ Yes, thanks", "faq_ok")],
                                     [("💬 Нет, позвать менеджера" if ru_ else "💬 No, ask a manager", "faq_fwd")]]))
                return
        support_to_admins(uid, u.first_name, u.username, t, photo, order_ref)
        bot.send_message(cid, "✅ Сообщение отправлено менеджеру.\nОн ответит вам сюда же." if lang=='ru' else "✅ Sent to manager.", reply_markup=back_kb(uid))
        S.pop(uid, None)
    elif s == "job":
        if len(t) < 10: return bot.send_message(cid, "Напиши подробнее 🙏" if lang=='ru' else "Write more details 🙏")
        u = m.from_user; un = f"@{u.username}" if u.username else "—"
        aid = qi("INSERT INTO apps(user_id,name,username,text,status,ts) VALUES(?,?,?,?,'new',?)", (uid, u.first_name, un, t, int(time.time())))
        done("✅ Заявка отправлена!" if lang=='ru' else "✅ Application sent!")
        notify_admins(f"💼 Заявка #{aid} от {esc(u.first_name)} ({esc(un)}, id {uid})\n\n{esc(t[:2500])}", ikb([[("✅ Принять", f"ap:{aid}:ok"), ("❌ Отклонить", f"ap:{aid}:no")]]), perm="apps")
    elif s == "rv_text":
        if q("SELECT 1 FROM reviews WHERE order_id=?", (st["order"],)): return done("Отзыв уже есть" if lang=='ru' else "Review already exists")
        body = "" if t == "-" else t
        rid = qi("INSERT INTO reviews(user_id,order_id,rating,text,name,status,reply,ts,photo) VALUES(?,?,?,?,?,'show','',?,?)", (uid, st["order"], st["rating"], body, m.from_user.first_name, int(time.time()), photo))
        done("Спасибо за отзыв! 💛" if lang=='ru' else "Thanks for the review! 💛")
        notify_admins(f"⭐ Отзыв #{rid}: {st['rating']}/5 от {esc(m.from_user.first_name)}\n{esc(body)}", ikb([[("👁 Скрыть", f"rvh:{rid}"), ("🗑", f"rvd:{rid}")], [("💬 Ответить", f"rvr:{rid}")]]), photo, perm="reviews")
    elif not is_staff(uid): S.pop(uid, None)
    elif s == "reply":
        try:
            # Менеджер отвечает клиенту
            tid = st.get("tid") or ticket_open(st["to"])
            ru_c = get_lang(st["to"]) == 'ru'
            kb_c = ikb([[("💬 Ответить" if ru_c else "💬 Reply", "tk")]])
            if photo:
                bot.send_photo(st["to"], photo, caption=f"💬 <b>{SHOP}</b>:\n{esc(t)}", parse_mode="HTML", reply_markup=kb_c)
            else:
                bot.send_message(st["to"], f"💬 <b>{SHOP}</b>:\n{esc(t)}", parse_mode="HTML", reply_markup=kb_c)
            ticket_log(tid, "m", uid, (t or "") + (" [фото]" if photo and not t else ""))
            log_action(uid, "reply", f"клиенту {st['to']} (обращение #{tid}): {t[:80]}")
            done("✅ Ответ отправлен клиенту")
        except Exception:
            done("Не удалось отправить")
    elif s == "ban_reason":
        reason = "" if t.strip() == "-" else t.strip()[:300]
        target, secs = st["target"], st["secs"]
        if target in ADMINS: return done("Админа банить нельзя")
        apply_ban(target, secs, reason)
        log_action(uid, "ban", f"id {target}, {dur_label(secs)}" + (f", причина: {reason}" if reason else ""))
        done(f"🚫 {target} забанен: {dur_label(secs)}" + (f"\nПричина: {reason}" if reason else ""))
    elif s == "mgr_add" and uid in ADMINS:
        target = None
        if getattr(m, "forward_from", None): target = m.forward_from.id
        elif t.lstrip("@").lower() and not isnum(t.strip()):
            r_ = q("SELECT id FROM users WHERE LOWER(username)=?", (t.strip().lstrip("@").lower(),))
            if r_: target = r_[0][0]
            else: return bot.send_message(cid, "Не нашёл такого @username среди пользователей бота. Человек должен сначала запустить бота. Пришлите ID или пересланное сообщение.")
        elif isnum(t.strip()): target = int(t.strip())
        if not target: return bot.send_message(cid, "Пришлите ID, @username или перешлите сообщение пользователя.")
        S.pop(uid, None)
        err = mgr_grant(uid, target)
        if err: return bot.send_message(cid, "⚠️ " + err)
        tx_, kb_ = mgr_edit_view(target)
        bot.send_message(cid, "✅ Панель менеджера выдана (по умолчанию: заказы и обращения). Настройте права 👇\n\n" + tx_, parse_mode="HTML", reply_markup=kb_)
    elif s == "ban_id":
        if not t.lstrip("-").isdigit(): return bot.send_message(cid, "Пришлите числовой ID пользователя.")
        S.pop(uid, None); ban_menu(cid, int(t))
    elif s == "stk_set":
        pid = st["pid"]
        old = {k_: v_ for k_, v_ in q("SELECT size, qty FROM stock WHERE product_id=?", (pid,))}
        new = {}
        hint = "Формат: S:5, M:0, L:3 (для товара без размеров: -:5). Или «-» чтобы снять лимит."
        if t.strip() != "-":
            for part in re.split(r"[,\n;]+", t):
                if not part.strip(): continue
                if ":" not in part: return bot.send_message(cid, hint)
                k_, v_ = part.rsplit(":", 1); k_, v_ = k_.strip(), v_.strip()
                if not k_ or not isnum(v_): return bot.send_message(cid, hint)
                new[k_] = int(v_)
        q("DELETE FROM stock WHERE product_id=?", (pid,))
        for k_, v_ in new.items(): q("INSERT INTO stock VALUES(?,?,?)", (pid, k_, v_))
        log_action(uid, "stock", f"{pname(pid)}: " + (", ".join(f"{k_}:{v_}" for k_, v_ in new.items()) or "без лимита"))
        done("✅ Остатки обновлены" if new else "✅ Лимит снят (без ограничений)")
        if any(v_ > 0 and old.get(k_, 1) <= 0 for k_, v_ in new.items()):
            notify_fav_bg(pid, "stock")
    elif s == "price_set":
        val = t.replace(" ", "")
        if not isnum(val): return bot.send_message(cid, "Нужно число!")
        pid, new_p = st["pid"], int(val)
        r_ = q("SELECT price FROM products WHERE id=?", (pid,))
        if not r_: return done("Товар не найден")
        q("UPDATE products SET price=? WHERE id=?", (new_p, pid))
        log_action(uid, "price", f"{pname(pid)}: {r_[0][0]} → {new_p} ₽")
        done(f"✅ Цена: {r_[0][0]} → {new_p} ₽" + (" (уведомляю тех, у кого товар в избранном)" if new_p < r_[0][0] else ""))
        if new_p < r_[0][0]: notify_fav_bg(pid, "price", r_[0][0], new_p)
    elif s == "welcome_set":
        if t.strip() == "-":
            q("INSERT INTO settings VALUES('welcome_promo','') ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value"); log_action(uid, "welcome_promo", "отключён"); done("✅ Приветственный промокод отключён")
        else:
            code = t.upper().replace(" ", "")
            if not q("SELECT 1 FROM promos WHERE code=?", (code,)):
                return bot.send_message(cid, "Такого промокода нет. Сначала создайте его («➕ Промокод»), затем пришлите код. «-» — отключить.")
            q("INSERT INTO settings VALUES('welcome_promo',?) ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value", (code,)); log_action(uid, "welcome_promo", code); done(f"✅ Новым клиентам будет выдаваться {code}")
    elif s == "addcat":
        qi("INSERT INTO categories(name) VALUES(?)", (t,)); log_action(uid, "category_add", t); done("✅ Категория добавлена")
    elif s == "p_name": st.update(s="p_price", name=t); bot.send_message(cid, "Цена (число, ₽):")
    elif s == "p_price":
        if not isnum(t): return bot.send_message(cid, "Нужно число!")
        st.update(s="p_sizes", price=int(t)); bot.send_message(cid, "Размеры через запятую (S,M,L) или - :")
    elif s == "p_sizes": st.update(s="p_descr", sizes=t.replace(" ", "")); bot.send_message(cid, "Описание:")
    elif s == "p_descr": st.update(s="p_photo", descr=t); bot.send_message(cid, "Фото (или - ):")
    elif s == "p_photo":
        _newp = qi("INSERT INTO products(cat_id,name,price,descr,sizes,photo) VALUES(?,?,?,?,?,?)", (st["cat"], st["name"], st["price"], st["descr"], st["sizes"] or "-", photo))
        log_action(uid, "product_add", f"{st['name']} — {st['price']} ₽")
        done("✅ Товар добавлен")
        notify_wishes_bg([_newp])
    elif s == "pr_code":
        code_ = t.upper().replace(" ", "")
        if not PROMO_CODE_RE.fullmatch(code_):
            return bot.send_message(cid, "Код: 3–20 символов — буквы, цифры, «-» или «_», без пробелов. Попробуйте ещё раз:")
        st.update(s="pr_pct", code=code_); bot.send_message(cid, "Скидка % (1-90):")
    elif s == "pr_pct":
        if not isnum(t) or not 0 < int(t) <= 90: return bot.send_message(cid, "Число от 1 до 90")
        st.update(s="pr_uses", pct=int(t)); bot.send_message(cid, "Кол-во использований (или - без ограничений):")
    elif s == "pr_uses":
        uses = -1 if t == "-" else (int(t) if isnum(t) else None)
        if uses is None or uses == 0: return bot.send_message(cid, "Число больше 0 или «-» (без ограничений)")
        existed = bool(q("SELECT 1 FROM promos WHERE code=?", (st["code"],)))
        q("INSERT INTO promos(code,percent,uses) VALUES(?,?,?) ON CONFLICT (code) DO UPDATE SET percent=EXCLUDED.percent, uses=EXCLUDED.uses", (st["code"], st["pct"], uses))
        log_action(uid, "promo_add", f"{st['code']} −{st['pct']}%" + (" (обновлён)" if existed else ""))
        S.pop(uid, None)
        bot.send_message(cid, f"✅ {st['code']} на {st['pct']}% " + ("обновлён" if existed else "создан"))
        tx_, kb_ = promos_view(); bot.send_message(cid, tx_, parse_mode="HTML", reply_markup=kb_)
    elif s == "pm_pct" and uid in ADMINS:
        if not isnum(t) or not 0 < int(t) <= 90: return bot.send_message(cid, "Число от 1 до 90")
        q("UPDATE promos SET percent=? WHERE code=?", (int(t), st["code"]))
        log_action(uid, "promo_edit", f"{st['code']}: скидка {int(t)}%")
        S.pop(uid, None)
        tx_, kb_ = promo_card(st["code"])
        if tx_: bot.send_message(cid, "✅ Скидка обновлена"); bot.send_message(cid, tx_, parse_mode="HTML", reply_markup=kb_)
    elif s == "pm_uses" and uid in ADMINS:
        uses = -1 if t == "-" else (int(t) if isnum(t) else None)
        if uses is None: return bot.send_message(cid, "Число (0 — выключить) или «-» без ограничений")
        q("UPDATE promos SET uses=? WHERE code=?", (uses, st["code"]))
        log_action(uid, "promo_edit", f"{st['code']}: использований {uses_label(uses)}")
        S.pop(uid, None)
        tx_, kb_ = promo_card(st["code"])
        if tx_: bot.send_message(cid, "✅ Лимит обновлён"); bot.send_message(cid, tx_, parse_mode="HTML", reply_markup=kb_)
    elif s == "user_search" and can(uid, "users"):
        qs = re.sub(r"[%_\\]", "", t.strip().lstrip("@"))[:40]
        if not qs: return bot.send_message(cid, "Пришлите ID, @username или часть имени.")
        USER_SEARCH[uid] = qs; S.pop(uid, None)
        tx_, kb_ = users_view(uid, 0); bot.send_message(cid, tx_, parse_mode="HTML", reply_markup=kb_)
    elif s == "news":
        qi("INSERT INTO news(text,photo,ts) VALUES(?,?,?)", (t, photo, int(time.time())))
        log_action(uid, "news", t[:80])
        broadcast_bg(m, cid); done("📢 Рассылка запущена, пришлю отчёт по окончании")
    elif s == "txt":
        q("INSERT INTO settings VALUES(?,?) ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value", (st["key"], t)); log_action(uid, "text", st["key"]); done("✅ Текст обновлён")
    elif s == "bc":
        log_action(uid, "broadcast", t[:80])
        broadcast_bg(m, cid); done("📢 Рассылка запущена, пришлю отчёт по окончании")
    elif s == "restore_zip" and uid in ADMINS:
        if not m.document:
            return bot.send_message(cid, "Пришлите ZIP-файл бэкапа. /cancel — отмена")
        fn = m.document.file_name or "backup.zip"
        if not fn.lower().endswith(".zip"):
            return bot.send_message(cid, "Нужен файл .zip (тот, что присылает «💾 Бэкап БД»).")
        if (m.document.file_size or 0) > 20 * 1024 * 1024:
            return bot.send_message(cid, "Telegram не даёт боту скачивать файлы больше 20 МБ. Положите копию в облако (S3_*) и выберите её там.")
        try:
            fi = bot.get_file(m.document.file_id)
            data_ = bot.download_file(fi.file_path)
        except Exception:
            traceback.print_exc()
            return bot.send_message(cid, "❌ Не удалось скачать файл, отправьте ещё раз.")
        restore_stage(uid, cid, data_, fn)
    elif s == "xl_upload":
        if not m.document:
            return bot.send_message(cid, "Пришлите файл .xlsx (или .csv). /cancel — отмена")
        fn = m.document.file_name or ""
        if (m.document.file_size or 0) > 5 * 1024 * 1024:
            return bot.send_message(cid, "Файл больше 5 МБ — разбейте его на части.")
        if not fn.lower().endswith((".xlsx", ".csv")):
            return bot.send_message(cid, "Нужен файл .xlsx (в Excel: Файл → Сохранить как → Книга Excel) или .csv")
        try:
            fi = bot.get_file(m.document.file_id)
            plan, errors, skipped = xl_parse(xl_read_rows(bot.download_file(fi.file_path), fn))
        except ImportError:
            return bot.send_message(cid, "На сервере не установлен openpyxl. Добавьте строку openpyxl в requirements.txt или пришлите файл в формате .csv")
        except ValueError as e:
            return bot.send_message(cid, f"❌ {e}")
        except Exception:
            traceback.print_exc()
            return bot.send_message(cid, "❌ Не удалось прочитать файл. Проверьте, что это обычный .xlsx без пароля, и отправьте снова.")
        S.pop(uid, None)
        if not plan:
            return bot.send_message(cid, xl_preview_text(fn, plan, errors, skipped).replace("\n\nПрименить?", "") + "\n\nЗагружать нечего.", parse_mode="HTML", reply_markup=back_kb(uid))
        XL_PENDING[uid] = {"plan": plan, "file": fn, "errors": len(errors), "ts": time.time()}
        bot.send_message(cid, xl_preview_text(fn, plan, errors, skipped), parse_mode="HTML",
                         reply_markup=ikb([[("✅ Применить", "xl:ok"), ("❌ Отмена", "xl:no")]]))
    elif s == "col_new":
        parts = [x.strip() for x in t.split("|", 1)]
        name = parts[0][:40]; name_en = parts[1][:40] if len(parts) > 1 else ""
        if len(name) < 2: return bot.send_message(cid, "Название слишком короткое.")
        if any(norm(n_) == norm(name) for (n_,) in q("SELECT name FROM collections")):
            return bot.send_message(cid, "Подборка с таким названием уже есть.")
        cid_ = qi("INSERT INTO collections(name,name_en) VALUES(?,?)", (name, name_en or name))
        log_action(uid, "collection", f"создана «{name}»")
        S.pop(uid, None)
        text_, kb_ = col_admin_view(cid_)
        bot.send_message(cid, "✅ Подборка создана. Отметьте в ней товары:")
        bot.send_message(cid, text_, parse_mode="HTML", reply_markup=kb_)
    elif s == "faq_q":
        if len(t) < 3: return bot.send_message(cid, "Напишите вопрос текстом (минимум 3 символа).")
        st.update(s="faq_kw", q=t[:100])
        bot.send_message(cid, "🔑 Ключевые слова через запятую — по ним бот поймёт, что клиент спрашивает именно об этом.\n"
                              "Пишите корни слов: <code>оплат, реквизит, карт</code> поймает «оплатить», «оплата», «реквизиты».", parse_mode="HTML")
    elif s == "faq_kw":
        kws = [k.strip().lower() for k in re.split(r"[,;\n]+", t) if k.strip()]
        if not kws or any(len(k) < 3 for k in kws):
            return bot.send_message(cid, "Нужно хотя бы одно слово, каждое — от 3 букв (короткие дают ложные срабатывания).")
        st.update(s="faq_a", kw=", ".join(kws))
        bot.send_message(cid, "💬 Текст ответа для клиента:")
    elif s == "faq_a":
        if len(t) < 3: return bot.send_message(cid, "Ответ слишком короткий.")
        st.update(s="faq_en", a=t[:1500])
        bot.send_message(cid, "🇬🇧 Перевод для англоязычных клиентов в формате:\n<code>Question | Answer</code>\nили «-», если перевод не нужен.", parse_mode="HTML")
    elif s == "faq_en":
        qe = ae = ""
        if t.strip() != "-":
            if "|" not in t: return bot.send_message(cid, "Формат: Question | Answer — или «-».")
            qe, ae = [x.strip() for x in t.split("|", 1)]
        qi("INSERT INTO faq(q_ru,q_en,a_ru,a_en,keywords,ts) VALUES(?,?,?,?,?,?)", (st["q"], qe, st["a"], ae, st["kw"], int(time.time())))
        log_action(uid, "faq", f"добавлен: {st['q']}")
        done("✅ Автоответ добавлен")
    elif s == "rv_reply":
        log_action(uid, "review", f"ответ на отзыв #{st['rid']}")
        q("UPDATE reviews SET reply=? WHERE id=?", (t, st["rid"]))
        r = q("SELECT user_id FROM reviews WHERE id=?", (st["rid"],))
        done("✅ Ответ сохранён")
        if r: safe_send(r[0][0], f"💬 Магазин ответил:\n{t}")

@bot.message_handler(commands=["cancel"])
@guard_msg
def cancel(m):
    uid = m.from_user.id
    S.pop(uid, None)
    br = is_banned(uid)
    if br and not is_staff(uid):
        return send_ban_notice(m.chat.id, uid, br)
    if q("SELECT 1 FROM agreements WHERE user_id=?", (uid,)):
        show_main_menu(m.chat.id, uid)
    else:
        ask_lang(m.chat.id, uid)

def ban_menu(chat, target):
    rows = [[(n_, f"bn:{target}:{v_}")] for n_, v_ in DURATIONS]
    bot.send_message(chat, f"🚫 На сколько забанить <code>{target}</code>?", parse_mode="HTML",
                     reply_markup=ikb([[(n_, f"bn:{target}:{v_}") for n_, v_ in DURATIONS[:3]],
                                       [(n_, f"bn:{target}:{v_}") for n_, v_ in DURATIONS[3:]],
                                       [("✖️ Отмена", "bn_x")]]))

@bot.message_handler(commands=["ban", "unban", "banlist"])
@guard_msg
def ban_cmds(m):
    uid = m.from_user.id
    if uid not in ADMINS: return
    parts = (m.text or "").split(maxsplit=3)
    cmd = parts[0].split("@")[0].lower()
    if cmd == "/banlist":
        return show_banlist(m.chat.id)
    if len(parts) < 2 or not parts[1].lstrip("-").isdigit():
        return bot.send_message(m.chat.id, "Использование:\n/ban ID [часы, 0 = навсегда] [причина]\n/unban ID\n/banlist\n\nПример: /ban 123456789 24 спам")
    target = int(parts[1])
    if cmd == "/unban":
        q("DELETE FROM blacklist WHERE user_id=?", (target,))
        log_action(uid, "unban", f"id {target}")
        safe_send(target, "✅ Доступ к боту восстановлен.")
        return bot.send_message(m.chat.id, f"✅ {target} разбанен")
    if target in ADMINS:
        return bot.send_message(m.chat.id, "Админа банить нельзя")
    if len(parts) == 2:
        return ban_menu(m.chat.id, target)
    hours = int(parts[2]) if isnum(parts[2]) else None
    if hours is None:
        return bot.send_message(m.chat.id, "Часы — число (0 = навсегда). Пример: /ban 123456789 24 спам")
    reason = parts[3] if len(parts) > 3 else ""
    apply_ban(target, hours * 3600, reason)
    log_action(uid, "ban", f"id {target}, {'навсегда' if not hours else str(hours) + ' ч.'}" + (f", причина: {reason}" if reason else ""))
    bot.send_message(m.chat.id, f"🚫 {target} забанен: {'навсегда' if not hours else str(hours) + ' ч.'}" + (f"\nПричина: {reason}" if reason else ""),
                     reply_markup=ikb([[("✅ Разбанить", f"unban:{target}")]]))

def show_banlist(chat):
    rows = q("""SELECT b.user_id, b.reason, b.until, u.name, u.username FROM blacklist b LEFT JOIN users u ON u.id=b.user_id
                ORDER BY b.ts DESC LIMIT 30""")
    rows = [r for r in rows if is_banned(r[0])]
    if not rows:
        return bot.send_message(chat, "🚫 Бан-лист пуст.\n\nЗабанить по ID: /ban ID [часы] [причина]")
    bot.send_message(chat, f"🚫 <b>Бан-лист</b> ({len(rows)}):", parse_mode="HTML")
    for uid_, reason, until, name, un in rows:
        when = time.strftime("%d.%m.%Y %H:%M", time.localtime(until)) if until else "навсегда"
        bot.send_message(chat, f"<b>{esc(name or '—')}</b> {esc('@' + un) if un else ''}\nID: <code>{uid_}</code>\nДо: {when}\nПричина: {esc(reason) or '—'}",
                         parse_mode="HTML", reply_markup=ikb([[("✅ Разбанить", f"unban:{uid_}")]]))

@bot.message_handler(content_types=["text", "photo", "document"])
@guard_msg
def any_msg(m):
    if m.chat.type != "private": return
    uid = m.from_user.id

    if setting("maintenance") == "1" and not is_staff(uid):
        return bot.send_message(m.chat.id, tr(uid, 'maint_text'), parse_mode="HTML")

    # Чёрный список (забаненный может только написать обжалование)
    if not is_staff(uid):
        br = is_banned(uid)
        if br:
            if S.get(uid, {}).get("s") == "appeal":
                return handle_state(m, S[uid])
            return send_ban_notice(m.chat.id, uid, br)
        if flood_hit(uid, limit=15, window=10):
            auto_ban_flood(uid, m.from_user.first_name)
            return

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
        if act == 'mgr' and mgr_perms(uid) is None: return
        return ACTIONS[act](m.chat.id, uid)

    if uid in S: return handle_state(m, S[uid])
    bot.send_message(m.chat.id, tr(uid, 'need_menu'), reply_markup=main_kb(uid))

def prod_sizes(sz):
    return [x.strip() for x in (sz or "").split(",") if x.strip()] or ["-"]

def cart_count(uid):
    return q("SELECT COALESCE(SUM(c.qty),0) FROM cart c JOIN products p ON p.id=c.product_id WHERE c.user_id=?", (uid,))[0][0]

def prod_kb(uid, pid):
    lang = get_lang(uid)
    p = q("SELECT cat_id,sizes,photo FROM products WHERE id=?", (pid,))
    if not p: return None
    cat, sz, ph = p[0]
    sizes = prod_sizes(sz)
    btns = []
    for i, s in enumerate(sizes):
        n_ = stock_of(pid, s)
        if n_ is not None and n_ <= 0:
            btns.append((f"❌ {s}" if s != "-" else ("❌ Нет в наличии" if lang=='ru' else "❌ Out of stock"), f"oos:{pid}:{i}"))
        else:
            btns.append(((s if s != "-" else ("🛒 В корзину" if lang=='ru' else "🛒 Add to cart")), f"add:{pid}:{i}"))
    is_fav = q("SELECT 1 FROM favorites WHERE user_id=? AND product_id=?", (uid, pid))
    fav_btn = ("💔 Убрать" if is_fav else "❤️ В избранное", f"unfav:{pid}" if is_fav else f"fav:{pid}")
    photos = [x.strip() for x in (ph or "").split(",") if x.strip()]
    extra = [[("🖼 Ещё фото", f"gallery:{pid}:1")]] if len(photos) > 1 else []
    cnt = cart_count(uid)
    cart_lbl = tr(uid, 'cart_btn') + (f" ({cnt})" if cnt else "")
    ab_rows = []
    for i_, n_ru_, n_en_, pr_ in also_bought(pid):
        nm = (n_ru_ if lang == 'ru' else (n_en_ or n_ru_))[:26]
        ab_rows.append([(f"🔥 {nm} — {pr_} ₽", f"prod:{i_}")])
    return ikb([btns[i:i + 4] for i in range(0, len(btns), 4)] + [[fav_btn]] + extra + ab_rows +
               [[(cart_lbl, "menu_cart"), (tr(uid, 'back_btn'), f"cat:{cat}")]])

def refresh_prod_kb(c, uid, pid):
    kb = prod_kb(uid, pid)
    if kb:
        try: bot.edit_message_reply_markup(c.message.chat.id, c.message.message_id, reply_markup=kb)
        except Exception: pass

@bot.callback_query_handler(func=lambda c: not c.data.startswith("menu_") and not c.data.startswith("onboard_") and not c.data.startswith("set_lang_"))
@guard_cb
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
            tx, kb = order_card(oid); notify_admins(tx, kb, st.get("photo"), perm="orders")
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
        elif r[0][0] not in ("conf", "paid"):
            toast = "Чек можно отправить только по подтверждённому заказу" if lang == 'ru' else "Only for confirmed orders"
        elif r[0][1]:
            toast = "Чек уже прикреплён" if lang == 'ru' else "Check already attached"
        else:
            S[uid] = {"s": "send_proof", "oid": oid}
            bot.send_message(chat, f"📎 Пришлите <b>фото</b> или <b>PDF</b> чека по заказу #{oid}\n\n/cancel — отмена" if lang == 'ru' else f"📎 Send a <b>photo</b> or <b>PDF</b> of the check for order #{oid}\n\n/cancel — cancel", parse_mode="HTML")
    elif a == "view_proof" and can(uid, "orders"):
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
    elif a == "set_price" and can(uid, "orders"):
        oid = int(d[1])
        S[uid] = {"s": "set_price", "oid": oid}
        bot.send_message(chat, f"💵 Введите цену для заказа #{oid} (только цифры):")
    elif a == "set_track" and can(uid, "orders"):
        oid = int(d[1])
        S[uid] = {"s": "set_track", "oid": oid}
        bot.send_message(chat, f"🚚 Введите трек-номер для заказа #{oid}:")
    elif a == "price_ok":
        oid = int(d[1])
        r = q("SELECT user_id, manager_price FROM orders WHERE id=?", (oid,))
        if r and r[0][0] == uid and r[0][1]:
            q("UPDATE orders SET client_ok=1 WHERE id=?", (oid,))
            bot.send_message(chat, f"✅ Вы согласились с ценой {r[0][1]} ₽ по заказу #{oid}.\nМенеджер скоро пришлёт реквизиты.")
            notify_admins(f"✅ Клиент согласился с ценой {r[0][1]} ₽ по заказу #{oid}", perm="orders")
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
            notify_admins(f"❌ Клиент отказался от цены по заказу #{oid}", perm="orders")
            try: bot.edit_message_reply_markup(chat, c.message.message_id, reply_markup=None)
            except Exception: pass
        else:
            toast = "Недоступно"

    # ---------- РЕКВИЗИТЫ ----------
    elif a == "send_req" and can(uid, "orders"):
        oid = int(d[1])
        S[uid] = {"s": "send_req", "oid": oid}
        bot.send_message(chat, f"💳 Введите реквизиты для заказа #{oid} (можно несколькими строками):")
    elif a == "ban" and uid in ADMINS:
        target = int(d[1])
        if target in ADMINS: toast = "Нельзя"
        else: ban_menu(chat, target)
    elif a == "bn" and uid in ADMINS:
        target, secs = int(d[1]), int(d[2])
        S[uid] = {"s": "ban_reason", "target": target, "secs": secs}
        try: bot.edit_message_text(f"🚫 {target} — {dur_label(secs)}\n\nНапишите причину (она будет показана пользователю) или «-» без причины:", chat, c.message.message_id)
        except Exception: bot.send_message(chat, "Напишите причину или «-»:")
    elif a == "bn_x":
        S.pop(uid, None); dele(chat, c.message.message_id)
    elif a == "appeal":
        if is_banned(uid):
            S[uid] = {"s": "appeal"}
            bot.send_message(chat, "📩 Напишите одним сообщением, почему бан нужно снять:" if lang == 'ru' else "📩 Write one message explaining why the ban should be lifted:")
        else:
            toast = "Бан уже снят" if lang == 'ru' else "Ban already lifted"
    elif a == "unban" and uid in ADMINS:
        target = int(d[1])
        q("DELETE FROM blacklist WHERE user_id=?", (target,))
        toast = f"✅ {target} разбанен"
        log_action(uid, "unban", f"id {target}")
        safe_send(target, "✅ Доступ к боту восстановлен.")
    elif a == "reorder":
        oid = int(d[1])
        r = q("SELECT items, total FROM orders WHERE id=? AND user_id=? AND preorder=0", (oid, uid))
        if not r:
            toast = "Нельзя повторить" if lang == 'ru' else "Can't repeat this order"
        else:
            old_items = q("SELECT product_id,size,qty FROM order_items WHERE order_id=?", (oid,))
            if not old_items:   # у очень старых заказов нет записей о составе
                bot.send_message(chat, f"🔄 Состав заказа #{oid} не сохранился — добавьте товары из каталога.\n\n{esc(r[0][0])}", parse_mode="HTML", reply_markup=ikb([[(tr(uid, 'cat_btn'), "menu_cat")]]))
            else:
                added, skipped = 0, []
                for pid_, size_, qty_ in old_items:
                    p_ = q("SELECT name,name_en,sizes FROM products WHERE id=?", (pid_,))
                    if not p_ or size_ not in prod_sizes(p_[0][2]):
                        skipped.append(esc(pname(pid_)) + sz_label(size_)); continue
                    nm = esc(p_[0][0] if lang == 'ru' else (p_[0][1] or p_[0][0])) + sz_label(size_)
                    lim = stock_of(pid_, size_)
                    have = q("SELECT qty FROM cart WHERE user_id=? AND product_id=? AND size=?", (uid, pid_, size_))
                    have = have[0][0] if have else 0
                    n_add = qty_ if lim is None else max(0, min(qty_, lim - have))
                    if n_add <= 0:
                        skipped.append(nm); continue
                    q("INSERT INTO cart(user_id,product_id,size,qty,ts) VALUES(?,?,?,?,?) ON CONFLICT(user_id,product_id,size) DO UPDATE SET qty=cart.qty+EXCLUDED.qty, ts=EXCLUDED.ts", (uid, pid_, size_, n_add, int(time.time())))
                    added += n_add
                    if n_add < qty_: skipped.append(nm + (f" (только {n_add} из {qty_})" if lang == 'ru' else f" (only {n_add} of {qty_})"))
                head = f"🔄 Заказ #{oid}: добавлено в корзину {added} шт." if lang == 'ru' else f"🔄 Order #{oid}: {added} item(s) added to cart"
                if skipped: head += ("\n⚠️ Нет в наличии / не полностью:\n• " if lang == 'ru' else "\n⚠️ Unavailable / partial:\n• ") + "\n• ".join(skipped)
                tx, kb = cart_view(uid)
                bot.send_message(chat, head + "\n\n" + tx, parse_mode="HTML", reply_markup=kb)
    elif a == "wish":
        w = WISH_PENDING.pop(uid, None)
        if not w:
            toast = "Устарело — повторите поиск" if lang == 'ru' else "Expired — please search again"
        elif q("SELECT 1 FROM wishes WHERE user_id=? AND LOWER(text)=?", (uid, w.lower())):
            toast = "Уже в ожидании" if lang == 'ru' else "Already waiting"
        elif q("SELECT COUNT(*) FROM wishes WHERE user_id=?", (uid,))[0][0] >= WISH_MAX:
            toast = f"Можно ждать не более {WISH_MAX} вещей" if lang == 'ru' else f"Up to {WISH_MAX} items at a time"
        else:
            q("INSERT INTO wishes(user_id,text,ts) VALUES(?,?,?)", (uid, w, int(time.time())))
            toast = "🔔 Сообщим, когда появится" if lang == 'ru' else "🔔 We'll let you know"
            try: bot.edit_message_reply_markup(chat, c.message.message_id, reply_markup=ikb([[(tr(uid, 'back_btn'), "menu_back")]]))
            except Exception: pass
    elif a == "ask_order":
        oid = int(d[1])
        r = q("SELECT 1 FROM orders WHERE id=? AND user_id=?", (oid, uid))
        if r:
            S[uid] = {"s": "sup", "order_ref": oid}
            bot.send_message(chat, f"💬 Напишите вопрос по заказу #{oid}:\n\n/cancel — отмена")

    elif a == "of" and can(uid, "orders"):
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
        lbl = ("Товары:" if prods else "В этой категории пока пусто 🙈") if lang=='ru' else ("Products:" if prods else "This category is empty 🙈")
        swap(c, lbl, ikb(rows))
    elif a == "prod":
        p = q("SELECT id,name,name_en,price,descr,descr_en,sizes,photo FROM products WHERE id=?", (int(d[1]),))
        if not p:
            toast = "Товар больше недоступен" if lang=='ru' else "Product is no longer available"
        else:
            pid, n_ru, n_en, pr, ds_ru, ds_en, sz, ph = p[0]
            name = n_ru if lang=='ru' else (n_en or n_ru)
            desc = ds_ru if lang=='ru' else (ds_en or ds_ru)
            text = f"<b>{esc(name)}</b>\n\n{esc(desc)}\n\n💰 <b>{pr} ₽</b>"
            if prod_sizes(sz) != ["-"]: text += "\n📏 Размер:" if lang=='ru' else "\n📏 Size:"
            low = [f"{s_}: {n_}" for s_ in prod_sizes(sz) for n_ in [stock_of(pid, s_)] if n_ is not None and 0 < n_ <= 3]
            if low: text += ("\n🔥 Осталось: " if lang=='ru' else "\n🔥 Left: ") + esc(", ".join(low))
            if also_bought(pid): text += "\n\n🔥 С этим берут:" if lang=='ru' else "\n\n🔥 Often bought together:"
            photos = [x.strip() for x in (ph or "").split(",") if x.strip()]
            kb = prod_kb(uid, pid)
            try:
                if photos: bot.send_photo(chat, photos[0], caption=text, reply_markup=kb, parse_mode="HTML")
                else: bot.send_message(chat, text, reply_markup=kb, parse_mode="HTML")
                dele(chat, c.message.message_id)   # удаляем старое только ПОСЛЕ успешной отправки
            except Exception:
                traceback.print_exc()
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
        pid = int(d[1])
        q("INSERT INTO favorites(user_id, product_id) VALUES(?,?) ON CONFLICT (user_id, product_id) DO NOTHING", (uid, pid))
        toast = "❤️ Добавлено в избранное" if lang=='ru' else "❤️ Added to favorites"
        refresh_prod_kb(c, uid, pid)
    elif a == "unfav":
        pid = int(d[1])
        q("DELETE FROM favorites WHERE user_id=? AND product_id=?", (uid, pid))
        toast = "Убрано из избранного" if lang=='ru' else "Removed from favorites"
        if len(d) > 2 and d[2] == "l": dele(chat, c.message.message_id)
        else: refresh_prod_kb(c, uid, pid)
    elif a == "add":
        pid = int(d[1])
        p = q("SELECT sizes FROM products WHERE id=?", (pid,))
        if not p:
            toast = "Товар больше недоступен" if lang=='ru' else "Product is no longer available"
        else:
            sizes = prod_sizes(p[0][0])
            size = sizes[int(d[2])] if d[2].isdigit() and int(d[2]) < len(sizes) else (d[2] if d[2] in sizes else None)
            if size is None:
                toast = "Откройте товар заново" if lang=='ru' else "Please reopen the product"
            else:
                lim = stock_of(pid, size)
                cur_q = q("SELECT qty FROM cart WHERE user_id=? AND product_id=? AND size=?", (uid, pid, size))
                if lim is not None and (cur_q[0][0] if cur_q else 0) + 1 > lim:
                    toast = (f"Больше нет в наличии (в наличии: {lim})" if lim > 0 else "Нет в наличии") if lang=='ru' else "No more in stock"
                    refresh_prod_kb(c, uid, pid)
                else:
                    q("INSERT INTO cart(user_id,product_id,size,qty,ts) VALUES(?,?,?,1,?) ON CONFLICT(user_id,product_id,size) DO UPDATE SET qty=cart.qty+1, ts=EXCLUDED.ts", (uid, pid, size, int(time.time())))
                    n = cart_count(uid)
                    toast = f"✅ В корзине: {n} шт." if lang=='ru' else f"✅ In cart: {n}"
                    refresh_prod_kb(c, uid, pid)
    elif a == "q":
        if len(d) >= 4:   # формат q:product_id:size:delta (размер может содержать ':', поэтому склеиваем середину)
            pid, sz_, dl = int(d[1]), ":".join(d[2:-1]), int(d[-1])
            if dl == 0: q("DELETE FROM cart WHERE user_id=? AND product_id=? AND size=?", (uid, pid, sz_))
            else:
                r_ = q("SELECT qty FROM cart WHERE user_id=? AND product_id=? AND size=?", (uid, pid, sz_))
                lim = stock_of(pid, sz_)
                if dl > 0 and r_ and lim is not None and r_[0][0] + dl > lim:
                    toast = f"Доступно только {lim} шт." if lang=='ru' else f"Only {lim} available"
                else:
                    q("UPDATE cart SET qty=qty+?, ts=? WHERE user_id=? AND product_id=? AND size=?", (dl, int(time.time()), uid, pid, sz_))
        else:             # очень старые кнопки (с rowid) больше не работают — просто обновим корзину
            toast = "Корзина обновлена" if lang=='ru' else "Cart refreshed"
        q("DELETE FROM cart WHERE user_id=? AND qty<=0", (uid,))
        tx, kb = cart_view(uid); swap(c, tx, kb)
    elif a == "clear":
        q("DELETE FROM cart WHERE user_id=?", (uid,)); tx, kb = cart_view(uid); swap(c, tx, kb)
    elif a == "promo":
        S[uid] = {"s": "promo"}; bot.send_message(chat, "🎟 Введи промокод:" if lang=='ru' else "🎟 Enter promo:")
    elif a == "unpromo":
        q("UPDATE users SET promo=NULL WHERE id=?", (uid,)); tx, kb = cart_view(uid); swap(c, tx, kb)
    elif a == "checkout":
        if not cart_data(uid)["rows"]: toast = "Пусто!" if lang=='ru' else "Empty!"
        else:
            finish_checkout(uid, chat, c.from_user.first_name)
            if cart_count(uid) == 0: dele(chat, c.message.message_id)   # заказ оформлен — старое сообщение корзины убираем
    elif a == "doc":
        if d[1] in ("terms", "agreement", "privacy"): swap(c, setting(f"{d[1]}_{lang}"), ikb([[(tr(uid, 'back_btn'), "menu_terms")]]))
    elif a == "ap" and can(uid, "apps"):
        aid, dec = int(d[1]), d[2]
        r = q("SELECT user_id,status FROM apps WHERE id=?", (aid,))
        if not r: toast = "Не найдена"
        elif r[0][1] != "new": toast = "Обработана"
        else:
            q("UPDATE apps SET status=? WHERE id=?", ("ok" if dec == "ok" else "no", aid))
            log_action(uid, "app", f"заявка #{aid}: " + ("принята" if dec == "ok" else "отклонена"))
            safe_send(r[0][0], "🎉 Принята!" if dec == "ok" else "❌ Отклонена.")
            toast = "✅" if dec == "ok" else "❌"
            _kb = ikb([[("👔 Выдать панель менеджера", f"mg:n:{r[0][0]}")]]) if (dec == "ok" and uid in ADMINS) else None
            try: bot.edit_message_reply_markup(chat, c.message.message_id, reply_markup=_kb)
            except Exception: pass
    elif a == "rvs": swap(c, "Оцени:" if lang=='ru' else "Rate:", ikb([[(f"{i}⭐", f"rv:{d[1]}:{i}") for i in range(1, 6)]]))
    elif a == "rv":
        oid, n = int(d[1]), int(d[2])
        if not q("SELECT 1 FROM orders WHERE id=? AND user_id=? AND status='done'", (oid, uid)) or q("SELECT 1 FROM reviews WHERE order_id=?", (oid,)): toast = "Недоступно"
        else:
            S[uid] = {"s": "rv_text", "order": oid, "rating": n}
            bot.send_message(chat, f"{n}⭐. Напиши отзыв (или - ) и фото:" if lang=='ru' else f"{n}⭐. Write a review (or - ) and photo:")
    elif a == "rvh" and can(uid, "reviews"):
        q("UPDATE reviews SET status=CASE status WHEN 'show' THEN 'hide' ELSE 'show' END WHERE id=?", (int(d[1]),)); toast = "Изменено"; log_action(uid, "review", f"скрыт/показан отзыв #{d[1]}")
    elif a == "rvd" and can(uid, "reviews"):
        q("DELETE FROM reviews WHERE id=?", (int(d[1]),)); toast = "🗑"; log_action(uid, "review", f"удалён отзыв #{d[1]}")
    elif a == "rvr" and can(uid, "reviews"):
        S[uid] = {"s": "rv_reply", "rid": int(d[1])}; bot.send_message(chat, "✍️ Ответ на отзыв:")
    elif a == "oc" and can(uid, "orders"):
        t, kb = order_card(int(d[1])); bot.send_message(chat, t, reply_markup=kb, parse_mode="HTML")
    elif a == "st" and can(uid, "orders") and not q("SELECT 1 FROM orders WHERE id=? AND status!=?", (int(d[1]), d[2])):
        toast = "Уже в этом статусе / заказ не найден"
    elif a == "st" and can(uid, "orders"):
        oid, code = int(d[1]), d[2]
        q("UPDATE orders SET status=? WHERE id=?", (code, oid))
        if code == "cancel": restore_stock(oid)
        cu = q("SELECT user_id FROM orders WHERE id=?", (oid,))[0][0]
        SHIP_WAIT.discard(oid)
        log_action(uid, "order_status", f"заказ #{oid} → {get_stat(uid, code)}")
        has_track = bool(q("SELECT track FROM orders WHERE id=?", (oid,))[0][0])
        if code == "ship" and not has_track:
            pass   # «Отправлен» уйдёт клиенту вместе с треком — ОДНИМ сообщением (см. ниже и set_track)
        else:
            notify_order_status(oid)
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
        if code == "ship" and not has_track:
            # Просим трек: клиент получит статус и трек одним сообщением
            S[uid] = {"s": "set_track", "oid": oid}
            ship_wait_start(uid, oid)
            bot.send_message(chat, f"🚚 Статус «Отправлен».\nВведите трек-номер для заказа #{oid} — клиент получит статус и трек одним сообщением.",
                             reply_markup=ikb([[("Отправить без трека", f"shipx:{oid}")]]))
        if code == "done":
            fr = q("SELECT ref_by, ref_rewarded FROM users WHERE id=?", (cu,))
            if fr and fr[0][0] and not fr[0][1]:
                q("UPDATE users SET ref_rewarded=1 WHERE id=?", (cu,))
                q("UPDATE users SET ref_bonus=COALESCE(ref_bonus,0)+1 WHERE id=?", (fr[0][0],))
                safe_send(fr[0][0], f"🎁 Друг выполнил заказ! Бонус {REF_OWNER}%.")
            try: bot.send_message(cu, "Спасибо за покупку! 💛 Оставь отзыв:", reply_markup=ikb([[("✍️ Отзыв", f"rvs:{oid}")]]))
            except Exception: pass
        t, kb = order_card(oid)
        try: bot.edit_message_text(t, chat, c.message.message_id, reply_markup=kb, parse_mode="HTML")
        except Exception:
            try: bot.edit_message_caption(_html_cut(t, 1000), chat, c.message.message_id, reply_markup=kb, parse_mode="HTML")
            except Exception: pass
        toast = f"Статус: {get_stat(uid, code)}"
    elif a == "shipx" and can(uid, "orders"):
        oid = int(d[1])
        if oid in SHIP_WAIT:
            SHIP_WAIT.discard(oid)
            st_ = S.get(uid)
            if st_ and st_.get("s") == "set_track" and st_.get("oid") == oid: S.pop(uid, None)
            notify_order_status(oid)
            log_action(uid, "order_ship", f"заказ #{oid}: отправлен без трека")
            toast = "Клиенту отправлен статус без трека"
        else:
            toast = "Уже отправлено"
        try: bot.edit_message_reply_markup(chat, c.message.message_id, reply_markup=None)
        except Exception: pass
    elif a == "reply" and can(uid, "support", "orders", "users"):
        S[uid] = {"s": "reply", "to": int(d[1]), "tid": int(d[2]) if len(d) > 2 else None}
        bot.send_message(chat, "✍️ Ответ клиенту (можно с фото):")
    elif a == "tk":
        S[uid] = {"s": "sup", "dialog": True}
        bot.send_message(chat, "✍️ Напишите сообщение менеджеру (можно с фото):\n\n/cancel — отмена" if lang=='ru' else "✍️ Write to the manager (photo allowed):\n\n/cancel — cancel", reply_markup=back_kb(uid))
    elif a == "th" and can(uid, "support", "orders", "users"):
        bot.send_message(chat, ticket_history_text(int(d[1])), parse_mode="HTML")
    elif a == "tc" and can(uid, "support", "orders", "users"):
        tid = int(d[1])
        r_ = q("SELECT user_id,status FROM tickets WHERE id=?", (tid,))
        if not r_ or r_[0][1] != "open": toast = "Уже закрыто"
        else:
            q("UPDATE tickets SET status='closed', last_ts=? WHERE id=?", (int(time.time()), tid))
            log_action(uid, "reply", f"закрыто обращение #{tid}")
            ru_c = get_lang(r_[0][0]) == 'ru'
            try: bot.send_message(r_[0][0], f"✅ Обращение #{tid} закрыто. Если остались вопросы — напишите в «🆘 Поддержка»." if ru_c else f"✅ Ticket #{tid} closed. Write to Support if you have more questions.")
            except Exception: pass
            toast = "✅ Закрыто"
            try: bot.edit_message_reply_markup(chat, c.message.message_id, reply_markup=None)
            except Exception: pass
    elif a == "apc" and uid in ADMINS:
        S[uid] = {"s": "p_name", "cat": int(d[1])}; bot.send_message(chat, "Название (RU):")
    elif a == "dp" and uid in ADMINS:
        _n = pname(int(d[1]))
        q("DELETE FROM products WHERE id=?", (int(d[1]),)); q("DELETE FROM cart WHERE product_id=?", (int(d[1]),)); q("DELETE FROM favorites WHERE product_id=?", (int(d[1]),)); q("DELETE FROM collection_items WHERE product_id=?", (int(d[1]),)); toast = "🗑 Удалён"
        log_action(uid, "product_del", _n)
    elif a == "dc" and uid in ADMINS:
        _r = q("SELECT name FROM categories WHERE id=?", (int(d[1]),)); log_action(uid, "category_del", (_r[0][0] if _r else f"#{d[1]}") + " (вместе с товарами)")
        q("DELETE FROM collection_items WHERE product_id IN (SELECT id FROM products WHERE cat_id=?)", (int(d[1]),))
        q("DELETE FROM cart WHERE product_id IN (SELECT id FROM products WHERE cat_id=?)", (int(d[1]),)); q("DELETE FROM favorites WHERE product_id IN (SELECT id FROM products WHERE cat_id=?)", (int(d[1]),)); q("DELETE FROM products WHERE cat_id=?", (int(d[1]),)); q("DELETE FROM categories WHERE id=?", (int(d[1]),)); toast = "🗑 Удалена"
    elif a == "dpr" and uid in ADMINS:
        q("DELETE FROM promos WHERE code=?", (d[1],)); toast = "🗑"; log_action(uid, "promo_del", d[1])
    elif a == "oos":
        pid = int(d[1])
        p_ = q("SELECT sizes FROM products WHERE id=?", (pid,))
        sizes_ = prod_sizes(p_[0][0]) if p_ else ["-"]
        size_ = sizes_[int(d[2])] if len(d) > 2 and int(d[2]) < len(sizes_) else sizes_[0]
        if q("SELECT 1 FROM stock_subs WHERE user_id=? AND product_id=? AND size=?", (uid, pid, size_)):
            toast = "🔔 Вы уже подписаны" if lang=='ru' else "🔔 Already subscribed"
        else:
            q("INSERT INTO stock_subs(user_id,product_id,size) VALUES(?,?,?) ON CONFLICT DO NOTHING", (uid, pid, size_))
            toast = (f"🔔 Сообщим, когда {size_} появится" if size_ != "-" else "🔔 Сообщим, когда появится") if lang=='ru' else "🔔 We'll notify you when it's back"
    elif a == "stk" and can(uid, "stock"):
        pid = int(d[1])
        p = q("SELECT name,sizes FROM products WHERE id=?", (pid,))
        if p:
            cur = q("SELECT size,qty FROM stock WHERE product_id=?", (pid,))
            S[uid] = {"s": "stk_set", "pid": pid}
            bot.send_message(chat, f"📦 <b>{esc(p[0][0])}</b>\nРазмеры: {esc(p[0][1] or '-')}\nСейчас: {esc(', '.join(f'{k}:{v}' for k, v in cur) or 'без лимита')}\n\nПришлите остатки так:\n<code>S:5, M:0, L:3</code>\n(без размеров: <code>-:5</code>)\n«-» — снять лимит.", parse_mode="HTML")
    elif a == "pp" and uid in ADMINS:
        pid = int(d[1])
        p = q("SELECT name,price FROM products WHERE id=?", (pid,))
        if p:
            S[uid] = {"s": "price_set", "pid": pid}
            bot.send_message(chat, f"✏️ {p[0][0]}\nСейчас: {p[0][1]} ₽\nНовая цена (число):")
    elif a == "mg" and uid in ADMINS:
        x = d[1]
        if x == "add":
            S[uid] = {"s": "mgr_add"}
            bot.send_message(chat, "👔 Кому выдать панель менеджера?\n\nПришлите ID, @username (человек должен был запускать бота) или перешлите любое его сообщение.\n\n/cancel — отмена")
        elif x == "l":
            tx_, kb_ = mgrs_view(); swap(c, tx_, kb_)
        elif x == "o":
            tx_, kb_ = mgr_edit_view(int(d[2]))
            if tx_: swap(c, tx_, kb_)
            else: toast = "Менеджер не найден"
        elif x == "t":
            t_id, perm = int(d[2]), d[3]
            cur = mgr_perms(t_id)
            if cur is None or perm not in MGR_PERMS: toast = "Не найдено"
            else:
                cur ^= {perm}
                q("UPDATE managers SET perms=? WHERE user_id=?", (",".join(p for p in MGR_PERMS if p in cur), t_id))
                log_action(uid, "manager_perm", f"id {t_id}: {MGR_PERMS[perm]} — " + ("выдано" if perm in cur else "забрано"))
                tx_, kb_ = mgr_edit_view(t_id); swap(c, tx_, kb_)
                toast = "✅ Выдано" if perm in cur else "⬜ Забрано"
        elif x == "d":
            t_id = int(d[2])
            q("DELETE FROM managers WHERE user_id=?", (t_id,)); S.pop(t_id, None)
            log_action(uid, "manager_del", f"id {t_id}")
            try: bot.send_message(t_id, "ℹ️ Панель менеджера отключена.", reply_markup=main_kb(t_id))
            except Exception: pass
            tx_, kb_ = mgrs_view(); swap(c, tx_, kb_); toast = "🗑 Панель забрана"
        elif x == "n":
            err = mgr_grant(uid, int(d[2]))
            if err: toast = err
            else:
                tx_, kb_ = mgr_edit_view(int(d[2]))
                bot.send_message(chat, "✅ Панель выдана (по умолчанию: заказы и обращения). Настройте права 👇\n\n" + tx_, parse_mode="HTML", reply_markup=kb_)
    elif a == "adm" and (uid in ADMINS or (d[1] in ADM_PERM and can(uid, ADM_PERM[d[1]]))):
        x = d[1]
        if x == "orders":
            bot.send_message(chat, "📦 Фильтр заказов:", reply_markup=ikb([
                [("🆕 Новые", "of:new"), ("✅ Подтверждённые", "of:conf")],
                [("💳 Оплаченные", "of:paid"), ("🚚 Отправленные", "of:ship")],
                [("🧵 Под заказ", "of:pre"), ("📎 С чеком", "of:proof")],
                [("Все активные", "of:active")]
            ]))
        elif x == "users":
            USER_SEARCH.pop(uid, None)
            tx_, kb_ = users_view(uid, 0); swap(c, tx_, kb_)
        elif x == "reviews":
            rs = q("SELECT id,rating,text,name,status,photo FROM reviews ORDER BY id DESC LIMIT 10")
            if not rs: bot.send_message(chat, "Нет отзывов")
            for i, r, tx, n, st_, ph in rs:
                t_ = f"⭐ #{i} {r}/5 — {n}\n{tx}"
                kb_ = ikb([[("👁 Скрыть/показать", f"rvh:{i}"), ("🗑", f"rvd:{i}")], [("💬 Ответить", f"rvr:{i}")]])
                if ph: bot.send_photo(chat, ph, caption=t_[:1000], reply_markup=kb_)
                else: bot.send_message(chat, t_, reply_markup=kb_)
        elif x == "stats":
            bot.send_message(chat, stats_text(), parse_mode="HTML")
        elif x == "mgrs":
            tx_, kb_ = mgrs_view(); bot.send_message(chat, tx_, parse_mode="HTML", reply_markup=kb_)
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
            tx_, kb_ = promos_view(); swap(c, tx_, kb_)
        elif x == "addpromo": S[uid] = {"s": "pr_code"}; bot.send_message(chat, PROMO_CODE_HINT)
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
            q("INSERT INTO settings VALUES('hiring',?) ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value", ("0" if setting("hiring") == "1" else "1",))
            try: bot.edit_message_reply_markup(chat, c.message.message_id, reply_markup=admin_kb())
            except Exception: bot.send_message(chat, "⚙️ Админ-панель", reply_markup=admin_kb())
            toast = "Открыт" if setting("hiring") == "1" else "Закрыт"
            log_action(uid, "hiring", toast)
        elif x == "maint":
            new_val = "0" if setting("maintenance") == "1" else "1"
            q("INSERT INTO settings VALUES('maintenance',?) ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value", (new_val,))
            try: bot.edit_message_reply_markup(chat, c.message.message_id, reply_markup=admin_kb())
            except Exception: bot.send_message(chat, "⚙️ Админ-панель", reply_markup=admin_kb())
            toast = "Тех. работы ВКЛ" if new_val == "1" else "Тех. работы ВЫКЛ"
            log_action(uid, "maintenance", "включены" if new_val == "1" else "выключены")
        elif x == "banlist": show_banlist(chat)
        elif x == "xl":
            S[uid] = {"s": "xl_upload"}
            bot.send_message(chat, XL_HELP, parse_mode="HTML")
            try: bot.send_document(chat, xl_catalog_file(), caption="📄 Текущий каталог в формате загрузки")
            except Exception: traceback.print_exc()
        elif x == "cols":
            text_, kb_ = cols_admin_view(); bot.send_message(chat, text_, parse_mode="HTML", reply_markup=kb_)
        elif x == "faq":
            text_, kb_ = faq_admin_view(); bot.send_message(chat, text_, parse_mode="HTML", reply_markup=kb_)
        elif x == "log":
            text_, kb_ = log_view(0); bot.send_message(chat, text_, parse_mode="HTML", reply_markup=kb_)
        elif x == "banid":
            S[uid] = {"s": "ban_id"}
            bot.send_message(chat, "Пришлите ID пользователя (его видно в карточке заказа и в «👥 Пользователи»):")
        elif x == "stock":
            ps = q("SELECT id,name FROM products LIMIT 60")
            bot.send_message(chat, "📦 Выберите товар:" if ps else "Товаров нет", reply_markup=ikb([[(n, f"stk:{i}")] for i, n in ps]))
        elif x == "price":
            ps = q("SELECT id,name,price FROM products LIMIT 60")
            bot.send_message(chat, "✏️ Выберите товар:" if ps else "Товаров нет", reply_markup=ikb([[(f"{n} — {p_} ₽", f"pp:{i}")] for i, n, p_ in ps]))
        elif x == "export":
            try:
                f = export_orders_file()
                bot.send_document(chat, f, caption=f"📥 Заказы на {time.strftime('%d.%m.%Y %H:%M')}")
                log_action(uid, "export", "выгрузка заказов")
            except Exception as e:
                toast = f"Ошибка: {e}"
        elif x == "welcome":
            cur = setting("welcome_promo")
            S[uid] = {"s": "welcome_set"}
            bot.send_message(chat, f"🎁 Сейчас: {cur or 'отключён'}\n\nПришлите код существующего промокода, который получает каждый новый клиент. «-» — отключить.")
        elif x == "bc": S[uid] = {"s": "bc"}; bot.send_message(chat, "Сообщение для рассылки:")
        elif x == "restore":
            S[uid] = {"s": "restore_zip"}
            kb_ = ([[("☁️ Выбрать копию из облака", "rs:cloud")]] if cloud_enabled() else []) + [[("❌ Отмена", "rs:no")]]
            bot.send_message(chat, "♻️ <b>Восстановление из бэкапа</b>\n\nПришлите ZIP-файл бэкапа (его присылает кнопка «💾 Бэкап БД» и автобэкап)."
                                   + ("" if cloud_enabled() else "\n\nИз облака брать нельзя — оно не настроено (S3_* в переменных окружения).")
                                   + "\n\n⚠️ Данные в таблицах будут заменены данными из файла. Перед этим я пришлю копию текущей базы, а если что-то пойдёт не так — ничего не изменится.",
                             parse_mode="HTML", reply_markup=ikb(kb_))
        elif x == "backup":
            try:
                bot.answer_callback_query(c.id, "⏳ Делаю бэкап…")
            except Exception: pass
            try:
                cloud_ = do_backup(chat, manual=True)
                toast = None
                log_action(uid, "backup", "бэкап базы · облако: " + cloud_[:60])
            except Exception as e:
                toast = f"Ошибка: {str(e)[:150]}"
    elif a == "ul" and can(uid, "users"):
        x = d[1]
        if x == "s":
            S[uid] = {"s": "user_search"}
            bot.send_message(chat, "🔍 Пришлите ID, @username или часть имени пользователя.\n\n/cancel — отмена")
        else:
            if x == "x": USER_SEARCH.pop(uid, None)
            tx_, kb_ = users_view(uid, int(x) if x.isdigit() else 0); swap(c, tx_, kb_)
    elif a == "uc" and can(uid, "users"):
        tx_, kb_ = user_card(int(d[1]), uid, int(d[2]) if len(d) > 2 and d[2].isdigit() else 0)
        if tx_: swap(c, tx_, kb_)
        else: toast = "Пользователь не найден"
    elif a == "pm" and uid in ADMINS:
        x = d[1]; code = ":".join(d[2:])
        has = bool(code) and bool(q("SELECT 1 FROM promos WHERE code=?", (code,)))
        if x == "l":
            tx_, kb_ = promos_view(); swap(c, tx_, kb_)
        elif x == "new":
            S[uid] = {"s": "pr_code"}; bot.send_message(chat, PROMO_CODE_HINT)
        elif x == "wel0":
            q("INSERT INTO settings VALUES('welcome_promo','') ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value")
            log_action(uid, "welcome_promo", "отключён")
            tx_, kb_ = promos_view(); swap(c, tx_, kb_); toast = "Приветственный отключён"
        elif not has:
            toast = "Промокод не найден"
        elif x == "o":
            tx_, kb_ = promo_card(code); swap(c, tx_, kb_)
        elif x == "pct":
            S[uid] = {"s": "pm_pct", "code": code}
            bot.send_message(chat, f"✏️ {code}: новая скидка в % (1–90)\n\n/cancel — отмена")
        elif x == "uses":
            S[uid] = {"s": "pm_uses", "code": code}
            bot.send_message(chat, f"🔢 {code}: сколько использований осталось?\nЧисло (0 — выключить промокод) или «-» без ограничений.\n\n/cancel — отмена")
        elif x == "wel":
            on = setting("welcome_promo") != code
            q("INSERT INTO settings VALUES('welcome_promo',?) ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value", (code if on else "",))
            log_action(uid, "welcome_promo", code if on else "отключён")
            tx_, kb_ = promo_card(code); swap(c, tx_, kb_)
            toast = "🎁 Теперь приветственный" if on else "Снят с приветственного"
        elif x == "del":
            swap(c, f"🗑 Удалить промокод <b>{esc(code)}</b>?", ikb([[("🗑 Да, удалить", _cbd("pm", "delok", code)), ("❌ Нет", _cbd("pm", "o", code))]]))
        elif x == "delok":
            q("DELETE FROM promos WHERE code=?", (code,))
            q("UPDATE users SET promo=NULL WHERE promo=?", (code,))
            if setting("welcome_promo") == code: q("INSERT INTO settings VALUES('welcome_promo','') ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value")
            log_action(uid, "promo_del", code)
            tx_, kb_ = promos_view(); swap(c, tx_, kb_); toast = "🗑 Промокод удалён"
    elif a == "user_orders" and can(uid, "users", "orders"):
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
                if track: text += f"Трек: <code>{esc(track)}</code>\n"
                text += f"\n{esc(items[:400])}"
                bot.send_message(chat, text, parse_mode="HTML", reply_markup=ikb([
                    [("💬 Написать", f"reply:{uid_}"), ("📦 Карточка", f"oc:{i}")]
                ]))
    # ---------- ПОДБОРКИ (клиент) ----------
    elif a == "col":
        r_ = q("SELECT name,name_en FROM collections WHERE id=?", (int(d[1]),))
        if not r_:
            toast = "Подборка недоступна" if lang == 'ru' else "Collection unavailable"
        else:
            prods = q("SELECT p.id,p.name,p.name_en,p.price FROM collection_items i JOIN products p ON p.id=i.product_id WHERE i.coll_id=? ORDER BY i.seq DESC LIMIT 40", (int(d[1]),))
            rows = [[((n_ru if lang == 'ru' else (n_en or n_ru)) + f" — {p_} ₽", f"prod:{i}")] for i, n_ru, n_en, p_ in prods]
            rows.append([(tr(uid, 'back_btn'), "menu_cat")])
            title = r_[0][0] if lang == 'ru' else (r_[0][1] or r_[0][0])
            swap(c, f"<b>{esc(title)}</b>\n" + (("Товары:" if lang == 'ru' else "Products:") if prods else ("Пока пусто 🙈" if lang == 'ru' else "Empty for now 🙈")), ikb(rows))

    # ---------- ПОДБОРКИ (админ) ----------
    elif a == "cm" and uid in ADMINS:
        if d[1] == "new":
            S[uid] = {"s": "col_new"}
            bot.send_message(chat, "⭐ Название подборки. Можно с эмодзи. Английское название — через « | »:\n<code>🔥 Хиты | 🔥 Bestsellers</code>\n\n/cancel — отмена", parse_mode="HTML")
        else:
            cid_ = int(d[1]); x_ = d[2] if len(d) > 2 else "0"
            cn_ = q("SELECT name FROM collections WHERE id=?", (cid_,))
            if not cn_:
                toast = "Подборка не найдена"
            elif x_ == "del":
                q("DELETE FROM collection_items WHERE coll_id=?", (cid_,)); q("DELETE FROM collections WHERE id=?", (cid_,))
                log_action(uid, "collection", f"удалена «{cn_[0][0]}»")
                text_, kb_ = cols_admin_view(); swap(c, text_, kb_); toast = "🗑 Подборка удалена"
            else:
                page_ = 0
                if x_ == "clr":
                    q("DELETE FROM collection_items WHERE coll_id=?", (cid_,))
                    log_action(uid, "collection", f"очищена «{cn_[0][0]}»"); toast = "Подборка очищена"
                elif x_.isdigit(): page_ = int(x_)
                text_, kb_ = col_admin_view(cid_, page_); swap(c, text_, kb_)
    elif a == "ct" and uid in ADMINS:
        cid_, pid_, page_ = int(d[1]), int(d[2]), int(d[3])
        cn_ = q("SELECT name FROM collections WHERE id=?", (cid_,))
        if not cn_ or not q("SELECT 1 FROM products WHERE id=?", (pid_,)):
            toast = "Товар или подборка не найдены"
        else:
            if q("SELECT 1 FROM collection_items WHERE coll_id=? AND product_id=?", (cid_, pid_)):
                q("DELETE FROM collection_items WHERE coll_id=? AND product_id=?", (cid_, pid_)); verb = "убран из"
            else:
                q("INSERT INTO collection_items(coll_id, product_id) VALUES(?,?) ON CONFLICT (coll_id, product_id) DO NOTHING", (cid_, pid_)); verb = "добавлен в"
            log_action(uid, "collection", f"«{pname(pid_)}» {verb} «{cn_[0][0]}»")
            text_, kb_ = col_admin_view(cid_, page_); swap(c, text_, kb_)

    # ---------- АВТООТВЕТЫ ----------
    elif a == "faq":
        r_ = q("SELECT q_ru,q_en,a_ru,a_en FROM faq WHERE id=?", (int(d[1]),))
        if not r_:
            toast = "Вопрос недоступен" if lang == 'ru' else "Question unavailable"
        else:
            qr, qe, ar, ae = r_[0]
            bot.send_message(chat, f"❓ <b>{esc(qr if lang == 'ru' else (qe or qr))}</b>\n\n{esc(ar if lang == 'ru' else (ae or ar))}\n\n"
                             + ("Не нашли ответ? Нажмите «Назад» и напишите свой вопрос — менеджер ответит." if lang == 'ru' else
                                "Didn't find the answer? Press Back and write your question — a manager will reply."),
                             parse_mode="HTML", reply_markup=ikb([[("🔙 Назад" if lang == 'ru' else "🔙 Back", "menu_sup")]]))
    elif a == "faq_s":
        S[uid] = {"s": "faq_search"}
        bot.send_message(chat, "🔍 Напишите, что ищете (например: оплата, доставка, возврат):\n\n/cancel — отмена" if lang == 'ru'
                         else "🔍 Write what you're looking for (e.g. payment, delivery, returns):\n\n/cancel — cancel", reply_markup=back_kb(uid))
    elif a == "faq_ok":
        FAQ_PENDING.pop(uid, None)
        try: bot.edit_message_reply_markup(chat, c.message.message_id, reply_markup=None)
        except Exception: pass
        bot.send_message(chat, "Рады помочь! 💛 Если появятся вопросы — пишите." if lang == 'ru' else "Glad to help! 💛 Write us if you have more questions.", reply_markup=back_kb(uid))
    elif a == "faq_fwd":
        p_ = FAQ_PENDING.pop(uid, None)
        try: bot.edit_message_reply_markup(chat, c.message.message_id, reply_markup=None)
        except Exception: pass
        if not p_:
            toast = "Устарело — напишите вопрос ещё раз" if lang == 'ru' else "Expired — please write your question again"
        else:
            support_to_admins(uid, c.from_user.first_name, c.from_user.username, p_["text"])
            bot.send_message(chat, "✅ Сообщение отправлено менеджеру.\nОн ответит вам сюда же." if lang == 'ru' else "✅ Sent to manager.", reply_markup=back_kb(uid))
    elif a == "fa" and uid in ADMINS:
        if d[1] == "add":
            S[uid] = {"s": "faq_q"}
            bot.send_message(chat, "❓ Вопрос — так он будет в списке у клиентов, например: «Как оплатить заказ?»\n\n/cancel — отмена")
        elif d[1] == "del":
            r_ = q("SELECT q_ru FROM faq WHERE id=?", (int(d[2]),))
            if r_:
                q("DELETE FROM faq WHERE id=?", (int(d[2]),)); log_action(uid, "faq", f"удалён: {r_[0][0]}"); toast = "🗑 Удалено"
            text_, kb_ = faq_admin_view(); swap(c, text_, kb_)
        elif d[1] == "tg":
            new_val = "0" if setting("faq_auto") != "0" else "1"
            q("INSERT INTO settings VALUES('faq_auto',?) ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value", (new_val,))
            log_action(uid, "faq_auto", "включены" if new_val == "1" else "выключены")
            toast = "Автоответ ВКЛ" if new_val == "1" else "Автоответ ВЫКЛ"
            text_, kb_ = faq_admin_view(); swap(c, text_, kb_)

    # ---------- ВОССТАНОВЛЕНИЕ ИЗ БЭКАПА ----------
    elif a == "rs" and uid in ADMINS:
        x = d[1]
        if x in ("no", "go"):
            try: bot.edit_message_reply_markup(chat, c.message.message_id, reply_markup=None)
            except Exception: pass
        if x == "no":
            RESTORE_PENDING.pop(uid, None); RESTORE_LIST.pop(uid, None)
            if (S.get(uid) or {}).get("s") == "restore_zip": S.pop(uid, None)
            toast = "Отменено"
        elif x == "cloud":
            if not cloud_enabled(): toast = "Облако не настроено"
            else:
                try:
                    items = cloud_list()[:8]
                except Exception as e:
                    items = None; bot.send_message(chat, f"❌ Не удалось открыть облако: {esc(str(e)[:150])}")
                if items is not None:
                    if not items: toast = "В облаке пока нет копий"
                    else:
                        RESTORE_LIST[uid] = [k_ for k_, _, _ in items]
                        rows_ = [[(f"{lm.strftime('%d.%m %H:%M')} · {max(1, sz // 1024)} КБ", f"rs:pick:{i}")] for i, (k_, sz, lm) in enumerate(items)]
                        rows_.append([("❌ Отмена", "rs:no")])
                        bot.send_message(chat, "☁️ Выберите копию (свежие сверху):", reply_markup=ikb(rows_))
        elif x == "pick":
            keys_ = RESTORE_LIST.get(uid) or []
            i_ = int(d[2]) if len(d) > 2 and d[2].isdigit() else -1
            if not (0 <= i_ < len(keys_)): toast = "Список устарел — откройте заново"
            else:
                try:
                    bot.answer_callback_query(c.id, "⏳ Скачиваю…")
                except Exception: pass
                try: data_ = cloud_download(keys_[i_])
                except Exception as e: data_ = None; bot.send_message(chat, f"❌ Не удалось скачать: {esc(str(e)[:150])}")
                if data_: restore_stage(uid, chat, data_, keys_[i_].split("/")[-1])
        elif x == "go":
            p_ = RESTORE_PENDING.pop(uid, None)
            if not p_ or time.time() - p_["ts"] > 900: toast = "Устарело — начните заново"
            else:
                try:
                    bot.answer_callback_query(c.id, "⏳ Восстанавливаю…")
                except Exception: pass
                try:
                    safety = make_backup_bytes()      # страховка: текущая база уходит админу ДО замены
                    f_ = io.BytesIO(safety); f_.name = "before_restore_" + backup_name()
                    if len(safety) <= TG_FILE_LIMIT:
                        bot.send_document(chat, f_, caption="🛟 Копия базы ДО восстановления (на случай, если файл окажется не тот)")
                    counts = restore_from_files(p_["files"])
                    log_action(uid, "restore", f"{p_['src']}: таблиц {len(counts)}, строк {sum(counts.values())}")
                    bot.send_message(chat, f"✅ <b>База восстановлена</b> из {esc(p_['src'])}\nТаблиц: {len(counts)}, строк: {sum(counts.values())}",
                                     parse_mode="HTML", reply_markup=back_kb(uid))
                except Exception as e:
                    traceback.print_exc()
                    bot.send_message(chat, f"❌ Не удалось восстановить: {esc(str(e)[:300])}\nБаза не изменена (транзакция откатена).", reply_markup=back_kb(uid))

    # ---------- EXCEL: подтверждение ----------
    elif a == "xl" and uid in ADMINS:
        p_ = XL_PENDING.pop(uid, None)
        try: bot.edit_message_reply_markup(chat, c.message.message_id, reply_markup=None)
        except Exception: pass
        if d[1] == "no":
            toast = "Отменено"
        elif not p_:
            toast = "Устарело — загрузите файл заново"
        else:
            try:
                r_ = xl_apply(p_["plan"])
                notify_wishes_bg(r_["new_ids"])
                log_action(uid, "excel", f"{p_['file']}: создано {r_['created']}, обновлено {r_['updated']}, "
                                         f"новых категорий {r_['cats']}, строк с ошибками пропущено {p_['errors']}")
                bot.send_message(chat, f"✅ Готово!\n➕ Создано товаров: {r_['created']}\n✏️ Обновлено: {r_['updated']}"
                                       + (f"\n📁 Новых категорий: {r_['cats']}" if r_['cats'] else "")
                                       + (f"\n⭐ Новых подборок: {r_['newcols']}" if r_['newcols'] else ""), reply_markup=back_kb(uid))
            except Exception:
                traceback.print_exc()
                bot.send_message(chat, "❌ Ошибка при записи. Ничего не изменено — исправьте файл и загрузите снова.")

    # ---------- ЖУРНАЛ ----------
    elif a == "lg" and uid in ADMINS:
        if d[1] == "file":
            try: bot.send_document(chat, export_log_file(), caption="🧾 Журнал действий")
            except Exception as e: toast = f"Ошибка: {e}"
        else:
            text_, kb_ = log_view(int(d[1])); swap(c, text_, kb_)
    elif a == "menu_sup":
        open_sup(chat, uid)
    elif is_staff(uid) and uid not in ADMINS and a in ("ban", "bn", "unban", "adm", "mg", "dp", "dc", "pp", "apc", "dpr", "pm"):
        toast = "🔒 Нет доступа — это может только админ"
    try: bot.answer_callback_query(c.id, toast)
    except Exception: pass

def _keepalive():
    """Render Web Service требует открытый порт, иначе бот считается мёртвым."""
    port = os.getenv("PORT")
    if not port: return
    from http.server import BaseHTTPRequestHandler, HTTPServer
    class H(BaseHTTPRequestHandler):
        def do_GET(self): self.send_response(200); self.end_headers(); self.wfile.write(b"ok")
        def do_HEAD(self): self.send_response(200); self.end_headers()
        def log_message(self, *a): pass
    HTTPServer(("0.0.0.0", int(port)), H).serve_forever()

if __name__ == "__main__":
    print(f"{SHOP}: бот запущен (Polling Mode)")
    threading.Thread(target=_keepalive, daemon=True).start()
    announce_version()
    try: bot.remove_webhook()
    except Exception: pass
    bot.infinity_polling(skip_pending=True, timeout=30, long_polling_timeout=30)
