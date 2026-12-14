import json
import os
import random
import re
import secrets
import sqlite3
import uuid
from datetime import datetime, timedelta, timezone
from functools import wraps

import requests
from flask import Flask, g, jsonify, render_template, request, session
from flask_socketio import SocketIO, emit, join_room
from werkzeug.security import check_password_hash, generate_password_hash

try:
    import psycopg2
    from psycopg2.extras import RealDictCursor
except ImportError:
    psycopg2 = None
    RealDictCursor = None

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
TEMPLATES_DIR = os.path.join(BASE_DIR, "templates")
os.makedirs(TEMPLATES_DIR, exist_ok=True)

DATABASE_URL = (os.getenv("DATABASE_URL") or "").strip()
USE_POSTGRES = DATABASE_URL.startswith(("postgres://", "postgresql://"))

DB_PATH = os.getenv("DB_PATH", os.path.join(BASE_DIR, "app_data.db"))
if not USE_POSTGRES:
    os.makedirs(os.path.dirname(os.path.abspath(DB_PATH)), exist_ok=True)

app = Flask(__name__, template_folder=TEMPLATES_DIR)
app.config["SECRET_KEY"] = os.getenv("SECRET_KEY", "change-this-secret-key-2026")
app.config["MAX_CONTENT_LENGTH"] = 8 * 1024 * 1024

# إعدادات الكوكيز لتوافق WebView في تطبيقات .apk مع روابط HTTPS
app.config["SESSION_COOKIE_SAMESITE"] = "None"
app.config["SESSION_COOKIE_SECURE"] = os.getenv("COOKIE_SECURE", "true").lower() != "false"
app.config["SESSION_COOKIE_HTTPONLY"] = True

socketio = SocketIO(app, cors_allowed_origins="*", async_mode="threading")

ADMIN_EMAIL = os.getenv("ADMIN_EMAIL", "admin@app.com").strip().lower()
ADMIN_PASSWORD = os.getenv("ADMIN_PASSWORD", "admin123")
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "").strip()

QUIZ_BANK = [
    {"id": 1, "q": "ما هي عاصمة اليابان؟", "options": ["طوكيو", "سيول", "بكين", "بانكوك"], "ans": "طوكيو"},
    {"id": 2, "q": "كم عدد أيام السنة الكبيسة؟", "options": ["364", "365", "366", "360"], "ans": "366"},
    {"id": 3, "q": "ما هو أكبر كوكب في المجموعة الشمسية؟", "options": ["الأرض", "المريخ", "المشتري", "زحل"], "ans": "المشتري"},
    {"id": 4, "q": "كم عدد ألوان قوس قزح؟", "options": ["5", "6", "7", "8"], "ans": "7"},
    {"id": 5, "q": "ما هو أسرع حيوان بري في العالم؟", "options": ["الأسد", "الفهد", "النمر", "الغزال"], "ans": "الفهد"},
    {"id": 6, "q": "كم عدد لاعبي فريق كرة القدم في الملعب؟", "options": ["9", "10", "11", "12"], "ans": "11"},
    {"id": 7, "q": "ما هي أطول سورة في القرآن الكريم؟", "options": ["آل عمران", "البقرة", "النساء", "المائدة"], "ans": "البقرة"},
    {"id": 8, "q": "ما هو العنصر الكيميائي الذي رمزه O؟", "options": ["الذهب", "الأكسجين", "الفضة", "الحديد"], "ans": "الأكسجين"},
    {"id": 9, "q": "كم عدد قارات العالم؟", "options": ["5", "6", "7", "8"], "ans": "7"},
    {"id": 10, "q": "ما هي العملة الرسمية للمملكة المتحدة؟", "options": ["اليورو", "الدولار", "الجنيه الإسترليني", "الفرنك"], "ans": "الجنيه الإسترليني"},
    {"id": 11, "q": "كم دقيقة في ساعتين ونصف؟", "options": ["120", "140", "150", "160"], "ans": "150"},
    {"id": 12, "q": "ما هو أضخم حيوان بحري؟", "options": ["القرش الأبيض", "الحوت الأزرق", "الأخطبوط", "الدلفين"], "ans": "الحوت الأزرق"},
]

SCRAMBLE_WORDS = [
    {"word": "برمجة", "hint": "كتابة الأكواد وبناء التطبيقات"},
    {"word": "سيارة", "hint": "وسيلة نقل بأربع عجلات"},
    {"word": "تحدي", "hint": "منافسة بين لاعبين"},
    {"word": "مكافأة", "hint": "جائزة تحصل عليها عند الفوز"},
    {"word": "الجزائر", "hint": "بلد المليون ونصف المليون شهيد"},
    {"word": "سحابة", "hint": "تجمع بخار الماء في السماء"},
    {"word": "بطولة", "hint": "مسابقة كبرى بين متنافسين"},
    {"word": "صندوق", "hint": "يُفتح يوم الجمعة للحصول على نقاط"},
]

ACTIVE_ROOMS = {}
ONLINE_USERS = {}


def _adapt_sql(sql: str) -> str:
    if not USE_POSTGRES:
        return sql
    adapted = sql.replace("?", "%s")
    adapted = re.sub(
        r"INSERT\s+OR\s+IGNORE\s+INTO\s+([a-zA-Z0-9_]+)\s*\(([^)]+)\)\s*VALUES\s*\(([^)]+)\)",
        r"INSERT INTO \1 (\2) VALUES (\3) ON CONFLICT DO NOTHING",
        adapted,
        flags=re.IGNORECASE,
    )
    adapted = re.sub(
        r"INSERT\s+OR\s+REPLACE\s+INTO\s+daily_quizzes\s*\(quiz_date,\s*questions_json\)\s*VALUES\s*\(([^)]+)\)",
        r"INSERT INTO daily_quizzes (quiz_date, questions_json) VALUES (\1) ON CONFLICT (quiz_date) DO UPDATE SET questions_json = EXCLUDED.questions_json",
        adapted,
        flags=re.IGNORECASE,
    )
    return adapted


class DbCursor:
    def __init__(self, raw_cur, is_postgres: bool, last_inserted_id=None):
        self._cur = raw_cur
        self._is_postgres = is_postgres
        self.lastrowid = last_inserted_id

    def fetchone(self):
        row = self._cur.fetchone()
        if row is None:
            return None
        if self._is_postgres:
            return dict(row)
        return dict(row) if isinstance(row, sqlite3.Row) else row

    def fetchall(self):
        rows = self._cur.fetchall()
        if self._is_postgres:
            return [dict(r) for r in rows]
        return [dict(r) if isinstance(r, sqlite3.Row) else r for r in rows]


class DbConn:
    def __init__(self):
        self.is_postgres = USE_POSTGRES
        if self.is_postgres:
            if psycopg2 is None:
                raise RuntimeError("psycopg2-binary غير مثبت. أضفه إلى requirements.txt.")
            dsn = DATABASE_URL
            if dsn.startswith("postgres://"):
                dsn = "postgresql://" + dsn[len("postgres://"):]
            self._conn = psycopg2.connect(dsn, cursor_factory=RealDictCursor)
        else:
            conn = sqlite3.connect(DB_PATH, check_same_thread=False)
            conn.row_factory = sqlite3.Row
            self._conn = conn

    def execute(self, sql: str, params=()):
        q = _adapt_sql(sql)
        cur = self._conn.cursor()
        last_id = None
        if self.is_postgres and re.match(r"^\s*INSERT\s+INTO\s+", q, flags=re.IGNORECASE):
            has_conflict = "ON CONFLICT" in q.upper()
            q_ret = q.rstrip().rstrip(";") + " RETURNING id"
            try:
                cur.execute(q_ret, params)
                fetched = cur.fetchone()
                if fetched and "id" in fetched:
                    last_id = fetched["id"]
                return DbCursor(cur, True, last_id)
            except Exception:
                if has_conflict:
                    cur.execute(q, params)
                    return DbCursor(cur, True, None)
                raise
        cur.execute(q, params)
        if not self.is_postgres:
            last_id = cur.lastrowid
        return DbCursor(cur, self.is_postgres, last_id)

    def executescript(self, script_sql: str):
        if self.is_postgres:
            statements = [s.strip() for s in script_sql.split(";") if s.strip()]
            cur = self._conn.cursor()
            for stmt in statements:
                pg_stmt = stmt.replace(
                    "INTEGER PRIMARY KEY AUTOINCREMENT",
                    "SERIAL PRIMARY KEY",
                )
                cur.execute(pg_stmt)
        else:
            self._conn.executescript(script_sql)

    def commit(self):
        self._conn.commit()

    def rollback(self):
        self._conn.rollback()

    def close(self):
        self._conn.close()


def utc_now():
    return datetime.now(timezone.utc)


def today_str():
    return utc_now().strftime("%Y-%m-%d")


def get_db():
    if "db" not in g:
        g.db = DbConn()
    return g.db


@app.teardown_appcontext
def close_db(exception):
    db = g.pop("db", None)
    if db is not None:
        try:
            if exception is not None:
                db.rollback()
        finally:
            db.close()


def init_db():
    conn = DbConn()
    try:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS users (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                email TEXT UNIQUE NOT NULL,
                password_hash TEXT NOT NULL,
                nickname TEXT UNIQUE NOT NULL,
                points INTEGER NOT NULL DEFAULT 0,
                is_admin INTEGER NOT NULL DEFAULT 0,
                streak_day INTEGER NOT NULL DEFAULT 0,
                last_checkin_date TEXT,
                last_friday_box_date TEXT,
                quiz_date TEXT,
                quiz_count_today INTEGER NOT NULL DEFAULT 0,
                asked_quiz_date TEXT,
                asked_quiz_ids TEXT NOT NULL DEFAULT '[]',
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS daily_quizzes (
                quiz_date TEXT PRIMARY KEY,
                questions_json TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS point_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER NOT NULL,
                delta INTEGER NOT NULL,
                reason TEXT NOT NULL,
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS notifications (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER,
                title TEXT NOT NULL,
                body TEXT NOT NULL,
                is_read INTEGER NOT NULL DEFAULT 0,
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS promo_codes (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                code TEXT UNIQUE NOT NULL,
                points INTEGER NOT NULL,
                max_uses INTEGER NOT NULL,
                used_count INTEGER NOT NULL DEFAULT 0,
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS promo_claims (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                code_id INTEGER NOT NULL,
                user_id INTEGER NOT NULL,
                claimed_at TEXT NOT NULL,
                UNIQUE(code_id, user_id)
            );

            CREATE TABLE IF NOT EXISTS account_batches (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                title TEXT NOT NULL,
                description TEXT,
                image_data TEXT NOT NULL,
                price_points INTEGER NOT NULL,
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS account_items (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                batch_id INTEGER NOT NULL,
                credentials TEXT NOT NULL,
                is_claimed INTEGER NOT NULL DEFAULT 0,
                claimed_by INTEGER,
                claimed_at TEXT
            );

            CREATE TABLE IF NOT EXISTS chat_messages (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER NOT NULL,
                nickname TEXT NOT NULL,
                message TEXT NOT NULL,
                created_at TEXT NOT NULL
            );
            """
        )

        if not conn.is_postgres:
            for col_sql in (
                "ALTER TABLE users ADD COLUMN asked_quiz_date TEXT",
                "ALTER TABLE users ADD COLUMN asked_quiz_ids TEXT NOT NULL DEFAULT '[]'",
            ):
                try:
                    conn.execute(col_sql)
                except sqlite3.OperationalError:
                    pass
        else:
            conn.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS asked_quiz_date TEXT")
            conn.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS asked_quiz_ids TEXT NOT NULL DEFAULT '[]'")

        admin_row = conn.execute("SELECT id FROM users WHERE email = ?", (ADMIN_EMAIL,)).fetchone()
        if not admin_row:
            conn.execute(
                """
                INSERT INTO users (email, password_hash, nickname, points, is_admin, created_at)
                VALUES (?, ?, ?, ?, 1, ?)
                """,
                (ADMIN_EMAIL, generate_password_hash(ADMIN_PASSWORD), "الإدارة", 99999, utc_now().isoformat()),
            )

        conn.commit()
    finally:
        conn.close()


def add_points(db, user_id: int, delta: int, reason: str):
    now = utc_now().strftime("%Y-%m-%d %H:%M")
    db.execute("UPDATE users SET points = points + ? WHERE id = ?", (delta, user_id))
    db.execute(
        "INSERT INTO point_logs (user_id, delta, reason, created_at) VALUES (?, ?, ?, ?)",
        (user_id, delta, reason, now),
    )


def push_notification(db, title: str, body: str, user_id=None):
    now = utc_now().strftime("%Y-%m-%d %H:%M")
    db.execute(
        "INSERT INTO notifications (user_id, title, body, created_at) VALUES (?, ?, ?, ?)",
        (user_id, title, body, now),
    )
    socketio.emit("new_notification", {"user_id": user_id, "title": title, "body": body, "created_at": now})


def current_user(db):
    uid = session.get("user_id")
    if not uid:
        return None
    return db.execute("SELECT * FROM users WHERE id = ?", (uid,)).fetchone()


def login_required(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        db = get_db()
        user = current_user(db)
        if not user:
            return jsonify({"ok": False, "error": "يرجى تسجيل الدخول أولاً."}), 401
        return fn(db, user, *args, **kwargs)

    return wrapper


def admin_required(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        db = get_db()
        user = current_user(db)
        if not user or not user["is_admin"]:
            return jsonify({"ok": False, "error": "صلاحية الإدارة مطلوبة."}), 403
        return fn(db, user, *args, **kwargs)

    return wrapper


def _generate_procedural_questions(date_str_val: str, count: int = 6):
    rng = random.Random(f"auto-gen-{date_str_val}")
    questions = []

    a, b, c = rng.randint(6, 18), rng.randint(4, 12), rng.randint(5, 25)
    ans1 = a * b + c
    opts1 = list({ans1, ans1 + rng.randint(2, 7), max(1, ans1 - rng.randint(2, 7)), ans1 + 10})
    while len(opts1) < 4:
        opts1.append(ans1 + len(opts1) * 3)
    questions.append({
        "id": 101,
        "q": f"ما ناتج العملية الحسابية: ({a} × {b}) + {c} ؟",
        "options": [str(x) for x in opts1],
        "ans": str(ans1),
    })

    start = rng.randint(3, 15)
    step = rng.randint(4, 11)
    ans2 = start + 4 * step
    opts2 = list({ans2, ans2 + step, ans2 - 2, ans2 + 3})
    while len(opts2) < 4:
        opts2.append(ans2 + len(opts2) * 5)
    questions.append({
        "id": 102,
        "q": f"أكمل الرقم الناقص في المتتالية: {start} ، {start+step} ، {start+2*step} ، {start+3*step} ، ؟",
        "options": [str(x) for x in opts2],
        "ans": str(ans2),
    })

    hours = rng.randint(2, 7)
    extra_mins = rng.choice([15, 20, 30, 45])
    ans3 = hours * 60 + extra_mins
    opts3 = list({ans3, ans3 + 30, ans3 - 15, ans3 + 60})
    while len(opts3) < 4:
        opts3.append(ans3 + len(opts3) * 10)
    questions.append({
        "id": 103,
        "q": f"كم دقيقة توجد في {hours} ساعات و {extra_mins} دقيقة؟",
        "options": [str(x) for x in opts3],
        "ans": str(ans3),
    })

    pct = rng.choice([10, 20, 25, 50])
    base = rng.choice([80, 120, 160, 200, 240, 300, 400])
    ans4 = int(base * pct / 100)
    opts4 = list({ans4, ans4 + 10, max(5, ans4 - 10), ans4 * 2})
    while len(opts4) < 4:
        opts4.append(ans4 + len(opts4) * 4)
    questions.append({
        "id": 104,
        "q": f"كم يساوي {pct}% من العدد {base} ؟",
        "options": [str(x) for x in opts4],
        "ans": str(ans4),
    })

    riddles = [
        {"q": "ما هو الشيء الذي كلما أخذت منه كبر؟", "options": ["الحفرة", "الجبل", "البحر", "الظل"], "ans": "الحفرة"},
        {"q": "له أسنان كثيرة ولا يعض، فما هو؟", "options": ["المشط", "المنشار", "المفتاح", "المقص"], "ans": "المشط"},
        {"q": "يمشي بلا رجلين ويبكي بلا عينين، فما هو؟", "options": ["السحاب", "النهر", "الرياح", "القطار"], "ans": "السحاب"},
        {"q": "ما هو الشيء الذي يكتب ولا يقرأ؟", "options": ["القلم", "الكتاب", "الهاتف", "السبورة"], "ans": "القلم"},
        {"q": "يدخل الماء ولا يبتل، فما هو؟", "options": ["الضوء", "السمك", "السفينة", "الورق"], "ans": "الضوء"},
        {"q": "تأكل منه ولا يُؤكل، فما هو؟", "options": ["الصحن", "الخبز", "التفاح", "الملح"], "ans": "الصحن"},
    ]
    r = rng.choice(riddles)
    questions.append({"id": 105, "q": r["q"], "options": r["options"], "ans": r["ans"]})

    facts = [
        {"q": "ما هي عاصمة الجزائر؟", "options": ["الجزائر", "وهران", "قسنطينة", "عنابة"], "ans": "الجزائر"},
        {"q": "ما هي عاصمة إسبانيا؟", "options": ["مدريد", "برشلونة", "إشبيلية", "فالنسيا"], "ans": "مدريد"},
        {"q": "ما هو الكوكب الملقب بالكوكب الأحمر؟", "options": ["المريخ", "الزهرة", "عطارد", "زحل"], "ans": "المريخ"},
        {"q": "كم عدد أيام الأسبوع؟", "options": ["7", "5", "6", "8"], "ans": "7"},
        {"q": "ما هو أكبر محيط في العالم؟", "options": ["المحيط الهادئ", "المحيط الأطلسي", "المحيط الهندي", "المحيط المتجمد"], "ans": "المحيط الهادئ"},
        {"q": "ما هي العملة الرسمية لليابان؟", "options": ["الين", "اليوان", "الوون", "الدولار"], "ans": "الين"},
    ]
    f = rng.choice(facts)
    questions.append({"id": 106, "q": f["q"], "options": f["options"], "ans": f["ans"]})

    rng.shuffle(questions)
    return questions[:count]


def _generate_ai_questions_if_configured(date_str_val: str, count: int = 6):
    if not GEMINI_API_KEY:
        return None
    try:
        prompt = (
            f"أنشئ {count} أسئلة ثقافية وعامة ممتعة وقصيرة باللغة العربية ليوم {date_str_val}. "
            "أعد النتيجة بصيغة JSON فقط بدون أي نص إضافي على شكل قائمة كائنات: "
            '[{"q":"السؤال","options":["خيار1","خيار2","خيار3","خيار4"],"ans":"الإجابة الصحيحة المطابقة لأحد الخيارات"}]'
        )
        url = f"https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent?key={GEMINI_API_KEY}"
        res = requests.post(
            url,
            json={"contents": [{"parts": [{"text": prompt}]}]},
            timeout=12,
        )
        data = res.json()
        raw_text = data["candidates"][0]["content"]["parts"][0]["text"].strip()
        raw_text = raw_text.replace("```json", "").replace("```", "").strip()
        items = json.loads(raw_text)
        cleaned = []
        for idx, it in enumerate(items[:count], start=1):
            if it.get("q") and isinstance(it.get("options"), list) and len(it["options"]) == 4 and it.get("ans") in it["options"]:
                cleaned.append({"id": 200 + idx, "q": it["q"], "options": it["options"], "ans": it["ans"]})
        if len(cleaned) >= count:
            return cleaned
    except Exception:
        pass
    return None


def get_or_create_today_quiz(db, date_str_val: str):
    row = db.execute("SELECT questions_json FROM daily_quizzes WHERE quiz_date = ?", (date_str_val,)).fetchone()
    if row:
        return json.loads(row["questions_json"])

    questions = _generate_ai_questions_if_configured(date_str_val, 6)
    if not questions:
        questions = _generate_procedural_questions(date_str_val, 6)

    db.execute(
        "INSERT OR REPLACE INTO daily_quizzes (quiz_date, questions_json) VALUES (?, ?)",
        (date_str_val, json.dumps(questions, ensure_ascii=False)),
    )
    db.commit()
    return questions


@app.route("/")
def index():
    return render_template("home.html")


@app.route("/manus-routes.json")
def manus_routes():
    return jsonify({"routes": [{"path": "/", "title": "منصة المكافآت والألعاب"}]})


@app.route("/api/register", methods=["POST"])
def api_register():
    data = request.get_json(silent=True) or {}
    email = (data.get("email") or "").strip().lower()
    password = data.get("password") or ""
    nickname = (data.get("nickname") or "").strip()

    if not email or "@" not in email:
        return jsonify({"ok": False, "error": "أدخل بريداً إلكترونياً صحيحاً."})
    if len(password) < 4:
        return jsonify({"ok": False, "error": "كلمة السر يجب أن تكون 4 أحرف على الأقل."})
    if len(nickname) < 2 or len(nickname) > 20:
        return jsonify({"ok": False, "error": "الاسم المستعار يجب أن يكون بين 2 و20 حرفاً."})

    db = get_db()
    exists = db.execute("SELECT id FROM users WHERE email = ? OR nickname = ?", (email, nickname)).fetchone()
    if exists:
        return jsonify({"ok": False, "error": "البريد الإلكتروني أو الاسم المستعار مستخدم مسبقاً."})

    now = utc_now().isoformat()
    cur = db.execute(
        """
        INSERT INTO users (email, password_hash, nickname, points, is_admin, created_at)
        VALUES (?, ?, ?, 0, 0, ?)
        """,
        (email, generate_password_hash(password), nickname, now),
    )
    uid = cur.lastrowid
    push_notification(db, "مرحباً بك!", f"أهلاً بك يا {nickname}! ابدأ بجمع النقاط من المهام اليومية والألعاب.", uid)
    db.commit()

    session["user_id"] = uid
    return jsonify({"ok": True})


@app.route("/api/login", methods=["POST"])
def api_login():
    data = request.get_json(silent=True) or {}
    email = (data.get("email") or "").strip().lower()
    password = data.get("password") or ""

    db = get_db()
    user = db.execute("SELECT * FROM users WHERE email = ?", (email,)).fetchone()
    if not user or not check_password_hash(user["password_hash"], password):
        return jsonify({"ok": False, "error": "البريد الإلكتروني أو كلمة السر غير صحيحة."})

    session["user_id"] = user["id"]
    return jsonify({"ok": True})


@app.route("/api/logout", methods=["POST"])
def api_logout():
    session.clear()
    return jsonify({"ok": True})


@app.route("/api/me")
def api_me():
    db = get_db()
    user = current_user(db)
    if not user:
        return jsonify({"ok": True, "user": None})

    today = today_str()
    quiz_used = user["quiz_count_today"] if user["quiz_date"] == today else 0
    is_friday = utc_now().weekday() == 4

    yesterday = (utc_now() - timedelta(days=1)).strftime("%Y-%m-%d")
    if user["last_checkin_date"] == today:
        next_day = (user["streak_day"] % 7) + 1
        checked_today = True
    elif user["last_checkin_date"] == yesterday:
        next_day = (user["streak_day"] % 7) + 1
        checked_today = False
    else:
        next_day = 1
        checked_today = False

    return jsonify(
        {
            "ok": True,
            "user": {
                "id": user["id"],
                "email": user["email"],
                "nickname": user["nickname"],
                "points": user["points"],
                "is_admin": bool(user["is_admin"]),
                "streak_day": user["streak_day"],
                "next_checkin_day": next_day,
                "next_checkin_points": next_day * 5,
                "checked_today": checked_today,
                "is_friday": is_friday,
                "friday_box_claimed": user["last_friday_box_date"] == today,
                "quiz_used_today": quiz_used,
                "quiz_limit": 6,
            },
        }
    )


@app.route("/api/checkin", methods=["POST"])
@login_required
def api_checkin(db, user):
    today = today_str()
    if user["last_checkin_date"] == today:
        return jsonify({"ok": False, "error": "لقد استلمت مكافأة الدخول اليومي لهذا اليوم بالفعل."})

    yesterday = (utc_now() - timedelta(days=1)).strftime("%Y-%m-%d")
    if user["last_checkin_date"] == yesterday:
        new_day = (user["streak_day"] % 7) + 1
    else:
        new_day = 1

    reward = new_day * 5
    db.execute(
        "UPDATE users SET streak_day = ?, last_checkin_date = ? WHERE id = ?",
        (new_day, today, user["id"]),
    )
    add_points(db, user["id"], reward, f"تسجيل دخول يومي (اليوم {new_day}/7)")
    db.commit()
    return jsonify({"ok": True, "reward": reward, "day": new_day})


@app.route("/api/friday-box", methods=["POST"])
@login_required
def api_friday_box(db, user):
    now = utc_now()
    if now.weekday() != 4:
        return jsonify({"ok": False, "error": "صندوق الحظ يفتح يوم الجمعة فقط!"})

    today = today_str()
    if user["last_friday_box_date"] == today:
        return jsonify({"ok": False, "error": "لقد فتحت صندوق الحظ لهذا الجمعة بالفعل."})

    reward = random.randint(5, 50)
    db.execute("UPDATE users SET last_friday_box_date = ? WHERE id = ?", (today, user["id"]))
    add_points(db, user["id"], reward, "صندوق حظ يوم الجمعة")
    db.commit()
    return jsonify({"ok": True, "reward": reward})


@app.route("/api/quiz/next", methods=["GET"])
@login_required
def api_quiz_next(db, user):
    today = today_str()
    used = user["quiz_count_today"] if user["quiz_date"] == today else 0
    if used >= 6:
        return jsonify({"ok": False, "error": "وصلت للحد الأقصى (6 أسئلة اليوم). عد غداً!"})

    daily_pool = get_or_create_today_quiz(db, today)

    asked_ids = []
    if user["asked_quiz_date"] == today:
        try:
            asked_ids = json.loads(user["asked_quiz_ids"] or "[]")
        except Exception:
            asked_ids = []

    available = [q for q in daily_pool if q["id"] not in asked_ids]
    if not available:
        available = list(daily_pool)
        asked_ids = []

    q = random.choice(available)
    asked_ids.append(q["id"])
    db.execute(
        "UPDATE users SET asked_quiz_date = ?, asked_quiz_ids = ? WHERE id = ?",
        (today, json.dumps(asked_ids), user["id"]),
    )
    db.commit()

    shuffled_options = list(q["options"])
    random.shuffle(shuffled_options)

    token = secrets.token_hex(8)
    session["current_quiz"] = {"token": token, "ans": q["ans"]}
    return jsonify(
        {
            "ok": True,
            "token": token,
            "question": q["q"],
            "options": shuffled_options,
            "remaining": 6 - used,
        }
    )


@app.route("/api/quiz/answer", methods=["POST"])
@login_required
def api_quiz_answer(db, user):
    data = request.get_json(silent=True) or {}
    token = data.get("token")
    selected_option = data.get("option")

    saved = session.pop("current_quiz", None)
    if not saved or saved.get("token") != token:
        return jsonify({"ok": False, "error": "السؤال منتهي الصلاحية، اطلب سؤالاً جديداً."})

    today = today_str()
    used = user["quiz_count_today"] if user["quiz_date"] == today else 0
    if used >= 6:
        return jsonify({"ok": False, "error": "وصلت للحد الأقصى اليومي للأسئلة."})

    new_used = used + 1
    db.execute(
        "UPDATE users SET quiz_date = ?, quiz_count_today = ? WHERE id = ?",
        (today, new_used, user["id"]),
    )

    correct = str(selected_option) == str(saved["ans"])
    if correct:
        add_points(db, user["id"], 5, f"إجابة صحيحة في الاختبار السريع ({new_used}/6)")
        db.commit()
        return jsonify({"ok": True, "correct": True, "reward": 5, "remaining": 6 - new_used})

    db.commit()
    return jsonify({"ok": True, "correct": False, "reward": 0, "remaining": 6 - new_used})


@app.route("/api/redeem-code", methods=["POST"])
@login_required
def api_redeem_code(db, user):
    data = request.get_json(silent=True) or {}
    code_str = (data.get("code") or "").strip().upper()
    if not code_str:
        return jsonify({"ok": False, "error": "أدخل كود الهدية أولاً."})

    promo = db.execute("SELECT * FROM promo_codes WHERE UPPER(code) = ?", (code_str,)).fetchone()
    if not promo:
        return jsonify({"ok": False, "error": "كود الهدية غير صحيح."})

    if promo["used_count"] >= promo["max_uses"]:
        return jsonify({"ok": False, "error": "انتهى الحد الأقصى لاستخدام هذا الكود."})

    already = db.execute(
        "SELECT id FROM promo_claims WHERE code_id = ? AND user_id = ?",
        (promo["id"], user["id"]),
    ).fetchone()
    if already:
        return jsonify({"ok": False, "error": "لقد استخدمت هذا الكود مسبقاً."})

    now = utc_now().strftime("%Y-%m-%d %H:%M")
    db.execute(
        "INSERT INTO promo_claims (code_id, user_id, claimed_at) VALUES (?, ?, ?)",
        (promo["id"], user["id"], now),
    )
    db.execute("UPDATE promo_codes SET used_count = used_count + 1 WHERE id = ?", (promo["id"],))
    add_points(db, user["id"], promo["points"], f"تفعيل كود هدية ({promo['code']})")
    db.commit()

    return jsonify({"ok": True, "points": promo["points"]})


@app.route("/api/store", methods=["GET"])
@login_required
def api_store(db, user):
    batches = db.execute(
        """
        SELECT
            b.id,
            b.title,
            b.description,
            b.image_data,
            b.price_points,
            COUNT(i.id) AS total_count,
            COALESCE(SUM(CASE WHEN i.is_claimed = 0 THEN 1 ELSE 0 END), 0) AS available_count
        FROM account_batches b
        LEFT JOIN account_items i ON i.batch_id = b.id
        GROUP BY b.id
        ORDER BY b.id DESC
        """
    ).fetchall()

    my_items = db.execute(
        """
        SELECT i.id, b.title, b.image_data, b.price_points, i.credentials, i.claimed_at
        FROM account_items i
        JOIN account_batches b ON b.id = i.batch_id
        WHERE i.claimed_by = ?
        ORDER BY i.id DESC
        """,
        (user["id"],),
    ).fetchall()

    return jsonify(
        {
            "ok": True,
            "batches": batches,
            "my_accounts": my_items,
        }
    )


@app.route("/api/store/buy/<int:batch_id>", methods=["POST"])
@login_required
def api_store_buy(db, user, batch_id: int):
    batch = db.execute("SELECT * FROM account_batches WHERE id = ?", (batch_id,)).fetchone()
    if not batch:
        return jsonify({"ok": False, "error": "الحزمة غير موجودة."})

    if user["points"] < batch["price_points"]:
        return jsonify({"ok": False, "error": "نقاطك غير كافية لاستبدال هذا الحساب."})

    item = db.execute(
        "SELECT * FROM account_items WHERE batch_id = ? AND is_claimed = 0 ORDER BY id ASC LIMIT 1",
        (batch_id,),
    ).fetchone()
    if not item:
        return jsonify({"ok": False, "error": "نفدت جميع نسخ هذا الحساب حالياً."})

    now = utc_now().strftime("%Y-%m-%d %H:%M")
    db.execute(
        "UPDATE account_items SET is_claimed = 1, claimed_by = ?, claimed_at = ? WHERE id = ?",
        (user["id"], now, item["id"]),
    )
    add_points(db, user["id"], -batch["price_points"], f"استبدال حساب: {batch['title']}")
    push_notification(
        db,
        "تم الاستبدال بنجاح 🎉",
        f"تم خصم {batch['price_points']} نقطة وحفظ بيانات ({batch['title']}) في قسم حساباتي.",
        user["id"],
    )
    db.commit()

    return jsonify({"ok": True, "credentials": item["credentials"], "title": batch["title"]})


@app.route("/api/logs", methods=["GET"])
@login_required
def api_logs(db, user):
    rows = db.execute(
        "SELECT delta, reason, created_at FROM point_logs WHERE user_id = ? ORDER BY id DESC LIMIT 60",
        (user["id"],),
    ).fetchall()
    return jsonify({"ok": True, "logs": rows})


@app.route("/api/notifications", methods=["GET"])
@login_required
def api_notifications(db, user):
    rows = db.execute(
        """
        SELECT id, title, body, created_at
        FROM notifications
        WHERE user_id IS NULL OR user_id = ?
        ORDER BY id DESC LIMIT 30
        """,
        (user["id"],),
    ).fetchall()
    return jsonify({"ok": True, "notifications": rows})


@app.route("/api/admin/stats", methods=["GET"])
@admin_required
def api_admin_stats(db, user):
    total_users = db.execute("SELECT COUNT(*) AS cnt FROM users WHERE is_admin = 0").fetchone()["cnt"]
    claimed_items = db.execute("SELECT COUNT(*) AS cnt FROM account_items WHERE is_claimed = 1").fetchone()["cnt"]
    soldout_batches = db.execute(
        """
        SELECT COUNT(*) AS cnt FROM (
            SELECT b.id
            FROM account_batches b
            LEFT JOIN account_items i ON i.batch_id = b.id
            GROUP BY b.id
            HAVING COUNT(i.id) > 0 AND COALESCE(SUM(CASE WHEN i.is_claimed = 0 THEN 1 ELSE 0 END), 0) = 0
        ) sub
        """
    ).fetchone()["cnt"]

    return jsonify(
        {
            "ok": True,
            "users_count": total_users,
            "claimed_items_count": claimed_items,
            "soldout_batches_count": soldout_batches,
        }
    )


@app.route("/api/admin/add-accounts", methods=["POST"])
@admin_required
def api_admin_add_accounts(db, user):
    data = request.get_json(silent=True) or {}
    title = (data.get("title") or "").strip()
    description = (data.get("description") or "").strip()
    image_data = (data.get("image_data") or "").strip()
    price_points = int(data.get("price_points") or 0)
    raw_accounts = data.get("accounts_text") or ""

    lines = [line.strip() for line in raw_accounts.splitlines() if line.strip()]
    if not title or not image_data or price_points <= 0 or not lines:
        return jsonify({"ok": False, "error": "يرجى ملء العنوان، الصورة، السعر، وإضافة حساب واحد على الأقل."})

    now = utc_now().strftime("%Y-%m-%d %H:%M")
    cur = db.execute(
        """
        INSERT INTO account_batches (title, description, image_data, price_points, created_at)
        VALUES (?, ?, ?, ?, ?)
        """,
        (title, description, image_data, price_points, now),
    )
    batch_id = cur.lastrowid

    for cred in lines:
        db.execute(
            "INSERT INTO account_items (batch_id, credentials) VALUES (?, ?)",
            (batch_id, cred),
        )

    push_notification(
        db,
        "حسابات جديدة في المتجر 🔥",
        f"تمت إضافة {len(lines)} نسخة من ({title}) بسعر {price_points} نقطة!",
        None,
    )
    db.commit()
    return jsonify({"ok": True, "added_count": len(lines)})


@app.route("/api/admin/batches", methods=["GET"])
@admin_required
def api_admin_batches(db, user):
    batches = db.execute(
        """
        SELECT
            b.id,
            b.title,
            b.price_points,
            b.created_at,
            COUNT(i.id) AS total_count,
            COALESCE(SUM(CASE WHEN i.is_claimed = 0 THEN 1 ELSE 0 END), 0) AS available_count
        FROM account_batches b
        LEFT JOIN account_items i ON i.batch_id = b.id
        GROUP BY b.id
        ORDER BY b.id DESC
        """
    ).fetchall()
    return jsonify({"ok": True, "batches": batches})


@app.route("/api/admin/delete-batch/<int:batch_id>", methods=["POST"])
@admin_required
def api_admin_delete_batch(db, user, batch_id: int):
    batch = db.execute("SELECT id, title FROM account_batches WHERE id = ?", (batch_id,)).fetchone()
    if not batch:
        return jsonify({"ok": False, "error": "الدفعة غير موجودة."})

    db.execute("DELETE FROM account_items WHERE batch_id = ?", (batch_id,))
    db.execute("DELETE FROM account_batches WHERE id = ?", (batch_id,))
    db.commit()
    return jsonify({"ok": True, "title": batch["title"]})


@app.route("/api/admin/create-code", methods=["POST"])
@admin_required
def api_admin_create_code(db, user):
    data = request.get_json(silent=True) or {}
    code = (data.get("code") or "").strip().upper()
    points = int(data.get("points") or 0)
    max_uses = int(data.get("max_uses") or 0)

    if not code or points <= 0 or max_uses <= 0:
        return jsonify({"ok": False, "error": "أدخل كوداً صحيحاً وعدد نقاط وعدد مستفيدين أكبر من صفر."})

    exists = db.execute("SELECT id FROM promo_codes WHERE UPPER(code) = ?", (code,)).fetchone()
    if exists:
        return jsonify({"ok": False, "error": "هذا الكود موجود مسبقاً."})

    now = utc_now().strftime("%Y-%m-%d %H:%M")
    db.execute(
        "INSERT INTO promo_codes (code, points, max_uses, created_at) VALUES (?, ?, ?, ?)",
        (code, points, max_uses, now),
    )
    push_notification(
        db,
        "كود هدية جديد 🎁",
        f"استخدم الكود ({code}) للحصول على {points} نقطة — متاح لأول {max_uses} شخص!",
        None,
    )
    db.commit()
    return jsonify({"ok": True})


@app.route("/api/admin/codes", methods=["GET"])
@admin_required
def api_admin_codes(db, user):
    rows = db.execute("SELECT * FROM promo_codes ORDER BY id DESC LIMIT 30").fetchall()
    return jsonify({"ok": True, "codes": rows})


@socketio.on("connect")
def on_ws_connect():
    uid = session.get("user_id")
    if uid:
        ONLINE_USERS[request.sid] = uid
    emit("rooms_update", _serialize_rooms())


@socketio.on("disconnect")
def on_ws_disconnect():
    ONLINE_USERS.pop(request.sid, None)


@socketio.on("load_chat")
def on_load_chat():
    db = get_db()
    rows = db.execute(
        "SELECT nickname, message, created_at FROM chat_messages ORDER BY id DESC LIMIT 40"
    ).fetchall()
    msgs = list(reversed(rows))
    emit("chat_history", msgs)


@socketio.on("send_chat")
def on_send_chat(data):
    db = get_db()
    user = current_user(db)
    if not user:
        return
    text = ((data or {}).get("message") or "").strip()
    if not text:
        return
    text = text[:280]
    now = utc_now().strftime("%H:%M")
    db.execute(
        "INSERT INTO chat_messages (user_id, nickname, message, created_at) VALUES (?, ?, ?, ?)",
        (user["id"], user["nickname"], text, now),
    )
    db.commit()
    socketio.emit("chat_message", {"nickname": user["nickname"], "message": text, "created_at": now})


def _serialize_rooms():
    out = []
    for rid, r in ACTIVE_ROOMS.items():
        out.append(
            {
                "id": rid,
                "game_type": r["game_type"],
                "bet": r["bet"],
                "host_name": r["host_name"],
                "guest_name": r.get("guest_name"),
                "status": r["status"],
            }
        )
    return out


def _check_xo_winner(board):
    wins = [
        (0, 1, 2), (3, 4, 5), (6, 7, 8),
        (0, 3, 6), (1, 4, 7), (2, 5, 8),
        (0, 4, 8), (2, 4, 6),
    ]
    for a, b, c in wins:
        if board[a] and board[a] == board[b] == board[c]:
            return board[a]
    if all(cell != "" for cell in board):
        return "DRAW"
    return None


def _finish_room_match(db, room, winner_id=None, is_draw=False, summary=""):
    room["status"] = "finished"
    bet = room["bet"]
    h_id = room["host_id"]
    g_id = room["guest_id"]

    if is_draw:
        add_points(db, h_id, bet, f"تعادل في لعبة ({room['game_type']}) - استرجاع الرهان")
        add_points(db, g_id, bet, f"تعادل في لعبة ({room['game_type']}) - استرجاع الرهان")
    elif winner_id:
        total_pot = bet * 2
        add_points(db, winner_id, total_pot, f"فوز في لعبة ({room['game_type']}) +{total_pot} نقطة")

    db.commit()
    socketio.emit(
        "room_state",
        {
            "id": room["id"],
            "status": "finished",
            "winner_id": winner_id,
            "is_draw": is_draw,
            "summary": summary,
            "state": room["state"],
        },
        room=room["id"],
    )
    ACTIVE_ROOMS.pop(room["id"], None)
    socketio.emit("rooms_update", _serialize_rooms())


@socketio.on("create_room")
def on_create_room(data):
    db = get_db()
    user = current_user(db)
    if not user:
        return
    game_type = (data or {}).get("game_type")
    bet = int((data or {}).get("bet") or 0)
    if game_type not in ("xo", "rps", "quiz_race", "scramble"):
        emit("game_error", {"error": "نوع لعبة غير مدعوم."})
        return
    if bet < 5:
        emit("game_error", {"error": "الحد الأدنى للرهان هو 5 نقاط."})
        return
    if user["points"] < bet:
        emit("game_error", {"error": "نقاطك غير كافية لهذا الرهان."})
        return

    add_points(db, user["id"], -bet, f"رهان محجوز في غرفة ({game_type})")
    db.commit()

    rid = uuid.uuid4().hex[:8]
    room = {
        "id": rid,
        "game_type": game_type,
        "bet": bet,
        "host_id": user["id"],
        "host_name": user["nickname"],
        "guest_id": None,
        "guest_name": None,
        "status": "waiting",
        "state": {},
    }
    ACTIVE_ROOMS[rid] = room
    join_room(rid)
    emit("joined_room", {"room_id": rid, "role": "host", "game_type": game_type, "bet": bet, "my_id": user["id"]})
    socketio.emit("rooms_update", _serialize_rooms())


@socketio.on("cancel_room")
def on_cancel_room(data):
    db = get_db()
    user = current_user(db)
    if not user:
        return
    rid = (data or {}).get("room_id")
    room = ACTIVE_ROOMS.get(rid)
    if not room or room["host_id"] != user["id"] or room["status"] != "waiting":
        return
    add_points(db, user["id"], room["bet"], f"إلغاء غرفة ({room['game_type']}) واسترجاع الرهان")
    db.commit()
    ACTIVE_ROOMS.pop(rid, None)
    socketio.emit("rooms_update", _serialize_rooms())


@socketio.on("join_room_match")
def on_join_room_match(data):
    db = get_db()
    user = current_user(db)
    if not user:
        return
    rid = (data or {}).get("room_id")
    room = ACTIVE_ROOMS.get(rid)
    if not room or room["status"] != "waiting":
        emit("game_error", {"error": "الغرفة غير متاحة."})
        return
    if room["host_id"] == user["id"]:
        emit("game_error", {"error": "لا يمكنك اللعب ضد نفسك."})
        return
    if user["points"] < room["bet"]:
        emit("game_error", {"error": "نقاطك غير كافية لدخول هذا الرهان."})
        return

    add_points(db, user["id"], -room["bet"], f"رهان محجوز في غرفة ({room['game_type']})")
    db.commit()

    room["guest_id"] = user["id"]
    room["guest_name"] = user["nickname"]
    room["status"] = "playing"
    join_room(rid)

    gtype = room["game_type"]
    if gtype == "xo":
        room["state"] = {
            "board": [""] * 9,
            "turn_id": room["host_id"],
            "symbols": {str(room["host_id"]): "X", str(room["guest_id"]): "O"},
        }
    elif gtype == "rps":
        room["state"] = {"choices": {}}
    elif gtype == "quiz_race":
        q = random.choice(QUIZ_BANK)
        room["state"] = {"question": q["q"], "options": q["options"], "ans": q["ans"]}
    elif gtype == "scramble":
        item = random.choice(SCRAMBLE_WORDS)
        letters = list(item["word"])
        while "".join(letters) == item["word"] and len(letters) > 1:
            random.shuffle(letters)
        room["state"] = {"scrambled": " - ".join(letters), "hint": item["hint"], "target": item["word"]}

    emit("joined_room", {"room_id": rid, "role": "guest", "game_type": gtype, "bet": room["bet"], "my_id": user["id"]})
    socketio.emit("rooms_update", _serialize_rooms())

    safe_state = {k: v for k, v in room["state"].items() if k not in ("ans", "target")}
    socketio.emit(
        "match_started",
        {
            "id": rid,
            "game_type": gtype,
            "bet": room["bet"],
            "host_id": room["host_id"],
            "host_name": room["host_name"],
            "guest_id": room["guest_id"],
            "guest_name": room["guest_name"],
            "state": safe_state,
        },
        room=rid,
    )


@socketio.on("game_action")
def on_game_action(data):
    db = get_db()
    user = current_user(db)
    if not user:
        return
    rid = (data or {}).get("room_id")
    room = ACTIVE_ROOMS.get(rid)
    if not room or room["status"] != "playing":
        return
    if user["id"] not in (room["host_id"], room["guest_id"]):
        return

    gtype = room["game_type"]
    state = room["state"]

    if gtype == "xo":
        if state["turn_id"] != user["id"]:
            return
        idx = int((data or {}).get("cell", -1))
        if idx < 0 or idx > 8 or state["board"][idx] != "":
            return
        sym = state["symbols"][str(user["id"])]
        state["board"][idx] = sym
        res = _check_xo_winner(state["board"])
        if res == "DRAW":
            _finish_room_match(db, room, is_draw=True, summary="انتهت مباراة XO بالتعادل!")
            return
        if res in ("X", "O"):
            winner_id = room["host_id"] if res == "X" else room["guest_id"]
            winner_name = room["host_name"] if res == "X" else room["guest_name"]
            _finish_room_match(db, room, winner_id=winner_id, summary=f"فاز {winner_name} في XO!")
            return

        state["turn_id"] = room["guest_id"] if user["id"] == room["host_id"] else room["host_id"]
        socketio.emit("room_state", {"id": rid, "status": "playing", "state": state}, room=rid)

    elif gtype == "rps":
        move = (data or {}).get("move")
        if move not in ("rock", "paper", "scissors"):
            return
        state["choices"][str(user["id"])] = move
        if len(state["choices"]) < 2:
            socketio.emit(
                "room_state",
                {"id": rid, "status": "playing", "state": {"waiting_opponent": True}},
                room=rid,
            )
            return

        m_host = state["choices"][str(room["host_id"])]
        m_guest = state["choices"][str(room["guest_id"])]
        labels = {"rock": "حجر", "paper": "ورقة", "scissors": "مقص"}
        detail = f"{room['host_name']} ({labels[m_host]}) × {room['guest_name']} ({labels[m_guest]})"

        if m_host == m_guest:
            _finish_room_match(db, room, is_draw=True, summary=f"تعادل! {detail}")
            return

        beats = {("rock", "scissors"), ("scissors", "paper"), ("paper", "rock")}
        if (m_host, m_guest) in beats:
            _finish_room_match(db, room, winner_id=room["host_id"], summary=f"فاز {room['host_name']}! {detail}")
        else:
            _finish_room_match(db, room, winner_id=room["guest_id"], summary=f"فاز {room['guest_name']}! {detail}")

    elif gtype == "quiz_race":
        selected = (data or {}).get("option")
        if str(selected) == str(state["ans"]):
            _finish_room_match(
                db,
                room,
                winner_id=user["id"],
                summary=f"أسرع إجابة صحيحة من {user['nickname']}!",
            )
        else:
            other_id = room["guest_id"] if user["id"] == room["host_id"] else room["host_id"]
            other_name = room["guest_name"] if user["id"] == room["host_id"] else room["host_name"]
            _finish_room_match(
                db,
                room,
                winner_id=other_id,
                summary=f"أخطأ {user['nickname']} وفاز {other_name}!",
            )

    elif gtype == "scramble":
        guess = ((data or {}).get("text") or "").strip()
        if guess == state["target"]:
            _finish_room_match(
                db,
                room,
                winner_id=user["id"],
                summary=f"رتّب {user['nickname']} الكلمة الصحيحة ({state['target']}) أولاً!",
            )
        else:
            emit("game_error", {"error": "ترتيب غير صحيح، حاول بسرعة!"})


init_db()

if __name__ == "__main__":
    port = int(os.getenv("PORT", "5000"))
    socketio.run(app, host="0.0.0.0", port=port, debug=False, allow_unsafe_werkzeug=True)
