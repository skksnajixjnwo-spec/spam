import os
import asyncio
import threading
import sqlite3
import re
import json
import time
import secrets
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from functools import wraps
from contextlib import contextmanager

from flask import Flask, render_template, request, redirect, url_for, flash, session, jsonify, abort
from telethon import TelegramClient
from telethon.errors import SessionPasswordNeededError, FloodWaitError, RPCError, PhoneCodeExpiredError

APP_SECRET = os.environ.get("APP_SECRET", "change-this-before-deploying")
API_ID = int(os.environ.get("TELEGRAM_API_ID", "0") or 0)
API_HASH = os.environ.get("TELEGRAM_API_HASH", "")
SESSION_FILE = os.environ.get("TELEGRAM_SESSION", "telegram_user")
DB = os.environ.get("DATABASE_PATH", "app.db")

app = Flask(__name__)
app.secret_key = APP_SECRET
app.config.update(SESSION_COOKIE_HTTPONLY=True, SESSION_COOKIE_SECURE=True, SESSION_COOKIE_SAMESITE='Lax')
client = None
client_lock = threading.Lock()
_loop = None
_loop_thread = None
_loop_ready = threading.Event()
_loop_lock = threading.Lock()
status = {"connected": False, "phone": "", "last_error": ""}
DB_LOCK = threading.RLock()
_telegram_operation_lock = None


class RetryScheduleError(Exception):
    def __init__(self, message, retry_after):
        super().__init__(message)
        self.retry_after = max(1, int(retry_after))


def _start_event_loop():
    """Run one persistent asyncio loop for Telethon in a dedicated thread."""
    global _loop
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    _loop = loop
    _loop_ready.set()
    loop.run_forever()


def _get_event_loop():
    global _loop_thread
    with _loop_lock:
        if _loop_thread is None or not _loop_thread.is_alive():
            _loop_ready.clear()
            _loop_thread = threading.Thread(
                target=_start_event_loop,
                name="telethon-event-loop",
                daemon=True,
            )
            _loop_thread.start()
    if not _loop_ready.wait(timeout=10):
        raise RuntimeError("Không thể khởi tạo Event Loop cho Telegram.")
    return _loop


def _connect_db_with_retry():
    # Render can briefly overlap shutdown/startup and SQLite can report a
    # transient lock. Retry opening the database rather than failing a request.
    last_error = None
    for attempt in range(8):
        try:
            conn = sqlite3.connect(DB, timeout=120, check_same_thread=True)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA busy_timeout=120000")
            conn.execute("PRAGMA synchronous=NORMAL")
            return conn
        except sqlite3.OperationalError as e:
            last_error = e
            if "locked" not in str(e).lower() and "busy" not in str(e).lower():
                raise
            time.sleep(min(0.25 * (attempt + 1), 2))
    raise last_error


@contextmanager
def db():
    # One process-wide lock plus SQLite's busy timeout protects the single
    # SQLite file from concurrent dashboard and scheduler transactions.
    with DB_LOCK:
        conn = _connect_db_with_retry()
        try:
            yield conn
            for attempt in range(8):
                try:
                    conn.commit()
                    break
                except sqlite3.OperationalError as e:
                    if ("locked" not in str(e).lower() and "busy" not in str(e).lower()) or attempt == 7:
                        raise
                    time.sleep(min(0.25 * (attempt + 1), 2))
        except Exception:
            try:
                conn.rollback()
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()


def init_db():
    # WAL allows readers to continue while a writer commits, reducing
    # 'database is locked' errors under concurrent web/scheduler activity.
    with DB_LOCK:
        with sqlite3.connect(DB, timeout=120) as setup:
            setup.execute("PRAGMA busy_timeout=120000")
            setup.execute("PRAGMA journal_mode=WAL")
            setup.execute("PRAGMA synchronous=NORMAL")
    with db() as c:
        c.execute("""CREATE TABLE IF NOT EXISTS destinations(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            chat TEXT NOT NULL UNIQUE,
            label TEXT NOT NULL,
            consent INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL
        )""")
        c.execute("""CREATE TABLE IF NOT EXISTS logs(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            chat TEXT NOT NULL,
            result TEXT NOT NULL,
            detail TEXT NOT NULL,
            created_at TEXT NOT NULL
        )""")
        c.execute("""CREATE TABLE IF NOT EXISTS scheduled_jobs(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            message TEXT NOT NULL,
            target_ids TEXT NOT NULL,
            remaining INTEGER NOT NULL,
            interval_minutes INTEGER NOT NULL,
            next_run REAL NOT NULL,
            state TEXT NOT NULL DEFAULT 'running',
            created_at TEXT NOT NULL
        )""")
        columns = {row["name"] for row in c.execute("PRAGMA table_info(scheduled_jobs)").fetchall()}
        if "progress_ids" not in columns:
            c.execute("ALTER TABLE scheduled_jobs ADD COLUMN progress_ids TEXT NOT NULL DEFAULT '[]'")

# Gunicorn imports this module instead of running it as __main__.
# Initialize the SQLite schema during application startup so routes never
# query tables that have not yet been created.
init_db()


def scheduler_loop():
    """Best-effort scheduler; runs only while the Render web process is awake."""
    time.sleep(3)
    while True:
        try:
            with db() as c:
                job = c.execute(
                    "SELECT * FROM scheduled_jobs WHERE state='running' AND next_run<=? ORDER BY next_run,id LIMIT 1",
                    (time.time(),)
                ).fetchone()
            if not job:
                time.sleep(10)
                continue
            try:
                tg = get_client()
                async def deliver_batch():
                    await tg.connect()
                    if not await tg.is_user_authorized():
                        raise RuntimeError("Phiên Telegram chưa đăng nhập; lịch đã tạm dừng.")
                    dialogs = await tg.get_dialogs(limit=None)
                    groups = {str(d.id): d for d in dialogs if d.is_group}
                    ids = json.loads(job["target_ids"])
                    with db() as c:
                        allowed = {str(row["chat"]) for row in c.execute(
                            "SELECT chat FROM destinations WHERE consent=1"
                        ).fetchall()}
                    if not ids or any(chat not in groups or chat not in allowed for chat in ids):
                        raise RuntimeError("Có nhóm chưa được cho phép nhận tin hoặc không còn trong tài khoản; lịch đã tạm dừng.")
                    sent = 0
                    completed_ids = set(json.loads(job["progress_ids"] or "[]"))
                    for chat in ids:
                        if chat in completed_ids:
                            continue
                        with db() as c:
                            state = c.execute("SELECT state FROM scheduled_jobs WHERE id=?", (job["id"],)).fetchone()
                        if not state or state["state"] != "running":
                            raise RuntimeError("Lịch đã được dừng theo yêu cầu.")
                        ensure_daily_capacity()
                        dialog = groups[chat]
                        try:
                            await tg.send_message(dialog.entity, job["message"])
                            completed_ids.add(chat)
                            with db() as c:
                                c.execute("UPDATE scheduled_jobs SET progress_ids=? WHERE id=? AND state='running'",
                                          (json.dumps(sorted(completed_ids)), job["id"]))
                            record(dialog.title or chat, "Đã gửi theo lịch", f"Lịch #{job['id']}")
                            sent += 1
                        except FloodWaitError as e:
                            record(dialog.title or chat, "Chờ Telegram cho phép tiếp tục", f"Telegram yêu cầu chờ {e.seconds} giây.")
                            raise RetryScheduleError(f"Telegram yêu cầu chờ {e.seconds} giây; lịch sẽ tự tiếp tục sau thời gian chờ.", e.seconds)
                        except RPCError as e:
                            error_text = str(e).lower()
                            if any(term in error_text for term in ("banned from sending messages in supergroups/channels", "chat_write_forbidden", "user_banned_in_channel", "you can't write in this chat")):
                                revoke_destination(chat, dialog.title or chat, "Telegram từ chối quyền gửi; website tự bỏ quyền cho phép nhóm này.")
                                raise RuntimeError(f"Telegram không cho phép gửi trong nhóm {dialog.title or chat}; đã tự bỏ quyền nhóm.")
                            raise
                    return sent
                sent = run_async(deliver_batch())
                with db() as c:
                    remaining = int(job["remaining"]) - 1
                    if remaining <= 0:
                        c.execute("UPDATE scheduled_jobs SET remaining=0,state='completed',progress_ids='[]' WHERE id=?", (job["id"],))
                    else:
                        c.execute("UPDATE scheduled_jobs SET remaining=?,next_run=?,progress_ids='[]' WHERE id=?",
                                  (remaining, time.time() + int(job["interval_minutes"]) * 60, job["id"]))
                record(f"Lịch #{job['id']}", "Hoàn tất lượt", f"Đã gửi đến {sent} nhóm; còn {max(remaining, 0)} lượt.")
            except Exception as e:
                app.logger.exception("Scheduled delivery failed for job %s", job.get("id"))
                error_text = str(e).lower()
                retryable = isinstance(e, (RetryScheduleError, sqlite3.OperationalError, TimeoutError, ConnectionError, asyncio.TimeoutError)) or any(
                    term in error_text for term in ("database is locked", "database is busy", "connection reset", "connection lost", "timed out", "timeout", "telegram phản hồi quá lâu", "server is not responding")
                )
                if retryable:
                    delay = e.retry_after if isinstance(e, RetryScheduleError) else max(180, int(job["interval_minutes"]) * 60)
                    with db() as c:
                        c.execute("UPDATE scheduled_jobs SET state='running',next_run=? WHERE id=? AND state='running'",
                                  (time.time() + delay, job["id"]))
                    record(f"Lịch #{job['id']}", "Sẽ tự thử lại", f"{e}. Thử lại sau {delay} giây; lượt chưa hoàn tất vẫn được giữ nguyên.")
                else:
                    with db() as c:
                        c.execute("UPDATE scheduled_jobs SET state='paused' WHERE id=? AND state='running'", (job["id"],))
                    record(f"Lịch #{job['id']}", "Đã tạm dừng - cần xử lý", str(e))
        except Exception:
            time.sleep(10)


def start_scheduler():
    threading.Thread(target=scheduler_loop, name="scheduled-sender", daemon=True).start()


start_scheduler()


VN_TZ = ZoneInfo("Asia/Ho_Chi_Minh")


def record(chat, result, detail):
    with db() as c:
        c.execute("INSERT INTO logs(chat,result,detail,created_at) VALUES(?,?,?,?)",
                  (chat, result, detail, datetime.now(VN_TZ).strftime("%Y-%m-%d %H:%M:%S")))


def daily_sent_count():
    # Reset at midnight Vietnam time, not on a rolling 24-hour window.
    cutoff_text = datetime.now(VN_TZ).replace(hour=0, minute=0, second=0, microsecond=0).strftime("%Y-%m-%d %H:%M:%S")
    with db() as c:
        row = c.execute(
            "SELECT COUNT(*) AS total FROM logs WHERE result IN ('Đã gửi','Đã gửi theo lịch') AND created_at>=?",
            (cutoff_text,)
        ).fetchone()
    return int(row["total"])


def ensure_daily_capacity():
    if daily_sent_count() >= 1000:
        now = datetime.now(VN_TZ)
        next_midnight = (now.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1))
        wait_seconds = max(1, int((next_midnight - now).total_seconds()) + 5)
        raise RetryScheduleError(
            "Đã đạt giới hạn 1.000 tin nhắn hôm nay; lịch sẽ tự tiếp tục sau khi bộ đếm đặt lại lúc 00:00 giờ Việt Nam.",
            wait_seconds,
        )



async def inspect_send_permission(tg, dialog):
    """Return False only for a definite Telegram posting/access restriction."""
    try:
        permissions = await tg.get_permissions(dialog.entity, "me")
        if getattr(permissions, "is_creator", False):
            return True
        if getattr(dialog.entity, "broadcast", False):
            rights = getattr(permissions, "admin_rights", None)
            return bool(getattr(rights, "post_messages", False)) if getattr(permissions, "is_admin", False) else False
        if getattr(permissions, "is_admin", False):
            return True
        allowed = getattr(permissions, "send_messages", None)
        return bool(allowed) if allowed is not None else None
    except RPCError as e:
        error = str(e).lower()
        denied_terms = (
            "chat_write_forbidden",
            "chat_send_plain_forbidden",
            "chat_send_media_forbidden",
            "user_banned_in_channel",
            "banned from sending messages",
            "not participant",
            "user_not_participant",
            "channel_private",
            "chat_restricted",
        )
        if any(term in error for term in denied_terms):
            return False
        # Flood waits, network failures, and temporary Telegram/API errors
        # are not proof of lost posting rights; keep the approval unchanged.
        return None
    except Exception:
        return None


def revoke_destination(chat, label, detail):
    with db() as c:
        changed = c.execute(
            "UPDATE destinations SET consent=0 WHERE chat=? AND consent=1",
            (str(chat),)
        ).rowcount
    if changed:
        record(label or str(chat), "Đã thu hồi quyền gửi", detail)
    return bool(changed)


async def _run_telegram_serialized(coro):
    """Serialize every Telethon operation to protect its SQLite session storage."""
    global _telegram_operation_lock
    if _telegram_operation_lock is None:
        _telegram_operation_lock = asyncio.Lock()
    async with _telegram_operation_lock:
        return await coro


def run_async(coro):
    """Run one Telethon operation at a time on the dedicated persistent loop."""
    loop = _get_event_loop()
    future = asyncio.run_coroutine_threadsafe(_run_telegram_serialized(coro), loop)
    try:
        return future.result(timeout=240)
    except TimeoutError:
        future.cancel()
        raise RuntimeError("Telegram phản hồi quá lâu; thao tác đã được hủy an toàn. Vui lòng thử lại sau.")


@app.before_request
def protect_csrf():
    if request.method == "POST":
        expected = session.get("_csrf_token", "")
        supplied = request.form.get("_csrf_token", "") or request.headers.get("X-CSRF-Token", "")
        if not expected or not supplied or not secrets.compare_digest(expected, supplied):
            abort(400, description="Yêu cầu không hợp lệ hoặc đã hết phiên. Hãy tải lại trang rồi thử lại.")


@app.context_processor
def inject_csrf_token():
    if "_csrf_token" not in session:
        session["_csrf_token"] = secrets.token_urlsafe(32)
    return {"csrf_token": session["_csrf_token"]}


def require_login(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        if not session.get("web_login"):
            return redirect(url_for("login"))
        return fn(*args, **kwargs)
    return wrapper


def get_client():
    global client
    if not API_ID or not API_HASH:
        raise RuntimeError("Thiếu TELEGRAM_API_ID hoặc TELEGRAM_API_HASH trong Environment Variables.")
    with client_lock:
        if client is None:
            async def create_client():
                # Construct Telethon while the dedicated loop is running so
                # the client is bound to that loop for its entire lifetime.
                return TelegramClient(
                    SESSION_FILE,
                    API_ID,
                    API_HASH,
                    loop=asyncio.get_running_loop(),
                )
            client = run_async(create_client())
    return client


@app.route("/login", methods=["GET", "POST"])
def login():
    if request.method == "POST":
        # Simple local dashboard password; set DASHBOARD_PASSWORD in environment.
        expected = os.environ.get("DASHBOARD_PASSWORD", "")
        if not expected:
            flash("Chưa cấu hình DASHBOARD_PASSWORD trong Environment Variables.", "error")
        elif request.form.get("password") == expected:
            session.clear()
            session["web_login"] = True
            return redirect(url_for("index"))
        else:
            flash("Mật khẩu quản trị không đúng.", "error")
    return render_template("login.html")


@app.route("/logout", methods=["POST"])
def logout():
    session.clear()
    return redirect(url_for("login"))


@app.route("/")
@require_login
def index():
    with db() as c:
        destinations = c.execute("SELECT * FROM destinations WHERE consent=1 ORDER BY id DESC").fetchall()
        success_logs = c.execute(
            "SELECT * FROM logs WHERE result IN ('Đã gửi','Đã gửi theo lịch') ORDER BY id DESC LIMIT 50"
        ).fetchall()
        error_logs = c.execute(
            "SELECT * FROM logs WHERE result IN ('Lỗi','Tạm dừng','Tạm dừng lịch','Đã tạm dừng','Đã thu hồi quyền gửi','Chờ Telegram cho phép tiếp tục','Sẽ tự thử lại','Đã tạm dừng - cần xử lý') ORDER BY id DESC LIMIT 50"
        ).fetchall()
        scheduled_jobs = c.execute("SELECT * FROM scheduled_jobs ORDER BY id DESC LIMIT 20").fetchall()
    telegram_groups = []
    # Refresh Telegram authorization from the actual Telethon session on every
    # dashboard load. The in-memory status flag is lost whenever Render restarts.
    status["connected"] = False
    if API_ID and API_HASH:
        try:
            tg = get_client()
            async def load_groups():
                await tg.connect()
                if not await tg.is_user_authorized():
                    return False, [], ""
                me = await tg.get_me()
                dialogs = await tg.get_dialogs(limit=None)
                groups = [{"id": str(d.id), "title": d.title or str(d.id)}
                          for d in dialogs if d.is_group]
                return True, groups, (me.phone or "")
            authorized, telegram_groups, phone = run_async(load_groups())
            status["connected"] = authorized
            if authorized:
                status["phone"] = phone or status.get("phone", "")
                status["last_error"] = ""
            else:
                status["phone"] = ""
                status["last_error"] = "Phiên Telegram chưa đăng nhập trên máy chủ Render."
        except Exception as e:
            status["connected"] = False
            status["last_error"] = str(e)
    allowed_ids = {str(row["chat"]) for row in destinations}
    allowed_telegram_groups = [g for g in telegram_groups if g["id"] in allowed_ids]
    return render_template("index.html", destinations=destinations,
                           success_logs=success_logs, error_logs=error_logs,
                           scheduled_jobs=scheduled_jobs, telegram_groups=telegram_groups,
                           allowed_telegram_groups=allowed_telegram_groups, allowed_ids=allowed_ids,
                           daily_sent=daily_sent_count(), configured=bool(API_ID and API_HASH), status=status)


@app.route("/telegram/send-code", methods=["POST"])
@require_login
def send_code():
    raw_phone = request.form.get("phone", "").strip()
    if not raw_phone:
        flash("Hãy nhập số điện thoại Telegram.", "error")
        return redirect(url_for("index"))

    # Normalize phone input robustly: tolerate spaces, punctuation, and
    # a full-width plus sign, while validating the final E.164 number.
    normalized = raw_phone.replace("＋", "+").strip()
    digits = re.sub(r"\D", "", normalized)
    if normalized.startswith("00"):
        phone = "+" + digits[2:]
    elif normalized.startswith("+"):
        phone = "+" + digits
    elif digits.startswith("0"):
        phone = "+84" + digits[1:]
    elif digits.startswith("84"):
        phone = "+" + digits
    else:
        # A bare subscriber number without a country code is treated as VN.
        phone = "+84" + digits

    if not re.fullmatch(r"\+[1-9]\d{7,14}", phone):
        flash("Số điện thoại chưa đúng định dạng. Hãy nhập +84xxxxxxxxx (bỏ số 0 đầu) hoặc số quốc tế dạng +mã_quốc_gia+số_thuê_bao.", "error")
        return redirect(url_for("index"))
    try:
        tg = get_client()
        async def task():
            await tg.connect()
            return await tg.send_code_request(phone)
        result = run_async(task())
        session["pending_phone"] = phone
        session["phone_code_hash"] = result.phone_code_hash
        flash("Đã yêu cầu mã đăng nhập. Kiểm tra Telegram/SMS và nhập mã bên dưới.", "success")
    except Exception as e:
        flash(f"Không gửi được mã: {e}", "error")
    return redirect(url_for("index"))


@app.route("/telegram/verify", methods=["POST"])
@require_login
def verify():
    phone = session.get("pending_phone")
    code = request.form.get("code", "").strip()
    password = request.form.get("twofa", "").strip()
    if not phone or not code:
        flash("Thiếu số điện thoại hoặc mã xác minh.", "error")
        return redirect(url_for("index"))
    try:
        tg = get_client()
        async def task():
            await tg.connect()
            try:
                await tg.sign_in(phone=phone, code=code,
                                 phone_code_hash=session.get("phone_code_hash"))
            except SessionPasswordNeededError:
                if not password:
                    raise RuntimeError("Tài khoản bật xác minh hai bước. Hãy nhập mật khẩu 2FA.")
                await tg.sign_in(password=password)
            return await tg.get_me()
        me = run_async(task())
        status["connected"] = True
        status["phone"] = phone
        status["last_error"] = ""
        session.pop("pending_phone", None)
        session.pop("phone_code_hash", None)
        flash(f"Đăng nhập Telegram thành công: @{me.username or me.first_name}.", "success")
    except PhoneCodeExpiredError:
        # Expired Telegram codes cannot be reused; clear the stale hash so the
        # user must request a fresh code before trying again.
        session.pop("pending_phone", None)
        session.pop("phone_code_hash", None)
        status["last_error"] = "Mã xác minh đã hết hạn."
        flash("Mã xác minh đã hết hạn. Hãy bấm GỬI MÃ ĐĂNG NHẬP để nhận mã mới, rồi nhập mã mới nhất.", "error")
    except Exception as e:
        status["last_error"] = str(e)
        flash(f"Xác minh chưa thành công: {e}", "error")
    return redirect(url_for("index"))


@app.route("/telegram/disconnect", methods=["POST"])
@require_login
def disconnect():
    global client
    try:
        if client:
            run_async(client.disconnect())
        client = None
        status["connected"] = False
        status["phone"] = ""
        flash("Đã ngắt kết nối phiên Telegram khỏi ứng dụng.", "success")
    except Exception as e:
        flash(f"Lỗi ngắt kết nối: {e}", "error")
    return redirect(url_for("index"))


@app.route("/destinations/check-permissions", methods=["POST"])
@require_login
def check_destination_permissions():
    try:
        tg = get_client()
        async def check_all():
            await tg.connect()
            if not await tg.is_user_authorized():
                status["connected"] = False
                status["phone"] = ""
                raise RuntimeError("Phiên Telegram trên Render chưa đăng nhập hoặc đã mất. Hãy đăng nhập Telegram lại rồi kiểm tra.")
            me = await tg.get_me()
            status["connected"] = True
            status["phone"] = me.phone or status.get("phone", "")
            status["last_error"] = ""
            dialogs = await tg.get_dialogs(limit=None)
            groups = {str(d.id): d for d in dialogs if d.is_group}
            with db() as c:
                rows = c.execute("SELECT chat,label FROM destinations WHERE consent=1").fetchall()
            checked = denied = unknown = 0
            for row in rows:
                chat = str(row["chat"])
                dialog = groups.get(chat)
                if dialog is None:
                    if revoke_destination(chat, row["label"], "Nhóm không còn trong danh sách tài khoản Telegram; website tự bỏ quyền cho phép."):
                        denied += 1
                    checked += 1
                    continue
                allowed = await inspect_send_permission(tg, dialog)
                checked += 1
                if allowed is False:
                    if revoke_destination(chat, dialog.title or row["label"], "Kiểm tra quyền Telegram cho thấy tài khoản không được phép gửi; website tự bỏ quyền cho phép nhóm này."):
                        denied += 1
                elif allowed is None:
                    unknown += 1
            return checked, denied, unknown
        checked, denied, unknown = run_async(check_all())
        flash(f"Đã kiểm tra {checked} nhóm. Tự bỏ quyền {denied} nhóm không có quyền gửi. Chưa xác định được quyền của {unknown} nhóm; các nhóm này được giữ nguyên để tránh gỡ nhầm.", "success")
    except Exception as e:
        flash(f"Không kiểm tra được quyền gửi: {e}", "error")
    return redirect(url_for("index"))


@app.route("/destinations/add", methods=["POST"])
@require_login
def add_destination():
    chat = request.form.get("chat", "").strip()
    label = request.form.get("label", "").strip() or chat
    consent = 1 if request.form.get("consent") == "yes" else 0
    if not chat:
        flash("Hãy nhập username hoặc ID nhóm.", "error")
    elif not consent:
        flash("Chỉ thêm nhóm mà bạn quản lý hoặc đã được cho phép gửi thông báo.", "error")
    else:
        try:
            with db() as c:
                c.execute("INSERT INTO destinations(chat,label,consent,created_at) VALUES(?,?,?,?)",
                          (chat, label, consent, datetime.now().strftime("%Y-%m-%d %H:%M:%S")))
            flash("Đã thêm nhóm vào danh sách nhận thông báo.", "success")
        except sqlite3.IntegrityError:
            flash("Nhóm này đã có trong danh sách.", "error")
    return redirect(url_for("index"))


@app.route("/destinations/allow-all", methods=["POST"])
@require_login
def allow_all_destinations():
    if request.form.get("confirm_all_permission") != "yes":
        flash("Hãy xác nhận bạn có quyền gửi thông báo đến tất cả nhóm trước khi cho phép.", "error")
        return redirect(url_for("index"))
    try:
        tg = get_client()
        async def load_groups():
            await tg.connect()
            if not await tg.is_user_authorized():
                raise RuntimeError("Hãy đăng nhập Telegram trước.")
            dialogs = await tg.get_dialogs(limit=None)
            return [{"id": str(d.id), "title": d.title or str(d.id)}
                    for d in dialogs if d.is_group]
        groups = run_async(load_groups())
        if not groups:
            raise RuntimeError("Không tìm thấy nhóm nào trong tài khoản Telegram.")
        with db() as c:
            for group in groups:
                c.execute("""INSERT INTO destinations(chat,label,consent,created_at)
                    VALUES(?,?,1,?)
                    ON CONFLICT(chat) DO UPDATE SET label=excluded.label, consent=1""",
                    (group["id"], group["title"], datetime.now().strftime("%Y-%m-%d %H:%M:%S")))
        flash(f"Đã cho phép {len(groups)} nhóm. Chỉ sử dụng chức năng gửi với các nhóm bạn có quyền hoặc được đồng ý nhận thông báo.", "success")
    except Exception as e:
        flash(f"Không thể cho phép tất cả nhóm: {e}", "error")
    return redirect(url_for("index"))


@app.route("/destinations/<int:item_id>/delete", methods=["POST"])
@require_login
def delete_destination(item_id):
    with db() as c:
        c.execute("DELETE FROM destinations WHERE id=?", (item_id,))
    flash("Đã xóa nhóm khỏi danh sách.", "success")
    return redirect(url_for("index"))


@app.route("/send", methods=["POST"])
@require_login
def send():
    message = request.form.get("message", "").strip()
    selected_ids = list(dict.fromkeys(request.form.getlist("target_ids")))
    confirmed = request.form.get("confirm_permission") == "yes"
    if not message:
        flash("Nội dung thông báo đang trống.", "error")
        return redirect(url_for("index"))
    if not selected_ids:
        flash("Hãy chọn ít nhất một nhóm trong phần soạn thông báo.", "error")
        return redirect(url_for("index"))
    if not confirmed:
        flash("Hãy xác nhận bạn quản lý nhóm hoặc được phép gửi thông báo đến các nhóm đã chọn.", "error")
        return redirect(url_for("index"))
    try:
        tg = get_client()
        async def task():
            await tg.connect()
            if not await tg.is_user_authorized():
                raise RuntimeError("Phiên Telegram chưa đăng nhập. Hãy xác minh tài khoản trước.")
            dialogs = await tg.get_dialogs(limit=None)
            groups = {str(d.id): d for d in dialogs if d.is_group}
            if any(chat not in groups for chat in selected_ids):
                raise RuntimeError("Có nhóm không thuộc danh sách nhóm hiện tại của tài khoản. Hãy tải lại trang.")
            sent = 0
            with db() as c:
                allowed = {str(row["chat"]) for row in c.execute(
                    "SELECT chat FROM destinations WHERE consent=1"
                ).fetchall()}
            if any(chat not in allowed for chat in selected_ids):
                raise RuntimeError("Chỉ được gửi đến nhóm đã được cho phép nhận thông báo ở danh sách bên trái.")
            for chat in selected_ids:
                ensure_daily_capacity()
                dialog = groups[chat]
                try:
                    await tg.send_message(dialog.entity, message)
                    record(dialog.title or chat, "Đã gửi", "Thông báo gửi thành công.")
                    sent += 1
                except FloodWaitError as e:
                    record(dialog.title or chat, "Tạm dừng", f"Telegram yêu cầu chờ {e.seconds} giây.")
                    raise RuntimeError(f"Telegram yêu cầu dừng gửi và chờ {e.seconds} giây.")
                except RPCError as e:
                    error_text = str(e).lower()
                    if any(term in error_text for term in ("banned from sending messages in supergroups/channels", "chat_write_forbidden", "user_banned_in_channel", "you can't write in this chat")):
                        revoke_destination(chat, dialog.title or chat, "Telegram từ chối quyền gửi; website tự bỏ quyền cho phép nhóm này.")
                    else:
                        record(dialog.title or chat, "Lỗi", str(e))
                except Exception as e:
                    record(dialog.title or chat, "Lỗi", str(e))
            return sent
        sent = run_async(task())
        flash(f"Đã gửi thông báo đến {sent}/{len(selected_ids)} nhóm bạn chọn.", "success")
    except Exception as e:
        app.logger.exception("Immediate send failed")
        if isinstance(e, sqlite3.OperationalError) and ("locked" in str(e).lower() or "busy" in str(e).lower()):
            flash("Cơ sở dữ liệu đang bận. Hệ thống đã thử chờ và tự xử lý; vui lòng đợi vài giây rồi thử lại. Không gửi lặp lại liên tục.", "error")
        else:
            flash(f"Không thể gửi: {e}", "error")
    return redirect(url_for("index"))

@app.route("/schedule", methods=["POST"])
@require_login
def schedule_send():
    message = request.form.get("message", "").strip()
    selected_ids = list(dict.fromkeys(request.form.getlist("target_ids")))
    confirmed = request.form.get("confirm_permission") == "yes"
    try:
        repeats = int(request.form.get("repeat_count", "1"))
        interval = int(request.form.get("interval_minutes", "60"))
    except ValueError:
        repeats, interval = 0, 0
    if not message or not selected_ids:
        flash("Hãy nhập nội dung và chọn ít nhất một nhóm.", "error")
    elif not confirmed:
        flash("Hãy xác nhận bạn có quyền gửi thông báo đến các nhóm đã chọn.", "error")
    elif not 1 <= repeats <= 1000:
        flash("Số lượt gửi phải từ 1 đến 1.000 lượt trong ngày.", "error")
    elif not 3 <= interval <= 10080:
        flash("Khoảng cách gửi phải từ 3 đến 10.080 phút (7 ngày).", "error")
    else:
        try:
            tg = get_client()
            async def check_groups():
                await tg.connect()
                if not await tg.is_user_authorized():
                    raise RuntimeError("Hãy đăng nhập Telegram trước khi tạo lịch.")
                dialogs = await tg.get_dialogs(limit=None)
                available = {str(d.id) for d in dialogs if d.is_group}
                if any(chat not in available for chat in selected_ids):
                    raise RuntimeError("Có nhóm không thuộc tài khoản hiện tại. Hãy tải lại danh sách.")
            run_async(check_groups())
            with db() as c:
                allowed = {str(row["chat"]) for row in c.execute(
                    "SELECT chat FROM destinations WHERE consent=1"
                ).fetchall()}
            if any(chat not in allowed for chat in selected_ids):
                raise RuntimeError("Chỉ được lập lịch cho nhóm đã được cho phép nhận thông báo ở danh sách bên trái.")
            with db() as c:
                c.execute("""INSERT INTO scheduled_jobs
                    (message,target_ids,remaining,interval_minutes,next_run,state,created_at)
                    VALUES(?,?,?,?,?,'running',?)""",
                    (message, json.dumps(selected_ids), repeats, interval,
                     time.time(), datetime.now().strftime("%Y-%m-%d %H:%M:%S")))
            flash(f"Đã tạo lịch tối đa {repeats} lượt, cách nhau ít nhất {interval} phút. Giới hạn chung là 1.000 tin nhắn mỗi ngày, đặt lại lúc 00:00 giờ Việt Nam; lịch có thể tự tạm dừng khi chạm giới hạn.", "success")
        except Exception as e:
            flash(f"Không tạo được lịch: {e}", "error")
    return redirect(url_for("index"))


@app.route("/schedule/status", methods=["GET"])
@require_login
def schedule_status():
    with db() as c:
        rows = c.execute(
            "SELECT id, remaining, state FROM scheduled_jobs ORDER BY id DESC LIMIT 20"
        ).fetchall()
    return jsonify([
        {"id": row["id"], "remaining": row["remaining"], "state": row["state"]}
        for row in rows
    ])


@app.route("/schedule/<int:job_id>/resume", methods=["POST"])
@require_login
def resume_schedule(job_id):
    with db() as c:
        job = c.execute("SELECT id,state FROM scheduled_jobs WHERE id=?", (job_id,)).fetchone()
        if not job:
            flash("Không tìm thấy lịch gửi.", "error")
        elif job["state"] != "paused":
            flash("Lịch không ở trạng thái tạm dừng.", "error")
        else:
            c.execute("UPDATE scheduled_jobs SET state='running',next_run=?,progress_ids=COALESCE(progress_ids,'[]') WHERE id=?",
                      (time.time(), job_id))
            flash("Đã bật lại lịch. Hệ thống sẽ tiếp tục từ nhóm chưa hoàn tất; nếu lỗi quyền hoặc đăng nhập còn tồn tại, lịch sẽ dừng để bảo vệ tài khoản.", "success")
    return redirect(url_for("index"))


@app.route("/schedule/<int:job_id>/stop", methods=["POST"])
@require_login
def stop_schedule(job_id):
    with db() as c:
        c.execute("UPDATE scheduled_jobs SET state='stopped' WHERE id=? AND state='running'", (job_id,))
    flash("Đã yêu cầu dừng lịch gửi.", "success")
    return redirect(url_for("index"))


@app.route("/folder-link", methods=["POST"])
@require_login
def folder_link():
    # Folder invite links are saved as notes only. Telegram requires the account
    # owner to open/accept the invite; this app does not auto-join or bulk-message.
    link = request.form.get("link", "").strip()
    if link and link.startswith("https://t.me/addlist/"):
        flash("Đã nhận link thư mục. Mở link trong Telegram và xác nhận thủ công; sau đó thêm từng nhóm được phép nhận thông báo ở mục bên dưới.", "success")
    else:
        flash("Link chưa đúng định dạng t.me/addlist/.", "error")
    return redirect(url_for("index"))


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "5000")))
