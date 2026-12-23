"""
=============================================================================
RCOS SMART PARKING SYSTEM - ENTERPRISE CORE BACKEND
=============================================================================
Author: RCOS Team
Version: 3.1.0 (Firebase Realtime Telemetry Edition)
=============================================================================
"""

import os
import sys
import csv
import io
import time
import json
import queue
import logging
import sqlite3
import threading
from functools import wraps
from datetime import datetime, timedelta
import cv2
import numpy as np
from flask import Flask, render_template, Response, jsonify, request, redirect, session, url_for
from werkzeug.middleware.proxy_fix import ProxyFix
from werkzeug.security import generate_password_hash, check_password_hash

# ==========================================
# [1] CẤU HÌNH HỆ THỐNG (SYSTEM CONFIG)
# ==========================================
def _resolve_db_path():
    env_db = os.getenv("SQLITE_PATH", "").strip()
    if env_db:
        return env_db
    local_pi_db = os.path.abspath(
        os.path.join(os.path.dirname(__file__), "..", "..", "DoAn_Embedded_AI", "database", "parking.db")
    )
    if os.path.isfile(local_pi_db):
        return local_pi_db
    return 'rcos_enterprise.db'


def _resolve_firebase_cred_path():
    env_p = os.getenv("FIREBASE_SERVICE_ACCOUNT_PATH", "").strip()
    if env_p and os.path.isfile(env_p):
        return env_p
    for candidate in ("/etc/secrets/rcos-firebase-admin.json", "rcos-firebase-admin.json"):
        if os.path.isfile(candidate):
            return candidate
    return env_p


class Config:
    VERSION = "3.2.0"
    DB_NAME = _resolve_db_path()
    CAMERA_ID = 0
    HOST = '0.0.0.0'
    PORT = int(os.getenv("PORT", 5000))
    DEBUG_MODE = False
    USE_RELOADER = False
    LOG_FILE = "rcos_system.log"
    SECRET_KEY = os.getenv("FLASK_SECRET_KEY", "rcos-smart-parking-secret-2026")
    FIREBASE_DATABASE_URL = os.getenv(
        "FIREBASE_DATABASE_URL",
        "https://rcos-2b5e6-default-rtdb.asia-southeast1.firebasedatabase.app"
    )
    FIREBASE_SERVICE_ACCOUNT_PATH = _resolve_firebase_cred_path()
    FIREBASE_SERVICE_ACCOUNT_JSON = os.getenv("FIREBASE_SERVICE_ACCOUNT_JSON", "").strip()
    FIREBASE_LPR_PATH = os.getenv("FIREBASE_LPR_PATH", "lpr/latest")
    FIREBASE_TELEMETRY_PATH = os.getenv("FIREBASE_TELEMETRY_PATH", "telemetry")
    PI_OFFLINE_TIMEOUT = 15  # Quá 15 giây không có heartbeat -> DISCONNECTED

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(threadName)s] [%(levelname)s] %(message)s',
    handlers=[
        logging.FileHandler(Config.LOG_FILE, encoding='utf-8'),
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger("RCOS_CORE")

app = Flask(__name__)
app.secret_key = Config.SECRET_KEY
app.wsgi_app = ProxyFix(app.wsgi_app, x_proto=1, x_host=1)

# ==========================================
# [2] QUẢN LÝ CƠ SỞ DỮ LIỆU (DATABASE ORM)
# ==========================================
class DatabaseManager:
    """Lớp quản lý SQLite - Tối ưu hóa chu kỳ ghi bằng kết nối độc lập"""
    def __init__(self, db_name):
        self.db_name = db_name
        self.lock = threading.Lock()
        self.logs_ref = None
        self.logs_listener = None
        self.access_logs = []
        self.init_db()

    def get_connection(self):
        conn = sqlite3.connect(self.db_name, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        return conn

    def init_db(self):
        with self.lock:
            try:
                conn = self.get_connection()
                c = conn.cursor()
                c.execute('''CREATE TABLE IF NOT EXISTS sys_config 
                            (key TEXT PRIMARY KEY, value TEXT)''')
                c.execute('''CREATE TABLE IF NOT EXISTS access_logs (
                                id INTEGER PRIMARY KEY AUTOINCREMENT,
                                plate TEXT NOT NULL,
                                status TEXT NOT NULL,
                                confidence REAL,
                                vehicle_type TEXT,
                                rfid_uid TEXT DEFAULT '',
                                direction TEXT DEFAULT 'IN',
                                firebase_key TEXT DEFAULT '',
                                action_time DATETIME DEFAULT CURRENT_TIMESTAMP
                            )''')
                existing_cols = {r[1] for r in c.execute("PRAGMA table_info(access_logs)").fetchall()}
                for col_name, col_def in (("rfid_uid", "TEXT DEFAULT ''"), ("direction", "TEXT DEFAULT 'IN'"), ("firebase_key", "TEXT DEFAULT ''")):
                    if col_name not in existing_cols:
                        c.execute(f"ALTER TABLE access_logs ADD COLUMN {col_name} {col_def}")
                c.execute('''CREATE TABLE IF NOT EXISTS hw_alerts (
                                id INTEGER PRIMARY KEY AUTOINCREMENT,
                                device TEXT,
                                error_code TEXT,
                                alert_time DATETIME DEFAULT CURRENT_TIMESTAMP
                            )''')
                c.execute('''CREATE TABLE IF NOT EXISTS users (
                                id INTEGER PRIMARY KEY AUTOINCREMENT,
                                username TEXT UNIQUE NOT NULL,
                                password_hash TEXT NOT NULL,
                                full_name TEXT NOT NULL,
                                role TEXT CHECK(role IN ('admin', 'user')) NOT NULL DEFAULT 'user',
                                plate_number TEXT DEFAULT '',
                                rfid_uid TEXT DEFAULT '',
                                created_at DATETIME DEFAULT CURRENT_TIMESTAMP
                            )''')
                c.execute('''CREATE TABLE IF NOT EXISTS user_requests (
                                id INTEGER PRIMARY KEY AUTOINCREMENT,
                                user_id INTEGER NOT NULL,
                                username TEXT NOT NULL,
                                request_type TEXT NOT NULL,
                                plate_number TEXT DEFAULT '',
                                rfid_uid TEXT DEFAULT '',
                                note TEXT DEFAULT '',
                                status TEXT CHECK(status IN ('PENDING', 'APPROVED', 'REJECTED')) NOT NULL DEFAULT 'PENDING',
                                admin_note TEXT DEFAULT '',
                                created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
                                updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
                            )''')
                self._seed_mock_data(conn, c)
                self._seed_default_users(c)
                conn.commit()
                conn.close()
                logger.info("Cơ sở dữ liệu SQLite đã khởi tạo thành công.")
            except Exception as e:
                logger.error(f"Lỗi khởi tạo Database: {e}")

    def _seed_mock_data(self, conn, cursor):
        cursor.execute("INSERT OR IGNORE INTO sys_config (key, value) VALUES ('barrier_status', 'CLOSED')")

    def _seed_default_users(self, cursor):
        cursor.execute("SELECT COUNT(*) FROM users WHERE role = 'admin'")
        if cursor.fetchone()[0] == 0:
            cursor.execute(
                """INSERT INTO users (username, password_hash, full_name, role, plate_number, rfid_uid)
                   VALUES (?, ?, ?, 'admin', '', '')""",
                ("admin", generate_password_hash("admin123"), "Quản trị viên RCOS"),
            )
        cursor.execute("SELECT COUNT(*) FROM users WHERE username = 'khach1'")
        if cursor.fetchone()[0] == 0:
            cursor.execute(
                """INSERT INTO users (username, password_hash, full_name, role, plate_number, rfid_uid)
                   VALUES (?, ?, ?, 'user', ?, ?)""",
                ("khach1", generate_password_hash("123456"), "Khách Demo", "99-H7 7060", "26:65:02:07"),
            )

    def _get_tables(self, conn):
        rows = conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
        return {r[0] for r in rows}

    def authenticate_user(self, username, password):
        with self.lock:
            conn = self.get_connection()
            row = conn.execute("SELECT * FROM users WHERE username = ?", (username,)).fetchone()
            conn.close()
            if row and check_password_hash(row["password_hash"], password):
                return {
                    "id": row["id"],
                    "username": row["username"],
                    "full_name": row["full_name"],
                    "role": row["role"],
                    "plate_number": row["plate_number"] or "",
                    "rfid_uid": row["rfid_uid"] or "",
                }
            return None

    def get_user_by_id(self, user_id):
        with self.lock:
            conn = self.get_connection()
            row = conn.execute(
                "SELECT id, username, full_name, role, plate_number, rfid_uid, created_at FROM users WHERE id = ?",
                (user_id,),
            ).fetchone()
            conn.close()
            return dict(row) if row else None

    def create_user(self, username, password, full_name, role="user", plate_number="", rfid_uid=""):
        with self.lock:
            conn = self.get_connection()
            try:
                cur = conn.cursor()
                cur.execute(
                    """INSERT INTO users (username, password_hash, full_name, role, plate_number, rfid_uid)
                       VALUES (?, ?, ?, ?, ?, ?)""",
                    (
                        username.strip(),
                        generate_password_hash(password),
                        (full_name or username).strip(),
                        role if role in ("admin", "user") else "user",
                        (plate_number or "").strip().upper(),
                        (rfid_uid or "").strip().upper(),
                    ),
                )
                conn.commit()
                uid = cur.lastrowid
                return True, uid
            except sqlite3.IntegrityError:
                return False, "Tên đăng nhập đã tồn tại."
            finally:
                conn.close()

    def list_users(self):
        with self.lock:
            conn = self.get_connection()
            rows = conn.execute(
                "SELECT id, username, full_name, role, plate_number, rfid_uid, created_at FROM users ORDER BY id ASC"
            ).fetchall()
            conn.close()
            return [dict(r) for r in rows]

    def delete_user(self, user_id):
        with self.lock:
            conn = self.get_connection()
            conn.execute("DELETE FROM users WHERE id = ?", (user_id,))
            conn.commit()
            conn.close()

    def lookup_vehicle_records(self, query="", limit=50):
        """Truy vấn lịch sử xe thống nhất từ gate_logs, vehicle_logs và access_logs trong SQLite."""
        q = (query or "").strip().upper()
        like_q = f"%{q}%"
        records = []
        with self.lock:
            conn = self.get_connection()
            tables = self._get_tables(conn)

            if "gate_logs" in tables:
                sql = (
                    "SELECT id, plate_number AS plate, rfid_uid, direction, status, confidence, "
                    "created_at AS action_time, 'gate_logs' AS source "
                    "FROM gate_logs"
                )
                params = ()
                if q:
                    sql += " WHERE UPPER(plate_number) LIKE ? OR UPPER(rfid_uid) LIKE ?"
                    params = (like_q, like_q)
                sql += " ORDER BY id DESC LIMIT ?"
                params += (limit,)
                for r in conn.execute(sql, params).fetchall():
                    d = dict(r)
                    d["vehicle_type"] = "CAR"
                    records.append(d)

            if "vehicle_logs" in tables:
                sql = (
                    "SELECT id, plate_number AS plate, '' AS rfid_uid, direction, 'ALLOWED' AS status, "
                    "confidence, vehicle_type, timestamp AS action_time, 'vehicle_logs' AS source "
                    "FROM vehicle_logs"
                )
                params = ()
                if q:
                    sql += " WHERE UPPER(plate_number) LIKE ?"
                    params = (like_q,)
                sql += " ORDER BY id DESC LIMIT ?"
                params += (limit,)
                for r in conn.execute(sql, params).fetchall():
                    records.append(dict(r))

            if "access_logs" in tables:
                sql = (
                    "SELECT id, plate, COALESCE(rfid_uid, '') AS rfid_uid, "
                    "COALESCE(direction, 'IN') AS direction, status, "
                    "confidence, vehicle_type, action_time, 'access_logs' AS source "
                    "FROM access_logs"
                )
                params = ()
                if q:
                    sql += " WHERE UPPER(plate) LIKE ? OR UPPER(COALESCE(rfid_uid, '')) LIKE ?"
                    params = (like_q, like_q)
                sql += " ORDER BY id DESC LIMIT ?"
                params += (limit,)
                for r in conn.execute(sql, params).fetchall():
                    records.append(dict(r))

            conn.close()

        records.sort(key=lambda x: str(x.get("action_time") or ""), reverse=True)
        return records[:limit]

    def create_request(self, user_id, username, request_type, plate_number="", rfid_uid="", note=""):
        with self.lock:
            conn = self.get_connection()
            cur = conn.cursor()
            cur.execute(
                """INSERT INTO user_requests (user_id, username, request_type, plate_number, rfid_uid, note)
                   VALUES (?, ?, ?, ?, ?, ?)""",
                (
                    user_id,
                    username,
                    request_type,
                    (plate_number or "").strip().upper(),
                    (rfid_uid or "").strip().upper(),
                    (note or "").strip(),
                ),
            )
            conn.commit()
            rid = cur.lastrowid
            conn.close()
            return rid

    def list_requests(self, user_id=None):
        with self.lock:
            conn = self.get_connection()
            if user_id is not None:
                rows = conn.execute(
                    "SELECT * FROM user_requests WHERE user_id = ? ORDER BY id DESC", (user_id,)
                ).fetchall()
            else:
                rows = conn.execute("SELECT * FROM user_requests ORDER BY id DESC").fetchall()
            conn.close()
            return [dict(r) for r in rows]

    def decide_request(self, req_id, status, admin_note=""):
        if status not in ("APPROVED", "REJECTED"):
            return False, "Trạng thái không hợp lệ."
        with self.lock:
            conn = self.get_connection()
            row = conn.execute("SELECT * FROM user_requests WHERE id = ?", (req_id,)).fetchone()
            if not row:
                conn.close()
                return False, "Không tìm thấy request."
            now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            conn.execute(
                "UPDATE user_requests SET status = ?, admin_note = ?, updated_at = ? WHERE id = ?",
                (status, (admin_note or "").strip(), now_str, req_id),
            )
            if status == "APPROVED" and row["request_type"] == "REGISTER_VEHICLE":
                if row["plate_number"]:
                    conn.execute(
                        "UPDATE users SET plate_number = ? WHERE id = ?",
                        (row["plate_number"], row["user_id"]),
                    )
                if row["rfid_uid"]:
                    conn.execute(
                        "UPDATE users SET rfid_uid = ? WHERE id = ?",
                        (row["rfid_uid"], row["user_id"]),
                    )
            conn.commit()
            conn.close()
            return True, "Đã cập nhật trạng thái request."

    def clear_all_logs(self):
        with self.lock:
            conn = self.get_connection()
            tables = self._get_tables(conn)
            for t in ("access_logs", "gate_logs", "vehicle_logs"):
                if t in tables:
                    conn.execute(f"DELETE FROM {t}")
                    conn.execute("DELETE FROM sqlite_sequence WHERE name = ?", (t,))
            conn.commit()
            conn.close()

    def get_dashboard_stats(self):
        with self.lock:
            conn = self.get_connection()
            c = conn.cursor()
            today = datetime.now().strftime('%Y-%m-%d')

            c.execute("SELECT COUNT(*) FROM access_logs WHERE date(action_time) = ?", (today,))
            total = c.fetchone()[0]

            c.execute("SELECT COUNT(*) FROM access_logs WHERE status='ALLOWED' AND date(action_time) = ?", (today,))
            allowed = c.fetchone()[0]

            c.execute("SELECT COUNT(*) FROM access_logs WHERE status='DENIED' AND date(action_time) = ?", (today,))
            denied = c.fetchone()[0]

            c.execute("""SELECT strftime('%H', action_time) as hour, COUNT(*) as count 
                         FROM access_logs WHERE date(action_time) = ? GROUP BY hour""", (today,))
            hourly_data = {row['hour']: row['count'] for row in c.fetchall()}

            conn.close()
            return {
                "total": total,
                "allowed": allowed,
                "denied": denied,
                "hourly": hourly_data
            }

    def get_recent_logs(self, limit=15):
        with self.lock:
            conn = self.get_connection()
            c = conn.cursor()
            c.execute(
                "SELECT id, plate, status, confidence, vehicle_type, COALESCE(rfid_uid, '') AS rfid_uid, "
                "COALESCE(direction, 'IN') AS direction, action_time FROM access_logs ORDER BY id DESC LIMIT ?",
                (limit,)
            )
            result = [dict(row) for row in c.fetchall()]
            conn.close()
            return result

    def upsert_access_logs_from_firebase(self, raw_logs):
        """Đồng bộ bản ghi mới từ node access_logs trên Firebase về SQLite của Web Server."""
        if not raw_logs:
            return 0
        items = []
        if isinstance(raw_logs, dict):
            for fb_key, val in raw_logs.items():
                if isinstance(val, dict):
                    items.append((str(fb_key), val))
        elif isinstance(raw_logs, list):
            for idx, val in enumerate(raw_logs):
                if isinstance(val, dict):
                    items.append((str(val.get("firebase_key") or idx), val))

        inserted = 0
        with self.lock:
            conn = self.get_connection()
            c = conn.cursor()
            for fb_key, rec in items:
                plate = str(rec.get("plate") or rec.get("plate_number") or "").strip().upper()
                action_time = str(rec.get("action_time") or rec.get("timestamp") or rec.get("created_at") or "").strip()
                if not plate:
                    continue
                exists = c.execute(
                    "SELECT 1 FROM access_logs WHERE firebase_key = ? OR (plate = ? AND action_time = ?) LIMIT 1",
                    (fb_key, plate, action_time),
                ).fetchone()
                if exists:
                    continue
                c.execute(
                    """INSERT INTO access_logs (plate, status, confidence, vehicle_type, rfid_uid, direction, firebase_key, action_time)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                    (
                        plate,
                        str(rec.get("status") or "ALLOWED"),
                        float(rec.get("confidence") or 0.0),
                        str(rec.get("vehicle_type") or "CAR"),
                        str(rec.get("rfid_uid") or ""),
                        str(rec.get("direction") or "IN"),
                        fb_key,
                        action_time or datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    ),
                )
                inserted += 1
            if inserted:
                conn.commit()
            conn.close()
        return inserted

db = DatabaseManager(Config.DB_NAME)

# ==========================================
# [3] CẦU NỐI FIREBASE REALTIME (LPR + TELEMETRY)
# ==========================================
class FirebaseLprBridge:
    """Lắng nghe cả node LPR và node Telemetry từ Raspberry Pi."""
    def __init__(self):
        self.lock = threading.Lock()
        self.clients = set()
        self.listener = None
        self.telemetry_listener = None
        self.logs_listener = None
        self.camera_listener = None
        self.reference = None
        self.telemetry_ref = None
        self.logs_ref = None
        self.camera_ref = None
        self.latest = None
        self.telemetry = {}
        self._tele_fetched_at = 0.0
        self.camera_frame_bytes = None
        self.status = "starting"
        self.message = "Đang khởi tạo Firebase"
        self._started_pid = None
        self._ready_event = threading.Event()
        # Không start thread ở import-time để tránh lỗi fork() của gunicorn trên Render

    def ensure_running(self, wait_sec=0.0):
        pid = os.getpid()
        if self._started_pid != pid:
            with self.lock:
                if self._started_pid != pid:
                    self._started_pid = pid
                    self._ready_event = threading.Event()
                    self.thread = threading.Thread(target=self._connect, name="FirebaseBridge", daemon=True)
                    self.thread.start()
        if wait_sec > 0 and self.status == "starting":
            self._ready_event.wait(timeout=wait_sec)

    def _publish(self, payload):
        with self.lock:
            self.latest = payload
            message = {"status": "connected", "data": payload}
            for client in tuple(self.clients):
                try:
                    client.put_nowait(message)
                except queue.Full:
                    try:
                        client.get_nowait()
                        client.put_nowait(message)
                    except (queue.Empty, queue.Full):
                        pass

    def _handle_database_event(self, event):
        try:
            self._publish(self.reference.get())
        except Exception:
            logger.exception("Không thể đọc dữ liệu LPR mới từ Firebase.")

    def _handle_telemetry_event(self, event):
        try:
            data = self.telemetry_ref.get()
            with self.lock:
                self.telemetry = data if isinstance(data, dict) else {}
        except Exception:
            logger.exception("Không thể đọc dữ liệu telemetry từ Firebase.")

    def get_telemetry(self):
        self.ensure_running(wait_sec=2.5)
        now = time.time()
        with self.lock:
            tele = dict(self.telemetry)
            stale = (now - self._tele_fetched_at) > 2.5
        if (not tele or stale) and self.telemetry_ref is not None:
            try:
                fresh = self.telemetry_ref.get()
                if isinstance(fresh, dict):
                    with self.lock:
                        self.telemetry = fresh
                        self._tele_fetched_at = time.time()
                    return fresh
            except Exception:
                pass
        return tele

    def _handle_camera_event(self, event):
        try:
            if self.camera_ref is not None:
                self._update_camera_frame(self.camera_ref.get())
        except Exception:
            pass

    def _update_camera_frame(self, payload):
        if isinstance(payload, dict) and payload.get("image_b64"):
            import base64
            try:
                raw = base64.b64decode(payload["image_b64"])
                with self.lock:
                    self.camera_frame_bytes = raw
            except Exception:
                pass

    def get_camera_frame_bytes(self):
        with self.lock:
            return self.camera_frame_bytes

    def _handle_access_logs_event(self, event):
        try:
            if self.logs_ref is not None:
                added = db.upsert_access_logs_from_firebase(self.logs_ref.get())
                if added:
                    logger.info(f"Đã đồng bộ {added} lượt xe mới từ Firebase về SQLite.")
        except Exception:
            logger.exception("Không thể đồng bộ access_logs từ Firebase.")

    def _connect(self):
        has_file = bool(Config.FIREBASE_SERVICE_ACCOUNT_PATH and os.path.isfile(Config.FIREBASE_SERVICE_ACCOUNT_PATH))
        has_json = bool(Config.FIREBASE_SERVICE_ACCOUNT_JSON)
        if not has_file and not has_json:
            self.status = "needs_credentials"
            self.message = "Thiếu service account JSON"
            self._ready_event.set()
            return

        try:
            import firebase_admin
            from firebase_admin import credentials, db as firebase_db

            self.message = "Bước 1: Init Firebase SDK"
            try:
                firebase_app = firebase_admin.get_app("rcos-web")
            except ValueError:
                if has_json:
                    credential = credentials.Certificate(json.loads(Config.FIREBASE_SERVICE_ACCOUNT_JSON))
                else:
                    credential = credentials.Certificate(Config.FIREBASE_SERVICE_ACCOUNT_PATH)
                firebase_app = firebase_admin.initialize_app(
                    credential,
                    {"databaseURL": Config.FIREBASE_DATABASE_URL},
                    name="rcos-web"
                )

            self.reference = firebase_db.reference(Config.FIREBASE_LPR_PATH, app=firebase_app)
            self.telemetry_ref = firebase_db.reference(Config.FIREBASE_TELEMETRY_PATH, app=firebase_app)
            self.logs_ref = firebase_db.reference("access_logs", app=firebase_app)
            self.cmd_ref = firebase_db.reference("commands/gate", app=firebase_app)

            self.message = "Bước 2: Đọc Telemetry từ Pi"
            initial_tele = self.telemetry_ref.get()
            with self.lock:
                self.telemetry = initial_tele if isinstance(initial_tele, dict) else {}
                self._tele_fetched_at = time.time()

            # Đánh dấu connected ngay lập tức sau khi đọc được Telemetry!
            self.status = "connected"
            self.message = "Realtime listener đang hoạt động"
            self._ready_event.set()

            # Đồng bộ LPR & access_logs và bật listener (không chặn telemetry)
            try:
                self._publish(self.reference.get())
                db.upsert_access_logs_from_firebase(self.logs_ref.get())
            except Exception:
                logger.exception("Lỗi đồng bộ ban đầu LPR/access_logs.")

            try:
                self.listener = self.reference.listen(self._handle_database_event)
                self.telemetry_listener = self.telemetry_ref.listen(self._handle_telemetry_event)
                self.logs_listener = self.logs_ref.listen(self._handle_access_logs_event)
            except Exception:
                logger.exception("Lỗi SSE listener Firebase (vẫn dùng polling dự phòng).")
            logger.info("Firebase Realtime Database đã kết nối thành công.")
        except ImportError:
            self.status = "needs_dependency"
            self.message = "Chưa cài firebase-admin; cài theo requirements.txt"
            self._ready_event.set()
            logger.exception("Thiếu thư viện Firebase Admin SDK.")
        except Exception as e:
            self.status = "connection_error"
            self.message = f"Lỗi kết nối Firebase: {e}"
            self._ready_event.set()
            logger.exception("Khởi tạo Firebase Admin SDK thất bại.")

    def subscribe(self):
        client = queue.Queue(maxsize=1)
        with self.lock:
            self.clients.add(client)
            initial = {"status": self.status, "message": self.message}
            if self.latest is not None:
                initial["data"] = self.latest
            client.put_nowait(initial)
        return client

    def unsubscribe(self, client):
        with self.lock:
            self.clients.discard(client)

firebase_lpr = FirebaseLprBridge()

# ==========================================
# [4] CAMERA STREAMING KÉP (ANTI-CRASH)
# ==========================================
class CameraStream:
    def __init__(self, src=0):
        self.src = src
        self.camera = None
        self.is_running = False
        if os.getenv("ENABLE_LOCAL_CAMERA", "0") == "1":
            self.camera = cv2.VideoCapture(self.src, cv2.CAP_DSHOW if os.name == 'nt' else cv2.CAP_ANY)
            self.camera.set(cv2.CAP_PROP_FRAME_WIDTH, 640)
            self.camera.set(cv2.CAP_PROP_FRAME_HEIGHT, 480)
            success, _ = self.camera.read()
            self.is_running = success
            if not success:
                logger.warning("Không tìm thấy camera cục bộ; dùng khung hình trạng thái.")

    def _generate_dummy_frame(self):
        frame = np.zeros((480, 640, 3), dtype=np.uint8)
        frame[:] = (20, 20, 100)
        cv2.putText(frame, "CAMERA DISCONNECTED", (80, 240),
                    cv2.FONT_HERSHEY_SIMPLEX, 1.2, (0, 0, 255), 3, cv2.LINE_AA)
        cv2.putText(frame, "Waiting for signal...", (200, 280),
                    cv2.FONT_HERSHEY_SIMPLEX, 0.6, (255, 255, 255), 1)
        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        cv2.putText(frame, timestamp, (10, 30), cv2.FONT_HERSHEY_SIMPLEX, 0.6, (255, 255, 255), 2)
        return frame

    def get_frame(self):
        fb_frame = firebase_lpr.get_camera_frame_bytes()
        if fb_frame is not None:
            return fb_frame

        if self.is_running:
            success, frame = self.camera.read()
            if not success:
                self.is_running = False
                frame = self._generate_dummy_frame()
        else:
            frame = self._generate_dummy_frame()

        h, w = frame.shape[:2]
        cv2.line(frame, (w // 2, h // 2 - 20), (w // 2, h // 2 + 20), (0, 255, 0), 2)
        cv2.line(frame, (w // 2 - 20, h // 2), (w // 2 + 20, h // 2), (0, 255, 0), 2)
        cv2.putText(frame, "IMX219 AI-Vision [FPS: 30]", (10, h - 20),
                    cv2.FONT_HERSHEY_SIMPLEX, 0.5, (0, 255, 255), 1)

        ret, buffer = cv2.imencode('.jpg', frame, [cv2.IMWRITE_JPEG_QUALITY, 85])
        return buffer.tobytes()

cam_stream = CameraStream(Config.CAMERA_ID)

def generate_video_feed():
    while True:
        frame_bytes = cam_stream.get_frame()
        yield (b'--frame\r\n'
               b'Content-Type: image/jpeg\r\n\r\n' + frame_bytes + b'\r\n')
        time.sleep(0.04)

# ==========================================
# [5] RESTFUL API & ĐỊNH TUYẾN WEB
# ==========================================
def get_current_user():
    uid = session.get("user_id")
    if not uid:
        return None
    return db.get_user_by_id(uid)


def login_required(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        user = get_current_user()
        if not user:
            if request.path.startswith("/api/"):
                return jsonify({"status": "error", "message": "Chưa đăng nhập"}), 401
            return redirect(url_for("login_page"))
        return fn(*args, **kwargs)
    return wrapper


def admin_required(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        user = get_current_user()
        if not user:
            if request.path.startswith("/api/"):
                return jsonify({"status": "error", "message": "Chưa đăng nhập"}), 401
            return redirect(url_for("login_page"))
        if user["role"] != "admin":
            if request.path.startswith("/api/"):
                return jsonify({"status": "error", "message": "Chỉ Admin mới có quyền"}), 403
            return redirect(url_for("user_portal"))
        return fn(*args, **kwargs)
    return wrapper


@app.route('/login', methods=['GET', 'POST'])
def login_page():
    if request.method == 'GET':
        user = get_current_user()
        if user:
            return redirect(url_for('index') if user['role'] == 'admin' else url_for('user_portal'))
        return render_template('login.html', error=None, mode='login')

    username = (request.form.get('username') or '').strip()
    password = request.form.get('password') or ''
    user = db.authenticate_user(username, password)
    if not user:
        return render_template('login.html', error='Sai tên đăng nhập hoặc mật khẩu!', mode='login')

    session['user_id'] = user['id']
    session['role'] = user['role']
    logger.info(f"Đăng nhập thành công: {user['username']} ({user['role']})")
    return redirect(url_for('index') if user['role'] == 'admin' else url_for('user_portal'))


@app.route('/register', methods=['GET', 'POST'])
def register_page():
    if request.method == 'GET':
        return render_template('login.html', error=None, mode='register')

    username = (request.form.get('username') or '').strip()
    password = request.form.get('password') or ''
    full_name = (request.form.get('full_name') or '').strip()
    plate_number = (request.form.get('plate_number') or '').strip()
    rfid_uid = (request.form.get('rfid_uid') or '').strip()

    if len(username) < 3 or len(password) < 4:
        return render_template('login.html', error='Tên đăng nhập >= 3 ký tự và mật khẩu >= 4 ký tự.', mode='register')

    ok, res = db.create_user(username, password, full_name or username, role='user', plate_number=plate_number, rfid_uid=rfid_uid)
    if not ok:
        return render_template('login.html', error=res, mode='register')

    session['user_id'] = res
    session['role'] = 'user'
    return redirect(url_for('user_portal'))


@app.route('/logout')
def logout_page():
    session.clear()
    return redirect(url_for('login_page'))


@app.route('/')
@admin_required
def index():
    user = get_current_user()
    logger.info(f"Admin {user['username']} truy cập Giao diện quản trị Web.")
    return render_template('index.html', current_user=user)


@app.route('/portal')
@login_required
def user_portal():
    user = get_current_user()
    return render_template('user_portal.html', current_user=user)

@app.route('/video_feed')
def video_feed():
    return Response(generate_video_feed(), mimetype='multipart/x-mixed-replace; boundary=frame')

@app.route('/api/stats', methods=['GET'])
@login_required
def api_stats():
    """API: Cung cấp thống kê và trạng thái phần cứng thật từ Firebase"""
    try:
        stats = db.get_dashboard_stats()
        tele = firebase_lpr.get_telemetry()

        last_seen = tele.get("last_seen", 0)
        pi_online = (time.time() - last_seen) <= Config.PI_OFFLINE_TIMEOUT

        if pi_online:
            hw_status = {
                "barrier": tele.get("barrier", "CLOSED"),
                "cpu_temp": tele.get("cpu_temp", 0.0),
                "ram_usage": tele.get("ram_usage", 0),
                "rfid_last_uid": tele.get("rfid_last_uid", "—"),
                "sensor_detected": tele.get("sensor_detected", False),
                "ultrasonic_cm": tele.get("ultrasonic_cm"),
            }
            devs = tele.get("devices", {})
            devices = {
                "raspberry_pi": "CONNECTED",
                "rfid": devs.get("rfid", "CONNECTED"),
                "camera": devs.get("camera", "CONNECTED"),
                "sensor": devs.get("sensor", "CONNECTED"),
                "servo": devs.get("servo", "CONNECTED"),
                "ultrasonic": devs.get("ultrasonic", "CONNECTED"),
                "buzzer": devs.get("buzzer", "CONNECTED"),
            }
        else:
            hw_status = {
                "barrier": "UNKNOWN",
                "cpu_temp": 0.0,
                "ram_usage": 0,
                "rfid_last_uid": "—",
                "sensor_detected": False,
                "ultrasonic_cm": None,
            }
            devices = {
                "raspberry_pi": "DISCONNECTED",
                "rfid": "DISCONNECTED",
                "camera": "DISCONNECTED",
                "sensor": "DISCONNECTED",
                "servo": "DISCONNECTED",
                "ultrasonic": "DISCONNECTED",
                "buzzer": "DISCONNECTED",
            }

        return jsonify({
            "status": "success",
            "data": stats,
            "hardware": hw_status,
            "devices": devices
        })
    except Exception as e:
        logger.error(f"Lỗi API Stats: {e}")
        return jsonify({"status": "error", "message": str(e)}), 500

@app.route('/api/logs', methods=['GET'])
@login_required
def api_logs():
    try:
        logs = db.get_recent_logs(limit=20)
        return jsonify({"status": "success", "data": logs})
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500

@app.route('/api/firebase/status', methods=['GET'])
def api_firebase_status():
    firebase_lpr.ensure_running(wait_sec=2.5)
    return jsonify({"status": firebase_lpr.status, "message": firebase_lpr.message})

@app.route('/api/lpr/stream', methods=['GET'])
def api_lpr_stream():
    if firebase_lpr.status != "connected":
        return jsonify({"status": firebase_lpr.status, "message": firebase_lpr.message}), 503

    def generate_events():
        client = firebase_lpr.subscribe()
        try:
            while True:
                try:
                    payload = client.get(timeout=20)
                    yield "data: " + json.dumps(payload, ensure_ascii=False) + "\n\n"
                except queue.Empty:
                    yield ": keep-alive\n\n"
        except GeneratorExit:
            raise
        finally:
            firebase_lpr.unsubscribe(client)

    return Response(
        generate_events(),
        mimetype="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"}
    )


def _compute_parking_status(records):
    for rec in records:
        if str(rec.get("status", "")).upper() == "ALLOWED":
            return str(rec.get("direction", "IN")).upper() == "IN", rec
    return False, (records[0] if records else None)


@app.route('/api/vehicle/lookup', methods=['GET'])
@admin_required
def api_vehicle_lookup():
    q = (request.args.get('q') or '').strip()
    if not q:
        return jsonify({"status": "error", "message": "Vui lòng nhập biển số hoặc mã thẻ RFID"}), 400
    records = db.lookup_vehicle_records(q, limit=50)
    in_parking, latest = _compute_parking_status(records)
    return jsonify({
        "status": "success",
        "query": q,
        "in_parking": in_parking,
        "latest": latest,
        "history": records,
    })


@app.route('/api/user/my-vehicles', methods=['GET'])
@login_required
def api_user_my_vehicles():
    user = get_current_user()
    my_plate = (user.get("plate_number") or "").strip().upper()
    my_rfid = (user.get("rfid_uid") or "").strip().upper()
    records = []
    seen = set()
    for term in (my_plate, my_rfid):
        if term:
            for rec in db.lookup_vehicle_records(term, limit=50):
                rec_plate = (rec.get("plate") or "").strip().upper()
                rec_rfid = (rec.get("rfid_uid") or "").strip().upper()
                if (my_plate and rec_plate == my_plate) or (my_rfid and rec_rfid == my_rfid):
                    key = (rec.get("source"), rec.get("id"))
                    if key not in seen:
                        seen.add(key)
                        records.append(rec)
    records.sort(key=lambda x: str(x.get("action_time") or ""), reverse=True)
    in_parking, latest = _compute_parking_status(records)
    return jsonify({
        "status": "success",
        "user": user,
        "in_parking": in_parking,
        "latest": latest,
        "history": records,
    })


@app.route('/api/requests', methods=['GET', 'POST'])
@login_required
def api_requests():
    user = get_current_user()
    if request.method == 'GET':
        reqs = db.list_requests(None if user['role'] == 'admin' else user['id'])
        return jsonify({"status": "success", "data": reqs})

    data = request.get_json(silent=True) or {}
    req_type = (data.get("request_type") or "REGISTER_VEHICLE").strip()
    plate_number = (data.get("plate_number") or "").strip()
    rfid_uid = (data.get("rfid_uid") or "").strip()
    note = (data.get("note") or "").strip()
    if not note and not plate_number and not rfid_uid:
        return jsonify({"status": "error", "message": "Vui lòng nhập biển số, mã thẻ hoặc nội dung yêu cầu"}), 400
    rid = db.create_request(user['id'], user['username'], req_type, plate_number, rfid_uid, note)
    return jsonify({"status": "success", "id": rid, "message": "Đã gửi yêu cầu thành công!"})


@app.route('/api/admin/requests/<int:req_id>/decision', methods=['POST'])
@admin_required
def api_admin_decide_request(req_id):
    data = request.get_json(silent=True) or {}
    status = (data.get("status") or "").strip().upper()
    admin_note = (data.get("admin_note") or "").strip()
    ok, msg = db.decide_request(req_id, status, admin_note)
    if not ok:
        return jsonify({"status": "error", "message": msg}), 400
    return jsonify({"status": "success", "message": msg})


@app.route('/api/admin/users', methods=['GET', 'POST'])
@admin_required
def api_admin_users():
    if request.method == 'GET':
        return jsonify({"status": "success", "data": db.list_users()})
    data = request.get_json(silent=True) or {}
    username = (data.get("username") or "").strip()
    password = data.get("password") or ""
    full_name = (data.get("full_name") or username).strip()
    role = (data.get("role") or "user").strip()
    plate_number = (data.get("plate_number") or "").strip()
    rfid_uid = (data.get("rfid_uid") or "").strip()
    if len(username) < 3 or len(password) < 4:
        return jsonify({"status": "error", "message": "Username >= 3 ký tự, password >= 4 ký tự"}), 400
    ok, res = db.create_user(username, password, full_name, role, plate_number, rfid_uid)
    if not ok:
        return jsonify({"status": "error", "message": res}), 400
    return jsonify({"status": "success", "id": res})


@app.route('/api/admin/users/<int:user_id>', methods=['DELETE'])
@admin_required
def api_admin_delete_user(user_id):
    current = get_current_user()
    if current["id"] == user_id:
        return jsonify({"status": "error", "message": "Không thể tự xóa tài khoản đang đăng nhập"}), 400
    db.delete_user(user_id)
    return jsonify({"status": "success"})


@app.route('/api/admin/logs/search', methods=['GET'])
@admin_required
def api_admin_search_logs():
    q = (request.args.get("q") or "").strip()
    limit = min(int(request.args.get("limit", 100)), 500)
    records = db.lookup_vehicle_records(q, limit=limit)
    return jsonify({"status": "success", "data": records})


@app.route('/api/admin/logs/clear', methods=['POST'])
@admin_required
def api_admin_clear_logs():
    db.clear_all_logs()
    try:
        firebase_lpr.ensure_running()
        if firebase_lpr.logs_ref is not None:
            firebase_lpr.logs_ref.delete()
        if firebase_lpr.reference is not None:
            firebase_lpr.reference.delete()
        if getattr(firebase_lpr, "cmd_ref", None) is not None:
            firebase_lpr.cmd_ref.set({"id": int(time.time() * 1000), "gate": "ALL", "action": "CLEAR", "by": session.get("username", "admin")})
    except Exception as e:
        logger.warning(f"Lỗi xóa Firebase logs: {e}")
    return jsonify({"status": "success", "message": "Đã xóa sạch lịch sử SQLite, Firebase & gửi lệnh xóa xuống Pi!"})


@app.route('/api/admin/gate', methods=['POST'])
@admin_required
def api_admin_gate_control():
    data = request.get_json(silent=True) or {}
    gate = str(data.get("gate", "")).strip().upper()
    action = str(data.get("action", "")).strip().upper()
    if gate not in ("VAO", "RA") or action not in ("OPEN", "CLOSE"):
        return jsonify({"status": "error", "message": "Tham số không hợp lệ (gate: VAO/RA, action: OPEN/CLOSE)."}), 400
    firebase_lpr.ensure_running()
    cmd_ref = getattr(firebase_lpr, "cmd_ref", None)
    if cmd_ref is None:
        return jsonify({"status": "error", "message": "Firebase chưa sẵn sàng để gửi lệnh xuống Pi."}), 503
    payload = {"id": int(time.time() * 1000), "gate": gate, "action": action, "by": session.get("username", "admin")}
    cmd_ref.set(payload)
    return jsonify({"status": "success", "message": f"Đã gửi lệnh {'MỞ' if action == 'OPEN' else 'ĐÓNG'} cổng {gate} xuống Raspberry Pi!", "data": payload})


@app.route('/api/admin/logs/export.csv', methods=['GET'])
@admin_required
def api_admin_export_csv():
    q = (request.args.get("q") or "").strip()
    records = db.lookup_vehicle_records(q, limit=500)
    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow(["ID", "Plate", "RFID_UID", "Direction", "Status", "Confidence", "Vehicle_Type", "Action_Time", "Source"])
    for r in records:
        writer.writerow([
            r.get("id", ""),
            r.get("plate", ""),
            r.get("rfid_uid", ""),
            r.get("direction", ""),
            r.get("status", ""),
            r.get("confidence", ""),
            r.get("vehicle_type", ""),
            r.get("action_time", ""),
            r.get("source", ""),
        ])
    return Response(
        "\ufeff" + output.getvalue(),
        mimetype="text/csv; charset=utf-8",
        headers={"Content-Disposition": "attachment; filename=rcos_parking_logs.csv"}
    )

# ==========================================
# [6] KHỞI ĐỘNG HỆ THỐNG
# ==========================================
if __name__ == "__main__":
    print("\n" + "=" * 60)
    print("   🚀 RCOS SYSTEM ENTERPRISE SERVER IS STARTING...")
    print("   Tác giả: RCOS Team")
    print(f"   Trạng thái Camera: {'OK' if cam_stream.is_running else 'MẤT KẾT NỐI (Dùng Fallback)'}")
    print("=" * 60 + "\n")

    app.run(
        host=Config.HOST,
        port=Config.PORT,
        debug=Config.DEBUG_MODE,
        use_reloader=Config.USE_RELOADER,
        threaded=True
    )