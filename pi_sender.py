import time
import sqlite3
import psutil
import firebase_admin
from firebase_admin import credentials, db

# ==========================================
# CẤU HÌNH
# ==========================================
import os
CRED_PATH = os.getenv("FIREBASE_SERVICE_ACCOUNT_PATH", "rcos-firebase-admin.json")
DB_URL = os.getenv("FIREBASE_DATABASE_URL", "https://rcos-2b5e6-default-rtdb.asia-southeast1.firebasedatabase.app")
SQLITE_PATH = os.getenv("SQLITE_PATH", "rcos_enterprise.db")

cred = credentials.Certificate(CRED_PATH)
firebase_admin.initialize_app(cred, {"databaseURL": DB_URL})

telemetry_ref = db.reference("telemetry")
logs_ref = db.reference("access_logs")
lpr_latest_ref = db.reference("lpr/latest")

last_synced_id = 0  # Lưu ID dòng cuối cùng đã đẩy lên Firebase


def get_cpu_temp():
    try:
        with open("/sys/class/thermal/thermal_zone0/temp", "r") as f:
            return round(int(f.read()) / 1000.0, 1)
    except Exception:
        return 0.0


def sync_sqlite_to_firebase():
    """Đọc các dòng mới trong SQLite và đẩy lên node access_logs trên Firebase"""
    global last_synced_id
    try:
        conn = sqlite3.connect(SQLITE_PATH)
        conn.row_factory = sqlite3.Row
        c = conn.cursor()
        c.execute(
            "SELECT id, plate, status, confidence, vehicle_type, action_time "
            "FROM access_logs WHERE id > ? ORDER BY id ASC",
            (last_synced_id,)
        )
        rows = c.fetchall()
        conn.close()

        for row in rows:
            record = dict(row)
            # Đẩy từng dòng lên node access_logs/<id>
            logs_ref.child(str(record["id"])).set(record)
            last_synced_id = record["id"]

            # Cập nhật luôn biển số mới nhất vào lpr/latest
            lpr_latest_ref.set({
                "plate": record["plate"],
                "confidence": record["confidence"],
                "timestamp": record["action_time"]
            })
            print(f"  -> Đã đồng bộ SQLite ID={record['id']} | Biển số: {record['plate']}")
    except Exception as e:
        print("Lỗi đọc/đồng bộ SQLite:", e)


print("🚀 Đang đồng bộ SQLite & Telemetry từ Raspberry Pi lên Firebase...")

while True:
    try:
        # 1. Đẩy trạng thái phần cứng
        payload = {
            "last_seen": int(time.time()),
            "cpu_temp": get_cpu_temp(),
            "ram_usage": int(psutil.virtual_memory().percent),
            "barrier": "CLOSED",
            "rfid_last_uid": "CHƯA QUẸT",
            "sensor_detected": False,
            "devices": {
                "raspberry_pi": "CONNECTED",
                "rfid": "CONNECTED",
                "camera": "CONNECTED",
                "sensor": "CONNECTED"
            }
        }
        telemetry_ref.set(payload)

        # 2. Đồng bộ dữ liệu mới từ SQLite lên Firebase
        sync_sqlite_to_firebase()

    except Exception as e:
        print("Lỗi gửi Firebase:", e)

    time.sleep(3)