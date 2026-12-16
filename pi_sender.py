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
SQLITE_PATH = os.getenv(
    "SQLITE_PATH",
    "database/parking.db" if os.path.exists("database/parking.db") else "rcos_enterprise.db"
)
STATE_FILE = ".pi_sender_state.json"

cred = credentials.Certificate(CRED_PATH)
firebase_admin.initialize_app(cred, {"databaseURL": DB_URL})

telemetry_ref = db.reference("telemetry")
logs_ref = db.reference("access_logs")
lpr_latest_ref = db.reference("lpr/latest")


def _load_sync_state():
    try:
        import json
        with open(STATE_FILE, "r") as f:
            return json.load(f)
    except Exception:
        return {"gate_id": 0, "vehicle_id": 0, "access_id": 0}


def _save_sync_state(state):
    try:
        import json
        with open(STATE_FILE, "w") as f:
            json.dump(state, f)
    except Exception:
        pass


sync_state = _load_sync_state()


def get_cpu_temp():
    try:
        with open("/sys/class/thermal/thermal_zone0/temp", "r") as f:
            return round(int(f.read()) / 1000.0, 1)
    except Exception:
        return 0.0


def sync_sqlite_to_firebase():
    """Đọc các dòng mới trong SQLite (gate_logs, vehicle_logs, access_logs) và đẩy lên Firebase"""
    global sync_state
    try:
        conn = sqlite3.connect(SQLITE_PATH)
        conn.row_factory = sqlite3.Row
        c = conn.cursor()

        c.execute("SELECT name FROM sqlite_master WHERE type='table'")
        tables = {r[0] for r in c.fetchall()}

        pushed = []
        if "gate_logs" in tables:
            c.execute(
                "SELECT id, plate_number, rfid_uid, direction, status, confidence, created_at "
                "FROM gate_logs WHERE id > ? ORDER BY id ASC",
                (sync_state.get("gate_id", 0),)
            )
            for row in c.fetchall():
                rec = {
                    "id": row["id"],
                    "firebase_key": f"gate_{row['id']}",
                    "plate": row["plate_number"],
                    "rfid_uid": row["rfid_uid"],
                    "direction": row["direction"],
                    "status": row["status"],
                    "confidence": round(float(row["confidence"] or 0.0), 1),
                    "vehicle_type": "CAR",
                    "action_time": row["created_at"],
                }
                pushed.append(("gate_id", row["id"], rec))

        if "vehicle_logs" in tables:
            c.execute(
                "SELECT id, plate_number, vehicle_type, direction, timestamp, confidence "
                "FROM vehicle_logs WHERE id > ? ORDER BY id ASC",
                (sync_state.get("vehicle_id", 0),)
            )
            for row in c.fetchall():
                rec = {
                    "id": row["id"],
                    "firebase_key": f"veh_{row['id']}",
                    "plate": row["plate_number"],
                    "rfid_uid": "",
                    "status": "ALLOWED",
                    "confidence": round(float(row["confidence"] or 0.0), 1),
                    "vehicle_type": (row["vehicle_type"] or "VEHICLE").upper(),
                    "action_time": row["timestamp"],
                    "direction": row["direction"],
                }
                pushed.append(("vehicle_id", row["id"], rec))

        if "access_logs" in tables and "gate_logs" not in tables and "vehicle_logs" not in tables:
            c.execute(
                "SELECT id, plate, status, confidence, vehicle_type, action_time "
                "FROM access_logs WHERE id > ? ORDER BY id ASC",
                (sync_state.get("access_id", 0),)
            )
            for row in c.fetchall():
                rec = dict(row)
                rec["firebase_key"] = f"acc_{row['id']}"
                pushed.append(("access_id", row["id"], rec))

        conn.close()

        for state_key, row_id, record in pushed:
            logs_ref.child(record["firebase_key"]).set(record)
            sync_state[state_key] = row_id
            _save_sync_state(sync_state)

            lpr_latest_ref.set({
                "plate": record["plate"],
                "confidence": record["confidence"],
                "timestamp": record["action_time"],
                "rfid_uid": record.get("rfid_uid", ""),
            })
            print(f"  -> Đã đồng bộ [{record['firebase_key']}] | Biển số: {record['plate']}")
    except Exception as e:
        print("Lỗi đọc/đồng bộ SQLite:", e)


HW_STATE_FILE = ".hw_state.json"
CAM_SNAP_FILE = os.getenv("CAM_SNAP_FILE", "data/snapshots/latest_cam.jpg")
camera_ref = db.reference("camera/latest_frame")
_last_cam_mtime = 0.0


def _read_hw_state():
    try:
        import json
        with open(HW_STATE_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
            if isinstance(data, dict):
                return data
    except Exception:
        pass
    return {}


def _push_camera_snapshot():
    global _last_cam_mtime
    try:
        if not os.path.isfile(CAM_SNAP_FILE):
            return
        mtime = os.path.getmtime(CAM_SNAP_FILE)
        if mtime <= _last_cam_mtime:
            return
        import base64
        with open(CAM_SNAP_FILE, "rb") as f:
            b64 = base64.b64encode(f.read()).decode("ascii")
        camera_ref.set({"image_b64": b64, "ts": int(mtime)})
        _last_cam_mtime = mtime
    except Exception:
        pass


print("🚀 Đang đồng bộ SQLite, Camera & Telemetry từ Raspberry Pi lên Firebase...")

while True:
    try:
        hw = _read_hw_state()
        devs = hw.get("devices") if isinstance(hw.get("devices"), dict) else {}
        # 1. Đẩy trạng thái phần cứng thật từ .hw_state.json
        payload = {
            "last_seen": int(time.time()),
            "cpu_temp": get_cpu_temp(),
            "ram_usage": int(psutil.virtual_memory().percent),
            "barrier": hw.get("barrier", "CLOSED"),
            "rfid_last_uid": hw.get("rfid_last_uid", "CHƯA QUẸT"),
            "sensor_detected": bool(hw.get("sensor_detected", False)),
            "ultrasonic_cm": hw.get("ultrasonic_cm"),
            "devices": {
                "raspberry_pi": devs.get("raspberry_pi", "CONNECTED"),
                "rfid": devs.get("rfid", "CONNECTED"),
                "camera": devs.get("camera", "CONNECTED"),
                "sensor": devs.get("sensor", "CONNECTED"),
                "servo": devs.get("servo", "CONNECTED"),
                "ultrasonic": devs.get("ultrasonic", "CONNECTED"),
                "buzzer": devs.get("buzzer", "CONNECTED"),
            },
        }
        telemetry_ref.set(payload)

        # 2. Đồng bộ dữ liệu mới từ SQLite lên Firebase
        sync_sqlite_to_firebase()

        # 3. Đẩy khung hình camera mới nhất lên màn hình giám sát Web
        _push_camera_snapshot()

    except Exception as e:
        print("Lỗi gửi Firebase:", e)

    time.sleep(2)