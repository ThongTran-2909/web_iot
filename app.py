"""
=============================================================================
RCOS SMART PARKING SYSTEM - CLOUD-SYNCED CORE BACKEND
=============================================================================
Version: 3.2.0 (100% Firebase Realtime Database Edition)
=============================================================================
"""

import os
import sys
import time
import json
import queue
import logging
import threading
from datetime import datetime
import cv2
import numpy as np
from flask import Flask, render_template, Response, jsonify

# ==========================================
# [1] CẤU HÌNH HỆ THỐNG
# ==========================================
class Config:
    VERSION = "3.2.0"
    CAMERA_ID = 0
    HOST = '0.0.0.0'
    PORT = 5000
    DEBUG_MODE = False
    USE_RELOADER = False
    LOG_FILE = "rcos_system.log"
    FIREBASE_DATABASE_URL = os.getenv(
        "FIREBASE_DATABASE_URL",
        "https://rcos-2b5e6-default-rtdb.asia-southeast1.firebasedatabase.app"
    )
    FIREBASE_SERVICE_ACCOUNT_PATH = os.getenv("FIREBASE_SERVICE_ACCOUNT_PATH", "")
    FIREBASE_LPR_PATH = os.getenv("FIREBASE_LPR_PATH", "lpr/latest")
    FIREBASE_TELEMETRY_PATH = os.getenv("FIREBASE_TELEMETRY_PATH", "telemetry")
    FIREBASE_LOGS_PATH = os.getenv("FIREBASE_LOGS_PATH", "access_logs")
    PI_OFFLINE_TIMEOUT = 15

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

# ==========================================
# [2] CẦU NỐI FIREBASE REALTIME DATABASE
# ==========================================
class FirebaseBridge:
    """Đọc dữ liệu trực tiếp từ Firebase Realtime Database (tương thích Gunicorn/Render)."""
    def __init__(self):
        self.lock = threading.Lock()
        self.clients = set()
        self.lpr_ref = None
        self.telemetry_ref = None
        self.logs_ref = None
        self.latest_lpr = None
        self.status = "starting"
        self.message = "Đang khởi tạo Firebase"
        self._connect()  # Chạy trực tiếp, không đẩy sang thread phụ gây treo trên Gunicorn

    def _parse_logs(self, raw_data):
        if isinstance(raw_data, dict):
            items = [v for v in raw_data.values() if isinstance(v, dict)]
        elif isinstance(raw_data, list):
            items = [v for v in raw_data if isinstance(v, dict)]
        else:
            items = []
        return sorted(items, key=lambda x: x.get("id", 0), reverse=True)

    def _connect(self):
        if not Config.FIREBASE_SERVICE_ACCOUNT_PATH:
            self.status = "needs_credentials"
            self.message = "Thiếu biến FIREBASE_SERVICE_ACCOUNT_PATH"
            return
        if not os.path.isfile(Config.FIREBASE_SERVICE_ACCOUNT_PATH):
            self.status = "needs_credentials"
            self.message = f"Không tìm thấy file: {Config.FIREBASE_SERVICE_ACCOUNT_PATH}"
            return

        try:
            import firebase_admin
            from firebase_admin import credentials, db as firebase_db

            try:
                firebase_app = firebase_admin.get_app("rcos-web")
            except ValueError:
                credential = credentials.Certificate(Config.FIREBASE_SERVICE_ACCOUNT_PATH)
                firebase_app = firebase_admin.initialize_app(
                    credential,
                    {"databaseURL": Config.FIREBASE_DATABASE_URL},
                    name="rcos-web"
                )

            self.lpr_ref = firebase_db.reference(Config.FIREBASE_LPR_PATH, app=firebase_app)
            self.telemetry_ref = firebase_db.reference(Config.FIREBASE_TELEMETRY_PATH, app=firebase_app)
            self.logs_ref = firebase_db.reference(Config.FIREBASE_LOGS_PATH, app=firebase_app)

            self.status = "connected"
            self.message = "Đã kết nối Firebase Realtime DB"
            logger.info("Đã kết nối Firebase thành công.")
        except Exception as e:
            self.status = "connection_error"
            self.message = f"Lỗi kết nối Firebase: {e}"
            logger.exception("Khởi tạo Firebase Admin SDK thất bại.")

    def get_telemetry(self):
        if self.status != "connected" or not self.telemetry_ref:
            return {}
        try:
            data = self.telemetry_ref.get()
            return data if isinstance(data, dict) else {}
        except Exception:
            logger.exception("Lỗi đọc telemetry từ Firebase.")
            return {}

    def get_access_logs(self, limit=30):
        if self.status != "connected" or not self.logs_ref:
            return []
        try:
            raw = self.logs_ref.get()
            return self._parse_logs(raw)[:limit]
        except Exception:
            logger.exception("Lỗi đọc access_logs từ Firebase.")
            return []

    def get_stats(self):
        today = datetime.now().strftime('%Y-%m-%d')
        logs = self.get_access_logs(limit=200)
        today_logs = [r for r in logs if str(r.get("action_time", "")).startswith(today)]
        return {
            "total": len(today_logs),
            "allowed": sum(1 for r in today_logs if r.get("status") == "ALLOWED"),
            "denied": sum(1 for r in today_logs if r.get("status") == "DENIED"),
            "hourly": {}
        }

    def subscribe(self):
        client = queue.Queue(maxsize=1)
        with self.lock:
            self.clients.add(client)
            latest = self.lpr_ref.get() if (self.status == "connected" and self.lpr_ref) else None
            initial = {"status": self.status, "message": self.message}
            if latest is not None:
                initial["data"] = latest
            client.put_nowait(initial)
        return client

    def unsubscribe(self, client):
        with self.lock:
            self.clients.discard(client)

firebase_bridge = FirebaseBridge()

# ==========================================
# [3] CAMERA STREAMING (FALLBACK AN TOÀN)
# ==========================================
class CameraStream:
    def __init__(self, src=0):
        self.src = src
        self.camera = cv2.VideoCapture(self.src, cv2.CAP_DSHOW if os.name == 'nt' else cv2.CAP_ANY)
        self.camera.set(cv2.CAP_PROP_FRAME_WIDTH, 640)
        self.camera.set(cv2.CAP_PROP_FRAME_HEIGHT, 480)

        success, _ = self.camera.read()
        self.is_running = success
        if not success:
            logger.warning("Không tìm thấy Camera cục bộ trên máy Web -> dùng khung hình chờ.")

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
# [4] RESTFUL API & ĐỊNH TUYẾN WEB
# ==========================================
@app.route('/')
def index():
    return render_template('index.html')

@app.route('/video_feed')
def video_feed():
    return Response(generate_video_feed(), mimetype='multipart/x-mixed-replace; boundary=frame')

@app.route('/api/stats', methods=['GET'])
def api_stats():
    try:
        stats = firebase_bridge.get_stats()
        tele = firebase_bridge.get_telemetry()

        last_seen = tele.get("last_seen", 0)
        pi_online = (time.time() - last_seen) <= Config.PI_OFFLINE_TIMEOUT

        if pi_online:
            hw_status = {
                "barrier": tele.get("barrier", "CLOSED"),
                "cpu_temp": tele.get("cpu_temp", 0.0),
                "ram_usage": tele.get("ram_usage", 0),
                "rfid_last_uid": tele.get("rfid_last_uid", "—"),
                "sensor_detected": tele.get("sensor_detected", False)
            }
            devs = tele.get("devices", {})
            devices = {
                "raspberry_pi": "CONNECTED",
                "rfid": devs.get("rfid", "DISCONNECTED"),
                "camera": devs.get("camera", "CONNECTED" if cam_stream.is_running else "DISCONNECTED"),
                "sensor": devs.get("sensor", "DISCONNECTED")
            }
        else:
            hw_status = {
                "barrier": "UNKNOWN",
                "cpu_temp": 0.0,
                "ram_usage": 0,
                "rfid_last_uid": "—",
                "sensor_detected": False
            }
            devices = {
                "raspberry_pi": "DISCONNECTED",
                "rfid": "DISCONNECTED",
                "camera": "CONNECTED" if cam_stream.is_running else "DISCONNECTED",
                "sensor": "DISCONNECTED"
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
def api_logs():
    try:
        logs = firebase_bridge.get_access_logs(limit=30)
        return jsonify({"status": "success", "data": logs})
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500

@app.route('/api/firebase/status', methods=['GET'])
def api_firebase_status():
    return jsonify({"status": firebase_bridge.status, "message": firebase_bridge.message})

@app.route('/api/lpr/stream', methods=['GET'])
def api_lpr_stream():
    if firebase_bridge.status != "connected":
        return jsonify({"status": firebase_bridge.status, "message": firebase_bridge.message}), 503

    def generate_events():
        client = firebase_bridge.subscribe()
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
            firebase_bridge.unsubscribe(client)

    return Response(
        generate_events(),
        mimetype="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"}
    )

# ==========================================
# [5] KHỞI ĐỘNG HỆ THỐNG
# ==========================================
if __name__ == "__main__":
    print("\n" + "=" * 60)
    print("   🚀 RCOS SYSTEM ENTERPRISE SERVER (FIREBASE CLOUD MODE)")
    print("=" * 60 + "\n")

    app.run(
        host=Config.HOST,
        port=Config.PORT,
        debug=Config.DEBUG_MODE,
        use_reloader=Config.USE_RELOADER,
        threaded=True
    )