# RCOS Smart Parking

## Firebase Realtime Database (LPR)

The Flask server uses the Firebase Admin SDK to listen to the LPR node and forwards new values to the web page over Server-Sent Events. The Admin credential stays on the server and is never sent to the browser.

Install the server dependency:

```powershell
pip install -r requirements.txt
```

Create a Firebase service account key in Firebase Console (Project settings → Service accounts). Keep the JSON file outside this repository, then configure the path and database node before starting the server:

```powershell
$env:FIREBASE_SERVICE_ACCOUNT_PATH = "C:\secrets\rcos-firebase-admin.json"
$env:FIREBASE_DATABASE_URL = "https://rcos-2b5e6-default-rtdb.asia-southeast1.firebasedatabase.app"
$env:FIREBASE_LPR_PATH = "lpr/latest"
python app.py
```

`FIREBASE_LPR_PATH` defaults to `lpr/latest`. The expected value there is an object such as:

```json
{"plate":"51A-123.45","confidence":98,"timestamp":"2026-12-13T10:30:00+07:00"}
```

A service account is a privileged server credential: do not commit the JSON file, send it in chat, or expose it to browser code. Keep it outside the repository and restrict access to the machine account running Flask. Common service account filenames are ignored by `.gitignore` as an extra safeguard.
