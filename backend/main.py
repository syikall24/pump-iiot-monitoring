"""
Backend Simulated IIoT Pump Monitoring
MQTT subscriber -> SQLite -> rules engine -> alarm/event log -> REST API

Jalankan:
  uvicorn main:app --host 0.0.0.0 --port 8000

Konfigurasi opsional via environment variable:
  MQTT_BROKER (localhost), MQTT_PORT (1883), DB_PATH (pump.db)
"""

import asyncio
import json
import os
import sqlite3
import threading
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

import paho.mqtt.client as mqtt
from fastapi import Body, FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles

# ----------------------------------------------------------------- konfigurasi
MQTT_BROKER = os.getenv("MQTT_BROKER", "localhost")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
DB_PATH = os.getenv("DB_PATH", "pump.db")

TELEMETRY_TOPIC = "plant/+/telemetry"
STATUS_TOPIC = "plant/+/status"

STALE_AFTER_S = 5      # AC3
OFFLINE_AFTER_S = 15   # AC3

# Threshold rules (awal, perlu dijustifikasi di laporan: ISO 10816, datasheet)
R1_TEMP = (70.0, 85.0)          # warning, critical (C)
R2_VIB = (4.5, 7.1)             # warning, critical (mm/s)
R4_PRESS = (2.0, 1.0)           # warning jika < 2.0, critical jika < 1.0 (bar)
NOMINAL_FLOW = 35.0             # m3/h (sama dengan simulator)
R3_FLOW_WARN = 0.20 * NOMINAL_FLOW
R3_FLOW_CRIT = 0.05 * NOMINAL_FLOW
R3_PRESS_MAX = 2.0              # bar
RUNNING_CURRENT_A = 1.0         # arus di atas ini dianggap pompa running

SEV_NAME = {0: "NORMAL", 1: "WARNING", 2: "CRITICAL"}
PARAMS = ["temperature_c", "vibration_mm_s", "pressure_bar", "flow_m3h", "current_a"]

# -------------------------------------------------------------------- database
LOCK = threading.RLock()
db = sqlite3.connect(DB_PATH, check_same_thread=False)
db.row_factory = sqlite3.Row
db.execute("PRAGMA journal_mode=WAL")

db.executescript(
    """
CREATE TABLE IF NOT EXISTS telemetry (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    device_id TEXT NOT NULL,
    ts TEXT NOT NULL,
    received_at REAL NOT NULL,
    latency_ms REAL,
    scenario TEXT,
    temperature_c REAL, vibration_mm_s REAL, pressure_bar REAL,
    flow_m3h REAL, current_a REAL
);
CREATE INDEX IF NOT EXISTS idx_tel_dev_time ON telemetry(device_id, received_at);

CREATE TABLE IF NOT EXISTS devices (
    device_id TEXT PRIMARY KEY,
    source TEXT,
    scenario TEXT,
    last_seen REAL,
    last_seen_iso TEXT,
    conn_status TEXT,
    health_status TEXT
);

CREATE TABLE IF NOT EXISTS alarms (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    device_id TEXT NOT NULL,
    rule TEXT NOT NULL,
    severity INTEGER NOT NULL,
    severity_name TEXT NOT NULL,
    message TEXT,
    status TEXT NOT NULL,          -- ACTIVE | ACKED | CLEARED
    raised_at TEXT NOT NULL,
    acked_at TEXT,
    acked_by TEXT,
    cleared_at TEXT
);

CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts TEXT NOT NULL,
    device_id TEXT,
    type TEXT NOT NULL,
    severity TEXT,
    message TEXT
);
"""
)
db.commit()


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def query(sql, args=()):
    with LOCK:
        return [dict(r) for r in db.execute(sql, args).fetchall()]


def log_event(etype, device_id, message, severity=None):
    """Catat ke event log. Commit dilakukan oleh pemanggil."""
    db.execute(
        "INSERT INTO events (ts, device_id, type, severity, message) VALUES (?,?,?,?,?)",
        (now_iso(), device_id, etype, severity, message),
    )


# ---------------------------------------------------------------- rules engine
def evaluate(v: dict) -> dict:
    """Kembalikan {rule: (severity, pesan)} untuk R1-R4."""
    res = {}

    t = v["temperature_c"]
    if t > R1_TEMP[1]:
        res["R1_OVERHEATING"] = (2, f"Suhu bearing {t:.1f} C > {R1_TEMP[1]} C")
    elif t > R1_TEMP[0]:
        res["R1_OVERHEATING"] = (1, f"Suhu bearing {t:.1f} C > {R1_TEMP[0]} C")
    else:
        res["R1_OVERHEATING"] = (0, "")

    g = v["vibration_mm_s"]
    if g > R2_VIB[1]:
        res["R2_VIBRATION"] = (2, f"Getaran {g:.2f} mm/s > {R2_VIB[1]} mm/s")
    elif g > R2_VIB[0]:
        res["R2_VIBRATION"] = (1, f"Getaran {g:.2f} mm/s > {R2_VIB[0]} mm/s")
    else:
        res["R2_VIBRATION"] = (0, "")

    p, f, i = v["pressure_bar"], v["flow_m3h"], v["current_a"]
    running = i > RUNNING_CURRENT_A
    if running and p < R3_PRESS_MAX and f < R3_FLOW_CRIT:
        res["R3_DRY_RUN"] = (2, f"Dry-run: flow {f:.1f} m3/h < 5% nominal, tekanan {p:.2f} bar")
    elif running and p < R3_PRESS_MAX and f < R3_FLOW_WARN:
        res["R3_DRY_RUN"] = (1, f"Dry-run: flow {f:.1f} m3/h < 20% nominal, tekanan {p:.2f} bar")
    else:
        res["R3_DRY_RUN"] = (0, "")

    if p < R4_PRESS[1]:
        res["R4_LOW_PRESSURE"] = (2, f"Tekanan {p:.2f} bar < {R4_PRESS[1]} bar")
    elif p < R4_PRESS[0]:
        res["R4_LOW_PRESSURE"] = (1, f"Tekanan {p:.2f} bar < {R4_PRESS[0]} bar")
    else:
        res["R4_LOW_PRESSURE"] = (0, "")

    return res


def sync_alarms(device_id: str, results: dict):
    """Buat/eskalasi/clear alarm hanya saat kondisi berubah (tanpa duplikat)."""
    for rule, (sev, msg) in results.items():
        row = db.execute(
            "SELECT id, severity FROM alarms WHERE device_id=? AND rule=? "
            "AND status IN ('ACTIVE','ACKED')",
            (device_id, rule),
        ).fetchone()

        if sev > 0:
            if row is None:
                db.execute(
                    "INSERT INTO alarms (device_id, rule, severity, severity_name, message, "
                    "status, raised_at) VALUES (?,?,?,?,?,?,?)",
                    (device_id, rule, sev, SEV_NAME[sev], msg, "ACTIVE", now_iso()),
                )
                log_event("ALARM_RAISED", device_id, f"{rule}: {msg}", SEV_NAME[sev])
            elif sev > row["severity"]:
                db.execute(
                    "UPDATE alarms SET severity=?, severity_name=?, message=?, status='ACTIVE', "
                    "acked_at=NULL, acked_by=NULL WHERE id=?",
                    (sev, SEV_NAME[sev], msg, row["id"]),
                )
                log_event("ALARM_ESCALATED", device_id, f"{rule}: {msg}", SEV_NAME[sev])
            elif sev < row["severity"]:
                db.execute(
                    "UPDATE alarms SET severity=?, severity_name=?, message=? WHERE id=?",
                    (sev, SEV_NAME[sev], msg, row["id"]),
                )
                log_event("ALARM_DOWNGRADED", device_id, f"{rule}: {msg}", SEV_NAME[sev])
        elif row is not None:
            db.execute(
                "UPDATE alarms SET status='CLEARED', cleared_at=? WHERE id=?",
                (now_iso(), row["id"]),
            )
            log_event("ALARM_CLEARED", device_id, f"{rule}: kondisi kembali normal")


# ----------------------------------------------------------------- ingest MQTT
def ingest(raw: bytes):
    """Validasi, simpan, jalankan rules. Dipanggil dari thread MQTT."""
    try:
        data = json.loads(raw)
        device_id = str(data["device_id"])
        ts = str(data["timestamp"])
        vals = {k: float(data["values"][k]) for k in PARAMS}
    except (ValueError, KeyError, TypeError) as e:
        print(f"[WARN] payload tidak valid ({e}): {raw[:120]!r}", flush=True)
        return

    now = time.time()
    try:
        latency_ms = (now - datetime.fromisoformat(ts).timestamp()) * 1000.0
    except ValueError:
        latency_ms = None

    scenario = data.get("scenario")
    source = data.get("source", "UNKNOWN")

    with LOCK:
        prev = db.execute("SELECT * FROM devices WHERE device_id=?", (device_id,)).fetchone()

        db.execute(
            "INSERT INTO telemetry (device_id, ts, received_at, latency_ms, scenario, "
            "temperature_c, vibration_mm_s, pressure_bar, flow_m3h, current_a) "
            "VALUES (?,?,?,?,?,?,?,?,?,?)",
            (device_id, ts, now, latency_ms, scenario, *[vals[k] for k in PARAMS]),
        )

        if prev is None:
            log_event("DEVICE_ONLINE", device_id, "Perangkat pertama kali terdeteksi")
        elif prev["conn_status"] in ("STALE", "OFFLINE"):
            log_event("RECONNECTED", device_id,
                      f"Data diterima kembali (sebelumnya {prev['conn_status']})")

        results = evaluate(vals)
        sync_alarms(device_id, results)
        health = SEV_NAME[max(s for s, _ in results.values())]

        if prev is not None and prev["health_status"] != health:
            log_event("STATUS_CHANGE", device_id,
                      f"{prev['health_status']} -> {health}", health)

        db.execute(
            "INSERT INTO devices (device_id, source, scenario, last_seen, last_seen_iso, "
            "conn_status, health_status) VALUES (?,?,?,?,?,'ONLINE',?) "
            "ON CONFLICT(device_id) DO UPDATE SET source=excluded.source, "
            "scenario=excluded.scenario, last_seen=excluded.last_seen, "
            "last_seen_iso=excluded.last_seen_iso, conn_status='ONLINE', "
            "health_status=excluded.health_status",
            (device_id, source, scenario, now, now_iso(), health),
        )
        db.commit()


def handle_status_topic(topic: str, payload: str):
    device_id = topic.split("/")[1]
    with LOCK:
        log_event("MQTT_STATUS", device_id, f"Status broker: {payload}")
        db.commit()


def check_connectivity():
    """Watchdog: tandai STALE (>5 s) dan OFFLINE (>15 s) tanpa data (AC3)."""
    now = time.time()
    with LOCK:
        for r in db.execute("SELECT * FROM devices").fetchall():
            age = now - r["last_seen"]
            if age > OFFLINE_AFTER_S:
                new = "OFFLINE"
            elif age > STALE_AFTER_S:
                new = "STALE"
            else:
                continue
            if new != r["conn_status"]:
                if new == "OFFLINE" and r["conn_status"] == "ONLINE":
                    log_event("STALE", r["device_id"], f"Tidak ada data selama {age:.0f} s")
                log_event(new, r["device_id"], f"Tidak ada data selama {age:.0f} s")
                db.execute("UPDATE devices SET conn_status=? WHERE device_id=?",
                           (new, r["device_id"]))
        db.commit()


# -------------------------------------------------------------------- MQTT
def make_mqtt():
    try:
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="backend-pump")
    except AttributeError:
        client = mqtt.Client(client_id="backend-pump")

    def on_connect(c, userdata, flags, rc, *args):
        print(f"[MQTT] terhubung ke {MQTT_BROKER}:{MQTT_PORT} (rc={rc})", flush=True)
        c.subscribe([(TELEMETRY_TOPIC, 0), (STATUS_TOPIC, 1)])  # subscribe ulang saat reconnect

    def on_message(c, userdata, msg):
        try:
            if msg.topic.endswith("/telemetry"):
                ingest(msg.payload)
            elif msg.topic.endswith("/status"):
                handle_status_topic(msg.topic, msg.payload.decode(errors="replace"))
        except Exception as e:  # jangan sampai thread MQTT mati
            print(f"[ERROR] on_message: {e!r}", flush=True)

    client.on_connect = on_connect
    client.on_message = on_message
    client.reconnect_delay_set(min_delay=1, max_delay=10)
    client.connect_async(MQTT_BROKER, MQTT_PORT, keepalive=30)  # tidak crash jika broker mati
    client.loop_start()
    return client


async def watchdog_loop():
    while True:
        try:
            check_connectivity()
        except Exception as e:
            print(f"[ERROR] watchdog: {e!r}", flush=True)
        await asyncio.sleep(1)


@asynccontextmanager
async def lifespan(app: FastAPI):
    client = make_mqtt()
    task = asyncio.create_task(watchdog_loop())
    yield
    task.cancel()
    client.loop_stop()
    client.disconnect()


# ------------------------------------------------------------------------ API
app = FastAPI(title="Pump IIoT Monitoring API", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])


@app.get("/api/health")
def health():
    return {"ok": True, "time": now_iso()}


@app.get("/api/devices")
def list_devices():
    now = time.time()
    rows = query("SELECT * FROM devices ORDER BY device_id")
    for r in rows:
        r["age_s"] = round(now - r["last_seen"], 1) if r["last_seen"] else None
    return rows


@app.get("/api/devices/{device_id}/latest")
def latest(device_id: str):
    dev = query("SELECT * FROM devices WHERE device_id=?", (device_id,))
    if not dev:
        raise HTTPException(404, "device tidak ditemukan")
    tel = query(
        "SELECT * FROM telemetry WHERE device_id=? ORDER BY id DESC LIMIT 1", (device_id,)
    )
    d = dev[0]
    d["age_s"] = round(time.time() - d["last_seen"], 1)
    alarms = query(
        "SELECT * FROM alarms WHERE device_id=? AND status IN ('ACTIVE','ACKED') "
        "ORDER BY severity DESC, id DESC", (device_id,))
    return {"device": d, "telemetry": tel[0] if tel else None, "active_alarms": alarms}


@app.get("/api/devices/{device_id}/history")
def history(device_id: str, minutes: float = Query(10, gt=0, le=1440), limit: int = 2000):
    since = time.time() - minutes * 60
    rows = query(
        "SELECT ts, received_at, latency_ms, scenario, temperature_c, vibration_mm_s, "
        "pressure_bar, flow_m3h, current_a FROM telemetry "
        "WHERE device_id=? AND received_at>=? ORDER BY received_at ASC LIMIT ?",
        (device_id, since, limit),
    )
    return rows


@app.get("/api/alarms")
def list_alarms(status: Optional[str] = None, limit: int = 100):
    if status:
        statuses = [s.strip().upper() for s in status.split(",")]
        marks = ",".join("?" * len(statuses))
        return query(
            f"SELECT * FROM alarms WHERE status IN ({marks}) ORDER BY id DESC LIMIT ?",
            (*statuses, limit),
        )
    return query("SELECT * FROM alarms ORDER BY id DESC LIMIT ?", (limit,))


@app.post("/api/alarms/{alarm_id}/ack")
def ack_alarm(alarm_id: int, body: dict = Body(default={})):
    by = str(body.get("by", "operator"))
    with LOCK:
        row = db.execute("SELECT * FROM alarms WHERE id=?", (alarm_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "alarm tidak ditemukan")
        if row["status"] != "ACTIVE":
            raise HTTPException(409, f"alarm berstatus {row['status']}, tidak bisa di-ack")
        db.execute(
            "UPDATE alarms SET status='ACKED', acked_at=?, acked_by=? WHERE id=?",
            (now_iso(), by, alarm_id),
        )
        log_event("ALARM_ACKED", row["device_id"],
                  f"{row['rule']} di-acknowledge oleh {by}", row["severity_name"])
        db.commit()
    return query("SELECT * FROM alarms WHERE id=?", (alarm_id,))[0]


@app.get("/api/events")
def list_events(limit: int = 100, device_id: Optional[str] = None):
    if device_id:
        return query("SELECT * FROM events WHERE device_id=? ORDER BY id DESC LIMIT ?",
                     (device_id, limit))
    return query("SELECT * FROM events ORDER BY id DESC LIMIT ?", (limit,))


@app.get("/api/stats/latency")
def latency_stats(minutes: float = 10):
    """Bantuan untuk uji performa: latensi simulator -> backend."""
    since = time.time() - minutes * 60
    rows = query(
        "SELECT COUNT(*) n, AVG(latency_ms) avg_ms, MAX(latency_ms) max_ms "
        "FROM telemetry WHERE received_at>=? AND latency_ms IS NOT NULL", (since,))
    return rows[0]


# HMI statis (opsional): taruh index.html di folder "static" di samping main.py
STATIC_DIR = Path(__file__).parent / "static"
if STATIC_DIR.exists():
    app.mount("/", StaticFiles(directory=STATIC_DIR, html=True), name="hmi")
