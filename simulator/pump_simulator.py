"""
Pump Simulator (data source label: SIMULATOR)
Menghasilkan data telemetri pompa dan mengirimnya ke broker MQTT.
Semua data berlabel source="SIMULATOR" (bukan sensor fisik).

Topik:
  plant/pump01/telemetry  -> data periodik (JSON)
  plant/pump01/status     -> online/offline (retained, via Last Will)

Perintah saat berjalan (ketik lalu Enter):
  n = normal           o = overheating     d = dry-run
  v = vibrasi tinggi   p = tekanan rendah
  pause  = hentikan pengiriman (simulasi disconnect)
  resume = lanjutkan pengiriman (simulasi reconnect)
  q      = keluar

Contoh:
  python pump_simulator.py --broker localhost --interval 2
  python pump_simulator.py --device pump02 --broker localhost
  python pump_simulator.py --dry-run
"""

import argparse
import json
import random
import sys
import threading
import time
from datetime import datetime, timezone

DEVICE_ID = "pump01"
DATA_SOURCE = "SIMULATOR"

NOMINAL = {
    "temperature_c": 45.0,
    "vibration_mm_s": 1.5,
    "pressure_bar": 4.0,
    "flow_m3h": 35.0,
    "current_a": 18.0,
}

SCENARIOS = {
    "normal": {
        "temperature_c": 45.0, "vibration_mm_s": 1.5, "pressure_bar": 4.0,
        "flow_m3h": 35.0, "current_a": 18.0,
    },
    "overheating": {
        "temperature_c": 92.0, "vibration_mm_s": 2.2, "pressure_bar": 3.9,
        "flow_m3h": 34.0, "current_a": 20.5,
    },
    "dry_run": {
        "temperature_c": 60.0, "vibration_mm_s": 3.0, "pressure_bar": 0.8,
        "flow_m3h": 1.0, "current_a": 12.0,
    },
    "high_vibration": {
        "temperature_c": 55.0, "vibration_mm_s": 8.5, "pressure_bar": 3.9,
        "flow_m3h": 34.0, "current_a": 19.0,
    },
    "low_pressure": {
        "temperature_c": 46.0, "vibration_mm_s": 1.7, "pressure_bar": 1.5,
        "flow_m3h": 22.0, "current_a": 15.0,
    },
}

# Kecepatan perubahan per detik (agar transisi bertahap)
RAMP_RATE = {
    "temperature_c": 1.5,
    "vibration_mm_s": 0.3,
    "pressure_bar": 0.2,
    "flow_m3h": 2.0,
    "current_a": 0.5,
}

# Noise kecil agar data tidak terlihat statis
NOISE = {
    "temperature_c": 0.3,
    "vibration_mm_s": 0.05,
    "pressure_bar": 0.03,
    "flow_m3h": 0.4,
    "current_a": 0.15,
}

UNITS = {
    "temperature_c": "C",
    "vibration_mm_s": "mm/s",
    "pressure_bar": "bar",
    "flow_m3h": "m3/h",
    "current_a": "A",
}


class PumpModel:
    def __init__(self):
        self.values = dict(NOMINAL)
        self.scenario = "normal"

    def set_scenario(self, name):
        if name in SCENARIOS:
            self.scenario = name

    def step(self, dt):
        target = SCENARIOS[self.scenario]
        for key, goal in target.items():
            cur = self.values[key]
            max_delta = RAMP_RATE[key] * dt
            delta = max(-max_delta, min(max_delta, goal - cur))
            self.values[key] = cur + delta + random.gauss(0, NOISE[key])
        for key in self.values:
            self.values[key] = max(0.0, self.values[key])

    def snapshot(self):
        return {k: round(v, 2) for k, v in self.values.items()}


def build_payload(model):
    return {
        "device_id": DEVICE_ID,
        "source": DATA_SOURCE,
        "scenario": model.scenario,
        "timestamp": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
        "values": model.snapshot(),
        "units": UNITS,
    }


class Controller:
    def __init__(self):
        self.paused = False
        self.running = True
        self.lock = threading.Lock()
        self.pending_scenario = None

    def listen(self):
        for line in sys.stdin:
            cmd = line.strip().lower()
            with self.lock:
                if cmd in ("n", "normal"):
                    self.pending_scenario = "normal"
                elif cmd in ("o", "overheating"):
                    self.pending_scenario = "overheating"
                elif cmd in ("d", "dry_run", "dry-run"):
                    self.pending_scenario = "dry_run"
                elif cmd in ("v", "high_vibration"):
                    self.pending_scenario = "high_vibration"
                elif cmd in ("p", "low_pressure"):
                    self.pending_scenario = "low_pressure"
                elif cmd == "pause":
                    self.paused = True
                    print("[CTRL] pengiriman dihentikan (simulasi disconnect)", flush=True)
                elif cmd == "resume":
                    self.paused = False
                    print("[CTRL] pengiriman dilanjutkan (simulasi reconnect)", flush=True)
                elif cmd == "q":
                    self.running = False
                    return
                elif cmd:
                    print("[CTRL] perintah tidak dikenal: " + cmd, flush=True)

                if self.pending_scenario:
                    print("[CTRL] skenario -> " + self.pending_scenario, flush=True)


def make_mqtt_client(broker, port):
    import paho.mqtt.client as mqtt

    try:
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="sim-" + DEVICE_ID)
    except AttributeError:
        client = mqtt.Client(client_id="sim-" + DEVICE_ID)

    status_topic = "plant/" + DEVICE_ID + "/status"
    client.will_set(status_topic, payload="offline", qos=1, retain=True)
    client.connect(broker, port, keepalive=30)
    client.loop_start()
    client.publish(status_topic, "online", qos=1, retain=True)
    return client


def main():
    global DEVICE_ID
    parser = argparse.ArgumentParser(description="Simulator pompa industri")
    parser.add_argument("--device", default="pump01", help="ID perangkat")
    parser.add_argument("--broker", default="localhost")
    parser.add_argument("--port", type=int, default=1883)
    parser.add_argument("--interval", type=float, default=2.0, help="detik antar pengiriman")
    parser.add_argument("--dry-run", action="store_true", help="cetak payload tanpa MQTT")
    args = parser.parse_args()
    DEVICE_ID = args.device

    client = None
    telemetry_topic = "plant/" + DEVICE_ID + "/telemetry"

    if not args.dry_run:
        client = make_mqtt_client(args.broker, args.port)
        print("[INFO] terhubung ke " + args.broker + ":" + str(args.port) + ", topik " + telemetry_topic, flush=True)

    model = PumpModel()
    ctrl = Controller()
    threading.Thread(target=ctrl.listen, daemon=True).start()
    print("[INFO] ketik n/o/d/v/p untuk ganti skenario, pause/resume, q untuk keluar", flush=True)

    try:
        while ctrl.running:
            with ctrl.lock:
                if ctrl.pending_scenario:
                    model.set_scenario(ctrl.pending_scenario)
                    ctrl.pending_scenario = None

            model.step(args.interval)

            if not ctrl.paused:
                body = json.dumps(build_payload(model))
                if args.dry_run:
                    print(body, flush=True)
                else:
                    client.publish(telemetry_topic, body, qos=0)

            time.sleep(args.interval)
    except KeyboardInterrupt:
        pass
    finally:
        if client:
            client.publish("plant/" + DEVICE_ID + "/status", "offline", qos=1, retain=True)
            time.sleep(0.2)
            client.loop_stop()
            client.disconnect()
        print("[INFO] simulator berhenti", flush=True)


if __name__ == "__main__":
    main()