# Simulated IIoT Health Monitoring untuk Industrial Pump

Proyek akhir mata kuliah **Pervasive / Ubiquitous Computing** (proyek individual).

Sistem monitoring kesehatan pompa industri berbasis IIoT. Data dihasilkan oleh **simulator** (bukan sensor fisik), dikirim melalui **MQTT**, diproses oleh backend (rules engine, alarm, event log), disimpan di **SQLite**, dan ditampilkan pada **HMI web** serta **aplikasi Android (APK)**. Sistem bersifat *read-only*: tidak mengendalikan peralatan.

- Mahasiswa: Muhammad Syihan Haykal Suhadi
- NIM: 503433011
- Sumber data: simulator (label `SIMULATOR`)

## Arsitektur

```
Simulator Python --MQTT--> Mosquitto --subscribe--> FastAPI backend --SQL--> SQLite
                                                        |
                                              HTTP / REST (JSON)
                                                        |
                                    HMI web (laptop, HP)  +  APK Android
```

Seluruh komponen berjalan lokal pada satu laptop (tanpa cloud). Diagram lengkap: `docs/arsitektur.png`, use case: `docs/usecase.png`.

| Segmen | Protokol | Alamat |
|---|---|---|
| Simulator ke backend | MQTT (Mosquitto) | `localhost:1883` |
| HMI / APK ke backend | HTTP/REST | port `8000` |

## Fitur

- Simulator 5 parameter: suhu bearing, getaran RMS, tekanan discharge, flow, arus motor.
- Skenario: normal, overheating, dry-run, getaran tinggi, tekanan rendah, serta pause/resume (simulasi disconnect/reconnect).
- Status Normal / Warning / Critical berdasarkan rules R1 sampai R4.
- Alarm otomatis (tanpa duplikat, dapat naik level, otomatis selesai), acknowledgement, dan event log.
- Status konektivitas: ONLINE, STALE (> 5 detik tanpa data), OFFLINE (> 15 detik).
- HMI 4 halaman: Overview, Detail peralatan, Alarm dan event, Tren historis.
- Mendukung banyak perangkat (pump01, pump02, dan seterusnya).

## Struktur folder

```
backend/       FastAPI: subscriber MQTT, rules engine, watchdog, REST API, SQLite
  static/      HMI web (index.html), disajikan oleh backend
simulator/     Simulator pompa (Python)
mobile-apk/    Proyek Android (Capacitor) yang membungkus HMI
docs/          Proposal, desain Figma (SVG), diagram, tangkapan layar bukti
```

## Prasyarat

- Python 3.10 atau lebih baru
- Mosquitto (MQTT broker): https://mosquitto.org/download/
- Untuk APK: Node.js LTS dan Android Studio

## Instalasi dan menjalankan

Buka tiga jendela terminal (Command Prompt).

**1. Pastikan Mosquitto berjalan** (di Windows biasanya sebagai service `Mosquitto Broker`).

**2. Backend**
```
cd backend
pip install -r requirements.txt
python -m uvicorn main:app --host 0.0.0.0 --port 8000
```
Tanda berhasil: muncul `[MQTT] terhubung ke localhost:1883`. Dokumentasi API otomatis: http://localhost:8000/docs

**3. Simulator**
```
cd simulator
pip install -r requirements.txt
python pump_simulator.py --device pump01 --broker localhost --interval 2
```
Untuk perangkat kedua, buka terminal lain dan jalankan dengan `--device pump02`.

**4. Buka HMI**: http://localhost:8000 di laptop. Dari HP (satu Wi-Fi): `http://<IP-laptop>:8000` (cek IP dengan `ipconfig`). Jika tidak bisa dibuka, izinkan Python pada Windows Firewall untuk jaringan privat.

### Perintah simulator

Ketik di jendela simulator lalu tekan Enter:

| Perintah | Efek |
|---|---|
| `n` | Normal |
| `o` | Overheating |
| `d` | Dry-run |
| `v` | Getaran tinggi |
| `p` | Tekanan rendah |
| `pause` | Hentikan pengiriman (simulasi disconnect) |
| `resume` | Lanjutkan pengiriman (reconnect) |
| `q` | Keluar |

## Rules monitoring

| Rule | Warning | Critical |
|---|---|---|
| R1 Overheating | suhu bearing > 70 °C | > 85 °C |
| R2 Getaran tinggi | getaran RMS > 4,5 mm/s | > 7,1 mm/s |
| R3 Dry-run (pompa running: arus > 1 A, tekanan < 2 bar) | flow < 7 m³/h (20% nominal) | flow < 1,75 m³/h (5% nominal) |
| R4 Tekanan rendah | tekanan < 2,0 bar | < 1,0 bar |

Threshold bersifat asumsi awal dan dijustifikasi pada laporan (rujukan: ISO 10816/20816, datasheet).

## API

| Method | Endpoint | Fungsi |
|---|---|---|
| GET | `/api/devices` | Daftar perangkat dan status koneksi |
| GET | `/api/devices/{id}/latest` | Data terbaru, status, alarm aktif |
| GET | `/api/devices/{id}/history?minutes=10` | Riwayat telemetri |
| GET | `/api/alarms` | Daftar alarm (`?status=ACTIVE,ACKED,CLEARED`) |
| POST | `/api/alarms/{id}/ack` | Acknowledge alarm |
| GET | `/api/events` | Event log |
| GET | `/api/stats/latency` | Statistik latensi simulator ke backend |

## Format pesan MQTT

Topik `plant/{device_id}/telemetry` (QoS 0, setiap 2 detik) dan `plant/{device_id}/status` (QoS 1, retained; Last Will).

```json
{
  "device_id": "pump01",
  "source": "SIMULATOR",
  "scenario": "normal",
  "timestamp": "2026-11-25T14:41:58.123+00:00",
  "values": {
    "temperature_c": 45.2, "vibration_mm_s": 1.5, "pressure_bar": 4.0,
    "flow_m3h": 35.1, "current_a": 18.0
  }
}
```

## Aplikasi Android (APK)

Proyek ada di `mobile-apk/`. Panduan lengkap: `mobile-apk/BACA_DULU.txt`. Ringkasnya:

```
cd mobile-apk
npm install
npx cap sync android
```
Buka folder `mobile-apk/android` di Android Studio, lalu **Build, Build Bundle(s) / APK(s), Build APK(s)**. Saat pertama dibuka, aplikasi meminta alamat backend (contoh `192.168.1.10:8000`); alamat dapat diubah lewat tombol **Server**.

## Pengujian

Skenario uji dan kriteria penerimaan (AC1 sampai AC6) ada pada dokumen proposal di `docs/`. Tangkapan layar pengembangan ada di `docs/screenshots/`.

## Keterbatasan

- Data berasal dari simulator; tidak membuktikan akurasi model fisik pompa sungguhan.
- Backend belum memiliki autentikasi; broker lokal tanpa TLS. Tidak untuk dipaparkan ke internet secara permanen.
- SQLite tidak dirancang untuk volume data besar.
- Tidak ada klaim predictive maintenance.

## Penggunaan AI

Claude (Anthropic) digunakan sebagai coding assistant untuk membantu menyusun kode backend, HMI web, aset desain, paket APK, dan dokumen. Mahasiswa menjalankan, menguji, dan bertanggung jawab atas seluruh isi project.
