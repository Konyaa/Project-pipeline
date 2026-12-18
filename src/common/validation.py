"""Aturan validasi data suhu. Dipakai bersama oleh jalur batch dan stream
supaya perilaku keduanya konsisten (single source of truth)."""
from datetime import datetime

TEMP_MIN, TEMP_MAX = 0.0, 50.0

# Kode alasan karantina (didokumentasikan di laporan)
REASONS = {
    "EVENT_ID_MISSING": "event_id kosong",
    "TEMP_MISSING": "suhu NULL",
    "TEMP_NOT_NUMBER": "suhu bukan angka",
    "TEMP_OUT_OF_RANGE": f"suhu di luar rentang {TEMP_MIN}-{TEMP_MAX} C",
    "TIMESTAMP_INVALID": "format waktu tidak valid (bukan ISO-8601)",
    "TIMESTAMP_FUTURE": "waktu pencatatan di masa depan",
    "UNREGISTERED_DEVICE": "device_id tidak ada di tabel devices",
    "INACTIVE_DEVICE": "perangkat terdaftar tetapi berstatus tidak aktif",
    "CONFLICT": "event_id sama muncul lagi dengan nilai berbeda",
    "PAYLOAD_INVALID": "pesan stream bukan JSON objek yang valid",
}


def check(r, now=None):
    """Kembalikan kode alasan jika baris tidak valid, atau None jika valid."""
    now = now or datetime.now()
    if not r.get("event_id"):
        return "EVENT_ID_MISSING"
    t = r.get("temperature")
    if t is None:
        return "TEMP_MISSING"
    try:
        t = float(t)
    except (TypeError, ValueError):
        return "TEMP_NOT_NUMBER"
    if t != t or not TEMP_MIN <= t <= TEMP_MAX:  # NaN juga ditolak
        return "TEMP_OUT_OF_RANGE"
    try:
        ts = datetime.fromisoformat(r["recorded_at"])
    except (TypeError, ValueError, KeyError):
        return "TIMESTAMP_INVALID"
    if ts.tzinfo is not None:
        ts = ts.replace(tzinfo=None)
    if ts > now:
        return "TIMESTAMP_FUTURE"
    return None


def check_device(device_id, devices, statuses):
    """Validasi terhadap metadata. devices: {device_id: room_id}, statuses: {device_id: status}."""
    if device_id not in devices:
        return "UNREGISTERED_DEVICE", f"{device_id} tidak ada di tabel devices"
    if statuses.get(device_id, "ACTIVE") != "ACTIVE":
        return "INACTIVE_DEVICE", f"{device_id} berstatus {statuses[device_id]}"
    return None, None
