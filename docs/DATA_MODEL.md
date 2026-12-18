# Model dan skema data
Penyimpanan: SQLite (`warehouse.db`, mode WAL) + `metadata.db` (referensi, di-ATTACH sebagai `meta`).

| Layer | Tabel | Isi / alasan |
|---|---|---|
| Raw | `raw_staging` | hasil fetch batch apa adanya (semua kolom TEXT) per `run_id`; jejak audit |
| Raw | `raw_stream` | payload MQTT mentah + waktu terima |
| Processed | `clean_readings` | batch valid; PK `event_id` (upsert idempoten), sudah di-join `room_id` |
| Processed | `clean_stream` | stream valid; `window_start`, `latency_ms` |
| Processed | `stream_agg` | agregasi tumbling window 60 s per ruang (n, avg, min, max) |
| Quality | `quarantine` | data ditolak + `reason_code`, `source` (BATCH/STREAM), `review_status` |
| Ops | `audit_log`, `run_metrics`, `stream_metrics` | log kejadian, metrik run batch, metrik throughput/latensi stream |
| Metadata | `rooms`, `devices(status)` | referensi ruang dan perangkat (ACTIVE/INACTIVE) |

Alasan SQLite: volume kecil-menengah (diuji sampai 100.000 baris), nol administrasi server, transaksi ACID, cocok untuk demo; kolom raw bertipe TEXT agar nilai kotor ("ERR", NULL) tetap tersimpan. Pola akses: tulis batch besar + tulis stream kecil sering + baca agregat -> WAL memungkinkan baca dan tulis bersamaan.

## Aturan validasi (src/common/validation.py)
EVENT_ID_MISSING, TEMP_MISSING, TEMP_NOT_NUMBER, TEMP_OUT_OF_RANGE (0-50 C), TIMESTAMP_INVALID, TIMESTAMP_FUTURE, UNREGISTERED_DEVICE, INACTIVE_DEVICE, CONFLICT (event_id sama nilai beda), PAYLOAD_INVALID (stream). Duplikat identik dibuang (dihitung, tidak dikarantina).
Rekonsiliasi batch: `raw = valid_baru + karantina + duplikat + sudah_ada`; bila tidak cocok, run **FAILED** (quality gate).
