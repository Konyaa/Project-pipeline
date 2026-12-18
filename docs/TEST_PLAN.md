# Rencana dan hasil pengujian
Lingkungan uji: Python 3.12, mosquitto 2.0.18, data sintetis seed=42 (10 ruang, 1.055 baris mentah dari 1.000 event asli + 50 duplikat + 5 konflik).
Seluruh bukti ada di `docs/evidence/` dan `docs/screenshots/`. Otomatis: `python -m pytest tests -v` (36 lulus).

| ID | Aspek | Skenario & parameter | Hasil diharapkan | Hasil aktual | Bukti |
|---|---|---|---|---|---|
| F1 | Functional | Batch normal: 22 halaman x 50 baris dari API | 1.055 baris mentah, 814 valid, 191 karantina, 50 duplikat | Sesuai; 21/21 pemeriksaan vs `expected.json` PASS | evidence/01 |
| F2 | Functional | Stream: producer 160 pesan, consumer MQTT | raw = valid + karantina + duplikat | 160 = 130 + 22 + 8 | evidence/06a-c |
| F3 | Functional | Windowing 60 s (tes unit: 3 event, 2 window) | window 10:00 n=2 avg=25.0; window 10:01 n=1 | Sesuai | tests/test_stream.py |
| I1 | Integration | API -> staging -> ETL -> clean -> REST API serving | Angka API serving = hasil ETL | rata-rata per ruang identik (mis. R101 n=64, 26,99) | evidence/07 |
| I2 | Integration | Producer -> Mosquitto (auth) -> consumer -> warehouse | 60 pesan tercatat utuh | raw=60, raw = valid + karantina + duplikat | test_mqtt_end_to_end |
| D1 | Data quality | 8 jenis data kotor di batch | tiap jenis masuk karantina dengan reason_code benar | CONFLICT 5, INACTIVE_DEVICE 84, TEMP_MISSING 19, TEMP_NOT_NUMBER 15, TEMP_OUT_OF_RANGE 20, TIMESTAMP_FUTURE 12, TIMESTAMP_INVALID 9, UNREGISTERED_DEVICE 27 (semua = kunci jawaban) | evidence/01 |
| D2 | Data quality | Run batch diulang (idempotensi) | tidak ada data ganda | run ke-2: baru_valid=0, karantina=0, sudah_ada=1005, duplikat=50 | evidence/02, 04b |
| D3 | Data quality | Stream: JSON rusak, duplikat, konflik, nonaktif | masuk karantina / dihitung duplikat | 9 pesan -> 1 valid, 1 duplikat, 7 karantina | test_stream.py |
| P1 | Performance | Batch 1.000 / 10.000 / 100.000 baris via API (page 500) | waktu, throughput, memori terukur | lihat tabel di bawah | evidence/perf_results.* |
| P2 | Performance | Stream processor 1.000 / 10.000 / 100.000 event | throughput terukur | lihat tabel di bawah | evidence/perf_results.* |
| X1 | Failure | API timeout (10 s, klien 2 s) | retry 1s/2s/4s lalu FAILED, data lama utuh, alert | 4 percobaan, FAILED setelah 15,0 s, valid tetap 814, alert tercatat | evidence/03c, 03d, 04c, 05 |
| X2 | Failure | API HTTP 500 | retry 3x lalu FAILED | FAILED setelah 7,0 s | evidence/03b |
| X3 | Failure | Token salah | gagal cepat tanpa retry | FAILED dalam 0,007 s (batch) / 0,09 s (Prefect), tanpa retry | evidence/03a, 04d |
| X4 | Failure | Rekonsiliasi tidak cocok | quality gate menggagalkan run | diuji di kode (`ReconcileError`) | flows.py |
| S1 | Security | API sumber tanpa/salah token | 401 | 401 | test_security.py |
| S2 | Security | API serving tanpa/salah X-API-Key | 401 | 401; key benar 200 | evidence/07 |
| S3 | Security | Broker MQTT anonim / password salah | koneksi ditolak | ditolak; kredensial benar diterima | test_security.py |
| S4 | Security | Tulis lewat koneksi dashboard | ditolak (read-only) | `OperationalError` untuk DELETE/DROP/INSERT | test_security.py |
| S5 | Security | Pindai repo untuk credential literal | tidak ada | lulus; `.env` di `.gitignore` | test_security.py |

## Hasil kinerja (mesin uji sandbox, satu proses)
| Ukuran data | Batch total (s) | Batch throughput (baris/s) | Puncak memori (MB) | Stream total (s) | Stream throughput (event/s) |
|---|---|---|---|---|---|
| 1,000 | 0.136 | 7,780 | 32.8 | 0.014 | 70,718 |
| 10,000 | 1.175 | 8,982 | 40.4 | 0.201 | 49,774 |
| 100,000 | 10.181 | 10,362 | 96.5 | 7.641 | 13,088 |

Analisis: throughput batch relatif stabil (~8-10 ribu baris/s) dan didominasi pengambilan halaman API; memori naik ~97 MB pada 100.000 baris karena transform memuat satu run ke memori (batas skala pendekatan ini). Throughput stream turun pada 100.000 event karena seluruh event jatuh ke window yang sama sehingga agregasi ulang SQL membesar; pada laju sensor nyata (puluhan event/s) latensi end-to-end rata-rata terukur ~1 ms (evidence/06c).
