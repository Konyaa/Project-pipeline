# End-to-End Data Engineering Pipeline - Monitoring Suhu Ruang

Final Project *Pemrosesan dan Infrastruktur Data* (Teknik Komputer, FILKOM UB).
Pipeline terintegrasi: **REST API + MQTT -> ETL/validasi -> warehouse (raw/processed) -> dashboard & REST API**, diorkestrasi Prefect, dengan monitoring, logging, dan penanganan kegagalan.

![arsitektur](docs/architecture.png)

## Studi kasus
Kampus memiliki sensor suhu di beberapa ruang. Data datang dari dua jalur: **batch** (REST API historis berhalaman) dan **stream** (sensor via MQTT). Data sering kotor (duplikat, nilai kosong/ngawur, perangkat tak terdaftar/nonaktif, waktu rusak). Pipeline menghasilkan **rata-rata suhu per ruang** yang bersih dan dapat dipercaya, plus laporan kualitas data.

## Struktur repo
```
src/api/server.py          API sumber data (FastAPI, Bearer token, simulasi timeout/500)
src/batch/etl_batch.py     Extract -> staging -> dedup/validasi/join -> load (idempoten)
src/stream/                producer (simulator), consumer MQTT, processor (tumbling window)
src/orchestration/         flow Prefect (flows.py) + deployment terjadwal (serve.py)
src/serving/               dashboard Streamlit + REST API serving (X-API-Key)
src/common/                skema DB, validasi bersama, notifikasi
scripts/seed_data.py       pembangkit data sintetis + kunci jawaban (expected.json)
scripts/perf.py            pengukuran kinerja 1k/10k/100k
tests/                     36 tes (functional, integration, data quality, failure, security, performance)
docs/                      arsitektur, skema data, skenario demo, bukti pengujian (docs/evidence, docs/screenshots)
docker-compose.yml         seluruh layanan; mosquitto/ konfigurasi broker
```

## Menjalankan dengan Docker (disarankan)
```bash
cp .env.example .env          # lalu ISI nilai token/password (jangan commit .env)
docker compose up --build
```
| Layanan | URL |
|---|---|
| Dashboard | http://localhost:8501 |
| Prefect UI (status workflow) | http://localhost:4200 |
| REST API serving (Swagger) | http://localhost:8001/docs (header `X-API-Key`) |
| API sumber | http://localhost:8000/docs |

Batch berjalan otomatis tiap 5 menit (cron di `BATCH_CRON`); picu manual dari Prefect UI (*Deployments -> Run*) atau:
`docker compose exec worker python -m src.orchestration.flows`

## Menjalankan tanpa Docker
Butuh Python 3.12 dan broker Mosquitto (`apt install mosquitto`). Lihat `scripts/run_local.sh`.
```bash
pip install -r requirements.txt && cp .env.example .env
python scripts/seed_data.py                       # data sintetis
uvicorn src.api.server:app --port 8000 &          # API sumber
python -m src.batch.etl_batch normal --reset      # batch + verifikasi
python -m src.stream.consumer & python -m src.stream.producer --count 200
streamlit run src/serving/dashboard.py
```

## Pengujian
```bash
python -m pytest tests -v          # 36 tes
python scripts/perf.py             # kinerja -> docs/evidence/perf_results.md
python -m src.batch.etl_batch timeout|auth|server_error   # skenario kegagalan
```
Hasil terdokumentasi di `docs/evidence/` dan `docs/TEST_PLAN.md`.

## Keamanan
- Semua credential dari `.env` (tidak di-commit; `.env.example` hanya placeholder). Ada tes yang memindai repo untuk credential literal.
- API sumber: Bearer token (perbandingan `hmac.compare_digest`); API serving: `X-API-Key`.
- Broker MQTT: `allow_anonymous false` + user/password.
- Dashboard & API serving memakai koneksi database **read-only**.

## Migrasi ke cloud (gambaran)
Mosquitto -> Amazon MQ/IoT Core (atau Kafka/MSK); SQLite -> PostgreSQL (RDS) untuk warehouse + S3/MinIO untuk raw/data lake; container -> ECS/Cloud Run/AKS; Prefect Server -> Prefect Cloud; Streamlit -> container di balik load balancer; secret -> Secrets Manager.

## Keterbatasan
SQLite single-writer (cukup untuk skala tugas; ganti PostgreSQL bila beban naik), stream diproses single-consumer tanpa partisi, belum ada Prometheus/Grafana (metrik disimpan di tabel `run_metrics`/`stream_metrics` dan ditampilkan di dashboard).

## Anggota & kontribusi
| Nama | NIM | Kontribusi |
|---|---|---|
| (isi) | (isi) | (isi) |

## Referensi
FastAPI, Prefect, Eclipse Mosquitto, paho-mqtt, Streamlit, pandas, SQLite (dokumentasi resmi masing-masing).
