# Skenario demo (9 langkah sesuai tugas) - siapkan `docker compose up --build` sebelum sesi
1. **Sumber data**: buka http://localhost:8000/docs; `curl -H "Authorization: Bearer $API_TOKEN" "localhost:8000/readings?page=1"`; tunjukkan `metadata.db` (rooms, devices).
2. **Ingestion**: Prefect UI (:4200) -> Deployments -> `batch-suhu-terjadwal` -> Quick run; stream: `docker compose logs -f producer consumer`.
3. **ETL, batch, stream**: log flow (extract_api -> transform_load -> quality_gate -> build_report); log consumer `[stream] events=.. valid=.. karantina=..`.
4. **Sebelum vs sesudah**: dashboard tab *Kualitas data*; atau `docker compose exec worker python -c "import sqlite3;c=sqlite3.connect('/data/warehouse.db');print(c.execute('select count(*) from raw_staging').fetchone(),c.execute('select count(*) from clean_readings').fetchone())"`.
5. **Penyimpanan**: tunjukkan tabel raw vs processed (docs/DATA_MODEL.md) dan isi `clean_readings`, `stream_agg`, `quarantine`.
6. **Orchestration**: Prefect UI -> Runs (DAG task, jadwal, retry, status).
7. **Hasil akhir**: dashboard :8501 (4 tab) dan `curl -H "X-API-Key: $SERVING_API_KEY" localhost:8001/rooms/average`.
8. **Keamanan, monitoring, logging**: curl tanpa/salah key -> 401; `python -m pytest tests/test_security.py -v`; tab *Monitoring & log*; `.env` tidak ada di repo.
9. **Kegagalan**: `docker compose exec worker python -m src.orchestration.flows --mode timeout` -> retry 1s/2s/4s -> run FAILED di Prefect UI + baris di `/data/alerts.log`; data valid lama tetap utuh. Variasi: `--bad-token` (gagal cepat tanpa retry), `--mode server_error`.
