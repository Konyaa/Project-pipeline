#!/usr/bin/env bash
# Menjalankan seluruh layanan tanpa Docker (butuh: pip install -r requirements.txt, mosquitto terpasang).
set -e
cd "$(dirname "$0")/.."
[ -f .env ] || { echo "Buat .env dari .env.example dulu"; exit 1; }
set -a; source .env; set +a
mkdir -p data /tmp/pid-mq
mosquitto_passwd -b -c /tmp/pid-mq/passwd "$MQTT_USER" "$MQTT_PASSWORD"
chmod 0700 /tmp/pid-mq/passwd; chown mosquitto:mosquitto /tmp/pid-mq/passwd 2>/dev/null || true
printf 'listener %s\nallow_anonymous false\npassword_file /tmp/pid-mq/passwd\npersistence false\n' "$MQTT_PORT" > /tmp/pid-mq/mq.conf
python scripts/seed_data.py
mosquitto -c /tmp/pid-mq/mq.conf & 
uvicorn src.api.server:app --port 8000 &
uvicorn src.serving.api:app --port 8001 &
sleep 3
python -m src.batch.etl_batch normal --reset
python -m src.stream.consumer &
sleep 2
python -m src.stream.producer &
streamlit run src/serving/dashboard.py --server.port 8501
