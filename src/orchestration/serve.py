"""Menjalankan flow terjadwal (cron) sebagai deployment Prefect. Status terlihat di UI Prefect."""
import os
from prefect import serve
from src.orchestration.flows import batch_flow

if __name__ == "__main__":
    cron = os.environ.get("BATCH_CRON", "*/5 * * * *")
    serve(batch_flow.to_deployment(name="batch-suhu-terjadwal", cron=cron))
