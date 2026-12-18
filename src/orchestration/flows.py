"""Orkestrasi Prefect: alur batch dengan dependensi, retry, status, dan notifikasi gagal.

  extract_api -> transform_load -> quality_gate -> build_report
  (jadwal periodik via `python -m src.orchestration.serve`)
"""
import argparse, sys
from prefect import flow, task, get_run_logger
from src import config
from src.batch import etl_batch as etl
from src.common import db as dbm
from src.common.notify import alert


def _retry_unless_auth(task_, task_run, state) -> bool:
    """Retry hanya untuk gangguan jaringan/server, bukan untuk token salah."""
    try:
        state.result()
    except etl.AuthError:
        return False
    except Exception:
        return True
    return True


@task(name="extract_api", retries=3, retry_delay_seconds=[1, 2, 4], retry_condition_fn=_retry_unless_auth)
def extract_task(run_id: str, mode: str, token: str | None) -> int:
    db = dbm.connect()
    n = etl.extract(db, run_id, token, mode, retries=0)      # retry ditangani Prefect
    db.close()
    return n


@task(name="transform_load")
def transform_load_task(run_id: str, n_extracted: int) -> dict:
    db = dbm.connect()
    st = etl.transform_load(db, run_id)
    db.close()
    return st


@task(name="quality_gate")
def quality_gate_task(run_id: str, stats: dict) -> dict:
    """Gerbang kualitas: gagalkan run bila rekonsiliasi jumlah baris tidak cocok."""
    if not stats["reconciled"]:
        raise etl.ReconcileError(f"rekonsiliasi gagal: {stats}")
    return stats


@task(name="build_report")
def report_task(stats: dict) -> list:
    db = dbm.connect()
    rows = etl.report(db)
    db.close()
    return rows


@flow(name="batch-suhu-ruang", log_prints=True)
def batch_flow(mode: str = "ok", token: str | None = None) -> dict:
    db = dbm.connect()
    run_id = etl.start_run(db, mode)
    log = get_run_logger()
    try:
        n = extract_task(run_id, mode, token)
        stats = transform_load_task(run_id, n)
        stats = quality_gate_task(run_id, stats)
        rows = report_task(stats)
        etl.finish_run(db, run_id, "SUCCESS", stats)
        log.info(f"run {run_id} sukses: {stats}")
        return {"run_id": run_id, "stats": stats, "rooms": len(rows)}
    except Exception as e:
        etl.finish_run(db, run_id, "FAILED", error=f"{type(e).__name__}: {str(e)[:150]}")
        alert(f"batch-suhu-ruang GAGAL: {type(e).__name__}: {str(e)[:150]}", run_id)   # notifikasi kegagalan
        raise
    finally:
        db.close()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", default="ok", choices=["ok", "timeout", "server_error"])
    ap.add_argument("--bad-token", action="store_true")
    a = ap.parse_args()
    try:
        print(batch_flow(mode=a.mode, token=(config.API_TOKEN() + "-salah") if a.bad_token else None))
    except Exception:
        sys.exit(1)
