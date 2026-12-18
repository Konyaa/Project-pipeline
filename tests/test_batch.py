"""Functional, integration, data quality, dan failure-handling test untuk jalur batch."""
from src.batch import etl_batch as etl


def test_pipeline_matches_answer_key(env, db):
    """Integration: API -> staging -> ETL -> clean; hasil identik dengan kunci jawaban expected.json."""
    res = etl.run_pipeline(db, token="token-uji-123", sleep=lambda s: None)
    assert res is not None and res["stats"]["reconciled"]
    checks = etl.verifikasi(db)
    gagal = [c for c in checks if not c[3]]
    assert not gagal, gagal


def test_raw_and_processed_are_separate(env, db):
    etl.run_pipeline(db, token="token-uji-123")
    raw = db.execute("SELECT COUNT(*) FROM raw_staging").fetchone()[0]
    clean = db.execute("SELECT COUNT(*) FROM clean_readings").fetchone()[0]
    assert raw == env["expected"]["raw"] and clean == env["expected"]["valid"] and raw > clean
    # data mentah tetap menyimpan nilai asli yang buruk
    assert db.execute("SELECT COUNT(*) FROM raw_staging WHERE temperature='ERR'").fetchone()[0] > 0
    assert db.execute("SELECT COUNT(*) FROM clean_readings WHERE temperature NOT BETWEEN 0 AND 50").fetchone()[0] == 0


def test_rerun_is_idempotent(env, db):
    etl.run_pipeline(db, token="token-uji-123")
    before = db.execute("SELECT COUNT(*) FROM clean_readings").fetchone()[0]
    q_before = db.execute("SELECT COUNT(*) FROM quarantine").fetchone()[0]
    r2 = etl.run_pipeline(db, token="token-uji-123")
    assert r2["stats"]["new_clean"] == 0 and r2["stats"]["quarantined"] == 0
    assert db.execute("SELECT COUNT(*) FROM clean_readings").fetchone()[0] == before
    assert db.execute("SELECT COUNT(*) FROM quarantine").fetchone()[0] == q_before


def test_quarantine_has_reason_and_status(env, db):
    etl.run_pipeline(db, token="token-uji-123")
    assert db.execute("SELECT COUNT(*) FROM quarantine WHERE reason_code IS NULL OR source!='BATCH'").fetchone()[0] == 0
    assert db.execute("SELECT DISTINCT review_status FROM quarantine").fetchall() == [("PENDING",)]


def test_late_device_registration_resolves_quarantine(env, db):
    etl.run_pipeline(db, token="token-uji-123")
    dev = db.execute("SELECT device_id FROM quarantine WHERE reason_code='UNREGISTERED_DEVICE' LIMIT 1").fetchone()[0]
    db.execute("INSERT INTO meta.devices VALUES(?, 'R101', 'ACTIVE')", (dev,)); db.commit()
    try:
        r = etl.run_pipeline(db, token="token-uji-123")
        assert r["stats"]["new_clean"] >= 1
        assert db.execute("SELECT COUNT(*) FROM quarantine WHERE review_status='RESOLVED'").fetchone()[0] >= 1
    finally:
        db.execute("DELETE FROM meta.devices WHERE device_id=?", (dev,)); db.commit()


# ---------------- failure handling ----------------
def test_timeout_is_retried_then_fails_cleanly(env, db):
    etl.run_pipeline(db, token="token-uji-123")
    clean_before = db.execute("SELECT COUNT(*) FROM clean_readings").fetchone()[0]
    sleeps = []
    res = etl.run_pipeline(db, token="token-uji-123", mode="timeout", sleep=sleeps.append)
    assert res is None
    assert sleeps == [1, 2, 4]                                    # backoff eksponensial 3x retry
    st = db.execute("SELECT status, error FROM run_metrics ORDER BY started_at DESC LIMIT 1").fetchone()
    assert st[0] == "FAILED"
    assert db.execute("SELECT COUNT(*) FROM audit_log WHERE step='FETCH' AND level='WARNING'").fetchone()[0] == 3
    assert db.execute("SELECT COUNT(*) FROM clean_readings").fetchone()[0] == clean_before   # data lama utuh


def test_server_error_is_retried(env, db):
    sleeps = []
    assert etl.run_pipeline(db, token="token-uji-123", mode="server_error", sleep=sleeps.append) is None
    assert sleeps == [1, 2, 4]


def test_wrong_token_fails_fast_without_retry(env, db):
    sleeps = []
    assert etl.run_pipeline(db, token="salah", sleep=sleeps.append) is None
    assert sleeps == []
    assert db.execute("SELECT COUNT(*) FROM audit_log WHERE step='AUTH' AND level='ERROR'").fetchone()[0] == 1
    assert db.execute("SELECT COUNT(*) FROM clean_readings").fetchone()[0] == 0


def test_extract_is_idempotent_per_run(env, db):
    run = etl.start_run(db)
    n1 = etl.extract(db, run, "token-uji-123")
    n2 = etl.extract(db, run, "token-uji-123")                    # mis. retry task di orkestrator
    assert n1 == n2 == db.execute("SELECT COUNT(*) FROM raw_staging WHERE run_id=?", (run,)).fetchone()[0]
