"""Skema warehouse, koneksi, audit log, dan metrik. SQLite (mode WAL) dipakai
karena volume data kecil-menengah dan tanpa server tambahan."""
import sqlite3
from src import config

SCHEMA = """
-- ===== RAW LAYER =====
CREATE TABLE IF NOT EXISTS raw_staging(          -- hasil fetch batch apa adanya
    run_id TEXT, source_page INT, event_id TEXT, device_id TEXT, recorded_at TEXT, temperature TEXT);
CREATE INDEX IF NOT EXISTS ix_raw_run ON raw_staging(run_id);
CREATE TABLE IF NOT EXISTS raw_stream(           -- pesan MQTT apa adanya
    msg_id INTEGER PRIMARY KEY AUTOINCREMENT, received_at TEXT, payload TEXT);

-- ===== PROCESSED LAYER =====
CREATE TABLE IF NOT EXISTS clean_readings(       -- data valid dari batch
    event_id TEXT PRIMARY KEY, device_id TEXT, room_id TEXT, recorded_at TEXT, temperature REAL);
CREATE TABLE IF NOT EXISTS clean_stream(         -- data valid dari stream
    event_id TEXT PRIMARY KEY, device_id TEXT, room_id TEXT, recorded_at TEXT, temperature REAL,
    window_start TEXT, latency_ms REAL);
CREATE INDEX IF NOT EXISTS ix_cs_window ON clean_stream(room_id, window_start);
CREATE TABLE IF NOT EXISTS stream_agg(           -- hasil windowing (tumbling window)
    room_id TEXT, window_start TEXT, n INT, avg_temp REAL, min_temp REAL, max_temp REAL,
    PRIMARY KEY(room_id, window_start));

-- ===== QUALITY / OPS =====
CREATE TABLE IF NOT EXISTS quarantine(
    q_id INTEGER PRIMARY KEY AUTOINCREMENT, source TEXT, run_id TEXT, event_id TEXT, device_id TEXT,
    recorded_at_raw TEXT, temperature_raw TEXT, reason_code TEXT, reason_detail TEXT, source_page INT,
    quarantined_at TEXT DEFAULT CURRENT_TIMESTAMP, review_status TEXT DEFAULT 'PENDING');
CREATE INDEX IF NOT EXISTS ix_q_event ON quarantine(event_id, source);
CREATE TABLE IF NOT EXISTS audit_log(
    log_id INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT, step TEXT, level TEXT,
    message TEXT, record_count INT, created_at TEXT DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE IF NOT EXISTS run_metrics(          -- metrik tiap run batch
    run_id TEXT PRIMARY KEY, started_at TEXT, finished_at TEXT, status TEXT, duration_s REAL,
    rows_raw INT, rows_new_clean INT, rows_quarantined INT, rows_duplicate INT, rows_existing INT,
    throughput_rps REAL, error TEXT);
CREATE TABLE IF NOT EXISTS stream_metrics(       -- metrik stream per interval flush
    ts TEXT DEFAULT CURRENT_TIMESTAMP, events INT, valid INT, quarantined INT, duplicates INT,
    avg_latency_ms REAL, throughput_eps REAL);
"""


def connect(db_path=None, attach_meta=True, timeout=30, check_same_thread=True):
    db = sqlite3.connect(db_path or config.path("warehouse.db"), timeout=timeout,
                         check_same_thread=check_same_thread)
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA busy_timeout=30000")
    db.executescript(SCHEMA)
    if attach_meta:
        db.execute("ATTACH DATABASE ? AS meta", (config.path("metadata.db"),))
    return db


def connect_readonly(db_path=None):
    """Koneksi read-only untuk dashboard (kontrol akses: dashboard tidak boleh menulis)."""
    p = db_path or config.path("warehouse.db")
    return sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=30)


def log(db, run, step, level, msg, n=None, echo=True):
    db.execute("INSERT INTO audit_log(run_id,step,level,message,record_count) VALUES(?,?,?,?,?)",
               (run, step, level, msg, n))
    db.commit()
    if echo:
        print(f"[{level:7}] {step:12} {msg}" + (f" ({n})" if n is not None else ""), flush=True)


def quarantine(db, source, run, r, code, detail):
    t = r.get("temperature")
    db.execute("""INSERT INTO quarantine(source,run_id,event_id,device_id,recorded_at_raw,temperature_raw,
                  reason_code,reason_detail,source_page) VALUES(?,?,?,?,?,?,?,?,?)""",
               (source, run, r.get("event_id"), r.get("device_id"), r.get("recorded_at"),
                None if t is None else str(t), code, detail, r.get("source_page")))
