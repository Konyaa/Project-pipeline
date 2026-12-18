"""Batch ETL: REST API berhalaman  ->  raw_staging  ->  validasi/dedup/join metadata  ->  clean_readings.

Tiga tahap dipisah (extract, transform_load, report) agar dapat dijadikan task terpisah
di orkestrator (Prefect) maupun dijalankan berurutan lewat CLI.
Semua tahap idempoten: menjalankan ulang tidak menggandakan data.
"""
import json, os, sys, time, uuid
from datetime import datetime
import requests
from src import config
from src.common import db as dbm
from src.common.validation import check, check_device


class AuthError(Exception):
    """Token ditolak (401/403). Tidak boleh di-retry."""


class FetchError(ConnectionError):
    """Sumber data tidak dapat dijangkau setelah semua retry."""


class ReconcileError(Exception):
    """Jumlah baris tidak cocok (raw != clean + karantina + duplikat + sudah ada)."""


# ---------------------------------------------------------------- Extract
def call_api(page, token, mode="ok"):
    try:
        with requests.Session() as s:
            s.trust_env = False
            r = s.get(f"{config.API_BASE_URL()}/readings",
                      params={"page": page, "page_size": config.API_PAGE_SIZE(), "simulate": mode},
                      headers={"Authorization": f"Bearer {token}"}, timeout=config.API_TIMEOUT())
    except (requests.Timeout, requests.ConnectionError) as e:
        raise FetchError(f"{type(e).__name__}: {str(e)[:80]}")
    if r.status_code in (401, 403):
        raise AuthError(str(r.status_code))
    if r.status_code >= 500:
        raise FetchError(f"server error {r.status_code}")
    r.raise_for_status()
    return r.json()["items"]


def start_run(db, mode="ok", run_id=None):
    run = run_id or uuid.uuid4().hex[:8]
    db.execute("INSERT OR REPLACE INTO run_metrics(run_id,started_at,status) VALUES(?,?, 'RUNNING')",
               (run, datetime.now().isoformat(timespec="milliseconds")))
    dbm.log(db, run, "RUN_START", "INFO", f"run {run}, mode={mode}")
    return run


def finish_run(db, run, status, stats=None, error=None):
    started = datetime.fromisoformat(db.execute("SELECT started_at FROM run_metrics WHERE run_id=?",
                                                (run,)).fetchone()[0])
    now = datetime.now()
    dur = max((now - started).total_seconds(), 1e-6)
    s = stats or {}
    raw = s.get("raw")
    db.execute("""UPDATE run_metrics SET finished_at=?, status=?, duration_s=?, rows_raw=?, rows_new_clean=?,
                  rows_quarantined=?, rows_duplicate=?, rows_existing=?, throughput_rps=?, error=? WHERE run_id=?""",
               (now.isoformat(timespec="milliseconds"), status, round(dur, 3), raw, s.get("new_clean"),
                s.get("quarantined"), s.get("dup"), s.get("existing"),
                round(raw / dur, 1) if raw else None, error, run))
    dbm.log(db, run, "RUN_END", "INFO" if status == "SUCCESS" else "ERROR", f"status={status}", raw)


def extract(db, run, token=None, mode="ok", retries=3, sleep=time.sleep, max_pages=100000):
    """Ambil semua halaman API ke raw_staging. Idempoten per run_id (hapus sisa percobaan lama)."""
    token = config.API_TOKEN() if token is None else token
    db.execute("DELETE FROM raw_staging WHERE run_id=?", (run,))
    total, page = 0, 1
    while page <= max_pages:
        for attempt in range(retries + 1):
            try:
                data = call_api(page, token, mode)
                break
            except AuthError:
                dbm.log(db, run, "AUTH", "ERROR", "AUTH_FAILED (401/403), tidak di-retry")
                raise
            except FetchError as e:
                if attempt == retries:
                    dbm.log(db, run, "FETCH", "ERROR", f"gagal hal {page} setelah {retries}x retry: {e}")
                    raise
                dbm.log(db, run, "FETCH", "WARNING", f"gagal hal {page} ({e}), retry {attempt + 1}/{retries}")
                sleep(2 ** attempt)                    # 1s, 2s, 4s
        if not data:
            if page == 1:
                dbm.log(db, run, "FETCH", "WARNING", "halaman 1 kosong, sumber mungkin bermasalah")
            break
        db.executemany("INSERT INTO raw_staging VALUES(?,?,?,?,?,?)",
                       [(run, page, r["event_id"], r["device_id"], r["recorded_at"], r["temperature"])
                        for r in data])
        total += len(data)
        page += 1
    else:
        dbm.log(db, run, "FETCH", "ERROR", "melewati max_pages, fetch dihentikan")
    db.commit()
    dbm.log(db, run, "FETCH", "INFO", f"{page - 1} halaman berisi", total)
    return total


# ---------------------------------------------------------------- Transform + Load
def transform_load(db, run):
    """Dedup -> validasi -> join metadata -> load (upsert) ke clean_readings / quarantine."""
    cur = db.execute("""SELECT source_page, event_id, device_id, recorded_at, temperature
                        FROM raw_staging WHERE run_id=? ORDER BY rowid""", (run,))
    rows = [dict(zip(("source_page", "event_id", "device_id", "recorded_at", "temperature"), r))
            for r in cur.fetchall()]
    devices, statuses = {}, {}
    for did, room, st in db.execute("SELECT device_id, room_id, status FROM meta.devices"):
        devices[did], statuses[did] = room, st

    ids = [r["event_id"] for r in rows if r["event_id"]]
    existing_clean = {x[0] for x in db.execute(
        "SELECT event_id FROM clean_readings WHERE event_id IN (SELECT event_id FROM raw_staging WHERE run_id=?)",
        (run,))}
    existing_q = {}
    for eid, code in db.execute("""SELECT event_id, reason_code FROM quarantine WHERE source='BATCH'
        AND review_status='PENDING' AND event_id IN (SELECT event_id FROM raw_staging WHERE run_id=?)""", (run,)):
        existing_q.setdefault(eid, set()).add(code)

    st = {"raw": len(rows), "new_clean": 0, "quarantined": 0, "dup": 0, "existing": 0}
    seen, unique = {}, []
    for r in rows:                                        # 1) deduplikasi dalam satu run
        key = r["event_id"]
        payload = (r["device_id"], r["recorded_at"], r["temperature"])
        if key and key in seen:
            if seen[key] == payload:
                st["dup"] += 1
                dbm.log(db, run, "DEDUP", "INFO", f"duplikat {key} dibuang", echo=False)
            else:
                if "CONFLICT" in existing_q.get(key, ()):
                    st["existing"] += 1
                else:
                    dbm.quarantine(db, "BATCH", run, r, "CONFLICT", f"{key} muncul lagi dengan nilai berbeda")
                    st["quarantined"] += 1
                    dbm.log(db, run, "DEDUP", "WARNING", f"CONFLICT {key}", echo=False)
            continue
        if key:
            seen[key] = payload
        unique.append(r)

    new_clean = []
    now = datetime.now()
    for r in unique:                                      # 2) validasi  3) join metadata
        if r["event_id"] in existing_clean:
            st["existing"] += 1
            continue
        code = check(r, now); detail = code
        if not code:
            code, detail = check_device(r["device_id"], devices, statuses)
        if code:
            if code in existing_q.get(r["event_id"], ()):
                st["existing"] += 1
                continue
            dbm.quarantine(db, "BATCH", run, r, code, detail)
            st["quarantined"] += 1
            dbm.log(db, run, "QUARANTINE", "WARNING", f"{r['event_id']} -> {code}", echo=False)
        else:
            new_clean.append((r["event_id"], r["device_id"], devices[r["device_id"]],
                              r["recorded_at"], float(r["temperature"])))
            if r["event_id"] in existing_q:               # sebelumnya dikarantina, kini valid
                db.execute("UPDATE quarantine SET review_status='RESOLVED' WHERE source='BATCH' AND event_id=?",
                           (r["event_id"],))
    db.executemany("INSERT OR IGNORE INTO clean_readings VALUES(?,?,?,?,?)", new_clean)  # load (upsert)
    st["new_clean"] = len(new_clean)
    db.commit()

    ok = st["raw"] == st["new_clean"] + st["quarantined"] + st["dup"] + st["existing"]
    dbm.log(db, run, "RECONCILE", "INFO" if ok else "ERROR",
            f"raw={st['raw']} baru_valid={st['new_clean']} karantina={st['quarantined']} "
            f"duplikat={st['dup']} sudah_ada={st['existing']} -> {'OK' if ok else 'TIDAK COCOK'}")
    st["reconciled"] = ok
    return st


def report(db):
    """Rata-rata suhu per ruang dari data valid (join ke metadata.rooms)."""
    return db.execute("""SELECT c.room_id, r.room_name, COUNT(*), ROUND(AVG(c.temperature),2)
                         FROM clean_readings c JOIN meta.rooms r ON r.room_id = c.room_id
                         GROUP BY c.room_id ORDER BY c.room_id""").fetchall()


def run_pipeline(db, token=None, mode="ok", sleep=time.sleep, retries=3):
    """Jalankan semua tahap berurutan (dipakai CLI dan pengujian)."""
    run = start_run(db, mode)
    try:
        extract(db, run, token, mode, retries, sleep)
    except AuthError:
        finish_run(db, run, "FAILED", error="AUTH_FAILED"); return None
    except FetchError as e:
        finish_run(db, run, "FAILED", error=str(e)[:200]); return None
    stats = transform_load(db, run)
    if not stats["reconciled"]:
        finish_run(db, run, "FAILED", stats, "RECONCILE_MISMATCH"); return None
    finish_run(db, run, "SUCCESS", stats)
    return {"run_id": run, "stats": stats, "report": report(db)}


# ---------------------------------------------------------------- Tampilan CLI + verifikasi
def tabel(db, judul, sql, limit=8):
    cur = db.execute(sql); cols, rows = [d[0] for d in cur.description], cur.fetchall()
    print(f"\n=== {judul} ({len(rows)} baris) ===\n" + " | ".join(cols))
    for r in rows[:limit]:
        print(" | ".join("NULL" if v is None else str(v) for v in r))
    if len(rows) > limit:
        print(f"... dan {len(rows) - limit} baris lainnya")


def tampilkan(db):
    tabel(db, "LAPORAN RATA-RATA SUHU PER RUANG", """SELECT c.room_id, r.room_name, COUNT(*) AS n,
        ROUND(AVG(c.temperature),2) AS rata_rata FROM clean_readings c JOIN meta.rooms r
        ON r.room_id=c.room_id GROUP BY c.room_id ORDER BY c.room_id""", limit=50)
    tabel(db, "RINGKASAN KARANTINA", "SELECT reason_code, COUNT(*) AS jumlah FROM quarantine WHERE source='BATCH' GROUP BY reason_code")
    tabel(db, "SEBELUM vs SESUDAH", """SELECT (SELECT COUNT(*) FROM raw_staging) AS raw_rows,
        (SELECT COUNT(DISTINCT event_id) FROM raw_staging) AS unik,
        (SELECT COUNT(*) FROM clean_readings) AS clean_rows,
        (SELECT COUNT(*) FROM quarantine WHERE source='BATCH') AS karantina""")
    tabel(db, "METRIK RUN", "SELECT run_id,status,duration_s,rows_raw,throughput_rps FROM run_metrics ORDER BY started_at DESC", 5)


def verifikasi(db, path=None):
    """Bandingkan hasil dengan expected.json. Kembalikan daftar (nama, harapan, hasil, lolos)."""
    path = path or config.path("expected.json")
    exp = json.load(open(path))
    q = dict(db.execute("SELECT reason_code, COUNT(*) FROM quarantine WHERE source='BATCH' GROUP BY reason_code"))
    cek = [("jumlah baris mentah", exp["raw"], db.execute("SELECT COUNT(*) FROM raw_staging").fetchone()[0]),
           ("jumlah data valid", exp["valid"], db.execute("SELECT COUNT(*) FROM clean_readings").fetchone()[0]),
           ("jumlah duplikat", exp["duplicates"], exp["raw"] - db.execute(
               "SELECT COUNT(DISTINCT event_id) FROM raw_staging").fetchone()[0] - q.get("CONFLICT", 0))]
    for k in sorted(set(exp["quarantine"]) | set(q)):
        cek.append((f"karantina {k}", exp["quarantine"].get(k, 0), q.get(k, 0)))
    got = {room: (n, avg) for room, _, n, avg in report(db)}
    out = []
    for nama, e, g in cek:
        out.append((nama, e, g, e == g))
    for room, (n, avg) in sorted(exp["avg"].items()):
        g = got.get(room, (0, None))
        ok = g[0] == n and g[1] is not None and abs(g[1] - avg) <= 0.01
        out.append((f"{room} n / rata-rata", f"{n} / {avg}", f"{g[0]} / {g[1]}", ok))
    return out


def cetak_verifikasi(db):
    if not os.path.exists(config.path("expected.json")):
        return print("\n(expected.json tidak ada, verifikasi dilewati)")
    res = verifikasi(db)
    print("\n=== VERIFIKASI vs KUNCI JAWABAN (expected.json) ===")
    for nama, e, g, ok in res:
        print(f"{'PASS' if ok else 'FAIL'}  {nama}: harapan={e} hasil={g}")
    gagal = sum(not r[3] for r in res)
    print(f"\n{'SEMUA LOLOS' if not gagal else str(gagal) + ' PEMERIKSAAN GAGAL'} ({len(res)} pemeriksaan)")


if __name__ == "__main__":
    skenario = sys.argv[1] if len(sys.argv) > 1 else "normal"
    reset = "--reset" in sys.argv
    kw = {"normal": {}, "timeout": {"mode": "timeout"}, "server_error": {"mode": "server_error"},
          "auth": {"token": config.API_TOKEN() + "-salah"}}[skenario]
    wh = config.path("warehouse.db")
    if reset:
        for suf in ("", "-wal", "-shm"):
            if os.path.exists(wh + suf):
                os.remove(wh + suf)
    db = dbm.connect()
    hasil = run_pipeline(db, **kw)
    if hasil is None:
        print("\nRUN GAGAL (lihat audit_log). Data valid sebelumnya tidak berubah.")
        sys.exit(1)
    tampilkan(db)
    cetak_verifikasi(db)
