"""Functional + data quality test jalur stream; integrasi MQTT memakai broker mosquitto sementara."""
import json, os, subprocess, sys, time
from datetime import datetime
from src.stream.processor import StreamProcessor, window_start
from src.stream import producer

NOW = datetime(2026, 12, 3, 10, 5, 0)


def active_devices(db):
    return [r[0] for r in db.execute("SELECT device_id FROM meta.devices WHERE status='ACTIVE' ORDER BY 1")]


def ev(eid, dev, ts, temp):
    return json.dumps({"event_id": eid, "device_id": dev, "recorded_at": ts, "temperature": temp})


def test_window_start():
    assert window_start(datetime(2026, 12, 3, 10, 0, 59), 60) == "2026-12-03T10:00:00"
    assert window_start(datetime(2026, 12, 3, 10, 1, 0), 60) == "2026-12-03T10:01:00"


def test_tumbling_window_aggregation(env, db):
    p = StreamProcessor(db, width=60)
    d = active_devices(db)[0]
    room = db.execute("SELECT room_id FROM meta.devices WHERE device_id=?", (d,)).fetchone()[0]
    for i, (ts, t) in enumerate([("2026-12-03T10:00:05", 20.0), ("2026-12-03T10:00:30", 30.0),
                                 ("2026-12-03T10:01:10", 25.0)]):
        p.handle(ev(f"X{i}", d, ts, t), NOW)
    p.flush()
    rows = db.execute("SELECT window_start,n,avg_temp,min_temp,max_temp FROM stream_agg WHERE room_id=? "
                      "ORDER BY 1", (room,)).fetchall()
    assert rows == [("2026-12-03T10:00:00", 2, 25.0, 20.0, 30.0), ("2026-12-03T10:01:00", 1, 25.0, 25.0, 25.0)]


def test_duplicate_conflict_and_invalid_are_handled(env, db):
    p = StreamProcessor(db, width=60)
    d = active_devices(db)[0]
    inactive = db.execute("SELECT device_id FROM meta.devices WHERE status='INACTIVE' LIMIT 1").fetchone()[0]
    msgs = [ev("A", d, "2026-12-03T10:00:05", 22.0),
            ev("A", d, "2026-12-03T10:00:05", 22.0),             # duplikat identik
            ev("A", d, "2026-12-03T10:00:05", 29.0),             # konflik
            ev("B", d, "2026-12-03T10:00:06", 99.9),             # di luar rentang
            ev("C", "D999", "2026-12-03T10:00:07", 22.0),        # perangkat tak terdaftar
            ev("D", inactive, "2026-12-03T10:00:08", 22.0),      # perangkat nonaktif
            ev("E", d, "2026-12-03T10:00:09", "ERR"),            # bukan angka
            "{bukan json", "[1,2,3]"]                            # payload rusak
    for m in msgs:
        p.handle(m, NOW)
    s = p.flush()
    assert s["events"] == 9 and s["valid"] == 1 and s["duplicates"] == 1 and s["quarantined"] == 7
    assert s["events"] == s["valid"] + s["duplicates"] + s["quarantined"]             # rekonsiliasi
    codes = dict(db.execute("SELECT reason_code, COUNT(*) FROM quarantine WHERE source='STREAM' GROUP BY 1"))
    assert codes == {"CONFLICT": 1, "TEMP_OUT_OF_RANGE": 1, "UNREGISTERED_DEVICE": 1, "INACTIVE_DEVICE": 1,
                     "TEMP_NOT_NUMBER": 1, "PAYLOAD_INVALID": 2}
    assert db.execute("SELECT COUNT(*) FROM raw_stream").fetchone()[0] == 9           # raw tetap lengkap
    assert db.execute("SELECT COUNT(*) FROM stream_metrics").fetchone()[0] == 1


def test_restart_does_not_double_count(env, db):
    d = active_devices(db)[0]
    p1 = StreamProcessor(db); p1.handle(ev("R1", d, "2026-12-03T10:00:05", 22.0), NOW); p1.flush()
    p2 = StreamProcessor(db); p2.handle(ev("R1", d, "2026-12-03T10:00:05", 22.0), NOW)     # setelah restart
    assert p2.flush()["duplicates"] == 1
    assert db.execute("SELECT COUNT(*) FROM clean_stream").fetchone()[0] == 1


def test_generator_produces_expected_fault_mix(env):
    evs = list(producer.generate_events(4000, seed=3))
    bad = sum(1 for e in evs if e["temperature"] in (None, "ERR", 99.9, -15.0, 85.0) or e["recorded_at"] == "bukan-tanggal")
    assert 0.03 < bad / len(evs) < 0.12


def test_mqtt_end_to_end(env, db, broker):
    """Integrasi: producer -> broker MQTT (auth) -> consumer -> warehouse."""
    e = dict(os.environ, MQTT_HOST="127.0.0.1", MQTT_PORT=str(broker["port"]), MQTT_USER=broker["user"],
             MQTT_PASSWORD=broker["password"], STOP_AFTER="7", FLUSH_SECONDS="1")
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    cons = subprocess.Popen([sys.executable, "-m", "src.stream.consumer"], cwd=root, env=e,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    time.sleep(2.5)
    subprocess.run([sys.executable, "-m", "src.stream.producer", "--count", "60", "--interval", "0.01",
                    "--seed", "5"], cwd=root, env=e, check=True, capture_output=True)
    cons.wait(30)
    time.sleep(0.5)
    con = __import__("sqlite3").connect(os.path.join(env["dir"], "warehouse.db"))
    raw = con.execute("SELECT COUNT(*) FROM raw_stream").fetchone()[0]
    valid = con.execute("SELECT COUNT(*) FROM clean_stream").fetchone()[0]
    quar = con.execute("SELECT COUNT(*) FROM quarantine WHERE source='STREAM'").fetchone()[0]
    dup = sum(r[0] for r in con.execute("SELECT duplicates FROM stream_metrics"))
    assert raw == 60 and raw == valid + quar + dup
    assert con.execute("SELECT COUNT(*) FROM stream_agg").fetchone()[0] > 0
