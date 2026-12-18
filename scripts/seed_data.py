"""Pembangkit data sintetis suhu ruang (sumber API + metadata + kunci jawaban).

Contoh:  python scripts/seed_data.py [jumlah_ruang] [jumlah_baris] [seed]
Hasil  :  data/metadata.db, data/source.db, data/expected.json
"""
import json, os, random, sqlite3, sys
from datetime import datetime, timedelta

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from src import config  # noqa: E402


def generate(n_rooms=10, n_readings=1000, seed=42, out_dir=None):
    rnd = random.Random(seed)
    out = out_dir or config.data_dir()
    os.makedirs(out, exist_ok=True)
    P = lambda f: os.path.join(out, f)
    for f in ("metadata.db", "source.db", "expected.json"):
        if os.path.exists(P(f)):
            os.remove(P(f))

    # ---- metadata (database terpisah dari API) ----
    meta = sqlite3.connect(P("metadata.db"))
    meta.executescript("""
    CREATE TABLE rooms(room_id TEXT PRIMARY KEY, room_name TEXT, floor INT);
    CREATE TABLE devices(device_id TEXT PRIMARY KEY, room_id TEXT REFERENCES rooms, status TEXT);
    """)
    devices, base, room_of, inactive = [], {}, {}, set()
    for i in range(1, n_rooms + 1):
        rid = f"R{100 + i}"
        meta.execute("INSERT INTO rooms VALUES(?,?,?)", (rid, f"Ruang {rid}", 1 + (i - 1) // 5))
        base[rid] = round(rnd.uniform(22, 30), 1)
        for _ in range(rnd.randint(2, 3)):
            did = f"D{len(devices) + 1:03d}"
            devices.append(did)
            room_of[did] = rid
    inactive = set(rnd.sample(devices, max(1, len(devices) // 10)))
    for did in devices:
        meta.execute("INSERT INTO devices VALUES(?,?,?)",
                     (did, room_of[did], "INACTIVE" if did in inactive else "ACTIVE"))
    meta.commit(); meta.close()

    # ---- pembacaan ----
    day, rows = datetime(2026, 11, 10), []
    for n in range(1, n_readings + 1):
        r, kind = rnd.random(), "VALID"
        dev = rnd.choice(devices)
        temp = round(rnd.gauss(base[room_of[dev]], 1.5), 1)
        ts = (day + timedelta(seconds=rnd.randint(0, 86399))).isoformat()
        if   r < 0.03: kind, dev = "UNREGISTERED_DEVICE", f"D9{rnd.randint(0, 99):02d}"
        elif r < 0.05: kind, temp = "TEMP_OUT_OF_RANGE", rnd.choice([99.9, -15.0, 85.0, 60.5, -5.0])
        elif r < 0.07: kind, temp = "TEMP_MISSING", None
        elif r < 0.08: kind, temp = "TEMP_NOT_NUMBER", "ERR"
        elif r < 0.09: kind, ts = "TIMESTAMP_INVALID", "bukan-tanggal"
        elif r < 0.10: kind, ts = "TIMESTAMP_FUTURE", "2099-01-01T00:00:00"
        if kind == "VALID" and dev in inactive:
            kind = "INACTIVE_DEVICE"
        rows.append({"event_id": f"E{n:06d}", "device_id": dev, "kind": kind,
                     "recorded_at": ts, "temperature": temp})

    final = list(rows)
    n_dup = int(n_readings * 0.05)           # salinan identik, disisipkan SETELAH aslinya
    for _ in range(n_dup):
        src = rnd.choice(rows)
        final.insert(rnd.randint(final.index(src) + 1, len(final)), dict(src))

    n_conf = max(1, int(n_readings * 0.005))  # event_id sama, nilai berbeda (CONFLICT)
    valid_rows = [x for x in rows if x["kind"] == "VALID"]
    for src in rnd.sample(valid_rows, min(n_conf, len(valid_rows))):
        c = dict(src, temperature=round(src["temperature"] + 3.3, 1), kind="CONFLICT")
        final.insert(rnd.randint(final.index(src) + 1, len(final)), c)
    n_conf = sum(1 for x in final if x["kind"] == "CONFLICT")

    src_db = sqlite3.connect(P("source.db"))
    src_db.execute("""CREATE TABLE api_readings(id INTEGER PRIMARY KEY AUTOINCREMENT,
                      event_id TEXT, device_id TEXT, recorded_at TEXT, temperature)""")
    src_db.executemany("INSERT INTO api_readings(event_id,device_id,recorded_at,temperature) VALUES(?,?,?,?)",
                       [(x["event_id"], x["device_id"], x["recorded_at"], x["temperature"]) for x in final])
    src_db.commit(); src_db.close()

    per_room, q = {}, {}
    for x in rows:
        if x["kind"] == "VALID":
            per_room.setdefault(room_of[x["device_id"]], []).append(x["temperature"])
        else:
            q[x["kind"]] = q.get(x["kind"], 0) + 1
    if n_conf:
        q["CONFLICT"] = n_conf
    expected = {"raw": len(final), "duplicates": n_dup, "valid": sum(len(v) for v in per_room.values()),
                "quarantine": q,
                "avg": {k: [len(v), round(sum(v) / len(v), 2)] for k, v in per_room.items()}}
    json.dump(expected, open(P("expected.json"), "w"), indent=1)
    return expected


if __name__ == "__main__":
    a = sys.argv
    exp = generate(int(a[1]) if len(a) > 1 else 10, int(a[2]) if len(a) > 2 else 1000,
                   int(a[3]) if len(a) > 3 else 42)
    print(f"data dibangkitkan: raw={exp['raw']} valid={exp['valid']} duplikat={exp['duplicates']} "
          f"karantina={exp['quarantine']}")
