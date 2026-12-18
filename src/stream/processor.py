"""Stream processor: validasi -> dedup -> simpan -> tumbling-window aggregation.

Dipisah dari transport MQTT supaya logikanya dapat diuji tanpa broker.
Windowing: jendela tetap (tumbling) berdasarkan EVENT TIME (recorded_at), lebar WINDOW_SECONDS.
"""
import json, threading, time
from collections import OrderedDict
from datetime import datetime
from src import config
from src.common import db as dbm
from src.common.validation import check, check_device

SEEN_MAX = 200_000


def window_start(ts: datetime, width: int) -> str:
    epoch = int(ts.timestamp())
    return datetime.fromtimestamp(epoch - epoch % width).isoformat(timespec="seconds")


class StreamProcessor:
    def __init__(self, db, width=None, clock=datetime.now):
        self.db, self.width, self.clock = db, width or config.WINDOW_SECONDS(), clock
        self.lock = threading.Lock()
        self.devices, self.statuses = {}, {}
        for did, room, st in db.execute("SELECT device_id, room_id, status FROM meta.devices"):
            self.devices[did], self.statuses[did] = room, st
        self.seen = OrderedDict()           # event_id -> payload (deteksi duplikat / konflik)
        self.raw_buf, self.touched = [], set()
        self.reset_counters()

    def reset_counters(self):
        self.c = dict(events=0, valid=0, quarantined=0, duplicates=0, lat_sum=0.0, t0=time.perf_counter())

    # ---- satu pesan ----
    def handle(self, payload, received_at=None):
        with self.lock:
            self._handle(payload, received_at)

    def _handle(self, payload, received_at):
        now = received_at or self.clock()
        text = payload.decode("utf-8", "replace") if isinstance(payload, (bytes, bytearray)) else str(payload)
        self.raw_buf.append((now.isoformat(timespec="milliseconds"), text))
        self.c["events"] += 1
        try:
            r = json.loads(text)
            if not isinstance(r, dict):
                raise ValueError("bukan objek")
        except ValueError:
            self._quarantine({"event_id": None, "temperature": None, "recorded_at": None},
                             "PAYLOAD_INVALID", text[:120]); return
        r = {k: r.get(k) for k in ("event_id", "device_id", "recorded_at", "temperature")}

        key, sig = r["event_id"], (r["device_id"], r["recorded_at"], r["temperature"])
        if key and key in self.seen:                                   # 1) dedup / konflik
            if self.seen[key] == sig:
                self.c["duplicates"] += 1
            else:
                self._quarantine(r, "CONFLICT", f"{key} muncul lagi dengan nilai berbeda")
            return
        if key:
            self.seen[key] = sig
            if len(self.seen) > SEEN_MAX:
                self.seen.popitem(last=False)

        code = check(r, now); detail = code                            # 2) validasi
        if not code:
            code, detail = check_device(r["device_id"], self.devices, self.statuses)
        if code:
            self._quarantine(r, code, detail); return

        ts = datetime.fromisoformat(r["recorded_at"]).replace(tzinfo=None)   # 3) simpan + window
        ws = window_start(ts, self.width)
        lat = max((now - ts).total_seconds() * 1000, 0.0)
        cur = self.db.execute("INSERT OR IGNORE INTO clean_stream VALUES(?,?,?,?,?,?,?)",
                              (key, r["device_id"], self.devices[r["device_id"]], r["recorded_at"],
                               float(r["temperature"]), ws, lat))
        if cur.rowcount == 0:                                          # sudah ada (mis. setelah restart)
            self.c["duplicates"] += 1
            return
        self.c["valid"] += 1
        self.c["lat_sum"] += lat
        self.touched.add(ws)

    def _quarantine(self, r, code, detail):
        dbm.quarantine(self.db, "STREAM", None, r, code, detail)
        self.c["quarantined"] += 1

    # ---- tulis hasil window + metrik ----
    def flush(self):
        with self.lock:
            c = self.c
            if self.raw_buf:
                self.db.executemany("INSERT INTO raw_stream(received_at,payload) VALUES(?,?)", self.raw_buf)
                self.raw_buf = []
            if self.touched:
                marks = ",".join("?" * len(self.touched))
                self.db.execute(f"""INSERT OR REPLACE INTO stream_agg
                    SELECT room_id, window_start, COUNT(*), ROUND(AVG(temperature),2),
                           MIN(temperature), MAX(temperature)
                    FROM clean_stream WHERE window_start IN ({marks}) GROUP BY room_id, window_start""",
                    list(self.touched))
                self.touched = set()
            if c["events"]:
                el = max(time.perf_counter() - c["t0"], 1e-6)
                self.db.execute("""INSERT INTO stream_metrics(events,valid,quarantined,duplicates,avg_latency_ms,
                                   throughput_eps) VALUES(?,?,?,?,?,?)""",
                                (c["events"], c["valid"], c["quarantined"], c["duplicates"],
                                 round(c["lat_sum"] / c["valid"], 1) if c["valid"] else None,
                                 round(c["events"] / el, 1)))
            self.db.commit()
            out = dict(c)
            self.reset_counters()
            return out
