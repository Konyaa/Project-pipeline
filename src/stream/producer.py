"""Simulator sensor: menerbitkan pembacaan suhu ke MQTT (dengan kesalahan data yang disengaja).

  python -m src.stream.producer [--count N] [--interval 0.5] [--seed 1]
"""
import argparse, json, random, sqlite3, sys, time
from datetime import datetime
from src import config

FAULTS = [("UNREGISTERED_DEVICE", 0.03), ("TEMP_OUT_OF_RANGE", 0.02), ("TEMP_MISSING", 0.02),
          ("TEMP_NOT_NUMBER", 0.01), ("TIMESTAMP_INVALID", 0.01)]
DUP_RATE = 0.05


def load_devices():
    con = sqlite3.connect(config.path("metadata.db"))
    rows = con.execute("SELECT d.device_id, d.room_id FROM devices d").fetchall()
    con.close()
    return rows


def generate_events(n=None, seed=None, devices=None, now=datetime.now):
    """Generator event (dict). n=None -> tak terbatas."""
    rnd = random.Random(seed)
    devices = devices or load_devices()
    base = {room: rnd.uniform(22, 30) for _, room in devices}
    i, last = 0, None
    while n is None or i < n:
        i += 1
        if last is not None and rnd.random() < DUP_RATE:        # kirim ulang pesan sebelumnya
            yield dict(last); continue
        dev, room = rnd.choice(devices)
        ev = {"event_id": f"S{int(time.time()*1000)}-{i}-{rnd.randint(0, 9999):04d}", "device_id": dev,
              "recorded_at": now().isoformat(timespec="milliseconds"),
              "temperature": round(rnd.gauss(base[room], 1.2), 1)}
        x = rnd.random(); acc = 0
        for kind, p in FAULTS:
            acc += p
            if x < acc:
                if kind == "UNREGISTERED_DEVICE": ev["device_id"] = f"D9{rnd.randint(0, 99):02d}"
                elif kind == "TEMP_OUT_OF_RANGE": ev["temperature"] = rnd.choice([99.9, -15.0, 85.0])
                elif kind == "TEMP_MISSING": ev["temperature"] = None
                elif kind == "TEMP_NOT_NUMBER": ev["temperature"] = "ERR"
                elif kind == "TIMESTAMP_INVALID": ev["recorded_at"] = "bukan-tanggal"
                break
        last = ev
        yield ev


def main():
    import paho.mqtt.client as mqtt
    ap = argparse.ArgumentParser()
    ap.add_argument("--count", type=int, default=None)
    ap.add_argument("--interval", type=float, default=config.PRODUCER_INTERVAL())
    ap.add_argument("--seed", type=int, default=None)
    a = ap.parse_args()
    c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="producer-suhu")
    if config.MQTT_USER():
        c.username_pw_set(config.MQTT_USER(), config.MQTT_PASSWORD())
    for attempt in range(30):                                   # tunggu broker siap
        try:
            c.connect(config.MQTT_HOST(), config.MQTT_PORT(), 30); break
        except OSError as e:
            print(f"broker belum siap ({e}), coba lagi...", flush=True); time.sleep(2)
    else:
        sys.exit("gagal terhubung ke broker")
    c.loop_start()
    sent = 0
    try:
        for ev in generate_events(a.count, a.seed):
            info = c.publish(config.MQTT_TOPIC(), json.dumps(ev), qos=1)
            info.wait_for_publish(5)
            sent += 1
            if sent % 20 == 0:
                print(f"terkirim {sent} pesan", flush=True)
            time.sleep(a.interval)
    except KeyboardInterrupt:
        pass
    finally:
        c.loop_stop(); c.disconnect()
        print(f"selesai, total terkirim: {sent}", flush=True)


if __name__ == "__main__":
    main()
