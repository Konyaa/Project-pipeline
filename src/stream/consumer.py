"""Konsumen MQTT -> StreamProcessor. Flush hasil window + metrik tiap FLUSH_SECONDS."""
import os, sys, threading, time
import paho.mqtt.client as mqtt
from src import config
from src.common import db as dbm
from src.stream.processor import StreamProcessor

FLUSH_SECONDS = float(os.environ.get("FLUSH_SECONDS", "2"))


def main(stop_after=None):
    db = dbm.connect(check_same_thread=False)
    proc = StreamProcessor(db)
    failed = threading.Event()

    c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="consumer-suhu")
    if config.MQTT_USER():
        c.username_pw_set(config.MQTT_USER(), config.MQTT_PASSWORD())

    def on_connect(client, userdata, flags, rc, props=None):
        if rc.is_failure:
            dbm.log(db, None, "STREAM", "ERROR", f"koneksi MQTT ditolak: {rc}")
            failed.set(); return
        client.subscribe(config.MQTT_TOPIC(), qos=1)
        dbm.log(db, None, "STREAM", "INFO", f"terhubung, subscribe {config.MQTT_TOPIC()}")

    c.on_connect = on_connect
    c.on_message = lambda cl, ud, m: proc.handle(m.payload)
    c.reconnect_delay_set(1, 10)
    c.connect_async(config.MQTT_HOST(), config.MQTT_PORT(), 30)
    c.loop_start()
    t0 = time.time()
    try:
        while not failed.is_set():
            time.sleep(FLUSH_SECONDS)
            s = proc.flush()
            if s["events"]:
                print(f"[stream] events={s['events']} valid={s['valid']} karantina={s['quarantined']} "
                      f"duplikat={s['duplicates']}", flush=True)
            if stop_after and time.time() - t0 > stop_after:
                break
    except KeyboardInterrupt:
        pass
    finally:
        proc.flush(); c.loop_stop(); c.disconnect()
    return 1 if failed.is_set() else 0


if __name__ == "__main__":
    sys.exit(main(float(os.environ["STOP_AFTER"]) if os.environ.get("STOP_AFTER") else None))
