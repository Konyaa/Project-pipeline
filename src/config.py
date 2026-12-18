"""Konfigurasi terpusat. Semua nilai sensitif dibaca dari environment / file .env."""
import os
from dotenv import load_dotenv

load_dotenv()


def _env(name, default=None):
    return os.environ.get(name, default)


def data_dir():
    d = _env("DATA_DIR", "./data")
    os.makedirs(d, exist_ok=True)
    return d


def path(name):
    return os.path.join(data_dir(), name)


API_BASE_URL = lambda: _env("API_BASE_URL", "http://127.0.0.1:8000")
API_PAGE_SIZE = lambda: int(_env("API_PAGE_SIZE", "50"))
API_TIMEOUT = lambda: float(_env("API_TIMEOUT", "2"))
API_TOKEN = lambda: _env("API_TOKEN", "")

MQTT_HOST = lambda: _env("MQTT_HOST", "127.0.0.1")
MQTT_PORT = lambda: int(_env("MQTT_PORT", "1883"))
MQTT_USER = lambda: _env("MQTT_USER", "")
MQTT_PASSWORD = lambda: _env("MQTT_PASSWORD", "")
MQTT_TOPIC = lambda: _env("MQTT_TOPIC", "suhu/readings")

WINDOW_SECONDS = lambda: int(_env("WINDOW_SECONDS", "60"))
PRODUCER_INTERVAL = lambda: float(_env("PRODUCER_INTERVAL", "0.5"))
