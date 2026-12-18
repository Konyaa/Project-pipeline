"""Security test: autentikasi API, kontrol akses database, broker MQTT, dan tidak ada credential di repo."""
import os, re, sqlite3, subprocess, sys, time
import pytest
import requests
from fastapi.testclient import TestClient

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def test_source_api_requires_valid_token(env):
    base = os.environ["API_BASE_URL"]
    assert requests.get(f"{base}/readings", timeout=3).status_code == 401
    assert requests.get(f"{base}/readings", headers={"Authorization": "Bearer salah"}, timeout=3).status_code == 401
    assert requests.get(f"{base}/readings", headers={"Authorization": "Bearer "}, timeout=3).status_code == 401
    ok = requests.get(f"{base}/readings", headers={"Authorization": "Bearer token-uji-123"}, timeout=3)
    assert ok.status_code == 200 and len(ok.json()["items"]) > 0


def test_serving_api_requires_key(env, db):
    from src.serving.api import app
    c = TestClient(app)
    assert c.get("/health").status_code == 200
    assert c.get("/rooms/average").status_code == 401
    assert c.get("/rooms/average", headers={"X-API-Key": "salah"}).status_code == 401
    assert c.get("/rooms/average", headers={"X-API-Key": "kunci-uji-456"}).status_code == 200


def test_dashboard_connection_is_read_only(env, db):
    from src.common.db import connect_readonly
    ro = connect_readonly()
    assert ro.execute("SELECT COUNT(*) FROM clean_readings").fetchone() is not None
    for stmt in ("DELETE FROM clean_readings", "DROP TABLE quarantine", "INSERT INTO audit_log(step) VALUES('x')"):
        with pytest.raises(sqlite3.OperationalError):
            ro.execute(stmt)


def test_mqtt_rejects_anonymous_and_wrong_password(env, broker):
    import paho.mqtt.client as mqtt
    def try_connect(user, pw):
        res = {}
        c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
        if user: c.username_pw_set(user, pw)
        c.on_connect = lambda cl, ud, f, rc, p=None: res.update(rc=rc)
        c.connect("127.0.0.1", broker["port"]); c.loop_start()
        for _ in range(30):
            if res: break
            time.sleep(0.1)
        c.loop_stop(); c.disconnect(); return res.get("rc")
    assert try_connect(None, None).is_failure
    assert try_connect(broker["user"], "salah").is_failure
    assert not try_connect(broker["user"], broker["password"]).is_failure


def test_no_hardcoded_secrets_in_repo():
    """Tidak ada token/password literal di kode & konfigurasi (selain placeholder .env.example)."""
    pat = re.compile(r"""(?i)(token|password|passwd|api[_-]?key|secret)\s*[:=]\s*["'][^"'\s]{4,}["']""")
    allowed = ("os.environ", "environ.get", "_env(", "example", "ganti")
    bad = []
    for base, dirs, files in os.walk(ROOT):
        dirs[:] = [d for d in dirs if d not in {".git", "__pycache__", ".pytest_cache", "data", "tests", ".prefect"}]
        for f in files:
            if f.endswith((".py", ".yml", ".yaml", ".conf", ".md", ".sh")) and f != ".env":
                for n, line in enumerate(open(os.path.join(base, f), encoding="utf-8", errors="ignore"), 1):
                    if pat.search(line) and not any(a in line for a in allowed):
                        bad.append(f"{os.path.relpath(os.path.join(base, f), ROOT)}:{n}: {line.strip()[:80]}")
    assert not bad, bad


def test_env_file_is_gitignored():
    assert ".env" in open(os.path.join(ROOT, ".gitignore")).read().split()
