"""Fixture bersama: data sintetis kecil, API sumber (uvicorn subprocess), warehouse bersih per tes,
dan broker mosquitto sementara (dilewati bila binary mosquitto tidak ada)."""
import os, shutil, socket, subprocess, sys, time
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "scripts"))

API_TOKEN, SERVING_KEY = "token-uji-123", "kunci-uji-456"


def free_port():
    s = socket.socket(); s.bind(("127.0.0.1", 0)); p = s.getsockname()[1]; s.close(); return p


def wait_port(port, timeout=15):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            socket.create_connection(("127.0.0.1", port), 0.5).close(); return True
        except OSError:
            time.sleep(0.2)
    return False


@pytest.fixture(scope="session")
def env(tmp_path_factory):
    d = tmp_path_factory.mktemp("data")
    os.environ.update(DATA_DIR=str(d), API_TOKEN=API_TOKEN, SERVING_API_KEY=SERVING_KEY, API_TIMEOUT="0.5",
                      API_PAGE_SIZE="50", WINDOW_SECONDS="60")
    import seed_data
    expected = seed_data.generate(n_rooms=5, n_readings=400, seed=11, out_dir=str(d))
    port = free_port()
    os.environ["API_BASE_URL"] = f"http://127.0.0.1:{port}"
    proc = subprocess.Popen([sys.executable, "-m", "uvicorn", "src.api.server:app", "--port", str(port)],
                            cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, env=dict(os.environ))
    assert wait_port(port), "API sumber tidak mau start"
    yield {"dir": str(d), "expected": expected, "port": port}
    proc.terminate(); proc.wait(5)


@pytest.fixture()
def db(env):
    from src import config
    from src.common import db as dbm
    wh = config.path("warehouse.db")
    for suf in ("", "-wal", "-shm"):
        if os.path.exists(wh + suf):
            os.remove(wh + suf)
    con = dbm.connect()
    yield con
    con.close()


@pytest.fixture(scope="session")
def broker():
    exe = shutil.which("mosquitto")
    if not exe:
        pytest.skip("mosquitto tidak terpasang")
    import pathlib, tempfile
    d = pathlib.Path(tempfile.mkdtemp(prefix="mq-"))      # dir yang bisa ditelusuri user 'mosquitto'
    os.chmod(d, 0o755)
    pw, conf, port = d / "passwd", d / "mq.conf", free_port()
    subprocess.run(["mosquitto_passwd", "-b", "-c", str(pw), "uji", "sandi-uji"], check=True,
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    if os.geteuid() == 0:
        shutil.chown(d, "mosquitto", "mosquitto"); shutil.chown(pw, "mosquitto", "mosquitto")
    os.chmod(pw, 0o700)
    conf.write_text(f"listener {port} 127.0.0.1\nallow_anonymous false\npassword_file {pw}\npersistence false\n")
    proc = subprocess.Popen([exe, "-c", str(conf)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    assert wait_port(port), "mosquitto tidak mau start"
    yield {"port": port, "user": "uji", "password": "sandi-uji"}
    proc.terminate(); proc.wait(5)
    shutil.rmtree(d, ignore_errors=True)
