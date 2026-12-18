"""Pengujian kinerja: waktu eksekusi, throughput, dan penggunaan memori untuk berbagai ukuran data.

  python scripts/perf.py                 # 1.000, 10.000, 100.000 baris
  python scripts/perf.py 1000 5000       # ukuran kustom
Hasil: docs/evidence/perf_results.json dan perf_results.md
"""
import json, os, resource, shutil, socket, subprocess, sys, tempfile, time
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT); sys.path.insert(0, os.path.join(ROOT, "scripts"))


def child(n):
    d = tempfile.mkdtemp(prefix="perf-")
    s = socket.socket(); s.bind(("127.0.0.1", 0)); port = s.getsockname()[1]; s.close()
    os.environ.update(DATA_DIR=d, API_TOKEN="perf-token", API_PAGE_SIZE="500", API_TIMEOUT="10",
                      API_BASE_URL=f"http://127.0.0.1:{port}")
    import seed_data
    seed_data.generate(n_rooms=10, n_readings=n, seed=1, out_dir=d)
    api = subprocess.Popen([sys.executable, "-m", "uvicorn", "src.api.server:app", "--port", str(port)],
                           cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, env=dict(os.environ))
    import requests
    for _ in range(50):
        try: requests.get(f"http://127.0.0.1:{port}/health", timeout=1); break
        except Exception: time.sleep(0.2)
    from src.batch import etl_batch as etl
    from src.common import db as dbm
    from src.stream.processor import StreamProcessor
    from src.stream.producer import generate_events
    db = dbm.connect()
    run = etl.start_run(db)
    t0 = time.perf_counter(); n_raw = etl.extract(db, run); t1 = time.perf_counter()
    st = etl.transform_load(db, run); t2 = time.perf_counter()
    etl.finish_run(db, run, "SUCCESS", st)
    cpu = resource.getrusage(resource.RUSAGE_SELF)
    batch = {"rows_raw": n_raw, "extract_s": round(t1 - t0, 3), "transform_load_s": round(t2 - t1, 3),
             "total_s": round(t2 - t0, 3), "throughput_rows_s": round(n_raw / (t2 - t0)),
             "peak_rss_mb": round(cpu.ru_maxrss / 1024, 1), "cpu_s": round(cpu.ru_utime + cpu.ru_stime, 2)}
    api.terminate()
    wh2 = os.path.join(d, "stream.db")
    sdb = dbm.connect(wh2); p = StreamProcessor(sdb)
    evs = [json.dumps(e) for e in generate_events(n, seed=2)]
    t0 = time.perf_counter()
    for i, e in enumerate(evs):
        p.handle(e)
        if i % 500 == 499: p.flush()
    p.flush(); el = time.perf_counter() - t0
    stream = {"events": n, "total_s": round(el, 3), "throughput_events_s": round(n / el),
              "valid": sdb.execute("SELECT COUNT(*) FROM clean_stream").fetchone()[0],
              "quarantined": sdb.execute("SELECT COUNT(*) FROM quarantine WHERE source='STREAM'").fetchone()[0],
              "windows": sdb.execute("SELECT COUNT(*) FROM stream_agg").fetchone()[0]}
    shutil.rmtree(d, ignore_errors=True)
    print("RESULT " + json.dumps({"size": n, "batch": batch, "stream": stream}))


def main():
    sizes = [int(x) for x in sys.argv[1:]] or [1000, 10000, 100000]
    out = []
    for n in sizes:
        print(f"mengukur {n} baris ...", flush=True)
        r = subprocess.run([sys.executable, __file__, "--child", str(n)], capture_output=True, text=True, cwd=ROOT)
        line = [l for l in r.stdout.splitlines() if l.startswith("RESULT ")]
        if not line:
            sys.exit(r.stdout + r.stderr)
        out.append(json.loads(line[0][7:]))
    ev = os.path.join(ROOT, "docs", "evidence"); os.makedirs(ev, exist_ok=True)
    json.dump(out, open(os.path.join(ev, "perf_results.json"), "w"), indent=1)
    md = ["| Ukuran data | Batch total (s) | Batch throughput (baris/s) | Puncak memori (MB) | Stream total (s) | Stream throughput (event/s) |",
          "|---|---|---|---|---|---|"]
    for r in out:
        b, s = r["batch"], r["stream"]
        md.append(f"| {r['size']:,} | {b['total_s']} | {b['throughput_rows_s']:,} | {b['peak_rss_mb']} | {s['total_s']} | {s['throughput_events_s']:,} |")
    open(os.path.join(ev, "perf_results.md"), "w").write("\n".join(md) + "\n")
    print("\n".join(md))


if __name__ == "__main__":
    child(int(sys.argv[2])) if len(sys.argv) > 2 and sys.argv[1] == "--child" else main()
