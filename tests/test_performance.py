"""Smoke test kinerja (ambang longgar). Pengukuran lengkap: python scripts/perf.py"""
import time
from src.batch import etl_batch as etl
from src.stream.processor import StreamProcessor
from src.stream.producer import generate_events


def test_batch_throughput(env, db):
    t0 = time.perf_counter()
    etl.run_pipeline(db, token="token-uji-123")
    assert time.perf_counter() - t0 < 10


def test_stream_processor_throughput(env, db):
    p = StreamProcessor(db)
    evs = list(generate_events(3000, seed=1))
    import json
    t0 = time.perf_counter()
    for e in evs:
        p.handle(json.dumps(e))
    p.flush()
    eps = len(evs) / (time.perf_counter() - t0)
    assert eps > 300, eps
