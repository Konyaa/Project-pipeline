"""REST API serving hasil pipeline (read-only, dilindungi header X-API-Key).
Dapat dikonsumsi aplikasi lain (downstream)."""
import hmac, os
from fastapi import Depends, FastAPI, Header, HTTPException, Query
from src.common import db as dbm

app = FastAPI(title="API Serving Suhu Ruang")


def auth(x_api_key: str | None = Header(None)):
    key = os.environ.get("SERVING_API_KEY", "")
    if not key or not x_api_key or not hmac.compare_digest(x_api_key, key):
        raise HTTPException(status_code=401, detail="API key tidak valid")


def q(sql, params=()):
    con = dbm.connect_readonly()
    try:
        cur = con.execute(sql, params)
        cols = [d[0] for d in cur.description]
        return [dict(zip(cols, r)) for r in cur.fetchall()]
    finally:
        con.close()


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/rooms/average", dependencies=[Depends(auth)])
def rooms_average():
    """Rata-rata suhu per ruang dari data batch yang sudah divalidasi."""
    return q("""SELECT room_id, COUNT(*) AS n, ROUND(AVG(temperature),2) AS avg_temp
                FROM clean_readings GROUP BY room_id ORDER BY room_id""")


@app.get("/stream/windows", dependencies=[Depends(auth)])
def stream_windows(limit: int = Query(20, ge=1, le=500), room_id: str | None = None):
    """Agregasi tumbling-window terbaru dari jalur stream."""
    if room_id:
        return q("SELECT * FROM stream_agg WHERE room_id=? ORDER BY window_start DESC LIMIT ?", (room_id, limit))
    return q("SELECT * FROM stream_agg ORDER BY window_start DESC, room_id LIMIT ?", (limit,))


@app.get("/quality/summary", dependencies=[Depends(auth)])
def quality_summary():
    return q("SELECT source, reason_code, COUNT(*) AS jumlah FROM quarantine GROUP BY source, reason_code "
             "ORDER BY source, jumlah DESC")


@app.get("/runs", dependencies=[Depends(auth)])
def runs(limit: int = Query(20, ge=1, le=200)):
    return q("SELECT * FROM run_metrics ORDER BY started_at DESC LIMIT ?", (limit,))
