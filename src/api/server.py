"""API sumber data suhu (simulasi sistem eksternal). Token dari env API_TOKEN.
Parameter `simulate` (ok|timeout|server_error) dipakai untuk uji kegagalan."""
import asyncio, hmac, os, sqlite3
from fastapi import FastAPI, Header, HTTPException, Query
from src import config

app = FastAPI(title="API Suhu (sumber data)")


def _db():
    return os.environ.get("SOURCE_DB") or config.path("source.db")


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.get("/readings")
async def readings(page: int = Query(1, ge=1), page_size: int = Query(50, ge=1, le=500),
                   simulate: str = "ok", authorization: str | None = Header(None)):
    expected = f"Bearer {config.API_TOKEN()}"
    if not config.API_TOKEN() or not authorization or not hmac.compare_digest(authorization, expected):
        raise HTTPException(status_code=401, detail="Token tidak valid")
    if simulate == "timeout":
        await asyncio.sleep(10)
    if simulate == "server_error":
        raise HTTPException(status_code=500, detail="Internal error")
    con = sqlite3.connect(_db()); con.row_factory = sqlite3.Row
    rows = con.execute("SELECT event_id, device_id, recorded_at, temperature FROM api_readings "
                       "ORDER BY id LIMIT ? OFFSET ?", (page_size, (page - 1) * page_size)).fetchall()
    con.close()
    return {"page": page, "page_size": page_size, "items": [dict(r) for r in rows]}
