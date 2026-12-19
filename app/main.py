import asyncio
import json
import os
import re
import threading
from contextlib import contextmanager

from fastapi import FastAPI, HTTPException, Path, Query
from fastapi.encoders import jsonable_encoder
from fastapi.responses import StreamingResponse
from fastapi.staticfiles import StaticFiles
from psycopg2.pool import ThreadedConnectionPool
from psycopg2.extras import RealDictCursor

VR_THRESHOLD = float(os.getenv("VR_THRESHOLD", "20"))
ICAO_RE = re.compile(r"^[0-9a-f]{6}$")

app = FastAPI(
    title="Flights API",
    description="Live aircraft data served from PostgreSQL",
)

_pool = None
_pool_lock = threading.Lock()


def get_pool():
    global _pool
    if _pool is None:
        with _pool_lock:
            if _pool is None:
                _pool = ThreadedConnectionPool(
                    1,
                    8,
                    host=os.getenv("PG_HOST", "postgres"),
                    dbname=os.getenv("PG_DB", "flights"),
                    user=os.getenv("PG_USER", "postgres"),
                    password=os.getenv("PG_PASSWORD", "postgres"),
                )
    return _pool


@contextmanager
def cursor():
    pool = get_pool()
    conn = pool.getconn()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            yield cur
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        pool.putconn(conn)


def fetch_aircraft():
    with cursor() as cur:
        cur.execute("""
            SELECT icao24, callsign, origin_country, latitude, longitude,
                   baro_altitude, velocity, true_track, vertical_rate,
                   EXTRACT(EPOCH FROM time_position)::bigint AS time_position,
                   last_update AT TIME ZONE 'UTC' AS last_update
            FROM aircraft_latest
            WHERE last_update > now() - interval '2 minutes'
              AND latitude IS NOT NULL AND longitude IS NOT NULL
              AND on_ground IS NOT TRUE
        """)
        return cur.fetchall()


def fetch_metrics():
    with cursor() as cur:
        cur.execute("""
            WITH live AS (
                SELECT * FROM aircraft_latest
                WHERE last_update > now() - interval '2 minutes'
                  AND on_ground IS NOT TRUE
            )
            SELECT count(*) AS active_flights,
                   round(avg(baro_altitude)::numeric) AS avg_altitude_m,
                   round((avg(velocity) * 3.6)::numeric) AS avg_speed_kmh,
                   count(*) FILTER (WHERE abs(vertical_rate) > %s) AS anomalies
            FROM live
        """, (VR_THRESHOLD,))
        now = cur.fetchone()

        cur.execute("""
            SELECT EXTRACT(EPOCH FROM window_start)::bigint AS ts,
                   active_flights,
                   round(avg_altitude::numeric) AS avg_altitude_m
            FROM flight_metrics_1min
            WHERE window_start > now() - interval '1 hour'
            ORDER BY window_start
        """)
        history = cur.fetchall()
    return {"now": now, "history": history}


@app.get("/health")
def health():
    with cursor() as cur:
        cur.execute("""
            SELECT EXTRACT(EPOCH FROM (now() - max(last_update)))::int AS age_s
            FROM aircraft_latest
        """)
        age = cur.fetchone()["age_s"]
    status = "ok" if age is not None and age < 300 else "stale"
    return {"status": status, "data_age_seconds": age}


@app.get("/api/aircraft")
def aircraft():
    return fetch_aircraft()


@app.get("/api/metrics")
def metrics():
    return fetch_metrics()


@app.get("/api/aircraft/{icao24}/trail")
def trail(icao24: str, minutes: int = Query(15, ge=1, le=120)):
    icao24 = icao24.lower()
    if not ICAO_RE.fullmatch(icao24):
        raise HTTPException(status_code=400, detail="icao24 must be 6 hex chars")
    with cursor() as cur:
        cur.execute("""
            SELECT EXTRACT(EPOCH FROM time_position)::bigint AS t,
                   latitude, longitude, baro_altitude
            FROM aircraft_positions
            WHERE icao24 = %s
              AND time_position > now() - make_interval(mins => %s)
            ORDER BY time_position
        """, (icao24, minutes))
        points = cur.fetchall()
    return {"icao24": icao24, "minutes": minutes, "points": points}


@app.get("/api/history/aircraft/{icao24}")
def aircraft_history(
    icao24: str = Path(pattern="^[0-9A-Fa-f]{6}$"),
    hours: int = Query(default=24, ge=1, le=24),
):
    with cursor() as cur:
        cur.execute("""
            SELECT time_position AT TIME ZONE 'UTC' AS time_position,
                   latitude, longitude, baro_altitude, velocity, true_track
            FROM aircraft_positions
            WHERE icao24 = %s
              AND time_position > now() - (%s * interval '1 hour')
            ORDER BY time_position
            LIMIT 5000
        """, (icao24.lower(), hours))
        return cur.fetchall()


def snapshot():
    return {"aircraft": fetch_aircraft(), "metrics": fetch_metrics()}


async def event_stream():
    while True:
        try:
            payload = await asyncio.to_thread(snapshot)
            yield f"data: {json.dumps(jsonable_encoder(payload))}\n\n"
        except Exception as exc:
            yield f"event: error\ndata: {json.dumps(str(exc))}\n\n"
        await asyncio.sleep(5)


@app.get("/api/stream")
async def stream():
    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


app.mount("/", StaticFiles(directory="static", html=True), name="static")
