import os
import psycopg2
from psycopg2.extras import RealDictCursor
from fastapi import FastAPI, Path, Query
from fastapi.staticfiles import StaticFiles

app = FastAPI()


def get_conn():
    return psycopg2.connect(
        host=os.getenv("PG_HOST", "postgres"),
        dbname=os.getenv("PG_DB", "flights"),
        user=os.getenv("PG_USER", "postgres"),
        password=os.getenv("PG_PASSWORD", "postgres"),
    )


@app.get("/api/aircraft")
def aircraft():
    sql = """
        SELECT icao24, callsign, origin_country, latitude, longitude,
               baro_altitude, velocity, true_track, vertical_rate,
               time_position AT TIME ZONE 'UTC' AS time_position,
               last_update AT TIME ZONE 'UTC' AS last_update
        FROM aircraft_latest
        WHERE last_update > now() - interval '2 minutes'
          AND latitude IS NOT NULL AND longitude IS NOT NULL
          AND on_ground IS NOT TRUE
    """
    with get_conn() as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(sql)
        return cur.fetchall()


@app.get("/api/history/aircraft/{icao24}")
def aircraft_history(
    icao24: str = Path(pattern="^[0-9A-Fa-f]{6}$"),
    hours: int = Query(default=24, ge=1, le=24),
):
    sql = """
        SELECT time_position AT TIME ZONE 'UTC' AS time_position,
               latitude, longitude, baro_altitude, velocity, true_track
        FROM aircraft_positions
        WHERE icao24 = %s
          AND time_position > now() - (%s * interval '1 hour')
        ORDER BY time_position
        LIMIT 5000
    """
    with get_conn() as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(sql, (icao24.lower(), hours))
        return cur.fetchall()


app.mount("/", StaticFiles(directory="static", html=True), name="static")