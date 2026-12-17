import os
import psycopg2
from psycopg2.extras import RealDictCursor
from fastapi import FastAPI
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
               baro_altitude, velocity, true_track, vertical_rate
        FROM aircraft_latest
        WHERE last_update > now() - interval '2 minutes'
          AND latitude IS NOT NULL AND longitude IS NOT NULL
          AND on_ground IS NOT TRUE
    """
    with get_conn() as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(sql)
        return cur.fetchall()


app.mount("/", StaticFiles(directory="static", html=True), name="static")