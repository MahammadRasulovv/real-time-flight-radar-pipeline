import os
import json
import time
import requests
from confluent_kafka import Producer

TOKEN_URL = ("https://auth.opensky-network.org/auth/realms/"
             "opensky-network/protocol/openid-connect/token")
API_URL = "https://opensky-network.org/api/states/all"

CLIENT_ID = os.getenv("OPENSKY_CLIENT_ID")
CLIENT_SECRET = os.getenv("OPENSKY_CLIENT_SECRET")
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "aircraft_state_v1")
POLL_SECONDS = int(os.getenv("POLL_SECONDS", "30"))

BBOX = {
    "lamin": os.getenv("LAMIN", "38.0"),
    "lamax": os.getenv("LAMAX", "42.5"),
    "lomin": os.getenv("LOMIN", "44.0"),
    "lomax": os.getenv("LOMAX", "52.0"),
}

FIELDS = ["icao24", "callsign", "origin_country", "time_position",
          "last_contact", "longitude", "latitude", "baro_altitude",
          "on_ground", "velocity", "true_track", "vertical_rate",
          "sensors", "geo_altitude", "squawk", "spi", "position_source"]

_token = {"value": None, "expires_at": 0}


def get_token():
    """OAuth2 client credentials. Credentials yoxdursa anonim rejim."""
    if not CLIENT_ID or not CLIENT_SECRET:
        return None
    if _token["value"] and time.time() < _token["expires_at"] - 30:
        return _token["value"]
    r = requests.post(TOKEN_URL, data={
        "grant_type": "client_credentials",
        "client_id": CLIENT_ID,
        "client_secret": CLIENT_SECRET,
    }, timeout=15)
    r.raise_for_status()
    body = r.json()
    _token["value"] = body["access_token"]
    _token["expires_at"] = time.time() + body.get("expires_in", 300)
    print("Yeni token alindi", flush=True)
    return _token["value"]


def fetch_states():
    headers = {}
    token = get_token()
    if token:
        headers["Authorization"] = f"Bearer {token}"
    r = requests.get(API_URL, params=BBOX, headers=headers, timeout=20)
    if r.status_code == 429:
        print("429 rate limit, 60 san gozlenilir", flush=True)
        time.sleep(60)
        return []
    r.raise_for_status()
    return r.json().get("states") or []


def main():
    producer = Producer({"bootstrap.servers": BOOTSTRAP})
    mode = "authenticated" if CLIENT_ID else "anonymous"
    print(f"Producer basladi ({mode}), topic={TOPIC}, her {POLL_SECONDS}s",
          flush=True)

    while True:
        try:
            states = fetch_states()
            ingest_ts = int(time.time())
            for s in states:
                rec = dict(zip(FIELDS, s))
                rec.pop("sensors", None)
                rec["callsign"] = (rec["callsign"] or "").strip() or None
                rec["ingest_ts"] = ingest_ts
                producer.produce(TOPIC, key=rec["icao24"],
                                 value=json.dumps(rec))
            producer.flush()
            print(f"{len(states)} teyyare Kafka-ya yazildi", flush=True)
        except Exception as e:
            print("Xeta:", e, flush=True)
        time.sleep(POLL_SECONDS)


if __name__ == "__main__":
    main()