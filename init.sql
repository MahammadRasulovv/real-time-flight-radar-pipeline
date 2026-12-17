CREATE TABLE IF NOT EXISTS aircraft_latest (
    icao24          VARCHAR(6) PRIMARY KEY,
    callsign        VARCHAR(8),
    origin_country  VARCHAR(100),
    time_position   TIMESTAMP,
    last_contact    TIMESTAMP,
    longitude       DOUBLE PRECISION,
    latitude        DOUBLE PRECISION,
    baro_altitude   DOUBLE PRECISION,
    geo_altitude    DOUBLE PRECISION,
    on_ground       BOOLEAN,
    velocity        DOUBLE PRECISION,
    true_track      DOUBLE PRECISION,
    vertical_rate   DOUBLE PRECISION,
    squawk          VARCHAR(8),
    last_update     TIMESTAMP NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_aircraft_latest_update
    ON aircraft_latest (last_update);

CREATE TABLE IF NOT EXISTS flight_metrics_1min (
    window_start     TIMESTAMP PRIMARY KEY,
    window_end       TIMESTAMP NOT NULL,
    active_flights   INTEGER,
    avg_altitude     DOUBLE PRECISION,
    avg_velocity     DOUBLE PRECISION,
    anomaly_count    INTEGER DEFAULT 0
);