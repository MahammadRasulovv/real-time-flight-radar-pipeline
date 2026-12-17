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

-- Movqe tarixcesi (append-only): her teyyarenin her movqe hesabati ucun bir setir
CREATE TABLE IF NOT EXISTS aircraft_positions (
    icao24         VARCHAR(6)       NOT NULL,
    time_position  TIMESTAMP        NOT NULL,
    callsign       VARCHAR(8),
    latitude       DOUBLE PRECISION NOT NULL,
    longitude      DOUBLE PRECISION NOT NULL,
    baro_altitude  DOUBLE PRECISION,
    velocity       DOUBLE PRECISION,
    true_track     DOUBLE PRECISION,
    vertical_rate  DOUBLE PRECISION,
    PRIMARY KEY (icao24, time_position)
);

CREATE INDEX IF NOT EXISTS idx_positions_time
    ON aircraft_positions (time_position);