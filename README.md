# Real-Time Flight Radar Pipeline

A Docker Compose data pipeline that polls aircraft state from the OpenSky Network, publishes it to Kafka, processes the stream with Spark Structured Streaming, and serves the results from PostgreSQL to a live map and Metabase.

## Architecture

```mermaid
flowchart LR
  OS[OpenSky REST API<br/>OAuth2 optional] --> P[Python producer]
  P -->|key: icao24| K[(Kafka<br/>aircraft_state_v1<br/>3 partitions)]
  K --> S[Spark Structured Streaming<br/>local mode]
  S -->|upsert / insert| PG[(PostgreSQL<br/>aircraft_latest<br/>flight_metrics_1min<br/>aircraft_positions)]
  PG --> F[FastAPI + Leaflet<br/>:8000]
  PG --> M[Metabase<br/>:3000]
  A[Airflow<br/>flights_maintenance] -. health checks / cleanup .-> PG
```

1. The producer polls OpenSky's states endpoint and normalizes each returned state vector.
2. It publishes one JSON message per state, keyed by `icao24`, to the three-partition Kafka topic.
3. Spark parses the stream and runs separate checkpointed queries for latest state, one-minute metrics, and airborne position history.
4. The three queries write to PostgreSQL using `foreachBatch` and conflict-aware SQL.
5. FastAPI serves current aircraft to Leaflet; Metabase reads PostgreSQL, while Airflow checks freshness and removes expired rows.

## Mapping to Project Requirements

| Requirement | Implementation |
|---|---|
| Kafka as a partitioned, replayable log | `aircraft_state_v1` is created with three partitions; messages are keyed by `icao24`. Spark uses persistent checkpoints. |
| Spark Structured Streaming with stateful windowing and watermark | The metrics query uses one-minute windows and a two-minute watermark on `ingest_ts`-based event time. |
| PostgreSQL serving store | PostgreSQL holds the latest state, one-minute metrics, and position history. |
| Metabase dashboards | The Metabase service is available at port 3000 and can connect to the `flights` database. Dashboard cards are managed in Metabase, not defined in repository files. |
| OpenSky ingestion | The producer calls `/api/states/all`, supports OAuth2 client credentials or anonymous access, normalizes state vectors, and publishes to `aircraft_state_v1`. |
| Airflow supporting jobs | The producer is a long-running container. Airflow independently checks freshness and coordinates, then cleans old metrics and positions. |

## Technology Stack

| Component | Image / version | Role | Why it is used |
|---|---|---|---|
| Producer | Python 3.11 | Polls OpenSky and publishes normalized records. | Keeps API ingestion separate from stream processing. |
| Kafka | Apache Kafka 3.8.0 | Buffers partitioned events between ingestion and processing. | Decouples the producer and Spark and retains records for replay. |
| Stream processing | Apache Spark 3.5.3, local mode | Parses events, calculates metrics, and writes PostgreSQL records. | Provides Structured Streaming, event-time windows, and watermarks. |
| Database | PostgreSQL 16 | Serves current aircraft state, metrics, and position history. | Provides relational tables and conflict-aware writes. |
| API and map | FastAPI, Leaflet 1.9.4 | Exposes aircraft data and renders the live map. | Serves a small JSON endpoint and browser-based map. |
| BI | Metabase `latest` | Connects to PostgreSQL for interactive analysis. | Provides a UI for querying and visualizing stored data. |
| Orchestration | Apache Airflow 3.1.0, standalone | Schedules health checks and cleanup tasks. | Runs periodic supporting jobs independently of the producer. |
| Runtime | Docker Compose | Runs the services and their local dependencies. | Provides a single local development stack. |

Kafka is used to separate polling from stream processing. Spark's `foreachBatch` handlers use PostgreSQL conflict handling because the required writes include upserts. PostgreSQL provides a common serving layer for both the map and BI tools.

## Data Model

### Kafka message

The producer maps OpenSky state-vector fields into JSON, removes `sensors`, converts blank callsigns to `null`, and adds `ingest_ts` as epoch seconds. The Kafka key is `icao24`.

An illustrative message (values are examples, not a captured flight record):

```json
{
  "icao24": "abc123",
  "callsign": null,
  "origin_country": "Example",
  "time_position": 0,
  "last_contact": 0,
  "longitude": 48.0,
  "latitude": 40.0,
  "baro_altitude": 10000.0,
  "on_ground": false,
  "velocity": 220.0,
  "true_track": 90.0,
  "vertical_rate": 0.0,
  "geo_altitude": 10200.0,
  "squawk": null,
  "spi": false,
  "position_source": 0,
  "ingest_ts": 0
}
```

The Spark schema treats epoch values as 64-bit integers, numeric measurements as doubles, and the flags as booleans. Source values can be null when OpenSky does not provide them; the producer specifically normalizes an empty callsign to `null`.

| Field | Type in Spark schema | Notes |
|---|---|---|
| `icao24`, `callsign`, `origin_country`, `squawk` | string | Callsign and some source fields may be null. |
| `time_position`, `last_contact`, `ingest_ts` | integer / epoch seconds | `ingest_ts` is added by the producer. |
| `longitude`, `latitude`, `baro_altitude`, `geo_altitude`, `velocity`, `true_track`, `vertical_rate` | number | Source measurements; nullable where unavailable. |
| `on_ground`, `spi` | boolean | Source flags. |
| `position_source` | integer | OpenSky position source code. |

### PostgreSQL tables

| Table | Columns | Primary key / grain | Purpose |
|---|---|---|---|
| `aircraft_latest` | `icao24`, `callsign`, `origin_country`, `time_position`, `last_contact`, `longitude`, `latitude`, `baro_altitude`, `geo_altitude`, `on_ground`, `velocity`, `true_track`, `vertical_rate`, `squawk`, `last_update` | `icao24`; one row per aircraft | Current state for the API and map. The upsert avoids replacing a newer `last_contact` with an older one. |
| `flight_metrics_1min` | `window_start`, `window_end`, `active_flights`, `avg_altitude`, `avg_velocity`, `anomaly_count` | `window_start`; one row per one-minute window | Active flights, average altitude and velocity, and anomaly count. |
| `aircraft_positions` | `icao24`, `time_position`, `callsign`, `latitude`, `longitude`, `baro_altitude`, `velocity`, `true_track`, `vertical_rate` | (`icao24`, `time_position`); one row per unique aircraft position timestamp | Airborne position history with valid time and coordinates. Duplicate keys are ignored; Airflow removes rows older than 24 hours. |

## Design Decisions and Stream Processing

- Spark parses Kafka values with an explicit schema, drops records with a null `icao24`, and sets `event_time` from `ingest_ts` (UTC).
- The latest-state query orders each micro-batch by `last_contact` descending (nulls last), then `ingest_ts` descending, and keeps one row per `icao24`. Its PostgreSQL upsert only replaces an existing row if the incoming `last_contact` is not older.
- The metrics query filters out aircraft on the ground, uses a two-minute watermark and one-minute tumbling windows, and writes in `update` mode. `active_flights` and `anomaly_count` use `approx_count_distinct`; an anomaly is an aircraft with `abs(vertical_rate) > 20 m/s`.
- The position query keeps airborne records with non-null position time and coordinates, deduplicates each batch on (`icao24`, `time_position`), converts the epoch position time to a UTC timestamp, and ignores conflicts in PostgreSQL.
- All three queries use `foreachBatch` with `psycopg2`. Kafka processing is at-least-once; database conflict handling makes the writes replay-tolerant.
- `aircraft_latest` and `flight_metrics_1min` have different grains, so current state and time-series metrics are stored separately. `aircraft_positions` is a third, short-retention history table.
- Kafka messages use `icao24` as key to keep a given aircraft's messages on the same partition.
- Spark uses UTC session time and four shuffle partitions. Each query triggers approximately every 10 seconds.
- The producer caches OAuth2 tokens until 30 seconds before expiry. If credentials are absent, it uses anonymous access; on HTTP 429 it waits 60 seconds before continuing.
- `startingOffsets=earliest` applies when a query starts with a new checkpoint. Once a checkpoint exists, Spark resumes from its recorded offsets.
- Checkpoints are stored in the `spark-checkpoints` volume (`latest-v3`, `metrics-v3`, and `positions-v2`). Do not delete or reset them casually; they track Kafka offsets and query state. A new checkpoint starts a fresh Kafka read from the configured starting offset, so use one only when the old checkpoint is incompatible with the current topic.

With the supplied `.env.example`, the bounding box covers 3.5° by 7° (24.5 square degrees). If the bounding variables are omitted, the producer code falls back to 38.0–42.5 latitude and 44.0–52.0 longitude (36 square degrees).

The producer calls `GET https://opensky-network.org/api/states/all` with the bounding-box parameters and polls every 30 seconds by default. It sends each returned state vector as an individual Kafka message. When OpenSky returns HTTP 429, the producer logs the rate limit and waits before the next request.

## Orchestration: Airflow

The `flights_maintenance` DAG runs every 10 minutes with `catchup=False`, at most one active run, and two retries with a one-minute delay. Its five tasks are independent:

- `check_aircraft_fresh`: fails if `aircraft_latest` has not been updated in five minutes.
- `check_metrics_fresh`: fails if no recent metrics window exists.
- `check_coordinates`: fails if stored coordinates are out of range.
- `cleanup_old_metrics`: deletes metrics older than seven days.
- `cleanup_old_positions`: deletes positions older than 24 hours.

The `flights_pg` connection is supplied through `AIRFLOW_CONN_FLIGHTS_PG`. Airflow runs in standalone mode with its default SQLite metadata database and local development authentication settings; do not expose this setup as a production service.

The three health checks use SQL expressions that raise an error when their condition is not met. Because the cleanup tasks are also independent leaves of the DAG, a failed health check is not masked by a successful cleanup.

## Serving Layer

### FastAPI and Leaflet

`GET /api/aircraft` returns aircraft updated in the last two minutes with coordinates and `on_ground` not marked true. The browser requests this endpoint every five seconds, updates markers to the returned coordinates, and rotates the aircraft icon by `true_track`. The UI does not extrapolate positions between API responses.

| Method | Path | Behavior |
|---|---|---|
| `GET` | `/` | Serves the Leaflet map. |
| `GET` | `/health` | Reports pipeline data freshness and `ok` / `stale` status. |
| `GET` | `/api/aircraft` | Returns current eligible aircraft from `aircraft_latest`. |
| `GET` | `/api/metrics` | Returns current flight KPIs and one-minute history from the last hour. |
| `GET` | `/api/aircraft/{icao24}/trail?minutes=15` | Returns the aircraft's ordered position points from the last 1–120 minutes. |
| `GET` | `/api/stream` | Streams aircraft and metrics snapshots over SSE every five seconds. |
| `GET` | `/api/history/aircraft/{icao24}?hours=24` | Returns ordered position samples for the selected aircraft's map trail. |
| `GET` | `/docs` | FastAPI's interactive Swagger API documentation. |

The API response includes `icao24`, `callsign`, `origin_country`, latitude and longitude, altitude, velocity, track, vertical rate, position time, and the last update time. Aircraft without coordinates, not updated within two minutes, or explicitly marked on the ground are excluded.
Click a live aircraft marker to display its country, altitude, speed, direction, vertical speed, last update time, and solid-color trail from the last 24 hours. The trail extends when new positions arrive. The selected aircraft is highlighted on the map. Aircraft that are not currently on the map are not offered for selection. History is limited by the Airflow retention task.

The `/api/aircraft` response and Leaflet map remain unchanged. The metrics endpoint includes active aircraft, average altitude and speed, vertical-rate anomalies, and the previous hour's minute-level history. The trail endpoint reads `aircraft_positions`; its results grow as the stream captures new positions.

### Metabase

Metabase is available at `http://localhost:3000`. To connect it to the application database, use host `postgres`, port `5432`, database `flights`, and the local credentials configured in Compose. Saved dashboards are kept in the `metabase-data` volume; their cards are not provisioned by this repository.

## OpenSky Configuration

The example `.env` file contains client ID and secret placeholders. Replace them with credentials from an OpenSky API client, or set both values to empty strings to use the producer's anonymous mode. Do not set only one credential: authentication expects both.

The example bounding box covers Azerbaijan and part of the surrounding region. The producer's fallback bounds are wider, so keep the `LAMIN`, `LAMAX`, `LOMIN`, and `LOMAX` values in `.env` if you want to use the example area. OpenSky coverage depends on receiver availability; a bounding box does not guarantee that aircraft will be visible throughout the whole area.

## Getting Started

### Prerequisites

- Docker Desktop with Docker Compose
- Internet access to OpenSky Network
- About 6 GB of memory available to Docker is recommended for the full local stack
- An OpenSky account and API client are optional; without credentials the producer uses anonymous access

### Configure and start

The Compose file expects a root `.env` file for the producer. Never commit it. Create it from the example if it does not already exist:

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
```

Replace `your_client_id` and `your_client_secret` with your OpenSky credentials. To use anonymous access, leave both credential values empty. The example bounding box is latitude 38.5–42.0 and longitude 44.0–51.0 (24.5 square degrees). The producer's code fallback, used when a bound is not set, is latitude 38.0–42.5 and longitude 44.0–52.0; those bounds cover 36 square degrees.

Start the stack:

```powershell
docker compose up -d --build
docker compose ps
```

The producer and Spark start after Kafka is healthy and the topic initialization service completes. PostgreSQL's initialization script creates the tables when the database volume is first initialized. On a database volume that already exists, adding a new `CREATE TABLE` statement to `init.sql` does not automatically apply it; use an explicit migration or apply the DDL to that database.

| Service | Address |
|---|---|
| Leaflet map / FastAPI | `http://localhost:8000` |
| Metabase | `http://localhost:3000` |
| Airflow | `http://localhost:8080` |
| PostgreSQL | `localhost:5432` |
| Kafka | `localhost:9092` (also available to Compose services as `kafka:9092`) |

Quick database check:

```powershell
docker compose exec -T postgres psql -U postgres -d flights -c "SELECT count(*) AS latest_aircraft FROM aircraft_latest;"
docker compose exec -T postgres psql -U postgres -d flights -c "SELECT count(*) AS positions, count(DISTINCT icao24) AS aircraft FROM aircraft_positions;"
docker compose exec -T postgres psql -U postgres -d flights -c "SELECT count(*) AS metric_windows FROM flight_metrics_1min;"
```

## Operations

```powershell
# Follow producer and Spark logs
docker compose logs -f producer spark-stream

# Restart Spark after a mounted stream_job.py change
docker compose restart spark-stream

# Stop containers without removing database/checkpoint volumes
docker compose stop

# Remove containers and network, keeping named volumes
docker compose down
```

`docker compose down -v` Kafka, Spark checkpoint, Postgres və Metabase data-sının hamısını silir.

`docker compose down -v` removes PostgreSQL data, Kafka data, Spark checkpoints, and Metabase state. Use it only when a full data reset is intended. Kafka data and Spark checkpoints must be reset together: deleting either one alone can make Spark's saved offsets incompatible with the topic. A full reset with `down -v` removes both, but also deletes the PostgreSQL and Metabase data.

Kafka's `KAFKA_LOG_DIRS` is explicitly set to `/var/lib/kafka/data`, the target of the named `kafka-data` volume. Before this setting, the Apache Kafka image used `/tmp/kafka-logs`, which is not on a persistent volume. Existing deployments may therefore have broker data only in the current container; do not recreate that broker until its data/checkpoint state has been migrated or both Kafka data and Spark checkpoints are intentionally reset together.

Spark checkpoints currently use `/opt/checkpoints/latest-v3`, `/opt/checkpoints/metrics-v3`, and `/opt/checkpoints/positions-v2` in the persistent `spark-checkpoints` volume. Changing a checkpoint path starts that query with a new checkpoint; with `startingOffsets=earliest`, it replays the available Kafka topic data. Expect additional processing batches during replay. PostgreSQL's conflict-aware writes make replay idempotent.

The maintenance DAG retains `flight_metrics_1min` for seven days, which exceeds the six-hour minimum needed by Metabase cards querying the last 2–6 hours. Keep metric retention at six hours or longer if changing its cleanup policy.

### Diagnostics

```powershell
# Inspect the Kafka topic and partition count
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic aircraft_state_v1

# Follow the individual service logs
docker compose logs -f producer
docker compose logs -f spark-stream
docker compose logs -f airflow

# Inspect recent positions
docker compose exec -T postgres psql -U postgres -d flights -c "SELECT icao24, time_position, latitude, longitude FROM aircraft_positions ORDER BY time_position DESC LIMIT 10;"
```

If Spark reports that a Kafka partition offset changed, compare the topic state with the persistent Spark checkpoint before changing or deleting either. If Spark reports that `aircraft_positions` does not exist, check whether the database volume predates that table and apply its DDL; restarting Spark alone will not rerun PostgreSQL's first-initialization scripts.

## Screenshots

### Leaflet map

![Live aircraft map](docs/leaflet%20map.png)

### Metabase

![Metabase view 1](docs/metabase-1.png)

![Metabase view 2](docs/metabase-2.png)

### Airflow

![Airflow DAG runs](docs/airflow%20dagruns.png)

### FastAPI docs

![FastAPI Swagger API documentation](docs/fastapi-docs.png)

### Docker Compose

![Docker Compose service status](docs/docker%20ps.png)

## Limitations

- OpenSky coverage depends on volunteer receivers and may have regional gaps.
- The example bounding box is limited to 24.5 square degrees; producer fallback bounds cover 36 square degrees if the environment variables are omitted.
- The producer publishes periodic state snapshots; `aircraft_positions` retains only 24 hours under the current DAG cleanup policy.
- `approx_count_distinct` is approximate, and the 20 m/s anomaly threshold is a heuristic.
- Kafka is a single-node KRaft broker with three partitions and replication factor one; Spark runs in local mode.
- Airflow uses standalone mode and SQLite metadata. Compose also uses development database credentials.
- Metabase uses the floating `latest` image tag.
- The map displays reported positions and does not interpolate or extrapolate between updates.
- The producer sends periodic snapshots rather than a complete OpenSky history; position history begins only from the time the positions query is running and is then limited by the 24-hour cleanup.
- Kafka has one broker and replication factor one, so it is not highly available.
- The Metabase dashboard configuration is stored in its data volume rather than versioned as source files.

## Future Work

- Add automated tests for the producer and API.
- Version database schema changes instead of relying only on first-start initialization.
- Export Metabase dashboard definitions so they can be reviewed and recreated.
- Add configurable position retention and, if required, expose a per-aircraft trail endpoint.
- For deployment beyond local development, configure separate database users, managed secrets, authentication, TLS, and resilient Kafka/Spark infrastructure.

## Data Source and Terms

This project uses the OpenSky Network REST API. API access, rate limits, and permitted use are governed by OpenSky's current terms. The project is intended for educational and research use; review the current OpenSky terms before any commercial or public deployment.

## Project Structure

```text
.
├── app/
│   ├── main.py
│   ├── static/index.html
│   ├── Dockerfile
│   └── requirements.txt
├── dags/
│   └── flights_maintenance.py
├── docs/
│   ├── airflow dagruns.png
│   ├── docker ps.png
│   ├── leaflet map.png
│   ├── metabase-1.png
│   └── metabase-2.png
├── producer/
│   ├── producer.py
│   ├── Dockerfile
│   └── requirements.txt
├── spark/
│   ├── stream_job.py
│   └── Dockerfile
├── .env.example
├── .gitignore
├── docker-compose.yml
├── init.sql
└── README.md
```
