import os
import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (StructType, StructField, StringType, LongType,
                               DoubleType, BooleanType, IntegerType)
from pyspark.sql.window import Window

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "aircraft_state_v1")
VR_THRESHOLD = 20.0   # m/s, bundan yuksek |vertical_rate| anomaliya sayilir

PG = dict(
    host=os.getenv("PG_HOST", "postgres"),
    dbname=os.getenv("PG_DB", "flights"),
    user=os.getenv("PG_USER", "postgres"),
    password=os.getenv("PG_PASSWORD", "postgres"),
)

spark = (SparkSession.builder.appName("flights-stream")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "4")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("icao24", StringType()),
    StructField("callsign", StringType()),
    StructField("origin_country", StringType()),
    StructField("time_position", LongType()),
    StructField("last_contact", LongType()),
    StructField("longitude", DoubleType()),
    StructField("latitude", DoubleType()),
    StructField("baro_altitude", DoubleType()),
    StructField("on_ground", BooleanType()),
    StructField("velocity", DoubleType()),
    StructField("true_track", DoubleType()),
    StructField("vertical_rate", DoubleType()),
    StructField("geo_altitude", DoubleType()),
    StructField("squawk", StringType()),
    StructField("spi", BooleanType()),
    StructField("position_source", IntegerType()),
    StructField("ingest_ts", LongType()),
])

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", BOOTSTRAP)
       .option("subscribe", TOPIC)
       .option("startingOffsets", "earliest")
       .load())

events = (raw
          .select(F.from_json(F.col("value").cast("string"), schema).alias("e"))
          .select("e.*")
          .filter(F.col("icao24").isNotNull())
          .withColumn("event_time", F.col("ingest_ts").cast("timestamp")))


# ---------- 1) aircraft_latest: son movqe (upsert) ----------
def upsert_latest(batch_df, batch_id):
    w = Window.partitionBy("icao24").orderBy(
        F.col("last_contact").desc_nulls_last(), F.col("ingest_ts").desc())
    latest = (batch_df.withColumn("rn", F.row_number().over(w))
              .filter("rn = 1").drop("rn").collect())
    if not latest:
        return

    data = [(r.icao24, r.callsign, r.origin_country, r.time_position,
             r.last_contact, r.longitude, r.latitude, r.baro_altitude,
             r.geo_altitude, r.on_ground, r.velocity, r.true_track,
             r.vertical_rate, r.squawk) for r in latest]

    sql = """
        INSERT INTO aircraft_latest
            (icao24, callsign, origin_country, time_position, last_contact,
             longitude, latitude, baro_altitude, geo_altitude, on_ground,
             velocity, true_track, vertical_rate, squawk, last_update)
        VALUES %s
        ON CONFLICT (icao24) DO UPDATE SET
            callsign       = EXCLUDED.callsign,
            origin_country = EXCLUDED.origin_country,
            time_position  = EXCLUDED.time_position,
            last_contact   = EXCLUDED.last_contact,
            longitude      = EXCLUDED.longitude,
            latitude       = EXCLUDED.latitude,
            baro_altitude  = EXCLUDED.baro_altitude,
            geo_altitude   = EXCLUDED.geo_altitude,
            on_ground      = EXCLUDED.on_ground,
            velocity       = EXCLUDED.velocity,
            true_track     = EXCLUDED.true_track,
            vertical_rate  = EXCLUDED.vertical_rate,
            squawk         = EXCLUDED.squawk,
            last_update    = now()
        WHERE aircraft_latest.last_contact IS NULL
           OR EXCLUDED.last_contact >= aircraft_latest.last_contact
    """
    template = ("(%s, %s, %s, to_timestamp(%s) AT TIME ZONE 'UTC', "
                "to_timestamp(%s) AT TIME ZONE 'UTC', %s, %s, %s, %s, %s, "
                "%s, %s, %s, %s, now())")
    with psycopg2.connect(**PG) as conn, conn.cursor() as cur:
        execute_values(cur, sql, data, template=template)
    print(f"[latest] batch {batch_id}: {len(data)} teyyare upsert edildi",
          flush=True)


# ---------- 2) flight_metrics_1min: window aqreqati ----------
metrics = (events
           .filter(F.col("on_ground") == False)   # noqa: E712
           .withWatermark("event_time", "2 minutes")
           .groupBy(F.window("event_time", "1 minute"))
           .agg(F.approx_count_distinct("icao24").alias("active_flights"),
                F.avg("baro_altitude").alias("avg_altitude"),
                F.avg("velocity").alias("avg_velocity"),
                F.approx_count_distinct(
                    F.when(F.abs("vertical_rate") > VR_THRESHOLD,
                           F.col("icao24"))).alias("anomaly_count"))
           .select(F.col("window.start").cast("long").alias("ws"),
                   F.col("window.end").cast("long").alias("we"),
                   "active_flights", "avg_altitude", "avg_velocity",
                   "anomaly_count"))


def upsert_metrics(batch_df, batch_id):
    rows = batch_df.collect()
    if not rows:
        return
    data = [(r.ws, r.we, r.active_flights, r.avg_altitude, r.avg_velocity,
             r.anomaly_count) for r in rows]
    sql = """
        INSERT INTO flight_metrics_1min
            (window_start, window_end, active_flights, avg_altitude,
             avg_velocity, anomaly_count)
        VALUES %s
        ON CONFLICT (window_start) DO UPDATE SET
            window_end     = EXCLUDED.window_end,
            active_flights = EXCLUDED.active_flights,
            avg_altitude   = EXCLUDED.avg_altitude,
            avg_velocity   = EXCLUDED.avg_velocity,
            anomaly_count  = EXCLUDED.anomaly_count
    """
    template = ("(to_timestamp(%s) AT TIME ZONE 'UTC', "
                "to_timestamp(%s) AT TIME ZONE 'UTC', %s, %s, %s, %s)")
    with psycopg2.connect(**PG) as conn, conn.cursor() as cur:
        execute_values(cur, sql, data, template=template)
    print(f"[metrics] batch {batch_id}: {len(data)} window upsert edildi",
          flush=True)

# 3) aircraft_positions: movqe tarixcesi (append-only)
def insert_positions(batch_df, batch_id):
    rows = (batch_df
            .filter(F.col("time_position").isNotNull()
                    & F.col("latitude").isNotNull()
                    & F.col("longitude").isNotNull()
                    & (F.col("on_ground") == False))   # noqa: E712
            .dropDuplicates(["icao24", "time_position"])
            .collect())
    if not rows:
        return

    data = [(r.icao24, r.time_position, r.callsign, r.latitude, r.longitude,
             r.baro_altitude, r.velocity, r.true_track, r.vertical_rate)
            for r in rows]
    sql = """
        INSERT INTO aircraft_positions
            (icao24, time_position, callsign, latitude, longitude,
             baro_altitude, velocity, true_track, vertical_rate)
        VALUES %s
        ON CONFLICT (icao24, time_position) DO NOTHING
    """
    template = ("(%s, to_timestamp(%s) AT TIME ZONE 'UTC', %s, %s, %s, "
                "%s, %s, %s, %s)")
    with psycopg2.connect(**PG) as conn, conn.cursor() as cur:
        execute_values(cur, sql, data, template=template)
    print(f"[positions] batch {batch_id}: {len(data)} movqe yoxlandi",
          flush=True)


q1 = (events.writeStream
      .foreachBatch(upsert_latest)
      .option("checkpointLocation", "/opt/checkpoints/latest-v3")
      .trigger(processingTime="10 seconds")
      .start())

q2 = (metrics.writeStream
      .outputMode("update")
      .foreachBatch(upsert_metrics)
      .option("checkpointLocation", "/opt/checkpoints/metrics-v3")
      .trigger(processingTime="10 seconds")
      .start())

q3 = (events.writeStream
      .foreachBatch(insert_positions)
      .option("checkpointLocation", "/opt/checkpoints/positions-v2")
      .trigger(processingTime="10 seconds")
      .start())

spark.streams.awaitAnyTermination()