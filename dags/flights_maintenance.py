from datetime import datetime, timedelta

from airflow.sdk import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

CONN_ID = "flights_pg"

with DAG(
    dag_id="flights_maintenance",
    description="Flights pipeline: health-check ve temizlik",
    start_date=datetime(2026, 12, 1),
    schedule="*/10 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    tags=["flights"],
) as dag:

    # Producer/Spark son 5 deqiqede data yazibmi? Yazmayibsa 1/0 -> task FAIL
    check_aircraft_fresh = SQLExecuteQueryOperator(
        task_id="check_aircraft_fresh",
        conn_id=CONN_ID,
        sql="""
            SELECT 1 / CASE WHEN max(last_update) > now() - interval '5 minutes'
                            THEN 1 ELSE 0 END
            FROM aircraft_latest;
        """,
    )

    check_metrics_fresh = SQLExecuteQueryOperator(
        task_id="check_metrics_fresh",
        conn_id=CONN_ID,
        sql="""
            SELECT 1 / CASE WHEN max(window_start) > now() - interval '5 minutes'
                            THEN 1 ELSE 0 END
            FROM flight_metrics_1min;
        """,
    )

    # Data keyfiyyeti: yanlis koordinat olmamalidir
    check_coordinates = SQLExecuteQueryOperator(
        task_id="check_coordinates",
        conn_id=CONN_ID,
        sql="""
            SELECT 1 / CASE WHEN count(*) = 0 THEN 1 ELSE 0 END
            FROM aircraft_latest
            WHERE latitude  NOT BETWEEN -90  AND 90
               OR longitude NOT BETWEEN -180 AND 180;
        """,
    )

    # Musteqil task (asililiq yoxdur): yoxlamalardan biri dussə butun DAG run "Failed" olur
    cleanup_old_metrics = SQLExecuteQueryOperator(
        task_id="cleanup_old_metrics",
        conn_id=CONN_ID,
        sql="DELETE FROM flight_metrics_1min "
            "WHERE window_start < now() - interval '7 days';",
    )

    cleanup_old_positions = SQLExecuteQueryOperator(
        task_id="cleanup_old_positions",
        conn_id=CONN_ID,
        sql="DELETE FROM aircraft_positions "
            "WHERE time_position < now() - interval '24 hours';",
    )