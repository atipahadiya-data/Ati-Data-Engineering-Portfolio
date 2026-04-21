##############################################################################
# orchestration/dags/processing_dag.py
#
# PURPOSE:
#   Defines the Airflow DAG that orchestrates the transformation layer.
#   Schedules and monitors:
#     1. S3 file check        verify new files exist in S3
#     2. COPY INTO trades     load S3 trades files into Snowflake RAW
#     3. COPY INTO quotes     load S3 quotes files into Snowflake RAW
#     4. COPY INTO fundamentals
#     5. dbt run              transform RAW → STAGING → DIM → FCT → MART
#     6. dbt test             run data quality tests
#     7. pipeline summary     log results
#
# SCHEDULE:
#   Runs every day at 6 AM UTC.
#   Processes previous day's data that landed in S3 overnight.
#   dbt rebuilds all models with fresh data.
#
# TASK DEPENDENCIES:
#   start
#     ↓
#   check_s3_files
#     ↓
#   copy_trades  copy_quotes  copy_fundamentals  (parallel)
#     ↓           ↓            ↓
#   dbt_run       (waits for all three COPY INTO to complete)
#     ↓
#   dbt_test
#     ↓
#   pipeline_summary
#     ↓
#   end
#
# HOW TO ACTIVATE:
#   1. Open http://localhost:8080
#   2. Find "stockstream_transformation" DAG
#   3. Toggle the switch to ON
#   4. Click play to trigger manually for first run
##############################################################################


# ─────────────────────────────────────────────────────────────
# IMPORTS
# ─────────────────────────────────────────────────────────────

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.dates import days_ago

import os
import logging

logger = logging.getLogger(__name__)


# ─────────────────────────────────────────────────────────────
# DEFAULT ARGUMENTS
# ─────────────────────────────────────────────────────────────

default_args = {
    "owner"           : "stockstream",
    "depends_on_past" : False,
    # Each daily run is independent
    # If yesterday's dbt run failed, today's still runs

    "email_on_failure": False,
    "email_on_retry"  : False,

    "retries"         : 1,
    # Retry once on failure
    # COPY INTO and dbt are idempotent — safe to retry

    "retry_delay"     : timedelta(minutes=5),
    # Wait 5 minutes before retrying
    # Gives Snowflake time to recover from transient errors

    "execution_timeout": timedelta(hours=1),
    # Kill any task running longer than 1 hour
    # dbt full refresh can take a while but should not exceed 1 hour
}


# ─────────────────────────────────────────────────────────────
# TASK FUNCTIONS
# ─────────────────────────────────────────────────────────────

def check_s3_files(**context):
    """
    Checks that S3 has new files to process before running
    COPY INTO. Prevents running empty COPY INTO commands.

    Checks for files dated today or yesterday in:
      s3://stockstream-data/raw/trades/
      s3://stockstream-data/raw/quotes/
      s3://stockstream-data/raw/fundamentals/

    Args:
        **context: Airflow context dict.

    Raises:
        Exception if no files found in S3.
    """
    import boto3
    from datetime import date, timedelta as td

    s3_bucket  = os.getenv("S3_BUCKET", "stockstream-data")
    aws_region = os.getenv("AWS_REGION", "ap-south-1")

    s3_client = boto3.client(
        "s3",
        region_name           = aws_region,
        aws_access_key_id     = os.getenv("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key = os.getenv("AWS_SECRET_ACCESS_KEY"),
    )

    # Check for files from today or yesterday
    today     = date.today().strftime("%Y-%m-%d")
    yesterday = (date.today() - td(days=1)).strftime("%Y-%m-%d")

    prefixes = [
        f"raw/trades/",
        f"raw/quotes/",
        f"raw/fundamentals/",
    ]

    total_files = 0

    for prefix in prefixes:
        response = s3_client.list_objects_v2(
            Bucket = s3_bucket,
            Prefix = prefix,
        )
        # list_objects_v2 lists all objects with the given prefix
        # Returns up to 1000 objects by default

        files = response.get("Contents", [])
        # Contents is a list of object metadata dicts
        # Empty list if no files found

        recent_files = [
            f for f in files
            if today in f["Key"] or yesterday in f["Key"]
        ]
        # Filter to only files from today or yesterday
        # f["Key"] is the S3 object path e.g. raw/trades/AAPL/2024-03-15.json

        total_files += len(recent_files)
        logger.info(
            f"Found {len(recent_files)} recent files in s3://{s3_bucket}/{prefix}"
        )

    if total_files == 0:
        raise Exception(
            f"No recent files found in s3://{s3_bucket}/raw/. "
            f"Run the ingestion pipeline first."
        )
        # Raising exception marks task as FAILED
        # Downstream COPY INTO tasks will be skipped

    logger.info(f"Total recent files found: {total_files}. Proceeding with COPY INTO.")

    context["task_instance"].xcom_push(
        key   = "total_s3_files",
        value = total_files,
    )


def copy_into_snowflake(table: str, s3_prefix: str, **context):
    """
    Runs COPY INTO command to load S3 files into Snowflake RAW table.
    Idempotent — Snowflake tracks loaded files and never loads same file twice.

    Args:
        table:     Snowflake table name e.g. "TRADES"
        s3_prefix: S3 path prefix e.g. "trades"
        **context: Airflow context dict.
    """
    import snowflake.connector

    logger.info(f"Starting COPY INTO RAW.{table} from S3 prefix: {s3_prefix}")

    conn = snowflake.connector.connect(
        account   = os.getenv("SNOWFLAKE_ACCOUNT",   "PAIRYSX-QZ86162"),
        user      = os.getenv("SNOWFLAKE_USER"),
        password  = os.getenv("SNOWFLAKE_PASSWORD"),
        role      = os.getenv("SNOWFLAKE_ROLE",      "ACCOUNTADMIN"),
        database  = os.getenv("SNOWFLAKE_DATABASE",  "STOCKSTREAM"),
        warehouse = os.getenv("SNOWFLAKE_WAREHOUSE", "STOCKSTREAM_WH"),
        schema    = "RAW",
    )

    cursor = conn.cursor()

    try:
        # Set context
        cursor.execute("USE DATABASE STOCKSTREAM")
        cursor.execute("USE WAREHOUSE STOCKSTREAM_WH")
        cursor.execute("USE SCHEMA RAW")

        # Run COPY INTO
        copy_sql = f"""
            COPY INTO RAW.{table} (raw_data, source_file)
            FROM (
                SELECT
                    $1,
                    METADATA$FILENAME
                FROM @RAW.S3_STOCKSTREAM_STAGE/{s3_prefix}/
            )
            FILE_FORMAT = (
                TYPE = 'JSON'
                STRIP_OUTER_ARRAY = TRUE
            )
            ON_ERROR = CONTINUE
        """
        # ON_ERROR = CONTINUE skips bad records
        # Snowflake tracks which files were loaded
        # Running COPY INTO twice on same files = no duplicate loads

        cursor.execute(copy_sql)
        results = cursor.fetchall()
        # fetchall() returns the COPY INTO result set
        # Each row shows: file name, status, rows loaded, errors

        total_rows = 0
        for row in results:
            file_name  = row[0]
            status     = row[1]
            rows_loaded= row[3] if len(row) > 3 else 0
            total_rows += rows_loaded if rows_loaded else 0
            logger.info(f"  {file_name} → {status} ({rows_loaded} rows)")

        logger.info(
            f"COPY INTO RAW.{table} complete. "
            f"Total rows loaded: {total_rows}"
        )

        context["task_instance"].xcom_push(
            key   = f"rows_loaded_{table.lower()}",
            value = total_rows,
        )

    finally:
        cursor.close()
        conn.close()
        # Always close connection — Snowflake charges per second of usage


def copy_into_trades(**context):
    """Wrapper for copy_into_snowflake for TRADES table."""
    copy_into_snowflake(
        table     = "TRADES",
        s3_prefix = "trades",
        **context
    )


def copy_into_quotes(**context):
    """Wrapper for copy_into_snowflake for QUOTES table."""
    copy_into_snowflake(
        table     = "QUOTES",
        s3_prefix = "quotes",
        **context
    )


def copy_into_fundamentals(**context):
    """Wrapper for copy_into_snowflake for FUNDAMENTALS table."""
    copy_into_snowflake(
        table     = "FUNDAMENTALS",
        s3_prefix = "fundamentals",
        **context
    )


def log_transformation_summary(**context):
    """
    Logs a summary of the entire transformation pipeline run.
    Pulls XCom values from upstream tasks.

    Args:
        **context: Airflow context dict.
    """
    ti = context["task_instance"]

    total_s3_files      = ti.xcom_pull(task_ids="check_s3_files",        key="total_s3_files")
    rows_trades         = ti.xcom_pull(task_ids="copy_trades",            key="rows_loaded_trades")
    rows_quotes         = ti.xcom_pull(task_ids="copy_quotes",            key="rows_loaded_quotes")
    rows_fundamentals   = ti.xcom_pull(task_ids="copy_fundamentals",      key="rows_loaded_fundamentals")

    logger.info("=" * 60)
    logger.info("StockStream Transformation Pipeline Summary")
    logger.info(f"  Execution date        : {context['execution_date']}")
    logger.info(f"  S3 files processed    : {total_s3_files}")
    logger.info(f"  Rows loaded trades    : {rows_trades}")
    logger.info(f"  Rows loaded quotes    : {rows_quotes}")
    logger.info(f"  Rows loaded fund.     : {rows_fundamentals}")
    logger.info(f"  dbt run               : completed")
    logger.info(f"  dbt test              : completed")
    logger.info("=" * 60)


# ─────────────────────────────────────────────────────────────
# DAG DEFINITION
# ─────────────────────────────────────────────────────────────

with DAG(
    dag_id="stockstream_transformation",
    # Unique identifier shown in Airflow UI

    description="StockStream transformation: S3 → Snowflake RAW → dbt models",

    schedule="0 6 * * *",
    # Cron expression: 0 6 * * *
    # Runs every day at 6:00 AM UTC
    # Format: minute hour day month weekday
    # 0 6 * * * = minute 0, hour 6, every day, every month, every weekday

    start_date=days_ago(1),
    catchup=False,
    # Do not backfill — only run going forward

    default_args=default_args,

    tags=["stockstream", "transformation", "dbt", "snowflake"],

    max_active_runs=1,
    # Only one transformation run at a time
    # Prevents concurrent dbt runs on the same Snowflake database

) as dag:

    # ── TASK 1: START ─────────────────────────────────────
    start = EmptyOperator(task_id="start")


    # ── TASK 2: CHECK S3 FILES ────────────────────────────
    check_s3 = PythonOperator(
        task_id        = "check_s3_files",
        python_callable= check_s3_files,
        # Verifies S3 has files before running COPY INTO
        # Fails fast if S3 is empty
    )


    # ── TASK 3: COPY INTO TRADES ──────────────────────────
    copy_trades = PythonOperator(
        task_id        = "copy_trades",
        python_callable= copy_into_trades,
        # Loads raw/trades/ files into RAW.TRADES
    )


    # ── TASK 4: COPY INTO QUOTES ──────────────────────────
    copy_quotes = PythonOperator(
        task_id        = "copy_quotes",
        python_callable= copy_into_quotes,
        # Loads raw/quotes/ files into RAW.QUOTES
        # Runs in parallel with copy_trades
    )


    # ── TASK 5: COPY INTO FUNDAMENTALS ───────────────────
    copy_fundamentals = PythonOperator(
        task_id        = "copy_fundamentals",
        python_callable= copy_into_fundamentals,
        # Loads raw/fundamentals/ files into RAW.FUNDAMENTALS
        # Runs in parallel with copy_trades and copy_quotes
    )


    # ── TASK 6: DBT RUN ───────────────────────────────────
    dbt_run = BashOperator(
        task_id     = "dbt_run",
        bash_command= (
            "cd $DBT_PROJECT_DIR && "
            "dbt run "
            "--profiles-dir /home/airflow/.dbt "
            "--project-dir $DBT_PROJECT_DIR "
            "--no-use-colors "
        ),
        # BashOperator runs a shell command.
        # cd to dbt project directory first.
        # dbt run builds all models in order:
        #   STAGING → DIM → FCT → MART
        # --profiles-dir points to our profiles.yml
        # --no-use-colors removes ANSI color codes from Airflow logs
        #
        # Environment variables available in bash:
        # $DBT_PROJECT_DIR = /opt/airflow/dbt/stockstream
        # $SNOWFLAKE_USER, $SNOWFLAKE_PASSWORD etc from docker-compose
    )


    # ── TASK 7: DBT TEST ──────────────────────────────────
    dbt_test = BashOperator(
        task_id     = "dbt_test",
        bash_command= (
            "cd $DBT_PROJECT_DIR && "
            "dbt test "
            "--profiles-dir /home/airflow/.dbt "
            "--project-dir $DBT_PROJECT_DIR "
            "--no-use-colors "
        ),
        # dbt test runs all data quality tests defined in
        # schema.yml files inside the models/ folder.
        # Tests include:
        #   not_null    field must not be null
        #   unique      field must be unique
        #   accepted_values  field must be one of defined values
        # Runs after dbt run — tests the models that were just built.
    )


    # ── TASK 8: PIPELINE SUMMARY ──────────────────────────
    pipeline_summary = PythonOperator(
        task_id        = "pipeline_summary",
        python_callable= log_transformation_summary,
        # Logs stats from all upstream tasks
    )


    # ── TASK 9: END ───────────────────────────────────────
    end = EmptyOperator(task_id="end")


    # ─────────────────────────────────────────────────────
    # TASK DEPENDENCIES
    #
    # start
    #   ↓
    # check_s3
    #   ↓
    # copy_trades  copy_quotes  copy_fundamentals  (parallel)
    #   ↓              ↓              ↓
    #              dbt_run            (waits for all three)
    #                ↓
    #             dbt_test
    #                ↓
    #         pipeline_summary
    #                ↓
    #               end
    # ─────────────────────────────────────────────────────

    start >> check_s3

    check_s3 >> [copy_trades, copy_quotes, copy_fundamentals]
    # >> with a list means all three run in parallel
    # Airflow starts all three simultaneously after check_s3 succeeds
    # This is faster than running them sequentially

    [copy_trades, copy_quotes, copy_fundamentals] >> dbt_run
    # dbt_run waits for ALL three COPY INTO tasks to complete
    # If any COPY INTO fails, dbt_run is skipped

    dbt_run >> dbt_test >> pipeline_summary >> end