##############################################################################
# orchestration/dags/ingestion_dag.py
#
# PURPOSE:
#   Defines the Airflow DAG that orchestrates the ingestion layer.
#   Schedules and monitors:
#     1. FastAPI health check    verify API is running
#     2. Kafka Producer          fetch from yFinance → publish to Kafka
#     3. Kafka Consumer          Kafka → S3
#     4. Streaming Processor     Kafka → Snowflake STREAMING
#
# WHAT IS A DAG:
#   DAG = Directed Acyclic Graph
#   It is a collection of tasks with defined dependencies.
#   "Directed"  = tasks flow in one direction
#   "Acyclic"   = no circular dependencies
#   "Graph"     = tasks are nodes, dependencies are edges
#
# SCHEDULE:
#   Runs every 5 minutes.
#   Each run:
#     - Checks FastAPI is healthy
#     - Runs producer for one cycle (fetches all tickers once)
#     - Triggers consumer to flush any pending S3 writes
#     - Triggers streaming processor for one cycle
#
# HOW AIRFLOW EXECUTES THIS:
#   1. Scheduler reads this file every 30 seconds
#   2. When schedule is due, scheduler creates a DAG run
#   3. Scheduler sends task messages to Redis
#   4. Worker picks up tasks from Redis and executes them
#   5. Results stored in PostgreSQL
#   6. Visible in Airflow UI at http://localhost:8080
#
# HOW TO ACTIVATE:
#   1. Start Airflow: docker-compose up --build
#   2. Open http://localhost:8080
#   3. Login: admin / admin
#   4. Find "stockstream_ingestion" DAG
#   5. Toggle the switch to ON (unpause)
#   6. Click the play button to trigger manually
##############################################################################


# ─────────────────────────────────────────────────────────────
# IMPORTS
# ─────────────────────────────────────────────────────────────

from datetime import datetime, timedelta
# datetime  used for DAG start_date and schedule
# timedelta used for retry delays and timeouts

from airflow import DAG
# DAG is the main class that defines a pipeline
# Every Airflow pipeline starts with a DAG object

from airflow.operators.python import PythonOperator
# PythonOperator executes a Python function as a task
# Most flexible operator — can run any Python code

from airflow.operators.bash import BashOperator
# BashOperator executes a shell command as a task
# Used for running producer.py and consumer.py scripts

from airflow.operators.empty import EmptyOperator
# EmptyOperator does nothing — used as start/end markers
# Makes the DAG graph cleaner and easier to read

from airflow.utils.dates import days_ago
# days_ago(1) returns yesterday's date
# Used for start_date — tells Airflow when to start scheduling

import os
import sys
import requests
import logging

logger = logging.getLogger(__name__)


# ─────────────────────────────────────────────────────────────
# DEFAULT ARGUMENTS
#
# These arguments are applied to every task in the DAG
# unless a task overrides them individually.
# ─────────────────────────────────────────────────────────────

default_args = {
    "owner": "stockstream",
    # Who owns this DAG — shown in the Airflow UI
    # Useful when multiple teams share one Airflow instance

    "depends_on_past": False,
    # Each DAG run is independent of previous runs
    # If yesterday's run failed, today's run still starts
    # Set to True if each run depends on the previous run succeeding

    "email_on_failure": False,
    # Do not send email on task failure
    # Set to True and configure SMTP in production

    "email_on_retry": False,
    # Do not send email on task retry

    "retries": 2,
    # Retry failed tasks up to 2 times before marking as failed
    # Handles transient errors like network timeouts

    "retry_delay": timedelta(minutes=1),
    # Wait 1 minute between retries
    # Gives services time to recover before retrying

    "execution_timeout": timedelta(minutes=10),
    # Kill any task that runs longer than 10 minutes
    # Prevents stuck tasks from blocking the entire pipeline
}


# ─────────────────────────────────────────────────────────────
# TASK FUNCTIONS
#
# Python functions executed by PythonOperator tasks.
# Each function does one specific job.
# ─────────────────────────────────────────────────────────────

def check_fastapi_health(**context):
    """
    Checks that the FastAPI yFinance service is running and healthy.
    Raises an exception if the API is not responding.
    This task must succeed before the producer task runs.

    Args:
        **context: Airflow context dict passed by PythonOperator.
                   Contains execution date, task instance, etc.
    """
    api_base_url = os.getenv("API_BASE_URL", "http://host.docker.internal:8000")
    health_url   = f"{api_base_url}/health"

    logger.info(f"Checking FastAPI health at {health_url}")

    try:
        response = requests.get(health_url, timeout=10)
        # timeout=10 prevents hanging if FastAPI is not responding

        response.raise_for_status()
        # Raises HTTPError for 4xx and 5xx responses

        health_data = response.json()
        logger.info(f"FastAPI is healthy: {health_data.get('app')} v{health_data.get('version')}")
        logger.info(f"Tickers available: {health_data.get('tickers')}")

        # Push health data to XCom so downstream tasks can use it
        context["task_instance"].xcom_push(
            key   = "api_status",
            value = health_data.get("status"),
        )
        # XCom = Cross-Communication — Airflow's way of passing
        # data between tasks in the same DAG run.
        # task_instance.xcom_push saves a value.
        # task_instance.xcom_pull retrieves it in another task.

    except requests.exceptions.ConnectionError:
        raise Exception(
            f"FastAPI is not running at {api_base_url}. "
            f"Start it with: uvicorn main:app --host 0.0.0.0 --port 8000"
        )
        # Raising an exception marks this task as FAILED
        # Airflow will retry based on retries=2 in default_args
        # After all retries fail, downstream tasks are skipped

    except requests.exceptions.Timeout:
        raise Exception(
            f"FastAPI did not respond within 10 seconds at {health_url}"
        )

    except Exception as e:
        raise Exception(f"FastAPI health check failed: {str(e)}")


def run_producer_cycle(**context):
    """
    Runs one complete producer cycle.
    Fetches stock data from FastAPI and publishes to Kafka.
    Imports and calls the producer logic directly.

    Args:
        **context: Airflow context dict.
    """
    logger.info("Starting Kafka producer cycle")

    # Add producer path to Python path so we can import it
    producer_path = "/opt/airflow/ingestion/kafka_producer"
    if producer_path not in sys.path:
        sys.path.insert(0, producer_path)

    try:
        # Import producer components
        from confluent_kafka import Producer
        import json
        import requests as req

        api_base_url = os.getenv("API_BASE_URL", "http://host.docker.internal:8000")
        tickers_raw  = os.getenv("TICKERS", '["AAPL","GOOGL","MSFT","AMZN","TSLA","META","NVDA","NFLX"]')
        tickers      = json.loads(tickers_raw)

        topic_trades       = os.getenv("KAFKA_TOPIC_TRADES",       "stock.trades")
        topic_quotes       = os.getenv("KAFKA_TOPIC_QUOTES",       "stock.quotes")
        topic_fundamentals = os.getenv("KAFKA_TOPIC_FUNDAMENTALS", "stock.fundamentals")

        # Kafka producer config
        kafka_config = {
            "bootstrap.servers" : os.getenv("KAFKA_BOOTSTRAP_SERVER"),
            "security.protocol" : "SASL_SSL",
            "sasl.mechanisms"   : "PLAIN",
            "sasl.username"     : os.getenv("KAFKA_API_KEY"),
            "sasl.password"     : os.getenv("KAFKA_API_SECRET"),
            "acks"              : "all",
        }

        producer = Producer(kafka_config)

        total_published = 0

        for ticker in tickers:
            # Fetch trades
            trades_resp = req.get(
                f"{api_base_url}/trades/{ticker}",
                timeout=30
            )
            if trades_resp.status_code == 200:
                trades = trades_resp.json()
                for record in trades:
                    producer.produce(
                        topic    = topic_trades,
                        value    = json.dumps(record).encode("utf-8"),
                        key      = ticker.encode("utf-8"),
                    )
                    total_published += 1

            # Fetch quotes
            quotes_resp = req.get(
                f"{api_base_url}/quotes/{ticker}",
                timeout=30
            )
            if quotes_resp.status_code == 200:
                quote = quotes_resp.json()
                producer.produce(
                    topic = topic_quotes,
                    value = json.dumps(quote).encode("utf-8"),
                    key   = ticker.encode("utf-8"),
                )
                total_published += 1

            # Fetch fundamentals
            fund_resp = req.get(
                f"{api_base_url}/fundamentals/{ticker}",
                timeout=30
            )
            if fund_resp.status_code == 200:
                fundamental = fund_resp.json()
                producer.produce(
                    topic = topic_fundamentals,
                    value = json.dumps(fundamental).encode("utf-8"),
                    key   = ticker.encode("utf-8"),
                )
                total_published += 1

        producer.flush(timeout=30)
        # Wait for all messages to be delivered

        logger.info(f"Producer cycle complete. Published {total_published} messages.")

        # Push stats to XCom
        context["task_instance"].xcom_push(
            key   = "messages_published",
            value = total_published,
        )

    except Exception as e:
        raise Exception(f"Producer cycle failed: {str(e)}")


def run_consumer_cycle(**context):
    """
    Triggers the Kafka consumer to flush pending messages to S3.
    Runs the consumer for a fixed duration then stops.

    Args:
        **context: Airflow context dict.
    """
    import time
    import json
    from confluent_kafka import Consumer as KafkaConsumer
    import boto3

    logger.info("Starting Kafka consumer cycle")

    s3_bucket  = os.getenv("S3_BUCKET", "stockstream-data")
    aws_region = os.getenv("AWS_REGION", "ap-south-1")

    kafka_config = {
        "bootstrap.servers" : os.getenv("KAFKA_BOOTSTRAP_SERVER"),
        "security.protocol" : "SASL_SSL",
        "sasl.mechanisms"   : "PLAIN",
        "sasl.username"     : os.getenv("KAFKA_API_KEY"),
        "sasl.password"     : os.getenv("KAFKA_API_SECRET"),
        "group.id"          : "stockstream-airflow-consumer",
        "auto.offset.reset" : "earliest",
        "enable.auto.commit": False,
    }

    topic_trades       = os.getenv("KAFKA_TOPIC_TRADES",       "stock.trades")
    topic_quotes       = os.getenv("KAFKA_TOPIC_QUOTES",       "stock.quotes")
    topic_fundamentals = os.getenv("KAFKA_TOPIC_FUNDAMENTALS", "stock.fundamentals")

    s3_client = boto3.client(
        "s3",
        region_name          = aws_region,
        aws_access_key_id    = os.getenv("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key= os.getenv("AWS_SECRET_ACCESS_KEY"),
    )

    consumer = KafkaConsumer(kafka_config)
    consumer.subscribe([topic_trades, topic_quotes, topic_fundamentals])

    from collections import defaultdict
    batches    = defaultdict(lambda: defaultdict(list))
    start_time = time.time()
    run_duration = 30
    # Run consumer for 30 seconds then flush to S3

    while time.time() - start_time < run_duration:
        msg = consumer.poll(timeout=1.0)

        if msg is None or msg.error():
            continue

        topic  = msg.topic()
        key    = msg.key().decode("utf-8") if msg.key() else "UNKNOWN"
        value  = json.loads(msg.value().decode("utf-8"))
        batches[topic][key].append(value)

    # Write batches to S3
    total_written = 0
    date_str      = datetime.now().strftime("%Y-%m-%d")

    topic_to_prefix = {
        topic_trades      : "raw/trades",
        topic_quotes      : "raw/quotes",
        topic_fundamentals: "raw/fundamentals",
    }

    for topic, ticker_batches in batches.items():
        prefix = topic_to_prefix.get(topic, "raw/unknown")
        for ticker, records in ticker_batches.items():
            if not records:
                continue
            s3_key      = f"{prefix}/{ticker}/{date_str}.json"
            jsonl_bytes = "\n".join(
                json.dumps(r) for r in records
            ).encode("utf-8")
            s3_client.put_object(
                Bucket      = s3_bucket,
                Key         = s3_key,
                Body        = jsonl_bytes,
                ContentType = "application/json",
            )
            total_written += len(records)
            logger.info(f"S3 write: s3://{s3_bucket}/{s3_key} ({len(records)} records)")

    consumer.commit(asynchronous=False)
    consumer.close()

    logger.info(f"Consumer cycle complete. {total_written} records written to S3.")

    context["task_instance"].xcom_push(
        key   = "records_written_to_s3",
        value = total_written,
    )


def log_pipeline_summary(**context):
    """
    Logs a summary of the entire ingestion pipeline run.
    Pulls XCom values from upstream tasks and prints a report.

    Args:
        **context: Airflow context dict.
    """
    ti = context["task_instance"]

    messages_published   = ti.xcom_pull(task_ids="run_producer",  key="messages_published")
    records_written_to_s3= ti.xcom_pull(task_ids="run_consumer",  key="records_written_to_s3")
    api_status           = ti.xcom_pull(task_ids="check_fastapi", key="api_status")

    logger.info("=" * 60)
    logger.info("StockStream Ingestion Pipeline Summary")
    logger.info(f"  Execution date      : {context['execution_date']}")
    logger.info(f"  FastAPI status      : {api_status}")
    logger.info(f"  Messages published  : {messages_published}")
    logger.info(f"  Records written S3  : {records_written_to_s3}")
    logger.info("=" * 60)


# ─────────────────────────────────────────────────────────────
# DAG DEFINITION
#
# Creates the DAG object with schedule and default args.
# All tasks are defined inside the with block.
# ─────────────────────────────────────────────────────────────

with DAG(
    dag_id="stockstream_ingestion",
    # Unique identifier for this DAG.
    # Shown in the Airflow UI.
    # Used in CLI commands: airflow dags trigger stockstream_ingestion

    description="StockStream ingestion pipeline: yFinance → Kafka → S3",
    # Short description shown in the Airflow UI DAG list.

    schedule=timedelta(minutes=5),
    # Run this DAG every 5 minutes.
    # timedelta(minutes=5) = every 5 minutes
    # Other examples:
    #   timedelta(hours=1)   = every hour
    #   "@daily"             = once per day at midnight
    #   "0 6 * * *"          = every day at 6 AM (cron syntax)

    start_date=days_ago(1),
    # Start scheduling from yesterday.
    # Airflow will not backfill past runs by default.
    # If you want to backfill set catchup=True below.

    catchup=False,
    # Do not run missed DAG runs from start_date until now.
    # We only want to run going forward — not replay history.
    # Set to True if you want Airflow to catch up on missed runs.

    default_args=default_args,
    # Apply the default_args defined above to all tasks.

    tags=["stockstream", "ingestion", "kafka"],
    # Tags for filtering DAGs in the Airflow UI.
    # Click a tag to filter to DAGs with that tag.

    max_active_runs=1,
    # Only allow one run of this DAG at a time.
    # Prevents overlapping runs if a cycle takes longer than 5 minutes.

) as dag:

    # ── TASK 1: START MARKER ──────────────────────────────
    start = EmptyOperator(
        task_id="start",
        # EmptyOperator does nothing — just marks the start of the DAG.
        # Makes the graph visualization cleaner.
    )

    # ── TASK 2: CHECK FASTAPI HEALTH ──────────────────────
    check_fastapi = PythonOperator(
        task_id        = "check_fastapi",
        python_callable= check_fastapi_health,
        # Calls the check_fastapi_health() function defined above.
        # Fails if FastAPI is not running.
        # Producer task will not start if this fails.
    )

    # ── TASK 3: RUN PRODUCER ──────────────────────────────
    run_producer = PythonOperator(
        task_id        = "run_producer",
        python_callable= run_producer_cycle,
        # Fetches from FastAPI and publishes to Kafka.
        # Only runs after check_fastapi succeeds.
    )

    # ── TASK 4: RUN CONSUMER ──────────────────────────────
    run_consumer = PythonOperator(
        task_id        = "run_consumer",
        python_callable= run_consumer_cycle,
        # Reads from Kafka and writes to S3.
        # Runs in parallel with streaming (see below).
        # Only runs after producer succeeds.
    )

    # ── TASK 5: LOG SUMMARY ───────────────────────────────
    pipeline_summary = PythonOperator(
        task_id        = "pipeline_summary",
        python_callable= log_pipeline_summary,
        # Logs stats from all upstream tasks using XCom.
        # Runs after all other tasks complete.
    )

    # ── TASK 6: END MARKER ────────────────────────────────
    end = EmptyOperator(
        task_id="end",
    )

    # ─────────────────────────────────────────────────────
    # TASK DEPENDENCIES
    #
    # >> operator defines execution order.
    # task_a >> task_b means task_b runs after task_a succeeds.
    # [task_a, task_b] >> task_c means task_c runs after both succeed.
    #
    # Our pipeline:
    #   start
    #     ↓
    #   check_fastapi
    #     ↓
    #   run_producer
    #     ↓
    #   run_consumer
    #     ↓
    #   pipeline_summary
    #     ↓
    #   end
    # ─────────────────────────────────────────────────────

    start >> check_fastapi >> run_producer >> run_consumer >> pipeline_summary >> end