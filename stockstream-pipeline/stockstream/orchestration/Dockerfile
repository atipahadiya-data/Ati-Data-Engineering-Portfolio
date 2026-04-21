##############################################################################
# orchestration/Dockerfile
#
# PURPOSE:
#   Builds a custom Apache Airflow Docker image for StockStream.
#   Starts from the official Airflow image and adds:
#     - Our Python dependencies from requirements.txt
#     - dbt project files for running transformations
#     - dbt profiles.yml for Snowflake connection
#
# BUILD CONTEXT:
#   Build context is stockstream/ root folder (not orchestration/).
#   This is set in docker-compose.yml:
#     build:
#       context: ..
#       dockerfile: orchestration/Dockerfile
#
#   Because context is stockstream/, all COPY paths are relative
#   to stockstream/:
#     orchestration/requirements.txt
#     transformation/stockstream/
#     transformation/stockstream/profiles.yml
#
# HOW TO BUILD:
#   cd orchestration
#   docker-compose --env-file ../.env up --build
##############################################################################


# ─────────────────────────────────────────────────────────────
# BASE IMAGE
# ─────────────────────────────────────────────────────────────

FROM apache/airflow:2.9.0
# Official Apache Airflow image.
# Contains Python 3.11 and Airflow 2.9.0 pre-installed.
# We add our project-specific packages on top.


# ─────────────────────────────────────────────────────────────
# SWITCH TO ROOT FOR SYSTEM PACKAGES
# ─────────────────────────────────────────────────────────────

USER root
# Need root to install system packages.
# We switch back to airflow user after installation.

RUN apt-get update && apt-get install -y \
    gcc \
    # Required by confluent-kafka which has C extensions

    git \
    # Required by dbt for project version tracking

    curl \
    # Used in Docker health checks and debugging

    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*
    # Clean up to reduce image size


# ─────────────────────────────────────────────────────────────
# SWITCH BACK TO AIRFLOW USER
# ─────────────────────────────────────────────────────────────

USER airflow
# All subsequent commands run as airflow user.
# Never run production containers as root.


# ─────────────────────────────────────────────────────────────
# INSTALL PYTHON DEPENDENCIES
#
# IMPORTANT: Path is relative to build context (stockstream/)
# not relative to this Dockerfile location (orchestration/).
# ─────────────────────────────────────────────────────────────
RUN pip install --upgrade pip setuptools wheel
COPY orchestration/requirements.txt /opt/airflow/requirements.txt
# Context is stockstream/ so path is:
#   stockstream/orchestration/requirements.txt
# Inside container it goes to:
#   /opt/airflow/requirements.txt

RUN pip install --no-cache-dir -r /opt/airflow/requirements.txt
# Installs all packages from requirements.txt.
# --no-cache-dir saves disk space.
# Layer is cached by Docker — only reruns if requirements.txt changes.


# ─────────────────────────────────────────────────────────────
# COPY DBT PROJECT
#
# Copies the entire dbt project into the container.
# Airflow DAG tasks run dbt commands against this project.
# ─────────────────────────────────────────────────────────────

COPY --chown=airflow:root \
    transformation/stockstream \
    /opt/airflow/dbt/stockstream
# Context is stockstream/ so path is:
#   stockstream/transformation/stockstream/
# Inside container it goes to:
#   /opt/airflow/dbt/stockstream/
#
# --chown=airflow:root sets ownership to airflow user
# so dbt can read and write project files
#
# DAG tasks run:
#   dbt run --project-dir /opt/airflow/dbt/stockstream


# ─────────────────────────────────────────────────────────────
# CREATE DBT PROFILES DIRECTORY
# ─────────────────────────────────────────────────────────────

RUN mkdir -p /home/airflow/.dbt
# Creates ~/.dbt directory for the airflow user.
# dbt looks for profiles.yml in this location by default.
# Must be created before copying profiles.yml into it.


# ─────────────────────────────────────────────────────────────
# COPY DBT PROFILES
#
# profiles.yml tells dbt how to connect to Snowflake.
# Credentials are read from environment variables at runtime:
#   user: "{{ env_var('SNOWFLAKE_USER') }}"
#   password: "{{ env_var('SNOWFLAKE_PASSWORD') }}"
# So no hardcoded credentials in this file.
# ─────────────────────────────────────────────────────────────

COPY --chown=airflow:root \
    transformation/stockstream/profiles.yml \
    /home/airflow/.dbt/profiles.yml
# Context is stockstream/ so path is:
#   stockstream/transformation/stockstream/profiles.yml
# Inside container it goes to:
#   /home/airflow/.dbt/profiles.yml


# ─────────────────────────────────────────────────────────────
# ENVIRONMENT VARIABLES
# ─────────────────────────────────────────────────────────────

ENV AIRFLOW_HOME=/opt/airflow
# Airflow home directory inside container.
# All Airflow config, logs, and DAGs live here.

ENV PYTHONPATH=/opt/airflow
# Adds Airflow home to Python path.
# Allows importing shared utilities from DAG files.

ENV DBT_PROJECT_DIR=/opt/airflow/dbt/stockstream
# Path to dbt project inside container.
# DAG tasks reference this when running dbt commands:
#   dbt run --project-dir $DBT_PROJECT_DIR


# ─────────────────────────────────────────────────────────────
# HEALTHCHECK
# ─────────────────────────────────────────────────────────────

HEALTHCHECK --interval=30s --timeout=10s --start-period=60s --retries=3 \
    CMD curl -f http://localhost:8080/health || exit 1
# Checks Airflow webserver health endpoint every 30 seconds.
# --start-period=60s gives Airflow time to boot before first check.
# If health check fails 3 times → container marked unhealthy.