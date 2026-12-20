FROM python:3.11-slim-bookworm
ENV PIP_NO_CACHE_DIR=1 PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
RUN apt-get update && apt-get install -y --no-install-recommends \
        openjdk-17-jre-headless procps curl libdigest-sha-perl bash \
    && rm -rf /var/lib/apt/lists/*
# Airflow owns its resolver. Spark tasks use a different Python environment.
RUN curl -fsSL --retry 4 https://raw.githubusercontent.com/apache/airflow/constraints-3.2.2/constraints-3.11.txt -o /tmp/constraints \
    && echo "f0bfff7bc49519f65bd5921e5229b36a7c0e2f57ae78e4789dd9b6ab1f56ba66  /tmp/constraints" | sha256sum -c - \
    && python -m pip install -c /tmp/constraints apache-airflow==3.2.2 psycopg2-binary asyncpg \
    && python -m pip check && python -c 'import asyncpg, psycopg2'
WORKDIR /project
COPY requirements.lock ./
COPY scripts/delta_jars.sh scripts/
RUN python -m venv /opt/engine && /opt/engine/bin/pip install -r requirements.lock \
    && /opt/engine/bin/pip check && bash scripts/delta_jars.sh /opt/delta \
    && useradd -m -u 10001 runner && mkdir -p work spark-warehouse \
    && chown runner:runner work spark-warehouse
COPY src/ src/
COPY schemas/ schemas/
COPY fixtures/ fixtures/
COPY sql/ sql/
COPY scripts/ scripts/
COPY jobs/airflow/ jobs/airflow/
USER runner
ENV HOME=/home/runner AIRFLOW_HOME=/home/runner/airflow \
    ML_ROOT=/project/work MARKETLAKE_DELTA_JARS=/opt/delta/delta-spark_2.12-3.3.1.jar,/opt/delta/delta-storage-3.3.1.jar
CMD ["python", "scripts/airflow_drill.py"]
