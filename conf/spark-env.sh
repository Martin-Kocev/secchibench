#!/usr/bin/env sh

export SPARK_HOME="${SPARK_HOME:-/opt/spark}"
export SPARK_LOCAL_DIRS="${SPARK_LOCAL_DIR:-/opt/spark/work}"
export SPARK_LOG_DIR="${SPARK_LOG_DIR:-/opt/benchmark/logs/spark}"
export SPARK_WORKER_DIR="${SPARK_WORKER_DIR:-/opt/spark/work/worker}"
export SPARK_MASTER_HOST="${SPARK_MASTER_HOST:-spark-master}"
export SPARK_MASTER_PORT="${SPARK_MASTER_PORT:-7077}"
export SPARK_MASTER_WEBUI_PORT="${SPARK_MASTER_WEBUI_PORT:-8080}"
export SPARK_WORKER_WEBUI_PORT="${SPARK_WORKER_WEBUI_PORT:-8081}"
export SPARK_DAEMON_JAVA_OPTS="${SPARK_DAEMON_JAVA_OPTS:--Dlog4j.configurationFile=file:/opt/spark/conf/log4j2.properties}"
export PYSPARK_PYTHON="${PYSPARK_PYTHON:-/usr/bin/python3}"
