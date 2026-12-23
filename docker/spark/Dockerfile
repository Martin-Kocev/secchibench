# syntax=docker/dockerfile:1.7
ARG SPARK_BASE_IMAGE=apache/spark:3.5.8-scala2.12-java17-python3-ubuntu@sha256:dbe5f3b3926b01fa0b818ae8463c2994bfd2945d8db96d2337e23dc62d6fa73d

FROM ubuntu:22.04 AS dbgen-builder

ARG TPCH_DBGEN_REF=32f1c1b92d1664dba542e927d23d86ffa57aa253

RUN apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get install --yes --no-install-recommends \
        build-essential \
        ca-certificates \
        git \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src/tpch-dbgen
RUN git init \
    && git remote add origin https://github.com/electrum/tpch-dbgen.git \
    && git fetch --depth 1 origin "${TPCH_DBGEN_REF}" \
    && git checkout --detach FETCH_HEAD \
    && git rev-parse HEAD > DBGEN_COMMIT \
    && make -j"$(nproc)" \
    && test -x dbgen \
    && test -x qgen \
    && rm -rf .git

FROM ${SPARK_BASE_IMAGE}

ARG SPARK_VERSION=3.5.8
ARG SCALA_VERSION=2.12.18
ARG SCALA_BINARY_VERSION=2.12
ARG JAVA_MAJOR_VERSION=17
ARG HADOOP_AWS_VERSION=3.3.4
ARG AWS_SDK_BUNDLE_VERSION=1.12.262
ARG ICEBERG_VERSION=1.11.0
ARG DELTA_VERSION=3.3.2
ARG HUDI_VERSION=1.2.0
ARG TPCH_DBGEN_REF=32f1c1b92d1664dba542e927d23d86ffa57aa253

USER root

RUN apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get install --yes --no-install-recommends \
        ca-certificates \
        curl \
        jq \
        netcat-openbsd \
        procps \
        python3 \
        python3-pip \
    && rm -rf /var/lib/apt/lists/*

RUN set -eux; \
    download_jar() { \
      group_path="$1"; artifact="$2"; version="$3"; \
      url="https://repo1.maven.org/maven2/${group_path}/${artifact}/${version}/${artifact}-${version}.jar"; \
      curl --fail --location --retry 5 --retry-delay 2 "${url}" --output "/opt/spark/jars/${artifact}-${version}.jar"; \
      test -s "/opt/spark/jars/${artifact}-${version}.jar"; \
    }; \
    download_jar "org/apache/hadoop" "hadoop-aws" "${HADOOP_AWS_VERSION}"; \
    spark_line="$(echo "${SPARK_VERSION}" | cut -d. -f1,2)"; \
    case "${spark_line}" in \
      3.5) \
        download_jar "com/amazonaws" "aws-java-sdk-bundle" "${AWS_SDK_BUNDLE_VERSION}"; \
        download_jar "org/apache/iceberg" "iceberg-aws-bundle" "${ICEBERG_VERSION}"; \
        download_jar "io/delta" "delta-spark_${SCALA_BINARY_VERSION}" "${DELTA_VERSION}" ;; \
      4.1) \
        : "Hudi's Spark 4.1 bundle needs this Parquet module, which Spark omits"; \
        parquet_version="$(basename /opt/spark/jars/parquet-column-*.jar .jar)"; \
        download_jar "org/apache/parquet" "parquet-variant" "${parquet_version#parquet-column-}"; \
        : "S3A and Iceberg share one AWS SDK v2; a second copy would conflict"; \
        download_jar "software/amazon/awssdk" "bundle" "${AWS_SDK_BUNDLE_VERSION}"; \
        for artifact in "delta-spark_${spark_line}_${SCALA_BINARY_VERSION}" delta-kernel-api delta-kernel-defaults delta-kernel-unitycatalog; do \
          download_jar "io/delta" "${artifact}" "${DELTA_VERSION}"; \
        done ;; \
      *) echo "Unsupported Spark line: ${spark_line}" >&2; exit 1 ;; \
    esac; \
    download_jar "org/apache/iceberg" "iceberg-spark-runtime-${spark_line}_${SCALA_BINARY_VERSION}" "${ICEBERG_VERSION}"; \
    download_jar "io/delta" "delta-storage" "${DELTA_VERSION}"; \
    download_jar "org/apache/hudi" "hudi-spark${spark_line}-bundle_${SCALA_BINARY_VERSION}" "${HUDI_VERSION}"

COPY --from=dbgen-builder /src/tpch-dbgen /opt/tpch-dbgen
COPY conf/spark-defaults.conf /opt/spark/conf/spark-defaults.conf
COPY conf/spark-env.sh /opt/spark/conf/spark-env.sh
COPY conf/metrics.properties /opt/spark/conf/metrics.properties
COPY conf/log4j2.properties /opt/spark/conf/log4j2.properties
COPY conf/hadoop/core-site.xml /opt/spark/conf/core-site.xml
COPY conf/formats/ /opt/spark/conf/formats/
COPY conf/component-versions.json /opt/benchmark/conf/component-versions.json
COPY scripts/container/ /opt/benchmark/bin/
COPY pyproject.toml /opt/secchibench-src/pyproject.toml
COPY src/ /opt/secchibench-src/src/

RUN sed -i 's/\r$//' /opt/spark/conf/spark-env.sh /opt/benchmark/bin/*.sh \
    && chmod 0755 /opt/spark/conf/spark-env.sh /opt/benchmark/bin/*.sh \
    && ln -sf /usr/bin/python3 /usr/local/bin/python \
    && python3 -m pip install --no-cache-dir "tomli==2.2.1" \
    && mkdir -p \
        /opt/benchmark/data \
        /opt/benchmark/logs \
        /opt/benchmark/results \
        /opt/spark/events \
        /opt/spark/work

ENV SPARK_VERSION="${SPARK_VERSION}" \
    SCALA_VERSION="${SCALA_VERSION}" \
    SCALA_BINARY_VERSION="${SCALA_BINARY_VERSION}" \
    JAVA_MAJOR_VERSION="${JAVA_MAJOR_VERSION}" \
    HADOOP_AWS_VERSION="${HADOOP_AWS_VERSION}" \
    AWS_SDK_BUNDLE_VERSION="${AWS_SDK_BUNDLE_VERSION}" \
    ICEBERG_VERSION="${ICEBERG_VERSION}" \
    DELTA_VERSION="${DELTA_VERSION}" \
    HUDI_VERSION="${HUDI_VERSION}" \
    TPCH_DBGEN_REF="${TPCH_DBGEN_REF}" \
    TPCH_DBGEN_HOME="/opt/tpch-dbgen" \
    PATH="/opt/tpch-dbgen:/opt/spark/bin:${PATH}" \
    PYTHONPATH="/opt/secchibench-src/src" \
    PYSPARK_PYTHON="/usr/bin/python3"

LABEL org.opencontainers.image.title="Self-hosted lakehouse benchmark Spark runtime" \
      org.opencontainers.image.description="Spark, TPC-H dbgen, Iceberg, Delta Lake, Hudi, and MinIO/S3A connectors" \
      benchmark.spark.version="${SPARK_VERSION}" \
      benchmark.scala.version="${SCALA_VERSION}" \
      benchmark.scala.binary-version="${SCALA_BINARY_VERSION}" \
      benchmark.java.major-version="${JAVA_MAJOR_VERSION}" \
      benchmark.iceberg.version="${ICEBERG_VERSION}" \
      benchmark.delta.version="${DELTA_VERSION}" \
      benchmark.hudi.version="${HUDI_VERSION}" \
      benchmark.hadoop-aws.version="${HADOOP_AWS_VERSION}" \
      benchmark.tpch-dbgen.ref="${TPCH_DBGEN_REF}"

WORKDIR /opt/benchmark
