# Single platform image used by every Python/Spark service (Spark master/worker,
# streaming drivers, producers, dashboard, tests and benchmarks). Sharing one image
# guarantees identical Python + Spark versions on the driver and the executors.

# --- build stage: process-free Hadoop local filesystem (see docker/localfs) ------------
FROM python:3.11.11-slim-bookworm AS localfs
ARG HADOOP_VERSION=3.3.4
ARG MAVEN=https://repo1.maven.org/maven2
RUN apt-get update     && apt-get install -y --no-install-recommends openjdk-17-jdk-headless curl     && rm -rf /var/lib/apt/lists/*
WORKDIR /build
RUN curl -fsSL --retry 5 -o hadoop-client-api.jar     "$MAVEN/org/apache/hadoop/hadoop-client-api/${HADOOP_VERSION}/hadoop-client-api-${HADOOP_VERSION}.jar"
COPY docker/localfs/src ./src
RUN javac --release 17 -cp hadoop-client-api.jar -d classes $(find src -name '*.java')     && jar cf reti-localfs.jar -C classes .

# --- runtime image ----------------------------------------------------------------------
FROM python:3.11.11-slim-bookworm

ARG SPARK_VERSION=3.5.3
ARG SCALA_BINARY=2.12
ARG DELTA_VERSION=3.2.1
ARG KAFKA_CLIENTS_VERSION=3.4.1
ARG COMMONS_POOL2_VERSION=2.11.1
ARG MAVEN=https://repo1.maven.org/maven2

ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl procps tini \
    && rm -rf /var/lib/apt/lists/* \
    && ln -s "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" /opt/java

ENV JAVA_HOME=/opt/java

WORKDIR /app
COPY requirements.txt requirements-dev.txt ./
RUN pip install -r requirements.txt -r requirements-dev.txt

# Bake the Kafka connector and Delta Lake jars into the PySpark distribution so that no
# dependency resolution happens at runtime (reproducible, works offline).
RUN set -eux; \
    JARS="$(python -c 'import os, pyspark; print(os.path.join(os.path.dirname(pyspark.__file__), "jars"))')"; \
    cd "$JARS"; \
    for url in \
      "$MAVEN/org/apache/spark/spark-sql-kafka-0-10_${SCALA_BINARY}/${SPARK_VERSION}/spark-sql-kafka-0-10_${SCALA_BINARY}-${SPARK_VERSION}.jar" \
      "$MAVEN/org/apache/spark/spark-token-provider-kafka-0-10_${SCALA_BINARY}/${SPARK_VERSION}/spark-token-provider-kafka-0-10_${SCALA_BINARY}-${SPARK_VERSION}.jar" \
      "$MAVEN/org/apache/kafka/kafka-clients/${KAFKA_CLIENTS_VERSION}/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar" \
      "$MAVEN/org/apache/commons/commons-pool2/${COMMONS_POOL2_VERSION}/commons-pool2-${COMMONS_POOL2_VERSION}.jar" \
      "$MAVEN/io/delta/delta-spark_${SCALA_BINARY}/${DELTA_VERSION}/delta-spark_${SCALA_BINARY}-${DELTA_VERSION}.jar" \
      "$MAVEN/io/delta/delta-storage/${DELTA_VERSION}/delta-storage-${DELTA_VERSION}.jar" \
    ; do curl -fsSL --retry 5 -O "$url"; done; \
    ls -1 "$JARS" | grep -E 'kafka|delta|pool2'

COPY --from=localfs /build/reti-localfs.jar /usr/local/lib/python3.11/site-packages/pyspark/jars/

ENV SPARK_HOME=/usr/local/lib/python3.11/site-packages/pyspark \
    PYSPARK_PYTHON=python \
    PYSPARK_DRIVER_PYTHON=python \
    PYTHONPATH=/app
ENV PATH="${SPARK_HOME}/bin:${PATH}"

COPY . /app

ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["python", "-c", "print('platform image: specify a command')"]
