FROM python:3.11-slim-bookworm

USER root

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        openjdk-17-jre-headless \
        procps \
        curl && \
    ln -sfn "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" /usr/lib/jvm/default-java && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/default-java \
    PYSPARK_PYTHON=/usr/local/bin/python3 \
    PYSPARK_DRIVER_PYTHON=/usr/local/bin/python3 \
    SPARK_CONF_DIR=/opt/spark-conf \
    SPARK_NO_DAEMONIZE=true

RUN pip install --no-cache-dir \
        pyspark==3.5.3 \
        numpy==1.26.4 \
        pandas==2.2.3 \
        pyarrow==17.0.0

RUN SPARK_PKG_DIR="$(python3 -c 'import pyspark, os; print(os.path.dirname(pyspark.__file__))')" && \
    ln -sfn "${SPARK_PKG_DIR}" /opt/spark

ENV SPARK_HOME=/opt/spark \
    PATH="/opt/spark/bin:${PATH}"

COPY spark-defaults.conf /opt/spark-conf/spark-defaults.conf

# Match Airflow's UID (50000:0) so driver and executors share bind-mounted Parquet files cleanly
RUN useradd -u 50000 -g 0 -m -d /home/spark -s /bin/bash spark && \
    mkdir -p /home/spark /tmp/spark-work /tmp/spark-local && \
    chown -R 50000:0 /home/spark /tmp/spark-work /tmp/spark-local /opt/spark-conf

USER 50000:0
ENV HOME=/home/spark \
    SPARK_LOCAL_DIRS=/tmp/spark-local

WORKDIR /opt/project
