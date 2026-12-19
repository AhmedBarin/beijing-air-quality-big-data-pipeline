FROM apache/airflow:2.10.5-python3.11

USER root

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        openjdk-17-jre-headless \
        procps && \
    ln -sfn "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" /usr/lib/jvm/default-java && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/default-java \
    PYSPARK_PYTHON=/usr/local/bin/python3 \
    PYSPARK_DRIVER_PYTHON=/usr/local/bin/python3 \
    SPARK_CONF_DIR=/opt/spark-conf \
    HOME=/home/airflow

COPY --from=spark_conf_ctx spark-defaults.conf /opt/spark-conf/spark-defaults.conf
RUN chown -R airflow:0 /opt/spark-conf

USER airflow

RUN pip install --no-cache-dir \
        pyspark==3.5.3 \
        "numpy>=1.24,<2" \
        pyarrow
