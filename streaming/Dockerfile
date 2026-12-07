FROM apache/spark:3.5.10-scala2.12-java17-python3-ubuntu

USER root
ARG MAVEN=https://repo1.maven.org/maven2
ARG SPARK=3.5.10
ARG ICEBERG=1.10.1
# kafka-clients and commons-pool2 match the versions Spark 3.5 is built against.
RUN set -e; cd /opt/spark/jars; \
    for jar in \
      org/apache/spark/spark-sql-kafka-0-10_2.12/${SPARK}/spark-sql-kafka-0-10_2.12-${SPARK}.jar \
      org/apache/spark/spark-token-provider-kafka-0-10_2.12/${SPARK}/spark-token-provider-kafka-0-10_2.12-${SPARK}.jar \
      org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
      org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
      org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/${ICEBERG}/iceberg-spark-runtime-3.5_2.12-${ICEBERG}.jar \
      org/apache/iceberg/iceberg-aws-bundle/${ICEBERG}/iceberg-aws-bundle-${ICEBERG}.jar; \
    do wget -q "${MAVEN}/${jar}"; done; \
    chmod 644 ./*.jar; \
    mkdir -p /checkpoints; chown spark:spark /checkpoints

COPY requirements-streaming.txt /tmp/
RUN pip3 install --no-cache-dir -r /tmp/requirements-streaming.txt
COPY streaming /app/streaming
COPY processing /app/processing

USER spark
WORKDIR /app
ENV PYTHONPATH=/app PYSPARK_PYTHON=python3
ENTRYPOINT []
CMD ["/opt/spark/bin/spark-submit", "--master", "local[2]", "--driver-memory", "800m", "/app/streaming/job.py"]
