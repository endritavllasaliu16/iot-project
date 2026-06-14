# Custom Spark image for the traffic-monitoring streaming job.
#
# Two things this image adds on top of stock Spark:
#   1. Python libs needed for in-job ML inference (must match the training env).
#   2. A pre-warmed Ivy cache containing the Kafka + Cassandra connector jars,
#      so the live demo never needs to download anything from Maven Central.

FROM apache/spark:3.5.8

USER root

ENV IVY_DIR=/opt/ivy
ENV SPARK_PACKAGES="org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8,com.datastax.spark:spark-cassandra-connector_2.12:3.5.1"

# ML runtime — pin versions so pickles created on the host load cleanly here.
RUN pip install --no-cache-dir \
        scikit-learn==1.5.2 \
        pandas==2.2.3 \
        numpy==1.26.4

# Download the connector jars (and their transitive deps) into a shared Ivy dir.
RUN mkdir -p "$IVY_DIR" && \
    printf "print('ivy warmup complete')\n" > /tmp/warmup.py && \
    /opt/spark/bin/spark-submit \
        --master "local[1]" \
        --conf spark.jars.ivy="$IVY_DIR" \
        --packages "$SPARK_PACKAGES" \
        /tmp/warmup.py && \
    chmod -R 777 "$IVY_DIR"

WORKDIR /app
