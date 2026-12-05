FROM python:3.11.18-slim-bookworm@sha256:0f6686ddd2ccdb042d2b5b15f1cc6f015b2fdf5dc159fcccd9d4ad9d70904898

COPY extract_runtime.py dependencies.lock.json /build/
# BuildKit named context: verified archives are inputs, never COPY layers.
RUN --mount=type=bind,from=artifacts,target=/artifacts,readonly \
    python /build/extract_runtime.py && \
    useradd --uid 1000 --gid 100 --no-create-home --home-dir /work --shell /bin/bash hadoop && \
    mkdir -p /work/tmp /work/results /work/checkpoints && \
    chown -R 1000:100 /work && chmod 0700 /work && \
    /opt/java/openjdk/bin/java -version

ENV JAVA_HOME=/opt/java/openjdk \
    SPARK_HOME=/opt/spark \
    PATH=/opt/java/openjdk/bin:/opt/spark/bin:/usr/local/bin:/usr/bin:/bin \
    PYSPARK_PYTHON=/usr/local/bin/python3.11 \
    PYSPARK_DRIVER_PYTHON=/usr/local/bin/python3.11 \
    SPARK_CONF_DIR=/opt/socialtrend-spark/config \
    HADOOP_CONF_DIR=/opt/hadoop-conf \
    HOME=/work \
    PYTHONDONTWRITEBYTECODE=1

USER 1000:100
WORKDIR /work
ENTRYPOINT ["/bin/bash", "/opt/socialtrend-spark/submit.sh"]
