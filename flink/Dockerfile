FROM flink:1.18.1-java11

# PyFlink needs a Python interpreter on both the client and the TaskManagers.
# openjdk-11-jdk-headless provides the JNI headers needed to compile `pemja`
# (a PyFlink dependency) on platforms without a prebuilt wheel, e.g. Apple Silicon.
RUN apt-get update -y \
    && apt-get install -y --no-install-recommends python3 python3-pip python3-dev build-essential curl openjdk-11-jdk-headless \
    && ln -sf /usr/bin/python3 /usr/bin/python \
    && rm -rf /var/lib/apt/lists/*

# Kafka source connector for Flink 1.18, plus Flink's Python driver, which the
# jobmanager needs on its classpath to launch a Python job in application mode.
RUN curl -fsSL -o /opt/flink/lib/flink-sql-connector-kafka-3.1.0-1.18.jar \
    https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.1.0-1.18/flink-sql-connector-kafka-3.1.0-1.18.jar \
    && cp /opt/flink/opt/flink-python-1.18.1.jar /opt/flink/lib/

COPY requirements.txt /tmp/requirements.txt
RUN JAVA_HOME="$(dirname "$(dirname "$(readlink -f "$(which javac)")")")" \
    pip3 install --no-cache-dir --default-timeout=120 --retries 5 -r /tmp/requirements.txt

# Bake the embedding model into the image so workers don't download it at startup.
ARG EMBEDDING_MODEL=BAAI/bge-small-en-v1.5
ENV FASTEMBED_CACHE_PATH=/opt/fastembed
RUN python3 -c "from fastembed import TextEmbedding; TextEmbedding(model_name='${EMBEDDING_MODEL}')" \
    && chown -R flink:flink /opt/fastembed

COPY jobs/ /opt/flink/usrlib/jobs/
