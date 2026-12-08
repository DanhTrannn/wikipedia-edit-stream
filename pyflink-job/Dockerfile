FROM flink:1.20.3-scala_2.12-java17

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends python3 python3-venv ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*

RUN python3 -m venv /opt/pyflink/venv

RUN mkdir -p /opt/flink/checkpoints && chown flink:flink /opt/flink/checkpoints

RUN --mount=type=cache,target=/root/.cache/pip \
    /opt/pyflink/venv/bin/pip install --timeout 90 --retries 5 apache-flink==1.20.3

RUN set -eux; \
    jar=/opt/flink/lib/flink-sql-connector-kafka-3.4.0-1.20.jar; \
    curl --fail --location --retry 3 \
      https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.4.0-1.20/flink-sql-connector-kafka-3.4.0-1.20.jar \
      --output "$jar"; \
    expected=b744f0f3c418a45cf23ac72d477f5f8ee73f8f96a5b733b21a953a0207facd52c5495383eaad2416dbffc17e9fa5b53b3cc49e70c3cb7a2ead38a7ecac0211df; \
    printf '%s  %s\n' "$expected" "$jar" | sha512sum --check --status; \
    set -- $(find /opt/pyflink/venv -type f -name flink-python-1.20.3.jar -print); \
    [ "$#" -eq 1 ]; \
    rm -f /opt/flink/lib/flink-python-*.jar; \
    cp "$1" /opt/flink/lib/flink-python-1.20.3.jar; \
    [ "$(find /opt/flink/lib -maxdepth 1 -type f -name 'flink-python-*.jar' | wc -l)" -eq 1 ]; \
    chown -R flink:flink /opt/pyflink

ENV PATH="/opt/pyflink/venv/bin:${PATH}"
USER flink
