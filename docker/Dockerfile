FROM ghcr.io/astral-sh/uv:0.11.21@sha256:ff07b86af50d4d9391d9daf4ff89ce427bc544f9aae87057e69a1cc0aa369946 AS uv
FROM apache/spark:3.5.5-scala2.12-java17-python3-ubuntu@sha256:96dc2bada923824300e1ece564389258934655ba6f463d6daff8753ff0c639ce
USER root
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_PYTHON_INSTALL_DIR=/opt/python UV_PYTHON_BIN_DIR=/usr/local/bin PYSPARK_PYTHON=/usr/local/bin/python3.12
RUN uv python install 3.12.13
ARG ICEBERG=1.8.1
RUN set -eu; cd /opt/spark/jars; \
    for artifact in iceberg-spark-runtime-3.5_2.12 iceberg-aws-bundle; do \
      jar="$artifact-$ICEBERG.jar"; \
      wget -q --tries=3 "https://repo.maven.apache.org/maven2/org/apache/iceberg/$artifact/$ICEBERG/$jar"; \
    done; \
    echo '7445f9b3962d6382f4de8040a51c62950c39649fb204373bc8fabb41ff7127224c04b4dc9c792b696589f26325f60d13c56cd5b25d9b8127972386cf8ed659dd  iceberg-spark-runtime-3.5_2.12-1.8.1.jar' | sha512sum -c -; \
    echo 'ba928446b65c2fe030beddb827acab12db9f38e17620a29dc82041bae9b556f2266df76f40f78070192db265545fdf6e75e0b149548e52dc06c81ea98c1a1058  iceberg-aws-bundle-1.8.1.jar' | sha512sum -c -
RUN install -d -o spark -g spark /home/spark/.beeline
RUN set -eu; cd /opt/spark/jars; \
    for artifact in \
      org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.5/spark-sql-kafka-0-10_2.12-3.5.5 \
      org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.5/spark-token-provider-kafka-0-10_2.12-3.5.5 \
      org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1 \
      org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1; do \
      wget -q --tries=3 "https://repo.maven.apache.org/maven2/$artifact.jar"; \
    done; \
    printf '%s\n' \
      '5632315de051f608c9de773153764678c99e0852  spark-sql-kafka-0-10_2.12-3.5.5.jar' \
      '0a0e280414723451a933f66eb3fbf3dd4e5b32bb  spark-token-provider-kafka-0-10_2.12-3.5.5.jar' \
      'a2f55251deb3d31a21903a0cfbd4d1fa6b7463ca  kafka-clients-3.4.1.jar' \
      '8970fd110c965f285ed4c6e40be7630c62db6f68  commons-pool2-2.11.1.jar' | sha1sum -c -
WORKDIR /opt/grid
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --no-install-project --python /usr/local/bin/python3.12 \
    && install -d -o spark -g spark /opt/grid/state
ENV PYSPARK_PYTHON=/opt/grid/.venv/bin/python PYTHONPATH=/opt/grid/src TZ=UTC
USER 185
