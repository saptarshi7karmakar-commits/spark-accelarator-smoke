# syntax=docker/dockerfile:1
FROM apache/spark:4.0.5-scala2.13-java17-python3-ubuntu

# Versions matching spark_bench/run_matrix.sh defaults
ARG SPARK_BINARY_VERSION=4.0
ARG SCALA_BINARY_VERSION=2.13
ARG COMET_VERSION=1.3.0
ARG COMET12_VERSION=1.2.0
ARG GLUTEN_VERSION=1.8.0
# Auto-populated by Docker BuildKit (arm64, amd64, etc.)
ARG TARGETARCH
# Set to "true" to force downloading Gluten even on non-amd64 builds
ARG INCLUDE_GLUTEN=auto

ENV SPARK_SUBMIT=/opt/spark/bin/spark-submit \
    WORK_DIR=/work \
    JARS_DIR=/jars \
    COMET_JAR=/jars/comet-spark-spark${SPARK_BINARY_VERSION}_${SCALA_BINARY_VERSION}-${COMET_VERSION}.jar \
    COMET12_JAR=/jars/comet-spark-spark${SPARK_BINARY_VERSION}_${SCALA_BINARY_VERSION}-${COMET12_VERSION}.jar \
    GLUTEN_JAR=/jars/gluten-velox-bundle-spark${SPARK_BINARY_VERSION}_${SCALA_BINARY_VERSION}-linux_amd64-${GLUTEN_VERSION}.jar \
    INPUT=/work/data/in \
    DIM_INPUT=/work/data/dim \
    MASTER=local[2] \
    WARMUPS=1 \
    RUNS=5 \
    ANSI_CHECKS=1 \
    SUITE=auto

USER root

# Install minimal download/archive utilities
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl tar \
    && rm -rf /var/lib/apt/lists/*

# Fetch accelerator JARs into /jars
RUN mkdir -p "${JARS_DIR}" \
    && curl -fsSL -o "${COMET_JAR}" \
       "https://repo1.maven.org/maven2/org/apache/datafusion/comet-spark-spark${SPARK_BINARY_VERSION}_${SCALA_BINARY_VERSION}/${COMET_VERSION}/comet-spark-spark${SPARK_BINARY_VERSION}_${SCALA_BINARY_VERSION}-${COMET_VERSION}.jar" \
    && curl -fsSL -o "${COMET12_JAR}" \
       "https://repo1.maven.org/maven2/org/apache/datafusion/comet-spark-spark${SPARK_BINARY_VERSION}_${SCALA_BINARY_VERSION}/${COMET12_VERSION}/comet-spark-spark${SPARK_BINARY_VERSION}_${SCALA_BINARY_VERSION}-${COMET12_VERSION}.jar" \
    && ARCH="${TARGETARCH:-$(dpkg --print-architecture)}" \
    && if [ "${INCLUDE_GLUTEN}" = "true" ] || { [ "${INCLUDE_GLUTEN}" = "auto" ] && [ "${ARCH}" = "amd64" ]; }; then \
         echo "Downloading Gluten ${GLUTEN_VERSION} (Velox, linux_amd64)..." \
         && curl -fsSL -o /tmp/apache-gluten.tar.gz \
            "https://archive.apache.org/dist/gluten/${GLUTEN_VERSION}/apache-gluten-${GLUTEN_VERSION}-bin-spark-${SPARK_BINARY_VERSION}.tar.gz" \
         && ENTRY="$(tar -tzf /tmp/apache-gluten.tar.gz | grep 'gluten-velox-bundle-.*linux_amd64.*\.jar$' | head -n 1)" \
         && test -n "${ENTRY}" \
         && tar -xzf /tmp/apache-gluten.tar.gz -O "${ENTRY}" > "${GLUTEN_JAR}" \
         && rm -f /tmp/apache-gluten.tar.gz; \
       else \
         echo "Skipping Gluten ${GLUTEN_VERSION} (linux_amd64 only; target arch=${ARCH})."; \
       fi \
    && ls -lh "${JARS_DIR}"

# Copy harness scripts into /work and make writable by the default spark user
COPY --chown=spark:spark spark_bench/harness.py spark_bench/run_matrix.sh "${WORK_DIR}/"
RUN chmod +x "${WORK_DIR}/run_matrix.sh" \
    && mkdir -p "${WORK_DIR}/data" "${WORK_DIR}/logs" \
    && chown -R spark:spark "${WORK_DIR}"

WORKDIR /work
USER spark

CMD ["bash", "/work/run_matrix.sh"]
