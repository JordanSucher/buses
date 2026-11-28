FROM bitnami/kafka:latest


# Download dependencies in a single layer

RUN mkdir -p /opt/bitnami/kafka/lib && \
    curl -L -o /opt/bitnami/kafka/lib/jmx_prometheus_javaagent-0.17.0.jar \
    https://repo1.maven.org/maven2/io/prometheus/jmx/jmx_prometheus_javaagent/0.17.0/jmx_prometheus_javaagent-0.17.0.jar


