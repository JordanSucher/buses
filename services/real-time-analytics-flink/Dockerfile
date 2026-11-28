# Use a base image with Python and Java (required for Flink)
FROM python:3.11-slim

# Set working directory inside the container
WORKDIR /opt/flink_job

RUN mkdir -p /opt/flink/checkpoints && \
    chmod 777 /opt/flink/checkpoints

# Set Prometheus reporter configuration via an environment variable.
ENV FLINK_PROPERTIES="metrics.reporter.prom.class:org.apache.flink.metrics.prometheus.PrometheusReporter,metrics.reporter.prom.port:9249,metrics.reporter.prom.interval:10 SECONDS"

# Install Java (required for Flink)
# Install Java (needed for Flink)
RUN apt-get update && apt-get install -y \
    default-jdk \
    curl \
    build-essential \
    gcc \
    && rm -rf /var/lib/apt/lists/*

# Manually set JAVA_HOME for pemja compatibility
ENV JAVA_HOME=/usr/lib/jvm/default-java
RUN export JAVA_HOME && echo "JAVA_HOME set to $JAVA_HOME"

# Install wget
RUN apt-get update && apt-get install -y wget

# Install pip (if missing)
RUN apt-get install -y curl && curl -sS https://bootstrap.pypa.io/get-pip.py | python3

# Install Kafka Python client
RUN pip install kafka-python

# Install Flink Python API
RUN pip install apache-flink

# ✅ Install Flink itself
ENV FLINK_VERSION=1.20.0
RUN wget -qO- "https://dlcdn.apache.org/flink/flink-${FLINK_VERSION}/flink-${FLINK_VERSION}-bin-scala_2.12.tgz" | tar -xz -C /opt/
ENV FLINK_HOME=/opt/flink-${FLINK_VERSION}
ENV PATH=$FLINK_HOME/bin:$PATH

# Set versions
ENV HADOOP_VERSION=3.4.0
ENV PARQUET_VERSION=1.12.3

# Download dependencies in a single layer
RUN cd /opt/flink-${FLINK_VERSION}/lib/ && \
    wget https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.4.0-1.20/flink-sql-connector-kafka-3.4.0-1.20.jar && \
    wget https://repo.maven.apache.org/maven2/org/apache/flink/flink-parquet/${FLINK_VERSION}/flink-parquet-${FLINK_VERSION}.jar && \
    wget https://repo.maven.apache.org/maven2/org/apache/parquet/parquet-hadoop-bundle/1.15.0/parquet-hadoop-bundle-1.15.0.jar && \
    wget https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-common/3.4.0/hadoop-common-3.4.0.jar && \
    wget https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-mapreduce-client-core/${HADOOP_VERSION}/hadoop-mapreduce-client-core-${HADOOP_VERSION}.jar && \
    wget https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-client/${HADOOP_VERSION}/hadoop-client-${HADOOP_VERSION}.jar && \
    wget https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-hdfs-client/${HADOOP_VERSION}/hadoop-hdfs-client-${HADOOP_VERSION}.jar && \
    wget https://repo.maven.apache.org/maven2/com/google/guava/guava/33.3.1-jre/guava-33.3.1-jre.jar && \
    wget https://repo1.maven.org/maven2/org/apache/hadoop/thirdparty/hadoop-shaded-guava/1.3.0/hadoop-shaded-guava-1.3.0.jar && \
    wget https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-auth/3.4.0/hadoop-auth-3.4.0.jar && \
    wget https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-annotations/${HADOOP_VERSION}/hadoop-annotations-${HADOOP_VERSION}.jar && \
    wget https://repo1.maven.org/maven2/commons-configuration/commons-configuration/1.9/commons-configuration-1.9.jar && \
    wget https://repo.maven.apache.org/maven2/org/apache/commons/commons-configuration2/2.8.0/commons-configuration2-2.8.0.jar && \
    wget https://repo1.maven.org/maven2/commons-logging/commons-logging/1.3.4/commons-logging-1.3.4.jar && \
    wget https://repo1.maven.org/maven2/commons-collections/commons-collections/3.2.2/commons-collections-3.2.2.jar && \
    wget https://repo.maven.apache.org/maven2/org/codehaus/woodstox/stax2-api/4.2.2/stax2-api-4.2.2.jar && \
    wget https://repo.maven.apache.org/maven2/org/codehaus/woodstox/woodstox-core-asl/4.4.1/woodstox-core-asl-4.4.1.jar && \
    wget https://repo.maven.apache.org/maven2/org/apache/flink/flink-connector-jdbc/3.2.0-1.19/flink-connector-jdbc-3.2.0-1.19.jar && \
    wget https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar

# Copy the Flink analytics script into the container
COPY src/flink_analytics.py .
COPY . .
# Start the Flink jobs
# CMD ["python", "src/flink_analytics.py"]
# flink run -m flink-jobmanager:8081 -py src/flink_analytics.py && 
#CMD ["sh", "-c", "flink run -m flink-jobmanager:8081 -py src/flink_schedule_job.py && flink run -m flink-jobmanager:8081 -py src/flink_analytics.py"]
#CMD ["sh", "-c", "flink run -m flink-jobmanager:8081 -py src/flink_schedule_job.py & flink run -m flink-jobmanager:8081 -py src/flink_analytics.py & flink run -m flink-jobmanager:8081 -py src/flink_batch_analytics.py"]
#CMD ["sh", "-c", "flink run -m flink-jobmanager:8081 -py src/flink_schedule_job.py"]
CMD ["sh", "-c", "python -m src.main && flink run -m flink-jobmanager:8081 -py src/flink_schedule_job.py & flink run -m flink-jobmanager:8081 -py src/flink_analytics.py & flink run -m flink-jobmanager:8081 -py src/flink_batch_analytics.py"]

