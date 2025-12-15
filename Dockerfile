# syntax=docker/dockerfile:1

# Builder stage
FROM flink:1.20-java17

# Create vscode user
RUN groupadd --gid 1000 vscode \
    && useradd --uid 1000 --gid 1000 -m -s /bin/bash vscode \
    && apt-get update && apt-get install -y \
    git \
    maven \
    openjdk-17-jdk-headless \
    sudo \
    python3 \
    python3-pip \
    python3-venv \
    && echo "vscode ALL=(ALL) NOPASSWD:ALL" >> /etc/sudoers \
    && rm -rf /var/lib/apt/lists/* \
    && usermod -a -G flink vscode

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-arm64

# Download Flink Kafka connector
RUN cd /opt/flink/lib && \
    wget -q https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.0.2-1.18/flink-sql-connector-kafka-3.0.2-1.18.jar

# Give vscode user access to Flink directories
RUN chown -R vscode:vscode /opt/flink

# Install Python packages for notebook
RUN pip3 install --no-cache-dir \
    ipykernel \
    minio \
    pandas

USER vscode

WORKDIR /workspaces/flink

# Start Flink cluster as flink user when container starts
CMD ["bash", "-c", "sudo -u flink /opt/flink/bin/start-cluster.sh && tail -f /dev/null"]