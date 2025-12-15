# Flink Kafka Protobuf MinIO Stream Processing

This project demonstrates a Flink DataStream application that:
- Reads Protobuf-encoded messages from Apache Kafka
- Deserializes the data
- Converts to JSON format
- Writes the output to MinIO (S3-compatible storage)

## Project Structure

```
flink-kafka-protobuf-minio/
├── pom.xml
├── src/
│   ├── main/
│   │   ├── java/
│   │   │   └── com/
│   │   │       └── example/
│   │   │           └── flink/
│   │   │               ├── KafkaProtobufMinioJob.java (Main application)
│   │   │               ├── serialization/
│   │   │               │   └── KryoVehicleListSerializer.java
│   │   │               └── sink/
│   │   │                   └── MinIOJsonSink.java
│   │   ├── proto/
│   │   │   └── vehicles.proto (Protobuf schema)
│   │   └── resources/
│   │       ├── application.properties
│   │       └── log4j2.xml
```

## Prerequisites

- Java 11 or higher
- Maven 3.6+
- Apache Kafka running on `localhost:9092`
- MinIO running on `localhost:9000`
- Apache Flink 1.18.0 (for local execution or cluster deployment)

## Configuration

Edit `src/main/resources/application.properties` to configure:

```properties
# Kafka Configuration
kafka.bootstrap.servers=localhost:9092
kafka.topic=events
kafka.group.id=flink-consumer-group

# MinIO Configuration
minio.endpoint=s3://localhost:9000
minio.bucket=events-json
minio.access.key=minioadmin
minio.secret.key=minioadmin
```

Or set environment variables:
- `KAFKA_BOOTSTRAP_SERVERS`
- `KAFKA_TOPIC`
- `KAFKA_GROUP_ID`
- `MINIO_ENDPOINT`
- `MINIO_BUCKET`
- `MINIO_ACCESS_KEY`
- `MINIO_SECRET_KEY`

## Building the Project

1. Generate Protobuf classes and build the project:

```bash
mvn clean package
```

This will:
- Compile the Protobuf schema
- Compile Java sources
- Run tests
- Create a fat JAR with all dependencies in `target/flink-kafka-protobuf-minio-1.0-SNAPSHOT.jar`

## Running Locally

This can be run in a dev container, either within the Docker compose or the associated Dockerfile

### Start Kafka and MinIO

### Create MinIO Bucket

Access MinIO console at http://localhost:9001 and create a bucket named `vehicles`, or use the MinIO CLI:

```bash
mc alias set local http://localhost:9000 minioadmin minioadmin
mc mb local/vehicles
```

### Create Kafka Topic

```bash
docker exec -it <kafka-container> kafka-topics --create \
  --topic vehicles \
  --bootstrap-server localhost:9092 \
  --partitions 3 \
  --replication-factor 1
```

### Run the Flink Job

#### Option 1: Local Execution
```bash
mvn exec:java -Dexec.mainClass="com.example.flink.KafkaProtobufMinioJob"
```

#### Option 2: Submit to Flink Cluster
```bash
flink run target/flink-kafka-protobuf-minio-1.0-SNAPSHOT.jar
```