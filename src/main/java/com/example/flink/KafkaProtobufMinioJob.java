package com.example.flink;

import com.example.flink.deserializer.VehicleListDeserializationSchema;
import com.example.flink.serialization.KryoVehicleListSerializer;
import com.example.flink.sink.MinIOJsonSink;
import com.fasterxml.jackson.databind.node.*;

import sytral.Vehicles.VehicleList;
import sytral.Vehicles.Vehicle;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

/**
 * Flink DataStream job that:
 * 1. Reads Protobuf-encoded messages from Kafka
 * 2. Deserializes them into Vehicles objects
 * 3. Converts to JSON and writes to MinIO (S3-compatible)
 */
public class KafkaProtobufMinioJob {

    private static Properties appProperties = new Properties();

    public static void main(String[] args) throws Exception {
        // Load application.properties from classpath
        loadProperties();

        // Configuration
        final String kafkaBootstrapServers = getProperty("kafka.bootstrap.servers", "localhost:9092");
        final String kafkaTopic = getProperty("kafka.topic", "vehicles");
        final String kafkaGroupId = getProperty("kafka.group.id", "flink-consumer-group");
        final String minioEndpoint = getProperty("minio.endpoint", "s3://localhost:9000");
        final String minioBucket = getProperty("minio.bucket", "vehicles");
        final String minioAccessKey = getProperty("minio.access.key", "minioadmin");
        final String minioSecretKey = getProperty("minio.secret.key", "minioadmin");

        // Set up the streaming execution environment
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        
        // Enable checkpointing for fault tolerance
        env.enableCheckpointing(60000); // checkpoint every 60 seconds
        //env.setMaxParallelism(10);

        // Register serializers for Kryo
        env.getConfig().registerTypeWithKryoSerializer(VehicleList.class, new KryoVehicleListSerializer());
        env.getConfig().registerKryoType(ObjectNode.class);

        // Create Kafka source with Protobuf deserializer
        KafkaSource<sytral.Vehicles.VehicleList> kafkaSource = KafkaSource.<sytral.Vehicles.VehicleList>builder()
                .setBootstrapServers(kafkaBootstrapServers)
                .setTopics(kafkaTopic)
                .setGroupId(kafkaGroupId)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new VehicleListDeserializationSchema())
                .build();

        // Read from Kafka
        DataStream<sytral.Vehicles.VehicleList> vehiclesStream = env.fromSource(
                kafkaSource,
                WatermarkStrategy.noWatermarks(),
                "Kafka Source"
        );
        vehiclesStream.print();

        // Flatten VehicleList and convert each Vehicle to JSON ObjectNode
        DataStream<ObjectNode> jsonStream = vehiclesStream
                .<ObjectNode>flatMap((vehicleList, collector) -> {
                    for (Vehicle vehicle : vehicleList.getVehiclesList()) {
                        ObjectNode json = VehicleToJsonNode.convert(vehicle);
                        collector.collect(json);
                    }
                })
                .returns(TypeInformation.of(ObjectNode.class));

        // Write JSON to MinIO
        jsonStream.sinkTo(new MinIOJsonSink(minioEndpoint, minioAccessKey, minioSecretKey, minioBucket));
        jsonStream.print();

        // Execute the job
        env.execute("Kafka Protobuf to MinIO JSON Stream");
    }

    private static void loadProperties() {
        try (InputStream input = KafkaProtobufMinioJob.class.getClassLoader()
                .getResourceAsStream("application.properties")) {
            if (input == null) {
                System.out.println("Sorry, unable to find application.properties");
                return;
            }
            appProperties.load(input);
            System.out.println("Loaded application.properties successfully");
        } catch (IOException ex) {
            System.err.println("Error loading application.properties: " + ex.getMessage());
        }
    }

    private static String getProperty(String key, String defaultValue) {
        // Priority: System properties > Environment variables > application.properties > default
        String value = System.getProperty(key);
        if (value != null) {
            return value;
        }
        
        value = System.getenv(key.toUpperCase().replace(".", "_"));
        if (value != null) {
            return value;
        }
        
        value = appProperties.getProperty(key);
        if (value != null) {
            return value;
        }
        
        return defaultValue;
    }
}
