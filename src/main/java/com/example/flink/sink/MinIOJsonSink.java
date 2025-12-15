package com.example.flink.sink;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.minio.MinioClient;
import io.minio.PutObjectArgs;

import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;

/**
 * Custom sink that writes JSON ObjectNodes to MinIO
 */
public class MinIOJsonSink implements Sink<ObjectNode> {

    @SuppressWarnings("unused")
    private static final Logger LOG = LoggerFactory.getLogger(MinIOJsonSink.class);

    private final String endpoint;
    private final String accessKey;
    private final String secretKey;
    private final String bucketName;

    public MinIOJsonSink(String endpoint, String accessKey, String secretKey, String bucketName) {
        this.endpoint = endpoint;
        this.accessKey = accessKey;
        this.secretKey = secretKey;
        this.bucketName = bucketName;
    }

    @Override
    public SinkWriter<ObjectNode> createWriter(InitContext context) throws IOException {
        return new MinIOSinkWriter(endpoint, accessKey, secretKey, bucketName, context);
    }

    /**
     * Writer implementation for MinIO sink
     */
    private static class MinIOSinkWriter implements SinkWriter<ObjectNode> {
        
        private static final Logger LOG = LoggerFactory.getLogger(MinIOSinkWriter.class);
        private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
        
        private final MinioClient minioClient;
        private final String bucketName;
        private final int subtaskId;
        private long recordCount = 0;

        public MinIOSinkWriter(String endpoint, String accessKey, String secretKey, 
                              String bucketName, InitContext context) {
            this.bucketName = bucketName;
            this.subtaskId = context.getSubtaskId();
            
            // Initialize MinIO client
            this.minioClient = MinioClient.builder()
                    .endpoint(endpoint.replace("s3://", "http://"))
                    .credentials(accessKey, secretKey)
                    .build();
            
            LOG.debug("MinIO sink writer initialized for subtask {} with bucket {}", subtaskId, bucketName);
        }

        @Override
        public void write(ObjectNode element, Context context) throws IOException {
            try {
                // Generate a unique object name
                String objectName = String.format(
                        "vehicles/%s/%s.json",
                        element.get("vehicleRef").asText(), // vehicle ID
                        element.get("timestamp").asText()
                );

                // Convert ObjectNode to JSON string and write to MinIO
                String jsonString = OBJECT_MAPPER.writeValueAsString(element);
                byte[] jsonBytes = jsonString.getBytes(StandardCharsets.UTF_8);
                ByteArrayInputStream inputStream = new ByteArrayInputStream(jsonBytes);

                // Upload to MinIO
                minioClient.putObject(
                        PutObjectArgs.builder()
                                .bucket(bucketName)
                                .object(objectName)
                                .stream(inputStream, jsonBytes.length, -1)
                                .contentType("application/json")
                                .build()
                );

                LOG.info("Successfully wrote object {} to MinIO bucket {}", objectName, bucketName);

            } catch (Exception e) {
                LOG.error("Failed to write to MinIO", e);
                throw new IOException("Failed to write to MinIO", e);
            }
        }

        @Override
        public void flush(boolean endOfInput) throws IOException {
            LOG.debug("Flushing MinIO sink writer for subtask {}", subtaskId);
        }

        @Override
        public void close() throws Exception {
            LOG.debug("Closing MinIO sink writer for subtask {}. Total records written: {}", 
                    subtaskId, recordCount);
        }
    }
}
