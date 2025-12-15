package com.example.flink.deserializer;

import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;

import sytral.Vehicles.VehicleList;

import java.io.IOException;

/**
 * Deserializes Protobuf-encoded Event messages from Kafka
 */
public class VehicleListDeserializationSchema implements DeserializationSchema<VehicleList> {

    @Override
    public VehicleList deserialize(byte[] message) throws IOException {
        try {
            return VehicleList.parseFrom(message);
        } catch (Exception e) {
            throw new IOException("Failed to deserialize Protobuf message", e);
        }
    }

    @Override
    public boolean isEndOfStream(VehicleList nextElement) {
        return false;
    }

    @Override
    public TypeInformation<VehicleList> getProducedType() {
        return TypeInformation.of(VehicleList.class);
    }
}
