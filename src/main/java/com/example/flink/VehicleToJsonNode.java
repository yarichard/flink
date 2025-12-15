package com.example.flink;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.protobuf.util.JsonFormat;

import sytral.Vehicles.Vehicle;

/**
 * Utility class to convert Vehicle Protobuf objects to JSON strings using Jackson
 */
public class VehicleToJsonNode {

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    /**
     * Converts a Vehicle protobuf object to a Jackson ObjectNode
     * 
     * @param vehicle the Vehicle protobuf object
     * @return ObjectNode representation
     * @throws Exception if conversion fails
     */
    public static ObjectNode convert(Vehicle vehicle) throws Exception {        
        String jsonString = JsonFormat.printer().includingDefaultValueFields().print(vehicle);
        ObjectNode json = (ObjectNode) OBJECT_MAPPER.readTree(jsonString);
        return json;
    }
}
