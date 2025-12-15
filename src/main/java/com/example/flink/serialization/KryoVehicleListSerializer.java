package com.example.flink.serialization;

import java.io.Serializable;

import com.esotericsoftware.kryo.Kryo;
import com.esotericsoftware.kryo.Serializer;
import com.esotericsoftware.kryo.io.Input;
import com.esotericsoftware.kryo.io.Output;
import com.google.protobuf.InvalidProtocolBufferException;

import sytral.Vehicles.VehicleList;

public class KryoVehicleListSerializer extends Serializer<VehicleList> implements Serializable {

    @Override
    public VehicleList read(Kryo arg0, Input arg1, Class<VehicleList> arg2) {
        int length = arg1.readInt();
        byte[] bytes = arg1.readBytes(length);
        try {
            return VehicleList.parseFrom(bytes);
        } catch (InvalidProtocolBufferException e) {
            return null;
        }
    }

    @Override
    public void write(Kryo arg0, Output arg1, VehicleList arg2) {
        byte[] bytes = arg2.toByteArray();
        arg1.writeInt(bytes.length);
        arg1.writeBytes(bytes);
    }
}
