package io.factry.historian.gateway;

import com.google.protobuf.Struct;
import com.google.protobuf.Value;

/**
 * The measurement settings schema the collector registers: a JSON Schema (draft-06, as Factry
 * Historian's own collectors use) of the settings the module writes on a new measurement.
 * Factry Historian's measurement form shows and saves only the settings in this schema, so a
 * setting left out of it is emptied by the first edit of the measurement there.
 */
final class MeasurementSettingsSchema {

    private MeasurementSettingsSchema() {
    }

    static Struct build() {
        Struct properties = Struct.newBuilder()
                .putFields(MeasurementCache.IGNITION_DATA_TYPE_SETTING, property(MeasurementCache.IGNITION_DATA_TYPE_SETTING, 1,
                        "The tag's Ignition data type (e.g. Float8). Set by the Ignition module when it creates"
                                + " the measurement."))
                .putFields(MeasurementCache.DEADBAND_STYLE_SETTING, property(MeasurementCache.DEADBAND_STYLE_SETTING, 2,
                        "The tag's History Deadband Style (e.g. Analog_Compressed, Discrete). Ignition draws an"
                                + " analog tag as a line and a discrete one as steps. Set by the Ignition module when"
                                + " it creates the measurement."))
                .build();
        return Struct.newBuilder()
                .putFields("$schema", string("http://json-schema.org/draft-06/schema#"))
                .putFields("type", string("object"))
                .putFields("properties", Value.newBuilder().setStructValue(properties).build())
                .build();
    }

    private static Value property(String name, int order, String description) {
        return Value.newBuilder().setStructValue(Struct.newBuilder()
                .putFields("title", string(name))
                .putFields("type", string("string"))
                .putFields("description", string(description))
                .putFields("order", Value.newBuilder().setNumberValue(order).build())
                .build()).build();
    }

    private static Value string(String s) {
        return Value.newBuilder().setStringValue(s).build();
    }
}
