package io.factry.historian.gateway;

import com.google.protobuf.Struct;
import com.google.protobuf.Value;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Factry Historian's measurement form shows, and saves, only the settings in the collector's
 * measurement settings schema. A setting the module writes but does not declare is emptied by
 * the first edit of the measurement in Factry, even an edit of its description only.
 */
class CollectorRegistrationTest {

    @Test
    void everySettingTheModuleWrites_isInTheMeasurementSettingsSchema() {
        Map<String, String> written = MeasurementCache.derivedSettings(Map.of(
                MeasurementCache.IGNITION_DATA_TYPE, "Float8",
                MeasurementCache.DEADBAND_STYLE, "Analog"));
        assertFalse(written.isEmpty());

        Struct schema = FactryHistoryProvider.collectorRegistration().getMeasurementSettingsSchema();
        assertEquals("object", schema.getFieldsOrDefault("type", Value.getDefaultInstance()).getStringValue());
        Struct properties = schema.getFieldsOrDefault("properties", Value.getDefaultInstance()).getStructValue();
        for (String key : written.keySet()) {
            assertTrue(properties.containsFields(key), key + " is in the schema");
            Struct property = properties.getFieldsOrThrow(key).getStructValue();
            assertEquals("string", property.getFieldsOrThrow("type").getStringValue(), key + " is a string");
        }
    }

    @Test
    void theSchema_declaresNothingTheModuleDoesNotWrite() {
        Struct properties = FactryHistoryProvider.collectorRegistration().getMeasurementSettingsSchema()
                .getFieldsOrDefault("properties", Value.getDefaultInstance()).getStructValue();
        assertEquals(java.util.Set.of(MeasurementCache.IGNITION_DATA_TYPE_SETTING, MeasurementCache.DEADBAND_STYLE_SETTING),
                properties.getFieldsMap().keySet());
    }
}
