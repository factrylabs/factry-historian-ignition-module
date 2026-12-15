package io.factry.historian.gateway;

import com.google.protobuf.Struct;
import com.google.protobuf.Value;
import com.inductiveautomation.historian.common.model.data.MetadataPoint;
import com.inductiveautomation.ignition.common.QualifiedPath;
import com.inductiveautomation.ignition.common.config.BasicPropertySet;
import com.inductiveautomation.ignition.common.sqltags.history.InterpolationMode;
import com.inductiveautomation.ignition.common.sqltags.model.types.DataType;
import com.inductiveautomation.ignition.common.tags.config.properties.TagHistoryProps;
import com.inductiveautomation.ignition.common.tags.config.properties.WellKnownTagProps;
import io.factry.historian.proto.CreateMeasurement;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** Each tag's Deadband Style and Ignition data type are stored as settings on its new measurement. */
class MeasurementSettingsTest {

    private static final String TYPE = MeasurementCache.IGNITION_DATA_TYPE_SETTING;
    private static final String STYLE = MeasurementCache.DEADBAND_STYLE_SETTING;

    static Struct settings(String... keyValues) {
        Struct.Builder b = Struct.newBuilder();
        for (int i = 0; i < keyValues.length; i += 2) {
            b.putFields(keyValues[i], Value.newBuilder().setStringValue(keyValues[i + 1]).build());
        }
        return b.build();
    }

    static MetadataPoint metadata(String tag, InterpolationMode style) {
        return metadata(tag, style, null);
    }

    static MetadataPoint metadata(String tag, InterpolationMode style, DataType type) {
        BasicPropertySet ps = new BasicPropertySet();
        ps.set(TagHistoryProps.HistoricalDeadbandStyle, style);
        if (type != null) {
            ps.set(WellKnownTagProps.DataType, type);
        }
        return MetadataPoint.from(ps, QualifiedPath.parseSafe("sys:gw:/prov:default:/tag:" + tag));
    }

    static FactryStorageEngine storage(FactryGrpcClient client, MeasurementCache cache) {
        return new FactryStorageEngine(FakeFactryClient.gatewayContext(), "Factry", new FactryHistorianSettings(),
                client, cache, new HistorianMetrics());
    }

    @Test
    void aNewMeasurement_getsTheStyleAndTheType() {
        CreateMeasurement m = MeasurementCache.buildCreateMeasurement("default/out", "number",
                Map.of(MeasurementCache.IGNITION_DATA_TYPE, "Float8", MeasurementCache.DEADBAND_STYLE, "Discrete"));
        assertEquals(settings(TYPE, "Float8", STYLE, "Discrete"), m.getSettings());
    }

    @Test
    void theStoredStyle_isTheConcreteOne() {
        // Another gateway may not know the type, so Auto is stored as what it means for the tag.
        assertEquals("Discrete", MeasurementCache.buildCreateMeasurement("default/out", "number",
                Map.of(MeasurementCache.IGNITION_DATA_TYPE, "Int4", MeasurementCache.DEADBAND_STYLE, "Auto"))
                .getSettings().getFieldsOrThrow(STYLE).getStringValue());
        assertEquals("Analog_Compressed", MeasurementCache.buildCreateMeasurement("default/out", "number",
                Map.of(MeasurementCache.IGNITION_DATA_TYPE, "Float8", MeasurementCache.DEADBAND_STYLE, "Auto"))
                .getSettings().getFieldsOrThrow(STYLE).getStringValue());
        // Auto on a Float8Array: Ignition picks the style by the element type, not the DataSet class.
        assertEquals("Analog_Compressed", MeasurementCache.concreteStyle("Auto", "Float8Array"));
        // Unknown type: Auto stays Auto.
        assertEquals("Auto", MeasurementCache.concreteStyle("Auto", null));
    }

    @Test
    void metadataWithoutAStyle_meansAuto() {
        // With Include Metadata on, Ignition leaves a style at its default out.
        MeasurementCache cache = new MeasurementCache();
        FactryStorageEngine storage = storage(null, cache);
        storage.doStoreMetadata(List.of(metadata("out", InterpolationMode.Discrete)));
        BasicPropertySet ps = new BasicPropertySet();
        ps.set(WellKnownTagProps.EngUnit, "m3/h");
        storage.doStoreMetadata(List.of(MetadataPoint.from(ps, QualifiedPath.parseSafe("sys:gw:/prov:default:/tag:out"))));
        assertEquals("Auto", cache.tagMetadata("default/out").get(MeasurementCache.DEADBAND_STYLE));
        assertEquals("m3/h", cache.tagMetadata("default/out").get("engUnit"));
    }

    @Test
    void aMeasurementCreatedAgain_stillGetsTheSettings() {
        // Ignition sends the metadata at start and on a change only, so the cache keeps it after
        // the create: a measurement deleted in Factry and created again gets the settings too.
        FakeFactryClient factry = new FakeFactryClient();
        MeasurementCache cache = new MeasurementCache();
        cache.refresh(factry);
        storage(factry, cache).doStoreMetadata(List.of(metadata("out", InterpolationMode.Discrete, DataType.Float8)));

        String first = cache.batchGetOrCreateUUIDs(Map.of("default/out", 1.0), factry).get("default/out");
        factry.delete(first);
        cache.refresh(factry);
        cache.batchGetOrCreateUUIDs(Map.of("default/out", 2.0), factry);

        assertEquals(2, factry.creates.size());
        for (var create : factry.creates) {
            assertEquals(settings(TYPE, "Float8", STYLE, "Discrete"), create.getMeasurements(0).getSettings());
        }
    }
}
