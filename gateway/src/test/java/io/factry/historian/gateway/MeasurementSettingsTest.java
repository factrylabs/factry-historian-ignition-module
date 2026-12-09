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
import io.grpc.Status;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Each tag's Deadband Style and Ignition data type are stored as settings on its measurement:
 * at creation, and kept up to date on existing measurements with MigrateSettings.
 */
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

    // On existing measurements.

    /** A cache over {@code server}, its metadata for "out" stored as Discrete. */
    private static MeasurementCache cacheWithPending(FactryGrpcClient client) {
        MeasurementCache cache = new MeasurementCache();
        cache.refresh(client);
        storage(client, cache).doStoreMetadata(List.of(metadata("out", InterpolationMode.Discrete)));
        return cache;
    }

    @Test
    void aChangedStyle_isStoredOnTheOwnMeasurement_keepingItsOtherSettings() throws Exception {
        try (MigratingFakeFactryServer server = new MigratingFakeFactryServer()) {
            server.collectorSettings = settings("siteName", "North");
            String own = server.addMeasurement("default/out", "number", "collector",
                    settings(TYPE, "Float8", STYLE, "Analog_Compressed", "operator", "x"));
            String same = server.addMeasurement("default/same", "number", "collector", settings(STYLE, "Discrete"));
            String other = server.addMeasurement("default/other", "number", "another-collector",
                    settings(TYPE, "Float8"));
            FactryGrpcClient client = server.client();
            try {
                MeasurementCache cache = new MeasurementCache();
                cache.refresh(client);
                storage(client, cache).doStoreMetadata(List.of(
                        metadata("out", InterpolationMode.Discrete),
                        metadata("same", InterpolationMode.Discrete),
                        metadata("other", InterpolationMode.Discrete)));
                cache.syncTagSettings(client);

                // One call, only for the own measurement whose style changed.
                assertEquals(1, server.migrations.size());
                var changes = server.migrations.get(0).getMeasurementSettingsList();
                assertEquals(1, changes.size());
                assertEquals(own, changes.get(0).getMeasurementUUID());
                assertEquals(settings(TYPE, "Float8", STYLE, "Discrete", "operator", "x"),
                        server.measurement(own).getSettings());
                assertEquals(settings(STYLE, "Discrete"), server.measurement(same).getSettings());
                assertEquals(settings(TYPE, "Float8"), server.measurement(other).getSettings());
                // MigrateSettings also replaces the collector's own settings: they are sent along.
                assertEquals(settings("siteName", "North"), server.migrations.get(0).getSettings());
                assertEquals(settings("siteName", "North"), server.collectorSettings);
                assertEquals(server.measurement(own).getSettings(), cache.getMeasurementByUUID(own).getSettings());

                // The cache has the new setting, so the same metadata again sends nothing.
                storage(client, cache).doStoreMetadata(List.of(metadata("out", InterpolationMode.Discrete)));
                cache.syncTagSettings(client);
                assertEquals(1, server.migrations.size());
            } finally {
                client.shutdown();
            }
        }
    }

    @Test
    void aMigration_storesTheConcreteStyle_andTheType() throws Exception {
        try (MigratingFakeFactryServer server = new MigratingFakeFactryServer()) {
            String own = server.addMeasurement("default/count", "number", "collector", settings("other", "x"));
            FactryGrpcClient client = server.client();
            try {
                MeasurementCache cache = new MeasurementCache();
                cache.refresh(client);
                storage(client, cache).doStoreMetadata(List.of(metadata("count", InterpolationMode.Auto, DataType.Int4)));
                cache.syncTagSettings(client);
                assertEquals(settings("other", "x", STYLE, "Discrete", TYPE, "Int4"), server.measurement(own).getSettings());
            } finally {
                client.shutdown();
            }
        }
    }

    @Test
    void autoThenDiscreteThenAuto_endsAsAutoInFactry() throws Exception {
        try (MigratingFakeFactryServer server = new MigratingFakeFactryServer()) {
            String own = server.addMeasurement("default/out", "number", "collector",
                    settings(TYPE, "Float8", STYLE, "Analog_Compressed"));
            FactryGrpcClient client = server.client();
            try {
                MeasurementCache cache = new MeasurementCache();
                cache.refresh(client);
                FactryStorageEngine storage = storage(client, cache);
                storage.doStoreMetadata(List.of(metadata("out", InterpolationMode.Discrete, DataType.Float8)));
                cache.syncTagSettings(client);
                assertEquals(settings(TYPE, "Float8", STYLE, "Discrete"), server.measurement(own).getSettings());
                cache.refresh(client);
                storage.doStoreMetadata(List.of(metadata("out", InterpolationMode.Auto, DataType.Float8)));
                cache.syncTagSettings(client);
                assertEquals(settings(TYPE, "Float8", STYLE, "Analog_Compressed"), server.measurement(own).getSettings());
                assertEquals(2, server.migrations.size());
            } finally {
                client.shutdown();
            }
        }
    }

    @Test
    void aSettingChangedInFactry_isKept_onceTheCacheHasRefreshed() throws Exception {
        try (MigratingFakeFactryServer server = new MigratingFakeFactryServer()) {
            String own = server.addMeasurement("default/out", "number", "collector", settings(TYPE, "Float8"));
            FactryGrpcClient client = server.client();
            try {
                MeasurementCache cache = new MeasurementCache();
                cache.refresh(client);
                // An operator adds a setting in Factry; the scheduler refreshes right before a sync.
                server.editSettings(own, settings(TYPE, "Float8", "operator", "x"));
                cache.refresh(client);
                storage(client, cache).doStoreMetadata(List.of(metadata("out", InterpolationMode.Discrete)));
                cache.syncTagSettings(client);
                assertEquals(settings(TYPE, "Float8", "operator", "x", STYLE, "Discrete"),
                        server.measurement(own).getSettings());
            } finally {
                client.shutdown();
            }
        }
    }

    @Test
    void manyMeasurements_goInBatches_aFewPerRun() throws Exception {
        try (MigratingFakeFactryServer server = new MigratingFakeFactryServer()) {
            List<MetadataPoint> points = new ArrayList<>();
            int count = 2 * MeasurementCache.MIGRATE_BATCH + 1;
            for (int i = 0; i < count; i++) {
                server.addMeasurement("default/t" + i, "number", "collector", Struct.getDefaultInstance());
                points.add(metadata("t" + i, InterpolationMode.Discrete));
            }
            FactryGrpcClient client = server.client();
            try {
                MeasurementCache cache = new MeasurementCache();
                cache.refresh(client);
                storage(client, cache).doStoreMetadata(points);
                cache.syncTagSettings(client);
                // Two calls this run; the rest waits for the next run.
                assertEquals(List.of(MeasurementCache.MIGRATE_BATCH, MeasurementCache.MIGRATE_BATCH),
                        server.migrations.stream().map(r -> r.getMeasurementSettingsCount()).toList());
                cache.syncTagSettings(client);
                assertEquals(3, server.migrations.size());
                assertEquals(1, server.migrations.get(2).getMeasurementSettingsCount());
            } finally {
                client.shutdown();
            }
        }
    }

    @Test
    void aRefusal_stopsTheCalls_otherFailuresAreTriedAgain() throws Exception {
        for (Status refusal : List.of(Status.PERMISSION_DENIED, Status.UNIMPLEMENTED)) {
            try (MigratingFakeFactryServer server = new MigratingFakeFactryServer()) {
                String own = server.addMeasurement("default/out", "number", "collector", settings(TYPE, "Float8"));
                FactryGrpcClient client = server.client();
                try {
                    MeasurementCache cache = new MeasurementCache();
                    cache.refresh(client);
                    FactryStorageEngine storage = storage(client, cache);
                    // Another failure: tried again at the next run, without new metadata.
                    server.migrateFailure = Status.INTERNAL.withDescription("hiccup");
                    var result = storage.doStoreMetadata(List.of(metadata("out", InterpolationMode.Discrete)));
                    cache.syncTagSettings(client);
                    cache.syncTagSettings(client);
                    assertTrue(result.error().isEmpty(), result::toString);
                    assertEquals(2, server.migrations.size());
                    // A refusal: no more calls this session.
                    server.migrateFailure = refusal.withDescription("refused on purpose");
                    cache.syncTagSettings(client);
                    storage.doStoreMetadata(List.of(metadata("out", InterpolationMode.Analog_Compressed)));
                    cache.syncTagSettings(client);
                    assertEquals(3, server.migrations.size(), refusal.toString());
                    // A failure changes nothing.
                    assertEquals(settings(TYPE, "Float8"), cache.getMeasurementByUUID(own).getSettings());
                    assertEquals(settings(TYPE, "Float8"), server.measurement(own).getSettings());
                } finally {
                    client.shutdown();
                }
            }
        }
    }

    @Test
    void aMeasurementPausedOrDeletedInFactry_isNotChanged() throws Exception {
        for (String status : List.of("Paused", "Deleted")) {
            try (MigratingFakeFactryServer server = new MigratingFakeFactryServer()) {
                String own = server.addMeasurement("default/out", "number", "collector", Struct.getDefaultInstance());
                FactryGrpcClient client = server.client();
                try {
                    MeasurementCache cache = cacheWithPending(client);
                    server.change(own, status);
                    // The cache keeps only Active measurements.
                    cache.refresh(client);
                    cache.syncTagSettings(client);
                    cache.syncTagSettings(client);
                    assertEquals(0, server.migrations.size(), status);
                } finally {
                    client.shutdown();
                }
            }
        }
    }

    @Test
    void aSyncAfterAMigration_keepsTheSentSettings() throws Exception {
        // GetMeasurements, which the scheduled sync reads, keeps serving the settings from before
        // MigrateSettings (Factry v8.3.1, checked live).
        try (MigratingFakeFactryServer server = new MigratingFakeFactryServer()) {
            String own = server.addMeasurement("default/out", "number", "collector",
                    settings(TYPE, "Float8", STYLE, "Analog_Compressed"));
            FactryGrpcClient client = server.client();
            try {
                MeasurementCache cache = cacheWithPending(client);
                cache.syncTagSettings(client);
                assertEquals(1, server.migrations.size());

                cache.sync(client);

                assertFalse(server.measurementRequests.isEmpty(), "the sync reads GetMeasurements");
                assertEquals(settings(TYPE, "Float8", STYLE, "Discrete"), cache.getMeasurementByUUID(own).getSettings());
                // So the same metadata again sends nothing.
                storage(client, cache).doStoreMetadata(List.of(metadata("out", InterpolationMode.Discrete)));
                cache.syncTagSettings(client);
                assertEquals(1, server.migrations.size());
            } finally {
                client.shutdown();
            }
        }
    }

    @Test
    void beforeTheCacheIsLoaded_tagsStayPending() throws Exception {
        try (MigratingFakeFactryServer server = new MigratingFakeFactryServer()) {
            String own = server.addMeasurement("default/out", "number", "collector", Struct.getDefaultInstance());
            FactryGrpcClient client = server.client();
            try {
                MeasurementCache cache = new MeasurementCache();
                // The startup refresh has not worked yet.
                storage(client, cache).doStoreMetadata(List.of(metadata("out", InterpolationMode.Discrete)));
                cache.syncTagSettings(client);
                assertEquals(0, server.migrations.size());
                cache.refresh(client);
                cache.syncTagSettings(client);
                assertEquals(settings(STYLE, "Discrete"), server.measurement(own).getSettings());
            } finally {
                client.shutdown();
            }
        }
    }

    @Test
    void storingMetadata_asksFactryNothing() throws Exception {
        try (MigratingFakeFactryServer server = new MigratingFakeFactryServer()) {
            server.addMeasurement("default/out", "number", "collector", Struct.getDefaultInstance());
            FactryGrpcClient client = server.client();
            try {
                MeasurementCache cache = new MeasurementCache();
                cache.refresh(client);
                int before = server.filterRequests.size();
                storage(client, cache).doStoreMetadata(List.of(metadata("out", InterpolationMode.Discrete)));
                assertEquals(before, server.filterRequests.size());
                assertEquals(0, server.migrations.size());
            } finally {
                client.shutdown();
            }
        }
    }

    @Test
    void anUncheckedFactryVersion_isNotCalled() throws Exception {
        for (String version : List.of("v8.1.0", "v8.2.2", "v8.4.0", "v9.0.0", "dev")) {
            try (MigratingFakeFactryServer server = new MigratingFakeFactryServer()) {
                server.version = version;
                server.addMeasurement("default/out", "number", "collector", Struct.getDefaultInstance());
                FactryGrpcClient client = server.client();
                try {
                    MeasurementCache cache = cacheWithPending(client);
                    cache.syncTagSettings(client);
                    cache.syncTagSettings(client);
                    assertEquals(0, server.migrations.size(), version);
                } finally {
                    client.shutdown();
                }
            }
        }
        assertTrue(MeasurementCache.checkedVersion("v8.2.3"));
        assertTrue(MeasurementCache.checkedVersion("v8.3.1"));
        assertTrue(MeasurementCache.checkedVersion("8.3.12"));
    }

    @Test
    void theVersion_isReadAgainAfterAReconnect() throws Exception {
        try (MigratingFakeFactryServer server = new MigratingFakeFactryServer()) {
            server.addMeasurement("default/out", "number", "collector", Struct.getDefaultInstance());
            FactryGrpcClient client = server.client();
            try {
                MeasurementCache cache = cacheWithPending(client);
                server.getInfoFailure = Status.UNAVAILABLE;
                cache.syncTagSettings(client);
                server.getInfoFailure = null;
                server.version = "v8.4.0";
                cache.syncTagSettings(client);
                assertEquals(0, server.migrations.size());
                // Factry changed version underneath: read again only after a failed check or a reconnect.
                server.version = "v8.3.1";
                cache.syncTagSettings(client);
                assertEquals(0, server.migrations.size());
                cache.forgetFactryVersion();
                cache.syncTagSettings(client);
                assertEquals(1, server.migrations.size());
            } finally {
                client.shutdown();
            }
        }
    }
}
