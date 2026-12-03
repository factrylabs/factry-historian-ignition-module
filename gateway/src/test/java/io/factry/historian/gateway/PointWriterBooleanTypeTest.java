package io.factry.historian.gateway;

import com.inductiveautomation.historian.common.model.data.AtomicPoint;
import com.inductiveautomation.historian.common.model.data.StorageResult;
import com.inductiveautomation.ignition.common.sqltags.model.types.DataType;
import com.inductiveautomation.ignition.common.tags.config.properties.WellKnownTagProps;
import io.factry.historian.proto.CreateMeasurement;
import io.factry.historian.proto.Point;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static io.factry.historian.gateway.PointWriterTest.point;
import static org.junit.jupiter.api.Assertions.*;

/**
 * A new measurement gets the data type of its tag, from the metadata Ignition sends before the
 * first value, not from the value alone. Driven through the point writer against the fake Factry.
 */
class PointWriterBooleanTypeTest {

    final FakeFactry factry = new FakeFactry();
    final MeasurementCache cache = new MeasurementCache(MeasurementCacheTest.NO_WAIT);
    final PointWriter writer = new PointWriter(factry, cache, new HistorianMetrics());

    @AfterEach
    void shutDown() {
        factry.shutdown();
    }

    private StorageResult<AtomicPoint<?>> store(AtomicPoint<?>... points) {
        return writer.write(List.of(points));
    }

    /** What FactryStorageEngine.doStoreMetadata hands the cache for a tag's data type property. */
    private void tagDataType(String storedPath, DataType type) {
        cache.storeMetadata(storedPath, Map.of(WellKnownTagProps.DataType.getName(), type.toString()));
    }

    private CreateMeasurement createdFor(String name) {
        return factry.created.stream()
                .filter(m -> m.getName().equals(name))
                .findFirst()
                .orElseThrow(() -> new AssertionError("no measurement created for " + name));
    }

    private List<Point> writtenTo(String uuid) {
        return factry.sent.stream()
                .flatMap(p -> p.getPointsList().stream())
                .filter(p -> p.getMeasurementUUID().equals(uuid))
                .toList();
    }

    @Test
    void booleanTagGetsABooleanMeasurementWhenValuesArriveAsLong() {
        // Store and Forward persists Boolean values as Int8, so they come back as Long 0/1. The tag's
        // data type arrives as metadata before the first value.
        tagDataType("default/Test/Flag", DataType.Boolean);

        StorageResult<AtomicPoint<?>> result = store(point("Test/Flag", 1L));

        assertEquals("boolean", createdFor("default/Test/Flag").getDataType());
        assertTrue(result.failedData().isEmpty());
    }

    @Test
    void booleanTagKeepsItsTypeWhenTheFirstCreateFails() {
        tagDataType("default/Test/Flag", DataType.Boolean);
        factry.createFailure = io.grpc.Status.UNAVAILABLE;
        StorageResult<AtomicPoint<?>> failed = store(point("Test/Flag", 1L, 1_000L));
        assertFalse(failed.failedData().isEmpty(), "the flush is left for store and forward to retry");

        factry.createFailure = null;
        store(point("Test/Flag", 1L, 1_000L));

        CreateMeasurement created = createdFor("default/Test/Flag");
        assertEquals("boolean", created.getDataType());
        assertEquals("Boolean", created.getSettings().getFieldsMap()
                .get(MeasurementCache.IGNITION_DATA_TYPE_SETTING).getStringValue());
    }

    @Test
    void booleanTagKeepsItsTypeWhenItsMeasurementIsCreatedAgain() {
        factry.add("default/Test/Flag", "flag-uuid");
        tagDataType("default/Test/Flag", DataType.Boolean);
        store(point("Test/Flag", 1L, 1_000L));
        assertEquals(1, writtenTo("flag-uuid").size());

        // The measurement is deleted in Factry; a rejected write evicts it from the cache.
        factry.measurements.removeIf(m -> m.getUuid().equals("flag-uuid"));
        cache.evictByUUID("flag-uuid");
        store(point("Test/Flag", 0L, 2_000L));

        assertEquals("boolean", createdFor("default/Test/Flag").getDataType());
    }
}
