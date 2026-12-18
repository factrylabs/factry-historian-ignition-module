package io.factry.historian.gateway;

import com.google.protobuf.Struct;
import com.google.protobuf.Value;
import com.inductiveautomation.historian.common.model.data.AtomicPoint;
import com.inductiveautomation.historian.common.model.data.StorageResult;
import com.inductiveautomation.ignition.common.sqltags.model.types.DataType;
import com.inductiveautomation.ignition.common.tags.config.properties.WellKnownTagProps;
import io.factry.historian.proto.CreateMeasurement;
import io.factry.historian.proto.Point;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static io.factry.historian.gateway.PointWriterTest.point;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Every value type Ignition historizes reaches Factry in a form that reads back faithfully. Driven through the point writer against the fake
 * Factry client, which looks measurements up, creates them and takes points like Factry does.
 */
class PointWriterValueTypesTest {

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

    /** The first point sent for a measurement the writer created. */
    private Point writtenFor(String measurementName) {
        return writtenTo("new-" + measurementName).stream()
                .findFirst()
                .orElseThrow(() -> new AssertionError("nothing written for " + measurementName));
    }

    /** Every value class DataPointFactory accepts; AtomicPoint is sealed, so nothing else can arrive. */
    static Stream<Object> everyAtomicValueType() {
        return Stream.of(true, (byte) 1, (short) 2, 3, 4L, 5.5f, 6.5, "text", new Date(7_000L));
    }

    @ParameterizedTest
    @MethodSource("everyAtomicValueType")
    void everyValueTypeIsWrittenBeforeItIsReportedAsStored(Object value) {
        String tag = "Types/" + value.getClass().getSimpleName();
        AtomicPoint<?> point = point(tag, value);

        StorageResult<AtomicPoint<?>> result = store(point);

        assertEquals(List.of(point), result.successfulData());
        assertTrue(writtenFor("default/" + tag).hasValue(), "nothing was sent for " + value.getClass());
    }

    @Test
    void dateIsStoredAsEpochMillisInANumberMeasurement() {
        long when = 1_794_493_871_153L;
        AtomicPoint<?> date = point("Line/LastBatchStart", new Date(when));

        StorageResult<AtomicPoint<?>> result = store(date);

        assertEquals("number", createdFor("default/Line/LastBatchStart").getDataType());
        Point sent = writtenFor("default/Line/LastBatchStart");
        assertEquals(Value.KindCase.NUMBER_VALUE, sent.getValue().getKindCase());
        assertEquals((double) when, sent.getValue().getNumberValue());
        assertEquals("Good", sent.getStatus());
        assertEquals(List.of(date), result.successfulData());
    }

    @Test
    void dateTimeTagIsMarkedAsDateTimeOnItsMeasurement() {
        // The read side only gets tag paths, so the measurement must say its numbers are dates.
        tagDataType("default/Line/Stamp", DataType.DateTime);
        // A Date stored without metadata (for example from a script) is marked too.
        store(point("Line/Stamp", new Date(7_000L)), point("Script/Stamp", new Date(7_000L)),
                point("Line/Speed", 1.5));

        for (String name : List.of("default/Line/Stamp", "default/Script/Stamp")) {
            Struct settings = createdFor(name).getSettings();
            assertEquals("DateTime", settings.getFieldsMap()
                    .get(MeasurementCache.IGNITION_DATA_TYPE_SETTING).getStringValue(), name);
        }
        assertEquals(0, createdFor("default/Line/Speed").getSettings().getFieldsCount());
    }
}
