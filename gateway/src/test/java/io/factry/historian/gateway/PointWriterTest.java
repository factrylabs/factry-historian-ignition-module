package io.factry.historian.gateway;

import com.inductiveautomation.historian.common.model.data.AtomicPoint;
import com.inductiveautomation.historian.common.model.data.DataPointFactory;
import com.inductiveautomation.historian.common.model.data.StorageResult;
import com.inductiveautomation.ignition.common.QualifiedPath;
import com.inductiveautomation.ignition.common.model.values.QualityCode;
import io.factry.historian.proto.Point;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

class PointWriterTest {

    final FakeFactry factry = new FakeFactry();
    final MeasurementCache cache = new MeasurementCache();
    final HistorianMetrics metrics = new HistorianMetrics();
    final PointWriter writer = new PointWriter(factry, cache, metrics);

    @AfterEach
    void shutDown() {
        factry.shutdown();
    }

    static AtomicPoint<?> point(String tag, Object value) {
        return point(tag, value, 1_000L);
    }

    static AtomicPoint<?> point(String tag, Object value, long epochMillis) {
        return DataPointFactory.createAtomicPoint(value, QualityCode.Good, Instant.ofEpochMilli(epochMillis),
                QualifiedPath.parseSafe("prov:default:/tag:" + tag));
    }

    /** The measurement UUIDs of every point sent to Factry, in order. */
    List<String> sentUUIDs() {
        return factry.sent.stream()
                .flatMap(p -> p.getPointsList().stream())
                .map(Point::getMeasurementUUID)
                .collect(Collectors.toList());
    }

    @Test
    void aFlushIsSentInOneCall() {
        factry.add("default/Tank/Temp", "temp-uuid");
        factry.add("default/Tank/Level", "level-uuid");
        cache.refresh(factry);

        StorageResult<AtomicPoint<?>> result = writer.write(List.of(point("Tank/Temp", 21.5), point("Tank/Level", 3.2)));

        assertEquals(StorageResult.Type.SUCCESS, result.type());
        assertEquals(1, factry.sent.size());
        assertEquals(List.of("temp-uuid", "level-uuid"), sentUUIDs());
        assertEquals(2, metrics.getStorePointCount());
    }

    /** A fake Factry that refuses every CreateMeasurements call. */
    static FakeFactry factryThatRefusesCreates() {
        return new FakeFactry() {
            @Override
            public io.factry.historian.proto.CreateMeasurementsReply createMeasurements(
                    io.factry.historian.proto.CreateMeasurementsRequest request) {
                throw io.grpc.Status.INTERNAL.asRuntimeException();
            }
        };
    }

    @Test
    void aFlushWithAPointWhoseMeasurementCouldNotBeCreatedIsRetriedWhole() {
        FakeFactry refusing = factryThatRefusesCreates();
        try {
            refusing.add("default/Tank/Level", "level-uuid");
            cache.refresh(refusing);

            StorageResult<AtomicPoint<?>> result = new PointWriter(refusing, cache, metrics)
                    .write(List.of(point("Tank/Level", 2.0), point("Tank/New", 1.0)));

            assertEquals(StorageResult.Type.EXCEPTION, result.type(), "the deferred point must not be acknowledged");
            assertEquals(1, refusing.sent.size(), "the other points were sent, and are re-sent on retry");
            assertEquals("level-uuid", refusing.sent.get(0).getPoints(0).getMeasurementUUID());
        } finally {
            refusing.shutdown();
        }
    }

    @Test
    void aFlushWhoseOnlyMeasurementCannotBeCreatedIsKeptForRetry() {
        FakeFactry refusing = factryThatRefusesCreates();
        try {
            refusing.add("default/Tank/Level", "level-uuid");
            cache.refresh(refusing);

            StorageResult<AtomicPoint<?>> result = new PointWriter(refusing, cache, metrics)
                    .write(List.of(point("Tank/New", 1.0)));

            assertEquals(StorageResult.Type.EXCEPTION, result.type());
            assertTrue(refusing.sent.isEmpty());
        } finally {
            refusing.shutdown();
        }
    }

    @Test
    void anArrayIsSentAsOneMergedValue() {
        factry.add("default/Tank/Profile", "profile-uuid");
        cache.refresh(factry);

        writer.write(List.of(point("Tank/Profile[0]", 1), point("Tank/Profile[1]", 2)));
        writer.write(List.of(point("Tank/Profile[1]", 5, 2_000L)));

        Point last = factry.sent.get(1).getPoints(0);
        assertEquals(List.of(1.0, 5.0), last.getValue().getListValue().getValuesList().stream()
                .map(com.google.protobuf.Value::getNumberValue).collect(Collectors.toList()));
    }
}
