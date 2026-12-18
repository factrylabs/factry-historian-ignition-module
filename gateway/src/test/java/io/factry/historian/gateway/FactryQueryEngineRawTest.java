package io.factry.historian.gateway;

import com.google.protobuf.Value;
import com.inductiveautomation.historian.common.model.data.AtomicPoint;
import com.inductiveautomation.historian.common.model.data.DataPointType;
import com.inductiveautomation.historian.common.model.options.RawQueryKey;
import com.inductiveautomation.historian.common.model.options.RawQueryOptions;
import com.inductiveautomation.historian.gateway.api.query.processor.ProcessingContext;
import com.inductiveautomation.historian.gateway.api.query.processor.RawPointProcessor;
import com.inductiveautomation.ignition.common.QualifiedPath;
import com.inductiveautomation.ignition.common.model.values.QualityCode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** Raw reads through the public query entry point, against an in-process Factry. */
class FactryQueryEngineRawTest {

    private static final long START = 1_794_268_800_000L; // 2026-11-10T00:00:00Z
    private static final long DAY = 86_400_000L;

    private FakeFactryServer factry;
    private FactryGrpcClient client;
    private FactryQueryEngine engine;

    @BeforeEach
    void setUp() throws Exception {
        factry = new FakeFactryServer();
        client = factry.client();
    }

    @AfterEach
    void tearDown() throws Exception {
        client.shutdown();
        factry.close();
    }

    private void startEngine() {
        FactryHistorianSettings settings = new FactryHistorianSettings();
        settings.setDelimiter("/");
        MeasurementCache cache = new MeasurementCache();
        cache.refresh(client);
        engine = new FactryQueryEngine(FakeFactryClient.gatewayContext(), "Factry", settings, client, cache,
                new HistorianMetrics());
    }

    private static RawQueryKey key(String tag) {
        return new RawQueryKey(QualifiedPath.parseSafe("sys:gw:/prov:default:/tag:" + tag));
    }

    /** Records what the engine hands to Ignition. */
    static final class Recorder implements RawPointProcessor {
        final Map<RawQueryKey, List<AtomicPoint<?>>> points = new LinkedHashMap<>();
        Exception error;
        QualityCode errorCode;
        boolean completed;

        @Override
        public boolean onInitialize(ProcessingContext<RawQueryKey, DataPointType> context) {
            return true;
        }

        @Override
        public boolean onPointAvailable(RawQueryKey key, AtomicPoint<?> point) {
            points.computeIfAbsent(key, k -> new ArrayList<>()).add(point);
            return true;
        }

        @Override
        public void onKeyFailure(RawQueryKey key, QualityCode quality) {
        }

        @Override
        public void onError(QualityCode quality) {
            errorCode = quality;
        }

        @Override
        public void onError(Exception e) {
            error = e;
        }

        @Override
        public void onComplete() {
            completed = true;
        }

        int count(RawQueryKey key) {
            return points.getOrDefault(key, List.of()).size();
        }
    }

    private Recorder query(Integer returnSize, RawQueryKey... keys) {
        RawQueryOptions.Builder b = RawQueryOptions.builder().startTime(START).endTime(START + DAY);
        for (RawQueryKey k : keys) {
            b.addQueryKey(k);
        }
        if (returnSize != null) {
            b.returnSize(returnSize);
        }
        Recorder rec = new Recorder();
        engine.query(b.build(), rec);
        return rec;
    }

    @Test
    void returnSizeKeepsTheFirstPointsInTime() {
        for (String tag : List.of("a", "b")) {
            String uuid = factry.addMeasurement("default/" + tag, "number");
            for (int s = 0; s < 5_000; s++) {
                // A sparse Bad series that runs on long after the first 100 Good points.
                factry.addPoint(uuid, START + s * 1000L, Value.newBuilder().setNumberValue(s).build(),
                        s % 1000 == 7 ? "Bad" : "Good");
            }
        }
        startEngine();

        Recorder rec = query(100, key("a"), key("b"));

        // Like Ignition's own historians: 100 points across both pens, the earliest ones, so
        // 50 seconds of each.
        for (String tag : List.of("a", "b")) {
            List<AtomicPoint<?>> pts = rec.points.get(key(tag));
            assertEquals(50, pts.size(), tag);
            assertEquals(START + 49_000L, pts.get(49).timestamp().toEpochMilli(), tag);
        }
    }
}
