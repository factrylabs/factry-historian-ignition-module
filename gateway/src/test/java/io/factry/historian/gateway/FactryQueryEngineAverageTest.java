package io.factry.historian.gateway;

import com.inductiveautomation.historian.common.model.LegacyAggregateAdapter;
import com.inductiveautomation.historian.common.model.TimeWindow;
import com.inductiveautomation.historian.common.model.data.AggregatedPoint;
import com.inductiveautomation.historian.common.model.data.DataPointType;
import com.inductiveautomation.historian.common.model.options.AggregatedQueryKey;
import com.inductiveautomation.historian.common.model.options.AggregatedQueryOptions;
import com.inductiveautomation.historian.gateway.api.query.processor.AggregatedPointProcessor;
import com.inductiveautomation.historian.gateway.api.query.processor.ProcessingContext;
import com.inductiveautomation.ignition.common.QualifiedPath;
import com.inductiveautomation.ignition.common.model.values.QualityCode;
import com.inductiveautomation.ignition.common.sqltags.history.AggregationMode;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Ignition's "Average" through the engine's public query entry point, against a fake Factry. */
class FactryQueryEngineAverageTest {

    private static final long MIN = 60_000;

    private final FakeFactryClient factry = new FakeFactryClient();

    private static long t(String hhmm) {
        return Instant.parse("2026-11-10T" + hhmm + ":00Z").toEpochMilli();
    }

    private FactryQueryEngine engine() {
        FactryHistorianSettings settings = new FactryHistorianSettings();
        settings.setDelimiter("/");
        MeasurementCache cache = new MeasurementCache();
        cache.refresh(factry);
        return new FactryQueryEngine(FakeFactryClient.gatewayContext(), "Factry", settings, factry, cache,
                new HistorianMetrics());
    }

    private static AggregatedQueryKey key(String tag, AggregationMode mode) {
        return AggregatedQueryKey.of(QualifiedPath.parseSafe("sys:gw:/prov:default:/tag:" + tag),
                LegacyAggregateAdapter.of(mode));
    }

    /** Records what the engine hands to Ignition. */
    static final class Recorder implements AggregatedPointProcessor {
        final List<AggregatedPoint<?, ?>> points = new ArrayList<>();
        final List<QualityCode> keyFailures = new ArrayList<>();
        Exception error;

        @Override
        public boolean onInitialize(ProcessingContext<AggregatedQueryKey, DataPointType> context) {
            return true;
        }

        @Override
        public boolean onPointAvailable(AggregatedQueryKey key, AggregatedPoint<?, ?> point) {
            points.add(point);
            return true;
        }

        @Override
        public void onKeyFailure(AggregatedQueryKey key, QualityCode quality) {
            keyFailures.add(quality);
        }

        @Override
        public void onError(QualityCode quality) {
            error = new RuntimeException(String.valueOf(quality));
        }

        @Override
        public void onError(Exception e) {
            error = e;
        }

        @Override
        public void onComplete() {
        }

        /** Value per bucket start, in order, for the buckets with Good time. */
        Map<Long, Double> values() {
            Map<Long, Double> out = new LinkedHashMap<>();
            for (AggregatedPoint<?, ?> p : points) {
                if (!p.quality().isBad()) {
                    out.put(p.timestamp().toEpochMilli(), ((Number) p.value()).doubleValue());
                }
            }
            return out;
        }

        /** The bucket starts returned as Bad (no Good time). */
        List<Long> bad() {
            return points.stream().filter(p -> p.quality().isBad()).map(p -> p.timestamp().toEpochMilli()).toList();
        }

        Map<Long, QualityCode> qualities() {
            Map<Long, QualityCode> out = new LinkedHashMap<>();
            for (AggregatedPoint<?, ?> p : points) {
                out.put(p.timestamp().toEpochMilli(), p.quality());
            }
            return out;
        }
    }

    private Recorder average(FactryQueryEngine engine, String tag, long start, long end, TimeWindow window) {
        Recorder rec = new Recorder();
        engine.query(AggregatedQueryOptions.builder()
                .startTime(start).endTime(end)
                .withTimeWindow(window)
                .addQueryKey(key(tag, AggregationMode.Average))
                .build(), rec);
        assertNull(rec.error, () -> "query failed: " + rec.error);
        assertEquals(List.of(), rec.keyFailures);
        return rec;
    }

    private static void assertValues(Map<Long, Double> expected, Map<Long, Double> actual) {
        assertEquals(expected.keySet(), actual.keySet(), "bucket starts");
        for (Map.Entry<Long, Double> e : expected.entrySet()) {
            assertEquals(e.getValue(), actual.get(e.getKey()), 1e-9, "bucket " + Instant.ofEpochMilli(e.getKey()));
        }
    }

    @Test
    void aTagStoredOnChange_isAveragedOverTime() {
        // 100 for 1 minute of the hour: the mean of the two samples inside is 50.
        String u = factry.addMeasurement("default/a", "number");
        factry.add(u, t("07:00"), 0, "Good");
        factry.add(u, t("08:10"), 100, "Good");
        factry.add(u, t("08:11"), 0, "Good");

        Recorder rec = average(engine(), "a", t("08:00"), t("09:00"), TimeWindow.ofHours(1));

        assertValues(Map.of(t("08:00"), 100 / 60.0), rec.values());
    }

    @Test
    void aValueFromBeforeTheRange_countsUntilTheNextSample() {
        // 10 from before the range, 20 from half way: the mean of the samples inside is 20.
        String u = factry.addMeasurement("default/a", "number");
        factry.add(u, t("07:50"), 10, "Good");
        factry.add(u, t("08:30"), 20, "Good");

        Recorder rec = average(engine(), "a", t("08:00"), t("09:00"), TimeWindow.ofHours(1));

        assertValues(Map.of(t("08:00"), 15.0), rec.values());
    }

    @Test
    void aFlatTag_hasAValueInEveryBucket() {
        // One sample before the range and none inside: the value held is 42 the whole time.
        String u = factry.addMeasurement("default/a", "number");
        factry.add(u, t("07:00"), 42, "Good");

        Recorder rec = average(engine(), "a", t("08:00"), t("08:30"), TimeWindow.ofMinutes(10));

        assertValues(Map.of(t("08:00"), 42.0, t("08:10"), 42.0, t("08:20"), 42.0), rec.values());
    }

    @Test
    void badValues_stayOutOfTheAverage() {
        String u = factry.addMeasurement("default/a", "number");
        factry.add(u, t("07:00"), 10, "Good");
        factry.add(u, t("08:05"), 1000, "Bad");
        factry.add(u, t("08:06"), 10, "Good");

        Recorder rec = average(engine(), "a", t("08:00"), t("08:10"), TimeWindow.ofMinutes(10));

        assertValues(Map.of(t("08:00"), 10.0), rec.values());
    }

    @Test
    void rangeEndingInTheFuture_stopsAtNow() {
        String u = factry.addMeasurement("default/a", "number");
        factry.add(u, t("07:00"), 100, "Good");
        factry.add(u, t("08:22"), 0, "Good");
        FactryQueryEngine engine = engine();
        engine.now = () -> t("08:25");

        Recorder rec = average(engine, "a", t("08:00"), t("09:00"), TimeWindow.ofMinutes(10));

        // 08:20 holds 100 for 2 minutes and 0 for 3 until now (not 8 until the bucket end).
        // No values after now, like Ignition's own Average.
        assertValues(Map.of(t("08:00"), 100.0, t("08:10"), 100.0, t("08:20"), 40.0), rec.values());
    }

    @Test
    void aBoolean_keepsTheMeanOfItsSamples() {
        // Factry's twa refuses a Boolean, so it would fail the pen.
        String u = factry.addMeasurement("default/run", "boolean");
        factry.add(u, t("08:10"), true, "Good");
        factry.add(u, t("08:11"), false, "Good");

        Recorder rec = average(engine(), "run", t("08:00"), t("09:00"), TimeWindow.ofHours(1));

        assertValues(Map.of(t("08:00"), 0.5), rec.values());
    }

    @Test
    void rangeStartingAfterNow_isBad() {
        String u = factry.addMeasurement("default/a", "number");
        factry.add(u, t("07:00"), 100, "Good");
        FactryQueryEngine engine = engine();
        engine.now = () -> t("07:30");

        Recorder rec = average(engine, "a", t("08:00"), t("09:00"), TimeWindow.ofMinutes(10));

        assertEquals(Map.of(), rec.values());
        assertEquals(6, rec.bad().size());
    }

    @Test
    void beforeTheFirstSampleAndAfterNow_readAsBadThroughIgnitionsQueryPath() throws Exception {
        // Ignition fills a bucket without a point from its neighbour, marked Good: here the
        // value 100 would show before it was ever stored and after now.
        long t0 = t("10:38");
        String u = factry.addMeasurement("default/out", "number");
        factry.add(u, t0 + 20_000, 100, "Good");
        FactryQueryEngine engine = engine();
        engine.now = () -> t0 + 40_000;

        WideHistoryQuery.Dataset ds = WideHistoryQuery.wide(engine, t0, t0 + 60_000, 6,
                AggregationMode.Average, "out");

        assertNull(ds.error, ds::toString);
        assertEquals(6, ds.rows.size(), ds::toString);
        for (int r = 0; r < 6; r++) {
            boolean good = r == 2 || r == 3; // 10:38:20 to now (10:38:40)
            assertEquals(good, ds.qualities.get(r)[1].isGood(), "row " + r + "\n" + ds);
            Object v = ds.rows.get(r)[1];
            if (good) {
                assertEquals(100.0, ((Number) v).doubleValue(), 1e-9, ds::toString);
            }
        }
    }

    @Test
    void badBuckets_streamToThePowerChartsJson() throws Exception {
        // The Power Chart streams history through StreamingDatasetJsonWriter on a strict
        // JsonWriter, which throws at a NaN and cuts the response off.
        long t0 = t("10:38") + 5_911;
        String u = factry.addMeasurement("default/out", "number");
        factry.add(u, t0 + 15_000, 100, "Good");
        FactryQueryEngine engine = engine();
        engine.now = () -> t0 + 40_000;
        java.io.StringWriter json = new java.io.StringWriter();
        List<Exception> errors = new ArrayList<>();
        com.inductiveautomation.ignition.common.StreamingDatasetJsonWriter sink =
                new com.inductiveautomation.ignition.common.StreamingDatasetJsonWriter(
                        new com.inductiveautomation.ignition.common.gson.stream.JsonWriter(json), errors::add);

        WideHistoryQuery.wide(sink, engine, t0, t0 + 60_000, 6, AggregationMode.Average,
                com.inductiveautomation.ignition.common.FillMode.NONE, "out");

        assertEquals(List.of(), errors, json::toString);
        assertTrue(json.toString().endsWith("}"), json::toString);
        assertTrue(!json.toString().contains("NaN"), json::toString);
    }
}
