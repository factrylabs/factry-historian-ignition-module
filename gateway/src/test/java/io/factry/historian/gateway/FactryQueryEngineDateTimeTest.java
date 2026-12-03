package io.factry.historian.gateway;

import com.inductiveautomation.ignition.common.FillMode;
import com.inductiveautomation.ignition.common.model.values.QualityCode;
import com.inductiveautomation.ignition.common.sqltags.history.AggregationMode;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A DateTime tag is stored as epoch milliseconds in a number measurement whose settings say
 * {@code ignitionDataType=DateTime}. Its history must read back as Dates, and a Count, of a
 * DateTime or a String tag, as a number. Read the way Ignition reads it, against a fake Factry.
 */
class FactryQueryEngineDateTimeTest {

    private static final long T0 = Instant.parse("2026-11-10T10:00:00Z").toEpochMilli();
    /** Dates the tag held, as epoch milliseconds. */
    private static final long D1 = Instant.parse("2026-01-01T00:00:00Z").toEpochMilli();
    private static final long D2 = Instant.parse("2026-02-01T00:00:00Z").toEpochMilli();

    private final FakeFactryClient factry = new FakeFactryClient();

    private FactryQueryEngine engine() {
        FactryHistorianSettings settings = new FactryHistorianSettings();
        settings.setDelimiter("/");
        MeasurementCache cache = new MeasurementCache();
        cache.refresh(factry);
        FactryQueryEngine engine = new FactryQueryEngine(FakeFactryClient.gatewayContext(), "Factry", settings,
                factry, cache, new HistorianMetrics());
        engine.now = () -> T0 + 3_600_000;
        return engine;
    }

    /** A DateTime tag "stamp" with two Good dates, at 10:00:05 and 10:00:15. */
    private void stamp() {
        String u = factry.addMeasurement("default/stamp", "number", "DateTime");
        factry.add(u, T0 + 5_000, D1, "Good");
        factry.add(u, T0 + 15_000, D2, "Good");
    }

    /** Two 10 s buckets from 10:00:00. */
    private WideHistoryQuery.Dataset aggregated(AggregationMode mode, String tag) throws Exception {
        WideHistoryQuery.Dataset ds = WideHistoryQuery.wide(engine(), T0, T0 + 20_000, 2, mode,
                FillMode.NONE, tag);
        assertNull(ds.error, ds::toString);
        return ds;
    }

    private static List<Object> column(WideHistoryQuery.Dataset ds) {
        List<Object> out = new ArrayList<>();
        for (Object[] row : ds.rows) {
            out.add(row[1]);
        }
        return out;
    }

    @Test
    void rawHistoryOfADateTimeTag_isDates() throws Exception {
        stamp();

        WideHistoryQuery.Dataset ds = WideHistoryQuery.wide(engine(), T0, T0 + 20_000, -1, null, "stamp");

        assertNull(ds.error, ds::toString);
        assertEquals(List.of(new Date(D1), new Date(D2)), column(ds), ds::toString);
    }

    @Test
    void rawHistoryOfANumberTag_staysNumbers() throws Exception {
        String u = factry.addMeasurement("default/out", "number");
        factry.add(u, T0 + 5_000, D1, "Good");

        WideHistoryQuery.Dataset ds = WideHistoryQuery.wide(engine(), T0, T0 + 20_000, -1, null, "out");

        assertNull(ds.error, ds::toString);
        assertEquals(List.of((double) D1), column(ds), ds::toString);
    }

    @Test
    void aggregatesThatAreDates_areDates() throws Exception {
        stamp();

        for (AggregationMode mode : List.of(AggregationMode.LastValue, AggregationMode.SimpleAverage,
                AggregationMode.Minimum, AggregationMode.Maximum)) {
            WideHistoryQuery.Dataset ds = aggregated(mode, "stamp");

            assertEquals(List.of(new Date(D1), new Date(D2)), column(ds), () -> mode + "\n" + ds);
        }
        // Time-weighted: the second bucket holds each date for half of it.
        WideHistoryQuery.Dataset ds = aggregated(AggregationMode.Average, "stamp");
        assertEquals(List.of(new Date(D1), new Date((D1 + D2) / 2)), column(ds), ds::toString);
    }

    @Test
    void countOfADateTimeTag_isANumber() throws Exception {
        stamp();

        // Ignition types a Count column after the tag: a DateTime column turned 1 into 1970-01-01 00:00:00.001.
        WideHistoryQuery.Dataset ds = aggregated(AggregationMode.Count, "stamp");
        assertEquals(List.of(1.0, 1.0), column(ds), () -> ds + "\n" + column(ds).get(0).getClass());
    }

    @Test
    void countOfAStringTag_isANumber() throws Exception {
        String u = factry.addMeasurement("default/name", "string");
        factry.add(u, T0 + 5_000, "run", "Good");
        factry.add(u, T0 + 15_000, "stop", "Good");

        // A String column turned 1 into "1".
        WideHistoryQuery.Dataset ds = aggregated(AggregationMode.Count, "name");
        assertEquals(List.of(1.0, 1.0), column(ds), () -> ds + "\n" + column(ds).get(0).getClass());
    }

    @Test
    void aggregatesThatAreNotDates_areBad() throws Exception {
        stamp();

        for (AggregationMode mode : List.of(AggregationMode.Sum, AggregationMode.Range,
                AggregationMode.Variance, AggregationMode.StdDev)) {
            WideHistoryQuery.Dataset ds = aggregated(mode, "stamp");

            for (int r = 0; r < ds.rows.size(); r++) {
                assertTrue(ds.qualities.get(r)[1].is(QualityCode.Bad_Unsupported), () -> mode + "\n" + ds);
                assertNull(ds.rows.get(r)[1], () -> mode + "\n" + ds);
            }
        }
    }
}
