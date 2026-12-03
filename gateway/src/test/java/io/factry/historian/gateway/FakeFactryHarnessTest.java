package io.factry.historian.gateway;

import com.google.protobuf.Struct;
import com.inductiveautomation.ignition.common.sqltags.history.AggregationMode;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The test fakes of Factry, driven through the module as it is. */
class FakeFactryHarnessTest {

    private static long t(String hhmmss) {
        return Instant.parse("2026-11-10T" + hhmmss + "Z").toEpochMilli();
    }

    private static FactryQueryEngine engine(FakeFactryClient factry) {
        FactryHistorianSettings settings = new FactryHistorianSettings();
        settings.setDelimiter("/");
        MeasurementCache cache = new MeasurementCache();
        cache.refresh(factry);
        return new FactryQueryEngine(FakeFactryClient.gatewayContext(), "Factry", settings, factry, cache,
                new HistorianMetrics());
    }

    @Test
    void aRawRead_throughIgnitionsQueryPath_returnsTheStoredSamples() throws Exception {
        FakeFactryClient factry = new FakeFactryClient();
        String u = factry.addMeasurement("default/a", "number");
        factry.add(u, t("08:00:10"), 7, "Good");
        factry.add(u, t("08:00:20"), 8, "Bad");
        factry.add(u, t("08:01:00"), 9, "Good"); // at the end, which is exclusive

        WideHistoryQuery.Dataset ds = WideHistoryQuery.wide(engine(factry), t("08:00:00"), t("08:01:00"), -1,
                null, "a");

        assertNull(ds.error, ds::toString);
        assertEquals(2, ds.rows.size(), ds::toString);
        assertEquals(t("08:00:10"), ds.time(0));
        assertEquals(7.0, ((Number) ds.rows.get(0)[1]).doubleValue(), 1e-9);
        assertTrue(ds.qualities.get(0)[1].isGood(), ds::toString);
        assertEquals(t("08:00:20"), ds.time(1));
        assertTrue(ds.qualities.get(1)[1].isBad(), ds::toString);
        assertEquals(1, factry.queries.stream().filter(q -> !q.hasAggregation()).count());
    }

    @Test
    void anAggregate_throughIgnitionsQueryPath_isAskedOfFactryPerStatus() throws Exception {
        FakeFactryClient factry = new FakeFactryClient();
        String u = factry.addMeasurement("default/a", "number");
        factry.add(u, t("08:00:10"), 4, "Good");
        factry.add(u, t("08:00:20"), 1000, "Bad");
        factry.add(u, t("08:00:40"), 6, "Good");

        WideHistoryQuery.Dataset ds = WideHistoryQuery.wide(engine(factry), t("08:00:00"), t("08:01:00"), 1,
                AggregationMode.Maximum, "a");

        assertNull(ds.error, ds::toString);
        assertEquals(1, ds.rows.size(), ds::toString);
        assertEquals(6.0, ((Number) ds.rows.get(0)[1]).doubleValue(), 1e-9, ds::toString);
        assertTrue(factry.queries.stream().anyMatch(q -> q.getAggregation().getName().equals("max")
                && q.getGroupByList().equals(List.of("status"))), factry.queries::toString);
    }

    @Test
    void theCache_listsTheMeasurementsOfTheGrpcFake() throws Exception {
        try (FakeFactryServer server = new FakeFactryServer()) {
            for (int i = 0; i < 3; i++) {
                server.addMeasurement("default/t" + i, "number", "collector", Struct.getDefaultInstance());
            }
            FactryGrpcClient client = server.client();
            try {
                MeasurementCache cache = new MeasurementCache();
                cache.refresh(client);

                for (int i = 0; i < 3; i++) {
                    assertNotNull(cache.getMeasurementByName("default/t" + i), "t" + i);
                }
                assertTrue(server.filterRequests.size() >= 1);
                assertEquals(0, server.filterRequests.get(0).getPagination().getOffset());
            } finally {
                client.shutdown();
            }
        }
    }
}
