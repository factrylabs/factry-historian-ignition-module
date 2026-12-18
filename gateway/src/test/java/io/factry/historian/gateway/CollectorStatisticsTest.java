package io.factry.historian.gateway;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import com.codahale.metrics.Meter;
import com.codahale.metrics.MetricRegistry;
import com.google.protobuf.util.Timestamps;
import com.inductiveautomation.historian.common.model.data.AtomicPoint;
import com.inductiveautomation.historian.common.model.data.DataPointFactory;
import com.inductiveautomation.historian.common.model.data.StorageResult;
import com.inductiveautomation.historian.gateway.api.storage.StorageEngine;
import com.inductiveautomation.ignition.common.QualifiedPath;
import com.inductiveautomation.ignition.common.model.values.QualityCode;
import com.inductiveautomation.ignition.common.resourcecollection.ChangeOperation;
import com.inductiveautomation.ignition.common.resourcecollection.Resource;
import com.inductiveautomation.ignition.gateway.config.ConfigurationManager;
import com.inductiveautomation.ignition.gateway.model.GatewayContext;
import com.inductiveautomation.ignition.gateway.model.ProfileStatus;
import com.inductiveautomation.ignition.gateway.storeforward.StoreAndForwardManager;
import com.inductiveautomation.ignition.gateway.storeforward.engine.EngineInformation;
import com.inductiveautomation.ignition.gateway.storeforward.engine.EngineStatus;
import com.inductiveautomation.ignition.gateway.system.SystemManager;
import io.factry.historian.proto.Collector;
import io.factry.historian.proto.Assets;
import io.factry.historian.proto.Collectors;
import io.factry.historian.proto.CreateMeasurementsReply;
import io.factry.historian.proto.CreateMeasurementsRequest;
import io.factry.historian.proto.CreatePointsReply;
import io.factry.historian.proto.CreateStatisticsReply;
import io.factry.historian.proto.GetAssetsRequest;
import io.factry.historian.proto.GetCollectorsRequest;
import io.factry.historian.proto.GetMeasurementsByFilterRequest;
import io.factry.historian.proto.HealthUpdateReply;
import io.factry.historian.proto.HealthUpdates;
import io.factry.historian.proto.HistorianGrpc;
import io.factry.historian.proto.Measurement;
import io.factry.historian.proto.Measurements;
import io.factry.historian.proto.Points;
import io.factry.historian.proto.RegisterCollectorSchema;
import io.factry.historian.proto.Statistics;
import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerInterceptors;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.lang.reflect.Proxy;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

/**
 * The module reports collector statistics to Factry with CreateStatistics, one row per interval.
 * The counts come from the real storage engine and client, against an in-test Factry that keeps
 * every row it takes. Reporting must never get in the way of collecting.
 */
class CollectorStatisticsTest {

    private static final long START = 1_700_000_000_000L;
    /** Stands in for the gateway's data directory. */
    private static final File DATA_DIR = new File(System.getProperty("java.io.tmpdir"));

    private Server server;
    private FactryGrpcClient client;
    private final AtomicLong now = new AtomicLong(START);
    private final HistorianMetrics metrics = new HistorianMetrics();
    /** What the JDK would say the CPU load was since it was last asked, from 0 to 1. */
    private volatile double cpuLoad = 0.25;
    private final CollectorStatistics.HostCpu cpu = new CollectorStatistics.HostCpu(() -> cpuLoad, now::get, 30_000);
    private final CollectorStatistics statistics = new CollectorStatistics("factry-s", metrics, now::get, now::get, cpu);
    private FactryStorageEngine engine;
    private FactryHistoryProvider provider;

    /** The rows Factry took, in order, and the collector header each one came with. */
    private final List<Statistics> rows = new CopyOnWriteArrayList<>();
    private final List<String> rowCollectors = new CopyOnWriteArrayList<>();
    /** Every row the module tried to send, taken or not, in order. */
    private final List<Statistics> tried = new CopyOnWriteArrayList<>();
    /** How long Factry takes to answer a CreateStatistics it takes. */
    private volatile long statisticsDelayMs;
    /** Runs inside every CreateStatistics call, before the answer. */
    private volatile Runnable onStatistics = () -> { };
    /** How Factry answers CreateStatistics. */
    private volatile Status statisticsStatus = Status.OK;
    private volatile boolean statisticsHang;
    private final AtomicInteger statisticsCalls = new AtomicInteger();
    private volatile Status createPointsStatus = Status.OK;
    /** How many of the next CreatePoints calls Factry refuses, as it does for a deleted measurement. */
    private final AtomicInteger createPointsToRefuse = new AtomicInteger();
    private final AtomicInteger createPointsCalls = new AtomicInteger();
    /** Tags Factry has no measurement for and cannot create one for. */
    private final java.util.Set<String> unknownTags = java.util.concurrent.ConcurrentHashMap.newKeySet();
    private final List<String> healthSent = new CopyOnWriteArrayList<>();
    /** Whether the gateway fails to say what the profile's store and forward engine holds. */
    private volatile boolean engineInformationFails;
    /** The threads that asked for the backlog, and how often. */
    private final java.util.Set<String> backlogReadBy = java.util.concurrent.ConcurrentHashMap.newKeySet();
    private final java.util.Set<Thread> backlogReaders = java.util.concurrent.ConcurrentHashMap.newKeySet();
    private final AtomicInteger backlogReads = new AtomicInteger();

    private static final Context.Key<String> COLLECTOR_HEADER = Context.key("collectoruuid");

    private class Factry extends HistorianGrpc.HistorianImplBase {
        @Override
        public void getCollector(com.google.protobuf.Empty request, StreamObserver<Collector> observer) {
            observer.onNext(Collector.newBuilder().setUuid("collector-uuid").setStatus("Active").build());
            observer.onCompleted();
        }

        @Override
        public void registerCollector(RegisterCollectorSchema request, StreamObserver<Collector> observer) {
            getCollector(null, observer);
        }

        @Override
        public void updateCollectorState(com.google.protobuf.Struct request,
                                         StreamObserver<com.google.protobuf.Empty> observer) {
            observer.onNext(com.google.protobuf.Empty.getDefaultInstance());
            observer.onCompleted();
        }

        /** Every name looked up is an Active measurement of this collector; a listing is empty. */
        @Override
        public void getMeasurementsByFilter(GetMeasurementsByFilterRequest request,
                                            StreamObserver<Measurements> observer) {
            Measurements.Builder found = Measurements.newBuilder();
            if (request.hasKeyword() && unknownTags.stream().noneMatch(request.getKeyword()::endsWith)) {
                found.addMeasurements(Measurement.newBuilder().setUuid("uuid-" + request.getKeyword())
                        .setName(request.getKeyword()).setStatus("Active")).setTotal(1);
            }
            observer.onNext(found.build());
            observer.onCompleted();
        }

        @Override
        public void createMeasurements(CreateMeasurementsRequest request,
                                       StreamObserver<CreateMeasurementsReply> observer) {
            if (request.getMeasurementsList().stream()
                    .anyMatch(m -> unknownTags.stream().anyMatch(m.getName()::endsWith))) {
                observer.onError(Status.INVALID_ARGUMENT.withDescription("cannot create").asRuntimeException());
                return;
            }
            observer.onNext(CreateMeasurementsReply.getDefaultInstance());
            observer.onCompleted();
        }

        @Override
        public void getCollectors(GetCollectorsRequest request, StreamObserver<Collectors> observer) {
            observer.onNext(Collectors.getDefaultInstance());
            observer.onCompleted();
        }

        @Override
        public void getAssets(GetAssetsRequest request, StreamObserver<Assets> observer) {
            observer.onNext(Assets.getDefaultInstance());
            observer.onCompleted();
        }

        @Override
        public void updateHealth(HealthUpdates request, StreamObserver<HealthUpdateReply> observer) {
            request.getHealthUpdatesList().forEach(u -> healthSent.add(u.getHealth()));
            observer.onNext(HealthUpdateReply.getDefaultInstance());
            observer.onCompleted();
        }

        @Override
        public void createPoints(Points request, StreamObserver<CreatePointsReply> observer) {
            createPointsCalls.incrementAndGet();
            if (!createPointsStatus.isOk()) {
                observer.onError(createPointsStatus.asRuntimeException());
            } else if (createPointsToRefuse.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
                observer.onError(Status.INVALID_ARGUMENT.withDescription("measurement not found").asRuntimeException());
            } else {
                observer.onNext(CreatePointsReply.getDefaultInstance());
                observer.onCompleted();
            }
        }

        @Override
        public void createStatistics(Statistics request, StreamObserver<CreateStatisticsReply> observer) {
            statisticsCalls.incrementAndGet();
            tried.add(request);
            if (statisticsHang) {
                return; // never answers; the client's deadline ends the call
            }
            if (!statisticsStatus.isOk()) {
                observer.onError(statisticsStatus.asRuntimeException());
                return;
            }
            onStatistics.run();
            if (statisticsDelayMs > 0) {
                try {
                    Thread.sleep(statisticsDelayMs);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            rowCollectors.add(String.valueOf(COLLECTOR_HEADER.get()));
            rows.add(request);
            observer.onNext(CreateStatisticsReply.getDefaultInstance());
            observer.onCompleted();
        }
    }

    /** What Factry v8.2.3 answers when its internal database is not set up (seen live). */
    private static final Status NO_INTERNAL_DATABASE = Status.UNKNOWN.withDescription(
            "error creating Influx Batch of points: no database client found for internal database");

    @BeforeEach
    void start() throws Exception {
        server = NettyServerBuilder.forAddress(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0))
                .maxInboundMessageSize(Integer.MAX_VALUE)
                .addService(ServerInterceptors.intercept(new Factry(), collectorHeader())).build().start();
        client = new FactryGrpcClient(InetAddress.getLoopbackAddress().getHostAddress(), server.getPort(),
                "collector-uuid", "token", false, false, null);
        engine = new FactryStorageEngine(gatewayContext(), "factry-s", new FactryHistorianSettings(), client,
                new MeasurementCache(), metrics);
    }

    @AfterEach
    void stop() throws Exception {
        if (provider != null) {
            provider.shutdown();
        }
        client.shutdown();
        server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
    }

    /** Hands the collector header of each call to the fake. */
    private static ServerInterceptor collectorHeader() {
        Metadata.Key<String> key = Metadata.Key.of("collectoruuid", Metadata.ASCII_STRING_MARSHALLER);
        return new ServerInterceptor() {
            @Override
            public <Q, A> ServerCall.Listener<Q> interceptCall(ServerCall<Q, A> call, Metadata headers,
                                                               ServerCallHandler<Q, A> next) {
                return Contexts.interceptCall(Context.current().withValue(COLLECTOR_HEADER, headers.get(key)),
                        call, headers, next);
            }
        };
    }

    // --- what a row holds ---

    @Test
    void aRowHoldsWhatFactryTookInItsInterval() throws Exception {
        assertEquals(StorageResult.Type.SUCCESS, flush(good(1), good(2), good(3), bad(4)).type());
        after(60);
        report(5, 2);

        assertEquals(1, rows.size());
        Statistics row = rows.get(0);
        assertEquals(4, row.getCollectorPointsSent());
        assertEquals(3, row.getCollectorGoodPoints());
        assertEquals(1, row.getCollectorBadPoints(), "the point Ignition had as Bad");
        assertEquals(7, row.getBufferCurrentSize(), "pending and quarantined records of the profile's engine");
        assertEquals(60.0, row.getCollectorUptime(), "seconds since the profile started");
        assertEquals(START + 60_000, Timestamps.toMillis(row.getTimestamp()));
    }

    /** Factry's own collectors report each interval's counts (its docs: "amount per minute"), not totals. */
    @Test
    void countsArePerIntervalNotRunningTotals() throws Exception {
        flush(good(1), good(2));
        after(60);
        report(0, 0);
        flush(good(3));
        after(60);
        report(0, 0);
        after(60);
        report(0, 0);

        assertEquals(List.of(2L, 1L, 0L), rows.stream().map(Statistics::getCollectorPointsSent).toList());
        assertEquals(List.of(60.0, 120.0, 180.0), rows.stream().map(Statistics::getCollectorUptime).toList());
    }

    /**
     * Factry stores every field of a row, an unset one as 0 (seen on v8.2.3), and drops a row that
     * holds a NaN. So the row has what Java reads the way Factry's collectors report it: the data
     * directory's drive and the CPU usage. The memory fields and system uptime stay unset.
     */
    @Test
    void theRowHasTheDriveOfTheDataDirectoryAndTheCpuUsage() throws Exception {
        after(60);
        report(0, 0);

        Statistics row = rows.get(0);
        long free = DATA_DIR.getUsableSpace();
        assertTrue(row.getSystemFreeDiskSpace() > 0, "bytes free on the data directory's drive");
        assertTrue(Math.abs(row.getSystemFreeDiskSpace() - free) < free / 10, "about what the drive has now");
        assertEquals(DATA_DIR.getTotalSpace(), row.getSystemTotalDiskSpace(), "never 0 next to real free space");
        assertEquals(25.0, row.getSystemCPUUsage(), "percent");
        assertEquals(0, row.getSystemMemoryUsage());
        assertEquals(0, row.getSystemMemoryFree(), "free without total, or the other way, would read as full or empty");
        assertEquals(0, row.getSystemMemoryTotal());
        assertEquals(0, row.getSystemUptime());
        assertEquals(0, row.getBufferDiskFlushes());
        assertEquals(0, row.getBufferErrorFiles());
        assertFalse(row.hasOther());
    }

    /** The JDK answers -1 or NaN when it cannot tell. Factry drops a row with a NaN, so the row says 0. */
    @ParameterizedTest
    @ValueSource(doubles = {-1.0, Double.NaN})
    void aCpuReadingTheJvmCannotGiveIsSentAsZero(double unknown) throws Exception {
        cpuLoad = unknown;
        after(60);
        report(0, 0);

        assertEquals(1, rows.size());
        assertEquals(0.0, rows.get(0).getSystemCPUUsage());
    }

    /**
     * The JDK measures the CPU load since the previous call by anyone in the JVM, and its first
     * answer is 0. Two profiles that each asked for their own row would get the load since the
     * other's call. They share one reading, taken once per interval.
     */
    @Test
    void twoProfilesReportTheSameCpuReading() throws Exception {
        long[] askedAt = {Long.MIN_VALUE};
        CollectorStatistics.HostCpu jdk = new CollectorStatistics.HostCpu(() -> {
            // Like the JDK: nothing to tell the first time, or when asked again at once
            double load = askedAt[0] == Long.MIN_VALUE || now.get() - askedAt[0] < 1000 ? 0.0 : 0.4;
            askedAt[0] = now.get();
            return load;
        }, now::get, 30_000);
        CollectorStatistics first = new CollectorStatistics("factry-1", new HistorianMetrics(), now::get, now::get, jdk);
        CollectorStatistics second = new CollectorStatistics("factry-2", new HistorianMetrics(), now::get, now::get, jdk);

        for (int minute = 0; minute < 2; minute++) {
            after(60);
            first.report(client, Optional.empty(), DATA_DIR);
            second.report(client, Optional.empty(), DATA_DIR);
        }

        assertEquals(List.of(40.0, 40.0, 40.0, 40.0), rows.stream().map(Statistics::getSystemCPUUsage).toList(),
                "from the first row on, and the same for both");
    }

    /** On a JVM without the jdk.management module the JDK has no CPU reading. The profile still starts and reports. */
    @Test
    void aJvmWithoutTheCpuReadingStillReports() throws Exception {
        CollectorStatistics.HostCpu missing = new CollectorStatistics.HostCpu(() -> {
            throw new NoClassDefFoundError("com/sun/management/OperatingSystemMXBean");
        }, now::get, 30_000);
        CollectorStatistics noCpu = new CollectorStatistics("factry-s", metrics, now::get, now::get, missing);
        after(60);
        noCpu.report(client, Optional.empty(), DATA_DIR);

        assertEquals(1, rows.size());
        assertEquals(0.0, rows.get(0).getSystemCPUUsage());
    }

    /**
     * The wall clock can step back, after an NTP correction for one. The uptime goes by a clock
     * that only moves forward; only the row's time is the wall clock's.
     */
    @Test
    void aWallClockThatStepsBackLeavesTheUptimeAlone() {
        AtomicLong wall = new AtomicLong(START);
        AtomicLong ticks = new AtomicLong(42);
        CollectorStatistics stepping = new CollectorStatistics("factry-s", metrics, wall::get, ticks::get, cpu);
        wall.addAndGet(60_000);
        ticks.addAndGet(60_000);
        stepping.report(client, Optional.empty(), DATA_DIR);
        wall.addAndGet(-3_600_000);
        ticks.addAndGet(60_000);
        stepping.report(client, Optional.empty(), DATA_DIR);

        assertEquals(List.of(60.0, 120.0), rows.stream().map(Statistics::getCollectorUptime).toList());
        assertEquals(List.of(START + 60_000, START - 3_540_000),
                rows.stream().map(r -> Timestamps.toMillis(r.getTimestamp())).toList(), "the wall clock's time");
    }

    /** The same for the run's time budget: a wall clock that steps back during a run does not stretch it. */
    @Test
    void aWallClockThatStepsBackDuringARunKeepsItsTimeBudget() {
        AtomicLong wall = new AtomicLong(START);
        AtomicLong ticks = new AtomicLong(42);
        CollectorStatistics stepping = new CollectorStatistics("factry-s", metrics, wall::get, ticks::get, cpu);
        statisticsStatus = NO_INTERNAL_DATABASE;
        for (int i = 0; i < 20; i++) {
            wall.addAndGet(60_000);
            ticks.addAndGet(60_000);
            stepping.report(client, Optional.empty(), DATA_DIR);
        }
        statisticsStatus = Status.OK;
        // Factry takes a second per row, and meanwhile the wall clock steps back a minute each time
        onStatistics = () -> {
            wall.addAndGet(-60_000);
            ticks.addAndGet(1000);
        };
        wall.addAndGet(60_000);
        ticks.addAndGet(60_000);
        stepping.report(client, Optional.empty(), DATA_DIR);

        assertEquals(CollectorStatistics.RUN_BUDGET_MS / 1000, rows.size(), "five seconds of sending");
    }

    // --- refused writes ---

    /**
     * A write that fails because Factry is unreachable is not sent: store and forward keeps it, so
     * it shows in the backlog, and it is counted once, when Factry takes the retry.
     */
    @Test
    void aFailedWriteCountsOnlyOnceFactryTakesIt() throws Exception {
        createPointsStatus = Status.UNAVAILABLE;
        assertTrue(flush(good(1), good(2)).error().isPresent(), "store and forward keeps the refused flush");
        assertTrue(flush(good(1), good(2)).error().isPresent(), "and its retry");
        report(2, 0);

        createPointsStatus = Status.OK;
        assertEquals(StorageResult.Type.SUCCESS, flush(good(1), good(2)).type());
        report(0, 0);

        assertEquals(List.of(0L, 2L), rows.stream().map(Statistics::getCollectorPointsSent).toList());
        assertEquals(List.of(0L, 2L), rows.stream().map(Statistics::getCollectorGoodPoints).toList());
        assertEquals(List.of(0L, 0L), rows.stream().map(Statistics::getCollectorBadPoints).toList(),
                "a failed write is not a Bad point");
        assertEquals(List.of(2L, 0L), rows.stream().map(Statistics::getBufferCurrentSize).toList());
    }

    /**
     * Factry refuses a call (a measurement deleted in Factry), and the engine creates the
     * measurement again and sends the flush once more. Only the call Factry answered OK counts.
     */
    @Test
    void aCallFactryRefusesCountsNothingAndTheRetryItTakesCountsOnce() throws Exception {
        createPointsToRefuse.set(1);

        assertEquals(StorageResult.Type.SUCCESS, flush(good(1), bad(2)).type());
        report(0, 0);

        assertEquals(2, createPointsCalls.get(), "refused, then sent again");
        assertEquals(2, rows.get(0).getCollectorPointsSent());
        assertEquals(1, rows.get(0).getCollectorGoodPoints());
        assertEquals(1, rows.get(0).getCollectorBadPoints());
    }

    /**
     * A flush whose array measurement is not ready yet: its other points are sent and stored, the
     * flush is retried whole, and they are sent and counted again on every retry. Points sent is
     * what went to Factry, not the number of points Factry holds.
     */
    @Test
    void theOtherPointsOfAFlushThatWaitsForAnArrayCountEveryTimeTheyAreSent() throws Exception {
        unknownTags.add("Arr");
        for (int i = 0; i < 5; i++) {
            assertTrue(flush(good(1), point("Arr[0]", 1.0, QualityCode.Good, 1)).error().isPresent(),
                    "the array's measurement cannot be created, so store and forward retries the flush");
        }
        report(2, 0);

        assertEquals(5, rows.get(0).getCollectorPointsSent(), "one point in Factry, sent five times");
    }

    /** Factry's own collector counts every status but Good as bad (seen: Bad and Uncertain). */
    @Test
    void anUncertainPointCountsAsBad() throws Exception {
        flush(good(1), point("Flow", 2.0, QualityCode.Uncertain, 2));
        report(0, 0);

        assertEquals(1, rows.get(0).getCollectorGoodPoints());
        assertEquals(1, rows.get(0).getCollectorBadPoints());
    }

    // --- Factry does not take the statistics ---

    /**
     * No internal database (UNKNOWN), a Factry without the call (UNIMPLEMENTED), or Factry down
     * (UNAVAILABLE): writes and the client's connected flag stay as they are, and the log gets one
     * line.
     */
    @ParameterizedTest
    @ValueSource(strings = {"UNKNOWN", "UNIMPLEMENTED", "UNAVAILABLE", "PERMISSION_DENIED"})
    void aFactryThatDoesNotTakeStatisticsChangesNothingElse(String code) throws Exception {
        statisticsStatus = code.equals("UNKNOWN") ? NO_INTERNAL_DATABASE : Status.Code.valueOf(code).toStatus();

        List<ILoggingEvent> logged;
        try (LogCapture log = new LogCapture(Logger.ROOT_LOGGER_NAME, Level.INFO)) {
            for (int i = 0; i < 5; i++) {
                assertEquals(StorageResult.Type.SUCCESS, flush(good(i)).type(), "writes go on");
                after(60);
                report(0, 0);
            }
            logged = log.events();
        }

        assertEquals(5, statisticsCalls.get(), "one try per interval");
        assertTrue(client.isConnected(), "the quarantine retry waits while this flag is off");
        List<ILoggingEvent> warnings = logged.stream().filter(e -> e.getLevel().isGreaterOrEqual(Level.WARN)).toList();
        assertEquals(1, warnings.size(), "said once: " + logged);
        assertEquals(Level.WARN, warnings.get(0).getLevel());
        String line = warnings.get(0).getFormattedMessage();
        assertTrue(line.startsWith("Historian 'factry-s': Factry did not take the collector statistics (" + code), line);
        assertTrue(line.contains("Collecting data is not affected"), line);
        if (code.equals("UNKNOWN")) {
            assertTrue(line.contains("no database client found for internal database"), line);
        }
    }

    /** A Factry that never answers CreateStatistics: the call gives up at its deadline (1 s in tests). */
    @Test
    void aCallThatNeverAnswersEndsAtItsDeadlineAndChangesNothingElse() throws Exception {
        statisticsHang = true;
        flush(good(1));

        assertTimeoutPreemptively(java.time.Duration.ofSeconds(5), () -> report(0, 0));

        assertEquals(1, statisticsCalls.get());
        assertTrue(client.isConnected(), "a statistics timeout is not an outage: the quarantine retry reads this flag");
        assertEquals(StorageResult.Type.SUCCESS, flush(good(2)).type());
    }

    /**
     * Rows Factry did not take are sent later, each with its own time and counts: nothing is
     * counted twice and nothing is lost. The log says once that Factry takes them again.
     */
    @Test
    void rowsFactryDidNotTakeAreSentLaterWithTheirOwnTimeAndCounts() throws Exception {
        flush(good(1), good(2));
        after(60);
        report(0, 0);

        statisticsStatus = NO_INTERNAL_DATABASE;
        flush(good(3), bad(4), good(5));
        after(60);
        report(4, 0);
        flush(good(6));
        after(60);
        report(9, 1);
        assertEquals(1, rows.size(), "Factry took the first row only");

        statisticsStatus = Status.OK;
        flush(good(7), good(8), good(9), good(10));
        after(60);
        List<ILoggingEvent> logged;
        try (LogCapture log = new LogCapture(Logger.ROOT_LOGGER_NAME, Level.INFO)) {
            report(0, 0);
            after(60);
            report(0, 0);
            logged = log.events();
        }

        assertEquals(List.of(2L, 3L, 1L, 4L, 0L), rows.stream().map(Statistics::getCollectorPointsSent).toList());
        assertEquals(List.of(0L, 1L, 0L, 0L, 0L), rows.stream().map(Statistics::getCollectorBadPoints).toList());
        assertEquals(List.of(0L, 4L, 10L, 0L, 0L), rows.stream().map(Statistics::getBufferCurrentSize).toList(),
                "the backlog as it was when the row was made");
        assertEquals(List.of(60L, 120L, 180L, 240L, 300L),
                rows.stream().map(r -> (Timestamps.toMillis(r.getTimestamp()) - START) / 1000).toList());
        assertEquals(10, rows.stream().mapToLong(Statistics::getCollectorPointsSent).sum(), "every point once");
        assertEquals(1, logged.stream().filter(e -> e.getFormattedMessage()
                .equals("Historian 'factry-s': Factry takes the collector statistics again")).count(), logged.toString());
    }

    /** A failed row is retried first, so rows reach Factry in time order. */
    @Test
    void aRowIsNotSentBeforeAnOlderOneThatFailed() throws Exception {
        statisticsStatus = NO_INTERNAL_DATABASE;
        for (int i = 0; i < 3; i++) {
            after(60);
            report(0, 0);
        }
        statisticsStatus = Status.OK;
        after(60);
        report(0, 0);

        assertEquals(List.of(60L, 60L, 60L, 60L, 120L, 180L, 240L),
                tried.stream().map(r -> (Timestamps.toMillis(r.getTimestamp()) - START) / 1000).toList(),
                "each run tries the oldest row first and stops at a failure");
        assertEquals(4, rows.size());
    }

    /** Factry never takes them: the last 1440 rows are kept, a day at the default interval. The oldest go. */
    @Test
    void keepsTheLastRowsWhileFactryTakesNone() throws Exception {
        statisticsStatus = NO_INTERNAL_DATABASE;
        flush(good(1));
        for (int i = 0; i < CollectorStatistics.MAX_ROWS + 10; i++) {
            after(60);
            report(0, 0);
        }

        statisticsStatus = Status.OK;
        after(60);
        report(0, 0);

        assertEquals(CollectorStatistics.MAX_ROWS, rows.size());
        assertEquals(START + 12 * 60_000, Timestamps.toMillis(rows.get(0).getTimestamp()),
                "the 11 oldest rows went: 10 over the limit, and one for the row made when Factry came back");
        assertEquals(now.get(), Timestamps.toMillis(rows.get(rows.size() - 1).getTimestamp()), "caught up");
        for (int i = 1; i < rows.size(); i++) {
            assertTrue(Timestamps.compare(rows.get(i - 1).getTimestamp(), rows.get(i).getTimestamp()) <= 0,
                    "in time order");
        }
    }

    /**
     * Catching up over a slow link: a run stops after its time budget and the next run goes on, so
     * one run never sends for minutes. Here Factry takes a second per row.
     */
    @Test
    void aRunStopsSendingAfterItsTimeBudget() throws Exception {
        statisticsStatus = NO_INTERNAL_DATABASE;
        for (int i = 0; i < 20; i++) {
            after(60);
            report(0, 0);
        }
        statisticsStatus = Status.OK;
        onStatistics = () -> now.addAndGet(1000);

        after(60);
        report(0, 0);
        assertEquals(CollectorStatistics.RUN_BUDGET_MS / 1000, rows.size(), "five seconds of sending");

        after(60);
        report(0, 0);
        assertEquals(2 * CollectorStatistics.RUN_BUDGET_MS / 1000, rows.size(), "the next run goes on");
        assertEquals(START + 60_000, Timestamps.toMillis(rows.get(0).getTimestamp()), "oldest first");
    }

    /**
     * The client writes as another collector after a save: the rows that wait and the counts so far
     * were the old collector's, so they are dropped, not sent as the new one's.
     */
    @Test
    void rowsAndCountsOfAnotherCollectorAreDropped() throws Exception {
        statisticsStatus = NO_INTERNAL_DATABASE;
        flush(good(1), good(2));
        after(60);
        report(0, 0);
        flush(good(3));

        writeAs("another-collector-uuid");
        statisticsStatus = Status.OK;
        after(60);
        report(0, 0);
        flush(good(4));
        after(60);
        report(0, 0);

        assertEquals(List.of(0L, 1L), rows.stream().map(Statistics::getCollectorPointsSent).toList());
        assertEquals(List.of("another-collector-uuid", "another-collector-uuid"), rowCollectors);
    }

    /**
     * A save to another collector and one back before the next run: the client writes as the
     * first collector again, but the rows that wait and the counts of the interval are dropped as
     * for any change. Some of those points went to the other collector.
     */
    @Test
    void aChangeOfCollectorUndoneBeforeTheNextRunStillDropsTheRowsAndCounts() throws Exception {
        statisticsStatus = NO_INTERNAL_DATABASE;
        flush(good(1), good(2));
        after(60);
        report(0, 0);
        flush(good(3));

        writeAs("another-collector-uuid");
        flush(good(4));
        writeAs("collector-uuid");
        statisticsStatus = Status.OK;
        after(60);
        report(0, 0);

        assertEquals(List.of(0L), rows.stream().map(Statistics::getCollectorPointsSent).toList(),
                "neither the row that waited nor the points of the interval, the other collector's among them");
        assertEquals(List.of("collector-uuid"), rowCollectors);
    }

    /** Another collector's first refusal is said at WARN, also when the old collector's was. */
    @Test
    void anotherCollectorsFirstRefusalIsAWarning() throws Exception {
        statisticsStatus = NO_INTERNAL_DATABASE;
        List<ILoggingEvent> logged;
        try (LogCapture log = new LogCapture(CollectorStatistics.class.getName(), Level.INFO)) {
            after(60);
            report(0, 0);
            writeAs("another-collector-uuid");
            after(60);
            report(0, 0);
            logged = log.events();
        }

        assertEquals(List.of(Level.WARN, Level.WARN), logged.stream().map(ILoggingEvent::getLevel).toList(),
                logged.toString());
    }

    /** "Factry takes the collector statistics again" only follows a refusal by the same collector. */
    @Test
    void anotherCollectorsRowsTakenAfterTheOldOnesWereRefusedAreNotTakenAgain() throws Exception {
        statisticsStatus = NO_INTERNAL_DATABASE;
        after(60);
        report(0, 0);
        writeAs("another-collector-uuid");
        statisticsStatus = Status.OK;
        List<ILoggingEvent> logged;
        try (LogCapture log = new LogCapture(CollectorStatistics.class.getName(), Level.INFO)) {
            after(60);
            report(0, 0);
            logged = log.events();
        }

        assertEquals(1, rows.size());
        assertTrue(logged.isEmpty(), logged.toString());
    }

    // --- the profile ---

    /**
     * The profile as Ignition starts it: every interval a row arrives, with the points its own
     * storage engine sent and the backlog of its own store and forward engine.
     */
    @Test
    void theProfileReportsEveryInterval() throws Exception {
        provider = new FactryHistoryProvider(profileContext(), "factry-s", settingsFor(server.getPort()));
        // Before startup this is the profile's own engine, which store and forward calls
        StorageEngine own = provider.getStorageEngine().orElseThrow();
        provider.statisticsIntervalMs = 200;
        provider.startup();

        own.storeAtomic(List.of(good(1), good(2), bad(3))).toCompletableFuture().get(30, TimeUnit.SECONDS);
        // The row with the points, not just any three rows: rows also arrive while the write runs
        waitFor(() -> rows.stream().mapToLong(Statistics::getCollectorPointsSent).sum() == 3);
        waitFor(() -> rows.size() >= 3);

        assertEquals(3, rows.stream().mapToLong(Statistics::getCollectorPointsSent).sum());
        assertEquals(2, rows.stream().mapToLong(Statistics::getCollectorGoodPoints).sum());
        assertEquals(1, rows.stream().mapToLong(Statistics::getCollectorBadPoints).sum());
        assertTrue(rows.stream().allMatch(r -> r.getBufferCurrentSize() == 12), "11 pending and 1 quarantined");
        assertTrue(rows.stream().allMatch(r -> r.getSystemFreeDiskSpace() > 0), "of the gateway's data directory");
        assertTrue(rows.get(2).getCollectorUptime() > rows.get(0).getCollectorUptime());
        assertEquals(ProfileStatus.State.Good, provider.getStatus().getState());
    }

    /** The same profile on a Factry without an internal database keeps running and keeps storing. */
    @Test
    void theProfileKeepsCollectingWhenFactryRefusesStatistics() throws Exception {
        statisticsStatus = NO_INTERNAL_DATABASE;
        provider = new FactryHistoryProvider(profileContext(), "factry-s", settingsFor(server.getPort()));
        StorageEngine own = provider.getStorageEngine().orElseThrow();
        provider.statisticsIntervalMs = 100;
        List<ILoggingEvent> logged;
        try (LogCapture log = new LogCapture(CollectorStatistics.class.getName(), Level.INFO)) {
            provider.startup();
            waitFor(() -> statisticsCalls.get() >= 4);
            logged = log.events();
        }

        assertEquals(1, logged.size(), "said once in four tries: " + logged);
        assertEquals(ProfileStatus.State.Good, provider.getStatus().getState());
        assertEquals(StorageResult.Type.SUCCESS,
                own.storeAtomic(List.of(good(1))).toCompletableFuture().get(30, TimeUnit.SECONDS).type());
    }

    /**
     * Rows that wait belong to the collector they were counted for. A save for the same collector
     * keeps them; a save with another collector's token drops them, so they are not sent as the
     * new collector's.
     */
    @Test
    void aSaveForAnotherCollectorDropsTheRowsThatWait() throws Exception {
        statisticsStatus = NO_INTERNAL_DATABASE;
        provider = new FactryHistoryProvider(profileContext(), "factry-s", settingsFor(server.getPort()));
        StorageEngine own = provider.getStorageEngine().orElseThrow();
        provider.statisticsIntervalMs = 100;
        provider.startup();
        own.storeAtomic(List.of(good(1), good(2))).toCompletableFuture().get(30, TimeUnit.SECONDS);
        waitForRefusedRows(2);

        FactryHistorianSettings sameCollector = settingsFor(server.getPort());
        sameCollector.setDelimiter("/");
        assertTrue(provider.handleSettingsChange(sameCollector));
        statisticsStatus = Status.OK;
        waitFor(() -> !rows.isEmpty());
        waitFor(() -> rows.stream().mapToLong(Statistics::getCollectorPointsSent).sum() == 2);

        statisticsStatus = NO_INTERNAL_DATABASE;
        own.storeAtomic(List.of(good(3), good(4), good(5))).toCompletableFuture().get(30, TimeUnit.SECONDS);
        waitForRefusedRows(2);
        assertTrue(provider.handleSettingsChange(settingsFor(server.getPort(), "another-collector-uuid")));
        statisticsStatus = Status.OK;
        int before = rows.size();
        waitFor(() -> rows.size() >= before + 3);

        assertEquals(2, rows.stream().mapToLong(Statistics::getCollectorPointsSent).sum(),
                "the three points counted for the old collector are not reported as the new one's");
    }

    /**
     * A save with another collector's token while a run is sending the rows that wait: none of the
     * old collector's rows may go out with the new collector's header, and the save does not wait
     * for the run.
     */
    @Test
    void aSaveDuringARunSendsNoRowAsTheOtherCollector() throws Exception {
        statisticsStatus = NO_INTERNAL_DATABASE;
        provider = new FactryHistoryProvider(profileContext(), "factry-s", settingsFor(server.getPort()));
        provider.statisticsIntervalMs = 20;
        provider.startup();
        waitFor(() -> statisticsCalls.get() >= 30);
        int waiting = statisticsCalls.get();

        // Factry takes them now, slowly: the run that sends the rows that wait takes seconds
        statisticsDelayMs = 100;
        statisticsStatus = Status.OK;
        waitFor(() -> rows.size() >= 3);
        long savedAt = System.currentTimeMillis();
        assertTrue(provider.handleSettingsChange(settingsFor(server.getPort(), "another-collector-uuid")));
        int takenWhenSaved = rows.size();
        statisticsDelayMs = 0;
        waitFor(() -> rowCollectors.stream().filter("another-collector-uuid"::equals).count() >= 3);

        assertTrue(takenWhenSaved < waiting, "the save waited for the run: " + takenWhenSaved + " of " + waiting);
        for (int i = 0; i < rows.size(); i++) {
            boolean madeBeforeTheSave = Timestamps.toMillis(rows.get(i).getTimestamp()) < savedAt;
            assertFalse(madeBeforeTheSave && rowCollectors.get(i).equals("another-collector-uuid"),
                    "row " + i + " of the old collector arrived as the new one's");
        }
    }

    /** A profile that shuts down while a row is on its way must not log that Factry refused it. */
    @Test
    void aCallCutOffByShutdownIsNotLoggedAsARefusal() throws Exception {
        List<ILoggingEvent> logged;
        Thread.currentThread().interrupt(); // what shutdownNow() does to the reporting thread
        try (LogCapture log = new LogCapture(CollectorStatistics.class.getName(), Level.DEBUG)) {
            report(0, 0);
            logged = log.events();
        } finally {
            Thread.interrupted();
        }

        assertTrue(logged.isEmpty(), logged.toString());
    }

    /** The same once the profile has said it stops, whatever the call fails with. */
    @Test
    void nothingIsLoggedOnceTheProfileStops() throws Exception {
        statisticsStatus = Status.UNAVAILABLE;
        statistics.shutdown();
        List<ILoggingEvent> logged;
        try (LogCapture log = new LogCapture(CollectorStatistics.class.getName(), Level.DEBUG)) {
            report(0, 0);
            logged = log.events();
        }

        assertTrue(logged.isEmpty(), logged.toString());
    }

    /** The profile itself: it shuts down while Factry sits on a row, and the log has no refusal for it. */
    @Test
    void theProfileShutsDownWhileARowIsOnItsWayWithoutLoggingARefusal() throws Exception {
        statisticsHang = true;
        provider = new FactryHistoryProvider(profileContext(), "factry-s", settingsFor(server.getPort()));
        provider.statisticsIntervalMs = 20;
        provider.startup();
        waitFor(() -> statisticsCalls.get() >= 1);

        List<ILoggingEvent> logged;
        try (LogCapture log = new LogCapture(CollectorStatistics.class.getName(), Level.DEBUG)) {
            provider.shutdown();
            provider = null;
            // Shutdown does not wait for the statistics thread, and a wrong line would come from there
            assertFalse(backlogReaders.isEmpty());
            for (Thread statisticsThread : backlogReaders) {
                statisticsThread.join(10_000);
                assertFalse(statisticsThread.isAlive(), "the statistics thread ends");
            }
            logged = log.events();
        }

        assertTrue(logged.stream().noneMatch(e -> e.getFormattedMessage().contains("CANCELLED")
                || e.getFormattedMessage().contains("interrupted")), logged.toString());
    }

    /**
     * Statistics have a thread of their own. On the profile's scheduler a Factry that sits on a
     * row would hold up the connection check, which is what resumes store and forward.
     */
    @Test
    void theProfileReportsOnItsOwnThread() throws Exception {
        provider = new FactryHistoryProvider(profileContext(), "factry-s", settingsFor(server.getPort()));
        provider.statisticsIntervalMs = 20;
        provider.startup();
        waitFor(() -> !rows.isEmpty());

        assertEquals(java.util.Set.of("factry-historian-statistics"), backlogReadBy);
    }

    /** A gateway that cannot say what store and forward holds costs a row, not the reporting or the counts. */
    @Test
    void theProfileGoesOnReportingAfterTheBacklogCouldNotBeRead() throws Exception {
        provider = new FactryHistoryProvider(profileContext(), "factry-s", settingsFor(server.getPort()));
        StorageEngine own = provider.getStorageEngine().orElseThrow();
        provider.statisticsIntervalMs = 20;
        provider.startup();
        waitFor(() -> !rows.isEmpty());

        engineInformationFails = true;
        int reads = backlogReads.get();
        waitFor(() -> backlogReads.get() >= reads + 1);
        own.storeAtomic(List.of(good(1), good(2))).toCompletableFuture().get(30, TimeUnit.SECONDS);
        waitFor(() -> backlogReads.get() >= reads + 4);
        assertEquals(0, rows.stream().mapToLong(Statistics::getCollectorPointsSent).sum(), "no row meanwhile");

        engineInformationFails = false;
        waitFor(() -> rows.stream().mapToLong(Statistics::getCollectorPointsSent).sum() == 2);
    }

    /** A renamed profile logs under its new name. */
    @Test
    void aRenamedProfileLogsUnderItsNewName() throws Exception {
        provider = new FactryHistoryProvider(profileContext(), "factry-s", settingsFor(server.getPort()));
        provider.statisticsIntervalMs = 20;
        provider.startup();
        waitFor(() -> !rows.isEmpty());

        assertTrue(provider.handleNameChange("factry-t"));
        try (LogCapture log = new LogCapture(CollectorStatistics.class.getName(), Level.WARN)) {
            statisticsStatus = NO_INTERNAL_DATABASE;
            waitFor(() -> !log.events().isEmpty());

            assertTrue(log.events().get(0).getFormattedMessage().startsWith("Historian 'factry-t': Factry did not"),
                    log.text());
        }
    }

    /** statistics.interval.seconds=0: the profile starts, runs and reports nothing. */
    @Test
    void anIntervalOfZeroSwitchesReportingOff() throws Exception {
        provider = new FactryHistoryProvider(profileContext(), "factry-s", settingsFor(server.getPort()));
        provider.statisticsIntervalMs = 0;
        provider.startup();
        waitFor(() -> !healthSent.isEmpty()); // the scheduler runs

        assertEquals(0, statisticsCalls.get());
        assertEquals(0, backlogReads.get());
        assertEquals(ProfileStatus.State.Good, provider.getStatus().getState());
    }

    /** What the property may hold: 0 or less is off, and a row every few seconds is not on offer. */
    @Test
    void theIntervalIsOffOrAtLeastTenSeconds() {
        assertEquals(0, ModuleProperties.statisticsIntervalSeconds(0));
        assertEquals(0, ModuleProperties.statisticsIntervalSeconds(-5));
        assertEquals(10, ModuleProperties.statisticsIntervalSeconds(1));
        assertEquals(10, ModuleProperties.statisticsIntervalSeconds(9));
        assertEquals(30, ModuleProperties.statisticsIntervalSeconds(30));
    }

    /**
     * The module ships factry-historian.properties from src/main/resources. Tests read a copy in
     * src/test/resources without this key, so ModuleProperties gives the code default there.
     * Both must be a minute, as Factry's own collectors report.
     */
    @Test
    void aMinuteAsBundledAndAsTheCodeDefault() throws Exception {
        java.util.Properties bundled = new java.util.Properties();
        try (java.io.InputStream in = new java.io.FileInputStream("src/main/resources/factry-historian.properties")) {
            bundled.load(in);
        }

        assertEquals("60", bundled.getProperty("statistics.interval.seconds"), "in the module's file");
        assertEquals(60, ModuleProperties.getStatisticsIntervalSeconds(), "the code default");
    }

    /** Waits until Factry refused {@code n} more rows, so the points written before are in a row that waits. */
    private void waitForRefusedRows(int n) throws InterruptedException {
        int from = statisticsCalls.get();
        waitFor(() -> statisticsCalls.get() >= from + n);
    }

    // --- helpers ---

    private void report(int pending, int quarantined) {
        statistics.report(client, Optional.of(engineInformation("factry-s", pending, quarantined)), DATA_DIR);
    }

    /** What a settings save does when it gives the client another collector's token. */
    private void writeAs(String collector) {
        client.reconfigure(InetAddress.getLoopbackAddress().getHostAddress(), server.getPort(),
                collector, "token", false, false, null);
    }

    private void after(long seconds) {
        now.addAndGet(seconds * 1000);
    }

    private StorageResult<AtomicPoint<?>> flush(AtomicPoint<?>... points) throws Exception {
        return engine.storeAtomic(List.of(points)).toCompletableFuture().get(30, TimeUnit.SECONDS);
    }

    /** A point of one tag, {@code n} ms after the start, so every point has its own time. */
    private static AtomicPoint<?> good(int n) {
        return point("Flow", (double) n, QualityCode.Good, n);
    }

    private static AtomicPoint<?> bad(int n) {
        return point("Flow", (double) n, QualityCode.Bad, n);
    }

    private static AtomicPoint<?> point(String tag, Object value, QualityCode quality, int n) {
        return DataPointFactory.createAtomicPoint(value, quality, Instant.ofEpochMilli(START + n),
                QualifiedPath.newBuilder().setProvider("default").setTag("Pump1/" + tag).build());
    }

    private static void waitFor(java.util.function.BooleanSupplier condition) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 10_000;
        while (!condition.getAsBoolean()) {
            assertTrue(System.currentTimeMillis() < deadline, "timed out waiting");
            Thread.sleep(20);
        }
    }

    private static EngineInformation engineInformation(String name, int pending, int quarantined) {
        return EngineInformation.newBuilder().engineId(name).engineStatus(EngineStatus.fullyOperationStatus())
                .storeMetric(new Meter()).forwardMetric(new Meter())
                .totalPending(pending).totalQuarantined(quarantined).build();
    }

    private static GatewayContext gatewayContext() {
        MetricRegistry registry = new MetricRegistry();
        return (GatewayContext) Proxy.newProxyInstance(GatewayContext.class.getClassLoader(),
                new Class<?>[]{GatewayContext.class}, (proxy, method, args) -> {
                    if (method.getName().equals("getMetricRegistry")) {
                        return registry;
                    }
                    throw new UnsupportedOperationException(method.getName());
                });
    }

    /** A gateway whose store and forward engine for the profile holds 11 pending and 1 quarantined records. */
    private GatewayContext profileContext() {
        MetricRegistry registry = new MetricRegistry();
        List<Resource> engines = new ArrayList<>();
        StoreAndForwardManager storeAndForward = (StoreAndForwardManager) Proxy.newProxyInstance(
                StoreAndForwardManager.class.getClassLoader(), new Class<?>[]{StoreAndForwardManager.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "getEngineInformation" -> {
                        // With true the profile looks for its engine at startup; with false it reads the backlog
                        if (Boolean.FALSE.equals(args[1])) {
                            backlogReads.incrementAndGet();
                            backlogReadBy.add(Thread.currentThread().getName());
                            backlogReaders.add(Thread.currentThread());
                            if (engineInformationFails) {
                                throw new IllegalStateException("store and forward is not there");
                            }
                        }
                        yield Optional.of(engineInformation((String) args[0], 11, 1));
                    }
                    case "registerSink", "unregisterSink" -> null;
                    case "getQuarantineInterface" -> Optional.empty();
                    default -> throw new UnsupportedOperationException(method.getName());
                });
        ConfigurationManager configuration = (ConfigurationManager) Proxy.newProxyInstance(
                ConfigurationManager.class.getClassLoader(), new Class<?>[]{ConfigurationManager.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "getResources" -> new ArrayList<>(engines);
                    case "push" -> {
                        for (Object o : (List<?>) args[0]) {
                            engines.add(ChangeOperation.getResourceFromChange((ChangeOperation) o));
                        }
                        yield CompletableFuture.completedFuture(null);
                    }
                    default -> throw new UnsupportedOperationException(method.getName());
                });
        SystemManager system = (SystemManager) Proxy.newProxyInstance(SystemManager.class.getClassLoader(),
                new Class<?>[]{SystemManager.class}, (proxy, method, args) -> switch (method.getName()) {
                    case "getDataDir" -> DATA_DIR;
                    default -> throw new UnsupportedOperationException(method.getName());
                });
        return (GatewayContext) Proxy.newProxyInstance(GatewayContext.class.getClassLoader(),
                new Class<?>[]{GatewayContext.class}, (proxy, method, args) -> switch (method.getName()) {
                    case "getMetricRegistry" -> registry;
                    case "getSystemManager" -> system;
                    case "getStoreAndForwardManager" -> storeAndForward;
                    case "getConfigurationManager" -> configuration;
                    case "hashCode" -> System.identityHashCode(proxy);
                    case "equals" -> proxy == args[0];
                    default -> throw new UnsupportedOperationException(method.getName());
                });
    }

    /** A profile for the in-test Factry, which speaks plain text. */
    private static FactryHistorianSettings settingsFor(int port) {
        return settingsFor(port, "collector-uuid");
    }

    private static FactryHistorianSettings settingsFor(int port, String collector) {
        String payload = "{\"uuid\":\"" + collector + "\",\"name\":\"Ignition\","
                + "\"aud\":\"http://127.0.0.1\",\"grpc-port\":\"" + port + "\"}";
        FactryHistorianSettings settings = new FactryHistorianSettings();
        settings.setToken("e30." + Base64.getUrlEncoder().withoutPadding()
                .encodeToString(payload.getBytes(StandardCharsets.UTF_8)) + ".sig");
        settings.setUseTls(false);
        return settings;
    }
}
