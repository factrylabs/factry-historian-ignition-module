package io.factry.historian.gateway;

import com.google.protobuf.util.Timestamps;
import com.inductiveautomation.ignition.gateway.storeforward.engine.EngineInformation;
import io.factry.historian.proto.Statistics;
import io.grpc.Status;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.lang.management.ManagementFactory;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Optional;
import java.util.function.DoubleSupplier;
import java.util.function.LongSupplier;

/**
 * The collector statistics Factry keeps in its internal database (measurement "statistics"),
 * reported with CreateStatistics as Factry's own collectors do (checked against its OPC UA
 * collector 2.6.0 on Factry v8.2.3): one row a minute, holding that minute's counts, not running
 * totals.
 * <p>
 * Points sent are the points in the CreatePoints calls Factry answered OK; good and bad split
 * them by status, Good against every other one. It is traffic, not the number of points Factry
 * holds: when store and forward sends a flush again of which Factry already took a part, that
 * part counts again.
 * <p>
 * A row Factry does not take (unreachable, no internal database, an older Factry) waits here and
 * is sent later with its own time, as Factry's collectors do, so the counts and the backlog during
 * an outage are not lost. The waiting rows and the counts belong to one collector: once the client
 * writes as another one they are dropped, never sent as the other collector's. They are lost too
 * when the profile stops.
 * <p>
 * Nothing here changes the writes, the profile status or the client's connected flag. It only
 * reads counters, on its own thread, so a Factry that is slow to take statistics holds up no
 * scheduled task. Like every call, a statistics call holds the client's channel read lock until
 * Factry answers, so a settings save that comes meanwhile waits for it, up to the client's grace
 * period.
 * <p>
 * Factry stores every field of a row, a field left unset as 0. So the row has what Java reads the
 * way Factry's collectors report it: free and total space of the data directory's drive, and the
 * recent CPU usage. The memory fields and system uptime stay unset: Java has no reading for them
 * that means the same on every system.
 */
final class CollectorStatistics {
    private static final Logger logger = LoggerFactory.getLogger(CollectorStatistics.class);

    /** The rows kept while Factry does not take them, a day's worth at one a minute. Then the oldest go. */
    static final int MAX_ROWS = 1440;
    /**
     * A run starts no new call after this long, and goes on at the next one. A call can also wait
     * for the client's channel lock while a settings save holds it: up to the grace period plus
     * the wait for the old channel to close.
     */
    static final long RUN_BUDGET_MS = 5_000;

    private final HistorianMetrics metrics;
    private final LongSupplier clock;
    private final LongSupplier ticks;
    private final HostCpu cpu;
    private final long startedAt;
    private volatile String prefix;
    private volatile boolean stopped;

    private final Deque<Statistics> rows = new ArrayDeque<>();
    /**
     * The collector the waiting rows and the counts are for, as the client's
     * {@link FactryGrpcClient#getCollectorGeneration() generation}: 0 is the one it was made with.
     */
    private long collector;
    /** The counters at the last row, to take each interval's share of them. */
    private long goodBefore;
    private long notGoodBefore;
    /** Whether Factry's refusal was logged; it is said once, and once more when it ends. */
    private boolean refused;

    /** Milliseconds that only move forward, for spans of time. The wall clock can step back (NTP). */
    static final LongSupplier MONOTONIC_MS = () -> System.nanoTime() / 1_000_000;

    CollectorStatistics(String historianName, HistorianMetrics metrics) {
        this(historianName, metrics, System::currentTimeMillis, MONOTONIC_MS, HostCpu.SHARED);
    }

    /**
     * @param clock the wall clock, for the row's time
     * @param ticks a clock that only moves forward, for the uptime and the run's time budget
     */
    CollectorStatistics(String historianName, HistorianMetrics metrics, LongSupplier clock, LongSupplier ticks,
                        HostCpu cpu) {
        rename(historianName);
        this.metrics = metrics;
        this.clock = clock;
        this.ticks = ticks;
        this.cpu = cpu;
        this.startedAt = ticks.getAsLong();
        // The JDK's first reading is 0. Take it now, so the first row has a real one.
        cpu.percent();
    }

    /**
     * Recent CPU usage in percent. The JDK measures it since the previous call by anyone in the
     * JVM, so two profiles each asking for their own row would get the load since the other's
     * call, a moment ago. One reading is shared instead and kept for half an interval. Another
     * reader in the gateway resets the JDK's baseline too, so a reading can cover less. Under a
     * container CPU limit the JDK reports the container's usage of that limit, not the host's.
     */
    static final class HostCpu {
        static final HostCpu SHARED = new HostCpu(HostCpu::jvmLoad, MONOTONIC_MS,
                ModuleProperties.getStatisticsIntervalSeconds() * 500);

        private final DoubleSupplier load;
        private final LongSupplier clock;
        private final long keepMs;
        private double percent;
        private Long readAt;

        /** @param load the load since its previous call, from 0 to 1 */
        HostCpu(DoubleSupplier load, LongSupplier clock, long keepMs) {
            this.load = load;
            this.clock = clock;
            this.keepMs = keepMs;
        }

        synchronized double percent() {
            long now = clock.getAsLong();
            if (readAt == null || now - readAt >= keepMs) {
                double read;
                try {
                    read = load.getAsDouble();
                } catch (LinkageError | RuntimeException e) {
                    // A JVM without the jdk.management module has no com.sun.management. The profile must still start.
                    read = -1;
                }
                // Negative or NaN when the JVM cannot tell. Factry drops a row that holds a NaN.
                percent = read >= 0 ? read * 100 : 0;
                readAt = now;
            }
            return percent;
        }

        private static double jvmLoad() {
            return ManagementFactory.getOperatingSystemMXBean() instanceof com.sun.management.OperatingSystemMXBean os
                    ? os.getCpuLoad() : -1;
        }
    }

    /** The profile was renamed; Ignition keeps this instance. */
    void rename(String historianName) {
        prefix = "Historian '" + historianName + "': ";
    }

    /** The profile stops: a call it cuts off is not a refusal by Factry, so nothing is logged from here on. */
    void shutdown() {
        stopped = true;
    }

    /**
     * Adds the row of the interval that ends now and sends the rows Factry has not taken yet,
     * oldest first. It starts no new call once one failed or the run has taken {@link #RUN_BUDGET_MS}.
     *
     * @param engine  the profile's store and forward engine, for the backlog
     * @param dataDir the gateway's data directory, where store and forward keeps its disk cache
     */
    synchronized void report(FactryGrpcClient grpcClient, Optional<EngineInformation> engine, File dataDir) {
        long now = clock.getAsLong();
        long runStart = ticks.getAsLong();
        long current = grpcClient.getCollectorGeneration();
        if (current != collector) {
            startOver();
            collector = current;
        }

        long good = metrics.getSentGoodPointCount();
        long notGood = metrics.getSentNotGoodPointCount();
        rows.add(Statistics.newBuilder()
                .setTimestamp(Timestamps.fromMillis(now))
                .setCollectorUptime((runStart - startedAt) / 1000.0)
                .setCollectorPointsSent(good - goodBefore + notGood - notGoodBefore)
                .setCollectorGoodPoints(good - goodBefore)
                .setCollectorBadPoints(notGood - notGoodBefore)
                // Quarantined records count too: the module moves them back to pending every 30 s.
                .setBufferCurrentSize(engine.map(e -> (long) e.totalPending() + e.totalQuarantined()).orElse(0L))
                .setSystemFreeDiskSpace(dataDir.getUsableSpace())
                // Factry v8.2.3 does not store it for a collector. One that does must not show 0 next to the free space.
                .setSystemTotalDiskSpace(dataDir.getTotalSpace())
                .setSystemCPUUsage(cpu.percent())
                .build());
        goodBefore = good;
        notGoodBefore = notGood;
        if (rows.size() > MAX_ROWS) {
            rows.remove();
        }

        try {
            int sent = 0;
            while (!rows.isEmpty() && !stopped && ticks.getAsLong() - runStart < RUN_BUDGET_MS) {
                if (!grpcClient.createStatistics(collector, rows.peek())) {
                    // A save changed the collector during this run. The next run sorts it out.
                    return;
                }
                rows.remove();
                sent++;
            }
            if (refused && sent > 0) {
                refused = false;
                logger.info(prefix + "Factry takes the collector statistics again");
            }
        } catch (Exception e) {
            if (stopped || Thread.currentThread().isInterrupted()) {
                return;
            }
            String line = prefix + "Factry did not take the collector statistics ("
                    + describe(Status.fromThrowable(e)) + "). Collecting data is not affected.";
            if (refused) {
                logger.debug(line);
            } else {
                refused = true;
                logger.warn(line + " The module keeps the last " + MAX_ROWS + " rows and sends them once Factry"
                        + " takes them. Until then this is logged at debug level.");
            }
        }
    }

    private static String describe(Status status) {
        return status.getDescription() == null ? status.getCode().toString()
                : status.getCode() + ": " + status.getDescription();
    }

    /** The client writes as another collector now: what waits and what was counted is the old one's. */
    private void startOver() {
        rows.clear();
        goodBefore = metrics.getSentGoodPointCount();
        notGoodBefore = metrics.getSentNotGoodPointCount();
        // Another collector: warn at its first refusal, and say no "again" when Factry takes its first row
        refused = false;
    }
}
