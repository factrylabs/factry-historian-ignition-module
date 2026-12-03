package io.factry.historian.gateway;

import java.util.function.LongSupplier;

/**
 * Lets a log line that comes back with every store and forward retry through at most once per
 * interval, so a batch that keeps failing does not fill the gateway log. Thread-safe.
 */
final class LogThrottle {
    private final long intervalMs;
    private final LongSupplier clock;
    private boolean passedBefore;
    private long nextPassAt;
    private long leftOut;

    LogThrottle(long intervalMs) {
        this(intervalMs, System::currentTimeMillis);
    }

    /** For tests, which move the clock themselves. */
    LogThrottle(long intervalMs, LongSupplier clock) {
        this.intervalMs = intervalMs;
        this.clock = clock;
    }

    /**
     * Whether to log the line now: -1 to leave it out, else how many lines were left out since
     * the last one that went through.
     */
    synchronized long pass() {
        long now = clock.getAsLong();
        if (passedBefore && now < nextPassAt) {
            leftOut++;
            return -1;
        }
        passedBefore = true;
        nextPassAt = now + intervalMs;
        long count = leftOut;
        leftOut = 0;
        return count;
    }
}
