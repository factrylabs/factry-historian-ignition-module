package io.factry.historian.gateway;

import java.util.function.LongSupplier;

/**
 * Lets a log line that comes back with every store and forward retry through at most once per
 * interval, so a batch that keeps failing does not fill the gateway log. Thread-safe.
 */
final class LogThrottle {

    LogThrottle(long intervalMs) {
        this(intervalMs, System::currentTimeMillis);
    }

    /** For tests, which move the clock themselves. Stub: lets every line through. */
    LogThrottle(long intervalMs, LongSupplier clock) {
    }

    /**
     * Whether to log the line now: -1 to leave it out, else how many lines were left out since
     * the last one that went through.
     */
    synchronized long pass() {
        return 0;
    }
}
