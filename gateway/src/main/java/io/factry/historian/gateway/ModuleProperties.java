package io.factry.historian.gateway;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

/**
 * Loads operational settings from factry-historian.properties bundled in the module.
 * These are tuning values not exposed in the Ignition UI.
 */
public final class ModuleProperties {
    private static final Logger logger = LoggerFactory.getLogger(ModuleProperties.class);
    private static final Properties props = new Properties();

    static {
        try (InputStream in = ModuleProperties.class.getClassLoader()
                .getResourceAsStream("factry-historian.properties")) {
            if (in != null) {
                props.load(in);
                logger.debug("Loaded factry-historian.properties");
            } else {
                logger.warn("factry-historian.properties not found, using defaults");
            }
        } catch (IOException e) {
            logger.warn("Failed to load factry-historian.properties, using defaults", e);
        }
    }

    private ModuleProperties() {
    }

    public static long getWriteDeadlineSeconds() {
        return getLong("grpc.write.deadline.seconds", 3);
    }

    public static long getReadDeadlineSeconds() {
        return getLong("grpc.read.deadline.seconds", 120);
    }

    public static long getCallDeadlineSeconds() {
        return getLong("grpc.call.deadline.seconds", 10);
    }

    public static long getShutdownGraceSeconds() {
        return getLong("grpc.shutdown.grace.seconds", 3);
    }

    public static long getStatusCacheMs() {
        return getLong("status.cache.ms", 30_000);
    }

    /**
     * How often the module reports its collector statistics to Factry, in seconds; 0 for never.
     * Factry's own collectors report every minute.
     */
    public static long getStatisticsIntervalSeconds() {
        return statisticsIntervalSeconds(getLong("statistics.interval.seconds", 60));
    }

    /** A row every few seconds only fills Factry's internal database. */
    static final long MIN_STATISTICS_INTERVAL_SECONDS = 10;

    /** 0 or less switches reporting off; a shorter interval than the minimum becomes the minimum. */
    static long statisticsIntervalSeconds(long configured) {
        return configured <= 0 ? 0 : Math.max(MIN_STATISTICS_INTERVAL_SECONDS, configured);
    }

    public static long getMeasurementCacheRefreshSeconds() {
        return getLong("measurement.cache.refresh.seconds", 30);
    }

    public static int getMeasurementCachePageSize() {
        return (int) getLong("measurement.cache.page.size", 5000);
    }

    private static long getLong(String key, long defaultValue) {
        String val = props.getProperty(key);
        if (val != null) {
            try {
                return Long.parseLong(val.trim());
            } catch (NumberFormatException e) {
                logger.warn("Invalid value for '{}': '{}', using default {}", key, val, defaultValue);
            }
        }
        return defaultValue;
    }
}
