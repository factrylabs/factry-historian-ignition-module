package io.factry.historian.gateway;

import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;

class LogThrottleTest {

    final AtomicLong now = new AtomicLong(1_000_000L);
    final LogThrottle throttle = new LogThrottle(60_000L, now::get);

    @Test
    void theFirstLineGoesThrough() {
        assertEquals(0, throttle.pass());
    }

    @Test
    void repeatsWithinTheIntervalAreLeftOut() {
        throttle.pass();
        now.addAndGet(30_000L);
        assertEquals(-1, throttle.pass());
        now.addAndGet(29_999L);
        assertEquals(-1, throttle.pass());
    }

    @Test
    void afterTheIntervalTheLineGoesThroughWithTheCountLeftOut() {
        throttle.pass();
        throttle.pass();
        throttle.pass();
        now.addAndGet(60_000L);
        assertEquals(2, throttle.pass());
        assertEquals(-1, throttle.pass());
    }
}
