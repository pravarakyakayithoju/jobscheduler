package com.scheduler;

import java.time.Duration;

/** Duration helpers shared by the scheduler. */
final class Durations {

    private Durations() {
    }

    /**
     * {@code duration.toNanos()}, except that durations too large for a {@code long}
     * (over ~292 years) become {@link Long#MAX_VALUE} instead of throwing ArithmeticException.
     */
    static long toNanosSaturated(Duration duration) {
        try {
            return duration.toNanos();
        } catch (ArithmeticException tooLarge) {
            return duration.isNegative() ? Long.MIN_VALUE : Long.MAX_VALUE;
        }
    }
}
