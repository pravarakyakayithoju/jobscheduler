package com.scheduler;

import java.time.Duration;
import java.util.Objects;

/**
 * How many times a failing task is attempted, and how long to wait between attempts.
 *
 * <p>The wait grows exponentially: after the 1st failure wait {@code initialBackoff},
 * after the 2nd {@code initialBackoff * multiplier}, then {@code * multiplier^2}, and so on,
 * never more than {@code maxBackoff}. Growing waits give a struggling dependency (a database,
 * a remote API) time to recover instead of hammering it with instant retries.
 *
 * @param maxAttempts    total attempts including the first one; 1 means "never retry"
 * @param initialBackoff wait after the first failure
 * @param multiplier     factor applied to the wait after each further failure (at least 1)
 * @param maxBackoff     upper bound on any single wait
 */
public record RetryPolicy(int maxAttempts, Duration initialBackoff, double multiplier, Duration maxBackoff) {

    private static final RetryPolicy NONE = new RetryPolicy(1, Duration.ZERO, 1.0, Duration.ZERO);

    public RetryPolicy {
        Objects.requireNonNull(initialBackoff, "initialBackoff");
        Objects.requireNonNull(maxBackoff, "maxBackoff");
        if (maxAttempts < 1) {
            throw new IllegalArgumentException("maxAttempts must be at least 1, was " + maxAttempts);
        }
        if (initialBackoff.isNegative() || maxBackoff.isNegative()) {
            throw new IllegalArgumentException("backoff durations must not be negative");
        }
        if (!(multiplier >= 1.0) || Double.isInfinite(multiplier)) {
            throw new IllegalArgumentException("multiplier must be a finite number >= 1, was " + multiplier);
        }
        if (maxBackoff.compareTo(initialBackoff) < 0) {
            throw new IllegalArgumentException("maxBackoff must be >= initialBackoff");
        }
    }

    /** Run once; a failure is final. This is the default for every task. */
    public static RetryPolicy none() {
        return NONE;
    }

    /** Up to {@code maxAttempts} attempts, doubling the wait each time, capped at one minute. */
    public static RetryPolicy exponential(int maxAttempts, Duration initialBackoff) {
        Duration cap = initialBackoff.compareTo(Duration.ofMinutes(1)) > 0 ? initialBackoff : Duration.ofMinutes(1);
        return new RetryPolicy(maxAttempts, initialBackoff, 2.0, cap);
    }

    /**
     * Wait before the next attempt, given how many attempts have already failed (1-based).
     * Saturates at {@code maxBackoff} instead of overflowing for large failure counts.
     */
    public Duration backoffAfter(int failedAttempts) {
        if (failedAttempts < 1) {
            throw new IllegalArgumentException("failedAttempts must be at least 1");
        }
        double nanos = Durations.toNanosSaturated(initialBackoff) * Math.pow(multiplier, failedAttempts - 1);
        if (nanos >= Durations.toNanosSaturated(maxBackoff)) {
            return maxBackoff;
        }
        return Duration.ofNanos((long) nanos);
    }
}
