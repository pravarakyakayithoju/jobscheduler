package com.scheduler;

import java.time.Duration;
import java.util.Objects;

/**
 * Settings for one task: a name (for logs and dead letters), a priority, an initial delay,
 * and a retry policy. Immutable; every {@code with...} method returns a new copy.
 *
 * <pre>{@code
 * TaskOptions.named("send-invoice")
 *     .withPriority(10)
 *     .withDelay(Duration.ofSeconds(5))
 *     .withRetry(RetryPolicy.exponential(3, Duration.ofMillis(200)));
 * }</pre>
 */
public final class TaskOptions {

    private final String name;
    private final int priority;
    private final Duration delay;
    private final RetryPolicy retry;

    private TaskOptions(String name, int priority, Duration delay, RetryPolicy retry) {
        this.name = Objects.requireNonNull(name, "name");
        this.priority = priority;
        this.delay = Objects.requireNonNull(delay, "delay");
        this.retry = Objects.requireNonNull(retry, "retry");
        if (delay.isNegative()) {
            throw new IllegalArgumentException("delay must not be negative, was " + delay);
        }
    }

    /** Priority 0, no delay, no retries. */
    public static TaskOptions named(String name) {
        return new TaskOptions(name, 0, Duration.ZERO, RetryPolicy.none());
    }

    /** Higher numbers run first among tasks that are ready at the same time. */
    public TaskOptions withPriority(int priority) {
        return new TaskOptions(name, priority, delay, retry);
    }

    /** Do not run before this much time has passed. */
    public TaskOptions withDelay(Duration delay) {
        return new TaskOptions(name, priority, delay, retry);
    }

    public TaskOptions withRetry(RetryPolicy retry) {
        return new TaskOptions(name, priority, delay, retry);
    }

    public String name() {
        return name;
    }

    public int priority() {
        return priority;
    }

    public Duration delay() {
        return delay;
    }

    public RetryPolicy retry() {
        return retry;
    }

    @Override
    public String toString() {
        return "TaskOptions{name='" + name + "', priority=" + priority + ", delay=" + delay
                + ", maxAttempts=" + retry.maxAttempts() + "}";
    }
}
