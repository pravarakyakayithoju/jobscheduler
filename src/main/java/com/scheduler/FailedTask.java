package com.scheduler;

import java.time.Instant;

/**
 * A task that failed on every allowed attempt (a "dead letter").
 *
 * <p>Kept so failures are visible after the fact instead of disappearing into a log line:
 * an operator can inspect them, fix the cause, and resubmit.
 *
 * @param name     the task's name
 * @param attempts how many times it was tried
 * @param error    the exception from the last attempt
 * @param failedAt when it was given up on
 */
public record FailedTask(String name, int attempts, Throwable error, Instant failedAt) {
}
