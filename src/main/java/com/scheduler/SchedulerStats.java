package com.scheduler;

/**
 * A consistent snapshot of the scheduler's counters, all taken under the same lock.
 *
 * @param workers   worker threads still alive
 * @param submitted tasks accepted by submit/schedule
 * @param completed successful executions (each run of a recurring task counts once)
 * @param failed    tasks that failed on their final attempt
 * @param retried   failed attempts that were scheduled to run again
 * @param cancelled tasks cancelled by the caller or by shutdown
 * @param rejected  submissions refused because the scheduler was shut down
 * @param queued    tasks waiting (ready now or delayed)
 * @param running   tasks executing right now
 */
public record SchedulerStats(
        int workers,
        long submitted,
        long completed,
        long failed,
        long retried,
        long cancelled,
        long rejected,
        int queued,
        int running) {
}
