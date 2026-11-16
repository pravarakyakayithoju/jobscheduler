package com.scheduler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(10)
class RecurringTaskTest {

    private JobScheduler scheduler;

    @AfterEach
    void tearDown() throws InterruptedException {
        TestSupport.stop(scheduler);
    }

    @Test
    void fixedRateRunsRepeatedlyUntilCancelled() throws Exception {
        scheduler = new JobScheduler(2);
        AtomicInteger runs = new AtomicInteger();
        TaskHandle<Void> handle = scheduler.scheduleAtFixedRate("tick", runs::incrementAndGet,
                Duration.ZERO, Duration.ofMillis(50));

        Thread.sleep(330);
        assertTrue(handle.cancel(false));
        int atCancel = runs.get();
        assertTrue(atCancel >= 5 && atCancel <= 8, "expected ~7 runs in 330 ms, got " + atCancel);

        Thread.sleep(200);
        assertTrue(runs.get() <= atCancel + 1, "kept running after cancel");
        assertEquals(TaskHandle.Status.CANCELLED, handle.status());
    }

    /** Fixed rate measures from start to start, so a slow run shortens the gap after it. */
    @Test
    void fixedRateKeepsTheScheduleAndSkipsMissedRuns() throws Exception {
        scheduler = new JobScheduler(2);
        List<Long> starts = new CopyOnWriteArrayList<>();
        long origin = System.nanoTime();
        TaskHandle<Void> handle = scheduler.scheduleAtFixedRate("slow-tick", () -> {
            starts.add(TestSupport.elapsedMillis(origin));
            if (starts.size() == 1) {
                TestSupport.sleep(250); // overruns 2 periods
            }
        }, Duration.ZERO, Duration.ofMillis(100));

        TestSupport.eventually(Duration.ofSeconds(5), () -> starts.size() >= 3, "three runs");
        handle.cancel(false);
        long second = starts.get(1);
        long third = starts.get(2);
        // Run 1 ends at ~250 ms. Starts at 100 and 200 were missed and are skipped, not
        // replayed back to back; the next start is the 300 ms slot.
        assertTrue(second >= 280 && second <= 400, "second run at " + second + " ms, expected the 300 ms slot");
        assertTrue(third - second >= 80, "runs bunched up: " + starts);
    }

    /** Fixed delay measures from the end of one run to the start of the next. */
    @Test
    void fixedDelayWaitsAfterEachRunEnds() throws Exception {
        scheduler = new JobScheduler(2);
        List<long[]> runs = new CopyOnWriteArrayList<>();
        TaskHandle<Void> handle = scheduler.scheduleWithFixedDelay("spaced", () -> {
            long start = System.nanoTime();
            TestSupport.sleep(50);
            runs.add(new long[] {start, System.nanoTime()});
        }, Duration.ZERO, Duration.ofMillis(100));

        TestSupport.eventually(Duration.ofSeconds(5), () -> runs.size() >= 3, "three runs");
        handle.cancel(false);
        for (int i = 1; i < 3; i++) {
            long gap = (runs.get(i)[0] - runs.get(i - 1)[1]) / 1_000_000;
            assertTrue(gap >= 95, "gap between end and next start was " + gap + " ms, expected >= 100");
        }
    }

    @Test
    void recurringRunsNeverOverlap() throws Exception {
        scheduler = new JobScheduler(4);
        AtomicInteger concurrent = new AtomicInteger();
        AtomicInteger maxConcurrent = new AtomicInteger();
        AtomicInteger runs = new AtomicInteger();
        TaskHandle<Void> handle = scheduler.scheduleAtFixedRate("no-overlap", () -> {
            maxConcurrent.accumulateAndGet(concurrent.incrementAndGet(), Math::max);
            TestSupport.sleep(30);
            concurrent.decrementAndGet();
            runs.incrementAndGet();
        }, Duration.ZERO, Duration.ofMillis(10));

        TestSupport.eventually(Duration.ofSeconds(5), () -> runs.get() >= 5, "five runs");
        handle.cancel(false);
        assertEquals(1, maxConcurrent.get());
    }

    @Test
    void aFailedRunStopsTheScheduleAndReportsTheError() throws Exception {
        scheduler = new JobScheduler(1);
        AtomicInteger runs = new AtomicInteger();
        TaskHandle<Void> handle = scheduler.scheduleAtFixedRate("fails-third-time", () -> {
            if (runs.incrementAndGet() == 3) {
                throw new IllegalStateException("broken on run 3");
            }
        }, Duration.ZERO, Duration.ofMillis(20));

        ExecutionException e = assertThrows(ExecutionException.class, () -> handle.get(5, TimeUnit.SECONDS));
        assertEquals("broken on run 3", e.getCause().getMessage());
        Thread.sleep(100);
        assertEquals(3, runs.get());
        assertEquals(2, handle.completedRuns());
    }

    @Test
    void recurringTaskCanRetryAFailedRunAndContinue() throws Exception {
        scheduler = new JobScheduler(1);
        AtomicInteger calls = new AtomicInteger();
        AtomicInteger successes = new AtomicInteger();
        TaskOptions options = TaskOptions.named("retrying-tick")
                .withRetry(RetryPolicy.exponential(2, Duration.ofMillis(5)));
        TaskHandle<Void> handle = scheduler.scheduleAtFixedRate(options, () -> {
            if (calls.incrementAndGet() == 2) {
                throw new IllegalStateException("transient");
            }
            successes.incrementAndGet();
        }, Duration.ofMillis(20));

        TestSupport.eventually(Duration.ofSeconds(5), () -> successes.get() >= 4, "keeps running after a retry");
        handle.cancel(false);
        assertEquals(1, scheduler.stats().retried());
    }

    @Test
    void shutdownStopsRecurringTasksAndTerminates() throws Exception {
        scheduler = new JobScheduler(2);
        AtomicInteger runs = new AtomicInteger();
        TaskHandle<Void> handle = scheduler.scheduleAtFixedRate("forever", runs::incrementAndGet,
                Duration.ZERO, Duration.ofMillis(20));
        TestSupport.eventually(Duration.ofSeconds(5), () -> runs.get() >= 2, "a couple of runs");

        scheduler.shutdown();
        assertTrue(scheduler.awaitTermination(Duration.ofSeconds(5)), "recurring task kept the scheduler alive");
        assertEquals(TaskHandle.Status.CANCELLED, handle.status());
    }

    /** Shutting down while a recurring run is in progress: that run finishes, no more follow. */
    @Test
    void shutdownDuringARecurringRunStopsTheSchedule() throws Exception {
        scheduler = new JobScheduler(2);
        CountDownLatch inSecondRun = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger runs = new AtomicInteger();
        TaskHandle<Void> handle = scheduler.scheduleAtFixedRate("long-runs", () -> {
            if (runs.incrementAndGet() == 2) {
                inSecondRun.countDown();
                TestSupport.awaitQuietly(release);
            }
        }, Duration.ZERO, Duration.ofMillis(20));
        assertTrue(inSecondRun.await(5, TimeUnit.SECONDS));

        scheduler.shutdown(); // while run 2 is executing
        release.countDown();

        assertTrue(scheduler.awaitTermination(Duration.ofSeconds(5)), "the schedule kept the scheduler alive");
        assertEquals(2, runs.get());
        assertEquals(TaskHandle.Status.CANCELLED, handle.status());
    }

    @Test
    void rejectsNonPositivePeriods() {
        scheduler = new JobScheduler(1);
        assertThrows(IllegalArgumentException.class,
                () -> scheduler.scheduleAtFixedRate("x", () -> { }, Duration.ZERO, Duration.ZERO));
        assertThrows(IllegalArgumentException.class,
                () -> scheduler.scheduleWithFixedDelay("x", () -> { }, Duration.ZERO, Duration.ofMillis(-5)));
    }
}
