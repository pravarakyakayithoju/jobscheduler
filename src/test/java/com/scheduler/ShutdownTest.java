package com.scheduler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(10)
class ShutdownTest {

    private JobScheduler scheduler;

    @AfterEach
    void tearDown() throws InterruptedException {
        TestSupport.stop(scheduler);
    }

    /**
     * Regression test for the original bug: workers exited as soon as shutdown() was called,
     * silently dropping every task still in the queue.
     */
    @Test
    void shutdownRunsEverythingAlreadyQueued() throws Exception {
        scheduler = new JobScheduler(1);
        TestSupport.Blockers blockers = new TestSupport.Blockers(scheduler, 1);
        AtomicInteger ran = new AtomicInteger();
        for (int i = 0; i < 5; i++) {
            scheduler.submit("queued-" + i, ran::incrementAndGet);
        }

        scheduler.shutdown();
        blockers.release();

        assertTrue(scheduler.awaitTermination(Duration.ofSeconds(5)));
        assertEquals(5, ran.get());
    }

    @Test
    void shutdownWaitsForDelayedTasks() throws Exception {
        scheduler = new JobScheduler(1);
        AtomicBoolean ran = new AtomicBoolean();
        scheduler.schedule("delayed", () -> ran.set(true), 0, Duration.ofMillis(150));

        scheduler.shutdown();
        assertTrue(scheduler.awaitTermination(Duration.ofSeconds(5)));
        assertTrue(ran.get());
    }

    /** Regression test for the original bug: submissions after shutdown were silently accepted. */
    @Test
    void submitAfterShutdownIsRejected() {
        scheduler = new JobScheduler(1);
        scheduler.shutdown();

        assertThrows(RejectedExecutionException.class, () -> scheduler.submit("late", () -> { }));
        assertThrows(RejectedExecutionException.class,
                () -> scheduler.schedule("late", () -> { }, 0, Duration.ofMillis(10)));
        assertEquals(2, scheduler.stats().rejected());
    }

    /** A task that fails during shutdown still gets its retries before the workers exit. */
    @Test
    void pendingRetriesStillRunDuringShutdown() throws Exception {
        scheduler = new JobScheduler(2);
        AtomicInteger calls = new AtomicInteger();
        CountDownLatch firstAttemptStarted = new CountDownLatch(1);
        TaskHandle<String> handle = scheduler.submit(
                TaskOptions.named("retry-while-closing").withRetry(RetryPolicy.exponential(3, Duration.ofMillis(50))),
                () -> {
                    firstAttemptStarted.countDown();
                    if (calls.incrementAndGet() == 1) {
                        TestSupport.sleep(50);
                        throw new IllegalStateException("first attempt fails");
                    }
                    return "recovered";
                });
        firstAttemptStarted.await(5, TimeUnit.SECONDS);

        scheduler.shutdown(); // while the first attempt is still running

        assertTrue(scheduler.awaitTermination(Duration.ofSeconds(5)));
        assertEquals("recovered", handle.get());
    }

    @Test
    void shutdownNowDiscardsTheQueueAndInterruptsRunningTasks() throws Exception {
        scheduler = new JobScheduler(1);
        CountDownLatch started = new CountDownLatch(1);
        AtomicBoolean interrupted = new AtomicBoolean();
        scheduler.submit("running", () -> {
            started.countDown();
            try {
                Thread.sleep(10_000);
            } catch (InterruptedException e) {
                interrupted.set(true);
            }
        });
        started.await(5, TimeUnit.SECONDS);
        AtomicInteger ranLater = new AtomicInteger();
        for (int i = 0; i < 3; i++) {
            scheduler.submit("queued-" + i, ranLater::incrementAndGet);
        }
        scheduler.schedule("delayed", ranLater::incrementAndGet, 0, Duration.ofSeconds(5));

        List<TaskHandle<?>> neverRan = scheduler.shutdownNow();

        assertEquals(4, neverRan.size());
        assertTrue(neverRan.stream().allMatch(TaskHandle::isCancelled));
        assertTrue(scheduler.awaitTermination(Duration.ofSeconds(5)));
        assertTrue(interrupted.get(), "the running task was not interrupted");
        assertEquals(0, ranLater.get());
    }

    @Test
    void awaitTerminationTimesOutWhileATaskIsStuck() throws Exception {
        scheduler = new JobScheduler(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch started = new CountDownLatch(1);
        scheduler.submit("stuck", () -> {
            started.countDown();
            TestSupport.awaitQuietly(release);
        });
        started.await(5, TimeUnit.SECONDS);

        scheduler.shutdown();
        assertFalse(scheduler.awaitTermination(Duration.ofMillis(100)));
        assertTrue(scheduler.isShutdown());
        assertFalse(scheduler.isTerminated());

        release.countDown();
        assertTrue(scheduler.awaitTermination(Duration.ofSeconds(5)));
        assertTrue(scheduler.isTerminated());
    }

    @Test
    void closeWaitsForQueuedWork() {
        AtomicInteger ran = new AtomicInteger();
        try (JobScheduler closing = new JobScheduler(2)) {
            for (int i = 0; i < 20; i++) {
                closing.submit("t" + i, () -> {
                    TestSupport.sleep(5);
                    ran.incrementAndGet();
                });
            }
        }
        assertEquals(20, ran.get());
    }

    @Test
    void shutdownIsIdempotent() throws Exception {
        scheduler = new JobScheduler(2);
        scheduler.shutdown();
        scheduler.shutdown();
        assertTrue(scheduler.awaitTermination(Duration.ofSeconds(5)));
        scheduler.shutdownNow();
        assertTrue(scheduler.isTerminated());
    }

    @Test
    void idleSchedulerTerminatesPromptly() throws Exception {
        scheduler = new JobScheduler(8);
        long start = System.nanoTime();
        scheduler.shutdown();
        assertTrue(scheduler.awaitTermination(Duration.ofSeconds(5)));
        assertTrue(TestSupport.elapsedMillis(start) < 500);
        assertEquals(0, scheduler.stats().workers());
    }
}
