package com.scheduler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(10)
class RetryTest {

    private JobScheduler scheduler;

    @AfterEach
    void tearDown() throws InterruptedException {
        TestSupport.stop(scheduler);
    }

    @Test
    void failingTaskIsRetriedUntilItSucceeds() throws Exception {
        scheduler = new JobScheduler(1);
        AtomicInteger calls = new AtomicInteger();
        TaskHandle<String> handle = scheduler.submit(
                TaskOptions.named("flaky").withRetry(RetryPolicy.exponential(5, Duration.ofMillis(10))),
                () -> {
                    if (calls.incrementAndGet() < 3) {
                        throw new IllegalStateException("try again");
                    }
                    return "ok";
                });

        assertEquals("ok", handle.get(5, TimeUnit.SECONDS));
        assertEquals(3, handle.attempts());
        assertEquals(2, scheduler.stats().retried());
        assertEquals(0, scheduler.stats().failed());
    }

    @Test
    void givesUpAfterMaxAttemptsAndDeadLetters() throws Exception {
        scheduler = new JobScheduler(1);
        AtomicInteger calls = new AtomicInteger();
        TaskHandle<Void> handle = scheduler.submit(
                TaskOptions.named("hopeless").withRetry(RetryPolicy.exponential(3, Duration.ofMillis(5))),
                () -> {
                    calls.incrementAndGet();
                    throw new IllegalStateException("attempt " + calls.get());
                });

        ExecutionException e = assertThrows(ExecutionException.class, () -> handle.get(5, TimeUnit.SECONDS));
        assertEquals("attempt 3", e.getCause().getMessage(), "the last attempt's error is reported");
        assertEquals(3, calls.get());
        TestSupport.eventually(Duration.ofSeconds(5), () -> scheduler.deadLetters().size() == 1, "dead letter");
        assertEquals(3, scheduler.deadLetters().get(0).attempts());
    }

    @Test
    void waitsBetweenAttemptsWithGrowingBackoff() throws Exception {
        scheduler = new JobScheduler(1);
        List<Long> startTimes = new CopyOnWriteArrayList<>();
        TaskHandle<String> handle = scheduler.submit(
                TaskOptions.named("backoff").withRetry(RetryPolicy.exponential(3, Duration.ofMillis(100))),
                () -> {
                    startTimes.add(System.nanoTime());
                    if (startTimes.size() < 3) {
                        throw new IllegalStateException("not yet");
                    }
                    return "done";
                });

        handle.get(5, TimeUnit.SECONDS);
        long firstGap = (startTimes.get(1) - startTimes.get(0)) / 1_000_000;
        long secondGap = (startTimes.get(2) - startTimes.get(1)) / 1_000_000;
        assertTrue(firstGap >= 95, "first wait was " + firstGap + " ms, expected about 100");
        assertTrue(secondGap >= 195, "second wait was " + secondGap + " ms, expected about 200");
    }

    /** While a task waits to be retried, its worker is free to run other work. */
    @Test
    void workerIsNotBlockedDuringBackoff() throws Exception {
        scheduler = new JobScheduler(1);
        scheduler.submit(TaskOptions.named("slow-retry").withRetry(RetryPolicy.exponential(2, Duration.ofSeconds(2))),
                () -> {
                    throw new IllegalStateException("fail");
                });
        Thread.sleep(50);
        long start = System.nanoTime();

        assertEquals("free", scheduler.submit("other", () -> "free").get(5, TimeUnit.SECONDS));
        assertTrue(TestSupport.elapsedMillis(start) < 500);
    }

    @Test
    void cancellingDuringBackoffStopsFurtherAttempts() throws Exception {
        scheduler = new JobScheduler(1);
        AtomicInteger calls = new AtomicInteger();
        TaskHandle<Void> handle = scheduler.submit(
                TaskOptions.named("cancel-me").withRetry(RetryPolicy.exponential(5, Duration.ofMillis(200))),
                () -> {
                    calls.incrementAndGet();
                    throw new IllegalStateException("fail");
                });
        TestSupport.eventually(Duration.ofSeconds(5), () -> calls.get() == 1, "first attempt");
        Thread.sleep(20);

        assertTrue(handle.cancel(false));
        Thread.sleep(500);
        assertEquals(1, calls.get());
        assertEquals(TaskHandle.Status.CANCELLED, handle.status());
    }
}
