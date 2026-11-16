package com.scheduler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(10)
class TaskHandleTest {

    private JobScheduler scheduler;

    @AfterEach
    void tearDown() throws InterruptedException {
        TestSupport.stop(scheduler);
    }

    @Test
    void getReturnsTheResult() throws Exception {
        scheduler = new JobScheduler(2);
        TaskHandle<Integer> handle = scheduler.submit("answer", () -> 6 * 7);

        assertEquals(42, handle.get(5, TimeUnit.SECONDS));
        assertEquals(TaskHandle.Status.SUCCEEDED, handle.status());
        assertTrue(handle.isDone());
        assertEquals(1, handle.attempts());
    }

    @Test
    void getWrapsAFailureInExecutionException() {
        scheduler = new JobScheduler(1);
        TaskHandle<Object> handle = scheduler.submit("boom", () -> {
            throw new IllegalArgumentException("bad");
        });

        ExecutionException e = assertThrows(ExecutionException.class, () -> handle.get(5, TimeUnit.SECONDS));
        assertInstanceOf(IllegalArgumentException.class, e.getCause());
        assertEquals(TaskHandle.Status.FAILED, handle.status());
    }

    @Test
    void getWithTimeoutGivesUp() {
        scheduler = new JobScheduler(1);
        CountDownLatch release = new CountDownLatch(1);
        TaskHandle<Void> slow = scheduler.submit("slow", () -> TestSupport.awaitQuietly(release));

        assertThrows(TimeoutException.class, () -> slow.get(50, TimeUnit.MILLISECONDS));
        release.countDown();
    }

    @Test
    void cancelledPendingTaskNeverRuns() throws Exception {
        scheduler = new JobScheduler(1);
        AtomicBoolean ran = new AtomicBoolean();
        TaskHandle<Void> soon = scheduler.schedule("doomed", () -> ran.set(true), 0, Duration.ofMillis(100));
        TaskHandle<Void> farAway = scheduler.schedule("doomed-later", () -> ran.set(true), 0, Duration.ofDays(365));

        assertTrue(soon.cancel(false));
        assertTrue(farAway.cancel(false));
        // Removed right away, not when it would have come due: a cancelled task scheduled
        // a year out must not occupy memory for a year.
        assertEquals(0, scheduler.stats().queued(), "cancelled tasks must leave the queue immediately");

        Thread.sleep(250);
        assertFalse(ran.get());
        assertTrue(soon.isCancelled());
        assertThrows(CancellationException.class, soon::get);
    }

    @Test
    void cancelWithInterruptStopsARunningTask() throws Exception {
        scheduler = new JobScheduler(1);
        CountDownLatch started = new CountDownLatch(1);
        AtomicBoolean sawInterrupt = new AtomicBoolean();
        TaskHandle<Void> handle = scheduler.submit("sleeper", () -> {
            started.countDown();
            try {
                Thread.sleep(10_000);
            } catch (InterruptedException e) {
                sawInterrupt.set(true);
            }
        });

        assertTrue(started.await(5, TimeUnit.SECONDS));
        assertTrue(handle.cancel(true));
        TestSupport.eventually(Duration.ofSeconds(5), sawInterrupt::get, "task sees the interrupt");
        assertEquals(TaskHandle.Status.CANCELLED, handle.status());
    }

    /** The interrupt aimed at a cancelled task must not leak into the next task on that worker. */
    @Test
    void interruptDoesNotLeakIntoTheNextTask() throws Exception {
        scheduler = new JobScheduler(1);
        CountDownLatch started = new CountDownLatch(1);
        TaskHandle<Void> first = scheduler.submit("busy", () -> {
            started.countDown();
            long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(150);
            while (System.nanoTime() < end) {
                Thread.onSpinWait(); // ignores interrupts on purpose
            }
        });
        assertTrue(started.await(5, TimeUnit.SECONDS));
        first.cancel(true);

        TaskHandle<Boolean> second = scheduler.submit("next", () -> Thread.currentThread().isInterrupted());
        assertFalse(second.get(5, TimeUnit.SECONDS), "next task started with the interrupt flag set");
    }

    @Test
    void cancelAfterCompletionReturnsFalse() throws Exception {
        scheduler = new JobScheduler(1);
        TaskHandle<String> handle = scheduler.submit("quick", () -> "x");
        handle.get(5, TimeUnit.SECONDS);

        assertFalse(handle.cancel(true));
        assertEquals("x", handle.get());
    }

    @Test
    void manyThreadsCanWaitOnTheSameHandle() throws Exception {
        scheduler = new JobScheduler(1);
        CountDownLatch release = new CountDownLatch(1);
        TaskHandle<String> handle = scheduler.submit("shared", () -> {
            release.await();
            return "result";
        });
        AtomicInteger correct = new AtomicInteger();
        Thread[] waiters = new Thread[8];
        for (int i = 0; i < waiters.length; i++) {
            waiters[i] = new Thread(() -> {
                try {
                    if ("result".equals(handle.get(5, TimeUnit.SECONDS))) {
                        correct.incrementAndGet();
                    }
                } catch (Exception ignored) {
                    // counted as incorrect
                }
            });
            waiters[i].start();
        }
        Thread.sleep(50);
        release.countDown();
        for (Thread waiter : waiters) {
            waiter.join(5000);
        }
        assertEquals(8, correct.get());
    }
}
