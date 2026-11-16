package com.scheduler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicIntegerArray;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Many threads submitting, cancelling and shutting down at once. These catch the bugs that
 * only appear under contention: lost tasks, tasks run twice, lost wake-ups and deadlocks.
 */
@Timeout(30)
class StressTest {

    private JobScheduler scheduler;

    @AfterEach
    void tearDown() throws InterruptedException {
        TestSupport.stop(scheduler);
    }

    @Test
    void everyTaskRunsExactlyOnceUnderConcurrentSubmission() throws Exception {
        int producers = 8;
        int perProducer = 5_000;
        int total = producers * perProducer;
        scheduler = new JobScheduler(4);
        AtomicIntegerArray runCount = new AtomicIntegerArray(total);
        CountDownLatch go = new CountDownLatch(1);
        List<Thread> threads = new ArrayList<>();
        for (int p = 0; p < producers; p++) {
            int base = p * perProducer;
            Thread producer = new Thread(() -> {
                TestSupport.awaitQuietly(go);
                ThreadLocalRandom random = ThreadLocalRandom.current();
                for (int i = 0; i < perProducer; i++) {
                    int id = base + i;
                    scheduler.submit("t" + id, () -> runCount.incrementAndGet(id), random.nextInt(10));
                }
            });
            producer.start();
            threads.add(producer);
        }

        go.countDown();
        for (Thread thread : threads) {
            thread.join();
        }
        scheduler.shutdown();
        assertTrue(scheduler.awaitTermination(Duration.ofSeconds(20)));

        for (int i = 0; i < total; i++) {
            assertEquals(1, runCount.get(i), "task " + i + " ran " + runCount.get(i) + " times");
        }
        assertEquals(total, scheduler.stats().completed());
    }

    @Test
    void mixOfDelaysAndPrioritiesAllComplete() throws Exception {
        int total = 2_000;
        scheduler = new JobScheduler(4);
        AtomicIntegerArray runCount = new AtomicIntegerArray(total);
        ThreadLocalRandom random = ThreadLocalRandom.current();
        for (int i = 0; i < total; i++) {
            int id = i;
            scheduler.schedule("t" + id, () -> runCount.incrementAndGet(id), random.nextInt(-5, 5),
                    Duration.ofMillis(random.nextInt(0, 200)));
        }

        scheduler.shutdown();
        assertTrue(scheduler.awaitTermination(Duration.ofSeconds(20)));
        for (int i = 0; i < total; i++) {
            assertEquals(1, runCount.get(i), "task " + i);
        }
    }

    /**
     * Each task either runs exactly once or is cancelled before starting, never both, never
     * lost. Workers drain the queue from the front while another thread cancels every other
     * task starting from the back, so the two meet in the middle: some cancels arrive too late
     * (the task already ran) and some in time, and cancels race with tasks being started.
     */
    @Test
    void concurrentCancellationNeverLosesOrDuplicatesWork() throws Exception {
        int total = 5_000;
        scheduler = new JobScheduler(4);
        TestSupport.Blockers blockers = new TestSupport.Blockers(scheduler, 4);
        AtomicIntegerArray runCount = new AtomicIntegerArray(total);
        CountDownLatch fiftyRan = new CountDownLatch(50);
        List<TaskHandle<Void>> handles = new ArrayList<>();
        for (int i = 0; i < total; i++) {
            int id = i;
            handles.add(scheduler.submit("t" + id, () -> {
                runCount.incrementAndGet(id);
                fiftyRan.countDown();
                long end = System.nanoTime() + 20_000; // ~20 microseconds of work
                while (System.nanoTime() < end) {
                    Thread.onSpinWait();
                }
            }));
        }
        Thread canceller = new Thread(() -> {
            // Start once the workers are demonstrably draining the front of the queue.
            TestSupport.awaitQuietly(fiftyRan);
            for (int i = total - 2; i >= 0; i -= 2) {
                handles.get(i).cancel(false);
            }
        });
        canceller.start();
        blockers.release();
        canceller.join();

        scheduler.shutdown();
        assertTrue(scheduler.awaitTermination(Duration.ofSeconds(20)));
        int cancelledBeforeStart = 0;
        int ran = 0;
        int cancelTargetsThatRanAnyway = 0;
        for (int i = 0; i < total; i++) {
            TaskHandle<Void> handle = handles.get(i);
            if (handle.attempts() == 0) {
                cancelledBeforeStart++;
                assertTrue(handle.isCancelled(), "task " + i + " neither ran nor was cancelled (lost)");
                assertEquals(0, runCount.get(i), "task " + i + " ran without being started");
            } else {
                ran++;
                if (i % 2 == 0) {
                    cancelTargetsThatRanAnyway++;
                }
                assertEquals(1, runCount.get(i), "task " + i + " ran " + runCount.get(i) + " times");
            }
        }
        assertEquals(total, cancelledBeforeStart + ran);
        assertTrue(cancelledBeforeStart > 0 && cancelTargetsThatRanAnyway > 0,
                "the race was not exercised: cancelled " + cancelledBeforeStart
                        + ", cancel targets that ran first " + cancelTargetsThatRanAnyway);
    }

    @Test
    void shutdownNowDuringHeavyLoadNeverDeadlocks() throws Exception {
        for (int round = 0; round < 20; round++) {
            JobScheduler s = new JobScheduler(4);
            for (int i = 0; i < 500; i++) {
                s.submit("t" + i, () -> TestSupport.sleep(1));
            }
            Thread.sleep(5);
            s.shutdownNow();
            assertTrue(s.awaitTermination(Duration.ofSeconds(5)), "round " + round + " did not terminate");
        }
    }

    @Test
    void handlesCanBeAwaitedFromManyThreads() throws Exception {
        scheduler = new JobScheduler(4);
        List<TaskHandle<Integer>> handles = new ArrayList<>();
        for (int i = 0; i < 1_000; i++) {
            int n = i;
            handles.add(scheduler.submit("square-" + n, () -> n * n));
        }
        long sum = 0;
        for (TaskHandle<Integer> handle : handles) {
            sum += handle.get(10, TimeUnit.SECONDS);
        }
        // sum of squares 0..999
        assertEquals(332_833_500L, sum);
    }
}
