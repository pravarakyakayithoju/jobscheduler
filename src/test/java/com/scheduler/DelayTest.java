package com.scheduler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(10)
class DelayTest {

    private JobScheduler scheduler;

    @AfterEach
    void tearDown() throws InterruptedException {
        TestSupport.stop(scheduler);
    }

    @Test
    void delayedTaskDoesNotRunEarly() throws Exception {
        scheduler = new JobScheduler(2);
        long start = System.nanoTime();
        long[] ranAfter = new long[1];
        TaskHandle<Void> handle = scheduler.schedule("later", () -> ranAfter[0] = TestSupport.elapsedMillis(start),
                0, Duration.ofMillis(200));

        handle.get(5, TimeUnit.SECONDS);
        assertTrue(ranAfter[0] >= 195, "ran after " + ranAfter[0] + " ms, expected at least 200");
        assertTrue(ranAfter[0] < 1000, "ran after " + ranAfter[0] + " ms, far later than expected");
    }

    /**
     * A worker sleeping until a far-away task must wake up and re-plan when an
     * earlier task is scheduled after it went to sleep.
     */
    @Test
    void laterSubmittedButEarlierDueTaskRunsFirst() throws Exception {
        scheduler = new JobScheduler(1);
        List<String> order = Collections.synchronizedList(new ArrayList<>());
        long start = System.nanoTime();
        long[] soonRanAfter = new long[1];

        scheduler.schedule("far", () -> order.add("far"), 0, Duration.ofMillis(600));
        Thread.sleep(20); // the worker is now asleep until the "far" task is due
        TaskHandle<Void> soon = scheduler.schedule("soon", () -> {
            order.add("soon");
            soonRanAfter[0] = TestSupport.elapsedMillis(start);
        }, 0, Duration.ofMillis(100));

        soon.get(5, TimeUnit.SECONDS);
        assertTrue(soonRanAfter[0] < 400, "soon ran after " + soonRanAfter[0] + " ms; the worker overslept");
        TestSupport.eventually(Duration.ofSeconds(5), () -> order.size() == 2, "far task runs too");
        assertEquals(List.of("soon", "far"), order);
    }

    @Test
    void immediateTaskIsNotHeldUpByADelayedOne() throws Exception {
        scheduler = new JobScheduler(1);
        scheduler.schedule("delayed", () -> { }, 0, Duration.ofSeconds(5));
        long start = System.nanoTime();

        scheduler.submit("now", () -> "done").get(5, TimeUnit.SECONDS);
        assertTrue(TestSupport.elapsedMillis(start) < 500, "immediate task waited for the delayed one");
    }

    /**
     * Several tasks becoming due at the same moment must run in parallel, not one at a time.
     * The barrier only opens when all four tasks are running simultaneously.
     */
    @Test
    void tasksDueTogetherRunInParallel() throws Exception {
        scheduler = new JobScheduler(4);
        CyclicBarrier allRunning = new CyclicBarrier(4);
        CountDownLatch passed = new CountDownLatch(4);
        for (int i = 0; i < 4; i++) {
            scheduler.schedule("t" + i, () -> {
                try {
                    allRunning.await(2, TimeUnit.SECONDS);
                    passed.countDown();
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
            }, 0, Duration.ofMillis(100));
        }

        assertTrue(passed.await(5, TimeUnit.SECONDS), "the four due tasks did not run at the same time");
    }

    @Test
    void zeroDelayRunsImmediately() throws Exception {
        scheduler = new JobScheduler(1);
        long start = System.nanoTime();
        scheduler.schedule("zero", () -> { }, 0, Duration.ZERO).get(5, TimeUnit.SECONDS);
        assertTrue(TestSupport.elapsedMillis(start) < 500);
    }
}
