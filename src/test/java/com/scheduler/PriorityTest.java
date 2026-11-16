package com.scheduler;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(10)
class PriorityTest {

    private JobScheduler scheduler;
    private final List<String> order = Collections.synchronizedList(new ArrayList<>());

    @AfterEach
    void tearDown() throws InterruptedException {
        TestSupport.stop(scheduler);
    }

    /**
     * Regression test for the original bug: tasks were sorted by submission time first, so an
     * older low-priority task always beat a newer high-priority one.
     */
    @Test
    void higherPriorityRunsFirstEvenWhenSubmittedLater() throws Exception {
        scheduler = new JobScheduler(1);
        TestSupport.Blockers blockers = new TestSupport.Blockers(scheduler, 1);

        scheduler.submit("low", () -> order.add("low"), 1);
        Thread.sleep(20); // a clearly later submission time
        TaskHandle<Void> high = scheduler.submit("high", () -> order.add("high"), 10);
        blockers.release();

        high.get(5, TimeUnit.SECONDS);
        TestSupport.eventually(Duration.ofSeconds(5), () -> order.size() == 2, "both tasks run");
        assertEquals(List.of("high", "low"), order);
    }

    @Test
    void tasksRunInDescendingPriorityOrder() throws Exception {
        scheduler = new JobScheduler(1);
        TestSupport.Blockers blockers = new TestSupport.Blockers(scheduler, 1);
        CountDownLatch done = new CountDownLatch(5);
        for (int priority : new int[] {3, -1, 7, 0, 5}) {
            scheduler.submit("p" + priority, () -> {
                order.add("p" + priority);
                done.countDown();
            }, priority);
            Thread.sleep(2);
        }
        blockers.release();

        done.await(5, TimeUnit.SECONDS);
        assertEquals(List.of("p7", "p5", "p3", "p0", "p-1"), order);
    }

    @Test
    void equalPriorityRunsInSubmissionOrder() throws Exception {
        scheduler = new JobScheduler(1);
        TestSupport.Blockers blockers = new TestSupport.Blockers(scheduler, 1);
        List<String> expected = new ArrayList<>();
        CountDownLatch done = new CountDownLatch(200);
        for (int i = 0; i < 200; i++) {
            String name = "t" + i;
            expected.add(name);
            scheduler.submit(name, () -> {
                order.add(name);
                done.countDown();
            }, 4);
        }
        blockers.release();

        done.await(5, TimeUnit.SECONDS);
        assertEquals(expected, order);
    }

    /** Once a delayed task is due, it competes on priority like any other ready task. */
    @Test
    void dueDelayedTaskCompetesOnPriority() throws Exception {
        scheduler = new JobScheduler(1);
        TestSupport.Blockers blockers = new TestSupport.Blockers(scheduler, 1);

        scheduler.schedule("delayed-high", () -> order.add("delayed-high"), 10, Duration.ofMillis(30));
        scheduler.submit("immediate-low", () -> order.add("immediate-low"), 1);
        Thread.sleep(80); // the delayed task is now due as well
        blockers.release();

        TestSupport.eventually(Duration.ofSeconds(5), () -> order.size() == 2, "both tasks run");
        assertEquals(List.of("delayed-high", "immediate-low"), order);
    }

    /** Without aging, a steady stream of higher-priority work keeps a low-priority task waiting. */
    @Test
    void withoutAgingStrictPriorityWins() throws Exception {
        scheduler = new JobScheduler(1);
        TestSupport.Blockers blockers = new TestSupport.Blockers(scheduler, 1);

        scheduler.submit("old-low", () -> order.add("old-low"), 0);
        Thread.sleep(60);
        for (int i = 0; i < 3; i++) {
            int n = i;
            scheduler.submit("new-high-" + n, () -> order.add("new-high-" + n), 1);
        }
        blockers.release();

        TestSupport.eventually(Duration.ofSeconds(5), () -> order.size() == 4, "all tasks run");
        assertEquals("old-low", order.get(3));
    }

    /**
     * With aging, a task that has waited longer than one aging interval counts as one level
     * higher, so the long-waiting low-priority task now goes before newer priority-1 tasks.
     */
    @Test
    void agingLetsALongWaitingTaskOvertakeNewerHigherPriorityWork() throws Exception {
        scheduler = JobScheduler.builder().workers(1).agingInterval(Duration.ofMillis(20)).build();
        TestSupport.Blockers blockers = new TestSupport.Blockers(scheduler, 1);

        scheduler.submit("old-low", () -> order.add("old-low"), 0);
        Thread.sleep(60); // ~3 aging intervals: effective priority ~3
        for (int i = 0; i < 3; i++) {
            int n = i;
            scheduler.submit("new-high-" + n, () -> order.add("new-high-" + n), 1);
        }
        blockers.release();

        TestSupport.eventually(Duration.ofSeconds(5), () -> order.size() == 4, "all tasks run");
        assertEquals("old-low", order.get(0));
    }

    @Test
    void agingStillRespectsPriorityForTasksThatArrivedTogether() throws Exception {
        scheduler = JobScheduler.builder().workers(1).agingInterval(Duration.ofSeconds(1)).build();
        TestSupport.Blockers blockers = new TestSupport.Blockers(scheduler, 1);
        CountDownLatch done = new CountDownLatch(3);
        for (int priority : new int[] {1, 9, 5}) {
            scheduler.submit("p" + priority, () -> {
                order.add("p" + priority);
                done.countDown();
            }, priority);
        }
        blockers.release();

        done.await(5, TimeUnit.SECONDS);
        assertEquals(List.of("p9", "p5", "p1"), order);
    }
}
