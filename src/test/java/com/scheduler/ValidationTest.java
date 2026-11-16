package com.scheduler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.concurrent.Callable;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class ValidationTest {

    private JobScheduler scheduler;

    @AfterEach
    void tearDown() throws InterruptedException {
        TestSupport.stop(scheduler);
    }

    @Test
    void poolNeedsAtLeastOneWorker() {
        assertThrows(IllegalArgumentException.class, () -> new JobScheduler(0));
        assertThrows(IllegalArgumentException.class, () -> JobScheduler.builder().workers(-1).build());
    }

    @Test
    void rejectsBadArguments() {
        scheduler = new JobScheduler(1);
        assertThrows(NullPointerException.class, () -> scheduler.submit("x", (Runnable) null));
        assertThrows(NullPointerException.class, () -> scheduler.submit("x", (Callable<String>) null));
        assertThrows(NullPointerException.class, () -> scheduler.submit((String) null, () -> { }));
        assertThrows(IllegalArgumentException.class,
                () -> scheduler.schedule("x", () -> { }, 0, Duration.ofMillis(-1)));
        assertThrows(IllegalArgumentException.class,
                () -> JobScheduler.builder().agingInterval(Duration.ofMillis(-1)).build());
    }

    /** A huge delay must be accepted without arithmetic overflow and simply never come due. */
    @Test
    void enormousDelayDoesNotOverflow() throws Exception {
        scheduler = new JobScheduler(1);
        TaskHandle<Void> far = scheduler.schedule("far", () -> { }, 0, Duration.ofDays(365L * 1_000_000));
        assertEquals("ok", scheduler.submit("now", () -> "ok").get());
        assertEquals(TaskHandle.Status.PENDING, far.status());
    }

    @Test
    void enormousPeriodsTimeoutsAndBackoffsDoNotOverflow() throws Exception {
        Duration forever = Duration.ofDays(365L * 1_000_000);
        scheduler = JobScheduler.builder().workers(1).agingInterval(forever).build();

        TaskHandle<Void> recurring = scheduler.scheduleAtFixedRate("rare", () -> { }, Duration.ZERO, forever);
        TestSupport.eventually(Duration.ofSeconds(5), () -> recurring.completedRuns() == 1, "first run happens");

        RetryPolicy patient = new RetryPolicy(3, forever, 2.0, forever);
        assertEquals(forever, patient.backoffAfter(2));

        scheduler.shutdown();
        assertTrue(scheduler.awaitTermination(forever));
    }

    @Test
    void extremePrioritiesWithAgingDoNotOverflow() throws Exception {
        scheduler = JobScheduler.builder().workers(1).agingInterval(Duration.ofSeconds(1)).build();
        TestSupport.Blockers blockers = new TestSupport.Blockers(scheduler, 1);
        StringBuilder order = new StringBuilder();
        scheduler.submit("min", () -> order.append("min "), Integer.MIN_VALUE);
        scheduler.submit("max", () -> order.append("max "), Integer.MAX_VALUE - 1);
        TaskHandle<Void> last = scheduler.submit("zero", () -> order.append("zero "), 0);
        blockers.release();

        scheduler.shutdown();
        assertTrue(scheduler.awaitTermination(Duration.ofSeconds(5)));
        assertEquals("max zero min", order.toString().trim());
        assertEquals(TaskHandle.Status.SUCCEEDED, last.status());
    }
}
