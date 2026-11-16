package com.scheduler;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/**
 * Helpers that make concurrency tests deterministic.
 *
 * <p>The main trick: to test the ORDER in which queued tasks run, first occupy every worker
 * with a "blocker" task and wait until all of them are really running. Then queue the tasks
 * under test (they cannot start yet), and only then release the blockers.
 */
final class TestSupport {

    private TestSupport() {
    }

    /** Occupies workers until {@link #release()} is called. */
    static final class Blockers {
        private final CountDownLatch running;
        private final CountDownLatch release = new CountDownLatch(1);

        Blockers(JobScheduler scheduler, int count) {
            running = new CountDownLatch(count);
            for (int i = 0; i < count; i++) {
                // Very high priority so the blockers are taken before anything else.
                scheduler.submit("blocker-" + i, () -> {
                    running.countDown();
                    awaitQuietly(release);
                }, Integer.MAX_VALUE);
            }
            try {
                assertTrue(running.await(5, TimeUnit.SECONDS), "blockers did not all start");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                fail("interrupted while starting blockers");
            }
        }

        void release() {
            release.countDown();
        }
    }

    /** Poll until the condition holds, failing the test after the timeout. */
    static void eventually(Duration timeout, BooleanSupplier condition, String message) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() - deadline > 0) {
                fail("condition not met within " + timeout + ": " + message);
            }
            sleep(5);
        }
    }

    static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    static long elapsedMillis(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000;
    }

    /** Stop a scheduler at the end of a test, even if the test failed half-way. */
    static void stop(JobScheduler scheduler) throws InterruptedException {
        if (scheduler != null) {
            scheduler.shutdownNow();
            assertTrue(scheduler.awaitTermination(Duration.ofSeconds(5)), "scheduler did not terminate");
        }
    }
}
