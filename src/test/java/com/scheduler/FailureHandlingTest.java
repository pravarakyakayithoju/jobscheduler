package com.scheduler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(10)
class FailureHandlingTest {

    private JobScheduler scheduler;

    @AfterEach
    void tearDown() throws InterruptedException {
        TestSupport.stop(scheduler);
    }

    /**
     * Regression test for the original bug: only Exception was caught, so a task throwing
     * an Error killed its worker thread. With one worker, nothing ever ran again.
     */
    @Test
    void workerSurvivesATaskThatThrowsAnError() throws Exception {
        scheduler = new JobScheduler(1);
        TaskHandle<Void> bad = scheduler.submit("error", () -> {
            throw new AssertionError("not an Exception");
        });

        ExecutionException e = assertThrows(ExecutionException.class, () -> bad.get(5, TimeUnit.SECONDS));
        assertEquals(AssertionError.class, e.getCause().getClass());
        assertEquals("still alive", scheduler.submit("next", () -> "still alive").get(5, TimeUnit.SECONDS));
        assertEquals(1, scheduler.stats().workers());
    }

    @Test
    void poolStaysFullAfterManyFailures() throws Exception {
        scheduler = new JobScheduler(2);
        for (int i = 0; i < 200; i++) {
            if (i % 2 == 0) {
                scheduler.submit("error-" + i, () -> {
                    throw new StackOverflowError("simulated");
                });
            } else {
                scheduler.submit("exception-" + i, () -> {
                    throw new IllegalStateException("simulated");
                });
            }
        }

        assertEquals(7, scheduler.submit("after", () -> 7).get(5, TimeUnit.SECONDS));
        TestSupport.eventually(java.time.Duration.ofSeconds(5), () -> scheduler.stats().failed() == 200,
                "all 200 failures counted");
        assertEquals(2, scheduler.stats().workers());
    }

    @Test
    void failuresWithoutRetriesAreDeadLettered() throws Exception {
        scheduler = new JobScheduler(1);
        TaskHandle<Void> handle = scheduler.submit("broken", () -> {
            throw new IllegalStateException("bad input");
        });
        assertThrows(ExecutionException.class, () -> handle.get(5, TimeUnit.SECONDS));

        TestSupport.eventually(java.time.Duration.ofSeconds(5), () -> scheduler.deadLetters().size() == 1,
                "dead letter recorded");
        FailedTask dead = scheduler.deadLetters().get(0);
        assertEquals("broken", dead.name());
        assertEquals(1, dead.attempts());
        assertEquals("bad input", dead.error().getMessage());
    }

    @Test
    void deadLetterListIsBounded() throws Exception {
        scheduler = JobScheduler.builder().workers(1).deadLetterCapacity(3).build();
        for (int i = 0; i < 5; i++) {
            int n = i;
            scheduler.submit("fail-" + n, () -> {
                throw new IllegalStateException("x");
            });
        }
        scheduler.submit("marker", () -> { }).get(5, TimeUnit.SECONDS);

        TestSupport.eventually(java.time.Duration.ofSeconds(5), () -> scheduler.stats().failed() == 5,
                "five failures counted");
        assertEquals(3, scheduler.deadLetters().size());
        assertEquals("fail-2", scheduler.deadLetters().get(0).name(), "oldest entries are dropped first");
    }
}
