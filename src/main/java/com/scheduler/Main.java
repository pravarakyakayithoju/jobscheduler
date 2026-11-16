package com.scheduler;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A guided tour of the scheduler. Run with:
 * <pre>mvn -q compile exec:java</pre>
 * or without Maven:
 * <pre>javac -d out src/main/java/com/scheduler/*.java &amp;&amp; java -cp out com.scheduler.Main</pre>
 */
public class Main {

    public static void main(String[] args) throws Exception {
        try (JobScheduler scheduler = new JobScheduler(3)) {
            demoConcurrency(scheduler);
            demoPriority(scheduler);
            demoDelay(scheduler);
            demoResults(scheduler);
            demoRetry(scheduler);
            demoRecurring(scheduler);

            System.out.println("\n=== Stats ===");
            System.out.println("    " + scheduler.stats());
            System.out.println("\n=== Graceful shutdown (close) ===");
            scheduler.submit("last-task", () -> System.out.println("    -> queued before shutdown, still runs"));
        }
        System.out.println("    -> scheduler closed: every queued task finished first");
    }

    private static void demoConcurrency(JobScheduler scheduler) throws Exception {
        System.out.println("\n=== 1. Concurrent execution: 6 tasks of 500 ms on 3 workers ===");
        long start = System.nanoTime();
        CountDownLatch done = new CountDownLatch(6);
        for (int i = 1; i <= 6; i++) {
            int n = i;
            scheduler.submit("task-" + n, () -> {
                sleep(500);
                System.out.println("    -> task-" + n + " done on " + Thread.currentThread().getName());
                done.countDown();
            });
        }
        done.await();
        System.out.printf("    all 6 finished in %d ms (two rounds of 3, not 6 x 500 ms)%n", elapsedMs(start));
    }

    private static void demoPriority(JobScheduler scheduler) throws Exception {
        System.out.println("\n=== 2. Priority: tasks submitted LOW, then HIGH 50 ms later, then MEDIUM ===");
        // Keep every worker busy so the three tasks queue up and have to be ordered.
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch busy = new CountDownLatch(3);
        for (int i = 0; i < 3; i++) {
            scheduler.submit("blocker-" + i, () -> {
                busy.countDown();
                await(release);
            });
        }
        // Wait until all three workers are really busy. Otherwise LOW (priority 1) would
        // correctly jump ahead of a blocker (priority 0) that has not started yet.
        busy.await();
        CountDownLatch done = new CountDownLatch(3);
        scheduler.submit("LOW", () -> { System.out.println("    -> LOW (1)"); done.countDown(); }, 1);
        sleep(50); // a different millisecond: the original version got the order wrong here
        scheduler.submit("HIGH", () -> { System.out.println("    -> HIGH (10)"); done.countDown(); }, 10);
        scheduler.submit("MEDIUM", () -> { System.out.println("    -> MEDIUM (5)"); done.countDown(); }, 5);
        release.countDown();
        done.await();
    }

    private static void demoDelay(JobScheduler scheduler) throws Exception {
        System.out.println("\n=== 3. Delayed tasks ===");
        long start = System.nanoTime();
        TaskHandle<Void> later = scheduler.schedule("in-1s", () ->
                System.out.println("    -> delayed task ran after " + elapsedMs(start) + " ms"), 0, Duration.ofSeconds(1));
        scheduler.submit("now", () -> System.out.println("    -> immediate task ran after " + elapsedMs(start) + " ms"));
        later.get();
    }

    private static void demoResults(JobScheduler scheduler) throws Exception {
        System.out.println("\n=== 4. Results and cancellation ===");
        TaskHandle<Integer> sum = scheduler.submit("sum", () -> {
            int total = 0;
            for (int i = 1; i <= 100; i++) {
                total += i;
            }
            return total;
        });
        System.out.println("    -> sum of 1..100 = " + sum.get());

        TaskHandle<Void> never = scheduler.schedule("never", () -> System.out.println("    !! should not run"), 0,
                Duration.ofSeconds(10));
        never.cancel(false);
        System.out.println("    -> cancelled a scheduled task: status " + never.status());
    }

    private static void demoRetry(JobScheduler scheduler) throws Exception {
        System.out.println("\n=== 5. Retries with exponential backoff ===");
        AtomicInteger calls = new AtomicInteger();
        long start = System.nanoTime();
        TaskHandle<String> flaky = scheduler.submit(
                TaskOptions.named("flaky-api-call").withRetry(RetryPolicy.exponential(4, Duration.ofMillis(100))),
                () -> {
                    int attempt = calls.incrementAndGet();
                    System.out.println("    attempt " + attempt + " at " + elapsedMs(start) + " ms");
                    if (attempt < 3) {
                        throw new IllegalStateException("service unavailable");
                    }
                    return "ok";
                });
        System.out.println("    -> result: " + flaky.get() + " after " + flaky.attempts() + " attempts (waits of 100, then 200 ms)");

        TaskHandle<Void> broken = scheduler.submit(
                TaskOptions.named("always-broken").withRetry(RetryPolicy.exponential(2, Duration.ofMillis(50))),
                () -> {
                    throw new IllegalStateException("bad input");
                });
        try {
            broken.get();
        } catch (Exception e) {
            System.out.println("    -> gave up: " + e.getCause().getMessage() + "; dead letters: "
                    + scheduler.deadLetters().size());
        }

        scheduler.submit("throws-an-Error", () -> {
            throw new AssertionError("an Error, not an Exception");
        });
        System.out.println("    -> a task threw an Error; the next one still runs: "
                + scheduler.submit("after-error", () -> "yes").get());
    }

    private static void demoRecurring(JobScheduler scheduler) throws Exception {
        System.out.println("\n=== 6. Recurring task every 200 ms, cancelled after ~1 s ===");
        AtomicInteger ticks = new AtomicInteger();
        TaskHandle<Void> heartbeat = scheduler.scheduleAtFixedRate("heartbeat",
                () -> System.out.println("    tick " + ticks.incrementAndGet()), Duration.ZERO, Duration.ofMillis(200));
        sleep(1050);
        heartbeat.cancel(false);
        System.out.println("    -> cancelled after " + heartbeat.completedRuns() + " runs");
    }

    private static long elapsedMs(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000;
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
