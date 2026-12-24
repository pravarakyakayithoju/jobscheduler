package com.scheduler;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.PriorityBlockingQueue;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Measures the scheduler's own overhead: 8 threads submit 1,000,000 tasks with random
 * priorities to 4 workers. Each task only adds one to a counter, so nearly all the time is
 * spent on queueing, locking and waking workers. The same work is then given to the JDK's
 * thread pool with a priority queue, for comparison. Run with:
 * <pre>javac -d out src/main/java/com/scheduler/*.java &amp;&amp; java -cp out com.scheduler.Benchmark</pre>
 */
public class Benchmark {

    private static final int PRODUCERS = 8;
    private static final int WORKERS = 4;
    private static final int TASKS = 1_000_000;
    /** The JVM compiles hot code while it runs, so the first rounds are slower and are not counted. */
    private static final int WARM_UP_ROUNDS = 5;
    private static final int ROUNDS = 15;

    public static void main(String[] args) throws Exception {
        report("JobScheduler", Benchmark::runScheduler);
        report("JDK ThreadPoolExecutor", Benchmark::runJdkPool);
    }

    /** Hands one task to whichever pool is being measured. */
    private interface Submitter {
        void submit(Runnable work, int priority);
    }

    private interface Round {
        double millis() throws Exception;
    }

    private static double runScheduler() throws Exception {
        JobScheduler scheduler = new JobScheduler(WORKERS);
        return time((work, priority) -> scheduler.submit("task", work, priority), () -> {
            scheduler.shutdown();
            return scheduler.awaitTermination(Duration.ofMinutes(1));
        });
    }

    private static double runJdkPool() throws Exception {
        AtomicLong sequence = new AtomicLong();
        ThreadPoolExecutor pool = new ThreadPoolExecutor(
                WORKERS, WORKERS, 0, TimeUnit.SECONDS, new PriorityBlockingQueue<>());
        return time((work, priority) -> pool.execute(new Prioritized(priority, sequence.incrementAndGet(), work)), () -> {
            pool.shutdown();
            return pool.awaitTermination(1, TimeUnit.MINUTES);
        });
    }

    /** Times one round, from the first submit until the last task has finished. */
    private static double time(Submitter submitter, Callable<Boolean> finish) throws Exception {
        AtomicIntegerArray runs = new AtomicIntegerArray(TASKS);
        CountDownLatch go = new CountDownLatch(1);
        int perProducer = TASKS / PRODUCERS;
        List<Thread> producers = new ArrayList<>();
        for (int p = 0; p < PRODUCERS; p++) {
            int base = p * perProducer;
            Thread producer = new Thread(() -> {
                try {
                    go.await();
                } catch (InterruptedException e) {
                    return;
                }
                ThreadLocalRandom random = ThreadLocalRandom.current();
                for (int i = 0; i < perProducer; i++) {
                    int id = base + i;
                    submitter.submit(() -> runs.incrementAndGet(id), random.nextInt(10));
                }
            });
            producer.start();
            producers.add(producer);
        }

        long start = System.nanoTime();
        go.countDown();
        for (Thread producer : producers) {
            producer.join();
        }
        if (!finish.call()) {
            throw new IllegalStateException("did not finish in time");
        }
        double millis = (System.nanoTime() - start) / 1e6;

        for (int i = 0; i < TASKS; i++) {
            if (runs.get(i) != 1) {
                throw new IllegalStateException("task " + i + " ran " + runs.get(i) + " times");
            }
        }
        return millis;
    }

    private static void report(String name, Round round) throws Exception {
        for (int i = 0; i < WARM_UP_ROUNDS; i++) {
            round.millis();
        }
        double[] millis = new double[ROUNDS];
        for (int i = 0; i < ROUNDS; i++) {
            millis[i] = round.millis();
        }
        Arrays.sort(millis);
        double median = millis[ROUNDS / 2];
        System.out.printf("%-24s %,d tasks: median %,.0f ms (fastest %,.0f, slowest %,.0f), about %,d tasks per second%n",
                name, TASKS, median, millis[0], millis[ROUNDS - 1], Math.round(TASKS / median) * 1000L);
    }

    /** Highest priority first, then first in, first out: the same order the scheduler uses. */
    private record Prioritized(int priority, long sequence, Runnable work) implements Runnable, Comparable<Prioritized> {
        @Override
        public void run() {
            work.run();
        }

        @Override
        public int compareTo(Prioritized other) {
            int byPriority = Integer.compare(other.priority, priority);
            return byPriority != 0 ? byPriority : Long.compare(sequence, other.sequence);
        }
    }
}
