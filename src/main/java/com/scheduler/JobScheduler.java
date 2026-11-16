package com.scheduler;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.PriorityQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * A multi-threaded job scheduler built from core Java primitives (no {@code ExecutorService}).
 *
 * <h2>Design</h2>
 * <pre>
 *  submit()/schedule()
 *        |
 *        v
 *  +--------------------+   due time reached   +-----------------------------+
 *  | delayed queue      | -------------------> | ready queue                 | --> worker threads
 *  | min-heap by due    |                      | max-heap by priority,       |
 *  | time               |                      | then submission order (FIFO)|
 *  +--------------------+                      +-----------------------------+
 *        ^                                                   |
 *        +---- retries (with backoff) and recurring runs ----+
 * </pre>
 *
 * <p>Two queues because "when may this run?" and "which of the runnable tasks goes first?"
 * are different questions. A single queue sorted by time first (the original design) lets
 * an older low-priority task beat a newer high-priority one, which is priority inversion.
 *
 * <h2>Concurrency</h2>
 * <ul>
 *   <li>One {@link ReentrantLock} guards both queues and all scheduler state.</li>
 *   <li>Idle workers wait on a {@link Condition}: untimed when nothing is scheduled, or timed
 *       to wake exactly when the earliest delayed task becomes due. No busy-waiting.</li>
 *   <li>Tasks always run outside the lock, so a slow task never blocks other workers.</li>
 *   <li>A task that throws anything, including an {@link Error}, fails that task only;
 *       the worker thread survives.</li>
 *   <li>All timing uses {@link System#nanoTime()}, which is unaffected by changes to the
 *       wall clock, and compares times by subtraction so the values may wrap safely.</li>
 * </ul>
 *
 * <h2>Lifecycle</h2>
 * <ul>
 *   <li>{@link #shutdown()}: refuse new tasks, stop recurring tasks, finish everything
 *       already queued (including pending retries), then let the workers exit.</li>
 *   <li>{@link #shutdownNow()}: refuse new tasks, discard the queue, interrupt running tasks.</li>
 *   <li>{@link #awaitTermination(Duration)}: wait for the workers to exit.</li>
 *   <li>{@link #close()}: shutdown, then wait; usable with try-with-resources.</li>
 * </ul>
 */
public final class JobScheduler implements AutoCloseable {

    private enum RunState { RUNNING, SHUTDOWN, STOP, TERMINATED }

    /** Delays are capped so that nanoTime arithmetic can never overflow (~73 years). */
    private static final long MAX_DELAY_NANOS = Long.MAX_VALUE / 4;

    private final ReentrantLock lock = new ReentrantLock();
    /** Signalled when work may be available or the earliest due time changed. */
    private final Condition workAvailable = lock.newCondition();
    /** Signalled once, when the last worker exits. */
    private final Condition terminated = lock.newCondition();

    // ---- everything below is guarded by `lock` ----
    private final PriorityQueue<ScheduledTask<?>> delayed;
    private final PriorityQueue<ScheduledTask<?>> ready;
    private final Deque<FailedTask> deadLetters = new ArrayDeque<>();
    private RunState runState = RunState.RUNNING;
    private int liveWorkers;
    private int runningTasks;
    private long nextSequence;
    private long submitted;
    private long completed;
    private long failed;
    private long retried;
    private long cancelled;
    private long rejected;
    // ------------------------------------------------

    private final Thread[] workers;
    private final long agingNanos;
    private final int deadLetterCapacity;
    /** Reference point for aging calculations; keeps the numbers small. */
    private final long originNanos = System.nanoTime();

    /** A scheduler with {@code workerCount} threads, no aging, and room for 1000 dead letters. */
    public JobScheduler(int workerCount) {
        this(workerCount, Duration.ZERO, 1000);
    }

    private JobScheduler(int workerCount, Duration agingInterval, int deadLetterCapacity) {
        if (workerCount < 1) {
            throw new IllegalArgumentException("workerCount must be at least 1, was " + workerCount);
        }
        if (agingInterval.isNegative()) {
            throw new IllegalArgumentException("agingInterval must not be negative");
        }
        if (deadLetterCapacity < 0) {
            throw new IllegalArgumentException("deadLetterCapacity must not be negative");
        }
        this.agingNanos = Durations.toNanosSaturated(agingInterval);
        this.deadLetterCapacity = deadLetterCapacity;
        this.delayed = new PriorityQueue<>(JobScheduler::compareDueTime);
        this.ready = new PriorityQueue<>(this::compareReady);
        this.workers = new Thread[workerCount];
        this.liveWorkers = workerCount;
        for (int i = 0; i < workerCount; i++) {
            workers[i] = new Thread(this::workerLoop, "scheduler-worker-" + i);
        }
        // Started last, after every field is assigned. Thread.start() guarantees the new
        // threads see all writes made before it (a happens-before edge).
        for (Thread worker : workers) {
            worker.start();
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    /** Optional settings. {@code JobScheduler.builder().workers(4).agingInterval(...).build()} */
    public static final class Builder {
        private int workers = Runtime.getRuntime().availableProcessors();
        private Duration agingInterval = Duration.ZERO;
        private int deadLetterCapacity = 1000;

        private Builder() {
        }

        /** Number of worker threads. Defaults to the number of CPU cores. */
        public Builder workers(int workers) {
            this.workers = workers;
            return this;
        }

        /**
         * Starvation protection. A task that has been ready for one {@code agingInterval}
         * counts as one priority level higher, two intervals as two levels, and so on, so a
         * steady stream of high-priority work cannot keep a low-priority task waiting forever.
         * {@link Duration#ZERO} (the default) turns aging off: strict priority.
         */
        public Builder agingInterval(Duration agingInterval) {
            this.agingInterval = Objects.requireNonNull(agingInterval, "agingInterval");
            return this;
        }

        /** How many permanently failed tasks to remember (oldest dropped first). */
        public Builder deadLetterCapacity(int capacity) {
            this.deadLetterCapacity = capacity;
            return this;
        }

        public JobScheduler build() {
            return new JobScheduler(workers, agingInterval, deadLetterCapacity);
        }
    }

    // ==================================================================
    // Submitting work
    // ==================================================================

    /** Run as soon as a worker is free, at priority 0. */
    public TaskHandle<Void> submit(String name, Runnable work) {
        return submit(TaskOptions.named(name), work);
    }

    /** Run as soon as a worker is free. Higher priority runs first. */
    public TaskHandle<Void> submit(String name, Runnable work, int priority) {
        return submit(TaskOptions.named(name).withPriority(priority), work);
    }

    /** Run a task that produces a result; read it with {@code handle.get()}. */
    public <T> TaskHandle<T> submit(String name, Callable<T> work) {
        return submit(TaskOptions.named(name), work);
    }

    /** Run once, no earlier than {@code delay} from now. */
    public TaskHandle<Void> schedule(String name, Runnable work, int priority, Duration delay) {
        return submit(TaskOptions.named(name).withPriority(priority).withDelay(delay), work);
    }

    public TaskHandle<Void> submit(TaskOptions options, Runnable work) {
        Objects.requireNonNull(work, "work");
        return submit(options, asCallable(work));
    }

    /** The general form: every other submit/schedule method ends up here. */
    public <T> TaskHandle<T> submit(TaskOptions options, Callable<T> work) {
        Objects.requireNonNull(options, "options");
        Objects.requireNonNull(work, "work");
        return enqueueNew(new ScheduledTask<>(options, work, null));
    }

    /**
     * Run every {@code period}, measured from start to start ("every 10 seconds"), after
     * {@code initialDelay}. If a run takes longer than the period, the missed starts are
     * skipped rather than run back to back to catch up.
     *
     * <p>A run that fails (after any retries in the options) stops the schedule, and the
     * handle reports the failure. Cancel the handle to stop it yourself.
     */
    public TaskHandle<Void> scheduleAtFixedRate(String name, Runnable work, Duration initialDelay, Duration period) {
        return scheduleRecurring(TaskOptions.named(name).withDelay(initialDelay), work, Recurrence.Kind.FIXED_RATE, period);
    }

    public TaskHandle<Void> scheduleAtFixedRate(TaskOptions options, Runnable work, Duration period) {
        return scheduleRecurring(options, work, Recurrence.Kind.FIXED_RATE, period);
    }

    /**
     * Run repeatedly with {@code delay} between the end of one run and the start of the next
     * ("wait 10 seconds after finishing"). Runs can never overlap or pile up.
     */
    public TaskHandle<Void> scheduleWithFixedDelay(String name, Runnable work, Duration initialDelay, Duration delay) {
        return scheduleRecurring(TaskOptions.named(name).withDelay(initialDelay), work, Recurrence.Kind.FIXED_DELAY, delay);
    }

    public TaskHandle<Void> scheduleWithFixedDelay(TaskOptions options, Runnable work, Duration delay) {
        return scheduleRecurring(options, work, Recurrence.Kind.FIXED_DELAY, delay);
    }

    private TaskHandle<Void> scheduleRecurring(TaskOptions options, Runnable work, Recurrence.Kind kind, Duration period) {
        Objects.requireNonNull(options, "options");
        Objects.requireNonNull(work, "work");
        Objects.requireNonNull(period, "period");
        if (period.isNegative() || period.isZero()) {
            throw new IllegalArgumentException("period must be positive, was " + period);
        }
        Recurrence recurrence = new Recurrence(kind, Math.min(Durations.toNanosSaturated(period), MAX_DELAY_NANOS));
        return enqueueNew(new ScheduledTask<>(options, asCallable(work), recurrence));
    }

    private static Callable<Void> asCallable(Runnable work) {
        return () -> {
            work.run();
            return null;
        };
    }

    private <T> TaskHandle<T> enqueueNew(ScheduledTask<T> task) {
        task.handle.setOnCancel(() -> onCancelled(task));
        lock.lock();
        try {
            if (runState != RunState.RUNNING) {
                rejected++;
                throw new RejectedExecutionException(
                        "Scheduler is shut down; task '" + task.name + "' was not accepted");
            }
            submitted++;
            task.dueAt = System.nanoTime() + Math.min(Durations.toNanosSaturated(task.initialDelay), MAX_DELAY_NANOS);
            insert(task);
        } finally {
            lock.unlock();
        }
        return task.handle;
    }

    /** Put a task in the right queue and wake a worker if needed. Caller holds the lock. */
    private void insert(ScheduledTask<?> task) {
        if (task.handle.isCancelled()) {
            return;
        }
        task.sequence = nextSequence++;
        if (task.dueAt - System.nanoTime() <= 0) {
            ready.add(task);
            workAvailable.signal();
        } else {
            delayed.add(task);
            // A new earliest due time: wake a worker so it re-computes how long to sleep.
            if (delayed.peek() == task) {
                workAvailable.signal();
            }
        }
    }

    /** Called (without the handle's lock held) after a handle is cancelled by the caller. */
    private void onCancelled(ScheduledTask<?> task) {
        lock.lock();
        try {
            cancelled++;
            if (!ready.remove(task)) {
                delayed.remove(task);
            }
        } finally {
            lock.unlock();
        }
    }

    // ==================================================================
    // Workers
    // ==================================================================

    private void workerLoop() {
        try {
            ScheduledTask<?> task;
            while ((task = takeTask()) != null) {
                runTask(task);
            }
        } finally {
            lock.lock();
            try {
                liveWorkers--;
                if (liveWorkers == 0 && runState != RunState.RUNNING) {
                    runState = RunState.TERMINATED;
                    terminated.signalAll();
                }
            } finally {
                lock.unlock();
            }
        }
    }

    /**
     * Block until there is a task to run, or return null when this worker should exit.
     * This is the heart of the scheduler.
     */
    private ScheduledTask<?> takeTask() {
        lock.lock();
        try {
            while (true) {
                if (runState == RunState.STOP) {
                    return null;
                }
                long now = System.nanoTime();
                promoteDueTasks(now);

                ScheduledTask<?> task = pollReady();
                if (task != null) {
                    runningTasks++;
                    // Pass the baton: more work is ready, or someone has to keep timing the
                    // delayed queue now that this worker is leaving to run a task.
                    if (!ready.isEmpty() || !delayed.isEmpty()) {
                        workAvailable.signal();
                    }
                    return task;
                }

                // After shutdown, exit once nothing is left to run. A task that is running
                // right now and fails will put its retry in `delayed` before its own worker
                // comes back here, so that worker stays to run it.
                if (runState == RunState.SHUTDOWN && delayed.isEmpty()) {
                    workAvailable.signalAll();
                    return null;
                }

                try {
                    ScheduledTask<?> next = delayed.peek();
                    if (next == null) {
                        workAvailable.await();
                    } else {
                        workAvailable.awaitNanos(next.dueAt - now);
                    }
                } catch (InterruptedException e) {
                    // Idle workers are only interrupted by shutdownNow(), and the state is
                    // re-checked at the top of the loop. Await already cleared the flag.
                }
            }
        } finally {
            lock.unlock();
        }
    }

    /** Move every delayed task whose time has come into the ready queue. Caller holds the lock. */
    private void promoteDueTasks(long now) {
        ScheduledTask<?> head;
        while ((head = delayed.peek()) != null && head.dueAt - now <= 0) {
            delayed.poll();
            if (!head.handle.isCancelled()) {
                ready.add(head);
            }
        }
    }

    private ScheduledTask<?> pollReady() {
        ScheduledTask<?> task;
        while ((task = ready.poll()) != null) {
            if (!task.handle.isCancelled()) {
                return task;
            }
        }
        return null;
    }

    private <T> void runTask(ScheduledTask<T> task) {
        try {
            if (!task.handle.tryStart(Thread.currentThread())) {
                return; // cancelled between being dequeued and starting
            }
            task.attemptsThisRun++;

            T result = null;
            Throwable failure = null;
            try {
                result = task.work.call();
            } catch (Throwable t) {
                // Throwable, not Exception: an Error thrown by one task must not kill the
                // worker thread and silently shrink the pool.
                failure = t;
            }

            if (failure == null) {
                onSuccess(task, result);
            } else {
                onFailure(task, failure);
            }
        } finally {
            // A cancel(true) aimed at this task may have left the interrupt flag set; clear it
            // so it cannot leak into the next task. shutdownNow() is detected via the run state.
            Thread.interrupted();
            lock.lock();
            try {
                runningTasks--;
            } finally {
                lock.unlock();
            }
        }
    }

    private <T> void onSuccess(ScheduledTask<T> task, T result) {
        if (task.recurrence == null) {
            task.handle.succeed(result);
            countCompleted();
            return;
        }

        // A recurring task: plan the next run.
        if (!task.handle.returnToPending(true)) {
            countCompleted();
            return; // cancelled while running
        }
        task.attemptsThisRun = 0;
        lock.lock();
        try {
            completed++;
            if (runState != RunState.RUNNING) {
                // Recurring tasks stop at shutdown; otherwise the scheduler would never drain.
                if (task.handle.cancelQuietly()) {
                    cancelled++;
                }
                return;
            }
            long now = System.nanoTime();
            long period = task.recurrence.periodNanos();
            if (task.recurrence.kind() == Recurrence.Kind.FIXED_DELAY) {
                task.dueAt = now + period;
            } else {
                long next = task.dueAt + period;
                if (next - now <= 0) {
                    long missed = (now - task.dueAt) / period;
                    next = task.dueAt + (missed + 1) * period;
                }
                task.dueAt = next;
            }
            insert(task);
        } finally {
            lock.unlock();
        }
    }

    private <T> void onFailure(ScheduledTask<T> task, Throwable failure) {
        if (task.handle.isCancelled()) {
            task.handle.fail(failure); // only clears the runner; the cancel stands
            return;
        }

        boolean attemptsLeft = task.attemptsThisRun < task.retry.maxAttempts();
        if (attemptsLeft && task.handle.returnToPending(false)) {
            lock.lock();
            try {
                if (runState != RunState.STOP) {
                    retried++;
                    long backoff = Durations.toNanosSaturated(task.retry.backoffAfter(task.attemptsThisRun));
                    task.dueAt = System.nanoTime() + Math.min(backoff, MAX_DELAY_NANOS);
                    insert(task);
                    return;
                }
            } finally {
                lock.unlock();
            }
        }

        if (task.handle.fail(failure)) {
            lock.lock();
            try {
                failed++;
                if (deadLetterCapacity > 0) {
                    if (deadLetters.size() == deadLetterCapacity) {
                        deadLetters.removeFirst();
                    }
                    deadLetters.addLast(new FailedTask(task.name, task.handle.attempts(), failure, Instant.now()));
                }
            } finally {
                lock.unlock();
            }
        }
    }

    private void countCompleted() {
        lock.lock();
        try {
            completed++;
        } finally {
            lock.unlock();
        }
    }

    // ==================================================================
    // Shutdown
    // ==================================================================

    /**
     * Stop accepting tasks and let the queue drain. Tasks already submitted, including delayed
     * ones and pending retries, still run; recurring tasks are cancelled. Returns immediately;
     * use {@link #awaitTermination(Duration)} to wait.
     */
    public void shutdown() {
        List<ScheduledTask<?>> recurring = new ArrayList<>();
        lock.lock();
        try {
            if (runState == RunState.RUNNING) {
                runState = RunState.SHUTDOWN;
                removeRecurring(ready, recurring);
                removeRecurring(delayed, recurring);
            }
            workAvailable.signalAll();
        } finally {
            lock.unlock();
        }
        cancelAll(recurring);
    }

    /**
     * Stop now: refuse new tasks, remove every queued task, and interrupt running ones.
     *
     * @return handles of the tasks that were queued and will now never run (all cancelled)
     */
    public List<TaskHandle<?>> shutdownNow() {
        List<ScheduledTask<?>> drained = new ArrayList<>();
        lock.lock();
        try {
            if (runState == RunState.RUNNING || runState == RunState.SHUTDOWN) {
                runState = RunState.STOP;
            }
            drained.addAll(ready);
            drained.addAll(delayed);
            ready.clear();
            delayed.clear();
            for (Thread worker : workers) {
                worker.interrupt();
            }
            workAvailable.signalAll();
        } finally {
            lock.unlock();
        }
        return cancelAll(drained);
    }

    /**
     * Wait until every worker has exited (after a shutdown).
     *
     * @return true if terminated, false if the timeout passed first
     */
    public boolean awaitTermination(Duration timeout) throws InterruptedException {
        long remaining = Durations.toNanosSaturated(timeout);
        lock.lock();
        try {
            while (runState != RunState.TERMINATED) {
                if (remaining <= 0) {
                    return false;
                }
                remaining = terminated.awaitNanos(remaining);
            }
            return true;
        } finally {
            lock.unlock();
        }
    }

    /**
     * {@link #shutdown()} and wait for termination. If the waiting thread is interrupted,
     * escalate to {@link #shutdownNow()}, keep waiting, and restore the interrupt flag.
     */
    @Override
    public void close() {
        shutdown();
        boolean interrupted = false;
        while (!isTerminated()) {
            try {
                awaitTermination(Duration.ofDays(1));
            } catch (InterruptedException e) {
                if (!interrupted) {
                    shutdownNow();
                    interrupted = true;
                }
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    public boolean isShutdown() {
        lock.lock();
        try {
            return runState != RunState.RUNNING;
        } finally {
            lock.unlock();
        }
    }

    public boolean isTerminated() {
        lock.lock();
        try {
            return runState == RunState.TERMINATED;
        } finally {
            lock.unlock();
        }
    }

    // ==================================================================
    // Observability
    // ==================================================================

    public SchedulerStats stats() {
        lock.lock();
        try {
            return new SchedulerStats(liveWorkers, submitted, completed, failed, retried, cancelled,
                    rejected, ready.size() + delayed.size(), runningTasks);
        } finally {
            lock.unlock();
        }
    }

    /** Tasks that failed on every attempt, oldest first. */
    public List<FailedTask> deadLetters() {
        lock.lock();
        try {
            return List.copyOf(deadLetters);
        } finally {
            lock.unlock();
        }
    }

    // ==================================================================
    // Internals
    // ==================================================================

    private static void removeRecurring(PriorityQueue<ScheduledTask<?>> queue, List<ScheduledTask<?>> out) {
        Iterator<ScheduledTask<?>> it = queue.iterator();
        while (it.hasNext()) {
            ScheduledTask<?> task = it.next();
            if (task.recurrence != null) {
                it.remove();
                out.add(task);
            }
        }
    }

    /** Cancel tasks on the scheduler's behalf. Called without the lock held. */
    private List<TaskHandle<?>> cancelAll(List<ScheduledTask<?>> tasks) {
        List<TaskHandle<?>> handles = new ArrayList<>();
        int count = 0;
        for (ScheduledTask<?> task : tasks) {
            if (task.handle.cancelQuietly()) {
                handles.add(task.handle);
                count++;
            }
        }
        if (count > 0) {
            lock.lock();
            try {
                cancelled += count;
            } finally {
                lock.unlock();
            }
        }
        return handles;
    }

    /** Earliest due time first; equal times in submission order. */
    private static int compareDueTime(ScheduledTask<?> a, ScheduledTask<?> b) {
        int byTime = Long.signum(a.dueAt - b.dueAt); // subtraction: safe if nanoTime wraps
        return byTime != 0 ? byTime : Long.compare(a.sequence, b.sequence);
    }

    /**
     * Which ready task runs first.
     *
     * <p>Without aging: higher priority first, then FIFO.
     *
     * <p>With aging, a task's effective priority is
     * {@code priority + (now - readySince) / agingInterval}. Comparing two tasks,
     * {@code now} cancels out, so the order depends only on
     * {@code priority * agingInterval - readySince}, a value that never changes. That
     * keeps the heap valid without ever re-sorting it.
     */
    private int compareReady(ScheduledTask<?> a, ScheduledTask<?> b) {
        int c;
        if (agingNanos > 0) {
            c = Long.compare(agingKey(b), agingKey(a));
        } else {
            c = Integer.compare(b.priority, a.priority);
        }
        return c != 0 ? c : Long.compare(a.sequence, b.sequence);
    }

    private long agingKey(ScheduledTask<?> task) {
        long boost = saturatingMultiply(task.priority, agingNanos);
        long readySince = task.dueAt - originNanos; // a task is ready from its due time
        return saturatingSubtract(boost, readySince);
    }

    private static long saturatingMultiply(long a, long b) {
        long high = Math.multiplyHigh(a, b);
        long low = a * b;
        if ((high == 0 && low >= 0) || (high == -1 && low < 0)) {
            return low;
        }
        return (a < 0) == (b < 0) ? Long.MAX_VALUE : Long.MIN_VALUE;
    }

    private static long saturatingSubtract(long a, long b) {
        long r = a - b;
        // Overflow happened if a and b have different signs and r's sign differs from a's.
        if (((a ^ b) & (a ^ r)) < 0) {
            return a < 0 ? Long.MIN_VALUE : Long.MAX_VALUE;
        }
        return r;
    }

    private record Recurrence(Kind kind, long periodNanos) {
        enum Kind { FIXED_RATE, FIXED_DELAY }
    }

    /**
     * One submitted task as the scheduler sees it.
     *
     * <p>{@code dueAt} and {@code sequence} are changed only under the scheduler lock.
     * {@code attemptsThisRun} is changed only by the worker currently running the task;
     * the next worker sees the update because the task is handed over through the lock.
     */
    private static final class ScheduledTask<T> {
        final String name;
        final int priority;
        final Duration initialDelay;
        final RetryPolicy retry;
        final Callable<T> work;
        final Recurrence recurrence;
        final TaskHandle<T> handle;

        long dueAt;
        long sequence;
        /** Attempts of the current run (reset after each successful recurring run). */
        int attemptsThisRun;

        ScheduledTask(TaskOptions options, Callable<T> work, Recurrence recurrence) {
            this.name = options.name();
            this.priority = options.priority();
            this.initialDelay = options.delay();
            this.retry = options.retry();
            this.work = work;
            this.recurrence = recurrence;
            this.handle = new TaskHandle<>(options.name());
        }

        @Override
        public String toString() {
            return "ScheduledTask{" + name + ", priority=" + priority + "}";
        }
    }
}
