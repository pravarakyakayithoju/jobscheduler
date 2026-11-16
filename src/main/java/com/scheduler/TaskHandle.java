package com.scheduler;

import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * What {@code submit} returns: a handle to a task that may not have run yet.
 *
 * <p>Use it to wait for the result ({@link #get()}), wait with a time limit
 * ({@link #get(long, TimeUnit)}), or {@link #cancel(boolean) cancel} the task.
 * It implements {@link Future}, so it works anywhere a Future is expected.
 *
 * <p>Lifecycle:
 * <pre>
 *   PENDING --start--> RUNNING --ok-----> SUCCEEDED
 *      ^                  |  \--error--> FAILED
 *      |                  |
 *      +--- retry or -----+         (cancel from PENDING or RUNNING) --> CANCELLED
 *           next recurring run
 * </pre>
 * SUCCEEDED, FAILED and CANCELLED are final: once there, nothing changes.
 *
 * <p>Thread safety: every state change happens under this handle's own lock. That lock is
 * never held while calling back into the scheduler, so it cannot deadlock with the
 * scheduler's lock.
 */
public final class TaskHandle<T> implements Future<T> {

    /** Where a task is in its lifecycle. */
    public enum Status { PENDING, RUNNING, SUCCEEDED, FAILED, CANCELLED }

    private final String name;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition finished = lock.newCondition();

    // All fields below are guarded by `lock`.
    private Status status = Status.PENDING;
    private T result;
    private Throwable failure;
    /** The worker thread running this task right now, so cancel(true) can interrupt it. */
    private Thread runner;
    private int attempts;
    private long completedRuns;

    /** Set by the scheduler: removes the task from its queues after a cancel. */
    private Runnable onCancel = () -> { };

    TaskHandle(String name) {
        this.name = name;
    }

    public String name() {
        return name;
    }

    public Status status() {
        lock.lock();
        try {
            return status;
        } finally {
            lock.unlock();
        }
    }

    /** Total number of times this task has started (including retries and recurring runs). */
    public int attempts() {
        lock.lock();
        try {
            return attempts;
        } finally {
            lock.unlock();
        }
    }

    /** Successful runs so far. For a one-shot task this is 0 or 1. */
    public long completedRuns() {
        lock.lock();
        try {
            return completedRuns;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Cancel the task.
     *
     * <ul>
     *   <li>If it has not started, it never will.</li>
     *   <li>If it is running and {@code mayInterruptIfRunning} is true, its worker thread is
     *       interrupted. Whether the task actually stops is up to the task: code that blocks
     *       (sleep, wait, I/O) stops with an InterruptedException; a busy loop must check
     *       {@code Thread.currentThread().isInterrupted()} itself.</li>
     *   <li>A recurring task is never scheduled again.</li>
     * </ul>
     *
     * @return false if the task had already finished
     */
    @Override
    public boolean cancel(boolean mayInterruptIfRunning) {
        lock.lock();
        try {
            if (isFinal(status)) {
                return false;
            }
            if (status == Status.RUNNING && mayInterruptIfRunning && runner != null) {
                // Interrupting while holding the lock matters: the worker clears `runner`
                // under this lock when the task ends, so we can never interrupt a thread
                // that has already moved on to a different task.
                runner.interrupt();
            }
            status = Status.CANCELLED;
            finished.signalAll();
        } finally {
            lock.unlock();
        }
        onCancel.run(); // outside our lock: it takes the scheduler's lock
        return true;
    }

    @Override
    public boolean isCancelled() {
        return status() == Status.CANCELLED;
    }

    @Override
    public boolean isDone() {
        return isFinal(status());
    }

    /** Wait until the task finishes and return its result. */
    @Override
    public T get() throws InterruptedException, ExecutionException {
        lock.lock();
        try {
            while (!isFinal(status)) {
                finished.await();
            }
            return report();
        } finally {
            lock.unlock();
        }
    }

    /** Like {@link #get()}, but give up with a {@link TimeoutException} after the timeout. */
    @Override
    public T get(long timeout, TimeUnit unit) throws InterruptedException, ExecutionException, TimeoutException {
        long remaining = unit.toNanos(timeout);
        lock.lock();
        try {
            while (!isFinal(status)) {
                if (remaining <= 0) {
                    throw new TimeoutException("Task '" + name + "' did not finish within " + timeout + " " + unit);
                }
                remaining = finished.awaitNanos(remaining);
            }
            return report();
        } finally {
            lock.unlock();
        }
    }

    @Override
    public String toString() {
        return "TaskHandle{name='" + name + "', status=" + status() + "}";
    }

    // ------------------------------------------------------------------
    // Transitions used by the scheduler (package-private)
    // ------------------------------------------------------------------

    void setOnCancel(Runnable onCancel) {
        this.onCancel = onCancel;
    }

    /** PENDING -> RUNNING. Returns false if the task was cancelled before it could start. */
    boolean tryStart(Thread worker) {
        lock.lock();
        try {
            if (status != Status.PENDING) {
                return false;
            }
            status = Status.RUNNING;
            runner = worker;
            attempts++;
            return true;
        } finally {
            lock.unlock();
        }
    }

    /**
     * RUNNING -> PENDING, before a retry or the next run of a recurring task.
     * Returns false if the task was cancelled while it was running.
     */
    boolean returnToPending(boolean runSucceeded) {
        lock.lock();
        try {
            runner = null;
            if (runSucceeded) {
                completedRuns++;
            }
            if (status != Status.RUNNING) {
                return false;
            }
            status = Status.PENDING;
            return true;
        } finally {
            lock.unlock();
        }
    }

    /** -> SUCCEEDED, unless already final (e.g. cancelled while running: the cancel wins). */
    void succeed(T value) {
        lock.lock();
        try {
            runner = null;
            completedRuns++;
            if (!isFinal(status)) {
                result = value;
                status = Status.SUCCEEDED;
                finished.signalAll();
            }
        } finally {
            lock.unlock();
        }
    }

    /** -> FAILED, unless already final. Returns true if this call made it FAILED. */
    boolean fail(Throwable error) {
        lock.lock();
        try {
            runner = null;
            if (isFinal(status)) {
                return false;
            }
            failure = error;
            status = Status.FAILED;
            finished.signalAll();
            return true;
        } finally {
            lock.unlock();
        }
    }

    /** Cancel on behalf of the scheduler (shutdown); does not call back into the scheduler. */
    boolean cancelQuietly() {
        lock.lock();
        try {
            if (isFinal(status)) {
                return false;
            }
            status = Status.CANCELLED;
            finished.signalAll();
            return true;
        } finally {
            lock.unlock();
        }
    }

    private T report() throws ExecutionException {
        switch (status) {
            case SUCCEEDED:
                return result;
            case FAILED:
                throw new ExecutionException("Task '" + name + "' failed", failure);
            case CANCELLED:
                throw new CancellationException("Task '" + name + "' was cancelled");
            default:
                throw new IllegalStateException("not finished: " + status);
        }
    }

    private static boolean isFinal(Status s) {
        return s == Status.SUCCEEDED || s == Status.FAILED || s == Status.CANCELLED;
    }
}
