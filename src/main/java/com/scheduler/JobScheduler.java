package com.scheduler;

import java.util.PriorityQueue;

/**
 * A multi-threaded job scheduler (thread pool) that executes tasks
 * concurrently using a fixed number of worker threads.
 *
 * KEY CONCURRENCY CONCEPTS DEMONSTRATED:
 *
 * 1. THREAD POOL: a fixed set of worker threads reused across many tasks,
 *    instead of creating one thread per task (which is expensive).
 *
 * 2. THREAD-SAFE QUEUE: all access to the shared task queue is guarded by
 *    a lock (the `lock` object) so multiple workers never corrupt it.
 *
 * 3. PRODUCER-CONSUMER PATTERN: submit() produces tasks; worker threads
 *    consume them. They coordinate through the shared queue.
 *
 * 4. NO BUSY-WAITING: when no task is ready, workers call lock.wait(),
 *    which releases the lock and sleeps until notified -- using ~0% CPU
 *    instead of spinning in a loop.
 *
 * 5. PRIORITY + SCHEDULING: a PriorityQueue orders tasks by execution
 *    time and priority, so urgent and due tasks run first.
 */
public class JobScheduler {

    private final PriorityQueue<Task> taskQueue = new PriorityQueue<>();
    private final Thread[] workers;
    private final Object lock = new Object();   // guards taskQueue + signals workers
    private volatile boolean running = true;     // volatile: visible across threads

    /**
     * Creates the scheduler with a fixed number of worker threads.
     * @param poolSize number of concurrent worker threads
     */
    public JobScheduler(int poolSize) {
        workers = new Thread[poolSize];
        for (int i = 0; i < poolSize; i++) {
            final int workerId = i;
            workers[i] = new Thread(() -> workerLoop(workerId), "Worker-" + i);
            workers[i].start();
        }
        System.out.println("[Scheduler] Started with " + poolSize + " worker threads.");
    }

    /** Submit a task to run as soon as a worker is free (default priority 0). */
    public void submit(String name, Runnable work) {
        submit(name, work, 0);
    }

    /** Submit a task with a given priority (higher = runs sooner). */
    public void submit(String name, Runnable work, int priority) {
        addTask(new Task(name, work, priority, System.currentTimeMillis()));
    }

    /** Schedule a task to run after a delay (in milliseconds). */
    public void schedule(String name, Runnable work, int priority, long delayMillis) {
        long executeAt = System.currentTimeMillis() + delayMillis;
        addTask(new Task(name, work, priority, executeAt));
    }

    /**
     * Adds a task to the shared queue in a thread-safe way and wakes a worker.
     * synchronized(lock) ensures only one thread modifies the queue at a time.
     */
    private void addTask(Task task) {
        synchronized (lock) {
            taskQueue.offer(task);
            lock.notify();   // wake one waiting worker to check the queue
        }
    }

    /**
     * The loop each worker thread runs forever (until shutdown).
     * This is the heart of the concurrency logic.
     */
    private void workerLoop(int workerId) {
        while (running) {
            Task task = null;
            synchronized (lock) {
                // Wait until there is a task that is ready to run.
                while (running && !hasReadyTask()) {
                    try {
                        Task next = taskQueue.peek();
                        if (next == null) {
                            // Queue empty: sleep until a new task arrives.
                            lock.wait();
                        } else {
                            // A task exists but is scheduled for the future:
                            // sleep only until its execution time.
                            long waitTime = next.getExecuteAt() - System.currentTimeMillis();
                            if (waitTime > 0) {
                                lock.wait(waitTime);
                            }
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
                if (!running) {
                    return;
                }
                // A ready task exists: take it off the queue.
                task = taskQueue.poll();
            }

            // IMPORTANT: run the task OUTSIDE the lock, so other workers
            // can grab tasks concurrently instead of waiting for this one.
            if (task != null) {
                runTask(workerId, task);
            }
        }
    }

    /** Returns true if the highest-priority task is ready to run now. */
    private boolean hasReadyTask() {
        Task next = taskQueue.peek();
        return next != null && next.getExecuteAt() <= System.currentTimeMillis();
    }

    /** Executes one task, catching any exception so a worker never dies. */
    private void runTask(int workerId, Task task) {
        try {
            System.out.println("[Worker-" + workerId + "] running " + task.getName()
                    + " (priority=" + task.getPriority() + ")");
            task.run();
        } catch (Exception e) {
            System.out.println("[Worker-" + workerId + "] task " + task.getName()
                    + " failed: " + e.getMessage());
        }
    }

    /**
     * Gracefully shuts down: stop accepting work, wake all workers,
     * and wait for their threads to finish.
     */
    public void shutdown() {
        System.out.println("[Scheduler] Shutting down...");
        running = false;
        synchronized (lock) {
            lock.notifyAll();   // wake every worker so they can exit
        }
        for (Thread worker : workers) {
            try {
                worker.join();   // wait for each worker thread to finish
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        System.out.println("[Scheduler] All workers stopped.");
    }
}
