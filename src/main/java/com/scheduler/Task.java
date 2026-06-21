package com.scheduler;

/**
 * Represents a unit of work submitted to the scheduler.
 *
 * Implements Comparable so the priority queue can order tasks:
 * higher priority value = runs sooner. For scheduled tasks, the
 * executeAt timestamp is used as a tie-breaker / delay mechanism.
 */
public class Task implements Comparable<Task> {

    private final String name;
    private final Runnable work;       // the actual code to run
    private final int priority;        // higher = more important
    private final long executeAt;      // epoch millis: when it may run (for delayed tasks)

    public Task(String name, Runnable work, int priority, long executeAt) {
        this.name = name;
        this.work = work;
        this.priority = priority;
        this.executeAt = executeAt;
    }

    public String getName() {
        return name;
    }

    public int getPriority() {
        return priority;
    }

    public long getExecuteAt() {
        return executeAt;
    }

    /** Runs the task's work. */
    public void run() {
        work.run();
    }

    /**
     * Ordering for the priority queue.
     * 1. Tasks whose scheduled time is earlier come first.
     * 2. Among ready tasks, higher priority comes first.
     */
    @Override
    public int compareTo(Task other) {
        // First compare by scheduled execution time (earlier first)
        int timeCompare = Long.compare(this.executeAt, other.executeAt);
        if (timeCompare != 0) {
            return timeCompare;
        }
        // Then by priority (higher priority first -> reverse order)
        return Integer.compare(other.priority, this.priority);
    }

    @Override
    public String toString() {
        return "Task{name='" + name + "', priority=" + priority + "}";
    }
}
