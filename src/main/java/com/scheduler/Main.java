package com.scheduler;

/**
 * Demonstrates the JobScheduler in action.
 *
 * Shows three things:
 *   1. Concurrent execution  -- multiple tasks run in parallel across workers
 *   2. Priority scheduling   -- high-priority tasks run before low-priority ones
 *   3. Scheduled (delayed) tasks -- tasks that run after a set delay
 */
public class Main {

    public static void main(String[] args) throws InterruptedException {
        // Create a scheduler with 3 worker threads.
        JobScheduler scheduler = new JobScheduler(3);

        System.out.println("\n=== DEMO 1: Concurrent execution ===");
        // Submit 6 tasks. With 3 workers, they run 3 at a time.
        for (int i = 1; i <= 6; i++) {
            final int taskNum = i;
            scheduler.submit("Task-" + taskNum, () -> {
                sleep(500);  // simulate work taking time
                System.out.println("    -> Task-" + taskNum + " completed");
            });
        }
        sleep(1500);  // let them finish

        System.out.println("\n=== DEMO 2: Priority scheduling ===");
        // Submit a low-priority task first, then a high-priority one.
        // The high-priority task should run first despite being submitted later.
        scheduler.submit("LOW-priority-task", () -> {
            System.out.println("    -> LOW priority ran");
        }, 1);
        scheduler.submit("HIGH-priority-task", () -> {
            System.out.println("    -> HIGH priority ran");
        }, 10);
        scheduler.submit("MEDIUM-priority-task", () -> {
            System.out.println("    -> MEDIUM priority ran");
        }, 5);
        sleep(1000);

        System.out.println("\n=== DEMO 3: Scheduled (delayed) tasks ===");
        System.out.println("    Scheduling a task to run in 2 seconds...");
        scheduler.schedule("Delayed-task", () -> {
            System.out.println("    -> Delayed task ran after 2 seconds!");
        }, 0, 2000);
        // Submit an immediate task to show it runs first.
        scheduler.submit("Immediate-task", () -> {
            System.out.println("    -> Immediate task ran right away");
        });
        sleep(2500);  // wait for the delayed task

        // Gracefully shut down.
        System.out.println();
        scheduler.shutdown();
        System.out.println("\nAll demos complete.");
    }

    /** Helper to pause the current thread. */
    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
