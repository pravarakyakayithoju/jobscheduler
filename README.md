# ⚙️ Multi-Threaded Job Scheduler

[![CI](https://github.com/pravarakyakayithoju/jobscheduler/actions/workflows/ci.yml/badge.svg)](https://github.com/pravarakyakayithoju/jobscheduler/actions/workflows/ci.yml)

A concurrent job scheduler in Java, built from core concurrency primitives (`Thread`, `ReentrantLock`, `Condition`), with no `ExecutorService`, to show how thread pools really work.

It runs tasks on a fixed pool of worker threads with **priorities**, **delays**, **result handles**, **cancellation**, **retries with exponential backoff**, **recurring jobs**, **starvation protection**, and **graceful shutdown**, and it is covered by **61 tests**, including concurrency stress tests.

---

## 🎯 What it does

```java
try (JobScheduler scheduler = new JobScheduler(4)) {

    // Run now, get the result later
    TaskHandle<Integer> sum = scheduler.submit("sum", () -> 1 + 2 + 3);
    System.out.println(sum.get());                          // 6

    // Higher priority runs first among ready tasks
    scheduler.submit("send-newsletter", this::sendNewsletter, 1);
    scheduler.submit("process-payment", this::processPayment, 10);

    // Run once, 5 seconds from now
    scheduler.schedule("reminder", this::remind, 0, Duration.ofSeconds(5));

    // Retry a flaky call: up to 4 attempts, waiting 100 ms, 200 ms, 400 ms
    scheduler.submit(TaskOptions.named("call-api")
            .withRetry(RetryPolicy.exponential(4, Duration.ofMillis(100))), this::callApi);

    // Every 10 seconds until cancelled
    TaskHandle<Void> heartbeat = scheduler.scheduleAtFixedRate(
            "heartbeat", this::ping, Duration.ZERO, Duration.ofSeconds(10));
    heartbeat.cancel(false);

}   // close(): stop accepting work, finish what is queued, then stop the threads
```

---

## 🐛 Version 2: bugs found and fixed

The first version demonstrated the basics, but probing it with targeted tests exposed four real bugs. Each now has a regression test that fails on the old code.

| Bug in v1 | What actually happened | Fix | Regression test |
|---|---|---|---|
| **Priority inversion** | Tasks were sorted by submission time first, so a LOW task submitted 5 ms before a HIGH one always ran first. Priority only worked for tasks submitted in the same millisecond. | Two queues: a *delayed* queue ordered by due time, and a *ready* queue ordered by priority, then FIFO | `PriorityTest.higherPriorityRunsFirstEvenWhenSubmittedLater` |
| **Shutdown lost queued tasks** | `shutdown()` made workers exit immediately; 5 queued tasks → 0 ran | Workers drain the queue (including delayed tasks and pending retries) before exiting; `shutdownNow()` is the explicit "stop now" | `ShutdownTest.shutdownRunsEverythingAlreadyQueued` |
| **Submissions after shutdown silently accepted** | `submit()` after `shutdown()` returned normally; the task never ran | Throws `RejectedExecutionException` | `ShutdownTest.submitAfterShutdownIsRejected` |
| **One bad task killed a worker** | Only `Exception` was caught. A task throwing an `Error` (e.g. `AssertionError`) killed its thread; with one worker, nothing ever ran again | Catch `Throwable` around each task; the failure goes to that task's handle | `FailureHandlingTest.workerSurvivesATaskThatThrowsAnError` |

Also fixed:

- Delays used `System.currentTimeMillis()`, which jumps when the system clock is adjusted. They now use `System.nanoTime()`.
- `shutdown()` could hang forever on a stuck task. Waiting is now separate, with a timeout: `awaitTermination(Duration)`.
- Tasks with equal priority had no defined order (`PriorityQueue` is not stable). They now run in submission order.
- A delay over ~292 years crashed `Duration.toNanos()`. Durations are now converted with saturation.

---

## 🧠 Concurrency concepts demonstrated

| Concept | How it's implemented |
|---|---|
| **Thread pool** | A fixed set of worker threads reused for every task |
| **Mutual exclusion** | One `ReentrantLock` guards both queues and all scheduler state |
| **Condition variables** | Idle workers `await()` on a `Condition`, using no CPU, and are woken with `signal()` |
| **Timed waiting** | When only delayed tasks exist, a worker `awaitNanos()`s exactly until the earliest is due |
| **Producer-consumer** | `submit()` produces; workers consume; the queues decouple them |
| **Priority scheduling with aging** | Max-heap by priority; optional aging so low-priority work cannot starve |
| **Futures** | `TaskHandle<T>` implements `Future<T>`: `get()`, `get(timeout)`, `cancel()` |
| **Cooperative cancellation** | `cancel(true)` interrupts the running task's thread; the flag is cleared before the next task |
| **Retry with exponential backoff** | Failed tasks go back to the delayed queue; the worker is free while they wait |
| **Graceful vs immediate shutdown** | `shutdown()` drains; `shutdownNow()` interrupts and returns unrun tasks |
| **Deadlock avoidance** | Fixed lock order: the scheduler lock may be held while taking a task's lock, never the reverse |

The plain-language explanation of each is in **[CONCEPTS.md](CONCEPTS.md)**.

---

## 🏗️ Design

```
 submit() / schedule()
        |
        v
 +---------------------+   due time reached   +---------------------------------+
 | delayed queue       | -------------------> | ready queue                     | ---> worker threads
 | min-heap by due time|                      | max-heap by priority, then FIFO |       (run tasks
 +---------------------+                      +---------------------------------+        outside the lock)
        ^                                                                                  |
        +------------------- retries (after backoff) and next recurring run ---------------+
```

**Why two queues?** "When may this task run?" and "which runnable task goes first?" are different questions. Sorting one queue by time first is exactly what caused the priority bug.

**The worker loop** (`JobScheduler.takeTask`), all under the lock:

1. Move every delayed task whose time has come into the ready queue.
2. If a ready task exists, take it. If more work is waiting, `signal()` another worker ("pass the baton") so tasks that become due together run in parallel.
3. Otherwise sleep: untimed if nothing is scheduled, or `awaitNanos(untilEarliestDue)`.
4. Whenever a task is added that is runnable now, or due earlier than everything else, `signal()` one sleeping worker so it re-plans.

**Aging without re-sorting.** With aging enabled, a task's effective priority is `priority + waited / agingInterval`. When comparing two tasks, the current time cancels out, so the order depends only on `priority × agingInterval − readySince`, a value fixed when the task becomes ready. The heap therefore stays valid without ever being re-sorted.

### Files

```
src/main/java/com/scheduler/
├── JobScheduler.java    # the pool: queues, worker loop, retries, recurrence, shutdown
├── TaskHandle.java      # Future-style handle and the task state machine
├── TaskOptions.java     # name, priority, delay, retry policy
├── RetryPolicy.java     # attempts and exponential backoff
├── SchedulerStats.java  # counters snapshot
├── FailedTask.java      # a dead letter
├── Durations.java       # overflow-safe Duration -> nanos
└── Main.java            # guided demo
src/test/java/com/scheduler/
├── PriorityTest.java        ├── RetryTest.java          ├── ShutdownTest.java
├── DelayTest.java           ├── RetryPolicyTest.java    ├── StressTest.java
├── TaskHandleTest.java      ├── RecurringTaskTest.java  ├── ValidationTest.java
├── FailureHandlingTest.java └── TestSupport.java        (helpers)
```

---

## 🚀 Run it

Requires **Java 21** and **Maven**.

```bash
mvn test                  # run the 61 tests
mvn compile exec:java     # run the demo
```

Without Maven (demo only):

```bash
javac -d out src/main/java/com/scheduler/*.java
java -cp out com.scheduler.Main
```

### Demo output (abridged)

```
=== 2. Priority: tasks submitted LOW, then HIGH 50 ms later, then MEDIUM ===
    -> HIGH (10)
    -> MEDIUM (5)
    -> LOW (1)

=== 5. Retries with exponential backoff ===
    attempt 1 at 0 ms
    attempt 2 at 104 ms
    attempt 3 at 305 ms
    -> result: ok after 3 attempts (waits of 100, then 200 ms)
    -> gave up: bad input; dead letters: 1
    -> a task threw an Error; the next one still runs: yes

=== Stats ===
    SchedulerStats[workers=3, submitted=21, completed=23, failed=2, retried=3, cancelled=2, rejected=0, queued=0, running=0]
```

---

## ⚡ Speed

`Benchmark` has 8 threads submit 1,000,000 tasks with random priorities to 4 workers. Each task only adds one to a counter, so this measures the scheduler's own overhead, not useful work.

| | Median time for 1,000,000 tasks, in three separate runs |
|---|---|
| `JobScheduler` | 1.9 s, 2.1 s, 2.0 s |
| JDK `ThreadPoolExecutor` with a priority queue | 1.0 s, 1.0 s, 0.9 s |

Measured on 25 December 2026 on a cloud VM with 2 CPU cores and Java 21. The JDK's pool is about twice as fast. This scheduler does more for each task (delays, retries, a handle to cancel or wait on it) and guards everything with one lock, the trade-off described under *Known limits*.

```bash
javac -d out src/main/java/com/scheduler/*.java
java -cp out com.scheduler.Benchmark
```

---

## 🧪 Testing

61 tests in 10 classes. They cover ordering, delays, results and cancellation, failures, retries, recurring jobs, shutdown, input validation, and concurrency stress (8 threads submitting 40,000 tasks, with each checked to run exactly once).

**Making concurrency tests deterministic.** To test the *order* tasks run in, the tests first occupy every worker with a blocker task and wait until they are all running (`TestSupport.Blockers`). Only then are the tasks under test queued, and finally the blockers are released. Without this, a test can pass or fail depending on thread timing.

**How the tests themselves were checked:**

- **Repetition:** the full suite was run about 90 times in a row (over 5,000 test executions), including 35 runs pinned to a single CPU core, where thread interleavings are harshest, with no failures. CI runs it 6 times per push.
- **Mutation testing by hand:** 14 deliberate bugs were planted in the scheduler one at a time (the four original bugs, plus a missing wake-up signal, a leaked interrupt flag, a cancelled task left in the queue, recurring jobs surviving shutdown, and more). Every one makes at least one test fail.

---

## ⚠️ Known limits

- **In memory only.** If the process stops, queued tasks are lost. Making them durable is the next step (below).
- **Cancellation is cooperative.** `cancel(true)` interrupts the thread, but code that never blocks and never checks `Thread.interrupted()` runs to completion.
- **No per-task run timeout.** `get(timeout)` stops *waiting* for a task; it does not stop the task.
- **One lock for everything.** Simple and correct. Under very high submission rates it becomes a contention point, which is the trade-off `java.util.concurrent` avoids with lock-free queues.

## 🗺️ Roadmap

1. **Persistence:** store jobs in PostgreSQL so they survive restarts.
2. **Distributed workers:** many processes claim jobs with `SELECT … FOR UPDATE SKIP LOCKED`, with leases and heartbeats so a crashed worker's jobs are picked up by another, and leader election so each cron job fires exactly once.
3. **Workflows:** multi-step jobs that resume from the step where they crashed.

---

## 🛠️ Built with

- **Java 21:** `Thread`, `ReentrantLock`, `Condition`, `PriorityQueue`, `Future`
- **JUnit 5** for tests and **Maven** for the build
- No runtime dependencies
