# ⚙️ Multi-Threaded Job Scheduler

A concurrent task scheduler built in Java that executes jobs across a fixed pool of worker threads — with **priority scheduling**, **delayed/scheduled tasks**, and **graceful shutdown**. Built from scratch using core Java concurrency primitives (no `ExecutorService`) to demonstrate the underlying mechanics of thread pools.

---

## 🎯 What It Does

Running many tasks efficiently is a core systems problem. Running them one-by-one is too slow; spawning a thread per task crashes under load. This scheduler solves it the way real production systems do: a **fixed pool of reusable worker threads** pull tasks from a **shared thread-safe queue**.

- Submit tasks → they queue → free workers execute them concurrently
- High-priority tasks jump ahead of low-priority ones
- Schedule tasks to run after a delay
- Shut down gracefully without losing in-progress work

---

## 🧠 Concurrency Concepts Demonstrated

This project was built specifically to demonstrate the hard parts of concurrent programming:

| Concept | How it's implemented |
|---------|---------------------|
| **Thread pool** | A fixed set of worker threads reused across all tasks, instead of one-thread-per-task |
| **Thread-safe shared queue** | All queue access guarded by a `synchronized` lock so workers never corrupt it |
| **Producer-consumer pattern** | `submit()` produces tasks; workers consume them, coordinating via the shared queue |
| **No busy-waiting** | Idle workers call `lock.wait()` — sleeping at ~0% CPU until notified, instead of spin-looping |
| **Priority scheduling** | A `PriorityQueue` orders tasks so urgent ones run first |
| **Scheduled execution** | Workers use timed `wait()` to sleep exactly until a delayed task is due |
| **Graceful shutdown** | A `volatile` flag + `notifyAll()` + `join()` ensures clean thread termination |

---

## 🔑 The Two Hard Problems (and How They're Solved)

**1. Race conditions on the shared queue**
If two workers grab from the queue at the same instant, they could grab the same task or corrupt its internal state. **Solution:** every queue access is wrapped in `synchronized(lock)`, guaranteeing only one thread mutates the queue at a time.

**2. Busy-waiting wastes CPU**
A naive worker would loop forever checking "is there a task yet?" — burning 100% CPU while idle. **Solution:** when no task is ready, workers call `lock.wait()`, which releases the lock and sleeps until `submit()` calls `lock.notify()`. For scheduled tasks, a *timed* `wait(delay)` sleeps exactly until the task is due. CPU usage while idle is effectively zero.

---

## 🏗️ Architecture

```
job-scheduler/
└── src/main/java/com/scheduler/
    ├── Task.java           # A unit of work: name, Runnable, priority, executeAt time
    ├── JobScheduler.java   # The thread pool: workers, shared queue, synchronization
    └── Main.java           # Demo: concurrency, priority, and scheduled tasks
```

**Task** implements `Comparable` so the priority queue can order by execution time, then priority.

**JobScheduler** starts N worker threads, each running a loop that: waits for a ready task, safely removes it from the queue, then executes it *outside* the lock (so other workers aren't blocked).

---

## 🚀 How to Run

```bash
# Compile
javac -d out src/main/java/com/scheduler/*.java

# Run the demo
java -cp out com.scheduler.Main
```

---

## 📋 Example Output

```
[Scheduler] Started with 3 worker threads.

=== DEMO 1: Concurrent execution ===
[Worker-0] running Task-1 (priority=0)
[Worker-2] running Task-3 (priority=0)
[Worker-1] running Task-2 (priority=0)
    -> Task-2 completed
    ...

=== DEMO 2: Priority scheduling ===
[Worker-2] running HIGH-priority-task (priority=10)
    -> HIGH priority ran
[Worker-2] running MEDIUM-priority-task (priority=5)
[Worker-2] running LOW-priority-task (priority=1)

=== DEMO 3: Scheduled (delayed) tasks ===
[Worker-0] running Immediate-task (priority=0)
    -> Immediate task ran right away
[Worker-0] running Delayed-task (priority=0)
    -> Delayed task ran after 2 seconds!

[Scheduler] All workers stopped.
```

Note how tasks submitted in LOW→HIGH→MEDIUM order execute in HIGH→MEDIUM→LOW order — the priority queue at work.

---

## 💡 Possible Extensions

- **Futures** — return a result handle from `submit()` so callers can retrieve task output
- **Retry logic** — automatically re-queue failed tasks up to N times
- **Recurring tasks** — "run every 10 seconds" via re-scheduling on completion
- **Dynamic pool sizing** — grow/shrink worker count based on queue depth
- **Metrics** — track tasks completed, average wait time, queue depth over time

---

## 🛠️ Built With

- **Java 21** — core concurrency primitives (`Thread`, `synchronized`, `wait`/`notify`, `volatile`)
- No external libraries — built from scratch to demonstrate the fundamentals

---

*A systems/concurrency project — multi-threading, synchronization, and the producer-consumer pattern implemented from first principles.*
