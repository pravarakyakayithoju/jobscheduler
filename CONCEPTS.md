# Concurrency Concepts Behind This Project

This document explains the computer science behind the scheduler, written so anyone can follow it, not just engineers. Each concept points to where it lives in the code.

---

## The Problem This Solves

Imagine you have 1,000 tasks to process (resize images, send emails, crunch numbers). Two naive approaches:

**Option A: run them one at a time.**
Task 1 finishes → Task 2 starts → Task 3 starts...
Simple, but painfully slow. If each task takes 1 second, 1,000 tasks take 1,000 seconds (~17 minutes).

**Option B: spawn one thread per task.**
Start all 1,000 tasks at once on 1,000 threads.
Fast, but catastrophic: threads cost memory and CPU, and 1,000 of them will bring most systems to their knees.

**The solution: a thread pool.**
Create a small, fixed number of worker threads (say 4). Tasks go into a shared queue. Workers pull tasks off and run them, and when a worker finishes it grabs the next one. Four threads churn through 1,000 tasks without overwhelming the machine.

This is how real systems work: Java's `ExecutorService`, web servers handling requests, database connection pools, and background job systems all use the same idea.

---

## Concept 1: Threads

A **thread** is an independent path of execution inside a program. Several threads run concurrently: the computer switches between them rapidly, or runs them truly in parallel on multiple CPU cores.

In this project, `new JobScheduler(3)` starts 3 worker threads. Each runs the same loop (`workerLoop`): take a task, run it, repeat.

---

## Concept 2: Race Conditions and Locks

**The hard part of concurrency:** when several threads share data, things go wrong in subtle ways.

Imagine two workers grabbing the next task from the queue at the same instant:

```
Thread A reads: "next task is Task-5"
Thread B reads: "next task is Task-5"   ← same task!
Thread A removes Task-5
Thread B removes Task-5                 ← already gone → crash, or the task runs twice
```

This is a **race condition**: the result depends on the exact timing of two threads. These bugs are notoriously hard to find because they only show up occasionally.

**The fix is a lock (mutual exclusion).** Any code touching the shared queues must hold the lock first:

```java
lock.lock();
try {
    // only ONE thread can be in here at a time
    task = ready.poll();
} finally {
    lock.unlock();   // always released, even if an exception is thrown
}
```

Version 1 used Java's built-in `synchronized` keyword. Version 2 uses a `ReentrantLock`, which does the same job and adds the **condition variables** in the next concept.

**One important rule:** a task is always *run* after the lock is released. If a worker held the lock while running a 10-second task, every other worker would be stuck waiting for 10 seconds.

---

## Concept 3: Waiting Without Wasting CPU (Condition Variables)

When there is nothing to do, what should a worker do?

**The naive approach, busy-waiting:**
```java
while (queue.isEmpty()) {
    // keep checking... and checking... and checking
}
```
This burns **100% of a CPU core** doing nothing useful.

**The right approach: sleep until told there is work.**

A `Condition` is a waiting room attached to a lock:

```java
Condition workAvailable = lock.newCondition();

// worker, with no work:
workAvailable.await();        // release the lock, sleep, re-acquire the lock on waking

// submit(), after adding a task:
workAvailable.signal();       // wake one sleeping worker
```

`await()` releases the lock and puts the thread to sleep **as one atomic step**. That matters: if it released the lock first and then went to sleep, a `signal()` could slip in between and be lost, leaving the worker asleep with work waiting (a **lost wake-up**).

Workers also always re-check the queue in a `while` loop after waking, because a thread can wake without being signalled (a "spurious wake-up"), or another worker may have taken the task first.

**Why `ReentrantLock` + `Condition` instead of `synchronized` + `wait()`/`notify()`?** They are the same idea, but a `ReentrantLock` can have several separate conditions. This scheduler uses two: `workAvailable` (for workers) and `terminated` (for threads waiting on shutdown). With `wait()`/`notify()` there is only one waiting room per object, so `notifyAll()` ends up waking threads that were waiting for something else entirely.

---

## Concept 4: The Producer-Consumer Pattern

```
[your code]              [queues]               [worker threads]
  submit(task) ──────→   [ task1 ]  ──────→   worker-0 runs task
  submit(task) ──────→   [ task2 ]  ──────→   worker-1 runs task
  submit(task) ──────→   [ task3 ]  ──────→   worker-2 runs task
   (producer)         (shared buffer)          (consumers)
```

- **Producer:** whoever calls `submit()`. It drops the task in the queue and carries on immediately.
- **Consumers:** the worker threads, which take whatever is available.
- **Buffer:** the queues decouple the two, so neither waits for the other.

---

## Concept 5: Priority Scheduling, and the Priority Inversion Bug

Not all tasks are equally urgent: processing a payment shouldn't wait behind "send the newsletter".

A **priority queue** (a heap) always hands out the most important task first:

```
Submitted:   LOW (1) → HIGH (10) → MEDIUM (5)
Executed:    HIGH (10) → MEDIUM (5) → LOW (1)
```

**The bug in version 1.** Version 1 used *one* queue sorted by "when may this run" first and priority second. For normal tasks, "when may this run" was simply the moment of submission. So a LOW task submitted at 12:00:00.000 always beat a HIGH task submitted at 12:00:00.005, and priority only mattered for tasks submitted in the very same millisecond. A low-priority task blocking a high-priority one is called **priority inversion**.

**The fix: two queues for two questions.**

| Question | Queue | Ordered by |
|---|---|---|
| "May this task run yet?" | delayed queue | due time (earliest first) |
| "Which runnable task goes first?" | ready queue | priority, then submission order |

When a delayed task's time comes, it moves to the ready queue and competes on priority like everything else.

Equal priorities run in **submission order (FIFO)**. A plain `PriorityQueue` doesn't guarantee that, so every task gets an increasing sequence number used as a tie-breaker.

---

## Concept 6: Starvation and Aging

Strict priority has a dark side. If high-priority tasks keep arriving, a low-priority task can wait **forever**. This is called **starvation**.

**Aging** fixes it: the longer a task waits, the more important it becomes. With an aging interval of 1 second, a priority-0 task that has waited 3 seconds counts as priority 3.

```java
JobScheduler.builder().workers(4).agingInterval(Duration.ofSeconds(1)).build();
```

**The clever part.** A task's effective priority changes every moment, and a heap can't cope with keys that change while items sit inside it. But when you *compare* two tasks A and B:

```
priorityA + (now − readyA) / interval   vs   priorityB + (now − readyB) / interval
```

`now` appears on both sides and cancels out. The order depends only on `priority × interval − readySince`, which never changes once the task is ready. So the heap can stay a normal heap. (`JobScheduler.compareReady`)

---

## Concept 7: Scheduled (Delayed) Tasks

"Send a reminder in 2 hours." "Retry this request in 30 seconds."

When only delayed tasks are waiting, a worker sleeps **exactly** until the earliest one is due:

```java
workAvailable.awaitNanos(nextTask.dueAt - now);
```

Two details that matter:

- **The new-earliest-task problem.** A worker is asleep until a task due in 10 minutes. Someone schedules a task due in 1 second. Unless something wakes the worker, the 1-second task waits 10 minutes. So when a task becomes the new earliest, the scheduler signals a worker to re-plan its sleep.
- **Which clock?** `System.currentTimeMillis()` is the wall clock, and it can jump when the computer syncs its time or someone changes it. `System.nanoTime()` only ever moves forward, so it is the right clock for measuring "how long until". Version 1 used the wall clock; version 2 uses `nanoTime`.

---

## Concept 8: Futures, Results and Cancellation

`submit()` returns a **`TaskHandle`**, a promise of a result that may not exist yet (Java calls this a `Future`):

```java
TaskHandle<Integer> handle = scheduler.submit("sum", () -> 2 + 2);
handle.get();                            // waits until done, returns 4
handle.get(1, TimeUnit.SECONDS);         // waits at most 1 second, then TimeoutException
handle.cancel(true);                     // stop it
```

Each handle is a small **state machine**: `PENDING → RUNNING → SUCCEEDED | FAILED | CANCELLED`. The last three are final, and every transition happens under the handle's own lock, so a task can never be both cancelled and completed.

**Cancelling a running task is cooperative.** Java cannot safely kill a thread. `cancel(true)` *interrupts* it: blocking calls like `sleep()` or `await()` throw `InterruptedException`, and a task in a busy loop must check `Thread.currentThread().isInterrupted()` itself.

**A subtle bug this avoids:** a worker is reused for the next task, so an interrupt meant for a cancelled task could still be set when the *next* task starts, and that innocent task would see itself interrupted. The worker clears the interrupt flag after every task. (`TaskHandleTest.interruptDoesNotLeakIntoTheNextTask`)

---

## Concept 9: Failures, Retries and Dead Letters

**A worker must survive any task.** Version 1 caught `Exception`, but Java also has `Error` (`AssertionError`, `StackOverflowError`, ...), which is not an `Exception`. One task throwing an `Error` killed its worker thread, and the pool silently shrank. Version 2 catches `Throwable`, the parent of both.

**Retries with exponential backoff.** Many failures are temporary (a timeout, a busy database). Retrying immediately often fails again and adds load to a system that is already struggling. So each retry waits longer than the last: 100 ms, 200 ms, 400 ms, ... up to a cap.

```java
TaskOptions.named("call-api").withRetry(RetryPolicy.exponential(4, Duration.ofMillis(100)));
```

The waiting task goes back into the delayed queue, so **the worker is free** to run other work in the meantime.

**Dead letters.** A task that fails every attempt is recorded in `deadLetters()`, so failures can be inspected after the fact instead of vanishing into a log line.

---

## Concept 10: Graceful Shutdown

Two different ways to stop:

| | `shutdown()` | `shutdownNow()` |
|---|---|---|
| New tasks | rejected | rejected |
| Queued tasks | **still run** | discarded (returned to the caller) |
| Running tasks | finish normally | interrupted |
| Recurring tasks | stopped | stopped |

`awaitTermination(timeout)` waits for the workers to exit, and `close()` does `shutdown()` and then waits, so the scheduler works in a try-with-resources block.

**The bug in version 1:** shutdown set a flag and workers exited at once, dropping every queued task. Now workers exit only when nothing is left to run. A running task that fails puts its retry back in the queue before its worker checks again, so that worker stays to run it.

---

## Concept 11: Avoiding Deadlock

There are two kinds of lock: the scheduler's lock and each task handle's lock. If thread 1 holds lock A and waits for lock B while thread 2 holds B and waits for A, both wait forever. That is a **deadlock**.

The rule that prevents it is a **fixed lock order**: code may take a handle's lock *while holding* the scheduler's lock, but never the other way round. That's why `TaskHandle.cancel()` releases its own lock before calling back into the scheduler.

---

## Summary

| Concept | Problem it solves |
|---|---|
| Thread pool | Concurrency without unlimited threads |
| Locks (mutual exclusion) | Race conditions on shared data |
| Condition variables | Idle threads using no CPU, without lost wake-ups |
| Producer-consumer | Decoupling task creation from execution |
| Two queues | Priority inversion between delayed and ready tasks |
| Aging | Starvation of low-priority work |
| `nanoTime` + timed waits | Precise delays that survive clock changes |
| Futures | Getting results, timeouts and cancellation |
| Catching `Throwable` | A bad task silently shrinking the pool |
| Exponential backoff | Retry storms against a struggling dependency |
| Graceful shutdown | Losing queued work when stopping |
| Lock ordering | Deadlock |

These are the same building blocks inside Java's `ExecutorService` and `ScheduledThreadPoolExecutor`, Python's `ThreadPoolExecutor`, and production job queues. Understanding them at this level means understanding how concurrent systems work, not just how to call a library that hides them.
