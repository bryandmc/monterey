# Concurrency

## Task Spawning

### spawn

Spawn a task on the current core. The future must be `'static` but does **not** need to be `Send` — this is the key advantage of thread-per-core.

If called inside a `TaskQueue::run()` scope, the task inherits that queue automatically.

```rust
use monterey::{spawn, JoinHandle};

let handle: JoinHandle<i32> = spawn(async {
    // Can use Rc, Cell, RefCell — no Send required
    42
});
let result = handle.await;  // 42
```

### Task Queues

Create named queues with weighted CPU shares and I/O priority at runtime. The `QueueScheduler` distributes CPU time proportionally based on shares (higher shares = more CPU time).

```rust
use monterey::{TaskQueue, IoPriority};

// High-priority request handling queue (4x CPU share)
let requests = TaskQueue::build("requests")
    .shares(400)
    .io_priority(IoPriority::BestEffort(0))
    .create();

// Background compaction queue (1x CPU share, idle I/O)
let compaction = TaskQueue::build("compaction")
    .shares(100)
    .io_priority(IoPriority::Idle)
    .create();

// Spawn directly into a queue
requests.spawn(handle_request());
compaction.spawn(run_compaction());

// Or use a scope — all spawn() calls inside inherit the queue
compaction.run(async {
    spawn(subtask_a());  // inherits "compaction" queue
    spawn(subtask_b());  // inherits "compaction" queue
}).await;
```

**Queue configuration:**

| Parameter | Default | Description |
|-----------|---------|-------------|
| `shares` | 100 | Scheduling weight (1-1000). shares=200 gets 2x CPU of shares=100 |
| `io_priority` | `None` | I/O priority stamped on SQEs (BestEffort(0-7) or Idle) |
| `budget` | 128 | Max polls per event-loop turn before forced yield. 0 = unlimited |

**Runtime adjustment:**

```rust
// Dynamically change shares or I/O priority
compaction.set_shares(50);    // reduce CPU allocation
compaction.set_io_priority(IoPriority::BestEffort(7));
```

### spawn_on_queue

Spawn into a queue by `QueueId` (useful when you have the ID but not the `TaskQueue` handle):

```rust
use monterey::{spawn_on_queue, QueueId};

let qid: QueueId = requests.id();
spawn_on_queue(qid, my_task());
```

### spawn_on

Spawn a task on a different core. Requires `Send + 'static` because the future crosses a thread boundary:

```rust
use monterey::{spawn_on, RemoteJoinHandle};

let handle: RemoteJoinHandle<String> = spawn_on(1, async {
    format!("computed on core {}", monterey::current_core_id())
});
let result = handle.await;  // Some("computed on core 1")
```

The future is delivered via `IORING_OP_MSG_RING`. When it completes, the result is sent back via another MSG_RING to wake the `RemoteJoinHandle`.

### yield_now

Cooperatively yield execution, allowing other tasks to run:

```rust
use monterey::yield_now;

// Yield preserves the task's queue assignment
yield_now().await;
```

## Scheduling

monterey's default `QueueScheduler` uses weighted fair-share scheduling:

- **Shares** control CPU distribution. A queue with shares=200 gets twice the CPU time of shares=100.
- **Virtual runtime (vruntime)** tracks how much CPU each queue has consumed. The queue with the lowest vruntime runs next.
- **Budget enforcement** limits how many polls a queue gets per event-loop turn (default 128). When exhausted, other queues get a chance to run. Budgets reset each turn.
- **I/O priority** is automatically stamped on every SQE submitted by tasks in the queue, leveraging the kernel's BFQ/mq-deadline I/O schedulers.

The default queue (shares=100, budget=128) is always present. Tasks spawned with `spawn()` outside any queue scope land there.

## Channels

All channels are `!Send` and use no atomics — they exist entirely within one core thread. For cross-core communication, use `spawn_on()` or `send_to_core()` instead.

### Bounded

```rust
use monterey::{bounded, Sender, Receiver};

let (tx, rx) = bounded::<u64>(16);  // capacity 16

// Send (suspends if full)
tx.send(42).await.unwrap();

// Try send (non-blocking)
match tx.try_send(43) {
    Ok(()) => { /* sent */ }
    Err(TrySendError::Full(val)) => { /* channel full */ }
    Err(TrySendError::Closed(val)) => { /* receiver dropped */ }
}

// Receive (suspends if empty)
let val = rx.recv().await.unwrap();

// Try receive (non-blocking)
match rx.try_recv() {
    Ok(val) => { /* got value */ }
    Err(TryRecvError::Empty) => { /* nothing available */ }
    Err(TryRecvError::Closed) => { /* all senders dropped */ }
}

// Query state
tx.len();
tx.is_empty();
```

### Unbounded

Senders never suspend — the queue grows without limit:

```rust
use monterey::{unbounded, UnboundedSender, UnboundedReceiver};

let (tx, rx) = unbounded::<String>();

tx.send("hello".into()).unwrap();  // never suspends
let msg = rx.recv().await.unwrap();
```

### Oneshot

Single-value channel, used for request/response patterns:

```rust
use monterey::{oneshot, OneshotSender, OneshotReceiver};

let (tx, rx) = oneshot::<u64>();

tx.send(42).unwrap();  // consumed on send
let val = rx.await.unwrap();  // 42
```

## Sync Primitives

Two tiers of synchronization:

### Userspace Primitives (`!Send`, no atomics)

These are for single-core use only. No kernel involvement, no atomic operations.

**Mutex**

```rust
use monterey::{Mutex, MutexGuard};

let m = Mutex::new(vec![1, 2, 3]);
{
    let mut guard: MutexGuard<'_, Vec<i32>> = m.lock().await;
    guard.push(4);
}  // released on drop
```

**RwLock**

```rust
use monterey::{RwLock, ReadGuard, WriteGuard};

let rw = RwLock::new(0u64);

// Multiple concurrent readers
let r: ReadGuard<'_, u64> = rw.read().await;

// Exclusive writer
let mut w: WriteGuard<'_, u64> = rw.write().await;
*w = 42;
```

**Semaphore**

```rust
use monterey::{Semaphore, SemaphorePermit};

let sem = Semaphore::new(10);  // 10 permits
let permit: SemaphorePermit<'_> = sem.acquire().await;
// permit released on drop
```

**Notify**

```rust
use monterey::Notify;

let notify = Notify::new();

// In one task:
notify.notified().await;  // suspends until notified

// In another task:
notify.notify_one();  // wakes one waiter
```

**Barrier**

```rust
use monterey::{Barrier, BarrierWaitResult};

let barrier = Barrier::new(3);

// Three tasks must all reach the barrier before any proceed
let result: BarrierWaitResult = barrier.wait().await;
if result.is_leader() {
    // One task is designated the leader
}
// Barrier is reusable across generations
```

### Futex Primitives (`Send + Sync`, kernel-mediated)

For cross-thread synchronization. Uses `IORING_OP_FUTEX_WAIT` for blocking and `IORING_OP_FUTEX_WAKE` for waking.

**FutexMutex**

```rust
use monterey::{FutexMutex, FutexMutexGuard};

let m = FutexMutex::new(0u64);
{
    let mut guard: FutexMutexGuard<'_, u64> = m.lock().await;
    *guard = 42;
}  // unlock sends IORING_OP_FUTEX_WAKE
```

**FutexCondvar**

```rust
use monterey::FutexCondvar;

let condvar = FutexCondvar::new();

// Wait (must be paired with a FutexMutex)
condvar.wait(&mutex_guard).await;

// Notify
condvar.notify_one();   // wake one waiter
condvar.notify_all();   // wake all waiters
```

## Cross-Core Communication

### Raw Messages

Send a 64-bit value to another core:

```rust
use monterey::{send_to_core, on_app_message, current_core_id};

// Register handler (in init_fn)
on_app_message(|msg| {
    println!("core {} received: {msg}", current_core_id());
});

// Send from any core
send_to_core(0, 12345);
```

### Typed Messages

Send arbitrary `Send + 'static` values:

```rust
use monterey::{send_typed, on_typed_message};

enum AppMsg {
    Stats(Stats),
    Config(Config),
}

// Register handler (in init_fn)
on_typed_message::<AppMsg>(|msg| match msg {
    AppMsg::Stats(s) => { /* handle stats */ }
    AppMsg::Config(c) => { /* handle config */ }
});

// Send from any core
send_typed::<AppMsg>(0, AppMsg::Stats(stats));
```

Only one typed handler per core. Use an enum if you need multiple message types.

### External Async Channels

monterey's custom waker is compatible with external async channel libraries. `flume` and `tokio::sync::mpsc` work out of the box for cross-core communication when `Send + Sync` is needed:

```rust
use monterey::{spawn, spawn_on, current_core_id};

let (tx, rx) = flume::bounded::<String>(16);

spawn_on(1, async move {
    tx.send_async(format!("from core {}", current_core_id())).await.unwrap();
});

let msg = rx.recv_async().await.unwrap();
```

## Timers

### sleep

Suspend the current task for a duration. Implemented via `IORING_OP_TIMEOUT` — no userspace timer wheel.

```rust
use monterey::sleep;
use std::time::Duration;

sleep(Duration::from_millis(100)).await;
```

### sleep_until

Suspend until an absolute deadline:

```rust
use monterey::sleep_until;
use std::time::Instant;

let deadline = Instant::now() + Duration::from_secs(5);
sleep_until(deadline).await;
```

If the deadline is in the past, the future completes immediately.

### timeout

Wrap any future with a deadline:

```rust
use monterey::timeout;
use std::time::Duration;

match timeout(Duration::from_secs(5), some_io_operation()).await {
    Ok(result) => { /* completed in time */ }
    Err(_elapsed) => { /* timed out */ }
}
```

When the timer wins, the inner future is dropped — any in-flight I/O is cancelled by its `Drop` impl. When the inner future wins, the timer SQE is cancelled automatically.
