# Architecture

## Thread-Per-Core Model

monterey assigns each OS thread to a single CPU core. Each thread owns its entire execution context — reactor, executor, buffer pool, scheduler — with no sharing between cores.

```
┌──────────────────────────┐  ┌──────────────────────────┐
│       Core 0             │  │       Core 1             │
│  ┌──────────────────┐    │  │  ┌──────────────────┐    │
│  │ PriorityScheduler│    │  │  │ PriorityScheduler│    │
│  ├──────────────────┤    │  │  ├──────────────────┤    │
│  │    Executor       │    │  │  │    Executor       │    │
│  │  (task slab)      │    │  │  │  (task slab)      │    │
│  ├──────────────────┤    │  │  ├──────────────────┤    │
│  │    Reactor        │    │  │  │    Reactor        │    │
│  │  ┌────────────┐  │    │  │  │  ┌────────────┐  │    │
│  │  │ Main Ring  │  │    │  │  │  │ Main Ring  │  │    │
│  │  │ (128B SQE) │  │    │  │  │  │ (128B SQE) │  │    │
│  │  ├────────────┤  │    │  │  │  ├────────────┤  │    │
│  │  │IOPOLL Ring │  │    │  │  │  │IOPOLL Ring │  │    │
│  │  │ (optional) │  │    │  │  │  │ (optional) │  │    │
│  │  └────────────┘  │    │  │  │  └────────────┘  │    │
│  ├──────────────────┤    │  │  ├──────────────────┤    │
│  │  Buffer Pool      │    │  │  │  Buffer Pool      │    │
│  │  (provided + fixed)│   │  │  │  (provided + fixed)│   │
│  └──────────────────┘    │  │  └──────────────────┘    │
└──────────────────────────┘  └──────────────────────────┘
         │                              │
         └──── MSG_RING ───────────────┘
```

Cores communicate only via `IORING_OP_MSG_RING` — the kernel copies a 64-bit value between rings. No shared memory, no atomics, no locks on the hot path.

## Two-Ring Architecture

Each core can own up to two io_uring instances:

### Main Ring

- Uses 128-byte SQEs (required for NVMe passthrough)
- Handles: network I/O, timers, file I/O (buffered), NVMe passthrough, cross-core messages
- Interrupt-driven via `DEFER_TASKRUN` + `SINGLE_ISSUER` — completions are processed only when the application explicitly checks
- Flags: `SETUP_COOP_TASKRUN | SETUP_DEFER_TASKRUN | SETUP_SINGLE_ISSUER | SETUP_SQE128`

### IOPOLL Ring (Optional)

- Dedicated to `O_DIRECT` file I/O
- Uses kernel-polled completions (`SETUP_IOPOLL`) — no interrupts, the kernel busy-polls the device for completions
- Lower latency for NVMe/SSD workloads that bypass the page cache
- O_DIRECT reads and writes are automatically routed here when available
- Falls back to the main ring if IOPOLL is not configured

### Routing Rules

| Operation | Ring |
|-----------|------|
| Network (TCP/UDP) | Main |
| Timers | Main |
| MSG_RING | Main |
| NVMe passthrough | Main |
| File I/O (buffered) | Main |
| File I/O (O_DIRECT) | IOPOLL (fallback: Main) |

## Event Loop

Each core runs a single-threaded event loop:

```
loop {
    1. Poll CQEs from main ring → wake tasks
    2. Poll CQEs from IOPOLL ring (non-blocking)
    3. Process MSG_RING messages (remote wake, spawn, shutdown)
    4. Run ready tasks via scheduler
    5. Flush pending SQEs on both rings
    6. If idle: block via submit_and_wait (with 1ms timeout if IOPOLL in-flight)
}
```

**Step 1-2**: Harvest completions. Each CQE carries a 64-bit `user_data` that identifies the waiting task. The reactor looks up the completion slot and stores the result; the executor wakes the task.

**Step 3**: Cross-core messages arrive as CQEs on the main ring. Message types: `RemoteWake` (wake a task), `SpawnRemote` (spawn a task), `AppMessage` (application data), `Shutdown`.

**Step 4**: The `PriorityScheduler` drains queues in priority order: HIGH → NORMAL → LOW → IDLE.

**Step 5**: SQEs accumulated during task execution are flushed to both rings.

**Step 6**: If no tasks are ready and no SQEs are pending, the core blocks on `submit_and_wait`. If IOPOLL operations are in-flight, a 1ms timeout is used so the core can poll for IOPOLL completions.

## Completion Slab

All I/O completions — single-shot and multi-shot — flow through a unified `CompletionSlab`. This is a flat array of slots, each containing:

- `result` / `flags`: filled by the reactor when a CQE arrives
- `waker`: set by the awaiting future, woken on completion
- `multi` flag: for multi-shot ops (multishot accept, multishot recv, send_zc)
- `pending` queue: for multi-shot ops, a `VecDeque<RawCqe>` of unpolled completions
- `done` flag: set when the kernel signals `!MORE` for multi-shot ops

### User Data Encoding

Every SQE's 64-bit `user_data` encodes operation metadata:

```
Bits 63-56: OpType   (8 bits)  — Io, Timeout, MsgRing, FutexWait
Bits 55-32: SlotIdx  (24 bits) — slab index for the completion slot
Bits 31-0:  Generation (32 bits) — ABA guard to detect stale CQEs
```

The special value `user_data = 0` is the **fire-and-forget sentinel** — CQEs with this value are silently discarded. Used for error-path cleanup (closing fds after bind failure, futex wake notifications).

## Buffer Tiers

monterey registers all buffers with the kernel once at startup via a single `IORING_REGISTER_BUFFERS` call containing a combined iovec array.

### Provided Ring Buffers (Small Tier)

- Size: 4 KiB per buffer (configurable)
- Purpose: network recv (multishot recv picks buffers from this ring)
- The kernel selects a buffer from the provided buffer ring on each recv completion
- After use, buffers are recycled back to the ring
- Indexes: `0..ring_count` in the combined registration

### Fixed Pool Buffers (Large Tier)

- Size: 128 KiB per buffer (configurable)
- Purpose: file I/O, NVMe I/O
- Acquired explicitly via `acquire_buf_async()` (suspends if exhausted) or the pool directly
- Uses `IORING_OP_READ_FIXED` / `IORING_OP_WRITE_FIXED` — kernel skips `copy_from_user` since pages are pre-pinned
- Indexes: `ring_count..total` in the combined registration

### Zero-Copy Path

Provided ring buffers can be **detached** (`ProvidedBufRef::detach() → DetachedBuf`) and used directly with `write_provided()` for zero-copy recv→write pipelines. The detached buffer's `fixed_index()` maps to its position in the combined registration, so no copy is needed.

## NUMA-Local Allocation

On multi-socket systems, monterey ensures buffers are allocated on the NUMA node local to the core:

1. After `pin_to_core()`, the thread sets `MPOL_BIND` via `set_mempolicy` for the local NUMA node
2. Fixed buffers are pre-faulted (write_volatile per page) while the policy is active
3. Provided buffer ring mmap uses `MAP_POPULATE` for immediate page allocation
4. An RAII `NumaLocalPolicy` guard resets to `MPOL_DEFAULT` on drop

This is transparent — no configuration needed. On single-node systems or containers without sysfs access, it silently no-ops.

## Cross-Core Messaging

Cores communicate via `IORING_OP_MSG_RING`, which posts a CQE directly onto another core's ring. The message type is encoded in the CQE's `res` field:

| `res` value | Type | Payload (`user_data`) |
|-------------|------|----------------------|
| 1 | `RemoteWake` | Task ID to wake |
| 2 | `SpawnRemote` | `Box<SpawnPayload>` pointer |
| 3 | `AppMessage` | 64-bit application data |
| 4 | `Shutdown` | — |
| 5 | `TypedMessage` | `Box<TypedEnvelope>` pointer |

**`send_to_core(core_id, u64)`** sends a raw 64-bit value. The receiving core dispatches it to the handler registered with `on_app_message()`.

**`send_typed::<T>(core_id, value)`** heap-allocates the value, sends the pointer via MSG_RING, and the receiving core dispatches it to the handler registered with `on_typed_message::<T>()`.

**`spawn_on(core_id, future)`** sends a `Send + 'static` future to be spawned on the target core. Returns a `RemoteJoinHandle` that resolves when the remote task completes — the result is sent back via another MSG_RING.

## Direct File Descriptors

All socket, accept, pipe, and file-open operations use io_uring's direct fd installation feature. This means:

- The kernel installs the fd directly into the ring's fixed file table
- No process fd is allocated (no entry in `/proc/self/fd`)
- No `register_files()` syscall needed per operation
- All subsequent SQEs reference the fd via `Fixed(index)` rather than `Fd(raw_fd)`

The one exception is O_DIRECT file opens, which need the fd registered on both the main ring and the IOPOLL ring. These fall back to a normal open + register + close-raw-fd sequence.

## Huge Page Support

Buffer allocations optionally use huge pages, controlled by `HugePages` in `BufferConfig`:

- `HugePages::Never` (default): standard 4 KiB pages
- `HugePages::Auto`: try `MAP_HUGETLB`, fall back to `MADV_HUGEPAGE` (transparent huge pages), then regular pages
- `HugePages::Require`: fail if huge pages are unavailable
