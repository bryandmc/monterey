# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Build Commands

```bash
cargo build                          # Debug build
cargo build --release                # Release build (LTO, codegen-units=1, opt-level=3)
cargo check                          # Type-check without linking
cargo test                           # Run all tests
cargo bench --bench nvme_iops        # Run a specific benchmark
cargo run --example echo_server      # Run an example
```

Requires **Linux 6.16+** (uses IORING_OP_PIPE, IORING_OP_BIND, IORING_OP_LISTEN, DEFER_TASKRUN, SINGLE_ISSUER). NVMe examples/benchmarks need a character device at `/dev/ngXnY`.

## Architecture

Monterey is a **thread-per-core async runtime built on io_uring**. No work-stealing, no shared runqueues, no cross-core hot-path synchronization. Each OS thread pins to a CPU and owns its own reactor, executor, buffer pool, and rings.

### Crate Dependency Layers

```
monterey (runtime)          ← entry point: Runtime::start(), re-exports, cross-core APIs
├── monterey-executor       ← task storage (Slab), scheduler trait, event loop, waker
│   └── monterey-reactor    ← io_uring ring setup, SQE submission, CQE dispatch, fixed fd table
│       └── monterey-buffers ← fixed buffer pool, provided buffer rings, alignment
├── monterey-fs             ← file open/read/write/fsync/splice/pipe/statx (all via ring)
├── monterey-net            ← TCP/UDP, multishot accept/recv, zero-copy RX
├── monterey-nvme           ← NVMe passthrough via 128-byte SQEs (URING_CMD)
├── monterey-timer          ← sleep/timeout futures via IORING_OP_TIMEOUT
├── monterey-sync           ← mutex, rwlock, semaphore, notify + kernel futex variants
└── monterey-channel        ← bounded/unbounded/oneshot channels (intra-core only, !Send)
```

### Two-Ring Architecture

Each core owns up to two io_uring instances:

- **Main ring** (128-byte SQEs): NVMe passthrough, network, timers, MSG_RING. Interrupt-driven.
- **IOPOLL ring** (optional): Dedicated to O_DIRECT file I/O. Kernel-polled completions (no interrupts) for lower latency. O_DIRECT reads/writes auto-route here when available.

### The Submit-and-Await Pattern

All I/O operations follow this structure — no exceptions:

```rust
let slot = CURRENT_REACTOR.with(|r| {
    let mut guard = r.borrow_mut();
    let reactor = guard.as_mut().expect("not on monterey core");

    let ud = reactor.next_user_data(monterey_reactor::OpType::Io);
    let slot = monterey_reactor::CompletionSlot::new();
    reactor.completion_map_insert(ud, slot.clone());

    let sqe = io_uring::opcode::Something::new(...)
        .build()
        .user_data(ud);

    reactor.push_sqe(sqe);
    slot
});

let (result, flags) = YieldOnCompletion::new(slot).await;
check_io_result(result)?;
```

`CompletionSlot` is `Rc<Cell<>>` (single-threaded, no atomics). The reactor fills it on CQE dispatch; the `YieldOnCompletion` future polls it.

### User Data Encoding

Every SQE's 64-bit `user_data` encodes operation metadata:
```
Bits 63-56: OpType (Io, Timeout, MsgRing, FutexWait)
Bits 55-32: SlotIdx (24-bit slab index)
Bits 31-0:  Generation (32-bit ABA guard)
```

### Key Invariants

- **All fds must be registered** as `FixedFd` before use in SQEs. Call `reactor.register_files(&[raw_fd])` after obtaining a raw fd from the ring.
- **All I/O goes through the ring** — no synchronous libc calls for operations that have io_uring opcodes. The only exceptions are `setsockopt` (no io_uring opcode) and `clock_gettime` (not I/O).
- **Everything is `!Send`** at the core level. Cross-core work uses `spawn_on()` (requires `Send + 'static`) delivered via `IORING_OP_MSG_RING`.
- **Fire-and-forget SQEs** use `user_data=0` — the CQE is silently discarded by `dispatch_cqe`. Used for error-path cleanup (e.g., closing a fd after bind failure).

### Cross-Core Messaging

Cores communicate via `IORING_OP_MSG_RING`. Message types encoded in `CQE.res`: RemoteWake, SpawnRemote, AppMessage, Shutdown. Payload in `CQE.user_data`. No atomics — kernel-mediated.

### NVMe Passthrough

Uses 128-byte SQEs (`Entry128`) with `IORING_OP_URING_CMD` to send NVMe commands directly to `/dev/ngXnY` character devices. `NvmeDevice::open()` discovers namespace parameters (LBA size, MDTS) via an Identify Namespace admin command.

### Event Loop (per-core)

1. Poll CQEs from main ring → wake tasks
2. Poll CQEs from IOPOLL ring (non-blocking)
3. Process MSG_RING messages (remote wake, spawn, shutdown)
4. Run ready tasks via scheduler
5. Flush pending SQEs on both rings
6. If idle: block via `submit_and_wait` (with 1ms timeout if IOPOLL in-flight)
