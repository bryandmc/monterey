# Getting Started

## Installation

Add monterey to your `Cargo.toml`:

```toml
[dependencies]
monterey = { path = "crates/runtime" }
```

monterey requires **Linux 6.7+** and **Rust 1.75+**.

## Your First Server

Here's a minimal TCP echo server:

```rust
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;

use monterey::{
    Runtime, RuntimeConfig,
    FixedFd,
    tcp_listen, accept_once, recv, send, close,
    spawn,
};

fn main() -> std::io::Result<()> {
    let addr: SocketAddr = "127.0.0.1:8080".parse().unwrap();

    let config = RuntimeConfig {
        core_count: 1,
        init_fn: Some(Arc::new(move || {
            spawn(run_server(addr));
        })),
        ..RuntimeConfig::default()
    };

    let (_handle, join) = Runtime::start(config)?;
    join.join()
}

async fn run_server(addr: SocketAddr) {
    let listener = tcp_listen(addr, 1024).await.unwrap();
    let buf_group = 0u16;

    loop {
        let (fd, peer) = accept_once(listener).await.unwrap();
        spawn(echo_connection(fd, buf_group));
    }
}

async fn echo_connection(fd: FixedFd, buf_group: u16) {
    let mut stream = recv(fd, buf_group);

    loop {
        let buf = match futures::future::poll_fn(|cx| {
            Pin::new(&mut stream).poll_next(cx)
        }).await {
            Some(Ok(b)) => b,
            _ => break,
        };
        let _ = send(fd, buf.as_slice()).await;
    }
    let _ = close(fd).await;
}
```

Run it:

```bash
cargo run --example echo_server
# In another terminal:
echo "hello" | nc 127.0.0.1 8080
```

## RuntimeConfig

`RuntimeConfig` controls how the runtime starts:

```rust
pub struct RuntimeConfig {
    /// Number of core threads. Defaults to available logical CPUs.
    pub core_count: usize,

    /// io_uring ring configuration (SQ size, flags, IOPOLL settings).
    pub ring: RingConfig,

    /// Buffer pool sizes, huge page policy, provided ring settings.
    pub buffers: BufferConfig,

    /// Called once per core after initialization. Use `spawn()` inside
    /// to queue initial tasks.
    pub init_fn: Option<Arc<dyn Fn() + Send + Sync>>,
}
```

**`core_count`**: Set to the number of cores you want to use. Each core gets its own thread, io_uring instance, buffer pool, and scheduler. Set to `1` for single-threaded workloads. The default uses all available CPUs.

**`init_fn`**: This function runs once on every core thread after the reactor, buffers, and executor are initialized. Use it to spawn your initial tasks. Use `current_core_id()` inside to run different logic on different cores:

```rust
use monterey::{spawn, current_core_id};

let config = RuntimeConfig {
    core_count: 4,
    init_fn: Some(Arc::new(|| {
        match current_core_id() {
            0 => spawn(accept_connections()),
            _ => spawn(background_work()),
        };
    })),
    ..RuntimeConfig::default()
};
```

## Key Mental Model

### Everything is `!Send`

Within a core, nothing crosses thread boundaries. `Rc`, `Cell`, `RefCell` — all fine. No `Arc`, no `Mutex`, no atomics needed. This is the performance advantage of thread-per-core: zero synchronization overhead on the hot path.

The only exception is `spawn_on()`, which sends a `Send + 'static` future to another core via `IORING_OP_MSG_RING`.

### One Reactor Per Core

Each core thread owns its own io_uring instance(s). All I/O operations (file, network, timers) are submitted as SQEs to the local ring and completed as CQEs. There are no shared rings between cores.

### All I/O Through the Ring

monterey never uses synchronous libc calls for I/O operations that have io_uring opcodes. File open, read, write, socket create, bind, listen, accept, connect, send, recv, close — everything goes through io_uring. The only exceptions are `setsockopt` (no io_uring opcode exists) and `clock_gettime` (not I/O).

### No Implicit Allocations

Buffer management is explicit. The runtime pre-allocates two tiers of buffers at startup:

- **Provided ring buffers** (4 KiB): used by multishot recv. The kernel picks a buffer from the ring on each completion.
- **Fixed pool buffers** (128 KiB): used for file and NVMe I/O. Acquired via `acquire_buf_async()` or the pool directly.

Both tiers are registered with the kernel once via `IORING_REGISTER_BUFFERS`, eliminating per-I/O `copy_from_user`/`copy_to_user` overhead.

## Next Steps

- [Architecture](architecture.md) — understand the two-ring design, event loop, and buffer system
- [I/O Guide](io-guide.md) — file, network, NVMe, and pipe operations
- [Concurrency](concurrency.md) — tasks, channels, sync primitives, and cross-core communication
