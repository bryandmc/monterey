# I/O Guide

All I/O in monterey goes through io_uring. There are no synchronous libc calls for operations that have io_uring opcodes.

## File I/O

### Opening Files

```rust
use monterey::{open, OpenFlags, FixedFd};
use std::path::Path;

// Read-only
let fd = open(Path::new("/data/file.dat"), OpenFlags::read_only()).await?;

// Read-write, create if missing
let fd = open(Path::new("/data/new.dat"), OpenFlags {
    read: true,
    write: true,
    create: true,
    ..Default::default()
}).await?;

// O_DIRECT (bypasses page cache, routes to IOPOLL ring)
let fd = open(Path::new("/data/direct.dat"), OpenFlags::read_direct()).await?;
```

Non-O_DIRECT files use direct fd installation — the kernel installs the fd directly into the ring's fixed file table. O_DIRECT files need registration on both the main ring and IOPOLL ring, so they use a normal open + register sequence.

### Reading

monterey provides several read variants:

```rust
use monterey::{read, read_buf, read_buf_n, read_into, read_direct, acquire_buf_async};

// Auto-acquire a registered buffer, read into it
let buf_ref = read(fd, 0).await?;
let data: &[u8] = buf_ref.as_slice();

// Read into a caller-provided registered buffer
let owned = acquire_buf_async().await;
let buf_ref = read_buf(fd, 0, owned).await?;

// Read a specific number of bytes (useful for read-modify-write)
let mut owned = acquire_buf_async().await;
let n = read_buf_n(fd, 0, &mut owned, 4096).await?;

// Read into a plain &mut [u8] (no registered buffer)
let mut buf = vec![0u8; 4096];
let n = read_into(fd, 0, &mut buf).await?;

// O_DIRECT read (routes to IOPOLL ring)
let owned = acquire_buf_async().await;
let buf_ref = read_direct(fd, 0, owned).await?;
```

**Which variant to use:**
- `read()` — simplest, auto-acquires buffer, good default
- `read_buf()` / `read_buf_n()` — when you manage your own buffer lifecycle (e.g., read-modify-write patterns)
- `read_into()` — when you already have a `&mut [u8]` and don't need kernel-pinned buffers
- `read_direct()` — for O_DIRECT files (already opened with `OpenFlags::read_direct()`)

### Writing

```rust
use monterey::{write, write_buf, write_buf_n, write_direct};

// Write from a user slice (simplest)
let n = write(fd, 0, b"hello world").await?;

// Write from a registered buffer (zero-copy, kernel pages pre-pinned)
let n = write_buf(fd, 0, &owned_buf).await?;

// Write a specific number of bytes from a registered buffer
let n = write_buf_n(fd, 0, &owned_buf, 4096).await?;

// O_DIRECT write
let n = write_direct(fd, 0, &owned_buf).await?;
```

### Durability

```rust
use monterey::{fsync, fdatasync, sync_file_range};

// Full fsync (data + metadata)
fsync(fd).await?;

// Data-only sync (metadata may lag)
fdatasync(fd).await?;

// Fine-grained: flush specific byte range
sync_file_range(fd, offset, len,
    libc::SYNC_FILE_RANGE_WRITE | libc::SYNC_FILE_RANGE_WAIT_AFTER
).await?;
```

### Space Management

```rust
use monterey::{fallocate, ftruncate, fadvise};

// Pre-allocate 1 GiB (avoids fragmentation, prevents ENOSPC mid-write)
fallocate(fd, 0, 1 << 30, 0).await?;

// Punch a hole (deallocate range, keep file size)
fallocate(fd, offset, len,
    libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE
).await?;

// Truncate or extend file
ftruncate(fd, new_size).await?;

// Hint sequential access (aggressive readahead)
fadvise(fd, 0, 0, libc::POSIX_FADV_SEQUENTIAL).await?;

// Drop pages from cache after scan
fadvise(fd, 0, len, libc::POSIX_FADV_DONTNEED).await?;
```

### Directory Operations

```rust
use monterey::{mkdir, rename, rename_noreplace, unlink, rmdir, statx, dirsync, StatxMask};

mkdir(Path::new("/data/subdir"), 0o755).await?;
rename(Path::new("/tmp/file"), Path::new("/data/file")).await?;
rename_noreplace(Path::new("/tmp/file"), Path::new("/data/file")).await?;  // fails if target exists
unlink(Path::new("/data/old")).await?;
rmdir(Path::new("/data/subdir")).await?;

// statx — query file metadata
let st = statx(Path::new("/data/file"), StatxMask::BASIC_STATS).await?;

// fsync a directory (ensures metadata like renames are durable)
dirsync(Path::new("/data")).await?;
```

## Network I/O

### TCP

```rust
use monterey::{tcp_listen, tcp_listen_reuseport, tcp_connect, accept_once, accept};
use monterey::{recv, send, send_zc, close};
use std::net::SocketAddr;

// Create a TCP listener
let listener = tcp_listen("127.0.0.1:8080".parse()?, 1024).await?;

// With SO_REUSEPORT (multiple cores can bind the same address)
let listener = tcp_listen_reuseport("0.0.0.0:8080".parse()?, 1024).await?;

// Accept a single connection (includes peer address)
let (conn_fd, peer_addr) = accept_once(listener).await?;

// Multishot accept (stream of connections, higher throughput)
let mut stream = accept(listener);
// Poll stream for incoming connections...

// Connect to a remote server
let fd = tcp_connect("10.0.0.1:9090".parse()?).await?;

// Send data
send(fd, b"hello").await?;

// Zero-copy send (kernel sends directly from user pages)
let result = send_zc(fd, b"large payload").await?;

// Multishot recv (stream of buffers from provided ring)
let mut stream = recv(fd, 0);  // buf_group = 0
// Poll stream for incoming data...

// Close
close(fd).await?;
```

### UDP

```rust
use monterey::{udp_bind, udp_connect, send_to, recv_from};

// Bind a UDP socket
let fd = udp_bind("0.0.0.0:5353".parse()?).await?;

// Send to a specific address
send_to(fd, b"query", "8.8.8.8:53".parse()?).await?;

// Receive (writes into caller's buffer)
let mut buf = [0u8; 1500];
let (n, peer) = recv_from(fd, &mut buf).await?;

// Connected UDP
let fd = udp_connect("0.0.0.0:0".parse()?, "10.0.0.1:9090".parse()?).await?;
send(fd, b"data").await?;
```

### Multishot Operations

Multishot accept and recv submit a single SQE that generates multiple CQEs — one per incoming connection or message. This amortizes the cost of SQE submission across many completions.

```rust
use monterey::{accept, recv, AcceptStream, RecvStream};
use std::pin::Pin;

// Multishot accept
let mut stream = accept(listener);
loop {
    let (fd, peer) = match futures::future::poll_fn(|cx| {
        Pin::new(&mut stream).poll_next(cx)
    }).await {
        Some(Ok((fd, peer))) => (fd, peer),
        Some(Err(e)) => break,
        None => break,
    };
    // handle connection...
}

// Multishot recv
let mut stream = recv(fd, 0);
loop {
    let buf = match futures::future::poll_fn(|cx| {
        Pin::new(&mut stream).poll_next(cx)
    }).await {
        Some(Ok(buf)) => buf,
        _ => break,
    };
    let data: &[u8] = buf.as_slice();
    // process data...
    // buf is automatically recycled to provided ring on drop
}
```

## NVMe Passthrough

monterey submits NVMe commands directly to character devices (`/dev/ngXnY`) via 128-byte SQEs (`IORING_OP_URING_CMD`). This bypasses the block layer entirely.

```rust
use monterey::{NvmeDevice, nvme_read, nvme_write, nvme_flush, OwnedBuf};
use std::path::Path;

// Open device and discover parameters
let dev = NvmeDevice::open(Path::new("/dev/ng0n1")).await?;
let params = dev.params();
println!("LBA size: {} B, MDTS: {} B", params.lba_size, params.mdts);

// Read LBA 0 into a registered buffer
let buf_ref = nvme_read(&dev, 0, 1).await?;
let data: &[u8] = buf_ref.as_slice();

// Write data to LBA 0
let write_buf = OwnedBuf::from_slice(data);
nvme_write(&dev, 0, &write_buf).await?;

// Flush volatile write cache
if params.vwc_enabled {
    nvme_flush(&dev).await?;
}
```

## Pipes and Splice

`pipe()` creates a kernel pipe with both ends as direct fixed fds. `splice()` moves data between a pipe and a socket/file without copying through userspace.

```rust
use monterey::{pipe, splice, tee, SpliceFlags, close};

// Create a pipe
let (read_end, write_end) = pipe().await?;

// Splice data from a socket to a pipe (zero-copy receive)
let n = splice(socket_fd, None, write_end, None, 65536, SpliceFlags::default()).await?;

// Splice data from a pipe to another socket (zero-copy send)
splice(read_end, None, dest_fd, None, n, SpliceFlags::default()).await?;

// Tee: duplicate pipe data (like tee(1) — data remains in source pipe)
let n = tee(pipe_read, pipe_write2, 65536, SpliceFlags::default()).await?;
```

This pattern is used by the `tcp_proxy` example for zero-copy bidirectional proxying:

```
client ──splice──► pipe ──splice──► upstream
client ◄──splice── pipe ◄──splice── upstream
```

## IoChain: Linked SQE Submission

`IoChain` lets you submit multiple ordered I/O operations atomically in a single ring submission. The kernel executes them in order via `IOSQE_IO_LINK`. If any operation fails, subsequent ones are cancelled.

```rust
use monterey::IoChain;

// Write WAL → fdatasync → write header (1 submission, 3 ops)
IoChain::new()
    .write_fixed(wal_fd, wal_offset, &wal_buf, wal_len)
    .fdatasync(wal_fd)
    .write_fixed(data_fd, 0, &header_buf, header_len)
    .submit()
    .await?;
```

This is critical for databases: it ensures the WAL is durable before the header is updated, all in a single kernel round-trip.

## Buffer Management

### Buffer Types

| Type | Size | Source | Use Case |
|------|------|--------|----------|
| `OwnedBuf` | 128 KiB | Fixed pool (`acquire_buf_async()`) | File/NVMe reads and writes |
| `BufferRef` | varies | Returned from `read()` / `read_buf()` | Immutable view of read data |
| `ProvidedBufRef` | 4 KiB | Provided ring (kernel-selected) | Network recv completions |
| `DetachedBuf` | 4 KiB | `ProvidedBufRef::detach()` | Zero-copy recv→write |

### OwnedBuf Lifecycle

```rust
use monterey::acquire_buf_async;

// Acquire a registered buffer (suspends if pool is exhausted)
let buf = acquire_buf_async().await;

// Write data into it
buf.as_mut_slice()[..4].copy_from_slice(&[1, 2, 3, 4]);

// Use with write_buf / write_direct / nvme_write
write_buf(fd, 0, &buf).await?;

// Or convert to BufferRef after a read
let buf_ref = read_buf(fd, 0, buf).await?;
let data: &[u8] = buf_ref.as_slice();
// BufferRef is recycled back to the pool on drop
```

### Zero-Copy Recv→Write

```rust
// Receive data into provided ring buffer
let provided_buf: ProvidedBufRef = /* from multishot recv */;

// Detach from the provided ring (prevents recycling until we're done)
let detached: DetachedBuf = provided_buf.detach();

// Write directly to a file using the same buffer — no copy
write_provided(file_fd, offset, detached).await?;
// Buffer is recycled to provided ring on drop
```
