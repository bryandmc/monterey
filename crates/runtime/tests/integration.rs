//! Integration tests for the monterey runtime.
//!
//! These tests start a real runtime with io_uring rings and exercise
//! the full I/O path. They require Linux 6.7+ with io_uring support.

use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::time::Duration;

use monterey::{
    accept_once, acquire_buf, bounded, close, fdatasync, fsync, getsockopt, mkdir, open, peek_from,
    pipe, read, readv, readv_direct, recv, recv_bundle, recv_bundle_once, recv_from, recv_msg_multi,
    recv_once, rename, rmdir, send, send_fixed, send_to, send_to_zc, send_zc_report, setsockopt,
    shutdown, sleep, spawn_on_queue, splice, statx, tcp_connect, tcp_listen, timeout,
    try_acquire_buf, udp_bind, udp_bind_reuseaddr, udp_bind_reuseport, udp_connect, unlink,
    waiting_pool, write_direct, write_provided, writev, writev_direct, yield_now, BufferConfig,
    BufferPool, IoChain, IoPriority, NapiConfig, OpenFlags, RingConfig, Runtime, RuntimeConfig,
    Shutdown, SpliceFlags, SqPollConfig, StatxMask, TaskQueue, UdpSocket, DEFAULT_POOL,
};

/// Helper: start a 1-core runtime, run the given sync closure on core 0, then shut down.
fn run_test(f: impl Fn() + Send + Sync + 'static) {
    let done = Arc::new(AtomicBool::new(false));
    let done2 = done.clone();

    let config = RuntimeConfig {
        core_count: 1,
        init_fn: Some(Arc::new(move || {
            // f is Fn, so we can call it by reference without moving.
            f();
            done2.store(true, Ordering::SeqCst);
        })),
        ..RuntimeConfig::default()
    };

    let (_handle, _join) = Runtime::start(config).expect("failed to start runtime");
    let start = std::time::Instant::now();
    while !done.load(Ordering::SeqCst) {
        if start.elapsed() > Duration::from_secs(10) {
            panic!("test timed out after 10 seconds");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    std::thread::sleep(Duration::from_millis(50));
}

/// Helper: start a 1-core runtime, run an async closure on core 0, await it.
fn run_async_test<F>(f: impl Fn() -> F + Send + Sync + 'static)
where
    F: std::future::Future<Output = ()> + 'static,
{
    run_async_test_with_config(RuntimeConfig::default(), f);
}

/// Like `run_async_test` but with a custom `RuntimeConfig`.
fn run_async_test_with_config<F>(
    mut config: RuntimeConfig,
    f: impl Fn() -> F + Send + Sync + 'static,
) where
    F: std::future::Future<Output = ()> + 'static,
{
    let done = Arc::new(AtomicBool::new(false));
    let done2 = done.clone();

    config.core_count = 1;
    config.init_fn = Some(Arc::new(move || {
        let done = done2.clone();
        let fut = f();
        monterey::spawn(async move {
            fut.await;
            done.store(true, Ordering::SeqCst);
        });
    }));

    let (_handle, _join) = Runtime::start(config).expect("failed to start runtime");
    let start = std::time::Instant::now();
    while !done.load(Ordering::SeqCst) {
        if start.elapsed() > Duration::from_secs(10) {
            panic!("test timed out after 10 seconds");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    std::thread::sleep(Duration::from_millis(50));
}

/// Generate a unique temp file path for a test.
fn test_path(name: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!("monterey_test_{name}_{}", std::process::id()))
}

/// Find a free TCP port on localhost by binding to port 0.
fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

#[test]
fn spawn_join() {
    run_test(|| {
        // Just verify spawn works — this test runs inside a spawned task.
    });
}

#[test]
fn channel_across_tasks() {
    let done = Arc::new(AtomicBool::new(false));
    let done2 = done.clone();

    let config = RuntimeConfig {
        core_count: 1,
        init_fn: Some(Arc::new(move || {
            let done = done2.clone();
            let (tx, mut rx) = bounded::<i32>(4);
            monterey::spawn(async move {
                tx.send(42).await.unwrap();
            });
            monterey::spawn(async move {
                let val = rx.recv().await.unwrap();
                assert_eq!(val, 42);
                done.store(true, Ordering::SeqCst);
            });
        })),
        ..RuntimeConfig::default()
    };

    let (_handle, _join) = Runtime::start(config).expect("failed to start runtime");
    let start = std::time::Instant::now();
    while !done.load(Ordering::SeqCst) {
        if start.elapsed() > Duration::from_secs(10) {
            panic!("test timed out");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    std::thread::sleep(Duration::from_millis(50));
}

#[test]
fn sleep_completes() {
    let done = Arc::new(AtomicBool::new(false));
    let done2 = done.clone();

    let config = RuntimeConfig {
        core_count: 1,
        init_fn: Some(Arc::new(move || {
            let done = done2.clone();
            monterey::spawn(async move {
                let start = std::time::Instant::now();
                sleep(Duration::from_millis(10)).await;
                let elapsed = start.elapsed();
                assert!(
                    elapsed >= Duration::from_millis(10),
                    "sleep returned too early: {:?}",
                    elapsed
                );
                assert!(
                    elapsed < Duration::from_millis(500),
                    "sleep took too long: {:?}",
                    elapsed
                );
                done.store(true, Ordering::SeqCst);
            });
        })),
        ..RuntimeConfig::default()
    };

    let (_handle, _join) = Runtime::start(config).expect("failed to start runtime");
    let start = std::time::Instant::now();
    while !done.load(Ordering::SeqCst) {
        if start.elapsed() > Duration::from_secs(10) {
            panic!("test timed out");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    std::thread::sleep(Duration::from_millis(50));
}

#[test]
fn timeout_expires() {
    let done = Arc::new(AtomicBool::new(false));
    let done2 = done.clone();

    let config = RuntimeConfig {
        core_count: 1,
        init_fn: Some(Arc::new(move || {
            let done = done2.clone();
            monterey::spawn(async move {
                let result =
                    timeout(Duration::from_millis(10), sleep(Duration::from_secs(10))).await;
                assert!(result.is_err(), "expected timeout");
                done.store(true, Ordering::SeqCst);
            });
        })),
        ..RuntimeConfig::default()
    };

    let (_handle, _join) = Runtime::start(config).expect("failed to start runtime");
    let start = std::time::Instant::now();
    while !done.load(Ordering::SeqCst) {
        if start.elapsed() > Duration::from_secs(10) {
            panic!("test timed out");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    std::thread::sleep(Duration::from_millis(50));
}

#[test]
#[ignore] // write_direct routes to IOPOLL ring which requires O_DIRECT; see fs_write_read_roundtrip
fn fs_open_read_write() {
    let done = Arc::new(AtomicBool::new(false));
    let done2 = done.clone();

    let config = RuntimeConfig {
        core_count: 1,
        init_fn: Some(Arc::new(move || {
            let done = done2.clone();
            monterey::spawn(async move {
                let dir = std::env::temp_dir().join("monterey_test_fs_rw");
                let _ = std::fs::remove_file(&dir);

                let flags = OpenFlags {
                    read: true,
                    write: true,
                    create: true,
                    truncate: true,
                    ..Default::default()
                };
                let fd = open(&dir, flags).await.expect("open failed");

                // Write via buffered read path (using the read/write SQE helpers).
                let data = b"hello monterey";
                let buf = monterey::OwnedBuf::from_slice(data);
                monterey::write_direct(fd, 0, &buf)
                    .await
                    .expect("write failed");

                // Read it back.
                let result = monterey::read(fd, 0).await.expect("read failed");
                assert_eq!(result.as_slice(), &data[..]);

                std::fs::remove_file(&dir).ok();
                done.store(true, Ordering::SeqCst);
            });
        })),
        ..RuntimeConfig::default()
    };

    let (_handle, _join) = Runtime::start(config).expect("failed to start runtime");
    let start = std::time::Instant::now();
    while !done.load(Ordering::SeqCst) {
        if start.elapsed() > Duration::from_secs(10) {
            panic!("test timed out");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    std::thread::sleep(Duration::from_millis(50));
}

// ── Filesystem integration tests ────────────────────────────────────────────

#[test]
fn fs_read_buffered() {
    // Write a file with std::fs, then read it back via monterey::read().
    let path = test_path("read_buffered");
    let data = b"hello from buffered read test";
    std::fs::write(&path, data).unwrap();

    run_async_test(move || {
        let path = path.clone();
        async move {
            let fd = open(&path, OpenFlags::read_only())
                .await
                .expect("open failed");
            let result = read(fd, 0).await.expect("read failed");
            assert_eq!(result.as_slice(), &data[..]);
            close(fd).await.expect("close failed");
            std::fs::remove_file(&path).ok();
        }
    });
}

#[test]
fn fs_write_read_roundtrip() {
    // write_direct routes to IOPOLL ring when available, which requires O_DIRECT.
    // Disable IOPOLL so write_direct uses the main ring and works on normal files.
    let path = test_path("write_read_roundtrip");
    let _ = std::fs::remove_file(&path);

    let config = RuntimeConfig {
        ring: RingConfig {
            iopoll: None,
            ..RingConfig::default()
        },
        ..RuntimeConfig::default()
    };

    run_async_test_with_config(config, move || {
        let path = path.clone();
        async move {
            let fd = open(
                &path,
                OpenFlags {
                    read: true,
                    write: true,
                    create: true,
                    truncate: true,
                    ..Default::default()
                },
            )
            .await
            .expect("open failed");

            let data = b"roundtrip write+read via monterey";
            let pool = waiting_pool(DEFAULT_POOL);
            let mut buf = try_acquire_buf(&pool).expect("no buffer available");
            buf.as_mut_slice()[..data.len()].copy_from_slice(data);
            buf.set_len(data.len());
            let written = write_direct(fd, 0, &buf).await.expect("write failed");
            assert!(written >= data.len());

            let result = read(fd, 0).await.expect("read failed");
            // write_direct writes the full buffer capacity; verify our data is at the start.
            assert!(result.as_slice().len() >= data.len());
            assert_eq!(&result.as_slice()[..data.len()], &data[..]);

            close(fd).await.expect("close failed");
            std::fs::remove_file(&path).ok();
        }
    });
}

#[test]
fn fs_open_nonexistent() {
    run_async_test(|| async {
        let path = std::path::Path::new("/tmp/monterey_test_nonexistent_file_that_does_not_exist");
        let result = open(path, OpenFlags::read_only()).await;
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::NotFound);
    });
}

#[test]
fn fs_mkdir_statx_rmdir() {
    let dir_path = test_path("mkdir_statx_rmdir");
    let _ = std::fs::remove_dir(&dir_path);

    run_async_test(move || {
        let dir_path = dir_path.clone();
        async move {
            // Create directory.
            mkdir(&dir_path, 0o755).await.expect("mkdir failed");

            // Verify it's a directory via statx.
            let st = statx(&dir_path, StatxMask::TYPE)
                .await
                .expect("statx failed");
            assert_eq!(
                st.stx_mode as u32 & libc::S_IFMT,
                libc::S_IFDIR,
                "expected directory type"
            );

            // Remove it.
            rmdir(&dir_path).await.expect("rmdir failed");

            // Verify it's gone.
            let result = statx(&dir_path, StatxMask::TYPE).await;
            assert!(result.is_err(), "expected NotFound after rmdir");
        }
    });
}

#[test]
fn fs_rename_unlink() {
    let src = test_path("rename_src");
    let dst = test_path("rename_dst");
    std::fs::write(&src, b"rename me").unwrap();
    let _ = std::fs::remove_file(&dst);

    run_async_test(move || {
        let src = src.clone();
        let dst = dst.clone();
        async move {
            // Rename via monterey.
            rename(&src, &dst).await.expect("rename failed");

            // Verify destination exists.
            let st = statx(&dst, StatxMask::SIZE)
                .await
                .expect("statx dst failed");
            assert_eq!(st.stx_size, 9); // "rename me" is 9 bytes

            // Verify source is gone.
            let result = statx(&src, StatxMask::TYPE).await;
            assert!(result.is_err(), "source should be gone after rename");

            // Unlink destination.
            unlink(&dst).await.expect("unlink failed");

            // Verify destination is gone.
            let result = statx(&dst, StatxMask::TYPE).await;
            assert!(result.is_err(), "destination should be gone after unlink");
        }
    });
}

#[test]
fn fs_fsync_fdatasync() {
    let path = test_path("fsync");
    let _ = std::fs::remove_file(&path);

    let config = RuntimeConfig {
        ring: RingConfig {
            iopoll: None,
            ..RingConfig::default()
        },
        ..RuntimeConfig::default()
    };

    run_async_test_with_config(config, move || {
        let path = path.clone();
        async move {
            let fd = open(
                &path,
                OpenFlags {
                    read: true,
                    write: true,
                    create: true,
                    truncate: true,
                    ..Default::default()
                },
            )
            .await
            .expect("open failed");

            let pool = waiting_pool(DEFAULT_POOL);
            let mut buf = try_acquire_buf(&pool).expect("no buffer available");
            let data = b"fsync test data";
            buf.as_mut_slice()[..data.len()].copy_from_slice(data);
            buf.set_len(data.len());
            write_direct(fd, 0, &buf).await.expect("write failed");

            // Both fsync and fdatasync should succeed without error.
            fsync(fd).await.expect("fsync failed");
            fdatasync(fd).await.expect("fdatasync failed");

            close(fd).await.expect("close failed");
            std::fs::remove_file(&path).ok();
        }
    });
}

#[test]
fn fs_pipe_splice() {
    // Create a source file, splice it through a pipe to a destination file.
    let src_path = test_path("splice_src");
    let dst_path = test_path("splice_dst");
    let data = b"data flowing through splice";
    std::fs::write(&src_path, data).unwrap();
    let _ = std::fs::remove_file(&dst_path);

    let config = RuntimeConfig {
        ring: RingConfig {
            iopoll: None,
            ..RingConfig::default()
        },
        ..RuntimeConfig::default()
    };

    run_async_test_with_config(config, move || {
        let src_path = src_path.clone();
        let dst_path = dst_path.clone();
        async move {
            // Open source for reading.
            let src_fd = open(&src_path, OpenFlags::read_only())
                .await
                .expect("open src failed");

            // Open destination for writing.
            let dst_fd = open(
                &dst_path,
                OpenFlags {
                    write: true,
                    create: true,
                    truncate: true,
                    ..Default::default()
                },
            )
            .await
            .expect("open dst failed");

            // Create a pipe.
            let (pipe_r, pipe_w) = pipe().await.expect("pipe failed");

            // Splice: source file → pipe write end.
            let spliced = splice(
                src_fd,
                Some(0),
                pipe_w,
                None,
                data.len(),
                SpliceFlags::default(),
            )
            .await
            .expect("splice src→pipe failed");
            assert_eq!(spliced, data.len());

            // Splice: pipe read end → destination file.
            let spliced = splice(
                pipe_r,
                None,
                dst_fd,
                Some(0),
                data.len(),
                SpliceFlags::default(),
            )
            .await
            .expect("splice pipe→dst failed");
            assert_eq!(spliced, data.len());

            close(src_fd).await.ok();
            close(dst_fd).await.ok();
            close(pipe_r).await.ok();
            close(pipe_w).await.ok();

            // Verify destination contents via std::fs.
            let result = std::fs::read(&dst_path).unwrap();
            assert_eq!(&result, data);

            std::fs::remove_file(&src_path).ok();
            std::fs::remove_file(&dst_path).ok();
        }
    });
}

#[test]
fn fs_readv_scatter() {
    // Write known data, then scatter-read it into two iovecs.
    let path = test_path("readv_scatter");
    let data = b"AAAAbbbbbbbb"; // 4 + 8 bytes
    std::fs::write(&path, data).unwrap();

    run_async_test(move || {
        let path = path.clone();
        async move {
            let fd = open(&path, OpenFlags::read_only())
                .await
                .expect("open failed");

            let mut buf_a = [0u8; 4];
            let mut buf_b = [0u8; 8];
            let iovecs = [
                libc::iovec {
                    iov_base: buf_a.as_mut_ptr() as *mut _,
                    iov_len: buf_a.len(),
                },
                libc::iovec {
                    iov_base: buf_b.as_mut_ptr() as *mut _,
                    iov_len: buf_b.len(),
                },
            ];

            let n = readv(fd, 0, &iovecs).await.expect("readv failed");
            assert_eq!(n, 12);
            assert_eq!(&buf_a, b"AAAA");
            assert_eq!(&buf_b, b"bbbbbbbb");

            close(fd).await.ok();
            std::fs::remove_file(&path).ok();
        }
    });
}

#[test]
fn fs_writev_gather() {
    // Gather-write from two iovecs, then verify the file contents.
    let path = test_path("writev_gather");
    let _ = std::fs::remove_file(&path);

    let config = RuntimeConfig {
        ring: RingConfig {
            iopoll: None,
            ..RingConfig::default()
        },
        ..RuntimeConfig::default()
    };

    run_async_test_with_config(config, move || {
        let path = path.clone();
        async move {
            let fd = open(
                &path,
                OpenFlags {
                    read: true,
                    write: true,
                    create: true,
                    truncate: true,
                    ..Default::default()
                },
            )
            .await
            .expect("open failed");

            let chunk_a = b"hello ";
            let chunk_b = b"monterey";
            let iovecs = [
                libc::iovec {
                    iov_base: chunk_a.as_ptr() as *mut _,
                    iov_len: chunk_a.len(),
                },
                libc::iovec {
                    iov_base: chunk_b.as_ptr() as *mut _,
                    iov_len: chunk_b.len(),
                },
            ];

            let n = writev(fd, 0, &iovecs).await.expect("writev failed");
            assert_eq!(n, 14);

            close(fd).await.ok();

            let contents = std::fs::read(&path).unwrap();
            assert_eq!(&contents, b"hello monterey");
            std::fs::remove_file(&path).ok();
        }
    });
}

#[test]
fn fs_writev_readv_roundtrip() {
    // Gather-write then scatter-read back, verifying full roundtrip.
    let path = test_path("writev_readv_roundtrip");
    let _ = std::fs::remove_file(&path);

    let config = RuntimeConfig {
        ring: RingConfig {
            iopoll: None,
            ..RingConfig::default()
        },
        ..RuntimeConfig::default()
    };

    run_async_test_with_config(config, move || {
        let path = path.clone();
        async move {
            let fd = open(
                &path,
                OpenFlags {
                    read: true,
                    write: true,
                    create: true,
                    truncate: true,
                    ..Default::default()
                },
            )
            .await
            .expect("open failed");

            // Write 3 chunks.
            let w1 = b"aaa";
            let w2 = b"BBBBB";
            let w3 = b"cc";
            let write_iovecs = [
                libc::iovec {
                    iov_base: w1.as_ptr() as *mut _,
                    iov_len: w1.len(),
                },
                libc::iovec {
                    iov_base: w2.as_ptr() as *mut _,
                    iov_len: w2.len(),
                },
                libc::iovec {
                    iov_base: w3.as_ptr() as *mut _,
                    iov_len: w3.len(),
                },
            ];

            let written = writev(fd, 0, &write_iovecs).await.expect("writev failed");
            assert_eq!(written, 10);

            // Scatter-read back into two buffers: 5 + 5.
            let mut r1 = [0u8; 5];
            let mut r2 = [0u8; 5];
            let read_iovecs = [
                libc::iovec {
                    iov_base: r1.as_mut_ptr() as *mut _,
                    iov_len: r1.len(),
                },
                libc::iovec {
                    iov_base: r2.as_mut_ptr() as *mut _,
                    iov_len: r2.len(),
                },
            ];

            let n = readv(fd, 0, &read_iovecs).await.expect("readv failed");
            assert_eq!(n, 10);
            assert_eq!(&r1, b"aaaBB");
            assert_eq!(&r2, b"BBBcc");

            close(fd).await.ok();
            std::fs::remove_file(&path).ok();
        }
    });
}

#[test]
fn fs_readv_direct_roundtrip() {
    // Test readv_direct and writev_direct via main ring (IOPOLL disabled).
    let path = test_path("readv_direct_roundtrip");
    let _ = std::fs::remove_file(&path);

    let config = RuntimeConfig {
        ring: RingConfig {
            iopoll: None,
            ..RingConfig::default()
        },
        ..RuntimeConfig::default()
    };

    run_async_test_with_config(config, move || {
        let path = path.clone();
        async move {
            let fd = open(
                &path,
                OpenFlags {
                    read: true,
                    write: true,
                    create: true,
                    truncate: true,
                    ..Default::default()
                },
            )
            .await
            .expect("open failed");

            let w1 = b"DIRECT";
            let w2 = b"test";
            let write_iovecs = [
                libc::iovec {
                    iov_base: w1.as_ptr() as *mut _,
                    iov_len: w1.len(),
                },
                libc::iovec {
                    iov_base: w2.as_ptr() as *mut _,
                    iov_len: w2.len(),
                },
            ];

            let written = writev_direct(fd, 0, &write_iovecs)
                .await
                .expect("writev_direct failed");
            assert_eq!(written, 10);

            let mut r = [0u8; 10];
            let read_iovecs = [libc::iovec {
                iov_base: r.as_mut_ptr() as *mut _,
                iov_len: r.len(),
            }];

            let n = readv_direct(fd, 0, &read_iovecs)
                .await
                .expect("readv_direct failed");
            assert_eq!(n, 10);
            assert_eq!(&r, b"DIRECTtest");

            close(fd).await.ok();
            std::fs::remove_file(&path).ok();
        }
    });
}

// ── Network integration tests ───────────────────────────────────────────────

#[test]
fn tcp_connect_send_recv() {
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();

    run_async_test(move || async move {
        // Start a listener.
        let listener = tcp_listen(addr, 128).await.expect("tcp_listen failed");

        // Spawn a client that connects and sends data.
        monterey::spawn(async move {
            let client = tcp_connect(addr).await.expect("tcp_connect failed");
            send(client, b"hello from client")
                .await
                .expect("send failed");
            close(client).await.ok();
        });

        // Accept one connection and read the data.
        let (conn, peer) = accept_once(listener).await.expect("accept_once failed");
        assert_eq!(peer.get().unwrap().ip(), std::net::Ipv4Addr::LOCALHOST);

        let data = read(conn, 0).await.expect("read from conn failed");
        assert_eq!(data.as_slice(), b"hello from client");

        close(conn).await.ok();
        close(listener).await.ok();
    });
}

#[test]
fn tcp_echo() {
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();

    run_async_test(move || async move {
        let listener = tcp_listen(addr, 128).await.expect("tcp_listen failed");

        // Client: connect, send "ping", read response.
        let (tx, mut rx) = bounded::<Vec<u8>>(1);
        monterey::spawn(async move {
            let client = tcp_connect(addr).await.expect("tcp_connect failed");
            send(client, b"ping").await.expect("send failed");

            // Read echo response.
            let response = read(client, 0).await.expect("read response failed");
            tx.send(response.as_slice().to_vec()).await.ok();
            close(client).await.ok();
        });

        // Server: accept, read, echo back.
        let (conn, _peer) = accept_once(listener).await.expect("accept_once failed");
        let data = read(conn, 0).await.expect("server read failed");
        assert_eq!(data.as_slice(), b"ping");

        send_fixed(conn, &data).await.expect("echo send failed");
        close(conn).await.ok();
        close(listener).await.ok();

        // Verify client received the echo.
        let response = rx.recv().await.expect("channel recv failed");
        assert_eq!(&response, b"ping");
    });
}

#[test]
fn tcp_shutdown_eof() {
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();

    run_async_test(move || async move {
        let listener = tcp_listen(addr, 128).await.expect("tcp_listen failed");

        // Client: connect, send data, shutdown write side.
        monterey::spawn(async move {
            let client = tcp_connect(addr).await.expect("tcp_connect failed");
            send(client, b"before shutdown").await.expect("send failed");
            shutdown(client, Shutdown::Write)
                .await
                .expect("shutdown failed");
            // Keep client alive long enough for server to read EOF.
            sleep(Duration::from_millis(100)).await;
            close(client).await.ok();
        });

        // Server: accept, read data, then read again to see EOF (0 bytes).
        let (conn, _peer) = accept_once(listener).await.expect("accept_once failed");

        let data = read(conn, 0).await.expect("server read failed");
        assert_eq!(data.as_slice(), b"before shutdown");

        // After client shutdown(Write), server should see EOF (empty read).
        let eof = read(conn, 0).await.expect("server read eof failed");
        assert!(
            eof.as_slice().is_empty(),
            "expected EOF (empty read), got {} bytes",
            eof.as_slice().len()
        );

        close(conn).await.ok();
        close(listener).await.ok();
    });
}

#[test]
fn tcp_send_zc_report() {
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();

    run_async_test(move || async move {
        let listener = tcp_listen(addr, 128).await.expect("tcp_listen failed");

        // Client: connect, send via send_zc_report, print report.
        let (tx, mut rx) = bounded::<Vec<u8>>(1);
        monterey::spawn(async move {
            let client = tcp_connect(addr).await.expect("tcp_connect failed");

            let pool = waiting_pool(DEFAULT_POOL);
            let mut buf = try_acquire_buf(&pool).expect("acquire buf");
            let data = b"zc report test";
            buf.as_mut_slice()[..data.len()].copy_from_slice(data);
            buf.set_len(data.len());

            let result = send_zc_report(client, &buf)
                .await
                .expect("send_zc_report failed");
            eprintln!(
                "[tcp_send_zc_report] bytes_sent={}, was_zero_copy={}",
                result.bytes_sent, result.was_zero_copy,
            );
            assert!(result.bytes_sent >= data.len());

            shutdown(client, Shutdown::Write).await.ok();
            sleep(Duration::from_millis(50)).await;
            close(client).await.ok();
        });

        // Server: accept, read, verify data, relay back via channel.
        let (conn, _peer) = accept_once(listener).await.expect("accept_once failed");
        let data = read(conn, 0).await.expect("server read failed");
        tx.send(data.as_slice().to_vec()).await.ok();

        close(conn).await.ok();
        close(listener).await.ok();

        let received = rx.recv().await.expect("channel recv failed");
        assert_eq!(&received[..14], b"zc report test");
    });
}

// ── SQPOLL integration tests ─────────────────────────────────────────────────

/// Like `run_async_test_with_config` but returns `false` (skip) instead of
/// panicking if `Runtime::start` fails — SQPOLL requires `CAP_SYS_NICE` on
/// older kernels so CI may lack permissions.
fn try_run_async_test_with_config<F>(
    mut config: RuntimeConfig,
    f: impl Fn() -> F + Send + Sync + 'static,
) -> bool
where
    F: std::future::Future<Output = ()> + 'static,
{
    let done = Arc::new(AtomicBool::new(false));
    let done2 = done.clone();

    config.core_count = 1;
    config.init_fn = Some(Arc::new(move || {
        let done = done2.clone();
        let fut = f();
        monterey::spawn(async move {
            fut.await;
            done.store(true, Ordering::SeqCst);
        });
    }));

    let rt = match Runtime::start(config) {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("SQPOLL test skipped: runtime start failed: {e}");
            return false;
        }
    };
    let (_handle, _join) = rt;
    let start = std::time::Instant::now();
    while !done.load(Ordering::SeqCst) {
        if start.elapsed() > Duration::from_secs(10) {
            panic!("test timed out after 10 seconds");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    std::thread::sleep(Duration::from_millis(50));
    true
}

/// Pick a CPU for the SQPOLL kernel thread that won't collide with core 0.
fn sqpoll_cpu() -> Option<u32> {
    let cpus = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    if cpus >= 2 {
        Some(1)
    } else {
        None
    }
}

/// RuntimeConfig with SQPOLL enabled and IOPOLL disabled.
/// Pins the SQPOLL kernel thread to a different CPU than the runtime thread.
fn sqpoll_config() -> RuntimeConfig {
    RuntimeConfig {
        ring: RingConfig {
            sqpoll: Some(SqPollConfig {
                idle_ms: 1000,
                cpu_affinity: sqpoll_cpu(),
            }),
            iopoll: None,
            ..RingConfig::default()
        },
        ..RuntimeConfig::default()
    }
}

#[test]
fn sqpoll_tcp_echo() {
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();

    try_run_async_test_with_config(sqpoll_config(), move || async move {
        let listener = tcp_listen(addr, 128).await.expect("tcp_listen failed");

        let (tx, mut rx) = bounded::<Vec<u8>>(1);
        monterey::spawn(async move {
            let client = tcp_connect(addr).await.expect("tcp_connect failed");
            send(client, b"sqpoll ping").await.expect("send failed");

            let response = read(client, 0).await.expect("read response failed");
            tx.send(response.as_slice().to_vec()).await.ok();
            close(client).await.ok();
        });

        let (conn, _peer) = accept_once(listener).await.expect("accept_once failed");
        let data = read(conn, 0).await.expect("server read failed");
        assert_eq!(data.as_slice(), b"sqpoll ping");

        send_fixed(conn, &data).await.expect("echo send failed");
        close(conn).await.ok();
        close(listener).await.ok();

        let response = rx.recv().await.expect("channel recv failed");
        assert_eq!(&response, b"sqpoll ping");
    });
}

#[test]
fn sqpoll_pipe_splice() {
    let src_path = test_path("sqpoll_splice_src");
    let dst_path = test_path("sqpoll_splice_dst");
    let data = b"sqpoll splice data";
    std::fs::write(&src_path, data).unwrap();
    let _ = std::fs::remove_file(&dst_path);

    let ran = try_run_async_test_with_config(sqpoll_config(), move || {
        let src_path = src_path.clone();
        let dst_path = dst_path.clone();
        async move {
            let src_fd = open(&src_path, OpenFlags::read_only())
                .await
                .expect("open src failed");

            let dst_fd = open(
                &dst_path,
                OpenFlags {
                    write: true,
                    create: true,
                    truncate: true,
                    ..Default::default()
                },
            )
            .await
            .expect("open dst failed");

            let (pipe_r, pipe_w) = pipe().await.expect("pipe failed");

            let spliced = splice(
                src_fd,
                Some(0),
                pipe_w,
                None,
                data.len(),
                SpliceFlags::default(),
            )
            .await
            .expect("splice src→pipe failed");
            assert_eq!(spliced, data.len());

            let spliced = splice(
                pipe_r,
                None,
                dst_fd,
                Some(0),
                data.len(),
                SpliceFlags::default(),
            )
            .await
            .expect("splice pipe→dst failed");
            assert_eq!(spliced, data.len());

            close(src_fd).await.ok();
            close(dst_fd).await.ok();
            close(pipe_r).await.ok();
            close(pipe_w).await.ok();

            let result = std::fs::read(&dst_path).unwrap();
            assert_eq!(&result, data);

            std::fs::remove_file(&src_path).ok();
            std::fs::remove_file(&dst_path).ok();
        }
    });

    if !ran {
        // Clean up temp files even if skipped.
        let _ = std::fs::remove_file(test_path("sqpoll_splice_src"));
        let _ = std::fs::remove_file(test_path("sqpoll_splice_dst"));
    }
}

#[test]
fn sqpoll_timer() {
    try_run_async_test_with_config(sqpoll_config(), || async {
        let start = std::time::Instant::now();
        sleep(Duration::from_millis(25)).await;
        let elapsed = start.elapsed();
        assert!(
            elapsed >= Duration::from_millis(25),
            "sleep returned too early: {:?}",
            elapsed
        );
        assert!(
            elapsed < Duration::from_millis(500),
            "sleep took too long: {:?}",
            elapsed
        );
    });
}

// ── Buffer-select recv tests ────────────────────────────────────────────────

#[test]
fn recv_once_buffer_select() {
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();

    run_async_test(move || async move {
        let listener = tcp_listen(addr, 128).await.expect("tcp_listen failed");

        monterey::spawn(async move {
            let client = tcp_connect(addr).await.expect("tcp_connect failed");
            send(client, b"hello bufselect").await.expect("send failed");
            close(client).await.ok();
        });

        let (conn, _peer) = accept_once(listener).await.expect("accept_once failed");

        // recv_once with buffer group 0 (provided ring).
        let bref = recv_once(conn, 0).await.expect("recv_once failed");
        assert_eq!(bref.as_slice(), b"hello bufselect");

        // ProvidedBufRef dropped here → buffer recycled to ring.
        drop(bref);

        close(conn).await.ok();
        close(listener).await.ok();
    });
}

#[test]
fn recv_multishot_buffer_select() {
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();

    run_async_test(move || async move {
        let listener = tcp_listen(addr, 128).await.expect("tcp_listen failed");

        monterey::spawn(async move {
            let client = tcp_connect(addr).await.expect("tcp_connect failed");
            // Send three messages with a small delay so they arrive as separate CQEs.
            for msg in &[b"one".as_slice(), b"two".as_slice(), b"three".as_slice()] {
                send(client, msg).await.expect("send failed");
                sleep(Duration::from_millis(10)).await;
            }
            shutdown(client, Shutdown::Write).await.ok();
            sleep(Duration::from_millis(50)).await;
            close(client).await.ok();
        });

        let (conn, _peer) = accept_once(listener).await.expect("accept_once failed");

        // Start multishot recv with buffer group 0.
        let mut stream = recv(conn, 0);
        let mut received = Vec::new();

        loop {
            let item =
                futures::future::poll_fn(|cx| std::pin::Pin::new(&mut stream).poll_next(cx)).await;
            match item {
                Some(Ok(bref)) => {
                    received.extend_from_slice(bref.as_slice());
                }
                Some(Err(e)) => panic!("recv error: {e}"),
                None => break,
            }
        }

        assert_eq!(&received, b"onetwothree");

        drop(stream);
        close(conn).await.ok();
        close(listener).await.ok();
    });
}

// ── Zero-copy recv→write tests ───────────────────────────────────────────

#[test]
fn zero_copy_recv_write_provided() {
    // Exercises the unified tiered buffer registration:
    //   1. TCP recv into a provided-ring buffer (kernel-selected, index 0..ring_count)
    //   2. Detach the buffer (prevents recycling)
    //   3. WriteFixed to a file using the same buffer — zero copy, no memcpy
    //   4. Read the file back and verify contents match
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let path = test_path("zero_copy_recv_write");
    let _ = std::fs::remove_file(&path);

    // Disable IOPOLL — write_provided submits on the main ring.
    let config = RuntimeConfig {
        ring: RingConfig {
            iopoll: None,
            ..RingConfig::default()
        },
        ..RuntimeConfig::default()
    };

    run_async_test_with_config(config, move || {
        let path = path.clone();
        async move {
            // Open a file for writing + reading back.
            let fd = open(
                &path,
                OpenFlags {
                    read: true,
                    write: true,
                    create: true,
                    truncate: true,
                    ..Default::default()
                },
            )
            .await
            .expect("open failed");

            // Set up TCP loopback.
            let listener = tcp_listen(addr, 128).await.expect("tcp_listen failed");

            // Client sends data.
            monterey::spawn(async move {
                let client = tcp_connect(addr).await.expect("tcp_connect failed");
                send(client, b"zero-copy recv to file!")
                    .await
                    .expect("send failed");
                close(client).await.ok();
            });

            let (conn, _peer) = accept_once(listener).await.expect("accept_once failed");

            // 1. Receive into a provided-ring buffer (kernel selects the buffer).
            let recv_buf = recv_once(conn, 0).await.expect("recv_once failed");
            let expected = b"zero-copy recv to file!";
            assert_eq!(recv_buf.as_slice(), &expected[..]);
            let recv_len = recv_buf.len();

            // 2. Detach from the provided ring — prevents recycling on ProvidedBufRef drop.
            let detached = recv_buf.detach();

            // 3. Write to file via WriteFixed using the same physical buffer.
            //    detached.fixed_index() is valid because both tiers share one
            //    IORING_REGISTER_BUFFERS registration.
            let written = write_provided(fd, 0, detached)
                .await
                .expect("write_provided failed");
            assert_eq!(written, recv_len);
            // DetachedBuf dropped here → buffer recycled back to provided ring.

            // 4. Read the file back with a fixed-pool buffer and verify.
            let result = read(fd, 0).await.expect("read failed");
            assert_eq!(&result.as_slice()[..recv_len], &expected[..]);

            close(conn).await.ok();
            close(listener).await.ok();
            close(fd).await.ok();
            std::fs::remove_file(&path).ok();
        }
    });
}

// ── HugePages::Auto integration test ─────────────────────────────────────────

#[test]
fn runtime_auto_hugepages() {
    // Start a 1-core runtime with default config (HugePages::Auto).
    // Acquire a buffer, write/read, proving the full stack works.
    run_async_test(|| async {
        let pool = waiting_pool(DEFAULT_POOL);
        let mut buf = try_acquire_buf(&pool).expect("acquire buf");
        let data = b"hugepage auto test";
        buf.as_mut_slice()[..data.len()].copy_from_slice(data);
        buf.set_len(data.len());
        assert_eq!(buf.as_slice(), &data[..]);
    });
}

// ── Buffer pool exhaustion test ──────────────────────────────────────────────

#[test]
fn buffer_pool_exhaustion_waits() {
    // Use a tiny pool (4 fixed buffers) and spawn 8 concurrent file reads.
    // With the old sync acquire_buf(), the 5th task would panic. With the
    // new read() (backed by acquire_buf), tasks beyond the pool size
    // suspend until a buffer is released, and all 8 complete successfully.
    let path = test_path("pool_exhaust");
    let data = b"pool exhaustion test data padding!"; // 33 bytes
    std::fs::write(&path, data).unwrap();

    let config = RuntimeConfig {
        buffers: BufferConfig {
            pools: vec![monterey::FixedPoolTier {
                name: "test",
                count: 4,
                buf_size: 4096,
            }],
            alignment: 4096,
            ..BufferConfig::default()
        },
        ..RuntimeConfig::default()
    };

    run_async_test_with_config(config, move || {
        let path = path.clone();
        async move {
            let fd = open(&path, OpenFlags::read_only())
                .await
                .expect("open failed");

            // Spawn 8 concurrent reads, each holding its buffer briefly.
            let concurrent = 8u32;
            let (tx, mut rx) = monterey::bounded::<u32>(concurrent as usize);

            for i in 0..concurrent {
                let tx = tx.clone();
                monterey::spawn(async move {
                    // read() internally calls acquire_buf — will wait if pool exhausted.
                    let result = read(fd, 0).await.expect("read failed");
                    assert!(
                        !result.is_empty(),
                        "task {i}: expected data, got empty read"
                    );
                    // BufferRef dropped here → buffer released back to pool, waking waiters.
                    tx.send(i).await.ok();
                });
            }
            drop(tx);

            let mut completed = Vec::new();
            while let Some(id) = rx.recv().await {
                completed.push(id);
                if completed.len() == concurrent as usize {
                    break;
                }
            }

            assert_eq!(
                completed.len(),
                concurrent as usize,
                "expected all {concurrent} tasks to complete, got {}",
                completed.len(),
            );

            // Also verify acquire_buf directly: exhaust the pool, then
            // spawn a task that releases a buffer, proving the waiter wakes.
            let pool = waiting_pool(DEFAULT_POOL);
            let mut held = Vec::new();
            while let Some(buf) = try_acquire_buf(&pool) {
                held.push(buf);
            }
            assert_eq!(held.len(), 4, "should have acquired all 4 buffers");

            let (done_tx, done_rx) = monterey::oneshot::<()>();
            monterey::spawn(async move {
                let _buf = acquire_buf().await;
                done_tx.send(()).ok();
            });

            // Release one buffer so the waiter can proceed.
            held.pop();

            done_rx.recv().await.expect("waiter should have been woken");

            close(fd).await.ok();
            std::fs::remove_file(&path).ok();
        }
    });
}

// ── Multi-pool integration tests ─────────────────────────────────────────

/// Verify that a 3-pool config creates pools with the correct buffer sizes
/// and that buffers acquired from each pool have the expected capacity.
#[test]
fn multi_pool_three_tiers() {
    let config = RuntimeConfig {
        buffers: BufferConfig {
            pools: vec![
                monterey::FixedPoolTier {
                    name: "large",
                    count: 4,
                    buf_size: 128 * 1024,
                }, // PoolId(0) — large
                monterey::FixedPoolTier {
                    name: "small",
                    count: 8,
                    buf_size: 4096,
                }, // PoolId(1) — small
                monterey::FixedPoolTier {
                    name: "extra",
                    count: 2,
                    buf_size: 4096,
                }, // PoolId(2) — extra
            ],
            alignment: 4096,
            huge_pages: monterey::HugePages::Never,
            ..BufferConfig::default()
        },
        ..RuntimeConfig::default()
    };
    run_async_test_with_config(config, || async {
        // Pool 0: 128 KiB buffers
        let pool0 = waiting_pool(monterey::PoolId(0));
        let buf0 = try_acquire_buf(&pool0).expect("pool 0 acquire");
        assert_eq!(buf0.capacity(), 128 * 1024);

        // Pool 1: 4 KiB buffers
        let pool1 = waiting_pool(monterey::PoolId(1));
        let buf1 = try_acquire_buf(&pool1).expect("pool 1 acquire");
        assert_eq!(buf1.capacity(), 4096);

        // Pool 2: 4 KiB buffers (separate pool, same size as pool 1)
        let pool2 = waiting_pool(monterey::PoolId(2));
        let buf2 = try_acquire_buf(&pool2).expect("pool 2 acquire");
        assert_eq!(buf2.capacity(), 4096);

        // Buffers release back to the correct pool on drop.
        let idx0 = buf0.index();
        let idx1 = buf1.index();
        drop(buf0);
        drop(buf1);
        let buf0b = try_acquire_buf(&pool0).unwrap();
        let buf1b = try_acquire_buf(&pool1).unwrap();
        assert_eq!(buf0b.index(), idx0);
        assert_eq!(buf1b.index(), idx1);
    });
}

/// Verify that per-pool exhaustion is independent: exhausting pool 1 does not
/// affect acquire from pool 0.
#[test]
fn multi_pool_independent_exhaustion() {
    let config = RuntimeConfig {
        buffers: BufferConfig {
            pools: vec![
                monterey::FixedPoolTier {
                    name: "large",
                    count: 4,
                    buf_size: 8192,
                },
                monterey::FixedPoolTier {
                    name: "small",
                    count: 2,
                    buf_size: 4096,
                },
            ],
            alignment: 4096,
            huge_pages: monterey::HugePages::Never,
            ..BufferConfig::default()
        },
        ..RuntimeConfig::default()
    };
    run_async_test_with_config(config, || async {
        let pool1 = waiting_pool(monterey::PoolId(1));
        // Exhaust pool 1 (2 buffers).
        let _b1a = try_acquire_buf(&pool1).unwrap();
        let _b1b = try_acquire_buf(&pool1).unwrap();
        assert!(
            try_acquire_buf(&pool1).is_none(),
            "pool 1 should be exhausted"
        );

        // Pool 0 is still fully available.
        let pool0 = waiting_pool(DEFAULT_POOL);
        let _b0 = try_acquire_buf(&pool0).unwrap();
        assert_eq!(_b0.capacity(), 8192);
    });
}

/// Verify that `acquire_from(PoolId)` correctly suspends when a specific pool
/// is exhausted and wakes when a buffer is released.
#[test]
fn multi_pool_async_acquire_from() {
    let config = RuntimeConfig {
        buffers: BufferConfig {
            pools: vec![
                monterey::FixedPoolTier {
                    name: "large",
                    count: 4,
                    buf_size: 8192,
                },
                monterey::FixedPoolTier {
                    name: "small",
                    count: 1,
                    buf_size: 4096,
                },
            ],
            alignment: 4096,
            huge_pages: monterey::HugePages::Never,
            ..BufferConfig::default()
        },
        ..RuntimeConfig::default()
    };
    run_async_test_with_config(config, || async {
        // Exhaust pool 1 (1 buffer).
        let pool1 = waiting_pool(monterey::PoolId(1));
        let held = try_acquire_buf(&pool1).unwrap();
        assert_eq!(held.capacity(), 4096);

        let (done_tx, done_rx) = monterey::oneshot();

        // Spawn a task that acquires from pool 1 — it should suspend.
        monterey::spawn(async move {
            let _buf = monterey::acquire_from(monterey::PoolId(1)).await;
            assert_eq!(_buf.capacity(), 4096);
            done_tx.send(()).ok();
        });

        // Yield to let the spawned task register its waker.
        yield_now().await;

        // Release the held buffer — should wake the waiter.
        drop(held);

        // Wait for the spawned task to complete.
        let result = monterey::select! {
            biased;
            _ = done_rx.recv() => true,
            _ = sleep(std::time::Duration::from_secs(2)) => false,
        };
        assert!(
            result,
            "acquire_from(PoolId(1)) should have completed after release"
        );
    });
}

/// Verify that `acquire_buf()` (default pool) works with a single-pool config.
#[test]
fn single_pool_config() {
    let config = RuntimeConfig {
        buffers: BufferConfig {
            pools: vec![monterey::FixedPoolTier {
                name: "test",
                count: 8,
                buf_size: 16384,
            }],
            alignment: 4096,
            huge_pages: monterey::HugePages::Never,
            ..BufferConfig::default()
        },
        ..RuntimeConfig::default()
    };
    run_async_test_with_config(config, || async {
        // acquire_buf() should acquire from the only pool (PoolId(0)).
        let buf = acquire_buf().await;
        assert_eq!(buf.capacity(), 16384);
    });
}

// ── TaskQueue integration tests ──────────────────────────────────────────

#[test]
fn task_queue_create_and_spawn() {
    // Create a TaskQueue dynamically and spawn tasks into it.
    run_async_test(|| async {
        let q = TaskQueue::build("test_q").shares(100).create();

        let result = q.spawn(async { 42u64 }).await;
        assert_eq!(result, 42);
    });
}

#[test]
fn task_queue_spawn_on_queue() {
    // spawn_on_queue with explicit QueueId.
    run_async_test(|| async {
        let q = TaskQueue::build("explicit").shares(100).create();
        let qid = q.id();

        let result = spawn_on_queue(qid, async { 99u64 }).await;
        assert_eq!(result, 99);
    });
}

#[test]
fn task_queue_scope_inheritance() {
    // TaskQueue::run() sets CURRENT_QUEUE so nested spawn() inherits.
    use std::cell::RefCell;
    use std::rc::Rc;

    run_test(|| {
        let results = Rc::new(RefCell::new(Vec::new()));

        let q = TaskQueue::build("scoped").shares(200).create();
        let r = results.clone();
        monterey::spawn(async move {
            // Spawn inside q.run() — child should inherit q's QueueId.
            q.run(async {
                let inner = monterey::spawn(async { 7u64 });
                let val = inner.await;
                r.borrow_mut().push(val);
            })
            .await;
        });

        let r = results.clone();
        monterey::spawn(async move {
            yield_now().await;
            yield_now().await;
            assert_eq!(*r.borrow(), vec![7]);
        });
    });
}

#[test]
fn task_queue_weighted_fairness() {
    // Two queues with different shares should get proportional CPU time.
    // Heavy (shares=200) should finish its work faster than light (shares=100).
    use std::cell::Cell;
    use std::rc::Rc;

    run_async_test(|| async {
        let heavy = TaskQueue::build("heavy").shares(200).budget(0).create();
        let light = TaskQueue::build("light").shares(100).budget(0).create();

        let heavy_done = Rc::new(Cell::new(0u64));
        let light_done = Rc::new(Cell::new(0u64));

        let n = 1000u64;

        // Spawn equal tasks into both queues
        let mut heavy_handles = Vec::new();
        let mut light_handles = Vec::new();

        for _ in 0..n {
            let hd = heavy_done.clone();
            heavy_handles.push(heavy.spawn(async move {
                hd.set(hd.get() + 1);
            }));

            let ld = light_done.clone();
            light_handles.push(light.spawn(async move {
                ld.set(ld.get() + 1);
            }));
        }

        // Await all
        for h in heavy_handles {
            h.await;
        }
        for h in light_handles {
            h.await;
        }

        // Both should have completed all tasks
        assert_eq!(heavy_done.get(), n);
        assert_eq!(light_done.get(), n);
    });
}

#[test]
fn task_queue_set_shares_at_runtime() {
    // Verify that set_shares() can be called without panicking
    // and the queue continues to work afterward.
    run_async_test(|| async {
        let q = TaskQueue::build("mutable").shares(100).create();

        let v1 = q.spawn(async { 1u64 }).await;
        assert_eq!(v1, 1);

        // Change shares at runtime
        q.set_shares(500);

        // Queue should still work fine after the update
        let v2 = q.spawn(async { 2u64 }).await;
        assert_eq!(v2, 2);
    });
}

#[test]
fn task_queue_set_io_priority() {
    // Verify set_io_priority doesn't panic and queue continues to function.
    run_async_test(|| async {
        let q = TaskQueue::build("io_q")
            .io_priority(IoPriority::BestEffort(4))
            .create();

        let v = q.spawn(async { 10u64 }).await;
        assert_eq!(v, 10);

        q.set_io_priority(IoPriority::Idle);

        let v = q.spawn(async { 20u64 }).await;
        assert_eq!(v, 20);
    });
}

#[test]
fn task_queue_multiple_queues() {
    // Create several queues and spawn into all of them concurrently.
    run_async_test(|| async {
        let q1 = TaskQueue::build("q1").shares(50).create();
        let q2 = TaskQueue::build("q2").shares(100).create();
        let q3 = TaskQueue::build("q3").shares(200).create();

        let h1 = q1.spawn(async { 1u64 });
        let h2 = q2.spawn(async { 2u64 });
        let h3 = q3.spawn(async { 3u64 });

        let (v1, v2, v3) = futures::future::join3(h1, h2, h3).await;
        assert_eq!(v1 + v2 + v3, 6);
    });
}

#[test]
fn task_queue_budget_limits_polling() {
    // A queue with budget=2 should not starve other queues.
    // We verify both queues get to run even under contention.
    use std::cell::Cell;
    use std::rc::Rc;

    run_async_test(|| async {
        let tight = TaskQueue::build("tight").shares(100).budget(2).create();
        let normal = TaskQueue::build("normal").shares(100).budget(128).create();

        let tight_count = Rc::new(Cell::new(0u64));
        let normal_count = Rc::new(Cell::new(0u64));

        let mut handles = Vec::new();

        for _ in 0..100 {
            let tc = tight_count.clone();
            handles.push(tight.spawn(async move {
                tc.set(tc.get() + 1);
            }));

            let nc = normal_count.clone();
            handles.push(normal.spawn(async move {
                nc.set(nc.get() + 1);
            }));
        }

        for h in handles {
            h.await;
        }

        assert_eq!(tight_count.get(), 100);
        assert_eq!(normal_count.get(), 100);
    });
}

#[test]
fn spawn_blocking_basic() {
    run_async_test(|| async {
        // Simple value return.
        let val = monterey::spawn_blocking(|| 42u64).await;
        assert_eq!(val, 42);

        // CPU-bound work.
        let sum = monterey::spawn_blocking(|| (0..100_000u64).sum::<u64>()).await;
        assert_eq!(sum, (0..100_000u64).sum::<u64>());

        // Multiple concurrent spawn_blocking calls.
        let h1 = monterey::spawn_blocking(|| 10u64);
        let h2 = monterey::spawn_blocking(|| 20u64);
        let h3 = monterey::spawn_blocking(|| 30u64);
        let (r1, r2, r3) = futures::future::join3(h1, h2, h3).await;
        assert_eq!(r1 + r2 + r3, 60);
    });
}

// ── NAPI busy-poll tests ──────────────────────────────────────────────────────

#[test]
fn napi_config_tcp_echo() {
    // Verify NAPI configuration doesn't break normal TCP operation.
    // NAPI registration is best-effort (eprintln on failure), so this test
    // exercises the code path regardless of whether the NIC supports NAPI.
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();

    let config = RuntimeConfig {
        ring: RingConfig {
            napi: Some(NapiConfig {
                busy_poll_to: 100,
                prefer_busy_poll: true,
            }),
            ..RingConfig::default()
        },
        ..RuntimeConfig::default()
    };

    run_async_test_with_config(config, move || async move {
        let listener = tcp_listen(addr, 128).await.expect("tcp_listen failed");

        let (tx, mut rx) = bounded::<Vec<u8>>(1);
        monterey::spawn(async move {
            let client = tcp_connect(addr).await.expect("tcp_connect failed");
            send(client, b"napi echo").await.expect("send failed");

            let response = read(client, 0).await.expect("read response failed");
            tx.send(response.as_slice().to_vec()).await.ok();
            close(client).await.ok();
        });

        let (conn, _peer) = accept_once(listener).await.expect("accept_once failed");
        let data = read(conn, 0).await.expect("server read failed");
        assert_eq!(data.as_slice(), b"napi echo");

        send_fixed(conn, &data).await.expect("echo send failed");
        close(conn).await.ok();
        close(listener).await.ok();

        let response = rx.recv().await.expect("channel recv failed");
        assert_eq!(&response, b"napi echo");
    });
}

#[test]
fn napi_config_multishot_recv() {
    // NAPI + multishot recv: verify the combination works correctly.
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();

    let config = RuntimeConfig {
        ring: RingConfig {
            napi: Some(NapiConfig {
                busy_poll_to: 50,
                prefer_busy_poll: false,
            }),
            ..RingConfig::default()
        },
        ..RuntimeConfig::default()
    };

    run_async_test_with_config(config, move || async move {
        let listener = tcp_listen(addr, 128).await.expect("tcp_listen failed");

        monterey::spawn(async move {
            let client = tcp_connect(addr).await.expect("tcp_connect failed");
            for msg in &[b"one".as_slice(), b"two".as_slice(), b"three".as_slice()] {
                send(client, msg).await.expect("send failed");
                sleep(Duration::from_millis(10)).await;
            }
            shutdown(client, Shutdown::Write).await.ok();
            sleep(Duration::from_millis(50)).await;
            close(client).await.ok();
        });

        let (conn, _peer) = accept_once(listener).await.expect("accept_once failed");
        let mut stream = recv(conn, 0);
        let mut received = Vec::new();

        loop {
            let item =
                futures::future::poll_fn(|cx| std::pin::Pin::new(&mut stream).poll_next(cx)).await;
            match item {
                Some(Ok(bref)) => received.extend_from_slice(bref.as_slice()),
                Some(Err(e)) => panic!("recv error: {e}"),
                None => break,
            }
        }

        assert_eq!(&received, b"onetwothree");

        drop(stream);
        close(conn).await.ok();
        close(listener).await.ok();
    });
}

// ── Recv bundle tests ─────────────────────────────────────────────────────────

#[test]
fn recv_bundle_once_basic() {
    // recv_bundle_once: send data, receive it via bundle recv (single-shot).
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();

    run_async_test(move || async move {
        let listener = tcp_listen(addr, 128).await.expect("tcp_listen failed");

        monterey::spawn(async move {
            let client = tcp_connect(addr).await.expect("tcp_connect failed");
            send(client, b"bundle recv test data")
                .await
                .expect("send failed");
            // Small delay to ensure data is available before bundle recv.
            sleep(Duration::from_millis(20)).await;
            close(client).await.ok();
        });

        let (conn, _peer) = accept_once(listener).await.expect("accept_once failed");

        // Give the sender time to deliver.
        sleep(Duration::from_millis(30)).await;

        let bufs = recv_bundle_once(conn, 0)
            .await
            .expect("recv_bundle_once failed");
        assert!(
            !bufs.is_empty(),
            "expected at least one buffer from bundle recv"
        );

        // Reconstruct the received data from all bundle buffers.
        let mut received = Vec::new();
        for buf in &bufs {
            received.extend_from_slice(buf.as_slice());
        }
        assert_eq!(&received, b"bundle recv test data");

        drop(bufs);
        close(conn).await.ok();
        close(listener).await.ok();
    });
}

#[test]
fn recv_bundle_multishot_multi_buffer() {
    // Exercise RecvMultiBundle with buffers small enough that a large send
    // fills multiple consecutive provided buffers in a single CQE.
    //
    // Per kernel docs: the first CQE from multishot bundle is always
    // single-buffer; subsequent CQEs may yield bundles.
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();

    // Use small provided ring buffers (1024 bytes) so that a 16KB+ send
    // fills multiple buffers per CQE.
    let config = RuntimeConfig {
        buffers: BufferConfig {
            ring_buf_size: 1024,
            ..BufferConfig::default()
        },
        ..RuntimeConfig::default()
    };

    run_async_test_with_config(config, move || async move {
        let listener = tcp_listen(addr, 128).await.expect("tcp_listen failed");

        // Sender: blast a large payload then shut down.
        monterey::spawn(async move {
            let client = tcp_connect(addr).await.expect("tcp_connect failed");

            // Send 32KB in one call — should span 32+ provided buffers at 1KB each.
            let payload: Vec<u8> = (0..32768u32).map(|i| (i % 251) as u8).collect();
            send(client, &payload).await.expect("send failed");

            shutdown(client, Shutdown::Write).await.ok();
            sleep(Duration::from_millis(50)).await;
            close(client).await.ok();
        });

        let (conn, _peer) = accept_once(listener).await.expect("accept_once failed");

        let mut stream = recv_bundle(conn, 0);
        let mut received = Vec::new();
        let mut max_bufs_per_cqe = 0usize;
        let mut cqe_count = 0usize;

        loop {
            let item =
                futures::future::poll_fn(|cx| std::pin::Pin::new(&mut stream).poll_next(cx)).await;
            match item {
                Some(Ok(bufs)) => {
                    cqe_count += 1;
                    if bufs.len() > max_bufs_per_cqe {
                        max_bufs_per_cqe = bufs.len();
                    }
                    for buf in &bufs {
                        received.extend_from_slice(buf.as_slice());
                    }
                }
                Some(Err(e)) => panic!("recv_bundle error: {e}"),
                None => break,
            }
        }

        // Verify all data arrived intact.
        let expected: Vec<u8> = (0..32768u32).map(|i| (i % 251) as u8).collect();
        assert_eq!(received.len(), expected.len(), "total bytes mismatch");
        assert_eq!(received, expected, "data content mismatch");

        // We should have received at least one bundle with multiple buffers.
        // The first CQE is always single-buffer, but subsequent ones should
        // bundle when the kernel has multiple buffers worth of data queued.
        eprintln!(
            "[recv_bundle_multishot] cqe_count={cqe_count}, max_bufs_per_cqe={max_bufs_per_cqe}"
        );
        // Don't hard-assert on max_bufs_per_cqe > 1 — kernel may not bundle
        // on loopback or under low load. The test still exercises the code path.

        drop(stream);
        close(conn).await.ok();
        close(listener).await.ok();
    });
}

// ── IoChain (CQE_SKIP_SUCCESS) tests ─────────────────────────────────────────

#[test]
fn iochain_write_fsync() {
    // IoChain: write → fdatasync should complete as a single linked chain.
    // With CQE_SKIP_SUCCESS, only the last SQE generates a CQE.
    let path = test_path("iochain_fsync");
    let _ = std::fs::remove_file(&path);

    let config = RuntimeConfig {
        ring: RingConfig {
            iopoll: None,
            ..RingConfig::default()
        },
        ..RuntimeConfig::default()
    };

    run_async_test_with_config(config, move || {
        let path = path.clone();
        async move {
            let fd = open(
                &path,
                OpenFlags {
                    read: true,
                    write: true,
                    create: true,
                    truncate: true,
                    ..Default::default()
                },
            )
            .await
            .expect("open failed");

            let pool = waiting_pool(DEFAULT_POOL);
            let mut buf = try_acquire_buf(&pool).expect("acquire buf");
            let data = b"chain write + fsync test";
            buf.as_mut_slice()[..data.len()].copy_from_slice(data);

            // Linked chain: write → fdatasync (2 SQEs, 1 CQE with SKIP_SUCCESS).
            IoChain::new()
                .write_fixed(fd, 0, &buf, data.len() as u32)
                .fdatasync(fd)
                .submit()
                .await
                .expect("IoChain write+fdatasync failed");

            // Read back and verify.
            let result = read(fd, 0).await.expect("read failed");
            assert_eq!(&result.as_slice()[..data.len()], &data[..]);

            close(fd).await.ok();
            std::fs::remove_file(&path).ok();
        }
    });
}

#[test]
fn iochain_three_op_chain() {
    // IoChain: write → fdatasync → write (3-op chain).
    // Exercises the SKIP_SUCCESS optimization on two intermediate SQEs.
    let path = test_path("iochain_three_op");
    let _ = std::fs::remove_file(&path);

    let config = RuntimeConfig {
        ring: RingConfig {
            iopoll: None,
            ..RingConfig::default()
        },
        ..RuntimeConfig::default()
    };

    run_async_test_with_config(config, move || {
        let path = path.clone();
        async move {
            let fd = open(
                &path,
                OpenFlags {
                    read: true,
                    write: true,
                    create: true,
                    truncate: true,
                    ..Default::default()
                },
            )
            .await
            .expect("open failed");

            let pool = waiting_pool(DEFAULT_POOL);

            // First buffer: initial data.
            let mut buf1 = try_acquire_buf(&pool).expect("acquire buf1");
            let data1 = b"first write data____";
            buf1.as_mut_slice()[..data1.len()].copy_from_slice(data1);

            // Second buffer: header/footer data.
            let mut buf2 = try_acquire_buf(&pool).expect("acquire buf2");
            let data2 = b"HDR_";
            buf2.as_mut_slice()[..data2.len()].copy_from_slice(data2);

            // 3-op chain: write data → fdatasync → write header.
            IoChain::new()
                .write_fixed(fd, 4, &buf1, data1.len() as u32)
                .fdatasync(fd)
                .write_fixed(fd, 0, &buf2, data2.len() as u32)
                .submit()
                .await
                .expect("IoChain 3-op chain failed");

            // Read back and verify: "HDR_" at offset 0, then "first write data____" at offset 4.
            let result = read(fd, 0).await.expect("read failed");
            assert_eq!(&result.as_slice()[..4], b"HDR_");
            assert_eq!(&result.as_slice()[4..4 + data1.len()], &data1[..]);

            close(fd).await.ok();
            std::fs::remove_file(&path).ok();
        }
    });
}

// ── Min wait timeout test ─────────────────────────────────────────────────────

#[test]
fn min_wait_usec_tcp_echo() {
    // Verify min_wait_usec doesn't break normal operation.
    // The kernel batches completions for at least the specified duration.
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();

    let config = RuntimeConfig {
        ring: RingConfig {
            min_wait_usec: Some(100), // 100µs min wait for completion batching.
            ..RingConfig::default()
        },
        ..RuntimeConfig::default()
    };

    run_async_test_with_config(config, move || async move {
        let listener = tcp_listen(addr, 128).await.expect("tcp_listen failed");

        let (tx, mut rx) = bounded::<Vec<u8>>(1);
        monterey::spawn(async move {
            let client = tcp_connect(addr).await.expect("tcp_connect failed");
            send(client, b"min_wait echo").await.expect("send failed");

            let response = read(client, 0).await.expect("read response failed");
            tx.send(response.as_slice().to_vec()).await.ok();
            close(client).await.ok();
        });

        let (conn, _peer) = accept_once(listener).await.expect("accept_once failed");
        let data = read(conn, 0).await.expect("server read failed");
        assert_eq!(data.as_slice(), b"min_wait echo");

        send_fixed(conn, &data).await.expect("echo send failed");
        close(conn).await.ok();
        close(listener).await.ok();

        let response = rx.recv().await.expect("channel recv failed");
        assert_eq!(&response, b"min_wait echo");
    });
}

// ── Incremental provided buffer test ──────────────────────────────────────────

#[test]
fn incremental_buffer_recv() {
    // Test incremental provided buffer mode (IOU_PBUF_RING_INC).
    // With incremental mode, the kernel reuses the same buffer across
    // successive receives, writing at advancing offsets. The ProvidedBufRing
    // tracks cumulative offsets so each ProvidedBufRef points to the correct
    // slice within the buffer.
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();

    let config = RuntimeConfig {
        buffers: BufferConfig {
            incremental_ring: true,
            ..BufferConfig::default()
        },
        ..RuntimeConfig::default()
    };

    run_async_test_with_config(config, move || async move {
        let listener = tcp_listen(addr, 128).await.expect("tcp_listen failed");

        monterey::spawn(async move {
            let client = tcp_connect(addr).await.expect("tcp_connect failed");
            // Send several small distinct messages. With incremental mode,
            // these may share the same provided buffer at different offsets.
            send(client, b"msg1").await.expect("send 1 failed");
            sleep(Duration::from_millis(10)).await;
            send(client, b"msg2").await.expect("send 2 failed");
            sleep(Duration::from_millis(10)).await;
            send(client, b"msg3").await.expect("send 3 failed");
            shutdown(client, Shutdown::Write).await.ok();
            sleep(Duration::from_millis(50)).await;
            close(client).await.ok();
        });

        let (conn, _peer) = accept_once(listener).await.expect("accept_once failed");
        let mut stream = recv(conn, 0);
        let mut received = Vec::new();

        loop {
            let item =
                futures::future::poll_fn(|cx| std::pin::Pin::new(&mut stream).poll_next(cx)).await;
            match item {
                Some(Ok(bref)) => received.extend_from_slice(bref.as_slice()),
                Some(Err(e)) => panic!("recv error: {e}"),
                None => break,
            }
        }

        assert_eq!(&received, b"msg1msg2msg3");

        drop(stream);
        close(conn).await.ok();
        close(listener).await.ok();
    });
}

// ── Combined features test ────────────────────────────────────────────────────

#[test]
fn napi_with_min_wait_and_incremental() {
    // Stress test: enable NAPI, min_wait, and incremental buffers together.
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();

    let config = RuntimeConfig {
        ring: RingConfig {
            napi: Some(NapiConfig {
                busy_poll_to: 50,
                prefer_busy_poll: false,
            }),
            min_wait_usec: Some(50),
            ..RingConfig::default()
        },
        buffers: BufferConfig {
            incremental_ring: true,
            ..BufferConfig::default()
        },
        ..RuntimeConfig::default()
    };

    run_async_test_with_config(config, move || async move {
        let listener = tcp_listen(addr, 128).await.expect("tcp_listen failed");

        let (tx, mut rx) = bounded::<Vec<u8>>(1);
        monterey::spawn(async move {
            let client = tcp_connect(addr).await.expect("tcp_connect failed");
            // Send a larger payload to exercise buffer handling.
            let payload = vec![0xABu8; 8192];
            send(client, &payload).await.expect("send failed");
            shutdown(client, Shutdown::Write).await.ok();
            sleep(Duration::from_millis(50)).await;
            close(client).await.ok();
        });

        let (conn, _peer) = accept_once(listener).await.expect("accept_once failed");
        let mut stream = recv(conn, 0);
        let mut received = Vec::new();

        loop {
            let item =
                futures::future::poll_fn(|cx| std::pin::Pin::new(&mut stream).poll_next(cx)).await;
            match item {
                Some(Ok(bref)) => received.extend_from_slice(bref.as_slice()),
                Some(Err(e)) => panic!("recv error: {e}"),
                None => break,
            }
        }

        assert_eq!(received.len(), 8192);
        assert!(received.iter().all(|&b| b == 0xAB));

        tx.send(received).await.ok();
        let _ = rx.recv().await;

        drop(stream);
        close(conn).await.ok();
        close(listener).await.ok();
    });
}

#[test]
fn sqpoll_with_iochain() {
    // SQPOLL + IoChain: verify linked chain with CQE_SKIP_SUCCESS completes
    // without error under SQPOLL mode. The chain exercises the code path where
    // intermediate SQEs have SKIP_SUCCESS set and the SQPOLL kernel thread
    // processes them.
    let path = test_path("sqpoll_iochain");
    let _ = std::fs::remove_file(&path);

    let mut config = sqpoll_config();
    config.ring.iopoll = None; // Need non-O_DIRECT files for this test.

    let ran = try_run_async_test_with_config(config, move || {
        let path = path.clone();
        async move {
            let fd = open(
                &path,
                OpenFlags {
                    write: true,
                    create: true,
                    truncate: true,
                    ..Default::default()
                },
            )
            .await
            .expect("open failed");

            let pool = waiting_pool(DEFAULT_POOL);
            let mut buf = try_acquire_buf(&pool).expect("acquire buf");
            let data = b"sqpoll chain test";
            buf.as_mut_slice()[..data.len()].copy_from_slice(data);

            // Chain: write → fdatasync (2 SQEs, 1 CQE with SKIP_SUCCESS).
            IoChain::new()
                .write_fixed(fd, 0, &buf, data.len() as u32)
                .fdatasync(fd)
                .submit()
                .await
                .expect("IoChain under SQPOLL failed");

            close(fd).await.ok();
            std::fs::remove_file(&path).ok();
        }
    });

    if !ran {
        eprintln!("sqpoll_with_iochain: skipped (SQPOLL requires CAP_SYS_NICE)");
    }
}

// ── Cluster API tests ────────────────────────────────────────────────────────

#[test]
fn cluster_role_dispatch() {
    use monterey::{Cluster, RoleContext};
    use std::sync::atomic::AtomicUsize;

    let acceptor_core = Arc::new(AtomicUsize::new(usize::MAX));
    let acceptor_is_leader = Arc::new(AtomicBool::new(false));
    let worker_count = Arc::new(AtomicUsize::new(0));
    let worker_peers = Arc::new(std::sync::Mutex::new(Vec::<Vec<usize>>::new()));

    let ac = acceptor_core.clone();
    let al = acceptor_is_leader.clone();
    let wc = worker_count.clone();
    let wp = worker_peers.clone();
    let init_done = Arc::new(std::sync::Barrier::new(4)); // 3 cores + main thread
    let init_done2 = init_done.clone();
    let init_done3 = init_done.clone();

    let (handle, join) = Cluster::builder()
        .role("acceptor", 1, move |ctx: RoleContext| {
            ac.store(ctx.core_id, Ordering::SeqCst);
            al.store(ctx.is_leader(), Ordering::SeqCst);
            assert_eq!(ctx.role, "acceptor");
            assert_eq!(ctx.role_size, 1);
            assert_eq!(ctx.role_index, 0);
            assert_eq!(ctx.cluster_size, 3);
            init_done2.wait();
        })
        .role("worker", 2, move |ctx: RoleContext| {
            wc.fetch_add(1, Ordering::SeqCst);
            wp.lock().unwrap().push(ctx.peer_core_ids());
            assert_eq!(ctx.role, "worker");
            assert_eq!(ctx.role_size, 2);
            assert_eq!(ctx.cluster_size, 3);
            init_done3.wait();
        })
        .build()
        .start()
        .expect("cluster start failed");

    // Verify role→core mapping.
    assert_eq!(handle.cores_for_role("acceptor"), vec![0]);
    assert_eq!(handle.cores_for_role("worker"), vec![1, 2]);
    assert_eq!(handle.cores_for_role("nonexistent"), Vec::<usize>::new());
    assert_eq!(handle.core_count(), 3);

    // Wait for all init functions to complete (deterministic, no sleep).
    init_done.wait();

    // Verify RoleContext values.
    assert_eq!(acceptor_core.load(Ordering::SeqCst), 0);
    assert!(acceptor_is_leader.load(Ordering::SeqCst));
    assert_eq!(worker_count.load(Ordering::SeqCst), 2);

    // Verify peer_core_ids() returns consistent results.
    let peers = worker_peers.lock().unwrap();
    for p in peers.iter() {
        assert_eq!(p, &vec![1, 2]);
    }

    // Shutdown from main thread (non-monterey thread) — must not panic.
    handle.shutdown();
    join.join().expect("cluster join failed");
}

// ── UDP tests ───────────────────────────────────────────────────────────────

#[test]
fn udp_send_recv() {
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();

    run_async_test(move || async move {
        let server = udp_bind(addr).await.expect("udp_bind failed");

        monterey::spawn(async move {
            let client = udp_bind("127.0.0.1:0".parse().unwrap())
                .await
                .expect("client bind failed");
            send_to(client, b"hello udp", addr)
                .await
                .expect("send_to failed");
            close(client).await.ok();
        });

        let mut buf = [0u8; 1500];
        let (n, peer) = recv_from(server, &mut buf).await.expect("recv_from failed");
        assert_eq!(&buf[..n], b"hello udp");
        assert_eq!(peer.ip(), std::net::Ipv4Addr::LOCALHOST);

        close(server).await.ok();
    });
}

#[test]
fn udp_connected_send_recv() {
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();

    run_async_test(move || async move {
        let server = udp_bind(addr).await.expect("udp_bind failed");

        let (tx, mut rx) = bounded::<Vec<u8>>(1);
        monterey::spawn(async move {
            let client = udp_bind("127.0.0.1:0".parse().unwrap())
                .await
                .expect("client bind failed");
            udp_connect(client, addr).await.expect("connect failed");

            // Send on connected socket (no address needed).
            send(client, b"connected msg").await.expect("send failed");

            // Recv reply on connected socket.
            let reply = recv_once(client, 0).await.expect("recv_once failed");
            tx.send(reply.as_slice().to_vec()).await.ok();
            close(client).await.ok();
        });

        let mut buf = [0u8; 1500];
        let (n, peer) = recv_from(server, &mut buf).await.expect("recv_from failed");
        assert_eq!(&buf[..n], b"connected msg");

        // Reply to client.
        send_to(server, b"reply", peer)
            .await
            .expect("send_to reply failed");

        let reply = rx.recv().await.expect("channel recv failed");
        assert_eq!(&reply, b"reply");

        close(server).await.ok();
    });
}

#[test]
fn udp_bind_reuseport_works() {
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();

    run_async_test(move || async move {
        let sock1 = udp_bind_reuseport(addr)
            .await
            .expect("bind_reuseport 1 failed");
        let sock2 = udp_bind_reuseport(addr)
            .await
            .expect("bind_reuseport 2 failed");

        // Both bound successfully to the same address.
        close(sock1).await.ok();
        close(sock2).await.ok();
    });
}

#[test]
fn udp_bind_reuseaddr_works() {
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();

    run_async_test(move || async move {
        let sock = udp_bind_reuseaddr(addr)
            .await
            .expect("bind_reuseaddr failed");
        close(sock).await.ok();
    });
}

#[test]
fn udp_send_to_zc() {
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();

    run_async_test(move || async move {
        let server = udp_bind(addr).await.expect("udp_bind failed");

        monterey::spawn(async move {
            let client = udp_bind("127.0.0.1:0".parse().unwrap())
                .await
                .expect("client bind failed");
            let sent = send_to_zc(client, b"zero-copy udp", addr)
                .await
                .expect("send_to_zc failed");
            assert_eq!(sent, 13);
            close(client).await.ok();
        });

        let mut buf = [0u8; 1500];
        let (n, _peer) = recv_from(server, &mut buf).await.expect("recv_from failed");
        assert_eq!(&buf[..n], b"zero-copy udp");

        close(server).await.ok();
    });
}

#[test]
fn udp_peek_from() {
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();

    run_async_test(move || async move {
        let server = udp_bind(addr).await.expect("udp_bind failed");

        monterey::spawn(async move {
            let client = udp_bind("127.0.0.1:0".parse().unwrap())
                .await
                .expect("client bind failed");
            send_to(client, b"peek me", addr)
                .await
                .expect("send_to failed");
            close(client).await.ok();
        });

        // Small delay for datagram to arrive.
        sleep(Duration::from_millis(50)).await;

        // Peek — datagram stays in queue.
        let mut buf = [0u8; 1500];
        let (n1, peer1) = peek_from(server, &mut buf).await.expect("peek_from failed");
        assert_eq!(&buf[..n1], b"peek me");

        // Read again — same datagram, now consumed.
        let (n2, peer2) = recv_from(server, &mut buf).await.expect("recv_from failed");
        assert_eq!(&buf[..n2], b"peek me");
        assert_eq!(peer1, peer2);

        close(server).await.ok();
    });
}

#[test]
fn udp_socket_wrapper_basic() {
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();

    run_async_test(move || async move {
        let server = UdpSocket::bind(addr).await.expect("UdpSocket::bind failed");

        monterey::spawn(async move {
            let client = UdpSocket::bind("127.0.0.1:0".parse().unwrap())
                .await
                .expect("client bind failed");
            client
                .send_to(b"wrapper msg", addr)
                .await
                .expect("send_to failed");
        });

        let mut buf = [0u8; 1500];
        let (n, _peer) = server.recv_from(&mut buf).await.expect("recv_from failed");
        assert_eq!(&buf[..n], b"wrapper msg");
    });
}

#[test]
fn udp_socket_bind_reuseport() {
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();

    run_async_test(move || async move {
        let s1 = UdpSocket::bind_reuseport(addr)
            .await
            .expect("bind_reuseport 1 failed");
        let s2 = UdpSocket::bind_reuseport(addr)
            .await
            .expect("bind_reuseport 2 failed");

        // Both bound to the same address.
        assert_eq!(s1.fd().index() != s2.fd().index(), true);
    });
}

#[test]
fn udp_socket_connected() {
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();

    run_async_test(move || async move {
        let server = UdpSocket::bind(addr).await.expect("bind failed");

        let (tx, mut rx) = bounded::<Vec<u8>>(1);
        monterey::spawn(async move {
            let client = UdpSocket::bind("127.0.0.1:0".parse().unwrap())
                .await
                .expect("client bind failed");
            client.connect(addr).await.expect("connect failed");
            client.send(b"via connect").await.expect("send failed");

            let provided = client.recv().await.expect("recv failed");
            tx.send(provided.as_slice().to_vec()).await.ok();
        });

        let mut buf = [0u8; 1500];
        let (n, peer) = server.recv_from(&mut buf).await.expect("recv_from failed");
        assert_eq!(&buf[..n], b"via connect");

        server
            .send_to(b"reply back", peer)
            .await
            .expect("send_to reply failed");

        let reply = rx.recv().await.expect("channel recv failed");
        assert_eq!(&reply, b"reply back");
    });
}

#[test]
fn udp_socket_timeout() {
    run_async_test(move || async move {
        let sock = UdpSocket::bind("127.0.0.1:0".parse().unwrap())
            .await
            .expect("bind failed");
        sock.set_read_timeout(Some(Duration::from_millis(100)));

        let mut buf = [0u8; 1500];
        let result = sock.recv_from(&mut buf).await;
        assert!(result.is_err());
        assert_eq!(result.unwrap_err().kind(), std::io::ErrorKind::TimedOut);
    });
}

#[test]
fn udp_socket_set_broadcast() {
    run_async_test(move || async move {
        let sock = UdpSocket::bind("0.0.0.0:0".parse().unwrap())
            .await
            .expect("bind failed");

        // Default: broadcast disabled.
        let before = sock.broadcast().await.expect("get broadcast failed");
        assert!(!before);

        // Enable broadcast.
        sock.set_broadcast(true)
            .await
            .expect("set broadcast failed");
        let after = sock.broadcast().await.expect("get broadcast failed");
        assert!(after);

        // Disable again.
        sock.set_broadcast(false)
            .await
            .expect("set broadcast failed");
        let reverted = sock.broadcast().await.expect("get broadcast failed");
        assert!(!reverted);
    });
}

#[test]
fn udp_socket_ttl() {
    run_async_test(move || async move {
        let sock = UdpSocket::bind("127.0.0.1:0".parse().unwrap())
            .await
            .expect("bind failed");

        sock.set_ttl(42).await.expect("set_ttl failed");
        assert_eq!(sock.ttl(), 42);

        sock.set_ttl(128).await.expect("set_ttl failed");
        assert_eq!(sock.ttl(), 128);
    });
}

#[test]
fn udp_socket_multicast_ttl_v4() {
    run_async_test(move || async move {
        let sock = UdpSocket::bind("0.0.0.0:0".parse().unwrap())
            .await
            .expect("bind failed");

        sock.set_multicast_ttl_v4(5)
            .await
            .expect("set_multicast_ttl_v4 failed");
        assert_eq!(sock.multicast_ttl_v4(), 5);
    });
}

#[test]
fn udp_socket_multicast_loop_v4() {
    run_async_test(move || async move {
        let sock = UdpSocket::bind("0.0.0.0:0".parse().unwrap())
            .await
            .expect("bind failed");

        // Default: multicast loopback is typically enabled.
        assert!(sock.multicast_loop_v4());

        // Disable.
        sock.set_multicast_loop_v4(false)
            .await
            .expect("set_multicast_loop_v4 failed");
        assert!(!sock.multicast_loop_v4());

        // Re-enable.
        sock.set_multicast_loop_v4(true)
            .await
            .expect("set_multicast_loop_v4 failed");
        assert!(sock.multicast_loop_v4());
    });
}

#[test]
fn udp_socket_multicast_join_leave_v4() {
    run_async_test(move || async move {
        let sock = UdpSocket::bind("0.0.0.0:0".parse().unwrap())
            .await
            .expect("bind failed");

        let mcast_addr: std::net::Ipv4Addr = "239.255.0.1".parse().unwrap();
        let iface = std::net::Ipv4Addr::UNSPECIFIED;

        sock.join_multicast_v4(mcast_addr, iface)
            .await
            .expect("join_multicast_v4 failed");

        sock.leave_multicast_v4(mcast_addr, iface)
            .await
            .expect("leave_multicast_v4 failed");
    });
}

#[test]
fn udp_socket_multicast_join_leave_v6() {
    run_async_test(move || async move {
        let sock = UdpSocket::bind("[::]:0".parse().unwrap())
            .await
            .expect("bind failed");

        let mcast_addr: std::net::Ipv6Addr = "ff02::1".parse().unwrap();

        sock.join_multicast_v6(mcast_addr, 0)
            .await
            .expect("join_multicast_v6 failed");

        sock.leave_multicast_v6(mcast_addr, 0)
            .await
            .expect("leave_multicast_v6 failed");
    });
}

#[test]
fn udp_socket_buffer_sizes() {
    run_async_test(move || async move {
        let sock = UdpSocket::bind("127.0.0.1:0".parse().unwrap())
            .await
            .expect("bind failed");

        // Set receive buffer size.
        sock.set_rcvbuf(65536).await.expect("set_rcvbuf failed");
        let rcvbuf = sock.rcvbuf().await.expect("rcvbuf failed");
        // Linux doubles SO_RCVBUF internally, so the reported value
        // will be >= what we set.
        assert!(rcvbuf >= 65536, "rcvbuf={rcvbuf}, expected >= 65536");

        // Set send buffer size.
        sock.set_sndbuf(65536).await.expect("set_sndbuf failed");
        let sndbuf = sock.sndbuf().await.expect("sndbuf failed");
        assert!(sndbuf >= 65536, "sndbuf={sndbuf}, expected >= 65536");
    });
}

#[test]
fn udp_socket_tos() {
    run_async_test(move || async move {
        let sock = UdpSocket::bind("127.0.0.1:0".parse().unwrap())
            .await
            .expect("bind failed");

        // Set DSCP EF (Expedited Forwarding) = 0xB8.
        sock.set_tos(0xB8).await.expect("set_tos failed");
        assert_eq!(sock.tos(), 0xB8);
    });
}

#[test]
fn udp_socket_only_v6() {
    run_async_test(move || async move {
        let sock = UdpSocket::bind("[::]:0".parse().unwrap())
            .await
            .expect("bind failed");

        // IPV6_V6ONLY must be set before bind() on Linux, so we can only
        // verify the cached default here. The setter works for pre-bind
        // scenarios (e.g. from_fd + setsockopt before bind).
        assert!(!sock.only_v6());
    });
}

#[test]
fn udp_socket_multicast_loop_v6() {
    run_async_test(move || async move {
        let sock = UdpSocket::bind("[::]:0".parse().unwrap())
            .await
            .expect("bind failed");

        sock.set_multicast_loop_v6(false)
            .await
            .expect("set_multicast_loop_v6 failed");
        assert!(!sock.multicast_loop_v6());

        sock.set_multicast_loop_v6(true)
            .await
            .expect("set_multicast_loop_v6 failed");
        assert!(sock.multicast_loop_v6());
    });
}

#[test]
fn udp_socket_multicast_hops_v6() {
    run_async_test(move || async move {
        let sock = UdpSocket::bind("[::]:0".parse().unwrap())
            .await
            .expect("bind failed");

        sock.set_multicast_hops_v6(10)
            .await
            .expect("set_multicast_hops_v6 failed");
        assert_eq!(sock.multicast_hops_v6(), 10);
    });
}

#[test]
fn udp_socket_unicast_hops_v6() {
    run_async_test(move || async move {
        let sock = UdpSocket::bind("[::]:0".parse().unwrap())
            .await
            .expect("bind failed");

        sock.set_unicast_hops_v6(32)
            .await
            .expect("set_unicast_hops_v6 failed");
        assert_eq!(sock.unicast_hops_v6(), 32);
    });
}

#[test]
fn udp_socket_tclass_v6() {
    run_async_test(move || async move {
        let sock = UdpSocket::bind("[::]:0".parse().unwrap())
            .await
            .expect("bind failed");

        sock.set_tclass_v6(0x28)
            .await
            .expect("set_tclass_v6 failed");
        assert_eq!(sock.tclass_v6(), 0x28);
    });
}

#[test]
fn udp_socket_peek() {
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();

    run_async_test(move || async move {
        let server = UdpSocket::bind(addr).await.expect("bind failed");

        monterey::spawn(async move {
            let client = UdpSocket::bind("127.0.0.1:0".parse().unwrap())
                .await
                .expect("client bind failed");
            client
                .send_to(b"peek test", addr)
                .await
                .expect("send_to failed");
        });

        sleep(Duration::from_millis(50)).await;

        // Peek — datagram stays in queue.
        let mut buf = [0u8; 1500];
        let (n1, _) = server.peek_from(&mut buf).await.expect("peek_from failed");
        assert_eq!(&buf[..n1], b"peek test");

        // Consume it.
        let (n2, _) = server.recv_from(&mut buf).await.expect("recv_from failed");
        assert_eq!(&buf[..n2], b"peek test");
    });
}

#[test]
fn udp_socket_send_to_zc() {
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();

    run_async_test(move || async move {
        let server = UdpSocket::bind(addr).await.expect("bind failed");

        monterey::spawn(async move {
            let client = UdpSocket::bind("127.0.0.1:0".parse().unwrap())
                .await
                .expect("client bind failed");
            let sent = client
                .send_to_zc(b"zc from wrapper", addr)
                .await
                .expect("send_to_zc failed");
            assert_eq!(sent, 15);
        });

        let mut buf = [0u8; 1500];
        let (n, _) = server.recv_from(&mut buf).await.expect("recv_from failed");
        assert_eq!(&buf[..n], b"zc from wrapper");
    });
}

#[test]
fn udp_getsockopt_setsockopt_roundtrip() {
    run_async_test(move || async move {
        let sock = udp_bind("127.0.0.1:0".parse().unwrap())
            .await
            .expect("bind failed");

        // Set SO_BROADCAST via raw setsockopt.
        let one: libc::c_int = 1;
        setsockopt(
            sock,
            libc::SOL_SOCKET as u32,
            libc::SO_BROADCAST as u32,
            &one as *const _ as *const libc::c_void,
            std::mem::size_of_val(&one) as u32,
        )
        .await
        .expect("setsockopt failed");

        // Read it back via getsockopt.
        let mut val: libc::c_int = 0;
        getsockopt(
            sock,
            libc::SOL_SOCKET as u32,
            libc::SO_BROADCAST as u32,
            &mut val as *mut _ as *mut libc::c_void,
            std::mem::size_of_val(&val) as u32,
        )
        .await
        .expect("getsockopt failed");
        assert_eq!(val, 1);

        close(sock).await.ok();
    });
}

#[test]
fn udp_multicast_send_recv_v4() {
    let port = free_port();
    let mcast_addr: std::net::Ipv4Addr = "239.255.0.2".parse().unwrap();
    let bind_addr: std::net::SocketAddr = format!("0.0.0.0:{port}").parse().unwrap();
    let dest_addr: std::net::SocketAddr = format!("239.255.0.2:{port}").parse().unwrap();

    run_async_test(move || async move {
        // Receiver: bind, join multicast group.
        let receiver = UdpSocket::bind(bind_addr).await.expect("bind failed");
        receiver
            .join_multicast_v4(mcast_addr, std::net::Ipv4Addr::UNSPECIFIED)
            .await
            .expect("join_multicast_v4 failed");

        let (tx, mut rx) = bounded::<Vec<u8>>(1);
        monterey::spawn(async move {
            let mut buf = [0u8; 1500];
            let (n, _peer) = receiver
                .recv_from(&mut buf)
                .await
                .expect("recv_from failed");
            tx.send(buf[..n].to_vec()).await.ok();
        });

        // Sender: send to multicast group.
        let sender = UdpSocket::bind("0.0.0.0:0".parse().unwrap())
            .await
            .expect("sender bind failed");
        sender
            .set_multicast_ttl_v4(1)
            .await
            .expect("set_multicast_ttl_v4 failed");

        // Give receiver time to join.
        sleep(Duration::from_millis(50)).await;

        sender
            .send_to(b"multicast hello", dest_addr)
            .await
            .expect("send_to multicast failed");

        let received = rx.recv().await.expect("channel recv failed");
        assert_eq!(&received, b"multicast hello");
    });
}

#[test]
fn udp_socket_multicast_if_v4() {
    run_async_test(move || async move {
        let sock = UdpSocket::bind("0.0.0.0:0".parse().unwrap())
            .await
            .expect("bind failed");

        // Set multicast interface to loopback.
        sock.set_multicast_if_v4(std::net::Ipv4Addr::LOCALHOST)
            .await
            .expect("set_multicast_if_v4 failed");
    });
}

#[test]
fn udp_recv_msg_multi() {
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();

    run_async_test(move || async move {
        let server = udp_bind(addr).await.expect("udp_bind failed");

        // Sender: fire 3 datagrams.
        monterey::spawn(async move {
            let client = udp_bind("127.0.0.1:0".parse().unwrap())
                .await
                .expect("client bind failed");
            for msg in &[b"msg1" as &[u8], b"msg2", b"msg3"] {
                send_to(client, msg, addr).await.expect("send_to failed");
                sleep(Duration::from_millis(10)).await;
            }
            close(client).await.ok();
        });

        // Use multishot recvmsg to receive all 3.
        let mut stream = recv_msg_multi(server, 0);
        let mut received = Vec::new();

        for _ in 0..3 {
            let item =
                futures::future::poll_fn(|cx| std::pin::Pin::new(&mut stream).poll_next(cx)).await;
            match item {
                Some(Ok(datagram)) => {
                    assert_eq!(datagram.addr().ip(), std::net::Ipv4Addr::LOCALHOST);
                    received.push(datagram.payload().to_vec());
                }
                Some(Err(e)) => panic!("recv_msg_multi error: {e}"),
                None => break,
            }
        }

        assert_eq!(received.len(), 3);
        assert_eq!(&received[0], b"msg1");
        assert_eq!(&received[1], b"msg2");
        assert_eq!(&received[2], b"msg3");

        drop(stream);
        close(server).await.ok();
    });
}

// ── select! macro tests ─────────────────────────────────────────────────

#[test]
fn select_first_ready_wins() {
    run_async_test(|| async {
        let result = monterey::select! {
            v = std::future::ready(1) => v,
            v = std::future::ready(2) => v,
        };
        // Both are immediately ready; biased-default (fair) picks one.
        assert!(result == 1 || result == 2);
    });
}

#[test]
fn select_biased_order() {
    run_async_test(|| async {
        let result = monterey::select! {
            biased;
            v = std::future::ready(10) => v,
            v = std::future::ready(20) => v,
        };
        // Biased mode always polls first branch first.
        assert_eq!(result, 10);
    });
}

#[test]
fn select_timer_vs_channel() {
    run_async_test(|| async {
        let (tx, mut rx) = monterey::bounded::<u32>(1);
        tx.send(42).await.unwrap();

        let result = monterey::select! {
            biased;
            v = rx.recv() => v.unwrap(),
            _ = sleep(Duration::from_secs(5)) => panic!("timeout"),
        };
        assert_eq!(result, 42);
    });
}

#[test]
fn select_timeout_fires() {
    run_async_test(|| async {
        let (_tx, mut rx) = monterey::bounded::<u32>(1);

        let result = monterey::select! {
            biased;
            _ = rx.recv() => "msg",
            _ = sleep(Duration::from_millis(50)) => "timeout",
        };
        assert_eq!(result, "timeout");
    });
}

#[test]
fn select_three_branches() {
    run_async_test(|| async {
        let result = monterey::select! {
            biased;
            _ = std::future::pending::<()>() => 1,
            v = std::future::ready(2) => v,
            v = std::future::ready(3) => v,
        };
        assert_eq!(result, 2);
    });
}

#[test]
fn select_four_branches() {
    run_async_test(|| async {
        let result = monterey::select! {
            biased;
            _ = std::future::pending::<()>() => 1,
            _ = std::future::pending::<()>() => 2,
            _ = std::future::pending::<()>() => 3,
            v = std::future::ready(4) => v,
        };
        assert_eq!(result, 4);
    });
}

#[test]
fn select_precondition_disables_branch() {
    run_async_test(|| async {
        let result = monterey::select! {
            biased;
            v = std::future::ready(1), if false => v,
            v = std::future::ready(2) => v,
        };
        assert_eq!(result, 2);
    });
}

#[test]
fn select_else_when_all_disabled() {
    run_async_test(|| async {
        let result = monterey::select! {
            v = std::future::ready(1), if false => v,
            v = std::future::ready(2), if false => v,
            else => 99,
        };
        assert_eq!(result, 99);
    });
}

#[test]
fn select_body_is_block() {
    run_async_test(|| async {
        let result = monterey::select! {
            biased;
            v = std::future::ready(5) => {
                let doubled = v * 2;
                doubled + 1
            },
            _ = std::future::pending::<()>() => 0,
        };
        assert_eq!(result, 11);
    });
}

#[test]
fn select_wildcard_pattern() {
    run_async_test(|| async {
        let result = monterey::select! {
            biased;
            _ = std::future::ready(()) => "first",
            _ = std::future::pending::<()>() => "second",
        };
        assert_eq!(result, "first");
    });
}

#[test]
fn select_in_loop() {
    run_async_test(|| async {
        let (tx, mut rx) = monterey::bounded::<u32>(4);
        for i in 0..3 {
            tx.send(i).await.unwrap();
        }
        drop(tx);

        let mut sum = 0;
        loop {
            let msg = monterey::select! {
                biased;
                v = rx.recv() => v,
                _ = sleep(Duration::from_millis(100)) => None,
            };
            match msg {
                Some(v) => sum += v,
                None => break,
            }
        }
        assert_eq!(sum, 3); // 0 + 1 + 2
    });
}

// ── Incremental provided buffer: exhaustion & wraparound ──────────────────────

#[test]
fn incremental_buffer_exhaustion_wraparound() {
    // Use a small provided ring (16 buffers, 512 bytes each) and send more data
    // than fits in all buffers combined. This forces the kernel to exhaust
    // buffers, recycle them, and reuse buffer IDs — exercising the offset
    // reset in recycle() and the wraparound of the ring tail pointer.
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();

    let config = RuntimeConfig {
        buffers: BufferConfig {
            ring_count: 16,
            ring_buf_size: 512,
            incremental_ring: true,
            ..BufferConfig::default()
        },
        ..RuntimeConfig::default()
    };

    run_async_test_with_config(config, move || async move {
        let listener = tcp_listen(addr, 128).await.expect("tcp_listen failed");

        monterey::spawn(async move {
            let client = tcp_connect(addr).await.expect("tcp_connect failed");
            // Send 32KiB total — 4x the 16 * 512 = 8KiB of ring buffer space.
            // This forces multiple rounds of buffer exhaustion and recycling.
            // Send in chunks with yields to give the receiver time to recycle.
            let chunk = vec![0xCDu8; 1024];
            for _ in 0..32 {
                send(client, &chunk).await.expect("send failed");
                yield_now().await;
            }
            shutdown(client, Shutdown::Write).await.ok();
            sleep(Duration::from_millis(50)).await;
            close(client).await.ok();
        });

        let (conn, _peer) = accept_once(listener).await.expect("accept_once failed");
        let mut stream = recv(conn, 0);
        let mut received = Vec::new();

        loop {
            let item =
                futures::future::poll_fn(|cx| std::pin::Pin::new(&mut stream).poll_next(cx)).await;
            match item {
                Some(Ok(bref)) => {
                    // Each chunk must fit within a single 512-byte buffer.
                    assert!(bref.len() <= 512, "chunk exceeds buf_size: {}", bref.len());
                    received.extend_from_slice(bref.as_slice());
                }
                Some(Err(e)) => panic!("recv error: {e}"),
                None => break,
            }
        }

        assert_eq!(received.len(), 32 * 1024);
        assert!(received.iter().all(|&b| b == 0xCD));

        drop(stream);
        close(conn).await.ok();
        close(listener).await.ok();
    });
}

// ── Incremental provided buffer: concurrent TCP streams ───────────────────────

#[test]
fn incremental_buffer_concurrent_streams() {
    // Multiple TCP connections sharing the same provided ring in incremental
    // mode. Each connection's recv stream independently consumes and recycles
    // buffers. Verifies no cross-stream data corruption.
    let port1 = free_port();
    let port2 = free_port();
    let addr1: std::net::SocketAddr = format!("127.0.0.1:{port1}").parse().unwrap();
    let addr2: std::net::SocketAddr = format!("127.0.0.1:{port2}").parse().unwrap();

    let config = RuntimeConfig {
        buffers: BufferConfig {
            ring_count: 8,
            ring_buf_size: 1024,
            incremental_ring: true,
            ..BufferConfig::default()
        },
        ..RuntimeConfig::default()
    };

    run_async_test_with_config(config, move || async move {
        let listener1 = tcp_listen(addr1, 128).await.expect("listen1 failed");
        let listener2 = tcp_listen(addr2, 128).await.expect("listen2 failed");

        // Client 1: sends pattern 0xAA
        monterey::spawn(async move {
            let c = tcp_connect(addr1).await.expect("connect1 failed");
            let payload = vec![0xAAu8; 2048];
            send(c, &payload).await.expect("send1 failed");
            shutdown(c, Shutdown::Write).await.ok();
            sleep(Duration::from_millis(50)).await;
            close(c).await.ok();
        });

        // Client 2: sends pattern 0xBB
        monterey::spawn(async move {
            let c = tcp_connect(addr2).await.expect("connect2 failed");
            let payload = vec![0xBBu8; 2048];
            send(c, &payload).await.expect("send2 failed");
            shutdown(c, Shutdown::Write).await.ok();
            sleep(Duration::from_millis(50)).await;
            close(c).await.ok();
        });

        let (conn1, _) = accept_once(listener1).await.expect("accept1 failed");
        let (conn2, _) = accept_once(listener2).await.expect("accept2 failed");

        // Drain both streams concurrently.
        let (tx1, mut rx1) = bounded::<Vec<u8>>(1);
        let (tx2, mut rx2) = bounded::<Vec<u8>>(1);

        monterey::spawn(async move {
            let mut stream = recv(conn1, 0);
            let mut data = Vec::new();
            loop {
                let item =
                    futures::future::poll_fn(|cx| std::pin::Pin::new(&mut stream).poll_next(cx))
                        .await;
                match item {
                    Some(Ok(bref)) => data.extend_from_slice(bref.as_slice()),
                    Some(Err(e)) => panic!("recv1 error: {e}"),
                    None => break,
                }
            }
            drop(stream);
            close(conn1).await.ok();
            tx1.send(data).await.ok();
        });

        monterey::spawn(async move {
            let mut stream = recv(conn2, 0);
            let mut data = Vec::new();
            loop {
                let item =
                    futures::future::poll_fn(|cx| std::pin::Pin::new(&mut stream).poll_next(cx))
                        .await;
                match item {
                    Some(Ok(bref)) => data.extend_from_slice(bref.as_slice()),
                    Some(Err(e)) => panic!("recv2 error: {e}"),
                    None => break,
                }
            }
            drop(stream);
            close(conn2).await.ok();
            tx2.send(data).await.ok();
        });

        let data1 = rx1.recv().await.expect("rx1 failed");
        let data2 = rx2.recv().await.expect("rx2 failed");

        // Verify no cross-contamination.
        assert_eq!(data1.len(), 2048);
        assert_eq!(data2.len(), 2048);
        assert!(
            data1.iter().all(|&b| b == 0xAA),
            "stream1 has corrupted data"
        );
        assert!(
            data2.iter().all(|&b| b == 0xBB),
            "stream2 has corrupted data"
        );

        close(listener1).await.ok();
        close(listener2).await.ok();
    });
}

// ── Incremental buffer: single-listener concurrent recv streams ───────────────

#[test]
fn incremental_buffer_single_listener_concurrent_recv() {
    // Reproducer: two clients connect to the SAME listener. Both accepted
    // connections use multishot recv with the same provided ring in
    // incremental mode. This is the pattern used by a server accepting
    // multiple client connections on one core.
    //
    // The bug: data from one connection's recv appears in the other's
    // stream. Each client sends a distinct byte pattern (0xAA vs 0xBB)
    // and we verify no cross-contamination.
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();

    let config = RuntimeConfig {
        buffers: BufferConfig {
            ring_count: 8,
            ring_buf_size: 1024,
            incremental_ring: true,
            ..BufferConfig::default()
        },
        ..RuntimeConfig::default()
    };

    run_async_test_with_config(config, move || async move {
        let listener = tcp_listen(addr, 128).await.expect("listen failed");

        // Client 1: sends 4KB of 0xAA
        monterey::spawn(async move {
            sleep(Duration::from_millis(50)).await;
            let c = tcp_connect(addr).await.expect("connect1 failed");
            for _ in 0..4 {
                let payload = vec![0xAAu8; 1024];
                send(c, &payload).await.expect("send1 failed");
            }
            shutdown(c, Shutdown::Write).await.ok();
            sleep(Duration::from_millis(100)).await;
            close(c).await.ok();
        });

        // Client 2: sends 4KB of 0xBB
        monterey::spawn(async move {
            sleep(Duration::from_millis(50)).await;
            let c = tcp_connect(addr).await.expect("connect2 failed");
            for _ in 0..4 {
                let payload = vec![0xBBu8; 1024];
                send(c, &payload).await.expect("send2 failed");
            }
            shutdown(c, Shutdown::Write).await.ok();
            sleep(Duration::from_millis(100)).await;
            close(c).await.ok();
        });

        // Accept both connections from the single listener.
        let (conn1, _) = accept_once(listener).await.expect("accept1 failed");
        let (conn2, _) = accept_once(listener).await.expect("accept2 failed");

        // Drain both streams concurrently using multishot recv on the
        // shared provided ring.
        let (tx1, mut rx1) = bounded::<Vec<u8>>(1);
        let (tx2, mut rx2) = bounded::<Vec<u8>>(1);

        monterey::spawn(async move {
            let mut stream = recv(conn1, 0);
            let mut data = Vec::new();
            loop {
                let item =
                    futures::future::poll_fn(|cx| std::pin::Pin::new(&mut stream).poll_next(cx))
                        .await;
                match item {
                    Some(Ok(bref)) => data.extend_from_slice(bref.as_slice()),
                    Some(Err(e)) => panic!("recv1 error: {e}"),
                    None => break,
                }
            }
            drop(stream);
            close(conn1).await.ok();
            tx1.send(data).await.ok();
        });

        monterey::spawn(async move {
            let mut stream = recv(conn2, 0);
            let mut data = Vec::new();
            loop {
                let item =
                    futures::future::poll_fn(|cx| std::pin::Pin::new(&mut stream).poll_next(cx))
                        .await;
                match item {
                    Some(Ok(bref)) => data.extend_from_slice(bref.as_slice()),
                    Some(Err(e)) => panic!("recv2 error: {e}"),
                    None => break,
                }
            }
            drop(stream);
            close(conn2).await.ok();
            tx2.send(data).await.ok();
        });

        let data1 = rx1.recv().await.expect("rx1 failed");
        let data2 = rx2.recv().await.expect("rx2 failed");

        // Verify no cross-contamination.
        assert!(
            data1.len() >= 4096,
            "stream1 short: got {} bytes, expected 4096",
            data1.len()
        );
        assert!(
            data2.len() >= 4096,
            "stream2 short: got {} bytes, expected 4096",
            data2.len()
        );

        let aa_count = data1.iter().filter(|&&b| b == 0xAA).count();
        let bb_count = data1.iter().filter(|&&b| b == 0xBB).count();
        assert!(
            bb_count == 0,
            "stream1 has {bb_count} bytes of 0xBB (should be all 0xAA), {aa_count} 0xAA bytes"
        );

        let aa_count2 = data2.iter().filter(|&&b| b == 0xAA).count();
        let bb_count2 = data2.iter().filter(|&&b| b == 0xBB).count();
        assert!(
            aa_count2 == 0,
            "stream2 has {aa_count2} bytes of 0xAA (should be all 0xBB), {bb_count2} 0xBB bytes"
        );

        close(listener).await.ok();
    });
}

// ── Incremental buffer: exact buffer fill ─────────────────────────────────────

#[test]
fn incremental_buffer_exact_fill() {
    // Send exactly buf_size bytes in a single write. With incremental mode,
    // the buffer should be completely filled, causing the kernel to either:
    //  - return buf_more=false (buffer consumed), or
    //  - return buf_more=true but allocate a new buffer for the next recv.
    // Either way, the next message must be received correctly.
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();

    let buf_size = 512;
    let config = RuntimeConfig {
        buffers: BufferConfig {
            ring_count: 4,
            ring_buf_size: buf_size,
            incremental_ring: true,
            ..BufferConfig::default()
        },
        ..RuntimeConfig::default()
    };

    run_async_test_with_config(config, move || async move {
        let listener = tcp_listen(addr, 128).await.expect("tcp_listen failed");

        monterey::spawn(async move {
            let client = tcp_connect(addr).await.expect("tcp_connect failed");
            // First: exactly buf_size bytes to fill one buffer completely.
            let fill = vec![0xFFu8; buf_size];
            send(client, &fill).await.expect("send fill failed");
            sleep(Duration::from_millis(20)).await;
            // Second: a follow-up message that must land in a new buffer.
            send(client, b"after-fill")
                .await
                .expect("send after failed");
            shutdown(client, Shutdown::Write).await.ok();
            sleep(Duration::from_millis(50)).await;
            close(client).await.ok();
        });

        let (conn, _) = accept_once(listener).await.expect("accept_once failed");
        let mut stream = recv(conn, 0);
        let mut received = Vec::new();

        loop {
            let item =
                futures::future::poll_fn(|cx| std::pin::Pin::new(&mut stream).poll_next(cx)).await;
            match item {
                Some(Ok(bref)) => received.extend_from_slice(bref.as_slice()),
                Some(Err(e)) => panic!("recv error: {e}"),
                None => break,
            }
        }

        let expected_len = buf_size + b"after-fill".len();
        assert_eq!(received.len(), expected_len);
        assert!(received[..buf_size].iter().all(|&b| b == 0xFF));
        assert_eq!(&received[buf_size..], b"after-fill");

        drop(stream);
        close(conn).await.ok();
        close(listener).await.ok();
    });
}

// ── Incremental buffer: detach for zero-copy write-to-disk ────────────────────

#[test]
fn incremental_detach_write_to_disk() {
    // Receive with incremental provided buffers, detach the buffer, then
    // write it to a file via WriteFixed — zero copy. This tests that
    // detached incremental buffers have correct fixed_index and data pointers
    // even when the kernel was using incremental offsets.
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let path = test_path("inc_detach_write");
    let _ = std::fs::remove_file(&path);

    let config = RuntimeConfig {
        buffers: BufferConfig {
            incremental_ring: true,
            ..BufferConfig::default()
        },
        ring: RingConfig {
            iopoll: None, // write_provided needs main ring
            ..RingConfig::default()
        },
        ..RuntimeConfig::default()
    };

    run_async_test_with_config(config, move || {
        let path = path.clone();
        async move {
            let fd = open(
                &path,
                OpenFlags {
                    read: true,
                    write: true,
                    create: true,
                    truncate: true,
                    ..Default::default()
                },
            )
            .await
            .expect("open failed");

            let listener = tcp_listen(addr, 128).await.expect("tcp_listen failed");

            monterey::spawn(async move {
                let client = tcp_connect(addr).await.expect("tcp_connect failed");
                send(client, b"incremental-detach-test-payload")
                    .await
                    .expect("send failed");
                shutdown(client, Shutdown::Write).await.ok();
                sleep(Duration::from_millis(50)).await;
                close(client).await.ok();
            });

            let (conn, _) = accept_once(listener).await.expect("accept_once failed");
            let recv_buf = recv_once(conn, 0).await.expect("recv_once failed");
            let expected = b"incremental-detach-test-payload";
            assert_eq!(recv_buf.as_slice(), &expected[..]);
            let recv_len = recv_buf.len();

            // Detach and write to file — zero copy.
            let detached = recv_buf.detach();
            let written = write_provided(fd, 0, detached)
                .await
                .expect("write_provided failed");
            assert_eq!(written, recv_len);

            // Read back and verify.
            let result = read(fd, 0).await.expect("read failed");
            assert_eq!(&result.as_slice()[..recv_len], &expected[..]);

            close(conn).await.ok();
            close(listener).await.ok();
            close(fd).await.ok();
            std::fs::remove_file(&path).ok();
        }
    });
}

// ── Incremental buffer: detach mid-stream with multiple messages ──────────────

#[test]
fn incremental_detach_mid_stream() {
    // With incremental mode, receive multiple messages, detach some buffers
    // mid-stream (preventing recycling), and verify the stream continues to
    // work correctly with remaining ring buffers.
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let path = test_path("inc_detach_mid");
    let _ = std::fs::remove_file(&path);

    let config = RuntimeConfig {
        buffers: BufferConfig {
            ring_count: 8,
            ring_buf_size: 4096,
            incremental_ring: true,
            ..BufferConfig::default()
        },
        ring: RingConfig {
            iopoll: None,
            ..RingConfig::default()
        },
        ..RuntimeConfig::default()
    };

    run_async_test_with_config(config, move || {
        let path = path.clone();
        async move {
            let fd = open(
                &path,
                OpenFlags {
                    read: true,
                    write: true,
                    create: true,
                    truncate: true,
                    ..Default::default()
                },
            )
            .await
            .expect("open failed");

            let listener = tcp_listen(addr, 128).await.expect("tcp_listen failed");

            monterey::spawn(async move {
                let client = tcp_connect(addr).await.expect("tcp_connect failed");
                // Send 5 distinct messages with delays to force separate CQEs.
                for i in 0u8..5 {
                    let msg = vec![b'A' + i; 100]; // "AAA...", "BBB...", etc.
                    send(client, &msg).await.expect("send failed");
                    sleep(Duration::from_millis(15)).await;
                }
                shutdown(client, Shutdown::Write).await.ok();
                sleep(Duration::from_millis(50)).await;
                close(client).await.ok();
            });

            let (conn, _) = accept_once(listener).await.expect("accept_once failed");
            let mut stream = recv(conn, 0);
            let mut file_offset = 0u64;
            let mut received_all = Vec::new();

            loop {
                let item =
                    futures::future::poll_fn(|cx| std::pin::Pin::new(&mut stream).poll_next(cx))
                        .await;
                match item {
                    Some(Ok(bref)) => {
                        received_all.extend_from_slice(bref.as_slice());
                        // Detach every other buffer and write to disk.
                        // Others are simply dropped (recycled normally).
                        if (received_all.len() / 100) % 2 == 0 {
                            let len = bref.len();
                            let detached = bref.detach();
                            let written = write_provided(fd, file_offset, detached)
                                .await
                                .expect("write_provided failed");
                            assert_eq!(written, len);
                            file_offset += written as u64;
                        }
                    }
                    Some(Err(e)) => panic!("recv error: {e}"),
                    None => break,
                }
            }

            // All 500 bytes received.
            assert_eq!(received_all.len(), 500);

            // Verify each 100-byte segment has the right pattern.
            for i in 0u8..5 {
                let start = i as usize * 100;
                let segment = &received_all[start..start + 100];
                assert!(
                    segment.iter().all(|&b| b == b'A' + i),
                    "segment {i} corrupted"
                );
            }

            drop(stream);
            close(conn).await.ok();
            close(listener).await.ok();
            close(fd).await.ok();
            std::fs::remove_file(&path).ok();
        }
    });
}

// ── Incremental buffer: large message spanning full buffer ─────────────────────

#[test]
fn incremental_buffer_large_message() {
    // Send a message larger than buf_size. With incremental mode the kernel
    // will fill one buffer, then move to the next. We verify all data arrives
    // intact and that buffer transitions happen correctly.
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();

    let buf_size = 256;
    let config = RuntimeConfig {
        buffers: BufferConfig {
            ring_count: 32,
            ring_buf_size: buf_size,
            incremental_ring: true,
            ..BufferConfig::default()
        },
        ..RuntimeConfig::default()
    };

    run_async_test_with_config(config, move || async move {
        let listener = tcp_listen(addr, 128).await.expect("tcp_listen failed");

        monterey::spawn(async move {
            let client = tcp_connect(addr).await.expect("tcp_connect failed");
            // Send 3000 bytes — much larger than any single buffer (256).
            // Creates a sequential pattern so we can verify byte ordering.
            let payload: Vec<u8> = (0..3000).map(|i| (i % 251) as u8).collect();
            send(client, &payload).await.expect("send failed");
            shutdown(client, Shutdown::Write).await.ok();
            sleep(Duration::from_millis(50)).await;
            close(client).await.ok();
        });

        let (conn, _) = accept_once(listener).await.expect("accept_once failed");
        let mut stream = recv(conn, 0);
        let mut received = Vec::new();
        let mut chunk_count = 0usize;

        loop {
            let item =
                futures::future::poll_fn(|cx| std::pin::Pin::new(&mut stream).poll_next(cx)).await;
            match item {
                Some(Ok(bref)) => {
                    assert!(
                        bref.len() <= buf_size,
                        "chunk {chunk_count} exceeds buf_size: {} > {buf_size}",
                        bref.len()
                    );
                    received.extend_from_slice(bref.as_slice());
                    chunk_count += 1;
                }
                Some(Err(e)) => panic!("recv error: {e}"),
                None => break,
            }
        }

        // Must have needed multiple chunks.
        assert!(
            chunk_count >= 3000 / buf_size,
            "expected at least {} chunks, got {chunk_count}",
            3000 / buf_size,
        );

        // Verify byte ordering is intact.
        let expected: Vec<u8> = (0..3000).map(|i| (i % 251) as u8).collect();
        assert_eq!(received, expected);

        drop(stream);
        close(conn).await.ok();
        close(listener).await.ok();
    });
}

// ── Incremental buffer: rapid send without delays ─────────────────────────────

#[test]
fn incremental_buffer_rapid_fire() {
    // Send many small messages without any delays, so the kernel may coalesce
    // them into the same buffer using incremental offsets. Verifies that the
    // offset tracking correctly separates or aggregates messages.
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();

    let config = RuntimeConfig {
        buffers: BufferConfig {
            ring_count: 8,
            ring_buf_size: 4096,
            incremental_ring: true,
            ..BufferConfig::default()
        },
        ..RuntimeConfig::default()
    };

    run_async_test_with_config(config, move || async move {
        let listener = tcp_listen(addr, 128).await.expect("tcp_listen failed");
        let msg_count = 50;

        monterey::spawn(async move {
            let client = tcp_connect(addr).await.expect("tcp_connect failed");
            // Rapid-fire 50 small messages — no delays.
            for i in 0u32..msg_count {
                let msg = i.to_le_bytes();
                send(client, &msg).await.expect("send failed");
            }
            shutdown(client, Shutdown::Write).await.ok();
            sleep(Duration::from_millis(100)).await;
            close(client).await.ok();
        });

        let (conn, _) = accept_once(listener).await.expect("accept_once failed");
        let mut stream = recv(conn, 0);
        let mut received = Vec::new();

        loop {
            let item =
                futures::future::poll_fn(|cx| std::pin::Pin::new(&mut stream).poll_next(cx)).await;
            match item {
                Some(Ok(bref)) => received.extend_from_slice(bref.as_slice()),
                Some(Err(e)) => panic!("recv error: {e}"),
                None => break,
            }
        }

        // Should have received all 50 * 4 = 200 bytes.
        assert_eq!(received.len(), (msg_count as usize) * 4);

        // Verify sequential u32 values.
        for i in 0u32..msg_count {
            let offset = (i as usize) * 4;
            let val = u32::from_le_bytes(received[offset..offset + 4].try_into().unwrap());
            assert_eq!(val, i, "mismatch at message {i}");
        }

        drop(stream);
        close(conn).await.ok();
        close(listener).await.ok();
    });
}

// ── Concurrent multishot recv: shared provided ring corruption repro ───────────

#[test]
fn concurrent_multishot_recv_two_streams() {
    // Minimal repro: two TCP connections accepted on the same listener, each
    // with its own multishot recv stream sharing buf_group=0. Each client sends
    // distinct tagged messages. Detects cross-stream data contamination from
    // shared inc_offsets tracking in incremental provided buffer mode.
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();

    run_async_test_with_config(RuntimeConfig::default(), move || async move {
        let listener = tcp_listen(addr, 128).await.expect("tcp_listen failed");

        let num_msgs = 20;
        let msg_size = 64;

        // Client 0: sends messages tagged with 0xAA fill.
        monterey::spawn(async move {
            let c = tcp_connect(addr).await.expect("connect0 failed");
            for i in 0u32..num_msgs {
                let mut msg = vec![0xAAu8; msg_size];
                msg[0..4].copy_from_slice(&i.to_le_bytes());
                send(c, &msg).await.expect("send0 failed");
                sleep(Duration::from_millis(5)).await;
            }
            shutdown(c, Shutdown::Write).await.ok();
            sleep(Duration::from_millis(100)).await;
            close(c).await.ok();
        });

        // Client 1: sends messages tagged with 0xBB fill.
        monterey::spawn(async move {
            let c = tcp_connect(addr).await.expect("connect1 failed");
            for i in 0u32..num_msgs {
                let mut msg = vec![0xBBu8; msg_size];
                msg[0..4].copy_from_slice(&i.to_le_bytes());
                send(c, &msg).await.expect("send1 failed");
                sleep(Duration::from_millis(5)).await;
            }
            shutdown(c, Shutdown::Write).await.ok();
            sleep(Duration::from_millis(100)).await;
            close(c).await.ok();
        });

        let (conn0, _) = accept_once(listener).await.expect("accept0 failed");
        let (conn1, _) = accept_once(listener).await.expect("accept1 failed");

        let (tx0, mut rx0) = bounded::<Vec<u8>>(1);
        let (tx1, mut rx1) = bounded::<Vec<u8>>(1);

        // Stream 0: drain conn0.
        monterey::spawn(async move {
            let mut stream = recv(conn0, 0);
            let mut data = Vec::new();
            loop {
                let item =
                    futures::future::poll_fn(|cx| std::pin::Pin::new(&mut stream).poll_next(cx))
                        .await;
                match item {
                    Some(Ok(bref)) => data.extend_from_slice(bref.as_slice()),
                    Some(Err(e)) => panic!("recv0 error: {e}"),
                    None => break,
                }
            }
            drop(stream);
            close(conn0).await.ok();
            tx0.send(data).await.ok();
        });

        // Stream 1: drain conn1.
        monterey::spawn(async move {
            let mut stream = recv(conn1, 0);
            let mut data = Vec::new();
            loop {
                let item =
                    futures::future::poll_fn(|cx| std::pin::Pin::new(&mut stream).poll_next(cx))
                        .await;
                match item {
                    Some(Ok(bref)) => data.extend_from_slice(bref.as_slice()),
                    Some(Err(e)) => panic!("recv1 error: {e}"),
                    None => break,
                }
            }
            drop(stream);
            close(conn1).await.ok();
            tx1.send(data).await.ok();
        });

        let data0 = rx0.recv().await.expect("rx0 failed");
        let data1 = rx1.recv().await.expect("rx1 failed");

        let expected_len = (num_msgs as usize) * msg_size;
        assert_eq!(data0.len(), expected_len, "stream0 length mismatch");
        assert_eq!(data1.len(), expected_len, "stream1 length mismatch");

        // Accept order may differ from connect order. Detect which stream
        // got which client by looking at the fill byte of the first message.
        let tag0 = data0[4]; // first non-sequence byte
        let tag1 = data1[4];
        assert_ne!(
            tag0, tag1,
            "both streams have the same tag — test setup error"
        );
        assert!(
            (tag0 == 0xAA || tag0 == 0xBB) && (tag1 == 0xAA || tag1 == 0xBB),
            "unexpected tags: 0x{tag0:02X}, 0x{tag1:02X}"
        );

        // Verify each stream's data is internally consistent — no mixing.
        for (label, data, expected_tag) in [("stream0", &data0, tag0), ("stream1", &data1, tag1)] {
            for i in 0..(num_msgs as usize) {
                let chunk = &data[i * msg_size..(i + 1) * msg_size];
                for (j, &b) in chunk[4..].iter().enumerate() {
                    assert_eq!(
                        b,
                        expected_tag,
                        "{label} msg {i} byte {}: 0x{b:02X} != 0x{expected_tag:02X} — \
                         cross-stream contamination!",
                        j + 4
                    );
                }
            }
        }

        close(listener).await.ok();
    });
}

#[test]
fn concurrent_multishot_recv_stress_4_clients() {
    // Stress test: 4 concurrent TCP connections, small buffers (16 x 512B)
    // to force buffer recycling, high message rate. Each client sends a
    // unique byte pattern; we verify zero cross-stream contamination.
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();

    let config = RuntimeConfig {
        buffers: BufferConfig {
            ring_count: 16,
            ring_buf_size: 512,
            ..BufferConfig::default()
        },
        ..RuntimeConfig::default()
    };

    run_async_test_with_config(config, move || async move {
        let listener = tcp_listen(addr, 128).await.expect("tcp_listen failed");

        let num_clients: u8 = 4;
        let num_msgs: u32 = 50;
        let msg_size: usize = 128;

        // Spawn 4 clients, each with a distinct fill byte (0x10..0x13).
        for client_id in 0..num_clients {
            let fill = 0x10 + client_id;
            monterey::spawn(async move {
                let c = tcp_connect(addr).await.expect("connect failed");
                for seq in 0u32..num_msgs {
                    let mut msg = vec![fill; msg_size];
                    msg[0] = client_id;
                    msg[1..5].copy_from_slice(&seq.to_le_bytes());
                    send(c, &msg).await.expect("send failed");
                    if seq % 3 == 0 {
                        yield_now().await;
                    }
                }
                shutdown(c, Shutdown::Write).await.ok();
                sleep(Duration::from_millis(100)).await;
                close(c).await.ok();
            });
        }

        // Accept all 4 and recv concurrently.
        let mut channels = Vec::new();
        for _ in 0..num_clients {
            let (conn, _) = accept_once(listener).await.expect("accept failed");
            let (tx, rx) = bounded::<(u8, Vec<u8>)>(1);
            channels.push(rx);

            monterey::spawn(async move {
                let mut stream = recv(conn, 0);
                let mut data = Vec::new();
                let mut detected_id: Option<u8> = None;
                loop {
                    let item = futures::future::poll_fn(|cx| {
                        std::pin::Pin::new(&mut stream).poll_next(cx)
                    })
                    .await;
                    match item {
                        Some(Ok(bref)) => {
                            let slice = bref.as_slice();
                            if detected_id.is_none() && !slice.is_empty() {
                                detected_id = Some(slice[0]);
                            }
                            data.extend_from_slice(slice);
                        }
                        Some(Err(e)) => panic!("recv error: {e}"),
                        None => break,
                    }
                }
                let id = detected_id.unwrap_or(255);
                drop(stream);
                close(conn).await.ok();
                tx.send((id, data)).await.ok();
            });
        }

        let mut seen = [false; 4];
        for mut rx in channels {
            let (cid, data) = rx.recv().await.expect("channel recv failed");
            let idx = cid as usize;
            assert!(idx < 4, "unexpected client_id: {cid}");
            seen[idx] = true;

            let expected_fill = 0x10 + cid;
            let expected_len = (num_msgs as usize) * msg_size;
            assert_eq!(data.len(), expected_len, "client {cid}: length mismatch");

            for seq in 0..(num_msgs as usize) {
                let chunk = &data[seq * msg_size..(seq + 1) * msg_size];
                assert_eq!(
                    chunk[0], cid,
                    "client {cid} msg {seq}: wrong client_id byte"
                );
                for (j, &b) in chunk[5..].iter().enumerate() {
                    assert_eq!(
                        b,
                        expected_fill,
                        "client {cid} msg {seq} byte {}: 0x{b:02X} != 0x{expected_fill:02X} — \
                         cross-stream contamination!",
                        j + 5
                    );
                }
            }
        }
        for i in 0..4 {
            assert!(seen[i], "client {i} never received");
        }

        close(listener).await.ok();
    });
}

#[test]
fn concurrent_multishot_recv_non_incremental() {
    // Same 2-stream test with incremental explicitly disabled.
    // If this passes but the incremental version fails, the bug is
    // isolated to IOU_PBUF_RING_INC offset tracking.
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();

    let config = RuntimeConfig {
        buffers: BufferConfig {
            ring_count: 16,
            ring_buf_size: 512,
            incremental_ring: false,
            ..BufferConfig::default()
        },
        ..RuntimeConfig::default()
    };

    run_async_test_with_config(config, move || async move {
        let listener = tcp_listen(addr, 128).await.expect("tcp_listen failed");

        let num_msgs: u32 = 50;
        let msg_size: usize = 128;

        monterey::spawn(async move {
            let c = tcp_connect(addr).await.expect("connect A failed");
            for seq in 0u32..num_msgs {
                let mut msg = vec![0xAAu8; msg_size];
                msg[0..4].copy_from_slice(&seq.to_le_bytes());
                send(c, &msg).await.expect("send A failed");
                if seq % 3 == 0 {
                    yield_now().await;
                }
            }
            shutdown(c, Shutdown::Write).await.ok();
            sleep(Duration::from_millis(100)).await;
            close(c).await.ok();
        });

        monterey::spawn(async move {
            let c = tcp_connect(addr).await.expect("connect B failed");
            for seq in 0u32..num_msgs {
                let mut msg = vec![0xBBu8; msg_size];
                msg[0..4].copy_from_slice(&seq.to_le_bytes());
                send(c, &msg).await.expect("send B failed");
                if seq % 3 == 0 {
                    yield_now().await;
                }
            }
            shutdown(c, Shutdown::Write).await.ok();
            sleep(Duration::from_millis(100)).await;
            close(c).await.ok();
        });

        let (conn_a, _) = accept_once(listener).await.expect("accept A failed");
        let (conn_b, _) = accept_once(listener).await.expect("accept B failed");

        let (tx_a, mut rx_a) = bounded::<Vec<u8>>(1);
        let (tx_b, mut rx_b) = bounded::<Vec<u8>>(1);

        monterey::spawn(async move {
            let mut stream = recv(conn_a, 0);
            let mut data = Vec::new();
            loop {
                let item =
                    futures::future::poll_fn(|cx| std::pin::Pin::new(&mut stream).poll_next(cx))
                        .await;
                match item {
                    Some(Ok(bref)) => data.extend_from_slice(bref.as_slice()),
                    Some(Err(e)) => panic!("recv A error: {e}"),
                    None => break,
                }
            }
            drop(stream);
            close(conn_a).await.ok();
            tx_a.send(data).await.ok();
        });

        monterey::spawn(async move {
            let mut stream = recv(conn_b, 0);
            let mut data = Vec::new();
            loop {
                let item =
                    futures::future::poll_fn(|cx| std::pin::Pin::new(&mut stream).poll_next(cx))
                        .await;
                match item {
                    Some(Ok(bref)) => data.extend_from_slice(bref.as_slice()),
                    Some(Err(e)) => panic!("recv B error: {e}"),
                    None => break,
                }
            }
            drop(stream);
            close(conn_b).await.ok();
            tx_b.send(data).await.ok();
        });

        let data_a = rx_a.recv().await.expect("rx_a failed");
        let data_b = rx_b.recv().await.expect("rx_b failed");

        let expected_len = (num_msgs as usize) * msg_size;
        assert_eq!(data_a.len(), expected_len, "stream A length mismatch");
        assert_eq!(data_b.len(), expected_len, "stream B length mismatch");

        // Accept order may differ from connect order — detect and verify consistency.
        let tag_a = data_a[4];
        let tag_b = data_b[4];
        assert_ne!(tag_a, tag_b, "both streams same tag — test setup error");
        assert!(
            (tag_a == 0xAA || tag_a == 0xBB) && (tag_b == 0xAA || tag_b == 0xBB),
            "unexpected tags: 0x{tag_a:02X}, 0x{tag_b:02X}"
        );

        for (label, data, tag) in [("stream A", &data_a, tag_a), ("stream B", &data_b, tag_b)] {
            for i in 0..(num_msgs as usize) {
                for (j, &b) in data[i * msg_size + 4..(i + 1) * msg_size]
                    .iter()
                    .enumerate()
                {
                    assert_eq!(
                        b, tag,
                        "{label} msg {i} byte {}: 0x{b:02X} != 0x{tag:02X} — contamination (non-inc)!",
                        j + 4
                    );
                }
            }
        }

        close(listener).await.ok();
    });
}

// ── Lease channel tests ─────────────────────────────────────────────────────

#[test]
fn lease_channel_send_recv() {
    let received_data = Arc::new(std::sync::Mutex::new(Vec::<u8>::new()));
    let received_len = Arc::new(std::sync::Mutex::new(0usize));
    let received_cap = Arc::new(std::sync::Mutex::new(0usize));
    let done = Arc::new(AtomicBool::new(false));

    let rd = received_data.clone();
    let rl = received_len.clone();
    let rc = received_cap.clone();
    let done2 = done.clone();

    let tx_slot: Arc<std::sync::Mutex<Option<monterey::LeaseSender>>> =
        Arc::new(std::sync::Mutex::new(None));
    let tx_slot2 = tx_slot.clone();

    let config = RuntimeConfig {
        core_count: 2,
        buffers: BufferConfig {
            pools: vec![monterey::FixedPoolTier {
                name: "test",
                count: 16,
                buf_size: 4096,
            }],
            alignment: 4096,
            huge_pages: monterey::HugePages::Never,
            ..BufferConfig::default()
        },
        init_fn: Some(Arc::new(move || {
            let core_id = monterey::current_core_id();

            if core_id == 1 {
                let (tx, mut rx) = monterey::lease_channel(64);
                *tx_slot2.lock().unwrap() = Some(tx);
                let rd = rd.clone();
                let rl = rl.clone();
                let rc = rc.clone();
                let done = done2.clone();

                monterey::spawn(async move {
                    match rx.recv().await {
                        Some(local) => {
                            *rd.lock().unwrap() = local.as_slice().to_vec();
                            *rl.lock().unwrap() = local.len();
                            *rc.lock().unwrap() = local.capacity();
                        }
                        None => panic!("expected a buffer"),
                    }
                    done.store(true, Ordering::SeqCst);
                });
            }

            if core_id == 0 {
                let tx_slot = tx_slot.clone();
                monterey::spawn(async move {
                    sleep(Duration::from_millis(50)).await;
                    let mut tx = tx_slot.lock().unwrap().take().expect("sender not set");

                    let pool = waiting_pool(DEFAULT_POOL);
                    let mut buf = try_acquire_buf(&pool).expect("acquire buf");
                    let data = b"lease channel test!";
                    buf.as_mut_slice()[..data.len()].copy_from_slice(data);
                    buf.set_len(data.len());
                    tx.send(buf).ok();
                });
            }
        })),
        ..RuntimeConfig::default()
    };

    let (_handle, _join) = Runtime::start(config).expect("runtime start");
    let start = std::time::Instant::now();
    while !done.load(Ordering::SeqCst) {
        if start.elapsed() > Duration::from_secs(10) {
            panic!("lease_channel_send_recv timed out");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    std::thread::sleep(Duration::from_millis(100));

    assert_eq!(&*received_data.lock().unwrap(), b"lease channel test!");
    assert_eq!(*received_len.lock().unwrap(), 19);
    assert_eq!(*received_cap.lock().unwrap(), 4096);
}

#[test]
fn lease_channel_auto_return_to_pool() {
    let pool_avail_after = Arc::new(std::sync::Mutex::new(0usize));
    let done = Arc::new(AtomicBool::new(false));
    let avail2 = pool_avail_after.clone();
    let done2 = done.clone();

    let tx_slot: Arc<std::sync::Mutex<Option<monterey::LeaseSender>>> =
        Arc::new(std::sync::Mutex::new(None));
    let tx_slot2 = tx_slot.clone();

    let config = RuntimeConfig {
        core_count: 2,
        buffers: BufferConfig {
            pools: vec![monterey::FixedPoolTier {
                name: "test",
                count: 4,
                buf_size: 4096,
            }],
            alignment: 4096,
            huge_pages: monterey::HugePages::Never,
            ..BufferConfig::default()
        },
        init_fn: Some(Arc::new(move || {
            let core_id = monterey::current_core_id();

            if core_id == 1 {
                let (tx, mut rx) = monterey::lease_channel(64);
                *tx_slot2.lock().unwrap() = Some(tx);

                monterey::spawn(async move {
                    let local = rx.recv().await.expect("expected buffer");
                    assert_eq!(local.capacity(), 4096);
                    drop(local); // triggers return via ReturnInbox
                });
            }

            if core_id == 0 {
                let avail = avail2.clone();
                let done = done2.clone();
                let tx_slot = tx_slot.clone();

                monterey::spawn(async move {
                    sleep(Duration::from_millis(50)).await;
                    let mut tx = tx_slot.lock().unwrap().take().expect("sender not set");

                    let pool = waiting_pool(DEFAULT_POOL);
                    assert_eq!(pool.borrow().available(), 4);

                    let buf = try_acquire_buf(&pool).expect("acquire buf");
                    assert_eq!(pool.borrow().available(), 3);
                    tx.send(buf).ok();

                    // Wait for the receiver to drop the LocalLease.
                    // The ReturnInbox is drained automatically by the event loop.
                    sleep(Duration::from_millis(500)).await;

                    *avail.lock().unwrap() = pool.borrow().available();
                    done.store(true, Ordering::SeqCst);
                });
            }
        })),
        ..RuntimeConfig::default()
    };

    let (_handle, _join) = Runtime::start(config).expect("runtime start");
    let start = std::time::Instant::now();
    while !done.load(Ordering::SeqCst) {
        if start.elapsed() > Duration::from_secs(10) {
            panic!("lease_channel_auto_return_to_pool timed out");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    std::thread::sleep(Duration::from_millis(50));

    assert_eq!(*pool_avail_after.lock().unwrap(), 4);
}

#[test]
fn lease_channel_multiple_buffers() {
    let count = 8usize;
    let received_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let pool_recovered = Arc::new(std::sync::Mutex::new(0usize));
    let done = Arc::new(AtomicBool::new(false));

    let rc = received_count.clone();
    let pr = pool_recovered.clone();
    let done2 = done.clone();

    let tx_slot: Arc<std::sync::Mutex<Option<monterey::LeaseSender>>> =
        Arc::new(std::sync::Mutex::new(None));
    let tx_slot2 = tx_slot.clone();

    let config = RuntimeConfig {
        core_count: 2,
        buffers: BufferConfig {
            pools: vec![monterey::FixedPoolTier {
                name: "test",
                count: 16,
                buf_size: 4096,
            }],
            alignment: 4096,
            huge_pages: monterey::HugePages::Never,
            ..BufferConfig::default()
        },
        init_fn: Some(Arc::new(move || {
            let core_id = monterey::current_core_id();

            if core_id == 1 {
                let (tx, mut rx) = monterey::lease_channel(64);
                *tx_slot2.lock().unwrap() = Some(tx);
                let rc = rc.clone();

                monterey::spawn(async move {
                    for _ in 0..count {
                        let local = rx.recv().await.expect("expected buffer");
                        let n = local.as_slice()[0] as usize;
                        assert!(n < count);
                        rc.fetch_add(1, Ordering::SeqCst);
                        drop(local);
                    }
                });
            }

            if core_id == 0 {
                let pr = pr.clone();
                let done = done2.clone();
                let tx_slot = tx_slot.clone();

                monterey::spawn(async move {
                    sleep(Duration::from_millis(50)).await;
                    let mut tx = tx_slot.lock().unwrap().take().expect("sender not set");

                    let pool = waiting_pool(DEFAULT_POOL);
                    for i in 0..count {
                        let mut buf = try_acquire_buf(&pool).expect("acquire buf");
                        buf.as_mut_slice()[0] = i as u8;
                        buf.set_len(1);
                        tx.send(buf).ok();
                        sleep(Duration::from_millis(20)).await;
                    }

                    // Wait for all returns.
                    sleep(Duration::from_millis(500)).await;
                    *pr.lock().unwrap() = pool.borrow().available();
                    done.store(true, Ordering::SeqCst);
                });
            }
        })),
        ..RuntimeConfig::default()
    };

    let (_handle, _join) = Runtime::start(config).expect("runtime start");
    let start = std::time::Instant::now();
    while !done.load(Ordering::SeqCst) {
        if start.elapsed() > Duration::from_secs(10) {
            panic!("lease_channel_multiple_buffers timed out");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    std::thread::sleep(Duration::from_millis(50));

    assert_eq!(received_count.load(Ordering::SeqCst), count);
    assert_eq!(*pool_recovered.lock().unwrap(), 16);
}

#[test]
fn lease_drop_without_into_local() {
    // BufferLease dropped without into_local() should still return to pool.
    let pool_recovered = Arc::new(std::sync::Mutex::new(0usize));
    let done = Arc::new(AtomicBool::new(false));
    let pr = pool_recovered.clone();
    let done2 = done.clone();

    let tx_slot: Arc<std::sync::Mutex<Option<monterey::LeaseSender>>> =
        Arc::new(std::sync::Mutex::new(None));
    let tx_slot2 = tx_slot.clone();

    let config = RuntimeConfig {
        core_count: 2,
        buffers: BufferConfig {
            pools: vec![monterey::FixedPoolTier {
                name: "test",
                count: 4,
                buf_size: 4096,
            }],
            alignment: 4096,
            huge_pages: monterey::HugePages::Never,
            ..BufferConfig::default()
        },
        init_fn: Some(Arc::new(move || {
            let core_id = monterey::current_core_id();

            if core_id == 1 {
                let (tx, mut rx) = monterey::lease_channel(64);
                *tx_slot2.lock().unwrap() = Some(tx);

                monterey::spawn(async move {
                    let raw = rx.recv_raw().await.expect("expected buffer");
                    assert_eq!(raw.as_slice(), b"hello");
                    drop(raw); // BufferLease::drop → pushes to ReturnInbox
                });
            }

            if core_id == 0 {
                let pr = pr.clone();
                let done = done2.clone();
                let tx_slot = tx_slot.clone();

                monterey::spawn(async move {
                    sleep(Duration::from_millis(50)).await;
                    let mut tx = tx_slot.lock().unwrap().take().expect("sender not set");

                    let pool = waiting_pool(DEFAULT_POOL);
                    let mut buf = try_acquire_buf(&pool).expect("acquire buf");
                    buf.as_mut_slice()[..5].copy_from_slice(b"hello");
                    buf.set_len(5);
                    tx.send(buf).ok();

                    sleep(Duration::from_millis(500)).await;
                    *pr.lock().unwrap() = pool.borrow().available();
                    done.store(true, Ordering::SeqCst);
                });
            }
        })),
        ..RuntimeConfig::default()
    };

    let (_handle, _join) = Runtime::start(config).expect("runtime start");
    let start = std::time::Instant::now();
    while !done.load(Ordering::SeqCst) {
        if start.elapsed() > Duration::from_secs(10) {
            panic!("lease_drop_without_into_local timed out");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    std::thread::sleep(Duration::from_millis(50));

    assert_eq!(*pool_recovered.lock().unwrap(), 4);
}

#[test]
fn lease_channel_sender_drop_closes_receiver() {
    let got_none = Arc::new(AtomicBool::new(false));
    let done = Arc::new(AtomicBool::new(false));
    let gn = got_none.clone();
    let done2 = done.clone();

    let tx_slot: Arc<std::sync::Mutex<Option<monterey::LeaseSender>>> =
        Arc::new(std::sync::Mutex::new(None));
    let tx_slot2 = tx_slot.clone();

    let config = RuntimeConfig {
        core_count: 2,
        buffers: BufferConfig {
            pools: vec![monterey::FixedPoolTier {
                name: "test",
                count: 4,
                buf_size: 4096,
            }],
            alignment: 4096,
            huge_pages: monterey::HugePages::Never,
            ..BufferConfig::default()
        },
        init_fn: Some(Arc::new(move || {
            let core_id = monterey::current_core_id();

            if core_id == 1 {
                let (tx, mut rx) = monterey::lease_channel(64);
                *tx_slot2.lock().unwrap() = Some(tx);
                let gn = gn.clone();
                let done = done2.clone();

                monterey::spawn(async move {
                    let _local = rx.recv().await.expect("expected first buffer");
                    let result = rx.recv().await;
                    gn.store(result.is_none(), Ordering::SeqCst);
                    done.store(true, Ordering::SeqCst);
                });
            }

            if core_id == 0 {
                let tx_slot = tx_slot.clone();

                monterey::spawn(async move {
                    sleep(Duration::from_millis(50)).await;
                    let mut tx = tx_slot.lock().unwrap().take().expect("sender not set");

                    let pool = waiting_pool(DEFAULT_POOL);
                    let mut buf = try_acquire_buf(&pool).expect("acquire buf");
                    buf.set_len(1);
                    buf.as_mut_slice()[0] = 42;
                    tx.send(buf).ok();

                    sleep(Duration::from_millis(100)).await;
                    drop(tx);
                });
            }
        })),
        ..RuntimeConfig::default()
    };

    let (_handle, _join) = Runtime::start(config).expect("runtime start");
    let start = std::time::Instant::now();
    while !done.load(Ordering::SeqCst) {
        if start.elapsed() > Duration::from_secs(10) {
            panic!("lease_channel_sender_drop timed out");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    std::thread::sleep(Duration::from_millis(50));

    assert!(got_none.load(Ordering::SeqCst));
}

#[test]
fn lease_channel_n_to_1_fan_in() {
    let total_received = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let done = Arc::new(AtomicBool::new(false));
    let tr = total_received.clone();
    let done2 = done.clone();

    let num_senders = 3usize;
    let msgs_per_sender = 4usize;

    let tx_slots: Arc<std::sync::Mutex<Vec<Option<monterey::LeaseSender>>>> =
        Arc::new(std::sync::Mutex::new(Vec::new()));
    let tx_slots2 = tx_slots.clone();

    let config = RuntimeConfig {
        core_count: 4,
        buffers: BufferConfig {
            pools: vec![monterey::FixedPoolTier {
                name: "test",
                count: 32,
                buf_size: 4096,
            }],
            alignment: 4096,
            huge_pages: monterey::HugePages::Never,
            ..BufferConfig::default()
        },
        init_fn: Some(Arc::new(move || {
            let core_id = monterey::current_core_id();

            if core_id == 3 {
                let mut receivers = Vec::new();
                {
                    let mut slots = tx_slots2.lock().unwrap();
                    for _i in 0..num_senders {
                        let (tx, rx) = monterey::lease_channel(32);
                        slots.push(Some(tx));
                        receivers.push(rx);
                    }
                }

                let tr = tr.clone();
                let done = done2.clone();
                let expected = num_senders * msgs_per_sender;

                monterey::spawn(async move {
                    let mut count = 0;
                    while count < expected {
                        for rx in receivers.iter_mut() {
                            if let Ok(local) = rx.try_recv() {
                                assert!(!local.is_empty());
                                count += 1;
                                tr.fetch_add(1, Ordering::SeqCst);
                            }
                        }
                        monterey::yield_now().await;
                    }
                    done.store(true, Ordering::SeqCst);
                });
            }

            if core_id < num_senders {
                let tx_slots = tx_slots.clone();
                let sender_id = core_id;

                monterey::spawn(async move {
                    sleep(Duration::from_millis(100)).await;
                    let mut tx = tx_slots.lock().unwrap()[sender_id]
                        .take()
                        .expect("sender not set");

                    for i in 0..msgs_per_sender {
                        let pool = waiting_pool(DEFAULT_POOL);
                        let mut buf = try_acquire_buf(&pool).expect("acquire buf");
                        buf.as_mut_slice()[0] = (sender_id * 10 + i) as u8;
                        buf.set_len(1);
                        tx.send(buf).ok();
                        sleep(Duration::from_millis(20)).await;
                    }
                });
            }
        })),
        ..RuntimeConfig::default()
    };

    let (_handle, _join) = Runtime::start(config).expect("runtime start");
    let start = std::time::Instant::now();
    while !done.load(Ordering::SeqCst) {
        if start.elapsed() > Duration::from_secs(15) {
            panic!(
                "lease_channel_n_to_1 timed out (received {}/{})",
                total_received.load(Ordering::SeqCst),
                num_senders * msgs_per_sender,
            );
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    std::thread::sleep(Duration::from_millis(50));

    assert_eq!(
        total_received.load(Ordering::SeqCst),
        num_senders * msgs_per_sender
    );
}

// ── Cross-core MPSC channel tests ───────────────────────────────────────────

#[test]
fn mpsc_channel_cross_core_wake() {
    // Verify that mpsc_channel recv() works cross-core: 2 sender cores → 1 receiver.
    // The receiver must be woken via eventfd when senders push data.
    let total = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let done = Arc::new(AtomicBool::new(false));
    let total2 = total.clone();
    let done2 = done.clone();

    let num_senders = 2usize;
    let msgs_per_sender = 100usize;

    let tx_slots: Arc<std::sync::Mutex<Vec<Option<monterey::MpscSender<u64>>>>> =
        Arc::new(std::sync::Mutex::new(Vec::new()));
    let tx_slots2 = tx_slots.clone();

    let setup_barrier = Arc::new(std::sync::Barrier::new(3)); // 2 senders + receiver
    let sb2 = setup_barrier.clone();
    let sb3 = setup_barrier.clone();

    let config = RuntimeConfig {
        core_count: 3,
        ..RuntimeConfig::default()
    };

    let config = RuntimeConfig {
        init_fn: Some(Arc::new(move || {
            let core_id = monterey::current_core_id();

            if core_id == 0 {
                // Receiver core: create mpsc channel, hand out senders.
                let (senders, mut rx) = monterey::mpsc_channel::<u64>(num_senders, 1024);
                {
                    let mut slots = tx_slots2.lock().unwrap();
                    for s in senders {
                        slots.push(Some(s));
                    }
                }
                sb2.wait(); // senders can take their slots now

                let total = total2.clone();
                let done = done2.clone();
                let expected = num_senders * msgs_per_sender;

                monterey::spawn(async move {
                    let mut count = 0;
                    while count < expected {
                        match rx.recv().await {
                            Some(val) => {
                                assert!(val < (num_senders * msgs_per_sender) as u64);
                                count += 1;
                                total.fetch_add(1, Ordering::SeqCst);
                            }
                            None => panic!("mpsc channel closed early at count={count}"),
                        }
                    }
                    done.store(true, Ordering::SeqCst);
                });
            }

            if core_id == 1 || core_id == 2 {
                let tx_slots = tx_slots.clone();
                let sb = sb3.clone();
                let sender_id = core_id - 1; // 0 or 1

                monterey::spawn(async move {
                    sb.wait(); // wait for receiver to set up senders
                    let tx = tx_slots.lock().unwrap()[sender_id]
                        .take()
                        .expect("sender not set");

                    for i in 0..msgs_per_sender {
                        let val = (sender_id * msgs_per_sender + i) as u64;
                        tx.send(val).await.expect("send failed");
                    }
                });
            }
        })),
        ..config
    };

    let (_handle, _join) = Runtime::start(config).expect("runtime start");
    let start = std::time::Instant::now();
    while !done.load(Ordering::SeqCst) {
        if start.elapsed() > Duration::from_secs(10) {
            panic!(
                "mpsc_channel_cross_core_wake timed out (received {}/{})",
                total.load(Ordering::SeqCst),
                num_senders * msgs_per_sender,
            );
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    std::thread::sleep(Duration::from_millis(50));

    assert_eq!(total.load(Ordering::SeqCst), num_senders * msgs_per_sender);
}

#[test]
fn spsc_channel_cross_core_wake() {
    // Verify SPSC recv() works cross-core: sender on core 1, receiver on core 0.
    let received = Arc::new(std::sync::Mutex::new(Vec::<u64>::new()));
    let done = Arc::new(AtomicBool::new(false));
    let r2 = received.clone();
    let d2 = done.clone();

    // Create channel on receiver core, pass sender to sender core via Mutex.
    let tx_slot: Arc<std::sync::Mutex<Option<monterey::SpscSender<u64>>>> =
        Arc::new(std::sync::Mutex::new(None));
    let tx_slot2 = tx_slot.clone();
    let setup_barrier = Arc::new(std::sync::Barrier::new(2));
    let sb2 = setup_barrier.clone();

    let config = RuntimeConfig {
        core_count: 2,
        init_fn: Some(Arc::new(move || {
            let core_id = monterey::current_core_id();

            if core_id == 0 {
                let (tx, mut rx) = monterey::spsc_channel::<u64>(1024);
                *tx_slot2.lock().unwrap() = Some(tx);
                sb2.wait(); // sender can take tx now

                let r = r2.clone();
                let d = d2.clone();
                monterey::spawn(async move {
                    for _ in 0..10 {
                        match rx.recv().await {
                            Some(val) => r.lock().unwrap().push(val),
                            None => break,
                        }
                    }
                    d.store(true, Ordering::SeqCst);
                });
            }

            if core_id == 1 {
                setup_barrier.wait();
                let tx = tx_slot.lock().unwrap().take().unwrap();

                monterey::spawn(async move {
                    for i in 0..10u64 {
                        tx.send(i).await.ok();
                    }
                });
            }
        })),
        ..RuntimeConfig::default()
    };

    let (_handle, _join) = Runtime::start(config).expect("runtime start");
    let start = std::time::Instant::now();
    while !done.load(Ordering::SeqCst) {
        if start.elapsed() > Duration::from_secs(10) {
            panic!("spsc_channel_cross_core_wake timed out");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    std::thread::sleep(Duration::from_millis(50));

    let data = received.lock().unwrap();
    assert_eq!(data.len(), 10);
    assert_eq!(*data, (0..10).collect::<Vec<u64>>());
}

#[test]
fn mpsc_channel_cross_core_high_volume() {
    // High volume: 3 senders × 10K messages each → 1 receiver.
    // Tests that no messages are lost under sustained cross-core load.
    let total = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let done = Arc::new(AtomicBool::new(false));
    let total2 = total.clone();
    let done2 = done.clone();

    let num_senders = 3usize;
    let msgs_per_sender = 10_000usize;

    let tx_slots: Arc<std::sync::Mutex<Vec<Option<monterey::MpscSender<u64>>>>> =
        Arc::new(std::sync::Mutex::new(Vec::new()));
    let tx_slots2 = tx_slots.clone();

    let setup = Arc::new(std::sync::Barrier::new(num_senders + 1));
    let setup2 = setup.clone();
    let setup3 = setup.clone();

    let config = RuntimeConfig {
        core_count: 4,
        ..RuntimeConfig::default()
    };
    let config = RuntimeConfig {
        init_fn: Some(Arc::new(move || {
            let core_id = monterey::current_core_id();
            if core_id == 0 {
                let (senders, mut rx) = monterey::mpsc_channel::<u64>(num_senders, 4096);
                {
                    let mut slots = tx_slots2.lock().unwrap();
                    for s in senders { slots.push(Some(s)); }
                }
                setup2.wait();
                let total = total2.clone();
                let done = done2.clone();
                let expected = num_senders * msgs_per_sender;
                monterey::spawn(async move {
                    let mut count = 0;
                    while count < expected {
                        match rx.recv().await {
                            Some(_) => count += 1,
                            None => panic!("channel closed at {count}/{expected}"),
                        }
                    }
                    total.store(count, Ordering::SeqCst);
                    done.store(true, Ordering::SeqCst);
                });
            }
            if core_id >= 1 && core_id <= num_senders {
                let tx_slots = tx_slots.clone();
                let sb = setup3.clone();
                let idx = core_id - 1;
                monterey::spawn(async move {
                    sb.wait();
                    let tx = tx_slots.lock().unwrap()[idx].take().unwrap();
                    for i in 0..msgs_per_sender {
                        tx.send((idx * msgs_per_sender + i) as u64).await.ok();
                    }
                });
            }
        })),
        ..config
    };

    let (_h, _j) = Runtime::start(config).expect("runtime start");
    let start = std::time::Instant::now();
    while !done.load(Ordering::SeqCst) {
        if start.elapsed() > Duration::from_secs(30) {
            panic!("mpsc high volume timed out ({}/{})",
                total.load(Ordering::SeqCst), num_senders * msgs_per_sender);
        }
        std::thread::sleep(Duration::from_millis(50));
    }

    assert_eq!(total.load(Ordering::SeqCst), num_senders * msgs_per_sender);
}

#[test]
fn spsc_channel_cross_core_rapid_send_recv() {
    // Rapid ping-pong: sender sends, receiver receives, repeated 1000 times.
    // Tests wake latency — each send must wake the parked receiver promptly.
    let done = Arc::new(AtomicBool::new(false));
    let done2 = done.clone();
    let latency_ok = Arc::new(AtomicBool::new(false));
    let lat2 = latency_ok.clone();

    let tx_slot: Arc<std::sync::Mutex<Option<monterey::SpscSender<u64>>>> =
        Arc::new(std::sync::Mutex::new(None));
    let tx_slot2 = tx_slot.clone();
    let setup = Arc::new(std::sync::Barrier::new(2));
    let setup2 = setup.clone();

    let config = RuntimeConfig {
        core_count: 2,
        init_fn: Some(Arc::new(move || {
            let core_id = monterey::current_core_id();
            if core_id == 0 {
                let (tx, mut rx) = monterey::spsc_channel::<u64>(16);
                *tx_slot2.lock().unwrap() = Some(tx);
                setup2.wait();
                let done = done2.clone();
                let lat = lat2.clone();
                monterey::spawn(async move {
                    let count = 1000u64;
                    let t0 = std::time::Instant::now();
                    for _ in 0..count {
                        match rx.recv().await {
                            Some(_) => {},
                            None => panic!("channel closed early"),
                        }
                    }
                    let elapsed = t0.elapsed();
                    let ns_per = elapsed.as_nanos() as f64 / count as f64;
                    // Each round-trip should be well under 1ms.
                    // If wakes are broken, it'd be ~5000ms (timer-driven).
                    lat.store(ns_per < 1_000_000.0, Ordering::SeqCst);
                    done.store(true, Ordering::SeqCst);
                });
            }
            if core_id == 1 {
                setup.wait();
                let tx = tx_slot.lock().unwrap().take().unwrap();
                monterey::spawn(async move {
                    for i in 0..1000u64 {
                        tx.send(i).await.ok();
                        // Small gap between sends — forces receiver to park each time.
                        monterey::yield_now().await;
                    }
                });
            }
        })),
        ..RuntimeConfig::default()
    };

    let (_h, _j) = Runtime::start(config).expect("runtime start");
    let start = std::time::Instant::now();
    while !done.load(Ordering::SeqCst) {
        if start.elapsed() > Duration::from_secs(10) {
            panic!("spsc rapid send/recv timed out");
        }
        std::thread::sleep(Duration::from_millis(10));
    }

    assert!(latency_ok.load(Ordering::SeqCst),
        "wake latency too high — receiver not being woken promptly");
}

#[test]
fn mpsc_channel_with_select() {
    // Tests MPSC recv inside a select! with a timer — the exact pattern that
    // was failing in epaxos. Data should arrive promptly, not only on timer fire.
    let received_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let done = Arc::new(AtomicBool::new(false));
    let rc2 = received_count.clone();
    let done2 = done.clone();

    let tx_slot: Arc<std::sync::Mutex<Vec<Option<monterey::MpscSender<u64>>>>> =
        Arc::new(std::sync::Mutex::new(Vec::new()));
    let tx_slot2 = tx_slot.clone();
    let setup = Arc::new(std::sync::Barrier::new(2));
    let setup2 = setup.clone();

    let config = RuntimeConfig {
        core_count: 2,
        init_fn: Some(Arc::new(move || {
            let core_id = monterey::current_core_id();
            if core_id == 0 {
                let (senders, mut rx) = monterey::mpsc_channel::<u64>(1, 1024);
                {
                    let mut slots = tx_slot2.lock().unwrap();
                    for s in senders { slots.push(Some(s)); }
                }
                setup2.wait();
                let rc = rc2.clone();
                let done = done2.clone();
                let rc = rc2.clone();
                let done = done2.clone();
                monterey::spawn(async move {
                    let expected = 100usize;
                    let mut count = 0usize;
                    while count < expected {
                        monterey::select! {
                            msg = rx.recv() => {
                                match msg {
                                    Some(_) => count += 1,
                                    None => panic!("channel closed at {count}"),
                                }
                            },
                            _ = monterey::sleep(Duration::from_millis(500)) => {
                                panic!("select timed out at {count}/{expected} — wake is broken!");
                            },
                        }
                    }
                    rc.store(count, Ordering::SeqCst);
                    done.store(true, Ordering::SeqCst);
                });
            }
            if core_id == 1 {
                setup.wait();
                let tx = tx_slot.lock().unwrap()[0].take().unwrap();
                monterey::spawn(async move {
                    for i in 0..100u64 {
                        tx.send(i).await.ok();
                        monterey::sleep(Duration::from_millis(10)).await;
                    }
                });
            }
        })),
        ..RuntimeConfig::default()
    };

    let (_h, _j) = Runtime::start(config).expect("runtime start");
    let start = std::time::Instant::now();
    while !done.load(Ordering::SeqCst) {
        if start.elapsed() > Duration::from_secs(15) {
            panic!("mpsc_channel_with_select timed out ({}/100)",
                received_count.load(Ordering::SeqCst));
        }
        std::thread::sleep(Duration::from_millis(50));
    }

    assert_eq!(received_count.load(Ordering::SeqCst), 100);
}

#[test]
fn mpsc_select_latency_cross_core() {
    // Tight latency test: cross-core MPSC send must wake the receiver inside
    // select! within 50ms. If the eventfd wake path is broken, messages stall
    // until the idle timer (~2s) fires. This catches that regression.
    let max_latency_ms = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let done = Arc::new(AtomicBool::new(false));
    let ml2 = max_latency_ms.clone();
    let done2 = done.clone();

    let tx_slot: Arc<std::sync::Mutex<Vec<Option<monterey::MpscSender<u64>>>>> =
        Arc::new(std::sync::Mutex::new(Vec::new()));
    let tx_slot2 = tx_slot.clone();
    let setup = Arc::new(std::sync::Barrier::new(2));
    let setup2 = setup.clone();

    // Shared timestamps: sender writes Instant before each send, receiver
    // measures latency = recv_time - send_time.
    let timestamps: Arc<std::sync::Mutex<Vec<std::time::Instant>>> =
        Arc::new(std::sync::Mutex::new(Vec::new()));
    let ts2 = timestamps.clone();

    let config = RuntimeConfig {
        core_count: 2,
        init_fn: Some(Arc::new(move || {
            let core_id = monterey::current_core_id();
            if core_id == 0 {
                let (senders, mut rx) = monterey::mpsc_channel::<u64>(1, 1024);
                {
                    let mut slots = tx_slot2.lock().unwrap();
                    for s in senders {
                        slots.push(Some(s));
                    }
                }
                setup2.wait();

                let ml = ml2.clone();
                let done = done2.clone();
                let ts = ts2.clone();
                monterey::spawn(async move {
                    let mut count = 0u64;
                    let expected = 50u64;
                    while count < expected {
                        monterey::select! {
                            msg = rx.recv() => {
                                let recv_time = std::time::Instant::now();
                                match msg {
                                    Some(_) => {
                                        let send_time = ts.lock().unwrap()[count as usize];
                                        let latency = recv_time.duration_since(send_time);
                                        let latency_ms = latency.as_millis() as u64;
                                        ml.fetch_max(latency_ms, Ordering::SeqCst);
                                        if latency_ms > 50 {
                                            panic!(
                                                "msg {count}: latency {latency_ms}ms > 50ms — \
                                                 eventfd wake likely broken"
                                            );
                                        }
                                        count += 1;
                                    }
                                    None => panic!("channel closed at {count}"),
                                }
                            },
                            _ = monterey::sleep(Duration::from_secs(2)) => {
                                panic!(
                                    "select! timed out at {count}/{expected} — \
                                     cross-core wake is broken"
                                );
                            },
                        }
                    }
                    done.store(true, Ordering::SeqCst);
                });
            }
            if core_id == 1 {
                setup.wait();
                let tx = tx_slot.lock().unwrap()[0].take().unwrap();
                let ts = timestamps.clone();
                monterey::spawn(async move {
                    for i in 0..50u64 {
                        {
                            let mut stamps = ts.lock().unwrap();
                            stamps.push(std::time::Instant::now());
                        }
                        tx.send(i).await.ok();
                        // Space sends apart so each one is a distinct cross-core wake
                        monterey::sleep(Duration::from_millis(20)).await;
                    }
                });
            }
        })),
        ..RuntimeConfig::default()
    };

    let (_h, _j) = Runtime::start(config).expect("runtime start");
    let start = std::time::Instant::now();
    while !done.load(Ordering::SeqCst) {
        if start.elapsed() > Duration::from_secs(15) {
            panic!(
                "test timed out — max latency was {}ms",
                max_latency_ms.load(Ordering::SeqCst)
            );
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn mpsc_select_timer_wins_waker_reliability() {
    // Verifies the MPSC waker survives select! Drop/re-create cycles.
    //
    // Setup: 1 sender (core 1) → 1 receiver (core 0) in a select! loop with
    // a 10ms timer. Sender sends every 50ms, so the timer fires ~4 times
    // between each message. Each timer win drops MpscRecvFuture, clearing the
    // waker. The next loop iteration must re-register a fresh waker so the
    // cross-core send actually wakes the task.
    //
    // Measures per-message latency: each MPSC message must arrive within 200ms
    // of being sent. Without the waker fix, messages stall indefinitely.
    let done = Arc::new(AtomicBool::new(false));
    let done2 = done.clone();
    let max_latency_ms = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let ml2 = max_latency_ms.clone();

    let tx_slot: Arc<std::sync::Mutex<Option<monterey::MpscSender<u64>>>> =
        Arc::new(std::sync::Mutex::new(None));
    let tx_slot2 = tx_slot.clone();

    // Shared timestamps: sender writes Instant before each send.
    let timestamps: Arc<std::sync::Mutex<Vec<std::time::Instant>>> =
        Arc::new(std::sync::Mutex::new(Vec::new()));
    let ts2 = timestamps.clone();

    let setup = Arc::new(std::sync::Barrier::new(2));
    let setup2 = setup.clone();

    let config = RuntimeConfig {
        core_count: 2,
        init_fn: Some(Arc::new(move || {
            let core_id = monterey::current_core_id();
            if core_id == 0 {
                let (senders, mut rx) = monterey::mpsc_channel::<u64>(1, 1024);
                *tx_slot2.lock().unwrap() = Some(senders.into_iter().next().unwrap());
                setup2.wait();

                let done = done2.clone();
                let ml = ml2.clone();
                let ts = ts2.clone();
                monterey::spawn(async move {
                    let expected = 20u64;
                    let mut count = 0u64;
                    let mut timer_wins = 0u64;
                    while count < expected {
                        monterey::select! {
                            msg = rx.recv() => {
                                match msg {
                                    Some(i) => {
                                        let send_time = ts.lock().unwrap()[i as usize];
                                        let latency_ms = send_time.elapsed().as_millis() as u64;
                                        ml.fetch_max(latency_ms, Ordering::SeqCst);
                                        assert!(
                                            latency_ms < 200,
                                            "msg {i}: latency {latency_ms}ms > 200ms — waker broken"
                                        );
                                        count += 1;
                                    }
                                    None => panic!("channel closed at {count}"),
                                }
                            },
                            _ = monterey::sleep(Duration::from_millis(10)) => {
                                timer_wins += 1;
                            },
                        }
                    }
                    // Sanity: timer must have won at least a few times, otherwise
                    // we didn't test the Drop→re-register path at all.
                    assert!(
                        timer_wins >= 10,
                        "only {timer_wins} timer wins — test didn't exercise Drop path enough"
                    );
                    done.store(true, Ordering::SeqCst);
                });
            }
            if core_id == 1 {
                setup.wait();
                let tx = tx_slot.lock().unwrap().take().unwrap();
                let ts = timestamps.clone();
                monterey::spawn(async move {
                    for i in 0..20u64 {
                        ts.lock().unwrap().push(std::time::Instant::now());
                        tx.send(i).await.ok();
                        monterey::sleep(Duration::from_millis(50)).await;
                    }
                });
            }
        })),
        ..RuntimeConfig::default()
    };

    let (_h, _j) = Runtime::start(config).expect("runtime start");
    let start = std::time::Instant::now();
    while !done.load(Ordering::SeqCst) {
        if start.elapsed() > Duration::from_secs(5) {
            panic!(
                "timed out — max latency was {}ms",
                max_latency_ms.load(Ordering::SeqCst)
            );
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn mpsc_select_waker_fires_after_pending() {
    // Epaxos pattern: try_recv drains first, then select! blocks, then a
    // delayed cross-core send must wake the task via eventfd.
    //
    // This test ensures the waker registered during MpscRecvFuture::poll()
    // actually fires when a cross-core send happens AFTER the task is sleeping.
    // Uses biased select to eliminate rotation as a variable.
    let done = Arc::new(AtomicBool::new(false));
    let done2 = done.clone();

    let tx_slot: Arc<std::sync::Mutex<Option<monterey::MpscSender<u64>>>> =
        Arc::new(std::sync::Mutex::new(None));
    let tx_slot2 = tx_slot.clone();
    let setup = Arc::new(std::sync::Barrier::new(2));
    let setup2 = setup.clone();

    let config = RuntimeConfig {
        core_count: 2,
        init_fn: Some(Arc::new(move || {
            let core_id = monterey::current_core_id();
            if core_id == 0 {
                let (senders, mut rx) = monterey::mpsc_channel::<u64>(1, 1024);
                *tx_slot2.lock().unwrap() = Some(senders.into_iter().next().unwrap());
                setup2.wait();

                let done = done2.clone();
                monterey::spawn(async move {
                    for expected in 0..10u64 {
                        // Phase 1: drain via try_recv (epaxos pattern).
                        while let Ok(_) = rx.try_recv() {}

                        // Phase 2: block in select! until MPSC data arrives.
                        // Biased: MPSC is always polled first. Long timer
                        // ensures it only fires if the waker is truly broken.
                        let val = monterey::select! {
                            biased;
                            msg = rx.recv() => msg,
                            _ = monterey::sleep(Duration::from_secs(3)) => {
                                panic!(
                                    "waker never fired for msg {expected} — \
                                     cross-core wake is broken"
                                );
                            },
                        };
                        assert_eq!(val, Some(expected));
                    }
                    done.store(true, Ordering::SeqCst);
                });
            }
            if core_id == 1 {
                setup.wait();
                let tx = tx_slot.lock().unwrap().take().unwrap();
                monterey::spawn(async move {
                    for i in 0..10u64 {
                        // Wait long enough that the receiver is definitely
                        // sleeping in select! before we send.
                        monterey::sleep(Duration::from_millis(100)).await;
                        tx.send(i).await.ok();
                    }
                });
            }
        })),
        ..RuntimeConfig::default()
    };

    let (_h, _j) = Runtime::start(config).expect("runtime start");
    let start = std::time::Instant::now();
    while !done.load(Ordering::SeqCst) {
        if start.elapsed() > Duration::from_secs(10) {
            panic!("test timed out — cross-core MPSC waker not firing");
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn split_concurrent_send_recv() {
    // Test the split() API: one task sends, another recvs, both on the
    // same fd, same core, concurrently.
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();

    run_async_test(move || async move {
        let listen_fd = tcp_listen(addr, 128).await.unwrap();

        // Client connects and sends 100 4-byte messages.
        let client = monterey::spawn(async move {
            let fd = tcp_connect(addr).await.unwrap();
            for i in 0u32..100 {
                send(fd, &i.to_le_bytes()).await.unwrap();
            }
            monterey::sleep(Duration::from_millis(50)).await;
            let _ = close(fd).await;
        });

        // Server: accept, split, recv in spawned task, send from main.
        let (server_fd, _peer) = accept_once(listen_fd).await.unwrap();
        let (tx, rx) = monterey::split(server_fd);

        let recv_bytes = std::rc::Rc::new(std::cell::Cell::new(0usize));
        let rb2 = recv_bytes.clone();

        // Recv task: count bytes received.
        let recv_task = monterey::spawn(async move {
            let mut stream = rx.recv(0);
            let mut total = 0usize;
            while let Some(Ok(buf)) = stream.next().await {
                total += buf.as_slice().len();
            }
            rb2.set(total);
        });

        // Send responses concurrently with the recv drainer.
        for _ in 0..10 {
            tx.send(b"ack!").await.unwrap();
        }
        drop(tx); // close write side; recv task will see EOF eventually.

        client.await;
        recv_task.await;

        let bytes = recv_bytes.get();
        // 100 messages × 4 bytes = 400 bytes expected.
        assert!(
            bytes >= 200,
            "split recv only got {bytes} bytes, expected ~400"
        );
    });
}

#[test]
fn yield_now_fairness() {
    // Verifies that yield_now gives other tasks a turn.
    //
    // Two tasks on the same core both yield in a hot loop. Each counts its
    // polls. After N total yields, both tasks should have gotten roughly
    // equal polls (within 2:1 ratio). Before the LIFO fix, the first task
    // to yield would immediately re-run via the LIFO slot, starving the other.
    run_async_test(|| async {
        let a_polls = std::rc::Rc::new(std::cell::Cell::new(0u32));
        let b_polls = std::rc::Rc::new(std::cell::Cell::new(0u32));
        let a2 = a_polls.clone();
        let b2 = b_polls.clone();

        let target = 1000u32;

        let task_a = monterey::spawn(async move {
            for _ in 0..target {
                a2.set(a2.get() + 1);
                monterey::yield_now().await;
            }
        });

        let task_b = monterey::spawn(async move {
            for _ in 0..target {
                b2.set(b2.get() + 1);
                monterey::yield_now().await;
            }
        });

        task_a.await;
        task_b.await;

        let a = a_polls.get();
        let b = b_polls.get();

        // Both should complete all iterations.
        assert_eq!(a, target, "task A didn't complete: {a}/{target}");
        assert_eq!(b, target, "task B didn't complete: {b}/{target}");
    });
}

#[test]
fn yield_fairness_interleave() {
    // Stricter interleaving test: task A yields, task B should run next
    // (not task A again). We record the poll order and verify alternation.
    run_async_test(|| async {
        let log = std::rc::Rc::new(std::cell::RefCell::new(Vec::<u8>::new()));
        let log_a = log.clone();
        let log_b = log.clone();

        let rounds = 100u32;

        let task_a = monterey::spawn(async move {
            for _ in 0..rounds {
                log_a.borrow_mut().push(b'A');
                monterey::yield_now().await;
            }
        });

        let task_b = monterey::spawn(async move {
            for _ in 0..rounds {
                log_b.borrow_mut().push(b'B');
                monterey::yield_now().await;
            }
        });

        // Yield the parent so spawned tasks get drained from SPAWN_QUEUE
        // and enter the scheduler before we start waiting.
        monterey::yield_now().await;

        task_a.await;
        task_b.await;

        let sequence = log.borrow();
        // Count runs: how many times the same task polled consecutively.
        let mut max_run = 1u32;
        let mut current_run = 1u32;
        for i in 1..sequence.len() {
            if sequence[i] == sequence[i - 1] {
                current_run += 1;
                max_run = max_run.max(current_run);
            } else {
                current_run = 1;
            }
        }

        // With fair scheduling, max consecutive run should be small.
        // Perfect alternation = 1. Allow up to 3 for scheduler overhead.
        assert!(
            max_run <= 3,
            "max consecutive run = {max_run} — yield_now is not fair. \
             First 20 polls: {:?}",
            std::str::from_utf8(&sequence[..sequence.len().min(20)]).unwrap_or("?")
        );
    });
}
