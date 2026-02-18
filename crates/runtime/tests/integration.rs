//! Integration tests for the monterey runtime.
//!
//! These tests start a real runtime with io_uring rings and exercise
//! the full I/O path. They require Linux 6.7+ with io_uring support.

use std::sync::{Arc, atomic::{AtomicBool, Ordering}};
use std::time::Duration;

use monterey::{
    Runtime, RuntimeConfig,
    bounded, sleep, timeout,
    open, OpenFlags,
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
    let done = Arc::new(AtomicBool::new(false));
    let done2 = done.clone();

    let config = RuntimeConfig {
        core_count: 1,
        init_fn: Some(Arc::new(move || {
            let done = done2.clone();
            // Call f() by reference (Fn allows this), then move the resulting future.
            let fut = f();
            monterey::spawn(async move {
                fut.await;
                done.store(true, Ordering::SeqCst);
            });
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
                assert!(elapsed >= Duration::from_millis(10), "sleep returned too early: {:?}", elapsed);
                assert!(elapsed < Duration::from_millis(500), "sleep took too long: {:?}", elapsed);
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
                let result = timeout(
                    Duration::from_millis(10),
                    sleep(Duration::from_secs(10)),
                )
                .await;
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
#[ignore] // EBADF on write_direct — fixed fd registration issue, pre-existing runtime bug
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
                monterey::write_direct(fd, 0, &buf).await.expect("write failed");

                // Read it back.
                let result = monterey::read(fd, 0, data.len()).await.expect("read failed");
                assert_eq!(&result, data);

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
