//! Smoke test for `spawn_blocking`: run CPU-bound work off the event loop.

use monterey::{spawn, spawn_blocking, Runtime, RuntimeConfig};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

fn main() -> std::io::Result<()> {
    let done = Arc::new(AtomicBool::new(false));
    let done2 = done.clone();

    let config = RuntimeConfig {
        core_count: 1,
        init_fn: Some(Arc::new(move || {
            let done = done2.clone();
            spawn(async move {
                // Spawn a blocking task that does some CPU work.
                let result = spawn_blocking(|| {
                    let mut sum: u64 = 0;
                    for i in 0..1_000_000u64 {
                        sum = sum.wrapping_add(i);
                    }
                    eprintln!(
                        "blocking thread {:?} computed sum",
                        std::thread::current().id()
                    );
                    sum
                })
                .await;

                eprintln!("result from spawn_blocking: {result}");
                assert_eq!(result, (0..1_000_000u64).sum::<u64>());

                // Test multiple concurrent spawn_blocking calls.
                let h1 = spawn_blocking(|| 42u64);
                let h2 = spawn_blocking(|| 99u64);
                let (r1, r2) = futures::future::join(h1, h2).await;
                eprintln!("concurrent results: {r1}, {r2}");
                assert_eq!(r1, 42);
                assert_eq!(r2, 99);

                eprintln!("all spawn_blocking tests passed!");
                done.store(true, Ordering::SeqCst);
            });
        })),
        ..RuntimeConfig::default()
    };

    let (_handle, _join) = Runtime::start(config)?;

    // Wait for the async task to complete.
    let start = std::time::Instant::now();
    while !done.load(Ordering::SeqCst) {
        if start.elapsed() > std::time::Duration::from_secs(10) {
            panic!("spawn_blocking example timed out");
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }

    eprintln!("done!");
    Ok(())
}
