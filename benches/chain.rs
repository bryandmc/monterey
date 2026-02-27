//! chain — LinkedChain SQE submission overhead benchmark.
//!
//! Measures the overhead of building and submitting linked SQE chains via
//! `LinkedChain`. Compares:
//!   - Single SQE submission (baseline)
//!   - Chain of 2, 4, 8, 16 SQEs
//!   - NOP chains (no I/O, measures pure submission overhead)
//!
//! Usage:
//!   cargo bench --bench chain

use std::time::Instant;

use std::sync::Arc;

use monterey::{
    Runtime, RuntimeConfig,
    LinkedChain,
    CURRENT_REACTOR,
    spawn,
};

const ITERS: u64 = 100_000;

include!("bench_util.rs");

fn main() {
    let config = RuntimeConfig {
        core_count: 1,
        init_fn: Some(Arc::new(|| {
            spawn(run_chain_bench());
        })),
        ..RuntimeConfig::default()
    };

    let (_handle, join) = Runtime::start(config).expect("runtime start");
    join.join().expect("runtime error");
}

async fn run_chain_bench() {
    let mut results = Vec::new();

    for chain_len in [1, 2, 4, 8, 16] {
        results.push(bench_nop_chain(chain_len).await);
    }

    print_table("chain submission benchmark", &results);
    write_json("bench-chain-results.json", &results);

    std::process::exit(0);
}

/// Benchmark submitting NOP chains of a given length.
async fn bench_nop_chain(chain_len: usize) -> BenchResult {
    // Warmup.
    for _ in 0..1000 {
        let chain = build_nop_chain(chain_len);
        let _future = CURRENT_REACTOR.with(|r| {
            chain.submit(r.borrow_mut().as_mut().unwrap())
        });
    }

    let mut rec = LatencyRecorder::with_capacity(ITERS as usize);
    for _ in 0..ITERS {
        let chain = build_nop_chain(chain_len);
        let future = CURRENT_REACTOR.with(|r| {
            chain.submit(r.borrow_mut().as_mut().unwrap())
        });
        let t0 = Instant::now();
        // Await the chain completion.
        let _ = future.await;
        rec.record(t0.elapsed().as_nanos() as u64);
    }

    rec.finish(&format!("nop_chain_{chain_len}"), "chain", None)
}

/// Build a NOP chain of `len` linked SQEs.
fn build_nop_chain(len: usize) -> LinkedChain {
    let mut chain = LinkedChain::new();
    for _ in 0..len {
        chain = chain.push(io_uring::opcode::Nop::new().build());
    }
    chain
}
