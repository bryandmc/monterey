//! Conversion from `std::time::Instant` to `CLOCK_MONOTONIC` timespec.

use std::time::Instant;

/// Convert a `std::time::Instant` to an absolute `CLOCK_MONOTONIC` timespec.
///
/// `IORING_OP_TIMEOUT` with `IORING_TIMEOUT_ABS` accepts absolute nanosecond
/// offsets from the `CLOCK_MONOTONIC` epoch (system boot). `Instant` doesn't
/// expose its internal representation, so we reconstruct it by:
///   1. Getting the current `CLOCK_MONOTONIC` time via `clock_gettime`.
///   2. Adding the remaining duration (`deadline - Instant::now()`).
///
/// If the deadline is already past, the SQE fires immediately.
pub fn instant_to_timespec(deadline: Instant) -> libc::timespec {
    let now_instant = Instant::now();
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: valid pointer, CLOCK_MONOTONIC always available on Linux.
    unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut ts) };

    let remaining = deadline.saturating_duration_since(now_instant);
    let total_ns = (ts.tv_sec as u64) * 1_000_000_000
        + (ts.tv_nsec as u64)
        + remaining.as_nanos() as u64;

    libc::timespec {
        tv_sec: (total_ns / 1_000_000_000) as libc::time_t,
        tv_nsec: (total_ns % 1_000_000_000) as libc::c_long,
    }
}
