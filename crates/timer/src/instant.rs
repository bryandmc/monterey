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

    // Add remaining duration to current CLOCK_MONOTONIC, avoiding overflow.
    let mut sec = ts.tv_sec as u64 + remaining.as_secs();
    let mut nsec = ts.tv_nsec as u64 + remaining.subsec_nanos() as u64;
    if nsec >= 1_000_000_000 {
        nsec -= 1_000_000_000;
        sec = sec.saturating_add(1);
    }

    libc::timespec {
        tv_sec: sec as libc::time_t,
        tv_nsec: nsec as libc::c_long,
    }
}
