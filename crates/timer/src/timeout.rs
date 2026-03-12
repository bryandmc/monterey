//! `timeout()` combinator.

use std::future::Future;
use std::time::Duration;

use futures::select_biased;
use futures::FutureExt;

use crate::sleep::sleep;

/// The error returned when a timeout elapses before the wrapped future completes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Elapsed;

impl std::fmt::Display for Elapsed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "operation timed out")
    }
}

impl std::error::Error for Elapsed {}

/// Wrap a future with a deadline.
///
/// Returns `Ok(T)` if the future completes within `duration`, or
/// `Err(Elapsed)` if the timer fires first.
///
/// When the inner future wins, dropping the `select!` drops the `SleepFuture`,
/// whose `Drop` impl cancels the in-flight timer SQE.
///
/// When the timer wins, the inner future is dropped — any in-flight I/O it
/// holds is cancelled by its own `Drop` impls.
///
/// # Examples
///
/// ```
/// monterey::run(|| {
///     monterey::spawn(async {
///         use monterey_timer::{timeout, sleep};
///         use std::time::Duration;
///
///         // Timeout fires because the inner sleep is longer than the deadline.
///         let result = timeout(Duration::from_millis(10), sleep(Duration::from_secs(60))).await;
///         assert!(result.is_err()); // Elapsed
/// #       monterey::request_shutdown();
///     });
/// }).unwrap();
/// ```
pub async fn timeout<F, T>(duration: Duration, future: F) -> Result<T, Elapsed>
where
    F: Future<Output = T>,
{
    select_biased! {
        result = future.fuse() => Ok(result),
        _ = sleep(duration).fuse() => Err(Elapsed),
    }
}
