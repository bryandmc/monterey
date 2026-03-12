//! Timer and timeout futures for the monterey runtime.
//!
//! All timers are implemented as `IORING_OP_TIMEOUT` SQEs — there is no
//! userspace timer wheel. Each `sleep()` submits one SQE; the CQE fires
//! `-ETIME` when the deadline arrives, waking the task via the normal
//! completion path.
//!
//! # Examples
//!
//! ```
//! monterey::run(|| {
//!     monterey::spawn(async {
//!         use monterey_timer::{sleep, timeout};
//!         use std::time::Duration;
//!
//!         // Sleep for 10ms
//!         sleep(Duration::from_millis(10)).await;
//!
//!         // Wrap an operation with a timeout
//!         match timeout(Duration::from_millis(10), sleep(Duration::from_secs(60))).await {
//!             Ok(()) => { /* completed in time */ }
//!             Err(_elapsed) => { /* timed out */ }
//!         }
//! #       monterey::request_shutdown();
//!     });
//! }).unwrap();
//! ```

pub mod instant;
pub mod sleep;
pub mod timeout;

pub use instant::instant_to_timespec;
pub use sleep::{sleep, sleep_until, SleepFuture};
pub use timeout::{timeout, Elapsed};
