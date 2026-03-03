//! Timer and timeout futures for the monterey runtime.
//!
//! All timers are implemented as `IORING_OP_TIMEOUT` SQEs — there is no
//! userspace timer wheel. Each `sleep()` submits one SQE; the CQE fires
//! `-ETIME` when the deadline arrives, waking the task via the normal
//! completion path.
//!
//! # Examples
//!
//! ```ignore
//! use monterey::{sleep, timeout};
//! use std::time::Duration;
//!
//! // Sleep for 100ms
//! sleep(Duration::from_millis(100)).await;
//!
//! // Wrap an operation with a 5-second timeout
//! match timeout(Duration::from_secs(5), some_io()).await {
//!     Ok(result) => { /* completed in time */ }
//!     Err(_elapsed) => { /* timed out */ }
//! }
//! ```

pub mod sleep;
pub mod timeout;
pub mod instant;

pub use sleep::{sleep, sleep_until, SleepFuture};
pub use timeout::{timeout, Elapsed};
pub use instant::instant_to_timespec;
