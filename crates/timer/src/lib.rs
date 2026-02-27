//! Timer and timeout futures for the monterey runtime.
//!
//! All timers are implemented as `IORING_OP_TIMEOUT` SQEs — there is no
//! userspace timer wheel. Each `sleep()` submits one SQE; the CQE fires
//! `-ETIME` when the deadline arrives, waking the task via the normal
//! completion path.

pub mod sleep;
pub mod timeout;
pub mod instant;

pub use sleep::{sleep, sleep_until, SleepFuture};
pub use timeout::{timeout, Elapsed};
pub use instant::instant_to_timespec;
