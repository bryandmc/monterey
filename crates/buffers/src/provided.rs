//! Provided buffer ring (`IORING_REGISTER_PBUF_RING`).
//!
//! Used for network recv and any I/O where the kernel selects the buffer
//! at completion time (multishot recv, variable-length reads).

/// Configuration for a provided buffer ring.
#[derive(Clone, Debug)]
pub struct ProvidedRingConfig {
    /// Ring size (must be a power of 2). Default: 256.
    pub entries: u16,
    /// Size per buffer in bytes. Default: 4096.
    pub buf_size: usize,
    /// Buffer group identifier used in SQEs. Default: 0.
    pub group_id: u16,
}

impl Default for ProvidedRingConfig {
    fn default() -> Self {
        Self {
            entries: 256,
            buf_size: 4096,
            group_id: 0,
        }
    }
}

/// A registered provided buffer ring.
///
/// The kernel selects a buffer from this ring at I/O completion time,
/// eliminating the need to pre-assign buffers before submitting SQEs.
/// Primarily used for multishot recv operations.
pub struct ProvidedBufRing {
    config: ProvidedRingConfig,
    // Internal ring state (memory mapped by io_uring registration).
    // The actual ring setup is handled by the reactor during registration.
    _marker: std::marker::PhantomData<*mut ()>, // !Send
}

impl ProvidedBufRing {
    /// Create a new (unregistered) provided buffer ring configuration.
    /// Registration with io_uring happens via `Reactor::create_buf_ring()`.
    pub fn new(config: ProvidedRingConfig) -> Self {
        Self {
            config,
            _marker: std::marker::PhantomData,
        }
    }

    /// The group ID for use in SQEs.
    pub fn group_id(&self) -> u16 {
        self.config.group_id
    }

    /// The configured buffer size.
    pub fn buf_size(&self) -> usize {
        self.config.buf_size
    }
}

/// A reference to data received from a provided buffer ring.
///
/// The buffer must be returned to the ring when done (handled on drop).
pub struct ProvidedBufRef {
    ptr: *const u8,
    len: usize,
    group_id: u16,
    buf_id: u16,
}

impl ProvidedBufRef {
    /// Create a buffer reference from a CQE completion (internal use).
    pub fn from_cqe(ptr: *const u8, len: usize, group_id: u16, buf_id: u16) -> Self {
        Self { ptr, len, group_id, buf_id }
    }

    /// View the received data.
    pub fn as_slice(&self) -> &[u8] {
        // SAFETY: pointer and length come from the kernel's completion.
        unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn group_id(&self) -> u16 {
        self.group_id
    }

    pub fn buf_id(&self) -> u16 {
        self.buf_id
    }
}

impl AsRef<[u8]> for ProvidedBufRef {
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}
