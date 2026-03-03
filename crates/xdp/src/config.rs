//! Configuration types for AF_XDP sockets.

use std::path::PathBuf;

use monterey_buffers::HugePages;

/// How the XDP socket is polled for readiness.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum XdpPollMode {
    /// Drain XDP rings every event loop turn (lowest latency, uses CPU).
    BusyPoll,
    /// Use `IORING_OP_POLL_ADD` on the XDP socket fd (wakes on packet arrival).
    #[default]
    Interrupt,
}

/// Whether the NIC copies packets or uses zero-copy DMA.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum XdpBindFlags {
    /// Kernel copies packets to/from UMEM (works with any NIC).
    #[default]
    Copy,
    /// NIC DMA directly to/from UMEM (requires driver support).
    ZeroCopy,
}

/// Configuration for the UMEM shared memory region.
#[derive(Clone, Debug)]
pub struct UmemConfig {
    /// Number of frames in the UMEM region. Default: 4096.
    pub frame_count: u32,
    /// Size of each frame in bytes. Must be power-of-2, >= 2048. Default: 4096.
    pub frame_size: u32,
    /// Headroom reserved at the start of each frame. Default: 0.
    pub frame_headroom: u32,
    /// Huge page policy for the UMEM allocation. Default: Auto.
    pub huge_pages: HugePages,
}

impl Default for UmemConfig {
    fn default() -> Self {
        Self {
            frame_count: 4096,
            frame_size: 4096,
            frame_headroom: 0,
            huge_pages: HugePages::Auto,
        }
    }
}

/// Full configuration for an AF_XDP socket.
#[derive(Clone, Debug)]
pub struct XdpConfig {
    /// Network interface name (e.g. "eth0").
    pub interface: String,
    /// NIC hardware Rx queue index (typically matches core_id).
    pub queue_id: u32,
    /// UMEM configuration.
    pub umem: UmemConfig,
    /// Fill ring size (must be power of 2). Default: 2048.
    pub fill_ring_size: u32,
    /// Completion ring size (must be power of 2). Default: 2048.
    pub completion_ring_size: u32,
    /// Rx ring size (must be power of 2). Default: 2048.
    pub rx_ring_size: u32,
    /// Tx ring size (must be power of 2). Default: 2048.
    pub tx_ring_size: u32,
    /// Poll mode for receiving packets. Default: Interrupt.
    pub poll_mode: XdpPollMode,
    /// Whether to use zero-copy or copy mode. Default: Copy.
    pub bind_flags: XdpBindFlags,
    /// Optional pre-loaded BPF program. `None` uses the built-in redirect program.
    pub custom_program: Option<PathBuf>,
}

impl Default for XdpConfig {
    fn default() -> Self {
        Self {
            interface: String::new(),
            queue_id: 0,
            umem: UmemConfig::default(),
            fill_ring_size: 2048,
            completion_ring_size: 2048,
            rx_ring_size: 2048,
            tx_ring_size: 2048,
            poll_mode: XdpPollMode::default(),
            bind_flags: XdpBindFlags::default(),
            custom_program: None,
        }
    }
}
