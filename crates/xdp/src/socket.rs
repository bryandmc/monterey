//! AF_XDP socket setup and lifecycle.
//!
//! `XdpSocket::open()` performs setup via libc syscalls: socket creation,
//! UMEM registration (setsockopt), ring mmap, BPF program loading, and bind.
//! After bind, the raw fd is registered into the io_uring fixed file table
//! and the process fd is closed. All subsequent I/O uses the `FixedFd`.
//!
//! All setup operations use direct syscalls (not io_uring ops) because
//! AF_XDP sockets require a raw fd for getsockopt/mmap/bpf, and the
//! operations are non-blocking. This also ensures SQPOLL compatibility.

use std::ffi::CString;
use std::io;
use std::os::unix::io::RawFd;

use monterey_reactor::{try_with_reactor_mut, with_reactor_mut, FixedFd};

use crate::config::{XdpBindFlags, XdpConfig};
use crate::program::XdpProgram;
use crate::ring::{CompletionRing, FillRing, RxRing, TxRing, XdpMmapOffsets};
use crate::umem::Umem;

// ── AF_XDP / XDP constants ──────────────────────────────────────────────────

const AF_XDP: libc::c_int = 44;
const SOL_XDP: libc::c_int = 283;

// XDP socket options (from <linux/if_xdp.h>)
const XDP_MMAP_OFFSETS: libc::c_int = 1;
const XDP_RX_RING: libc::c_int = 2;
const XDP_TX_RING: libc::c_int = 3;
const XDP_UMEM_REG: libc::c_int = 4;
const XDP_UMEM_FILL_RING: libc::c_int = 5;
const XDP_UMEM_COMPLETION_RING: libc::c_int = 6;

// Bind flags
const XDP_COPY: u16 = 1 << 1;
const XDP_ZEROCOPY: u16 = 1 << 2;

// mmap offsets for ring pages
const XDP_PGOFF_RX_RING: libc::off_t = 0;
const XDP_PGOFF_TX_RING: libc::off_t = 0x80000000;
const XDP_UMEM_PGOFF_FILL_RING: libc::off_t = 0x100000000;
const XDP_UMEM_PGOFF_COMPLETION_RING: libc::off_t = 0x180000000;

/// `struct xdp_umem_reg` — passed to `setsockopt(SOL_XDP, XDP_UMEM_REG)`.
#[repr(C)]
struct XdpUmemReg {
    addr: u64,
    len: u64,
    chunk_size: u32,
    headroom: u32,
    flags: u32,
}

/// `struct sockaddr_xdp` — used for `bind()`.
#[repr(C)]
struct SockaddrXdp {
    sxdp_family: u16,
    sxdp_flags: u16,
    sxdp_ifindex: u32,
    sxdp_queue_id: u32,
    sxdp_shared_umem_fd: u32,
}

/// An open AF_XDP socket with all rings ready for I/O.
pub struct XdpSocket {
    fd: FixedFd,
    umem: Umem,
    fill: FillRing,
    rx: RxRing,
    tx: TxRing,
    completion: CompletionRing,
    program: XdpProgram,
    ifindex: u32,
    // Ring mmap regions — kept alive until Drop.
    fill_ring_mmap: (*mut u8, usize),
    rx_ring_mmap: (*mut u8, usize),
    tx_ring_mmap: (*mut u8, usize),
    comp_ring_mmap: (*mut u8, usize),
}

// SAFETY: XdpSocket is only used on a single core thread.
unsafe impl Send for XdpSocket {}

impl XdpSocket {
    /// Open an AF_XDP socket with the given configuration.
    ///
    /// Setup uses direct libc syscalls (socket, setsockopt, mmap, bind, bpf).
    /// Call from a monterey task for NUMA-local UMEM allocation.
    pub async fn open(config: &XdpConfig) -> io::Result<Self> {
        assert!(
            !config.interface.is_empty(),
            "XdpConfig.interface must be set"
        );

        // 1. Resolve interface name → ifindex (no io_uring opcode).
        let ifname = CString::new(config.interface.as_bytes())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid interface name"))?;
        let ifindex = unsafe { libc::if_nametoindex(ifname.as_ptr()) };
        if ifindex == 0 {
            return Err(io::Error::last_os_error());
        }

        // 2. Create AF_XDP socket (raw fd — needed for setsockopt/mmap/bpf).
        let raw_fd = create_xdp_socket()?;

        // All subsequent errors must close raw_fd.
        match Self::setup(raw_fd, config, ifindex) {
            Ok(sock) => Ok(sock),
            Err(e) => {
                unsafe {
                    libc::close(raw_fd);
                }
                Err(e)
            }
        }
    }

    /// Open with a pre-loaded BPF program (custom programs).
    pub async fn open_with_program(config: &XdpConfig, program: XdpProgram) -> io::Result<Self> {
        assert!(
            !config.interface.is_empty(),
            "XdpConfig.interface must be set"
        );

        let ifname = CString::new(config.interface.as_bytes())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid interface name"))?;
        let ifindex = unsafe { libc::if_nametoindex(ifname.as_ptr()) };
        if ifindex == 0 {
            return Err(io::Error::last_os_error());
        }

        let raw_fd = create_xdp_socket()?;

        match Self::setup_with_program(raw_fd, config, ifindex, program) {
            Ok(sock) => Ok(sock),
            Err(e) => {
                unsafe {
                    libc::close(raw_fd);
                }
                Err(e)
            }
        }
    }

    fn setup(raw_fd: RawFd, config: &XdpConfig, ifindex: u32) -> io::Result<Self> {
        // 3. Allocate UMEM
        let mut umem = Umem::new(&config.umem)?;

        // 4. Register UMEM with the socket.
        //
        // AF_XDP sockets don't implement uring_cmd, so SOCKET_URING_OP_SETSOCKOPT
        // returns EOPNOTSUPP. Use libc::setsockopt for all SOL_XDP options.
        let umem_reg = XdpUmemReg {
            addr: umem.as_ptr() as u64,
            len: umem.len() as u64,
            chunk_size: umem.frame_size(),
            headroom: umem.frame_headroom(),
            flags: 0,
        };
        setsockopt_xdp(raw_fd, XDP_UMEM_REG, &umem_reg)?;

        // 5. Set ring sizes.
        setsockopt_xdp_u32(raw_fd, XDP_UMEM_FILL_RING, config.fill_ring_size)?;
        setsockopt_xdp_u32(
            raw_fd,
            XDP_UMEM_COMPLETION_RING,
            config.completion_ring_size,
        )?;
        setsockopt_xdp_u32(raw_fd, XDP_RX_RING, config.rx_ring_size)?;
        setsockopt_xdp_u32(raw_fd, XDP_TX_RING, config.tx_ring_size)?;

        // 6. Get mmap offsets (no io_uring opcode — uses raw fd).
        let offsets = getsockopt_mmap_offsets(raw_fd)?;

        // 7. mmap all four rings (no io_uring opcode — uses raw fd).
        let fill_ring_mmap = mmap_ring(
            raw_fd,
            XDP_UMEM_PGOFF_FILL_RING,
            &offsets.fr,
            config.fill_ring_size,
            8,
        )?;
        let comp_ring_mmap = mmap_ring(
            raw_fd,
            XDP_UMEM_PGOFF_COMPLETION_RING,
            &offsets.cr,
            config.completion_ring_size,
            8,
        )?;
        let rx_ring_mmap = mmap_ring(
            raw_fd,
            XDP_PGOFF_RX_RING,
            &offsets.rx,
            config.rx_ring_size,
            16,
        )?;
        let tx_ring_mmap = mmap_ring(
            raw_fd,
            XDP_PGOFF_TX_RING,
            &offsets.tx,
            config.tx_ring_size,
            16,
        )?;

        // 8. Construct ring wrappers from mmap'd memory.
        let fill = unsafe {
            FillRing::new(
                ring_producer(fill_ring_mmap.0, &offsets.fr),
                ring_consumer(fill_ring_mmap.0, &offsets.fr),
                fill_ring_mmap.0.add(offsets.fr.desc as usize) as *mut u64,
                config.fill_ring_size,
            )
        };
        let completion = unsafe {
            CompletionRing::new(
                ring_producer(comp_ring_mmap.0, &offsets.cr),
                ring_consumer(comp_ring_mmap.0, &offsets.cr),
                comp_ring_mmap.0.add(offsets.cr.desc as usize) as *const u64,
                config.completion_ring_size,
            )
        };
        let rx = unsafe {
            RxRing::new(
                ring_producer(rx_ring_mmap.0, &offsets.rx),
                ring_consumer(rx_ring_mmap.0, &offsets.rx),
                rx_ring_mmap.0.add(offsets.rx.desc as usize) as *const _,
                config.rx_ring_size,
            )
        };
        let tx = unsafe {
            TxRing::new(
                ring_producer(tx_ring_mmap.0, &offsets.tx),
                ring_consumer(tx_ring_mmap.0, &offsets.tx),
                tx_ring_mmap.0.add(offsets.tx.desc as usize) as *mut _,
                config.tx_ring_size,
            )
        };

        // 9. Load BPF program + create XSKMAP + attach (bpf syscall — uses raw fd).
        let program = if config.custom_program.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "custom_program path not supported; use open_with_program()",
            ));
        } else {
            XdpProgram::load_default(ifindex, 256)?
        };

        // 10. Register this socket in the XSKMAP (bpf syscall — uses raw fd).
        program.register_socket(config.queue_id, raw_fd)?;

        // 11. Pre-fill the fill ring so the kernel has buffers immediately after bind.
        let batch_size = config.fill_ring_size.min(umem.frame_count());
        let mut addrs = Vec::with_capacity(batch_size as usize);
        for _ in 0..batch_size {
            if let Some(idx) = umem.alloc_frame() {
                addrs.push(umem.frame_addr(idx));
            } else {
                break;
            }
        }
        fill.submit_batch(&addrs);

        // 12. Bind the socket (uses raw fd).
        let sxdp = SockaddrXdp {
            sxdp_family: AF_XDP as u16,
            sxdp_flags: match config.bind_flags {
                XdpBindFlags::Copy => XDP_COPY,
                XdpBindFlags::ZeroCopy => XDP_ZEROCOPY,
            },
            sxdp_ifindex: ifindex,
            sxdp_queue_id: config.queue_id,
            sxdp_shared_umem_fd: 0,
        };
        bind_xdp(raw_fd, &sxdp)?;

        // 13. Register raw fd into io_uring fixed file table → FixedFd.
        let fd = with_reactor_mut(|reactor| reactor.register_files(&[raw_fd]))?
            .pop()
            .unwrap();

        // Close the raw fd — all further I/O uses the FixedFd.
        unsafe {
            libc::close(raw_fd);
        }

        Ok(Self {
            fd,
            umem,
            fill,
            rx,
            tx,
            completion,
            program,
            ifindex,
            fill_ring_mmap,
            rx_ring_mmap,
            tx_ring_mmap,
            comp_ring_mmap,
        })
    }

    fn setup_with_program(
        raw_fd: RawFd,
        config: &XdpConfig,
        ifindex: u32,
        program: XdpProgram,
    ) -> io::Result<Self> {
        let mut umem = Umem::new(&config.umem)?;

        let umem_reg = XdpUmemReg {
            addr: umem.as_ptr() as u64,
            len: umem.len() as u64,
            chunk_size: umem.frame_size(),
            headroom: umem.frame_headroom(),
            flags: 0,
        };
        setsockopt_xdp(raw_fd, XDP_UMEM_REG, &umem_reg)?;

        setsockopt_xdp_u32(raw_fd, XDP_UMEM_FILL_RING, config.fill_ring_size)?;
        setsockopt_xdp_u32(
            raw_fd,
            XDP_UMEM_COMPLETION_RING,
            config.completion_ring_size,
        )?;
        setsockopt_xdp_u32(raw_fd, XDP_RX_RING, config.rx_ring_size)?;
        setsockopt_xdp_u32(raw_fd, XDP_TX_RING, config.tx_ring_size)?;

        let offsets = getsockopt_mmap_offsets(raw_fd)?;

        let fill_ring_mmap = mmap_ring(
            raw_fd,
            XDP_UMEM_PGOFF_FILL_RING,
            &offsets.fr,
            config.fill_ring_size,
            8,
        )?;
        let comp_ring_mmap = mmap_ring(
            raw_fd,
            XDP_UMEM_PGOFF_COMPLETION_RING,
            &offsets.cr,
            config.completion_ring_size,
            8,
        )?;
        let rx_ring_mmap = mmap_ring(
            raw_fd,
            XDP_PGOFF_RX_RING,
            &offsets.rx,
            config.rx_ring_size,
            16,
        )?;
        let tx_ring_mmap = mmap_ring(
            raw_fd,
            XDP_PGOFF_TX_RING,
            &offsets.tx,
            config.tx_ring_size,
            16,
        )?;

        let fill = unsafe {
            FillRing::new(
                ring_producer(fill_ring_mmap.0, &offsets.fr),
                ring_consumer(fill_ring_mmap.0, &offsets.fr),
                fill_ring_mmap.0.add(offsets.fr.desc as usize) as *mut u64,
                config.fill_ring_size,
            )
        };
        let completion = unsafe {
            CompletionRing::new(
                ring_producer(comp_ring_mmap.0, &offsets.cr),
                ring_consumer(comp_ring_mmap.0, &offsets.cr),
                comp_ring_mmap.0.add(offsets.cr.desc as usize) as *const u64,
                config.completion_ring_size,
            )
        };
        let rx = unsafe {
            RxRing::new(
                ring_producer(rx_ring_mmap.0, &offsets.rx),
                ring_consumer(rx_ring_mmap.0, &offsets.rx),
                rx_ring_mmap.0.add(offsets.rx.desc as usize) as *const _,
                config.rx_ring_size,
            )
        };
        let tx = unsafe {
            TxRing::new(
                ring_producer(tx_ring_mmap.0, &offsets.tx),
                ring_consumer(tx_ring_mmap.0, &offsets.tx),
                tx_ring_mmap.0.add(offsets.tx.desc as usize) as *mut _,
                config.tx_ring_size,
            )
        };

        program.register_socket(config.queue_id, raw_fd)?;

        // Pre-fill the fill ring before bind so the kernel has buffers immediately.
        let batch_size = config.fill_ring_size.min(umem.frame_count());
        let mut addrs = Vec::with_capacity(batch_size as usize);
        for _ in 0..batch_size {
            if let Some(idx) = umem.alloc_frame() {
                addrs.push(umem.frame_addr(idx));
            } else {
                break;
            }
        }
        fill.submit_batch(&addrs);

        let sxdp = SockaddrXdp {
            sxdp_family: AF_XDP as u16,
            sxdp_flags: match config.bind_flags {
                XdpBindFlags::Copy => XDP_COPY,
                XdpBindFlags::ZeroCopy => XDP_ZEROCOPY,
            },
            sxdp_ifindex: ifindex,
            sxdp_queue_id: config.queue_id,
            sxdp_shared_umem_fd: 0,
        };
        bind_xdp(raw_fd, &sxdp)?;

        let fd = with_reactor_mut(|reactor| reactor.register_files(&[raw_fd]))?
            .pop()
            .unwrap();

        unsafe {
            libc::close(raw_fd);
        }

        Ok(Self {
            fd,
            umem,
            fill,
            rx,
            tx,
            completion,
            program,
            ifindex,
            fill_ring_mmap,
            rx_ring_mmap,
            tx_ring_mmap,
            comp_ring_mmap,
        })
    }

    /// Fixed file descriptor for this socket.
    pub fn fd(&self) -> FixedFd {
        self.fd
    }

    /// Interface index this socket is bound to.
    pub fn ifindex(&self) -> u32 {
        self.ifindex
    }

    /// Mutable reference to the UMEM.
    pub fn umem_mut(&mut self) -> &mut Umem {
        &mut self.umem
    }

    /// Reference to the UMEM.
    pub fn umem(&self) -> &Umem {
        &self.umem
    }

    /// Reference to the fill ring.
    pub fn fill_ring(&self) -> &FillRing {
        &self.fill
    }

    /// Reference to the Rx ring.
    pub fn rx_ring(&self) -> &RxRing {
        &self.rx
    }

    /// Reference to the Tx ring.
    pub fn tx_ring(&self) -> &TxRing {
        &self.tx
    }

    /// Reference to the completion ring.
    pub fn completion_ring(&self) -> &CompletionRing {
        &self.completion
    }

    /// Reference to the attached BPF program.
    pub fn program(&self) -> &XdpProgram {
        &self.program
    }

    /// Kick the kernel to process pending Tx ring entries.
    ///
    /// Submits a zero-length `IORING_OP_SEND` as fire-and-forget (`user_data=0`).
    /// Call after submitting frames to the Tx ring.
    pub fn kick_tx(&self) {
        with_reactor_mut(|reactor| {
            let sqe = io_uring::opcode::Send::new(
                io_uring::types::Fixed(self.fd.index()),
                std::ptr::null(),
                0,
            )
            .flags(libc::MSG_DONTWAIT)
            .build()
            .user_data(0);

            reactor.push_sqe(sqe);
        });
    }
}

impl Drop for XdpSocket {
    fn drop(&mut self) {
        unsafe {
            // Unmap rings (order doesn't matter, program closes last).
            munmap_if_valid(self.fill_ring_mmap);
            munmap_if_valid(self.rx_ring_mmap);
            munmap_if_valid(self.tx_ring_mmap);
            munmap_if_valid(self.comp_ring_mmap);
        }

        // Close the fixed fd via io_uring (fire-and-forget).
        try_with_reactor_mut(|reactor| {
            let sqe = io_uring::opcode::Close::new(io_uring::types::Fixed(self.fd.index()))
                .build()
                .user_data(0);
            reactor.push_sqe(sqe);
            reactor.deregister_fixed_fd(self.fd);
        });

        // `program` and `umem` are dropped automatically.
    }
}

// ── Socket creation / bind (libc — SQPOLL-compatible) ───────────────────────

/// Create an AF_XDP socket via `libc::socket()`.
///
/// Returns a raw fd (not direct-installed) because subsequent setup steps
/// (getsockopt, mmap, bpf) require a process fd.
///
/// Uses a direct syscall rather than `IORING_OP_SOCKET` because:
/// 1. AF_XDP socket creation is non-blocking — no latency benefit from the ring.
/// 2. The rest of the XDP setup path (setsockopt, mmap, bpf) already uses libc.
/// 3. SQPOLL mode may not properly handle raw-fd-returning IORING_OP_SOCKET.
fn create_xdp_socket() -> io::Result<RawFd> {
    let fd = unsafe { libc::socket(AF_XDP, libc::SOCK_RAW, 0) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(fd)
}

/// Set an AF_XDP socket option via `libc::setsockopt`.
///
/// AF_XDP sockets don't implement `uring_cmd`, so `SOCKET_URING_OP_SETSOCKOPT`
/// (which goes through `IORING_OP_URING_CMD`) returns EOPNOTSUPP. All SOL_XDP
/// options must use the regular syscall path instead.
fn setsockopt_xdp<T>(raw_fd: RawFd, optname: libc::c_int, val: &T) -> io::Result<()> {
    let ret = unsafe {
        libc::setsockopt(
            raw_fd,
            SOL_XDP,
            optname,
            val as *const T as *const libc::c_void,
            std::mem::size_of::<T>() as libc::socklen_t,
        )
    };
    if ret < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

fn setsockopt_xdp_u32(raw_fd: RawFd, optname: libc::c_int, val: u32) -> io::Result<()> {
    setsockopt_xdp(raw_fd, optname, &val)
}

/// Bind an AF_XDP socket via `libc::bind()`.
///
/// Uses a direct syscall rather than `IORING_OP_BIND` because:
/// 1. AF_XDP bind is non-blocking — no latency benefit from the ring.
/// 2. Consistent with the rest of the XDP setup path (libc throughout).
/// 3. SQPOLL mode may not properly handle IORING_OP_BIND with raw fds.
fn bind_xdp(raw_fd: RawFd, sxdp: &SockaddrXdp) -> io::Result<()> {
    let ret = unsafe {
        libc::bind(
            raw_fd,
            sxdp as *const SockaddrXdp as *const libc::sockaddr,
            std::mem::size_of::<SockaddrXdp>() as libc::socklen_t,
        )
    };
    if ret < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

// ── libc helpers (no io_uring opcode) ───────────────────────────────────────

fn getsockopt_mmap_offsets(fd: RawFd) -> io::Result<XdpMmapOffsets> {
    let mut offsets = XdpMmapOffsets::default();
    let mut len = std::mem::size_of::<XdpMmapOffsets>() as libc::socklen_t;
    let ret = unsafe {
        libc::getsockopt(
            fd,
            SOL_XDP,
            XDP_MMAP_OFFSETS,
            &mut offsets as *mut XdpMmapOffsets as *mut libc::c_void,
            &mut len,
        )
    };
    if ret < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(offsets)
}

use crate::ring::XdpRingOffset;
use std::sync::atomic::AtomicU32;

/// Compute ring mmap size: header + all descriptors.
///
/// `entry_size` must match the ring type:
///   - Fill / Completion: 8 bytes (`u64` addresses)
///   - Rx / Tx: 16 bytes (`struct xdp_desc`)
fn ring_mmap_size(off: &XdpRingOffset, count: u32, entry_size: usize) -> usize {
    off.desc as usize + (count as usize * entry_size)
}

fn mmap_ring(
    fd: RawFd,
    pgoff: libc::off_t,
    off: &XdpRingOffset,
    count: u32,
    entry_size: usize,
) -> io::Result<(*mut u8, usize)> {
    let size = ring_mmap_size(off, count, entry_size);
    let ptr = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            size,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_SHARED | libc::MAP_POPULATE,
            fd,
            pgoff,
        )
    };
    if ptr == libc::MAP_FAILED {
        return Err(io::Error::last_os_error());
    }
    Ok((ptr as *mut u8, size))
}

unsafe fn ring_producer(base: *mut u8, off: &XdpRingOffset) -> *const AtomicU32 {
    base.add(off.producer as usize) as *const AtomicU32
}

unsafe fn ring_consumer(base: *mut u8, off: &XdpRingOffset) -> *const AtomicU32 {
    base.add(off.consumer as usize) as *const AtomicU32
}

unsafe fn munmap_if_valid(mmap: (*mut u8, usize)) {
    if !mmap.0.is_null() && mmap.1 > 0 {
        libc::munmap(mmap.0 as *mut libc::c_void, mmap.1);
    }
}
