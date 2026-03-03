//! XDP program management — load, attach, and cleanup.
//!
//! Supports two modes:
//! - **Default**: Built-in redirect program (no external tools needed).
//! - **Custom**: User pre-loads their own program and passes fds.

use std::io;
use std::os::unix::io::RawFd;

use crate::bpf;

/// RAII wrapper for an XDP program attached to a network interface.
///
/// On drop, closes the BPF link fd, program fd, and map fd (in that order).
/// The kernel detaches the program when the link fd is closed.
pub struct XdpProgram {
    link_fd: RawFd,
    prog_fd: RawFd,
    map_fd: RawFd,
    /// Whether we own the fds (true for default program, false for custom).
    owned: bool,
}

impl XdpProgram {
    /// Load and attach the default redirect program.
    ///
    /// Creates an XSKMAP, loads the built-in BPF bytecode, and attaches
    /// it to the given interface. The XSKMAP is sized to `max_queues`
    /// entries (typically the number of NIC Rx queues).
    pub fn load_default(ifindex: u32, max_queues: u32) -> io::Result<Self> {
        // 1. Create XSKMAP
        let map_fd = bpf::bpf_map_create_xskmap(max_queues)?;

        // 2. Build + load program
        let insns = bpf::default_redirect_insns(map_fd);
        let prog_fd = bpf::bpf_prog_load(
            bpf::BPF_PROG_TYPE_XDP,
            &insns,
            bpf::BPF_LICENSE_GPL,
        )
        .inspect_err(|_| unsafe { libc::close(map_fd); })?;

        // 3. Attach to interface
        let link_fd = bpf::bpf_link_create_xdp(prog_fd, ifindex).inspect_err(|_| unsafe {
            libc::close(prog_fd);
            libc::close(map_fd);
        })?;

        Ok(Self {
            link_fd,
            prog_fd,
            map_fd,
            owned: true,
        })
    }

    /// Use externally-loaded program and map fds.
    ///
    /// The caller is responsible for attaching the program; this wrapper
    /// only manages the XSKMAP update. Fds are NOT closed on drop.
    pub fn from_fds(prog_fd: RawFd, map_fd: RawFd) -> Self {
        Self {
            link_fd: -1,
            prog_fd,
            map_fd,
            owned: false,
        }
    }

    /// Register an XDP socket fd in the XSKMAP at the given queue index.
    pub fn register_socket(&self, queue_id: u32, xsk_fd: RawFd) -> io::Result<()> {
        let fd_val = xsk_fd as u32;
        bpf::bpf_map_update_elem(self.map_fd, &queue_id, &fd_val)
    }

    /// The XSKMAP file descriptor.
    pub fn map_fd(&self) -> RawFd {
        self.map_fd
    }

    /// The program file descriptor.
    pub fn prog_fd(&self) -> RawFd {
        self.prog_fd
    }
}

impl Drop for XdpProgram {
    fn drop(&mut self) {
        if self.owned {
            unsafe {
                if self.link_fd >= 0 {
                    libc::close(self.link_fd);
                }
                if self.prog_fd >= 0 {
                    libc::close(self.prog_fd);
                }
                if self.map_fd >= 0 {
                    libc::close(self.map_fd);
                }
            }
        }
    }
}
