//! Raw `bpf()` syscall wrappers — no libbpf dependency.
//!
//! Provides the minimum set of BPF operations needed for AF_XDP:
//! - Create an XSKMAP (BPF_MAP_TYPE_XSKMAP)
//! - Load an XDP program with map fd fixup
//! - Update XSKMAP entries
//! - Attach program to a network interface via BPF link

use std::io;
use std::os::unix::io::RawFd;

// ── BPF constants ────────────────────────────────────────────────────────────

// bpf() command numbers
const BPF_MAP_CREATE: libc::c_int = 0;
const BPF_MAP_UPDATE_ELEM: libc::c_int = 2;
const BPF_PROG_LOAD: libc::c_int = 5;
const BPF_LINK_CREATE: libc::c_int = 28;

// Map types
const BPF_MAP_TYPE_XSKMAP: u32 = 17;

// Program types
pub(crate) const BPF_PROG_TYPE_XDP: u32 = 6;

// Attach types
const BPF_XDP: u32 = 37;

// Map update flags
const BPF_ANY: u64 = 0;

// BPF instruction opcode fields
const BPF_LD: u8 = 0x00;
const BPF_LDX: u8 = 0x01;
const BPF_JMP: u8 = 0x05;
const BPF_ALU64: u8 = 0x07;
const BPF_W: u8 = 0x00;
const BPF_DW: u8 = 0x18;
const BPF_IMM: u8 = 0x00;
const BPF_MEM: u8 = 0x60;
const BPF_MOV: u8 = 0xb0;
const BPF_CALL: u8 = 0x80;
const BPF_EXIT: u8 = 0x90;
const BPF_K: u8 = 0x00;
const BPF_X: u8 = 0x08;

/// BPF helper function IDs.
const BPF_FUNC_REDIRECT_MAP: i32 = 51;

/// XDP action codes.
pub const XDP_PASS: u32 = 2;

// ── BPF instruction ─────────────────────────────────────────────────────────

/// A single BPF instruction — matches `struct bpf_insn`.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct BpfInsn {
    pub code: u8,
    /// dst_reg:4 | src_reg:4
    pub regs: u8,
    pub off: i16,
    pub imm: i32,
}

impl BpfInsn {
    pub const fn new(code: u8, dst: u8, src: u8, off: i16, imm: i32) -> Self {
        Self {
            code,
            regs: (src << 4) | (dst & 0x0f),
            off,
            imm,
        }
    }
}

// ── bpf() syscall ───────────────────────────────────────────────────────────

unsafe fn bpf(cmd: libc::c_int, attr: *mut u8, size: u32) -> libc::c_long {
    libc::syscall(libc::SYS_bpf, cmd, attr, size)
}

// ── bpf_attr union layouts ──────────────────────────────────────────────────

// We use zeroed byte arrays and write fields at known offsets to match
// the kernel's `union bpf_attr` without needing the full union definition.

/// Create a BPF map of type XSKMAP.
///
/// Returns the map file descriptor.
pub fn bpf_map_create_xskmap(max_entries: u32) -> io::Result<RawFd> {
    // union bpf_attr for BPF_MAP_CREATE:
    //   offset 0: map_type (u32)
    //   offset 4: key_size (u32)
    //   offset 8: value_size (u32)
    //   offset 12: max_entries (u32)
    let mut attr = [0u8; 128];
    let attr_ptr = attr.as_mut_ptr();
    unsafe {
        (attr_ptr.add(0) as *mut u32).write(BPF_MAP_TYPE_XSKMAP);
        (attr_ptr.add(4) as *mut u32).write(4);
        (attr_ptr.add(8) as *mut u32).write(4);
        (attr_ptr.add(12) as *mut u32).write(max_entries);

        let ret = bpf(BPF_MAP_CREATE, attr_ptr, attr.len() as u32);
        if ret < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(ret as RawFd)
    }
}

/// Load a BPF program.
///
/// Returns the program file descriptor.
pub fn bpf_prog_load(
    prog_type: u32,
    insns: &[BpfInsn],
    license: &[u8],
) -> io::Result<RawFd> {
    // union bpf_attr for BPF_PROG_LOAD:
    //   offset 0: prog_type (u32)
    //   offset 4: insn_cnt (u32)
    //   offset 8: insns (u64, pointer)
    //   offset 16: license (u64, pointer)
    let mut attr = [0u8; 128];
    let attr_ptr = attr.as_mut_ptr();
    unsafe {
        (attr_ptr.add(0) as *mut u32).write(prog_type);
        (attr_ptr.add(4) as *mut u32).write(insns.len() as u32);
        (attr_ptr.add(8) as *mut u64).write(insns.as_ptr() as u64);
        (attr_ptr.add(16) as *mut u64).write(license.as_ptr() as u64);

        let ret = bpf(BPF_PROG_LOAD, attr_ptr, attr.len() as u32);
        if ret < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(ret as RawFd)
    }
}

/// Update an element in a BPF map.
pub fn bpf_map_update_elem(map_fd: RawFd, key: &u32, value: &u32) -> io::Result<()> {
    // union bpf_attr for BPF_MAP_UPDATE_ELEM:
    //   offset 0: map_fd (u32)
    //   offset 8: key (u64, pointer)
    //   offset 16: value (u64, pointer)
    //   offset 24: flags (u64)
    let mut attr = [0u8; 128];
    let attr_ptr = attr.as_mut_ptr();
    unsafe {
        (attr_ptr.add(0) as *mut u32).write(map_fd as u32);
        (attr_ptr.add(8) as *mut u64).write(key as *const u32 as u64);
        (attr_ptr.add(16) as *mut u64).write(value as *const u32 as u64);
        (attr_ptr.add(24) as *mut u64).write(BPF_ANY);

        let ret = bpf(BPF_MAP_UPDATE_ELEM, attr_ptr, attr.len() as u32);
        if ret < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
}

/// Attach a BPF program to a network interface as an XDP program via BPF link.
///
/// Returns the link file descriptor.
pub fn bpf_link_create_xdp(prog_fd: RawFd, ifindex: u32) -> io::Result<RawFd> {
    // union bpf_attr for BPF_LINK_CREATE:
    //   offset 0: prog_fd (u32)
    //   offset 4: target_fd (u32) — ifindex for XDP
    //   offset 8: attach_type (u32)
    let mut attr = [0u8; 128];
    let attr_ptr = attr.as_mut_ptr();
    unsafe {
        (attr_ptr.add(0) as *mut u32).write(prog_fd as u32);
        (attr_ptr.add(4) as *mut u32).write(ifindex);
        (attr_ptr.add(8) as *mut u32).write(BPF_XDP);

        let ret = bpf(BPF_LINK_CREATE, attr_ptr, attr.len() as u32);
        if ret < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(ret as RawFd)
    }
}

/// Build the default XDP redirect-to-XSKMAP program bytecode.
///
/// Equivalent to:
/// ```c
/// int xdp_redirect(struct xdp_md *ctx) {
///     return bpf_redirect_map(&xsk_map, ctx->rx_queue_index, XDP_PASS);
/// }
/// ```
///
/// The `map_fd` is embedded as a pseudo-`LD_IMM64` with `src_reg=1`
/// (BPF_PSEUDO_MAP_FD), which the kernel resolves during program load.
pub fn default_redirect_insns(map_fd: RawFd) -> Vec<BpfInsn> {
    vec![
        // r6 = r1 (save ctx — r1 is clobbered by LD_MAP_FD below)
        BpfInsn::new(BPF_ALU64 | BPF_MOV | BPF_X, 6, 1, 0, 0),

        // r1 = map_fd (BPF_LD_MAP_FD — pseudo 64-bit immediate, 2 insns)
        // src_reg=1 means BPF_PSEUDO_MAP_FD; kernel replaces imm with map ptr.
        BpfInsn::new(BPF_LD | BPF_DW | BPF_IMM, 1, 1, 0, map_fd),
        BpfInsn::new(0, 0, 0, 0, 0), // upper 32 bits = 0

        // r2 = *(u32 *)(r6 + 16) — ctx->rx_queue_index
        // BPF_LDX | BPF_MEM | BPF_W = 0x61
        BpfInsn::new(BPF_LDX | BPF_MEM | BPF_W, 2, 6, 16, 0),

        // r3 = XDP_PASS (fallback action if queue not in map)
        BpfInsn::new(BPF_ALU64 | BPF_MOV | BPF_K, 3, 0, 0, XDP_PASS as i32),

        // call bpf_redirect_map(r1=map, r2=key, r3=flags)
        BpfInsn::new(BPF_JMP | BPF_CALL, 0, 0, 0, BPF_FUNC_REDIRECT_MAP),

        // exit (return value of bpf_redirect_map is in r0)
        BpfInsn::new(BPF_JMP | BPF_EXIT, 0, 0, 0, 0),
    ]
}

/// GPL license string required for BPF programs using `bpf_redirect_map`.
pub const BPF_LICENSE_GPL: &[u8] = b"GPL\0";
