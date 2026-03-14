//! Pre-allocated pool for sendmsg/recvmsg kernel-facing structs.
//!
//! Eliminates per-op `Box<msghdr>`, `Box<iovec>`, and `Vec<u8>` (sockaddr)
//! allocations on the UDP hot path. Each pool entry combines all three into
//! a single contiguous struct.

use std::cell::RefCell;
use std::net::SocketAddr;

/// Combined slot for sendmsg/recvmsg kernel-facing structs.
///
/// All fields are pre-allocated; `alloc_send` / `alloc_recv` fill them
/// and return a stable raw pointer to `msg`.
#[repr(C)]
struct MsgSlot {
    msg: libc::msghdr,
    iov: libc::iovec,
    addr: libc::sockaddr_storage,
    addrlen: libc::socklen_t,
}

/// Index into the `MsgPool`.
#[derive(Clone, Copy, Debug)]
pub struct MsgSlotIdx(u32);

/// Pre-allocated pool of `MsgSlot` entries.
pub struct MsgPool {
    entries: Vec<MsgSlot>,
    free_stack: Vec<u32>,
}

thread_local! {
    pub static MSG_POOL: RefCell<MsgPool> = RefCell::new(MsgPool::new(256));
}

impl MsgPool {
    pub fn new(capacity: usize) -> Self {
        let mut entries = Vec::with_capacity(capacity);
        for _ in 0..capacity {
            // SAFETY: MsgSlot is a plain-data struct; zeroed is a valid initial state.
            entries.push(unsafe { std::mem::zeroed() });
        }
        Self {
            entries,
            free_stack: (0..capacity as u32).rev().collect(),
        }
    }

    /// Allocate and configure a slot for `sendmsg`.
    ///
    /// Returns the pool index and a stable pointer to the `msghdr`.
    /// The pointer remains valid until `release()` is called.
    pub fn alloc_send(
        &mut self,
        data: &[u8],
        addr: SocketAddr,
    ) -> (MsgSlotIdx, *const libc::msghdr) {
        let idx = self.alloc_raw();
        let slot = &mut self.entries[idx.0 as usize];

        slot.addrlen = write_sockaddr(&mut slot.addr, addr);

        slot.iov = libc::iovec {
            iov_base: data.as_ptr() as *mut libc::c_void,
            iov_len: data.len(),
        };

        // SAFETY: msghdr is a plain-data struct; zeroed then overwritten with valid pointers.
        slot.msg = unsafe { std::mem::zeroed() };
        slot.msg.msg_name = &mut slot.addr as *mut _ as *mut libc::c_void;
        slot.msg.msg_namelen = slot.addrlen;
        slot.msg.msg_iov = &mut slot.iov;
        slot.msg.msg_iovlen = 1;

        let ptr = &slot.msg as *const libc::msghdr;
        (idx, ptr)
    }

    /// Allocate and configure a slot for `recvmsg`.
    ///
    /// `recv_buf` must outlive the pool entry (caller keeps it alive).
    pub fn alloc_recv(&mut self, recv_buf: &mut [u8]) -> (MsgSlotIdx, *mut libc::msghdr) {
        let idx = self.alloc_raw();
        let slot = &mut self.entries[idx.0 as usize];

        // SAFETY: sockaddr_storage is a plain-data struct, zeroed is a valid representation.
        slot.addr = unsafe { std::mem::zeroed() };
        slot.addrlen = std::mem::size_of::<libc::sockaddr_storage>() as libc::socklen_t;

        slot.iov = libc::iovec {
            iov_base: recv_buf.as_mut_ptr() as *mut libc::c_void,
            iov_len: recv_buf.len(),
        };

        // SAFETY: msghdr is a plain-data struct; zeroed then overwritten with valid pointers.
        slot.msg = unsafe { std::mem::zeroed() };
        slot.msg.msg_name = &mut slot.addr as *mut _ as *mut libc::c_void;
        slot.msg.msg_namelen = slot.addrlen;
        slot.msg.msg_iov = &mut slot.iov;
        slot.msg.msg_iovlen = 1;

        let ptr = &mut slot.msg as *mut libc::msghdr;
        (idx, ptr)
    }

    /// Access the peer address stored in a recv slot (after CQE arrives).
    pub fn addr(&self, idx: MsgSlotIdx) -> &libc::sockaddr_storage {
        &self.entries[idx.0 as usize].addr
    }

    /// Address length for a recv slot.
    pub fn addrlen(&self, idx: MsgSlotIdx) -> libc::socklen_t {
        self.entries[idx.0 as usize].addrlen
    }

    fn alloc_raw(&mut self) -> MsgSlotIdx {
        if self.free_stack.is_empty() {
            // Grow the pool by doubling capacity.
            let old_len = self.entries.len() as u32;
            let grow = old_len.max(16);
            for _ in 0..grow {
                // SAFETY: MsgSlot is a plain-data struct; zeroed is a valid initial state.
                self.entries.push(unsafe { std::mem::zeroed() });
            }
            self.free_stack
                .extend((old_len..old_len + grow).rev());
        }
        MsgSlotIdx(self.free_stack.pop().unwrap())
    }

    /// Allocate a slot for `accept` (provides sockaddr + addrlen pointers).
    ///
    /// The kernel writes the peer address into the slot's `addr` field.
    /// Returns the pool index plus stable pointers for the Accept SQE.
    pub fn alloc_accept(&mut self) -> (MsgSlotIdx, *mut libc::sockaddr, *mut libc::socklen_t) {
        let idx = self.alloc_raw();
        let slot = &mut self.entries[idx.0 as usize];

        slot.addr = unsafe { std::mem::zeroed() };
        slot.addrlen = std::mem::size_of::<libc::sockaddr_storage>() as libc::socklen_t;

        let addr_ptr = &mut slot.addr as *mut libc::sockaddr_storage as *mut libc::sockaddr;
        let len_ptr = &mut slot.addrlen as *mut libc::socklen_t;
        (idx, addr_ptr, len_ptr)
    }

    /// Return a slot to the pool.
    pub fn release(&mut self, idx: MsgSlotIdx) {
        self.free_stack.push(idx.0);
    }

    /// Allocate a slot for multishot recvmsg (template msghdr).
    ///
    /// Configures the msghdr with `msg_namelen` = sizeof(sockaddr_storage)
    /// and `msg_controllen` = 0. Only these two fields are used by the kernel
    /// for RecvMsgMulti. Returns the pool index and a stable `*const msghdr`.
    pub fn alloc_recvmsg_template(
        &mut self,
    ) -> (MsgSlotIdx, *const libc::msghdr) {
        let idx = self.alloc_raw();
        let slot = &mut self.entries[idx.0 as usize];

        // SAFETY: msghdr is a plain-data struct; zeroed is a valid representation.
        slot.msg = unsafe { std::mem::zeroed() };
        slot.msg.msg_namelen =
            std::mem::size_of::<libc::sockaddr_storage>() as libc::socklen_t;
        slot.msg.msg_controllen = 0;

        let ptr = &slot.msg as *const libc::msghdr;
        (idx, ptr)
    }
}

/// Write a `SocketAddr` into a `sockaddr_storage`, returning the address length.
///
/// Used by both the MsgPool and direct sockaddr callers (tcp bind/connect).
pub fn write_sockaddr(storage: &mut libc::sockaddr_storage, addr: SocketAddr) -> libc::socklen_t {
    match addr {
        SocketAddr::V4(v4) => {
            let sa = storage as *mut _ as *mut libc::sockaddr_in;
            unsafe {
                (*sa) = std::mem::zeroed();
                (*sa).sin_family = libc::AF_INET as libc::sa_family_t;
                (*sa).sin_port = v4.port().to_be();
                (*sa).sin_addr.s_addr = u32::from(*v4.ip()).to_be();
            }
            std::mem::size_of::<libc::sockaddr_in>() as libc::socklen_t
        }
        SocketAddr::V6(v6) => {
            let sa = storage as *mut _ as *mut libc::sockaddr_in6;
            unsafe {
                (*sa) = std::mem::zeroed();
                (*sa).sin6_family = libc::AF_INET6 as libc::sa_family_t;
                (*sa).sin6_port = v6.port().to_be();
                (*sa).sin6_addr.s6_addr = v6.ip().octets();
            }
            std::mem::size_of::<libc::sockaddr_in6>() as libc::socklen_t
        }
    }
}
