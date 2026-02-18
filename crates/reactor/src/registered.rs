//! Fixed file table and registered fd management.

use std::os::unix::io::RawFd;

/// Opaque handle to a registered file descriptor.
/// References a slot in the io_uring fixed file table.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct FixedFd(pub u32);

impl FixedFd {
    pub fn index(self) -> u32 {
        self.0
    }
}

/// Manages the io_uring fixed file table for a single reactor.
///
/// The table maps `FixedFd` indices to raw file descriptors.
/// All entries must be registered with `io_uring` via `IORING_REGISTER_FILES`.
pub struct FixedFileTable {
    /// The raw fds corresponding to each fixed file slot.
    /// `None` entries are unoccupied slots (using -1 as the kernel sentinel).
    fds: Vec<Option<RawFd>>,
    /// Stack of free slot indices for O(1) allocation.
    free_slots: Vec<u32>,
    /// Current registered count.
    registered_count: usize,
}

impl FixedFileTable {
    /// Create an empty fixed file table with `capacity` slots.
    pub fn new(capacity: usize) -> Self {
        Self {
            fds: vec![None; capacity],
            free_slots: (0..capacity as u32).rev().collect(),
            registered_count: 0,
        }
    }

    /// Allocate a slot for `fd`. Returns the `FixedFd` index.
    /// Returns `None` if the table is full.
    pub fn insert(&mut self, fd: RawFd) -> Option<FixedFd> {
        let slot = self.free_slots.pop()?;
        self.fds[slot as usize] = Some(fd);
        self.registered_count += 1;
        Some(FixedFd(slot))
    }

    /// Remove a fixed fd, freeing its slot.
    pub fn remove(&mut self, fixed: FixedFd) -> Option<RawFd> {
        let fd = self.fds[fixed.0 as usize].take()?;
        self.free_slots.push(fixed.0);
        self.registered_count -= 1;
        Some(fd)
    }

    /// Get the raw fd for a fixed fd index.
    pub fn get(&self, fixed: FixedFd) -> Option<RawFd> {
        self.fds.get(fixed.0 as usize)?.as_ref().copied()
    }

    /// Build the flat array of raw fds for `IORING_REGISTER_FILES`.
    /// Unoccupied slots use -1 (the kernel sentinel for sparse tables).
    pub fn as_raw_fds(&self) -> Vec<RawFd> {
        self.fds
            .iter()
            .map(|slot| slot.unwrap_or(-1))
            .collect()
    }

    pub fn registered_count(&self) -> usize {
        self.registered_count
    }

    pub fn capacity(&self) -> usize {
        self.fds.len()
    }
}
