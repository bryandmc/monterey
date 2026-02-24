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

    /// Reserve a slot for a direct fd (kernel will install the fd).
    ///
    /// Stores a placeholder (`-1`) in our tracking — no raw fd exists yet.
    /// The caller must pass the returned `FixedFd` index to the SQE's
    /// `file_index()` so the kernel installs the fd at this slot.
    pub fn alloc_slot(&mut self) -> Option<FixedFd> {
        let slot = self.free_slots.pop()?;
        self.fds[slot as usize] = Some(-1);
        self.registered_count += 1;
        Some(FixedFd(slot))
    }

    /// Mark a kernel-allocated slot as occupied (for auto-allocated direct fds).
    ///
    /// Used when the kernel picks a slot via `IORING_FILE_INDEX_ALLOC`
    /// (e.g., multishot accept, pipe). We need to sync our tracking with
    /// the kernel's choice.
    pub fn mark_occupied(&mut self, index: u32) {
        debug_assert!(
            self.fds[index as usize].is_none(),
            "mark_occupied: slot {index} already occupied"
        );
        self.fds[index as usize] = Some(-1);
        self.free_slots.retain(|&s| s != index);
        self.registered_count += 1;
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixed_fd_index() {
        let fd = FixedFd(42);
        assert_eq!(fd.index(), 42);
    }

    #[test]
    fn fixed_file_table_insert_remove() {
        let mut table = FixedFileTable::new(8);
        let fixed = table.insert(10).unwrap();
        assert_eq!(table.get(fixed), Some(10));
        let raw = table.remove(fixed).unwrap();
        assert_eq!(raw, 10);
        assert_eq!(table.get(fixed), None);
    }

    #[test]
    fn fixed_file_table_capacity() {
        let table = FixedFileTable::new(32);
        assert_eq!(table.capacity(), 32);
    }

    #[test]
    fn fixed_file_table_exhaust() {
        let mut table = FixedFileTable::new(2);
        assert!(table.insert(1).is_some());
        assert!(table.insert(2).is_some());
        assert!(table.insert(3).is_none());
    }

    #[test]
    fn fixed_file_table_reuse_slot() {
        let mut table = FixedFileTable::new(1);
        let fd1 = table.insert(10).unwrap();
        table.remove(fd1).unwrap();
        let fd2 = table.insert(20).unwrap();
        assert_eq!(fd2.index(), fd1.index());
        assert_eq!(table.get(fd2), Some(20));
    }

    #[test]
    fn fixed_file_table_registered_count() {
        let mut table = FixedFileTable::new(4);
        assert_eq!(table.registered_count(), 0);
        let f1 = table.insert(1).unwrap();
        let _f2 = table.insert(2).unwrap();
        assert_eq!(table.registered_count(), 2);
        table.remove(f1);
        assert_eq!(table.registered_count(), 1);
    }

    #[test]
    fn fixed_file_table_as_raw_fds() {
        let mut table = FixedFileTable::new(3);
        table.insert(10);
        // Remaining slots should be -1.
        let fds = table.as_raw_fds();
        assert_eq!(fds.len(), 3);
        // One of them should be 10, rest -1.
        assert_eq!(fds.iter().filter(|&&fd| fd == 10).count(), 1);
        assert_eq!(fds.iter().filter(|&&fd| fd == -1).count(), 2);
    }

    #[test]
    fn fixed_file_table_alloc_slot() {
        let mut table = FixedFileTable::new(4);
        let slot = table.alloc_slot().unwrap();
        assert_eq!(table.registered_count(), 1);
        // Placeholder fd is -1.
        assert_eq!(table.get(slot), Some(-1));
        // Removing the placeholder frees the slot.
        table.remove(slot);
        assert_eq!(table.registered_count(), 0);
    }

    #[test]
    fn fixed_file_table_alloc_slot_exhaust() {
        let mut table = FixedFileTable::new(1);
        assert!(table.alloc_slot().is_some());
        assert!(table.alloc_slot().is_none());
    }

    #[test]
    fn fixed_file_table_mark_occupied() {
        let mut table = FixedFileTable::new(4);
        // Slot 2 is free initially.
        assert_eq!(table.get(FixedFd(2)), None);
        table.mark_occupied(2);
        assert_eq!(table.registered_count(), 1);
        assert_eq!(table.get(FixedFd(2)), Some(-1));
        // Slot 2 should no longer be in the free list.
        assert!(table.alloc_slot().is_some()); // 3 remaining
        assert!(table.alloc_slot().is_some()); // 2 remaining
        assert!(table.alloc_slot().is_some()); // 1 remaining
        assert!(table.alloc_slot().is_none()); // full (3 alloc + 1 mark = 4)
    }
}
