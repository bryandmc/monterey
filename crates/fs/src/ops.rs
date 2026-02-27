//! Additional filesystem operations: rename, mkdir, unlink, statx.

use std::io;
use std::path::Path;

use monterey_reactor::CURRENT_REACTOR;
use monterey_reactor::submit::{YieldOnCompletion, check_io_result};

use crate::file::CPath;

bitflags::bitflags! {
    /// Flags for `statx()` — which fields to fill in.
    #[derive(Clone, Copy, Debug)]
    pub struct StatxMask: u32 {
        const TYPE  = libc::STATX_TYPE;
        const MODE  = libc::STATX_MODE;
        const NLINK = libc::STATX_NLINK;
        const UID   = libc::STATX_UID;
        const GID   = libc::STATX_GID;
        const ATIME = libc::STATX_ATIME;
        const MTIME = libc::STATX_MTIME;
        const CTIME = libc::STATX_CTIME;
        const INO   = libc::STATX_INO;
        const SIZE  = libc::STATX_SIZE;
        const BASIC = libc::STATX_BASIC_STATS;
        const ALL   = libc::STATX_ALL;
    }
}

/// Rename a file or directory via `IORING_OP_RENAMEAT`.
pub async fn rename(old_path: &Path, new_path: &Path) -> io::Result<()> {
    rename_flags(old_path, new_path, 0).await
}

/// Atomic rename without overwrite via `IORING_OP_RENAMEAT` + `RENAME_NOREPLACE`.
///
/// Returns `EEXIST` if `new_path` already exists. Critical for databases
/// to atomically install new files (WAL segments, SST files) without
/// accidentally overwriting existing data.
pub async fn rename_noreplace(old_path: &Path, new_path: &Path) -> io::Result<()> {
    rename_flags(old_path, new_path, libc::RENAME_NOREPLACE).await
}

async fn rename_flags(old_path: &Path, new_path: &Path, flags: u32) -> io::Result<()> {
    let old = CPath::new(old_path)?;
    let new = CPath::new(new_path)?;

    let slot_id = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("rename: reactor not initialized");

        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::RenameAt::new(
            io_uring::types::Fd(libc::AT_FDCWD),
            old.as_ptr(),
            io_uring::types::Fd(libc::AT_FDCWD),
            new.as_ptr(),
        )
        .flags(flags)
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        slot_id
    });

    let (result, _) = YieldOnCompletion::new(slot_id).await;
    check_io_result(result)?;
    Ok(())
}

/// Create a directory via `IORING_OP_MKDIRAT`.
pub async fn mkdir(path: &Path, mode: u32) -> io::Result<()> {
    let p = CPath::new(path)?;

    let slot_id = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("mkdir: reactor not initialized");

        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::MkDirAt::new(
            io_uring::types::Fd(libc::AT_FDCWD),
            p.as_ptr(),
        )
        .mode(mode)
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        slot_id
    });

    let (result, _) = YieldOnCompletion::new(slot_id).await;
    check_io_result(result)?;
    Ok(())
}

/// Remove a file via `IORING_OP_UNLINKAT`.
pub async fn unlink(path: &Path) -> io::Result<()> {
    let p = CPath::new(path)?;
    submit_unlinkat(&p, 0).await
}

/// Remove a directory via `IORING_OP_UNLINKAT` with `AT_REMOVEDIR`.
pub async fn rmdir(path: &Path) -> io::Result<()> {
    let p = CPath::new(path)?;
    submit_unlinkat(&p, libc::AT_REMOVEDIR).await
}

async fn submit_unlinkat(path: &CPath, flags: i32) -> io::Result<()> {
    let slot_id = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("unlinkat: reactor not initialized");

        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::UnlinkAt::new(
            io_uring::types::Fd(libc::AT_FDCWD),
            path.as_ptr(),
        )
        .flags(flags)
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        slot_id
    });

    let (result, _) = YieldOnCompletion::new(slot_id).await;
    check_io_result(result)?;
    Ok(())
}

/// Query file metadata via `IORING_OP_STATX`.
pub async fn statx(path: &Path, mask: StatxMask) -> io::Result<libc::statx> {
    let p = CPath::new(path)?;
    let mut stat: libc::statx = unsafe { std::mem::zeroed() };

    let slot_id = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("statx: reactor not initialized");

        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::Statx::new(
            io_uring::types::Fd(libc::AT_FDCWD),
            p.as_ptr(),
            &mut stat as *mut libc::statx as *mut io_uring::types::statx,
        )
        .flags(0)
        .mask(mask.bits())
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        slot_id
    });

    let (result, _) = YieldOnCompletion::new(slot_id).await;
    check_io_result(result)?;
    Ok(stat)
}

/// Fsync a directory to ensure metadata durability after rename/link/unlink.
///
/// Opens the directory, calls fsync, then closes it. Essential for databases
/// after `rename()` to ensure the directory entry update is durable on disk.
pub async fn dirsync(path: &Path) -> io::Result<()> {
    use crate::file::{open, OpenFlags};

    let fd = open(path, OpenFlags::read_only()).await?;
    crate::file::fsync(fd).await?;

    // Close the directory fd.
    CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("dirsync: reactor not initialized");
        let sqe = io_uring::opcode::Close::new(io_uring::types::Fixed(fd.index()))
            .build()
            .user_data(0);
        reactor.push_sqe(sqe);
        reactor.deregister_fixed_fd(fd);
    });

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn statx_mask_basic() {
        let mask = StatxMask::TYPE;
        assert!(mask.contains(StatxMask::TYPE));
        assert!(!mask.contains(StatxMask::SIZE));
    }

    #[test]
    fn statx_mask_all_contains_basics() {
        let all = StatxMask::ALL;
        assert!(all.contains(StatxMask::TYPE));
        assert!(all.contains(StatxMask::SIZE));
        assert!(all.contains(StatxMask::INO));
    }

    #[test]
    fn statx_mask_bitflags() {
        let combined = StatxMask::TYPE | StatxMask::SIZE | StatxMask::MODE;
        assert!(combined.contains(StatxMask::TYPE));
        assert!(combined.contains(StatxMask::SIZE));
        assert!(combined.contains(StatxMask::MODE));
        assert!(!combined.contains(StatxMask::NLINK));
    }
}
