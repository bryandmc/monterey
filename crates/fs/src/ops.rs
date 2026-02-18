//! Additional filesystem operations: rename, mkdir, unlink, statx.

use std::ffi::CString;
use std::io;
use std::path::Path;

use monterey_reactor::{CURRENT_REACTOR};
use monterey_reactor::submit::{YieldOnCompletion, check_io_result};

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
    let old = CString::new(old_path.to_str().unwrap())?;
    let new = CString::new(new_path.to_str().unwrap())?;

    let slot = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("rename: reactor not initialized");

        let ud = reactor.next_user_data(monterey_reactor::OpType::Io);
        let slot = monterey_reactor::CompletionSlot::new();
        reactor.completion_map_insert(ud, slot.clone());

        let sqe = io_uring::opcode::RenameAt::new(
            io_uring::types::Fd(libc::AT_FDCWD),
            old.as_ptr(),
            io_uring::types::Fd(libc::AT_FDCWD),
            new.as_ptr(),
        )
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        slot
    });

    let (result, _) = YieldOnCompletion::new(slot).await;
    check_io_result(result)?;
    Ok(())
}

/// Create a directory via `IORING_OP_MKDIRAT`.
pub async fn mkdir(path: &Path, mode: u32) -> io::Result<()> {
    let p = CString::new(path.to_str().unwrap())?;

    let slot = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("mkdir: reactor not initialized");

        let ud = reactor.next_user_data(monterey_reactor::OpType::Io);
        let slot = monterey_reactor::CompletionSlot::new();
        reactor.completion_map_insert(ud, slot.clone());

        let sqe = io_uring::opcode::MkDirAt::new(
            io_uring::types::Fd(libc::AT_FDCWD),
            p.as_ptr(),
        )
        .mode(mode)
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        slot
    });

    let (result, _) = YieldOnCompletion::new(slot).await;
    check_io_result(result)?;
    Ok(())
}

/// Remove a file via `IORING_OP_UNLINKAT`.
pub async fn unlink(path: &Path) -> io::Result<()> {
    let p = CString::new(path.to_str().unwrap())?;
    submit_unlinkat(&p, 0).await
}

/// Remove a directory via `IORING_OP_UNLINKAT` with `AT_REMOVEDIR`.
pub async fn rmdir(path: &Path) -> io::Result<()> {
    let p = CString::new(path.to_str().unwrap())?;
    submit_unlinkat(&p, libc::AT_REMOVEDIR).await
}

async fn submit_unlinkat(path: &CString, flags: i32) -> io::Result<()> {
    let slot = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("unlinkat: reactor not initialized");

        let ud = reactor.next_user_data(monterey_reactor::OpType::Io);
        let slot = monterey_reactor::CompletionSlot::new();
        reactor.completion_map_insert(ud, slot.clone());

        let sqe = io_uring::opcode::UnlinkAt::new(
            io_uring::types::Fd(libc::AT_FDCWD),
            path.as_ptr(),
        )
        .flags(flags)
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        slot
    });

    let (result, _) = YieldOnCompletion::new(slot).await;
    check_io_result(result)?;
    Ok(())
}

/// Query file metadata via `IORING_OP_STATX`.
pub async fn statx(path: &Path, mask: StatxMask) -> io::Result<libc::statx> {
    let p = CString::new(path.to_str().unwrap())?;
    let mut stat: libc::statx = unsafe { std::mem::zeroed() };

    let slot = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("statx: reactor not initialized");

        let ud = reactor.next_user_data(monterey_reactor::OpType::Io);
        let slot = monterey_reactor::CompletionSlot::new();
        reactor.completion_map_insert(ud, slot.clone());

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
        slot
    });

    let (result, _) = YieldOnCompletion::new(slot).await;
    check_io_result(result)?;
    Ok(stat)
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
