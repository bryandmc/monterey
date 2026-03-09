//! Single-allocation inline tasks with vtable-based type erasure.
//!
//! Each task is a single heap allocation: `RawTask<F> { header: TaskHeader, future: F }`.
//! The future is inline after the header — no pointer chase on poll.
//! Type erasure is achieved via a per-F vtable stored in the header.

use std::future::Future;
use std::pin::Pin;
use std::ptr::NonNull;
use std::task::{Context, Poll, Waker};

use crate::task::TaskState;

/// Header stored at the front of every task allocation.
/// Accessed via `NonNull<TaskHeader>` through the slab.
#[repr(C)]
pub(crate) struct TaskHeader {
    pub state: TaskState,
    pub priority: u8,
    pub vtable: &'static TaskVTable,
    pub waker: Waker,
}

/// Function pointers for type-erased operations on `RawTask<F>`.
pub(crate) struct TaskVTable {
    /// Poll the future. Returns `Poll::Ready(())` when complete.
    pub poll: unsafe fn(NonNull<TaskHeader>, &mut Context<'_>) -> Poll<()>,
    /// Drop the `RawTask<F>` allocation (future + header).
    pub drop: unsafe fn(NonNull<TaskHeader>),
}

/// A task with the future stored inline after the header.
/// `#[repr(C)]` guarantees `header` is at offset 0, so casting
/// `*mut RawTask<F>` to `*mut TaskHeader` is valid.
#[repr(C)]
pub(crate) struct RawTask<F> {
    pub header: TaskHeader,
    pub future: F,
}

impl<F: Future<Output = ()> + 'static> RawTask<F> {
    /// Allocate a new task on the heap and return a pointer to its header.
    ///
    /// The returned `NonNull<TaskHeader>` owns the allocation. The caller
    /// must eventually call `vtable.drop` to deallocate.
    pub fn allocate(future: F, priority: u8, waker: Waker) -> NonNull<TaskHeader> {
        let task = Box::new(RawTask {
            header: TaskHeader {
                state: TaskState::Ready,
                priority,
                vtable: &TaskVTable {
                    poll: Self::poll_impl,
                    drop: Self::drop_impl,
                },
                waker,
            },
            future,
        });
        // SAFETY: Box::into_raw returns a valid, non-null pointer.
        // #[repr(C)] guarantees header is at offset 0, so the cast is safe.
        unsafe { NonNull::new_unchecked(Box::into_raw(task) as *mut TaskHeader) }
    }

    /// Poll the inline future.
    ///
    /// # Safety
    /// `ptr` must point to a valid `RawTask<F>` allocation.
    unsafe fn poll_impl(ptr: NonNull<TaskHeader>, cx: &mut Context<'_>) -> Poll<()> {
        let task = ptr.as_ptr() as *mut RawTask<F>;
        // SAFETY: The RawTask is heap-allocated via Box::into_raw and the pointer
        // in the slab never changes, so the future is never moved after creation.
        let future = Pin::new_unchecked(&mut (*task).future);
        future.poll(cx)
    }

    /// Drop the entire `RawTask<F>` allocation.
    ///
    /// # Safety
    /// `ptr` must point to a valid `RawTask<F>` allocation. Must not be called twice.
    unsafe fn drop_impl(ptr: NonNull<TaskHeader>) {
        let task = ptr.as_ptr() as *mut RawTask<F>;
        drop(Box::from_raw(task));
    }
}
