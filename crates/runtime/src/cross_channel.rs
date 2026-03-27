//! Cross-core channels using `IORING_OP_MSG_RING`.
//!
//! Zero-atomics-on-send channels for passing `T: Send + 'static` between
//! monterey cores. The sender pushes a fire-and-forget MSG_RING SQE;
//! the kernel delivers a CQE to the target core's ring; the receiver
//! wakes and pops from its inbox.
//!
//! Two variants:
//! - **SPSC** (`cross_channel`): single sender, single receiver. No atomics.
//! - **MPSC** (`cross_channel_mpsc`): multiple cloneable senders. Uses
//!   `Arc<AtomicU32>` for sender count (only touched on clone/drop, never on send).

use std::cell::{Cell, UnsafeCell};
use std::collections::VecDeque;
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use monterey_reactor::{with_reactor_mut, RING_FD_TABLE};

use crate::MsgType;

// ── Inbox ────────────────────────────────────────────────────────────────────

/// Per-channel inbox living on the receiver's core. Single-threaded.
struct Inbox<T> {
    queue: UnsafeCell<VecDeque<T>>,
    waker: Cell<Option<Waker>>,
    /// All senders dropped — no more values will arrive.
    closed: Cell<bool>,
    /// Receiver still exists. Checked by push_fn on CQE dispatch.
    alive: Cell<bool>,
}

impl<T> Inbox<T> {
    fn new() -> Self {
        Self {
            queue: UnsafeCell::new(VecDeque::new()),
            waker: Cell::new(None),
            closed: Cell::new(false),
            alive: Cell::new(true),
        }
    }

    /// Push a value and wake the receiver. Called from CQE dispatch (single-threaded).
    ///
    /// # Safety
    /// Must be called on the receiver's core thread.
    unsafe fn push(&self, value: T) {
        (*self.queue.get()).push_back(value);
        if let Some(w) = self.waker.take() {
            w.wake();
        }
    }

    /// Pop a value from the front.
    ///
    /// # Safety
    /// Must be called on the receiver's core thread.
    unsafe fn pop(&self) -> Option<T> {
        (*self.queue.get()).pop_front()
    }

    /// Mark as closed and wake the receiver.
    fn close(&self) {
        self.closed.set(true);
        if let Some(w) = self.waker.take() {
            w.wake();
        }
    }
}

// Re-use wire-format types from the executor crate (where dispatch happens).
use monterey_executor::cross_core::{ChannelEnvelope, CloseEnvelope};

/// Monomorphized push function for `Inbox<T>`.
unsafe fn push_to_inbox<T: Send + 'static>(inbox: *const (), data: *mut u8) {
    let inbox = &*(inbox as *const Inbox<T>);
    if inbox.alive.get() {
        let value = *Box::from_raw(data as *mut T);
        inbox.push(value);
    } else {
        // Receiver dropped — free the data.
        let _ = Box::from_raw(data as *mut T);
    }
}

/// Monomorphized drop function for `T`.
unsafe fn drop_data<T>(data: *mut u8) {
    let _ = Box::from_raw(data as *mut T);
}


unsafe fn close_inbox<T: Send + 'static>(inbox: *const ()) {
    let inbox = &*(inbox as *const Inbox<T>);
    inbox.close();
}

unsafe fn drop_rc_inbox<T: Send + 'static>(rc_ptr: *const ()) {
    let _ = Rc::from_raw(rc_ptr as *const Inbox<T>);
}

// ── SPSC ─────────────────────────────────────────────────────────────────────

/// Create a SPSC cross-core channel. No atomics anywhere.
///
/// The receiver must be created on the core that will consume values.
/// The sender can be moved to any other core via `spawn_on` or similar.
///
/// `receiver_core` is the core ID where the receiver will live.
pub fn cross_channel<T: Send + 'static>(receiver_core: usize) -> (CrossSender<T>, CrossReceiver<T>) {
    let inbox = Rc::new(Inbox::<T>::new());

    // Clone Rc for the sender — sender holds it as a raw pointer to prevent
    // the inbox from being freed while the sender is alive.
    let sender_rc = Rc::into_raw(inbox.clone());
    let inbox_ptr = Rc::as_ptr(&inbox) as *const ();

    let sender = CrossSender {
        target_core: receiver_core,
        inbox: inbox_ptr,
        sender_rc: sender_rc as *const (),
        _marker: PhantomData,
    };

    let receiver = CrossReceiver { inbox };

    (sender, receiver)
}

/// Sender half of a SPSC cross-core channel.
///
/// `Send` — can be moved to any core. `!Clone` — single sender only.
pub struct CrossSender<T: Send + 'static> {
    target_core: usize,
    inbox: *const (),
    /// Raw Rc pointer (keeps inbox alive). Dropped via MSG_RING on sender drop.
    sender_rc: *const (),
    _marker: PhantomData<fn(T)>,
}

// SAFETY: CrossSender only contains raw pointers to Send data and a core ID.
// The inbox pointer is used to construct envelopes that are dispatched on the
// receiver's core. The Rc refcount is managed via MSG_RING close messages.
unsafe impl<T: Send + 'static> Send for CrossSender<T> {}

impl<T: Send + 'static> CrossSender<T> {
    /// Send a value to the receiver core. Fire-and-forget — never blocks.
    ///
    /// The value is heap-allocated and transmitted via MSG_RING.
    pub fn send(&self, value: T) {
        let data = Box::into_raw(Box::new(value)) as *mut u8;
        let envelope = Box::into_raw(Box::new(ChannelEnvelope {
            inbox: self.inbox,
            data,
            push_fn: push_to_inbox::<T>,
            drop_fn: drop_data::<T>,
        }));

        with_reactor_mut(|reactor| {
            RING_FD_TABLE.with(|t| {
                let table_guard = t.borrow();
                let table = table_guard.as_ref().expect("cross_channel: ring fd table not set");
                let target_fd = table.get(self.target_core);
                reactor.send_msg(target_fd, MsgType::ChannelMessage as u32, envelope as u64);
            });
        });
    }
}

impl<T: Send + 'static> Drop for CrossSender<T> {
    fn drop(&mut self) {
        // Send close notification to receiver's core via MSG_RING.
        // This is a fire-and-forget message that sets closed=true on the inbox
        // and drops the sender's Rc clone.
        let close = Box::into_raw(Box::new(CloseEnvelope {
            inbox: self.inbox,
            close_fn: close_inbox::<T>,
            rc_ptr: self.sender_rc,
            rc_drop_fn: drop_rc_inbox::<T>,
        }));

        // Try to send — if we're not on a monterey core (e.g., during
        // process shutdown), skip the close message. The inbox will be
        // cleaned up when the receiver drops.
        let _ = monterey_reactor::try_with_reactor_mut(|reactor| {
            RING_FD_TABLE.with(|t| {
                let table_guard = t.borrow();
                if let Some(table) = table_guard.as_ref() {
                    let target_fd = table.get(self.target_core);
                    reactor.send_msg(target_fd, MsgType::ChannelClose as u32, close as u64);
                } else {
                    // Not on a monterey core — free the Rc locally.
                    unsafe {
                        let _ = Rc::from_raw(self.sender_rc as *const Inbox<T>);
                        let _ = Box::from_raw(close);
                    }
                }
            });
        });
    }
}

/// Receiver half of a cross-core channel (SPSC or MPSC).
///
/// `!Send` — must stay on its originating core.
pub struct CrossReceiver<T: Send + 'static> {
    inbox: Rc<Inbox<T>>,
}

impl<T: Send + 'static> CrossReceiver<T> {
    /// Receive a value, suspending if the channel is empty.
    ///
    /// Returns `None` when all senders have been dropped and the inbox is drained.
    pub fn recv(&self) -> RecvFuture<'_, T> {
        RecvFuture { receiver: self }
    }

    /// Try to receive without blocking.
    pub fn try_recv(&self) -> Result<T, TryRecvError> {
        // SAFETY: single-threaded, we're on the receiver's core.
        unsafe {
            if let Some(value) = self.inbox.pop() {
                Ok(value)
            } else if self.inbox.closed.get() {
                Err(TryRecvError::Closed)
            } else {
                Err(TryRecvError::Empty)
            }
        }
    }
}

impl<T: Send + 'static> Drop for CrossReceiver<T> {
    fn drop(&mut self) {
        self.inbox.alive.set(false);
        // Drain any remaining values.
        unsafe {
            while self.inbox.pop().is_some() {}
        }
    }
}

/// Future returned by [`CrossReceiver::recv`].
pub struct RecvFuture<'a, T: Send + 'static> {
    receiver: &'a CrossReceiver<T>,
}

impl<T: Send + 'static> Future for RecvFuture<'_, T> {
    type Output = Option<T>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        let inbox = &self.receiver.inbox;
        // SAFETY: single-threaded on receiver's core.
        unsafe {
            if let Some(value) = inbox.pop() {
                return Poll::Ready(Some(value));
            }
        }
        if inbox.closed.get() {
            // Drain any values that arrived between pop and closed check.
            unsafe {
                if let Some(value) = inbox.pop() {
                    return Poll::Ready(Some(value));
                }
            }
            return Poll::Ready(None);
        }
        inbox.waker.set(Some(cx.waker().clone()));
        Poll::Pending
    }
}

/// Error returned by [`CrossReceiver::try_recv`].
#[derive(Debug, PartialEq, Eq)]
pub enum TryRecvError {
    /// No values available, but senders are still alive.
    Empty,
    /// All senders dropped and inbox drained.
    Closed,
}

// ── MPSC ─────────────────────────────────────────────────────────────────────

/// Create an MPSC cross-core channel.
///
/// The sender is cloneable. Uses `Arc<AtomicU32>` for sender count tracking
/// (only touched on clone/drop, never on the send path).
pub fn cross_channel_mpsc<T: Send + 'static>(
    receiver_core: usize,
) -> (CrossMpscSender<T>, CrossReceiver<T>) {
    let inbox = Rc::new(Inbox::<T>::new());

    let sender_rc = Rc::into_raw(inbox.clone());
    let inbox_ptr = Rc::as_ptr(&inbox) as *const ();

    let sender = CrossMpscSender {
        target_core: receiver_core,
        inbox: inbox_ptr,
        sender_rc: sender_rc as *const (),
        sender_count: Arc::new(AtomicU32::new(1)),
        _marker: PhantomData,
    };

    let receiver = CrossReceiver { inbox };

    (sender, receiver)
}

/// Sender half of an MPSC cross-core channel.
///
/// `Send + Clone`. Uses `Arc<AtomicU32>` for sender count (only on clone/drop).
pub struct CrossMpscSender<T: Send + 'static> {
    target_core: usize,
    inbox: *const (),
    sender_rc: *const (),
    sender_count: Arc<AtomicU32>,
    _marker: PhantomData<fn(T)>,
}

unsafe impl<T: Send + 'static> Send for CrossMpscSender<T> {}

impl<T: Send + 'static> Clone for CrossMpscSender<T> {
    fn clone(&self) -> Self {
        self.sender_count.fetch_add(1, Ordering::Relaxed);
        Self {
            target_core: self.target_core,
            inbox: self.inbox,
            sender_rc: self.sender_rc,
            sender_count: self.sender_count.clone(),
            _marker: PhantomData,
        }
    }
}

impl<T: Send + 'static> CrossMpscSender<T> {
    /// Send a value to the receiver core. Fire-and-forget — never blocks.
    pub fn send(&self, value: T) {
        let data = Box::into_raw(Box::new(value)) as *mut u8;
        let envelope = Box::into_raw(Box::new(ChannelEnvelope {
            inbox: self.inbox,
            data,
            push_fn: push_to_inbox::<T>,
            drop_fn: drop_data::<T>,
        }));

        with_reactor_mut(|reactor| {
            RING_FD_TABLE.with(|t| {
                let table_guard = t.borrow();
                let table = table_guard
                    .as_ref()
                    .expect("cross_channel_mpsc: ring fd table not set");
                let target_fd = table.get(self.target_core);
                reactor.send_msg(target_fd, MsgType::ChannelMessage as u32, envelope as u64);
            });
        });
    }
}

impl<T: Send + 'static> Drop for CrossMpscSender<T> {
    fn drop(&mut self) {
        let prev = self.sender_count.fetch_sub(1, Ordering::AcqRel);
        if prev == 1 {
            // Last sender — send close notification.
            let close = Box::into_raw(Box::new(CloseEnvelope {
                inbox: self.inbox,
                close_fn: close_inbox::<T>,
                rc_ptr: self.sender_rc,
                rc_drop_fn: drop_rc_inbox::<T>,
            }));

            let _ = monterey_reactor::try_with_reactor_mut(|reactor| {
                RING_FD_TABLE.with(|t| {
                    let table_guard = t.borrow();
                    if let Some(table) = table_guard.as_ref() {
                        let target_fd = table.get(self.target_core);
                        reactor.send_msg(
                            target_fd,
                            MsgType::ChannelClose as u32,
                            close as u64,
                        );
                    } else {
                        unsafe {
                            let _ = Rc::from_raw(self.sender_rc as *const Inbox<T>);
                            let _ = Box::from_raw(close);
                        }
                    }
                });
            });
        }
    }
}
