//! BusyPoll integration with the reactor event loop.
//!
//! In BusyPoll mode, a closure is registered with `CoreContext` that
//! drains the Rx ring and completion ring every event loop turn.

use std::cell::RefCell;
use std::rc::Rc;
use std::task::Waker;

use crate::socket::XdpSocket;

/// Register a busy-poll callback with the reactor's CoreContext.
///
/// The callback drains the Rx ring (waking the `XdpRxStream` waker if
/// packets are found), drains the completion ring (recycling frames),
/// and refills the fill ring.
pub fn register_busy_poll(socket: Rc<RefCell<XdpSocket>>, rx_waker: Rc<RefCell<Option<Waker>>>) {
    // Scratch buffer hoisted out of the hot loop — grows to max burst size
    // and stays, avoiding per-turn allocation.
    let mut addrs = Vec::new();

    let poll_fn: Box<dyn FnMut() -> bool> = Box::new(move || {
        let mut did_work = false;

        // Drain Rx ring — check if packets are available.
        let rx_count = socket.borrow().rx_ring().available();
        if rx_count > 0 {
            did_work = true;
            // Wake the RxStream so it can drain the ring.
            if let Some(waker) = rx_waker.borrow().as_ref() {
                waker.wake_by_ref();
            }
        }

        // Drain completion ring → recycle frames → refill fill ring.
        {
            addrs.clear();
            let mut sock = socket.borrow_mut();
            let frame_size = sock.umem().frame_size() as u64;
            sock.completion_ring().drain(|addr| {
                addrs.push(addr);
            });
            if !addrs.is_empty() {
                did_work = true;
                for &addr in &addrs {
                    let frame_idx = (addr / frame_size) as u32;
                    sock.umem_mut().release_frame(frame_idx);
                }
                sock.fill_ring().submit_batch(&addrs);
            }
        }

        did_work
    });

    monterey_reactor::register_xdp_poll_fn(poll_fn);
}
