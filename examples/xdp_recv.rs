//! xdp_recv — AF_XDP packet receiver via io_uring.
//!
//! Exercises the full io_uring XDP path: IORING_OP_SOCKET, setsockopt,
//! IORING_OP_BIND, BPF program load, and packet Rx from the UMEM.
//!
//! Usage:
//!   sudo cargo run --example xdp_recv -- [interface] [queue_id]
//!   Defaults: interface=xdp0, queue_id=0
//!
//! Prerequisites:
//!   sudo tools/xdp_setup.sh up
//!
//! Test with:
//!   sudo ip netns exec monterey-xdp ping -c 5 10.99.0.1

use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;

use monterey::{
    spawn, yield_now, Runtime, RuntimeConfig, XdpConfig, XdpPollMode, XdpRxStream, XdpSocket,
};

fn main() -> std::io::Result<()> {
    let interface = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "xdp0".to_string());
    let queue_id: u32 = std::env::args()
        .nth(2)
        .unwrap_or_else(|| "0".to_string())
        .parse()
        .expect("invalid queue_id");

    println!("xdp_recv: interface={interface} queue_id={queue_id}");

    let config = RuntimeConfig {
        core_count: 1,
        init_fn: Some(Arc::new(move || {
            let iface = interface.clone();
            spawn(recv_loop(iface, queue_id));
        })),
        ..RuntimeConfig::default()
    };

    let (_handle, join) = Runtime::start(config)?;
    join.join()
}

async fn recv_loop(interface: String, queue_id: u32) {
    let xdp_config = XdpConfig {
        interface,
        queue_id,
        poll_mode: XdpPollMode::Interrupt,
        ..XdpConfig::default()
    };

    println!("Opening AF_XDP socket...");
    let socket = match XdpSocket::open(&xdp_config).await {
        Ok(s) => {
            println!("Socket opened successfully (fd={:?})", s.fd());
            s
        }
        Err(e) => {
            eprintln!("XdpSocket::open failed: {e}");
            eprintln!("Make sure you are running as root and the interface exists.");
            eprintln!("  sudo tools/xdp_setup.sh up");
            std::process::exit(1);
        }
    };

    let socket = Rc::new(RefCell::new(socket));
    let mut rx = XdpRxStream::new(socket, XdpPollMode::Interrupt);

    println!("Listening for packets... (Ctrl-C to stop)");
    println!("  Test: sudo ip netns exec monterey-xdp ping -c 5 10.99.0.1");
    println!();

    let mut count: u64 = 0;

    loop {
        match rx.try_recv() {
            Some(frame) => {
                count += 1;
                let data = frame.data();
                let len = frame.len();

                // Print ethernet header (first 14 bytes) as hex.
                let hdr_len = len.min(14);
                let hdr_hex: String = data[..hdr_len]
                    .iter()
                    .map(|b| format!("{b:02x}"))
                    .collect::<Vec<_>>()
                    .join(" ");

                println!("[{count}] {len} bytes | eth: {hdr_hex}");
                // frame dropped here — auto-refills fill ring
            }
            None => {
                yield_now().await;
            }
        }
    }
}
