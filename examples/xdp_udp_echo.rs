//! xdp_udp_echo — UDP echo server over AF_XDP.
//!
//! Receives UDP datagrams via the userspace XDP network stack and echoes
//! them back to the sender. Zero-copy on the RX path (payload stays in UMEM).
//!
//! Usage:
//!   sudo cargo run --example xdp_udp_echo -- [interface] [port]
//!   Defaults: interface=xdp0, port=9999
//!
//! Prerequisites:
//!   sudo tools/xdp_setup.sh up
//!
//! Test from peer namespace:
//!   sudo ip netns exec monterey-xdp bash -c 'echo "hello XDP" | nc -u -w1 10.99.0.1 9999'

use std::net::Ipv4Addr;
use std::sync::Arc;

use monterey::{
    spawn, MacAddr, Runtime, RuntimeConfig, XdpConfig, XdpNetConfig, XdpNetStack, XdpPollMode,
};

fn main() -> std::io::Result<()> {
    let interface = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "xdp0".to_string());
    let port: u16 = std::env::args()
        .nth(2)
        .unwrap_or_else(|| "9999".to_string())
        .parse()
        .expect("invalid port");

    println!("xdp_udp_echo: interface={interface} port={port}");

    let config = RuntimeConfig {
        core_count: 1,
        init_fn: Some(Arc::new(move || {
            let iface = interface.clone();
            spawn(echo_server(iface, port));
        })),
        ..RuntimeConfig::default()
    };

    let (_handle, join) = Runtime::start(config)?;
    join.join()
}

async fn echo_server(interface: String, port: u16) {
    let stack = XdpNetStack::new(XdpNetConfig {
        xdp: XdpConfig {
            interface,
            queue_id: 0,
            poll_mode: XdpPollMode::BusyPoll,
            ..XdpConfig::default()
        },
        ip: Ipv4Addr::new(10, 99, 0, 1),
        mac: MacAddr([0xDE, 0xAD, 0xBE, 0xEF, 0x00, 0x01]),
        ..XdpNetConfig::default()
    })
    .await
    .expect("failed to create XDP network stack");

    let mut udp = stack.bind_udp(port).expect("failed to bind UDP port");

    println!("Listening on UDP port {port}...");
    println!("Test: sudo ip netns exec monterey-xdp bash -c 'echo \"hello XDP\" | nc -u -w1 10.99.0.1 {port}'");
    println!();

    let mut count: u64 = 0;
    loop {
        let msg = udp.recv_from().await.expect("recv failed");
        count += 1;
        println!(
            "[{count}] {} bytes from {}:{} ({})",
            msg.payload.len(),
            msg.peer.ip,
            msg.peer.port,
            msg.peer.mac
        );

        // Echo back — use send_to_with_mac for the fast path (MAC already known).
        if let Err(e) = udp.send_to_with_mac(&msg.payload, &msg.peer) {
            eprintln!("send error: {e}");
        }
    }
}
