//! ARP cache and resolution.
//!
//! Maintains an IP → MAC mapping with 5-minute expiry and supports async
//! resolution via oneshot channels for in-flight ARP requests.

use std::collections::HashMap;
use std::net::Ipv4Addr;
use std::time::{Duration, Instant};

use monterey_channel::{oneshot, OneshotSender};

use crate::header::MacAddr;

const ARP_ENTRY_TTL: Duration = Duration::from_secs(300); // 5 minutes
const ARP_MAX_RETRIES: u32 = 3;
const ARP_RETRY_INTERVAL: Duration = Duration::from_secs(1);

struct ArpEntry {
    mac: MacAddr,
    expires: Instant,
}

struct PendingArp {
    waiters: Vec<OneshotSender<MacAddr>>,
    retries: u32,
    last_request: Instant,
}

/// ARP cache with async resolution support.
pub struct ArpCache {
    entries: HashMap<Ipv4Addr, ArpEntry>,
    pending: HashMap<Ipv4Addr, PendingArp>,
}

impl ArpCache {
    pub fn new() -> Self {
        Self {
            entries: HashMap::new(),
            pending: HashMap::new(),
        }
    }

    /// Look up a cached MAC for the given IP. Returns `None` if not cached or expired.
    pub fn lookup(&mut self, ip: Ipv4Addr) -> Option<MacAddr> {
        if let Some(entry) = self.entries.get(&ip) {
            if Instant::now() < entry.expires {
                return Some(entry.mac);
            }
            // Expired — remove it.
            self.entries.remove(&ip);
        }
        None
    }

    /// Insert or update a cache entry. Wakes all pending waiters for this IP.
    pub fn insert(&mut self, ip: Ipv4Addr, mac: MacAddr) {
        self.entries.insert(
            ip,
            ArpEntry {
                mac,
                expires: Instant::now() + ARP_ENTRY_TTL,
            },
        );

        // Wake pending waiters.
        if let Some(pending) = self.pending.remove(&ip) {
            for sender in pending.waiters {
                let _ = sender.send(mac);
            }
        }
    }

    /// Register a waiter for ARP resolution of `ip`.
    ///
    /// Returns `(receiver, needs_request)`:
    /// - `receiver` will resolve when the MAC is learned.
    /// - `needs_request` is `true` if the caller should send an ARP request
    ///   (i.e., this is the first waiter for this IP).
    pub fn wait_for(&mut self, ip: Ipv4Addr) -> (monterey_channel::OneshotReceiver<MacAddr>, bool) {
        let (tx, rx) = oneshot();
        let needs_request = !self.pending.contains_key(&ip);
        let entry = self.pending.entry(ip).or_insert_with(|| PendingArp {
            waiters: Vec::new(),
            retries: 0,
            last_request: Instant::now(),
        });
        entry.waiters.push(tx);
        (rx, needs_request)
    }

    /// Check for IPs that need ARP re-requests due to timeout.
    ///
    /// Returns IPs that should be re-requested. Drops waiters that have
    /// exceeded the retry limit.
    pub fn check_retries(&mut self) -> Vec<Ipv4Addr> {
        let now = Instant::now();
        let mut retry_ips = Vec::new();
        let mut expired_ips = Vec::new();

        for (ip, pending) in &mut self.pending {
            if now.duration_since(pending.last_request) >= ARP_RETRY_INTERVAL {
                if pending.retries < ARP_MAX_RETRIES {
                    pending.retries += 1;
                    pending.last_request = now;
                    retry_ips.push(*ip);
                } else {
                    expired_ips.push(*ip);
                }
            }
        }

        // Drop expired waiters (senders dropped → receivers get RecvError).
        for ip in expired_ips {
            self.pending.remove(&ip);
        }

        retry_ips
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lookup_miss() {
        let mut cache = ArpCache::new();
        assert!(cache.lookup(Ipv4Addr::new(10, 0, 0, 1)).is_none());
    }

    #[test]
    fn insert_and_lookup() {
        let mut cache = ArpCache::new();
        let mac = MacAddr([0xAA, 0xBB, 0xCC, 0xDD, 0xEE, 0xFF]);
        cache.insert(Ipv4Addr::new(10, 0, 0, 1), mac);
        assert_eq!(cache.lookup(Ipv4Addr::new(10, 0, 0, 1)), Some(mac));
    }

    #[test]
    fn wait_for_first_returns_needs_request() {
        let mut cache = ArpCache::new();
        let (_rx, needs) = cache.wait_for(Ipv4Addr::new(10, 0, 0, 1));
        assert!(needs);
        // Second waiter for same IP should not need request.
        let (_rx2, needs2) = cache.wait_for(Ipv4Addr::new(10, 0, 0, 1));
        assert!(!needs2);
    }
}
