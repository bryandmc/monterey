//! hello_nvme — Open an NVMe device, read an LBA, write it back, flush.
//!
//! Usage:
//!   cargo run --example hello_nvme -- /dev/ng0n1
//!
//! Requirements:
//!   - Linux 6.7+ with io_uring NVMe passthrough support
//!   - An NVMe character device at /dev/ngXnY
//!   - Read/write access to the device

use std::path::Path;
use std::sync::Arc;

use monterey::{
    Runtime, RuntimeConfig,
    NvmeDevice, NvmeError,
    nvme_read, nvme_write, nvme_flush,
    OwnedBuf,
    spawn,
};

fn main() -> std::io::Result<()> {
    let dev_path = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "/dev/ng0n1".to_string());

    println!("monterey hello_nvme: opening {dev_path}");

    let dev_path = Arc::new(dev_path);
    let config = RuntimeConfig {
        core_count: 1,
        init_fn: Some(Arc::new({
            let dev_path = Arc::clone(&dev_path);
            move || {
                let dev_path = (*dev_path).clone();
                spawn(async move {
                    nvme_workload(dev_path).await;
                    std::process::exit(0);
                });
            }
        })),
        ..RuntimeConfig::default()
    };

    let (_handle, join) = Runtime::start(config)?;
    join.join()
}

/// The actual NVMe workload — runs on a monterey core thread.
async fn nvme_workload(dev_path: String) {
    let path = Path::new(&dev_path);

    // Open the device and discover its parameters.
    let dev = match NvmeDevice::open(path).await {
        Ok(d) => d,
        Err(e) => {
            eprintln!("Failed to open {dev_path}: {e:?}");
            return;
        }
    };

    let params = dev.params();
    println!(
        "Opened {} — LBA size: {} B, namespace size: {} blocks, MDTS: {} B",
        dev_path, params.lba_size, params.ns_size, params.mdts
    );

    // ── Read LBA 0 ────────────────────────────────────────────────────────────

    println!("Reading LBA 0...");
    let buf = match nvme_read(&dev, 0, 1).await {
        Ok(b) => b,
        Err(NvmeError::KernelError(e)) => {
            eprintln!("Read failed: {e}");
            return;
        }
        Err(e) => {
            eprintln!("Read failed: {e:?}");
            return;
        }
    };

    let data = buf.as_slice();
    println!(
        "LBA 0 first 16 bytes: {:02x?}",
        &data[..data.len().min(16)]
    );

    // ── Write LBA 0 back unchanged ────────────────────────────────────────────

    println!("Writing LBA 0 back...");
    // OwnedBuf::from_slice copies the data into a heap buffer suitable for
    // passing to the NVMe driver.
    let write_buf = OwnedBuf::from_slice(data);
    match nvme_write(&dev, 0, &write_buf).await {
        Ok(()) => println!("Write succeeded."),
        Err(e) => {
            eprintln!("Write failed: {e:?}");
            return;
        }
    }

    // ── Flush volatile write cache ────────────────────────────────────────────

    if params.vwc_enabled {
        println!("Flushing volatile write cache...");
        match nvme_flush(&dev).await {
            Ok(()) => println!("Flush succeeded."),
            Err(e) => eprintln!("Flush failed: {e:?}"),
        }
    }

    println!("Done.");
}
