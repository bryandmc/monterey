## 5. Storage Architecture & Durability
To ensure the "Persist-before-Ack" safety requirement of EPaxos, the node supports three distinct I/O modes, prioritizing direct hardware interaction over kernel caching.

### A. Production Mode 1: Polled Raw Passthrough (Minimum Latency)
*   **Mechanism:** Uses `io_uring` `URING_CMD` to talk directly to the NVMe character device.
*   **Path:** Bypasses the filesystem, page cache, and the Linux block layer.
*   **Performance:** Spin-polls the NVMe completion queue (`IORING_SETUP_IO_POLL`). This is the "Gold Standard" path, achieving sub-100µs stable writes.
*   **Guarantees:** Hard physical durability. Once the poll returns success, the data is on the NAND media.

### B. Production Mode 2: Polled O_DIRECT (Filesystem Compatible)
*   **Mechanism:** Standard files opened with the `O_DIRECT` flag via `io_uring`.
*   **Path:** Bypasses the Page Cache but utilizes the filesystem for block mapping.
*   **Performance:** Utilizes `io_uring` polling to eliminate hardware interrupt latency. 
*   **Guarantees:** Atomic block writes. Prevents the "Crash Gap" inherent in buffered I/O by ensuring the DMA transfer completes to the device before the consensus protocol proceeds.

### C. Test Mode: Buffered I/O
*   **Mechanism:** Standard `write()` calls to the Page Cache.
*   **Usage:** **Strictly for unit testing and local simulations.**
*   **Warning:** This mode provides zero crash-consistency guarantees. If the system fails, recently acknowledged consensus state may be lost, leading to cluster divergence. It is used only to validate protocol logic without requiring specialized hardware.

---

## 6. Zero-Copy DMA & Fixed Buffers
Regardless of the production mode, the node utilizes a "Zero-Copy Pipeline":
1.  **Network RX:** Packets arrive via `io_uring` into a pre-registered Fixed Buffer.
2.  **Protocol Processing:** The state machine validates the `PreAccept` request in-place.
3.  **WAL Logging:** The *same* memory region is submitted as a write request to the NVMe controller (using `IORING_REGISTER_BUFFERS`).
4.  **Result:** Data moves from the NIC to RAM to Disk with **zero CPU-driven memory copies**, preserving L3 cache and minimizing latency jitter.
