# Detailed Specification: EPaxos Protocol & Monterey Task Mapping

## 1. Request / Response Definitions
All messages are designed for **Fixed Buffer** serialization to ensure zero-copy I/O.

### A. PreAccept (The Fast Path Attempt)
*   **Request:** `PreAccept(InstID, Cmd, Seq, Deps)`
    *   `InstID`: (NodeID, LocalSequence)
    *   `Deps`: List of `InstID` of conflicting commands already seen by the leader.
*   **Response:** `PreAcceptOK(InstID, UpdatedSeq, UpdatedDeps)`
    *   Replica updates `Seq` and `Deps` based on its local history and replies.
*   **Fast Path Logic:** If the leader receives $F$ (Fast Quorum) responses where `UpdatedSeq` and `UpdatedDeps` are **identical** to the proposal, it skips to **Commit**.

### B. Accept (The Slow Path Fallback)
*   **Request:** `Accept(InstID, Cmd, Seq, Deps)`
    *   Sent if the Fast Path fails (divergent dependencies). The leader takes the **Union** of all received `Deps` and the **Maximum** `Seq`.
*   **Response:** `AcceptOK(InstID)`
*   **Quorum:** Standard Majority ($N/2 + 1$).

### C. Commit
*   **Request:** `Commit(InstID, Cmd, Seq, Deps)`
    *   Asynchronous broadcast. Replicas mark the command as `Committed` and trigger the execution algorithm.

---

## 2. Monterey Task Architecture
The consensus node is implemented as a set of non-blocking tasks scheduled by the `monterey-reactor`.

### Task 1: IngressTask (Priority 4)
*   **Action:** Polls `io_uring` RX ring for client and peer packets.
*   **Yielding:** Returns control to the reactor after processing one batch (e.g., 16 packets) to prevent CPU hogging.

### Task 2: PersistenceTask (Priority 2)
*   **Action:** Submits `URING_CMD` to log a `PreAccepted` or `Accepted` state to NVMe.
*   **Wait:** The task "Yields" its future. The reactor only wakes it when the NVMe controller completes the DMA write. Only then is the network response sent.

### Task 3: ExecutionTask (Priority 1/3)
*   **Action:** Triggered when a command is `Committed`. It must find the topological order of the DAG.
*   **Priority Shift:** If many commands are waiting to execute, this task moves to Priority 1 to clear the queue.

---

## 3. Solving the Tough Aspects

### A. Cycle Detection (Tarjan's SCC)
In EPaxos, dependencies can form cycles (A -> B, B -> A). We cannot execute either until we find the **Strongly Connected Components (SCC)**.
*   **Implementation:** We use an incremental Tarjan's algorithm. 
*   **The Yielding Sort:** Since walking the graph can be $O(V+E)$, the task checks its execution time every 100 nodes. If it exceeds 5µs, it saves its recursion stack and yields to the Monterey reactor to allow I/O to proceed.

### B. Dependency Unification (The "Union" Problem)
When the slow path is triggered, the leader must merge dependency lists from different nodes.
*   **Data Structure:** We use a **Conflict Radix Tree**. Each key in the KV store points to the latest $N$ commands that accessed it.
*   **Optimization:** Instead of sending full lists, we send a **Bitset Bloom Filter** of recent IDs to quickly identify missing dependencies between replicas.

### C. Linearizable Reads
To replace `etcd`, we need linearizable reads.
*   **The Strategy:** Every read is treated as a "No-Op Write" in the EPaxos graph. 
*   **Fast Read:** If a node holds a "Leader Lease" for a specific key range (which it can acquire by being the most frequent proposer), it can serve the read locally without a network RTT, provided the lease is valid.

### D. Recovery (The Explicit Prepare)
If a command leader fails mid-proposal:
1.  A new node picks up the `InstID`.
2.  It sends `Prepare(InstID)` to all nodes.
3.  It reconstructs the state:
    *   If any node saw `Committed` -> Finalize `Commit`.
    *   If $N/2$ saw `Accepted` -> Finalize `Accept`.
    *   Otherwise -> Finalize `PreAccept` or `No-Op`.

---

## 4. Physical Storage Layout
Using Monterey's raw LBA management:
*   **LBA 0:** Superblock (Snapshot pointers, Membership).
*   **LBA 1-1000:** Circular WAL for the Dependency Graph.
*   **LBA 1001+:** Sharded Snapshot Data.

Each log entry is exactly **512 bytes (one LBA)**. This ensures that a single `io_uring` write is atomic at the hardware level, preventing torn writes without needing a complex filesystem journal.

---

## 5. Conclusion
This mapping ensures that the CPU-intensive parts of consensus (graph sorting) never block the latency-critical parts (I/O and logging). By using Monterey's priority system, we maintain a sub-100µs "Fast Path" even while background recovery or snapshots are occurring.
