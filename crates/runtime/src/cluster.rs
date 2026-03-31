//! Cluster API — the primary entrypoint for monterey applications.
//!
//! A `Cluster` provides two modes:
//!
//! **Homogeneous** — all cores run the same init function:
//! ```no_run
//! monterey::Cluster::builder()
//!     .cores(1)
//!     .init(|| {
//!         monterey::spawn(async { /* server work */ });
//!     })
//!     .run()
//!     .unwrap();
//! ```
//!
//! **Role-based** — named groups of cores with per-role init functions:
//! ```no_run
//! monterey::Cluster::builder()
//!     .role("acceptor", 1, |_ctx| {
//!         monterey::spawn(async move {
//!             // let listener = monterey::tcp_listen(addr, 128).await.unwrap();
//!         });
//!     })
//!     .role("worker", 3, |_ctx| {
//!         // Tasks arrive via spawn_on() from the acceptor.
//!     })
//!     .run()
//!     .unwrap();
//! ```
//!
//! `ClusterHandle` provides role-based queries and graceful shutdown
//! that works from any thread (including the main thread).

use std::collections::HashMap;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

/// Global core allocator. Each Cluster claims a contiguous range of
/// physical cores by atomically incrementing this counter. Prevents
/// multiple Clusters in the same process from pinning to the same cores.
static NEXT_PHYSICAL_CORE: AtomicUsize = AtomicUsize::new(0);

/// Reset the global core allocator. Call between test cases that
/// create/destroy multiple clusters.
pub fn reset_core_allocator() {
    NEXT_PHYSICAL_CORE.store(0, Ordering::SeqCst);
}

use crate::{BufferConfig, RingConfig, RuntimeJoinHandle};
use monterey_executor::{CoreConfig, QueueScheduler};

// ── RoleContext ───────────────────────────────────────────────────────────────

/// Passed to each role's init function. Provides metadata about the core's
/// position within the cluster.
#[derive(Clone, Debug)]
pub struct RoleContext {
    /// This core's global core_id within the runtime.
    pub core_id: usize,
    /// This core's index within its role (0..role.core_count).
    pub role_index: usize,
    /// Total cores assigned to this role.
    pub role_size: usize,
    /// The role name.
    pub role: &'static str,
    /// Total cores in the cluster.
    pub cluster_size: usize,
}

impl RoleContext {
    /// Returns `true` if this core is the first (index 0) within its role.
    pub fn is_leader(&self) -> bool {
        self.role_index == 0
    }

    /// Returns the core IDs of all cores in this role.
    pub fn peer_core_ids(&self) -> Vec<usize> {
        let base = self.core_id - self.role_index;
        (base..base + self.role_size).collect()
    }
}

// ── RoleConfig ───────────────────────────────────────────────────────────────

/// Configuration for a single role within a cluster.
pub struct RoleConfig {
    /// Role name (must be unique within the cluster).
    pub name: &'static str,
    /// Number of cores to assign to this role.
    pub core_count: usize,
    /// Per-role init function. Called on each core assigned to this role.
    pub init: Arc<dyn Fn(RoleContext) + Send + Sync>,
    /// Per-role buffer config override. If None, uses cluster-level config.
    pub buffers: Option<BufferConfig>,
    /// Per-role ring config override. If None, uses cluster-level config.
    pub ring: Option<RingConfig>,
}

// ── ClusterConfig ────────────────────────────────────────────────────────────

/// Full cluster configuration, built via `Cluster::builder()`.
pub struct ClusterConfig {
    pub roles: Vec<RoleConfig>,
    pub buffers: BufferConfig,
    pub ring: RingConfig,
    pub queues: Vec<crate::QueueConfig>,
    pub blocking_threads: Option<usize>,
    pub core_offset: usize,
}

// ── ClusterHandle ────────────────────────────────────────────────────────────

/// Handle to a running cluster. Provides role-based queries and shutdown.
///
/// `shutdown()` works from any thread — it sets a shared flag and signals
/// each core's eventfd to wake blocked `submit_and_wait` calls.
pub struct ClusterHandle {
    /// Total core count.
    pub core_count: usize,
    /// Role name → (start_core_id, core_count).
    roles: HashMap<&'static str, RoleInfo>,
    /// Shared shutdown flag checked by the event loop on each core.
    shutdown_flag: Arc<AtomicBool>,
    /// Per-runtime shared state (eventfds for shutdown signaling).
    shared: Arc<monterey_executor::RuntimeShared>,
}

#[derive(Clone, Debug)]
struct RoleInfo {
    start: usize,
    count: usize,
}

impl ClusterHandle {
    /// Get the core IDs assigned to a role.
    pub fn cores_for_role(&self, role: &str) -> Vec<usize> {
        match self.roles.get(role) {
            Some(info) => (info.start..info.start + info.count).collect(),
            None => Vec::new(),
        }
    }

    /// Total number of cores in the cluster.
    pub fn core_count(&self) -> usize {
        self.core_count
    }

    /// Initiate graceful shutdown of all cores.
    ///
    /// Safe to call from any thread, including the main thread.
    /// Sets a shared flag and signals each core's eventfd to wake
    /// any blocked `submit_and_wait` call.
    pub fn shutdown(&self) {
        self.shutdown_flag.store(true, Ordering::Release);

        // Signal each core's eventfd to unblock submit_and_wait.
        for i in 0..self.core_count {
            self.shared.signal_eventfd(i);
        }
    }
}

// ── Cluster builder ──────────────────────────────────────────────────────────

/// Builder for constructing a `Cluster`.
///
/// Supports two modes:
/// - **Homogeneous**: `.cores(n).init(f)` — all cores run the same function.
/// - **Role-based**: `.role(name, count, f)` — named groups with per-role init.
///
/// Mixing `.cores()`/`.init()` with `.role()` panics at build time.
pub struct ClusterBuilder {
    roles: Vec<RoleConfig>,
    buffers: BufferConfig,
    ring: RingConfig,
    queues: Vec<crate::QueueConfig>,
    blocking_threads: Option<usize>,
    /// Offset added to physical core IDs for pinning.
    /// Allows multiple Clusters to use non-overlapping physical cores.
    core_offset: usize,
    // Homogeneous mode fields.
    homogeneous_cores: Option<usize>,
    homogeneous_init: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl ClusterBuilder {
    // ── Homogeneous mode ─────────────────────────────────────────────────

    /// Set the number of cores (homogeneous mode).
    ///
    /// All cores will run the function provided via `.init()`.
    pub fn cores(mut self, n: usize) -> Self {
        self.homogeneous_cores = Some(n);
        self
    }

    /// Set the init function for all cores (homogeneous mode).
    ///
    /// Called once per core after the reactor, buffers, and executor are ready.
    /// Use [`spawn`](crate::spawn) inside to queue initial async tasks.
    pub fn init(mut self, f: impl Fn() + Send + Sync + 'static) -> Self {
        self.homogeneous_init = Some(Arc::new(f));
        self
    }

    // ── Role-based mode ──────────────────────────────────────────────────

    /// Add a role with a name, core count, and init function.
    pub fn role(
        mut self,
        name: &'static str,
        core_count: usize,
        init: impl Fn(RoleContext) + Send + Sync + 'static,
    ) -> Self {
        self.roles.push(RoleConfig {
            name,
            core_count,
            init: Arc::new(init),
            buffers: None,
            ring: None,
        });
        self
    }

    /// Add a role with custom buffer/ring configuration.
    pub fn role_with_config(
        mut self,
        name: &'static str,
        core_count: usize,
        init: impl Fn(RoleContext) + Send + Sync + 'static,
        buffers: Option<BufferConfig>,
        ring: Option<RingConfig>,
    ) -> Self {
        self.roles.push(RoleConfig {
            name,
            core_count,
            init: Arc::new(init),
            buffers,
            ring,
        });
        self
    }

    // ── Common configuration ─────────────────────────────────────────────

    /// Set cluster-level buffer configuration (default for roles without overrides).
    pub fn buffers(mut self, buffers: BufferConfig) -> Self {
        self.buffers = buffers;
        self
    }

    /// Set cluster-level ring configuration (default for roles without overrides).
    pub fn ring(mut self, ring: RingConfig) -> Self {
        self.ring = ring;
        self
    }

    /// Set queue configurations to pre-create on each core.
    pub fn queues(mut self, queues: Vec<crate::QueueConfig>) -> Self {
        self.queues = queues;
        self
    }

    /// Set the number of threads in the blocking pool for `spawn_blocking`.
    ///
    /// When set, a pool of `n` threads is pre-spawned. `spawn_blocking` calls
    /// dispatch work via a bounded channel (non-blocking `try_send`), so
    /// monterey core threads are never stalled. If the queue is full, work
    /// overflows to a fresh OS thread.
    ///
    /// By default (when not set), each `spawn_blocking` call spawns a fresh
    /// OS thread, which is correct for workloads with infrequent blocking.
    pub fn blocking_threads(mut self, n: usize) -> Self {
        self.blocking_threads = Some(n);
        self
    }

    /// Offset physical core IDs by this amount.
    ///
    /// When running multiple Clusters in the same process (e.g., tests),
    /// use different offsets to avoid pinning to the same physical cores.
    pub fn core_offset(mut self, offset: usize) -> Self {
        self.core_offset = offset;
        self
    }

    // ── Terminal methods ─────────────────────────────────────────────────

    /// Build the cluster configuration.
    ///
    /// # Panics
    /// Panics if both homogeneous (`.cores()`/`.init()`) and role-based
    /// (`.role()`) modes are used, or if neither mode is configured.
    pub fn build(self) -> Cluster {
        let has_roles = !self.roles.is_empty();
        let has_homogeneous = self.homogeneous_cores.is_some() || self.homogeneous_init.is_some();

        assert!(
            !(has_roles && has_homogeneous),
            "cannot mix .cores()/.init() with .role() — use one mode or the other"
        );

        let roles = if has_roles {
            self.roles
        } else if has_homogeneous {
            let cores = self.homogeneous_cores.unwrap_or_else(|| {
                std::thread::available_parallelism()
                    .map(|n| n.get())
                    .unwrap_or(1)
            });
            let init = self
                .homogeneous_init
                .expect(".cores() used without .init()");
            vec![RoleConfig {
                name: "_default",
                core_count: cores,
                init: Arc::new(move |_ctx| init()),
                buffers: None,
                ring: None,
            }]
        } else {
            panic!("cluster has no roles — use .cores().init() or .role()");
        };

        Cluster {
            config: ClusterConfig {
                roles,
                buffers: self.buffers,
                ring: self.ring,
                queues: self.queues,
                blocking_threads: self.blocking_threads,
                core_offset: self.core_offset,
            },
        }
    }

    /// Build, start, and block until all cores exit.
    ///
    /// Shorthand for `self.build().start()?.1.join()`.
    pub fn run(self) -> io::Result<()> {
        let cluster = self.build();
        let (_handle, join) = cluster.start()?;
        join.join()
    }
}

// ── Cluster ──────────────────────────────────────────────────────────────────

/// A higher-level multi-core orchestration layer over `Runtime`.
///
/// Maps named roles to core IDs, creates a composite init function that
/// dispatches to the correct role's init based on `current_core_id()`,
/// and delegates to `Runtime::start()`.
pub struct Cluster {
    config: ClusterConfig,
}

impl Cluster {
    /// Create a new cluster builder.
    pub fn builder() -> ClusterBuilder {
        ClusterBuilder {
            roles: Vec::new(),
            buffers: BufferConfig::default(),
            ring: RingConfig::default(),
            queues: Vec::new(),
            blocking_threads: None,
            core_offset: usize::MAX, // sentinel: auto-allocate from global counter
            homogeneous_cores: None,
            homogeneous_init: None,
        }
    }

    /// Start the cluster.
    ///
    /// Assigns core IDs to roles in order, builds a composite init function,
    /// and delegates to the core runtime.
    pub fn start(mut self) -> io::Result<(ClusterHandle, RuntimeJoinHandle)> {
        let total_cores: usize = self.config.roles.iter().map(|r| r.core_count).sum();
        assert!(total_cores > 0, "cluster must have at least one core");

        // Auto-allocate physical core range if not explicitly set.
        if self.config.core_offset == usize::MAX {
            self.config.core_offset = NEXT_PHYSICAL_CORE.fetch_add(total_cores, Ordering::SeqCst);
        } else {
            // Explicit offset — still advance the counter past our range
            // so subsequent auto-allocating clusters don't overlap.
            let end = self.config.core_offset + total_cores;
            let _ = NEXT_PHYSICAL_CORE.fetch_max(end, Ordering::SeqCst);
        }

        // Initialize blocking thread pool if configured.
        if let Some(n) = self.config.blocking_threads {
            crate::blocking::init_pool(n);
        }

        // Shared shutdown flag — checked by the event loop, set by ClusterHandle::shutdown().
        let shutdown_flag = Arc::new(AtomicBool::new(false));

        // Assign core IDs to roles sequentially.
        let mut role_map: HashMap<&'static str, RoleInfo> = HashMap::new();
        let mut core_offset = 0;

        // Build per-core role context lookup.
        struct CoreRole {
            init: Arc<dyn Fn(RoleContext) + Send + Sync>,
            ctx: RoleContext,
        }

        let mut core_roles: Vec<CoreRole> = Vec::with_capacity(total_cores);

        for role in &self.config.roles {
            role_map.insert(
                role.name,
                RoleInfo {
                    start: core_offset,
                    count: role.core_count,
                },
            );

            for role_index in 0..role.core_count {
                core_roles.push(CoreRole {
                    init: Arc::clone(&role.init),
                    ctx: RoleContext {
                        core_id: core_offset + role_index,
                        role_index,
                        role_size: role.core_count,
                        role: role.name,
                        cluster_size: total_cores,
                    },
                });
            }

            core_offset += role.core_count;
        }

        // Build per-core configs. Each core gets its role's buffer/ring config
        // or falls back to the cluster defaults.
        let shared = Arc::new(monterey_executor::RuntimeShared::new(total_cores, 0));
        let runtime_id = monterey_executor::register_runtime(shared.clone());
        let barrier = Arc::new(std::sync::Barrier::new(total_cores));
        let shutdown_barrier = Arc::new(std::sync::Barrier::new(total_cores));
        let abort = Arc::new(AtomicBool::new(false));

        let queue_configs = Arc::new(self.config.queues);
        let mut threads = Vec::with_capacity(total_cores);

        // Figure out per-core buffer/ring configs from roles.
        let mut per_core_buffers: Vec<BufferConfig> = Vec::with_capacity(total_cores);
        let mut per_core_ring: Vec<RingConfig> = Vec::with_capacity(total_cores);
        for role in &self.config.roles {
            let buf = role
                .buffers
                .clone()
                .unwrap_or_else(|| self.config.buffers.clone());
            let ring = role
                .ring
                .clone()
                .unwrap_or_else(|| self.config.ring.clone());
            for _ in 0..role.core_count {
                per_core_buffers.push(buf.clone());
                per_core_ring.push(ring.clone());
            }
        }

        for core_id in 0..total_cores {
            let thread_shared = Arc::clone(&shared);
            let thread_barrier = Arc::clone(&barrier);
            let thread_abort = Arc::clone(&abort);
            let buffers = per_core_buffers[core_id].clone();
            let ring = per_core_ring[core_id].clone();
            let queue_configs = Arc::clone(&queue_configs);
            let shutdown_flag = Arc::clone(&shutdown_flag);

            // Extract the role's init function and context for this core.
            let core_role = &core_roles[core_id];
            let role_init = Arc::clone(&core_role.init);
            let role_ctx = core_role.ctx.clone();

            let init_fn = Box::new(move || {
                role_init(role_ctx);
            }) as Box<dyn FnOnce() + Send>;

            let core_cfg = CoreConfig {
                core_id,
                physical_core: core_id + self.config.core_offset,
                ring,
                buffers,
                scheduler: {
                    let qc = Arc::clone(&queue_configs);
                    Box::new(move || -> Box<dyn monterey_executor::Scheduler> {
                        if qc.is_empty() {
                            Box::new(QueueScheduler::new())
                        } else {
                            Box::new(QueueScheduler::with_queues(qc.to_vec()))
                        }
                    })
                },
                init_fn: Some(init_fn),
                shutdown_flag: Some(shutdown_flag),
                shutdown_barrier: Some(Arc::clone(&shutdown_barrier)),
                shared: thread_shared,
            };

            match std::thread::Builder::new()
                .name(format!(
                    "monterey-{}-{}",
                    core_roles[core_id].ctx.role, core_roles[core_id].ctx.role_index
                ))
                .spawn(move || {
                    monterey_executor::core_main(core_cfg, thread_barrier, thread_abort);
                }) {
                Ok(thread) => threads.push(thread),
                Err(e) => {
                    abort.store(true, Ordering::Release);
                    for _ in threads.len()..total_cores {
                        barrier.wait();
                    }
                    for t in threads {
                        let _ = t.join();
                    }
                    return Err(e);
                }
            }
        }

        let handle = ClusterHandle {
            core_count: total_cores,
            roles: role_map,
            shutdown_flag,
            shared: shared.clone(),
        };
        let join = RuntimeJoinHandle {
            threads,
            runtime_id,
        };

        Ok((handle, join))
    }
}
