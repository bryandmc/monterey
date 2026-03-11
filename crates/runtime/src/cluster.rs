//! Cluster API — multi-core coordination with role-based placement and typed channels.
//!
//! A `Cluster` is a higher-level wrapper around `Runtime` that provides:
//! - **Roles**: Named groups of cores with per-role init functions.
//! - **RoleContext**: Metadata about the core's position within its role.
//! - **ClusterHandle**: Query role→core mappings and initiate shutdown.
//!
//! The Cluster API handles placement and communication only — scheduling
//! (queues, shares, ioprio) is managed at the task level via `TaskQueue`.
//!
//! ```ignore
//! let cluster = Cluster::builder()
//!     .role("acceptor", 1, |ctx| {
//!         spawn(async move {
//!             let listener = tcp_listen(addr, 128).await.unwrap();
//!             // ...
//!         });
//!     })
//!     .role("worker", 3, |_ctx| {
//!         // Tasks arrive via spawn_on() from the acceptor.
//!     })
//!     .build();
//!
//! let (handle, join) = cluster.start()?;
//! ```

use std::collections::HashMap;
use std::io;
use std::sync::Arc;

use crate::{
    BufferConfig, CoreConfig, QueueScheduler, RingConfig, RuntimeJoinHandle,
};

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
}

// ── ClusterHandle ────────────────────────────────────────────────────────────

/// Handle to a running cluster. Provides role-based queries and shutdown.
pub struct ClusterHandle {
    /// Total core count.
    pub core_count: usize,
    /// Role name → (start_core_id, core_count).
    roles: HashMap<&'static str, RoleInfo>,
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
    pub fn shutdown(&self) {
        use monterey_reactor::with_reactor_mut;

        for core_id in 0..self.core_count {
            with_reactor_mut(|reactor| {
                crate::RING_FD_TABLE.with(|t| {
                    let table_guard = t.borrow();
                    let table = table_guard
                        .as_ref()
                        .expect("shutdown: ring fd table not set");
                    let target_fd = table.get(core_id);
                    reactor.send_msg(target_fd, crate::MsgType::Shutdown as u32, 0);
                });
            });
        }
    }
}

// ── Cluster builder ──────────────────────────────────────────────────────────

/// Builder for constructing a `Cluster`.
pub struct ClusterBuilder {
    roles: Vec<RoleConfig>,
    buffers: BufferConfig,
    ring: RingConfig,
    queues: Vec<crate::QueueConfig>,
}

impl ClusterBuilder {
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

    /// Build the cluster configuration.
    pub fn build(self) -> Cluster {
        Cluster {
            config: ClusterConfig {
                roles: self.roles,
                buffers: self.buffers,
                ring: self.ring,
                queues: self.queues,
            },
        }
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
        }
    }

    /// Start the cluster.
    ///
    /// Assigns core IDs to roles in order, builds a composite init function,
    /// and delegates to the core runtime.
    pub fn start(self) -> io::Result<(ClusterHandle, RuntimeJoinHandle)> {
        let total_cores: usize = self.config.roles.iter().map(|r| r.core_count).sum();
        assert!(total_cores > 0, "cluster must have at least one core");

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
        let ring_fd_table = Arc::new(monterey_reactor::RingFdTable::new(total_cores));
        let barrier = Arc::new(std::sync::Barrier::new(total_cores));
        let abort = Arc::new(std::sync::atomic::AtomicBool::new(false));

        monterey_executor::init_external_wake_arrays();

        let queue_configs = Arc::new(self.config.queues);
        let mut threads = Vec::with_capacity(total_cores);

        // Figure out per-core buffer/ring configs from roles.
        let mut per_core_buffers: Vec<BufferConfig> = Vec::with_capacity(total_cores);
        let mut per_core_ring: Vec<RingConfig> = Vec::with_capacity(total_cores);
        for role in &self.config.roles {
            let buf = role.buffers.clone().unwrap_or_else(|| self.config.buffers.clone());
            let ring = role.ring.clone().unwrap_or_else(|| self.config.ring.clone());
            for _ in 0..role.core_count {
                per_core_buffers.push(buf.clone());
                per_core_ring.push(ring.clone());
            }
        }

        for core_id in 0..total_cores {
            let thread_rfd = Arc::clone(&ring_fd_table);
            let thread_barrier = Arc::clone(&barrier);
            let thread_abort = Arc::clone(&abort);
            let buffers = per_core_buffers[core_id].clone();
            let ring = per_core_ring[core_id].clone();
            let queue_configs = Arc::clone(&queue_configs);

            // Extract the role's init function and context for this core.
            let core_role = &core_roles[core_id];
            let role_init = Arc::clone(&core_role.init);
            let role_ctx = core_role.ctx.clone();

            let init_fn = Box::new(move || {
                crate::blocking::spawn_eventfd_reader(core_id);
                role_init(role_ctx);
            }) as Box<dyn FnOnce() + Send>;

            let core_cfg = CoreConfig {
                core_id,
                physical_core: core_id,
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
            };

            match std::thread::Builder::new()
                .name(format!("monterey-{}-{}", core_roles[core_id].ctx.role, core_roles[core_id].ctx.role_index))
                .spawn(move || {
                    monterey_executor::core_main(core_cfg, thread_rfd, thread_barrier, thread_abort);
                }) {
                Ok(thread) => threads.push(thread),
                Err(e) => {
                    abort.store(true, std::sync::atomic::Ordering::Release);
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
        };
        let join = RuntimeJoinHandle { threads };

        Ok((handle, join))
    }
}
