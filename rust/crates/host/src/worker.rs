//! The worker process (`rtdb run` with a `worker` process section): a stateless compaction worker of one pool (SPEC §4.2). Writers send jobs to their pool's workers; a
//! worker reads P2, runs `merge_step`, creates P2 outputs and hands the result back for the writer to accept by
//! appending. Its task role may create and read, never delete (OD-SP14).
//!
//! This module owns the worker's place in the control plane: its member record under `member/<pool>/` with the
//! `worker` role, which writers dispatch jobs over (`databases::MemberWorkers`) and the zone's peers read for its disk
//! cache, refreshed with `expires_at`; and its verified peer listener. The job protocol itself belongs to storage,
//! behind `JobService`. A worker never collects: its role cannot delete, so the domain's nodes collect
//! (`agent::disposal`).

use std::{sync::Arc, time::Duration};

use rtdb_cell::databases::JobService;
use rtdb_cell::membership::agent::{MembershipAgent, MembershipConfig, StatelessDrain};
use rtdb_cell::records::{ControlRecords, MemberRole};
use rtdb_cell::registers::Registers;
use rtdb_identity::NodeIdentity;
use rtdb_store::register::NodeId;
use rtdb_value::error::Result;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

pub struct WorkerSettings {
    pub wall: Arc<dyn rtdb_effects::WallClock>,
    pub identity: NodeIdentity,
    pub registers: Registers,
    pub jobs: Arc<dyn JobService>,
    pub listener: TcpListener,
    pub addr: String,
    pub zone: String,
    pub member_ttl: Duration,
    /// The member record's `cache` and `peer_cache`: the worker's disk-cache lifetime and where it serves that cache
    /// to its zone's peers (`zone_peers`), when it has a disk cache.
    pub cache: Option<String>,
    pub peer_cache: Option<String>,
}

/// Runs a worker until cancelled, delegating membership presence to [`MembershipAgent`] (Pass C §3.3, I05-37).
pub async fn run_worker(settings: WorkerSettings, cancellation: CancellationToken) -> Result<()> {
    let WorkerSettings { wall, identity, registers, jobs, listener, addr, zone, member_ttl, cache, peer_cache } = settings;
    let pool = rtdb_cell::peer::own_pool(&identity.scope())?;
    let node = NodeId::new(identity.node().to_string());
    let agent = Arc::new(MembershipAgent::new(
        wall,
        pool,
        node,
        zone,
        MemberRole::Worker {
            addr,
            peer_cache,
            cache,
            schemas: rtdb_fold_persisted::catalog::roots::host_inventory().advertised(),
            draining: false,
        },
        MembershipConfig::new(member_ttl, Duration::from_secs(5))?,
        ControlRecords::new(Arc::clone(registers.shared().objects().store())),
        Arc::new(StatelessDrain),
    ));
    let (_, served) = tokio::join!(
        agent.run(|| false, cancellation.clone()),
        jobs.serve(listener, identity, cancellation),
    );
    served
}
