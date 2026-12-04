//! `rtdb worker`: a stateless compaction worker of one pool (SPEC §4.2). Writers send jobs to their pool's workers; a
//! worker reads P2, runs `merge_step`, creates P2 outputs and hands the result back for the writer to accept by
//! appending. Its task role may create and read, never delete (OD-SP14).
//!
//! This module owns the worker's place in the control plane: its member record under `member/<pool>/` with the
//! `worker` role, which writers dispatch jobs over (`databases::MemberWorkers`) and the zone's peers read for its disk
//! cache, refreshed with `expires_at`; and its verified peer listener. The job protocol itself belongs to storage,
//! behind `JobService`. A worker never collects: its role cannot delete, so the domain's nodes collect
//! (`agent::collect`).

use std::time::Duration;

use rtdb_directory::{Domain, MemberRecord, MemberRole, NodeId, Registers, now_ms};
use rtdb_identity::NodeIdentity;
use rtdb_types::Result;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

/// Storage's job service, served on the worker's verified listener.
#[async_trait::async_trait]
pub trait JobService: Send + Sync {
    /// The storage domain the jobs are for.
    fn domain(&self) -> Domain;
    async fn serve(&self, listener: TcpListener, identity: NodeIdentity, cancellation: CancellationToken) -> Result<()>;
}

pub struct WorkerSettings {
    pub identity: NodeIdentity,
    pub registers: Registers,
    pub jobs: std::sync::Arc<dyn JobService>,
    pub listener: TcpListener,
    pub addr: String,
    pub zone: String,
    pub member_ttl: Duration,
    /// The member record's `cache` and `peer_cache`: the worker's disk-cache lifetime and where it serves that cache
    /// to its zone's peers (`zone_peers`), when it has a disk cache.
    pub cache: Option<String>,
    pub peer_cache: Option<String>,
}

/// Runs a worker until cancelled, then withdraws its member record.
pub async fn run_worker(settings: WorkerSettings, cancellation: CancellationToken) -> Result<()> {
    let WorkerSettings { identity, registers, jobs, listener, addr, zone, member_ttl, cache, peer_cache } = settings;
    let pool = crate::peer::own_pool(&identity.scope())?;
    let node = NodeId::new(identity.node().to_string());
    // A worker has no writer key: no head ever names it.
    let record = move |draining| MemberRecord {
        role: MemberRole::Worker,
        zone: zone.clone(), addr: addr.clone(), key_digest: String::new(), peer_cache: peer_cache.clone(), cache: cache.clone(),
        reads_up_to: rtdb_db::FormatFloor::READ.v as u32, draining, utilization: 0.0,
        expires_at: now_ms() + member_ttl.as_millis() as i64,
    };
    let refresh = {
        let (registers, pool, node, cancellation, record) = (registers.clone(), pool.clone(), node.clone(), cancellation.clone(), record.clone());
        async move {
            let every = (member_ttl / 3).max(Duration::from_millis(100));
            loop {
                if let Err(error) = registers.advertise_member(&pool, &node, &record(false)).await {
                    tracing::warn!(code = %error.code, "Could not refresh the worker's member record");
                }
                tokio::select! {
                    _ = cancellation.cancelled() => return,
                    _ = tokio::time::sleep(every) => {}
                }
            }
        }
    };
    let (_, served) = tokio::join!(refresh, jobs.serve(listener, identity.clone(), cancellation.clone()));
    match registers.advertise_member(&pool, &node, &record(true)).await {
        Ok(key) => { let _ = registers.withdraw_member(&pool, &key).await; }
        Err(error) => tracing::debug!(code = %error.code, "Could not mark the worker draining; its record expires on its own"),
    }
    served
}
