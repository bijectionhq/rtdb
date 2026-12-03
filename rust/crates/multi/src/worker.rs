//! `rtdb worker`: a stateless compaction worker of one pool (SPEC §4.2). Holders send jobs to `rank(job, worker
//! members)`; a worker reads P2, runs `merge_step`, creates P2 outputs and hands the result back for the holder to
//! accept by appending. Its task role may create and read, never delete (OD-SP14).
//!
//! This module owns the worker's place in the control plane: its member item and its entry in the storage domain's
//! worker roster (`worker#<domain>#<node>`, which holders dispatch jobs over), both refreshed with `expires_at`, and
//! its verified peer listener. The job protocol itself belongs to storage, behind `JobService`. A worker never
//! collects: its role cannot delete, so the domain's nodes collect (`agent::collect`).

use std::sync::Arc;
use std::time::Duration;

use rtdb_directory::{Domain, MemberItem, MemberState, NodeId, Table};
use rtdb_identity::NodeIdentity;
use rtdb_types::Result;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

use crate::candidates::now_ms;

/// Storage's job service, served on the worker's verified listener.
#[async_trait::async_trait]
pub trait JobService: Send + Sync {
    /// The storage domain the jobs are for.
    fn domain(&self) -> Domain;
    async fn serve(&self, listener: TcpListener, identity: NodeIdentity, cancellation: CancellationToken) -> Result<()>;
}

pub struct WorkerSettings {
    pub identity: NodeIdentity,
    pub table: Arc<dyn Table>,
    pub jobs: Arc<dyn JobService>,
    pub listener: TcpListener,
    pub addr: String,
    pub zone: String,
    pub formats: Vec<u32>,
    pub member_ttl: Duration,
    /// The member item's `cache` and `peer_cache`: the worker's disk-cache lifetime and where it serves that cache to
    /// its zone's peers (`zone_peers`), when it has a disk cache.
    pub cache: Option<String>,
    pub peer_cache: Option<String>,
}

/// Runs a worker until cancelled, then withdraws its member item.
pub async fn run_worker(settings: WorkerSettings, cancellation: CancellationToken) -> Result<()> {
    let WorkerSettings { identity, table, jobs, listener, addr, zone, formats, member_ttl, cache, peer_cache } = settings;
    let pool = crate::candidates::own_pool(&identity.scope())?;
    let node = NodeId::new(identity.node().to_string());
    let domain = jobs.domain();
    let role = crate::candidates::member_role(identity.role());
    let member = move |state| MemberItem {
        role,
        zone: zone.clone(), addr: addr.clone(), revision: crate::agent::ENGINE_VERSION.into(), formats: formats.clone(),
        state, utilization: 0.0, expires_at: now_ms() + member_ttl.as_millis() as i64,
        cache: cache.clone(), peer_cache: peer_cache.clone(),
    };
    let refresh = {
        let (table, pool, domain, node, cancellation) = (Arc::clone(&table), pool.clone(), domain.clone(), node.clone(), cancellation.clone());
        let member = member.clone();
        async move {
            let every = (member_ttl / 3).max(Duration::from_millis(100));
            loop {
                if let Err(error) = table.advertise_member(&pool, &node, member(MemberState::Serving)).await {
                    tracing::warn!(code = %error.code, "Could not refresh the worker member item");
                }
                if let Err(error) = table.advertise_worker(&domain, &node, member(MemberState::Serving)).await {
                    tracing::warn!(code = %error.code, "Could not refresh the worker's domain roster entry");
                }
                tokio::select! {
                    _ = cancellation.cancelled() => return,
                    _ = tokio::time::sleep(every) => {}
                }
            }
        }
    };
    let (_, served) = tokio::join!(refresh, jobs.serve(listener, identity.clone(), cancellation.clone()));
    let _ = table.advertise_member(&pool, &node, member(MemberState::Draining)).await;
    let _ = table.withdraw_member(&pool, &node).await;
    let _ = table.withdraw_worker(&domain, &node).await;
    served
}
