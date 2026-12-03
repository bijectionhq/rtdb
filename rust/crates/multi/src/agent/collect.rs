//! The storage domain's collection (SPEC §5.8, R5). Nodes collect, never workers: a worker's role may create and read,
//! never delete (OD-SP14).
//!
//! Every `collection_every`, jittered, the node that `rank`s first for the domain over its own pool's node members
//! (not draining and unexpired, in `member/<pool>/`) runs `DomainStorage::collect`. Several pools of one domain each pick their own first node,
//! so a domain may be collected by one node per pool.
//!
//! A disposed incarnation has no holder, so nothing per-database collects it. Two paths do, and either may finish
//! first: this pass, since `collect` also sweeps every disposed incarnation no fork child still pins, and the
//! incarnation's own `dispose` item, whose node calls `DomainStorage::collect_disposed` and re-arms the item until it
//! answers `Gone` (`Agent::dispose`).
//!
//! The gate is a load hint, not a safety gate: `collect` is duplicate-safe, because storage merges the root registries
//! conditionally and re-checks the registered roots before each delete. Two nodes with
//! different views of the members, or of different pools, may both collect, at the cost of a second walk.

use std::sync::Arc;
use std::time::Duration;

use rtdb_directory::{Domain, now_ms};
use tokio_util::sync::CancellationToken;

use super::Agent;
use crate::cell::rank::{self, Candidate};

impl Agent {
    pub(crate) async fn run_collect(self: Arc<Self>, cancellation: CancellationToken) {
        let storage = self.residences.storage().clone();
        let domain = Domain::new(storage.domain().as_str());
        loop {
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = self.exit.cancelled() => return,
                _ = tokio::time::sleep(jittered(self.options.collection_every)) => {}
            }
            if self.is_draining() { continue; }
            match self.registers.members(&self.pool).await {
                Ok(members) if collector(domain.as_str(), members).is_some_and(|first| first == self.member) => {}
                Ok(_) => continue,
                Err(error) => {
                    tracing::warn!(code = %error.code, "Could not read the pool's members to pick the domain's collector");
                    continue;
                }
            }
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = self.exit.cancelled() => return,
                collected = storage.collect() => match collected {
                    Ok(collected) => tracing::info!(domain = domain.as_str(), reachable = collected.reachable,
                        deleted = collected.deleted, pending = collected.pending, "Collected the storage domain"),
                    Err(error) => tracing::warn!(domain = domain.as_str(), code = %error.code, "A collection pass failed"),
                },
            }
        }
    }
}

/// The node member that ranks first for the domain: every node of the pool, not only the bounded ring, since a
/// collection pass is rare and the listing is one request.
fn collector(domain: &str, members: Vec<(rtdb_directory::MemberKey, rtdb_directory::MemberRecord)>) -> Option<rtdb_directory::NodeId> {
    let candidates = members.into_iter().map(|(key, record)| Candidate { key, record }).collect();
    rank::order(domain, candidates, now_ms(), None).into_iter().next().map(|first| first.key.node)
}

/// `base` scaled by a factor drawn from [0.5, 1.5), so collectors of different pools do not walk in step.
fn jittered(base: Duration) -> Duration {
    let fraction = (uuid::Uuid::new_v4().as_u128() % 1_000) as u32;
    base / 2 + base * fraction / 1_000
}
