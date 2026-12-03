//! The storage domain's audit. Collection itself runs one database at a time, on the events that retire its files
//! (`DomainStorage::collect_db`, IDEAL §5): a root cut's `collect` timer, an epoch trim, a fork edge closing, a pin
//! released, a tenure ending and a disposal. Nodes collect, never workers: a worker's role may create and read, never
//! delete (OD-SP14).
//!
//! Every `collection_every`, jittered, the node that `rank`s first for the domain over its own pool's node members runs
//! `DomainStorage::audit`: per-database counts of pending retirement records and tenure tags, and of disposed
//! databases, and the strays, the stored objects nothing accounts for, each logged as an incident. Naming strays walks
//! every database's current roots. The audit deletes nothing and starts no pass.

use std::sync::Arc;
use std::time::Duration;

use rtdb_directory::{Domain, now_ms};
use tokio_util::sync::CancellationToken;

use super::Agent;
use crate::cell::rank::{self, Candidate};

impl Agent {
    pub(crate) async fn run_audit(self: Arc<Self>, cancellation: CancellationToken) {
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
                audit = storage.audit() => match audit {
                    Ok(audit) => {
                        tracing::info!(domain = domain.as_str(),
                            retirements = audit.retirements.values().sum::<usize>(), retiring_databases = audit.retirements.len(),
                            tagged = audit.tagged.values().sum::<usize>(), tagging_databases = audit.tagged.len(),
                            disposed = audit.disposed, strays = audit.strays.len(), "Audited the storage domain's collection");
                        for db in &audit.unreadable {
                            tracing::warn!(domain = domain.as_str(), database = %db,
                                "The audit could not read a database's collection state, and names no stray until it can");
                        }
                        for stray in &audit.strays {
                            tracing::error!(domain = domain.as_str(), key = %stray,
                                "A stored object has no tenure tag, no record names it and no root reaches it");
                        }
                    }
                    Err(error) => tracing::warn!(domain = domain.as_str(), code = %error.code, "A collection audit failed"),
                },
            }
        }
    }
}

/// The node member that ranks first for the domain: every node of the pool, not only the bounded ring, since an audit
/// is rare and the listing is one request.
fn collector(domain: &str, members: Vec<(rtdb_directory::MemberKey, rtdb_directory::MemberRecord)>) -> Option<rtdb_directory::NodeId> {
    let candidates = members.into_iter().map(|(key, record)| Candidate { key, record }).collect();
    rank::order(domain, candidates, now_ms(), None).into_iter().next().map(|first| first.key.node)
}

/// `base` scaled by a factor drawn from [0.5, 1.5), so auditors of different pools do not list in step.
fn jittered(base: Duration) -> Duration {
    let fraction = (uuid::Uuid::new_v4().as_u128() % 1_000) as u32;
    base / 2 + base * fraction / 1_000
}
