//! The storage domain's audit. Collection itself runs one database at a time, on the events that retire its files
//! (`Reclamation::collect_db`, IDEAL §5): a root cut's `collect` timer, an epoch trim, a fork edge closing, a pin
//! released, a writer's term ending and a disposal. Nodes collect, never workers: a worker's role may create and read, never
//! delete (OD-SP14).
//!
//! A node spreads audits of the databases it writes over `collection_every`.

use std::sync::Arc;
use std::time::Duration;

use rtdb_store::directory::Domain;
use rtdb_erasure::{Audit, Reclamation};
use tokio_util::sync::CancellationToken;

use super::Agent;

impl Agent {
    pub(crate) async fn run_audit(self: Arc<Self>, cancellation: CancellationToken) {
        let storage = self.databases.storage().clone();
        let reclamation = Reclamation::over(&storage);
        let domain = Domain::new(storage.domain().as_str());
        let every = jittered(self.options.collection_every);
        let mut cursor = None;
        loop {
            let held = u32::try_from(self.residency.holding_count()).unwrap_or(u32::MAX).max(1);
            let delay = (every / held).max(Duration::from_millis(1));
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = self.exit.cancelled() => return,
                _ = tokio::time::sleep(delay) => {}
            }
            if self.presence.is_draining() { return; }
            let next = self.residency.next_audit(cursor);
            cursor = next;
            let Some(id) = next else { continue };
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = self.exit.cancelled() => return,
                audit = reclamation.audit(id.0) => match audit {
                    Ok(audit) => report(&domain, id.0, &audit),
                    Err(error) => tracing::warn!(domain = domain.as_str(), database = %id.0, code = %error.code,
                        "A collection audit failed"),
                },
            }
        }
    }
}

fn report(domain: &Domain, db: uuid::Uuid, audit: &Audit) {
    tracing::info!(domain = domain.as_str(), database = %db, members = audit.members.len(),
        retirements = audit.retirements.values().sum::<usize>(), retiring_databases = audit.retirements.len(),
        tagged = audit.tagged.values().sum::<usize>(), tagging_databases = audit.tagged.len(),
        disposed = audit.disposed, strays = audit.strays.len(), "Audited database collection");
    for member in &audit.unreadable {
        tracing::warn!(domain = domain.as_str(), database = %member,
            "The audit could not read a database's collection state, and names no stray until it can");
    }
    for stray in &audit.strays {
        tracing::error!(domain = domain.as_str(), key = %stray,
            "A stored object has no upload tag, no record names it and no root reaches it");
    }
}

/// `base` scaled by a factor drawn from [0.5, 1.5), so auditors of different pools do not list in step.
fn jittered(base: Duration) -> Duration {
    let fraction = (uuid::Uuid::new_v4().as_u128() % 1_000) as u32;
    base / 2 + base * fraction / 1_000
}
