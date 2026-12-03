//! Destroys key material nothing needs any more, under grants the holder commits to its key ledgers: a revoked
//! custody group's key, and the generation the last rotation retired.
//!
//! Every pass recomputes from the folded state and the ledgers, so a pass a crash cut short is finished by the next.

use std::sync::Arc;

use rtdb_storage::reclaim::key_ledger::Condemned;
use rtdb_types::{AnomalyCategory, Result, Timestamp};

use super::{MultiDatabase, fork::ForkMarker, no_writer};
use crate::domain::Ledgers;

/// What one pass destroyed.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ReclaimedKeys {
    pub custody_groups: Vec<[u8; 16]>,
    pub retired_generation: Option<u64>,
}

impl MultiDatabase {
    pub async fn reclaim_keys(&mut self) -> Result<ReclaimedKeys> {
        Box::pin(async move {
            let tenure = self.authority()?;
            let ledgers = Arc::clone(&self.options.ledgers);
            let Ledgers::Holder(ledgers) = ledgers.as_ref() else { return Err(no_writer()); };
            let signer = Arc::clone(&ledgers.signer);
            let sign = move |message: &[u8]| crate::domain::sign_grant(signer.as_ref(), message);
            let epoch = tenure.epoch.0;
            let producer = crate::head::incarnation(self.options.database);
            let now = (self.clock)();
            let mut reclaimed = ReclaimedKeys::default();

            let head = self.state().transactions.head().clone();
            let floor = self.oldest_needed_root(now).await?;
            let vault = self.tokens.custody_vault();
            for (group, revoked) in head.meta.custody_revocations() {
                // A root from before the revocation still reads the group's rows with its key.
                if !head.meta.custody_releases_drained(group) || floor.is_some_and(|floor| floor < revoked.position()) {
                    continue;
                }
                let key = vault.generation(group);
                let grant = match skip_busy(ledgers.database.condemn(epoch, producer, key, now, &sign).await)? {
                    Some(Condemned::Grant(signed)) => signed.grant,
                    Some(Condemned::Settled) | None => continue,
                };
                vault.destroy(group, &grant).await?;
                ledgers.database.settle(&grant).await?;
                reclaimed.custody_groups.push(group);
            }

            let armed = self.writer.as_ref().ok_or_else(no_writer)?.rotation;
            let grace = i64::try_from(ledgers.grace.as_micros()).unwrap_or(i64::MAX);
            let due = armed.filter(|armed| armed.pending_destruction_at().is_some_and(|deadline| now.0 >= deadline.saturating_add(grace)));
            if let Some(armed) = due {
                self.reannounce_past(tenure, armed.retired_generation()).await?;
            }
            if let Some(armed) = due
                && skip_busy(self.require_retired_unnamed(armed).await)?.is_some()
            {
                let old = armed.retired_generation();
                if let Some(Condemned::Grant(signed)) = skip_busy(ledgers.domain.condemn(epoch, producer, old, now, &sign).await)? {
                    let grant = signed.grant;
                    self.destroy_retired_generation(&grant).await?;
                    ledgers.domain.settle(&grant).await?;
                    reclaimed.retired_generation = Some(old.generation);
                }
            }
            Ok(reclaimed)
        }).await
    }

    /// The oldest position a retained root, a fork child's pin or a live session lease of this database still reads
    /// at; `None` when nothing does.
    async fn oldest_needed_root(&self, now: Timestamp) -> Result<Option<u64>> {
        let database = self.options.database;
        let announced = self.state().announces.iter()
            .flat_map(|(previous, newest)| previous.iter().chain([newest]))
            .map(|announced| announced.announce.through.0);
        let pinned = ForkMarker::all(&self.store).await?.into_iter()
            .filter(|(_, marker)| marker.parent == database)
            .map(|(_, marker)| marker.pin.at);
        let Ledgers::Holder(ledgers) = self.options.ledgers.as_ref() else { return Err(no_writer()); };
        let leased = ledgers.database.leased_roots(now).await?.into_iter()
            .filter(|root| root.inc == database)
            .map(|root| root.through);
        Ok(announced.chain(pinned).chain(leased).min())
    }
}

/// A key something still needs is skipped until a later pass, rather than failing the others.
fn skip_busy<T>(result: Result<T>) -> Result<Option<T>> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(error) if error.category == AnomalyCategory::Busy => Ok(None),
        Err(error) => Err(error),
    }
}
