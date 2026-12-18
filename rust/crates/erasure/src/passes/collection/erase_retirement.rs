use rtdb_erase_ledger::{erase_ledger, retirement};
use rtdb_value::error::Result;
use uuid::Uuid;

use super::{Collected, Reclamation};

impl Reclamation<'_> {
    pub(super) async fn retire_erases(&self, issuer: Uuid) -> Result<Collected> {
        let Some(archive) = self.storage.purge_archive() else { return Ok(Collected::default()) };
        let store = self.storage.store().as_ref();
        let domain = self.storage.domain_name();
        let objects = self.storage.object_retirement();
        let mut result = Collected::default();
        let mut advance = self.storage.retirement_windows();
        let mut previous = if advance.is_some() { retirement::frontier(store, domain, issuer).await? } else { None };
        if let Some(record) = previous {
            for position in erase_ledger::stored_positions(store, domain, issuer).await?.into_iter().take_while(|at| *at <= record.through) {
                retirement::remove(store, objects, domain, issuer, position).await?;
                result.deleted += 1;
            }
        }
        let (positions, _) = self.storage.purge_positions(issuer).await?;
        let collector = crate::Collector::over(self.storage, self.time.clone());
        // Review every archived cut, including those behind a held prefix or
        // with ledger removal disabled. Only retirement itself is ordered.
        'positions: for position in positions {
            let archived = archive.read(issuer, position).await?;
            if archived.is_some() && !collector.settle_archived(issuer, position).await? {
                result.pending += 1;
                advance = None;
                continue;
            }
            let Some(enabled) = advance else { continue };
            let (entry, subjects) = erase_ledger::subjects(store, domain, issuer, position).await?;
            for &(ancestor, erase) in &entry.resolves {
                if retirement::at(store, domain, Uuid::from_bytes(ancestor), erase).await?.is_none() {
                    result.pending += 1;
                    advance = None;
                    continue 'positions;
                }
            }
            let now = self.time.witness_scope().await?;
            let Some(eligible) = retirement::retire_through(issuer, position, &entry, &subjects, archived.as_ref(), enabled, now, previous) else {
                result.pending += 1;
                advance = None;
                continue;
            };
            let record = retirement::publish(store, domain, eligible).await?;
            retirement::remove(store, objects, domain, issuer, position).await?;
            previous = Some(record);
            result.deleted += 1;
        }
        Ok(result)
    }
}
