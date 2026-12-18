use rtdb_erase_ledger::{erase_ledger, retirement};
use rtdb_value::error::Result;
use uuid::Uuid;

use super::{Collected, Reclamation};

impl Reclamation<'_> {
    pub(super) async fn retire_erases(&self, issuer: Uuid) -> Result<Collected> {
        let Some(enabled) = self.storage.retirement_windows() else { return Ok(Collected::default()) };
        let Some(archive) = self.storage.purge_archive() else { return Ok(Collected::default()) };
        let store = self.storage.store().as_ref();
        let domain = self.storage.domain_name();
        let objects = self.storage.object_retirement();
        let mut result = Collected::default();
        let mut previous = retirement::frontier(store, domain, issuer).await?;
        if let Some(record) = previous {
            for position in erase_ledger::stored_positions(store, domain, issuer).await?.into_iter().take_while(|at| *at <= record.through) {
                retirement::remove(store, objects, domain, issuer, position).await?;
                result.deleted += 1;
            }
        }
        let (positions, _) = self.storage.purge_positions(issuer).await?;
        if positions.is_empty() { return Ok(result); }
        let now = self.time.witness_scope().await?;
        for &position in &positions {
            let (entry, subjects) = erase_ledger::subjects(store, domain, issuer, position).await?;
            for &(ancestor, erase) in &entry.resolves {
                if retirement::at(store, domain, Uuid::from_bytes(ancestor), erase).await?.is_none() {
                    result.pending += 1;
                    return Ok(result);
                }
            }
            let archived = archive.read(issuer, position).await?;
            let Some(eligible) = retirement::retire_through(issuer, position, &entry, &subjects, archived.as_ref(), enabled, now, previous) else {
                result.pending += 1;
                break;
            };
            // The archive bars new swap admission. A writer that passed its
            // archive check has already published its complete registration.
            let evidence = crate::progress::EraseProgressRecords::new(store, domain).evidence(issuer, position).await?;
            let lost = crate::passes::erasure::frames::lost_databases(store, issuer, evidence.covered.keys().copied()).await?;
            if !evidence.recovery_settled() || evidence.covered.keys().chain(&lost).any(|db| !evidence.images_retired(*db)) {
                result.pending += 1;
                break;
            }
            let record = retirement::publish(store, domain, eligible).await?;
            retirement::remove(store, objects, domain, issuer, position).await?;
            previous = Some(record);
            result.deleted += 1;
        }
        Ok(result)
    }
}
