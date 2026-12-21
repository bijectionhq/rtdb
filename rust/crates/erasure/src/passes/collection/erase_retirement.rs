use rtdb_erase_ledger::{erase_ledger, retirement};
use rtdb_lineage::lineage::{Ancestry, Birth, fence_forks};
use std::collections::BTreeMap;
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
        let Some(enabled) = self.storage.retirement_windows() else { return Ok(result) };
        let records = crate::settlement::ErasureRecords::new(store, domain, issuer, self.storage.masking_marks());
        let mut previous = retirement::frontier(store, domain, issuer).await?;
        if let Some(record) = previous {
            for position in erase_ledger::stored_positions(store, domain, issuer).await?.into_iter().take_while(|at| *at <= record.through) {
                retirement::remove(store, objects, domain, issuer, position).await?;
                result.deleted += 1;
            }
        }
        let (positions, _) = self.storage.purge_positions(issuer).await?;
        let collector = crate::Collector::over(self.storage, self.time.clone());
        // Exact invitations review later cuts independently of this ordered prefix.
        'positions: for position in positions {
            let archived = archive.read(issuer, position).await?;
            if let Some(receipt) = &archived && !collector.settle_archived(receipt, 0).await? {
                result.pending += 1;
                break;
            }
            let (entry, subjects) = erase_ledger::subjects(store, domain, issuer, position).await?;
            if entry.recovery_bucket.as_deref() != store.recovery_bucket() {
                result.pending += 1;
                break;
            }
            for &(ancestor, erase) in &entry.resolves {
                if retirement::at(store, domain, Uuid::from_bytes(ancestor), erase).await?.is_none() {
                    result.pending += 1;
                    break 'positions;
                }
            }
            let now = self.time.witness_scope().await?;
            let Some(receipt) = &archived else { result.pending += 1; break };
            let scope = crate::passes::erasure::erase_scope(self.storage, issuer).await?;
            if !records.sources_current(receipt, &entry, &scope, now.lower().0).await? {
                result.pending += 1;
                break;
            }
            let Some(eligible) = retirement::retire_through(issuer, position, &entry, &subjects, archived.as_ref(), enabled, now, previous) else {
                result.pending += 1;
                break;
            };
            // A racing birth either acquired permanent custody before its parent's
            // CAS (so the rescan must cover it), or inherited the new floor.
            let mut origins = BTreeMap::from([(issuer, position)]);
            let mut losses = Ancestry::of(store, issuer);
            while let Some(inherited) = losses.parent().await? {
                if inherited.birth.birth != Birth::DeclaredLoss { break; }
                origins.insert(inherited.birth.database, position.min(inherited.through));
            }
            for &parent in &scope {
                // A fork off a loss predecessor shares only the prefix up to
                // both cuts. Its independent later history remains available.
                let mut through = origins.get(&parent).copied();
                let mut ancestry = Ancestry::of(store, parent);
                while through.is_none() {
                    let Some(inherited) = ancestry.parent().await? else { break };
                    through = origins.get(&inherited.birth.database).map(|cut| inherited.through.min(*cut));
                }
                if let Some(cut) = through {
                    fence_forks(store, parent, cut + 1).await?;
                }
            }
            if crate::passes::erasure::erase_scope(self.storage, issuer).await? != scope {
                result.pending += 1;
                break;
            }
            // A retry can reuse a permanent child without changing the scope.
            // Writing precedes admission. After the floors, an old attempt still
            // owing a transfer must survive into this scan, even after abort.
            for member in scope {
                if self.fork_uploads_in_flight(member).await? {
                    result.pending += 1;
                    break 'positions;
                }
            }
            let record = retirement::publish(store, domain, eligible).await?;
            retirement::remove(store, objects, domain, issuer, position).await?;
            previous = Some(record);
            result.deleted += 1;
        }
        Ok(result)
    }
}
