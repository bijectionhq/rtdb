//! The writer's side of the erase ledger (`rtdb_index::ledger::erase_ledger`): the entry each erase owes is written before the
//! erase is acknowledged, and a writer that stopped between the two writes it on its next pass.

use std::sync::Arc;

use rtdb_fold::erase_mask::LedgerMark;
use rtdb_index::exact_mirror::ExactMasking;
use rtdb_index::ledger::erase_ledger::{self, MaskingMarks, RevocationMark};
use rtdb_index::meta::EraseBy;
use rtdb_keys::storage::ObjectStore;
use rtdb_store::directory::registers::masking_mark::MaskingMark;
use rtdb_types::{Anomaly, Result};
use uuid::Uuid;

use super::{MultiDatabase, erasure::ErasureView};

struct ExactMaskWitness {
    store: Arc<dyn ObjectStore>,
    domain: String,
    marks: Option<MaskingMarks>,
    database: Uuid,
    mark: LedgerMark,
    revocations: RevocationMark,
}

#[async_trait::async_trait]
impl ExactMasking for ExactMaskWitness {
    async fn ledgers_unchanged(&self) -> Result<bool> {
        if let Some(marks) = &self.marks {
            return Ok(!self.revocations.marked_past(marks, self.database, &self.mark).await?);
        }
        let chain = self.mark.0.iter().map(|(db, _)| Uuid::from_bytes(*db)).collect::<Vec<_>>();
        Ok(!erase_ledger::overtaken(self.store.as_ref(), &self.domain, &chain, &self.mark).await?
            && !self.revocations.overtaken(self.store.as_ref(), &self.domain).await?)
    }
}

impl MultiDatabase {
    pub(super) fn exact_masking(&self) -> Option<Arc<dyn ExactMasking>> {
        let mark = self.ledger_reads.read_mark()?;
        let revocations = self.ledger_reads.revocation_mark()?;
        Some(Arc::new(ExactMaskWitness {
            store: Arc::clone(&self.store), domain: self.options.domain.clone(),
            marks: self.options.domain_storage.masking_marks(), database: self.options.database,
            mark, revocations,
        }))
    }
}

impl ErasureView<'_> {
    /// Writes the ledger entry of the pending erase when the writer that committed it stopped before writing it.
    /// Nothing is published between an erase's commit and its entry, so the fold that replayed its record owes it;
    /// without the entry the erasure rewrite would witness an erase it cannot mask.
    pub(super) async fn ensure_pending_ledger_entry(&self) -> Result<()> {
        let Some(basis) = self.database.state().transactions.pending_erasure() else { return Ok(()) };
        // A timed erase's receipt follows its record by one position.
        let pending = [basis.position(), basis.position().saturating_sub(1)];
        let written = rtdb_index::ledger::erase_ledger::listed(self.database.store.as_ref(), &self.database.options.domain, self.database.options.database).await?;
        if written.iter().any(|at| pending.contains(at)) { return Ok(()); }
        if self.database.state().transactions.owed_notice().is_none_or(|owed| !pending.contains(&owed.at().0)) {
            return Err(Anomaly::fault("rtdb.multi/erase-ledger", "The pending erase owes no ledger entry in the replayed fold"));
        }
        self.write_owed_ledger_entry(basis.position()).await?;
        self.write_owed_ledger_entry(basis.position().saturating_sub(1)).await
    }

    /// Writes the ledger entry the erase this writer committed at `position` owes, sealed as a publication of its own in
    /// the database's fork family, and advances the database's masking mark to it; nothing where it owes none. A
    /// retry rewrites the same entry.
    pub(super) async fn write_owed_ledger_entry(&self, position: u64) -> Result<()> {
        let Some(owed) = self.database.state().transactions.owed_notice().filter(|owed| owed.at().0 == position).cloned() else {
            return Ok(());
        };
        let EraseBy::Due(erase_by) = self.database.state().transactions.head().meta.erasure().erase_by(position) else {
            return Err(Anomaly::fault("rtdb.multi/erase-ledger", format!("The erase at {position} has no open legal deadline")));
        };
        let (store, domain, database) = (self.database.store.as_ref(), self.database.options.domain.as_str(), self.database.options.database);
        let predicate = match self.database.state().transactions.pending_erasure_key() {
            Some(key) => {
                let request = rtdb_fold::erase_mask::erase_predicate::request_digest(key);
                rtdb_index::ledger::erase_ledger::sealed_predicate(store, domain, database, request).await?.map(|_| request)
            }
            None => None,
        };
        let scope: Vec<uuid::Uuid> = std::iter::once(database)
            .chain(rtdb_keys::storage::crypt::lineage::descendants(store, database).await?).collect();
        let source_cursor = self.database.state().transactions.head().meta.source().cursor().cloned();
        let publication = self.database.flush_read().publications().publication();
        rtdb_index::ledger::erase_ledger::write(
            publication.store.as_ref(), domain, database, position, owed.t_e(), erase_by, owed.erased(), owed.scoped(), &scope,
            predicate, source_cursor, self.database.options.erase_inflight,
        ).await?;
        publication.keys.publish().await?;
        if let Some(marks) = self.database.options.domain_storage.masking_marks() {
            marks.advance(self.database.options.database, MaskingMark { erase: Some(position), revocation: None }).await?;
        }
        Ok(())
    }
}
