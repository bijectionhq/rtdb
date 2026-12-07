//! The writer's side of the erase ledger (`rtdb_fold_persisted::ledger::erase_ledger`): the entry each erase owes is written before the
//! erase is acknowledged, and a writer that stopped between the two writes it on its next pass.

use rtdb_fold_persisted::meta::FoldMetaView;
use std::sync::Arc;

use rtdb_fold_core::erase_mask::LedgerMark;
use rtdb_fold_persisted::exact_mirror::ExactMasking;
use rtdb_fold_persisted::ledger::erase_ledger::{self, MaskingMarks, RevocationMark};
use rtdb_reclaim::erase::{
    arm::{LedgerEntry, ledger_entry},
    receipt::open_deadline,
};
use rtdb_unit_store::ObjectStore;
use rtdb_store::directory::registers::masking_mark::MaskingMark;
use rtdb_value::error::{Anomaly, Result};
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
    /// Confirms that the masks used by a recorded-cut census still belong to that cut.
    pub async fn confirm_recorded_masks(&mut self, recorded: u64) -> Result<bool> {
        let Some(ledgers) = self.ledger_reads.read_mark() else { return Ok(false); };
        let Some(revocations) = self.ledger_reads.revocation_mark() else { return Ok(false); };
        let own = self.options.database;
        if ledgers.newest(*own.as_bytes()).is_some_and(|position| position > recorded) {
            return Ok(false);
        }
        let head = self.state().transactions.head();
        for (database, position) in &ledgers.0 {
            if database == own.as_bytes() { continue; }
            let cap = head.meta.ancestors().iter().find(|ancestor| ancestor.database_id == *database)
                .map(|ancestor| ancestor.forked_at);
            if *position > cap || revocations.newest(Uuid::from_bytes(*database)) > cap {
                return Ok(false);
            }
        }
        self.erasure_work().refresh_ledgers_now().await?;
        Ok(self.ledger_reads.read_mark().as_ref() == Some(&ledgers)
            && self.ledger_reads.revocation_mark().as_ref() == Some(&revocations))
    }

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
    pub(super) async fn ensure_pending_ledger_entry(&self, at: u64) -> Result<(u64, u64)> {
        let written = erase_ledger::listed(self.database.store.as_ref(), &self.database.options.domain, self.database.options.database).await?;
        let owed = self.database.state().transactions.owed_notice().map(|owed| owed.at().0);
        let ledger_at = match ledger_entry(at, &written, owed) {
            LedgerEntry::Recorded(ledger_at) => ledger_at,
            LedgerEntry::Write(ledger_at) => {
                self.write_ledger_entry(ledger_at).await?;
                ledger_at
            }
            LedgerEntry::MissingNotice => return Err(Anomaly::fault(
                "rtdb.multi/erase-ledger", "The pending erase owes no ledger entry in the replayed fold",
            )),
        };
        let masked_through = self.publish_and_mark_ledger_entry(ledger_at).await?;
        Ok((ledger_at, masked_through))
    }

    /// Writes the ledger entry the erase this writer committed at `position` owes, sealed as a publication of its own in
    /// the database's fork family, and advances the database's masking mark to it; nothing where it owes none. A
    /// retry rewrites the same entry.
    pub(super) async fn write_owed_ledger_entry(&self, position: u64) -> Result<()> {
        if self.database.state().transactions.owed_notice().is_some_and(|owed| owed.at().0 == position) {
            self.write_ledger_entry(position).await?;
            self.publish_and_mark_ledger_entry(position).await?;
        }
        Ok(())
    }

    async fn write_ledger_entry(&self, position: u64) -> Result<()> {
        let owed = self.database.state().transactions.owed_notice().filter(|owed| owed.at().0 == position)
            .ok_or_else(|| Anomaly::fault("rtdb.multi/erase-ledger", format!("The erase at {position} has no ledger notice")))?;
        let Some(erase_by) = open_deadline(self.database.state().transactions.head().meta.erase_by(position)) else {
            return Err(Anomaly::fault("rtdb.multi/erase-ledger", format!("The erase at {position} has no open legal deadline")));
        };
        let (store, domain, database) = (self.database.store.as_ref(), self.database.options.domain.as_str(), self.database.options.database);
        let predicate = match self.database.state().transactions.pending_erasure_key() {
            Some(key) => {
                let request = rtdb_fold_core::erase_mask::erase_predicate::request_digest(key);
                rtdb_fold_persisted::ledger::erase_ledger::sealed_predicate(store, domain, database, request).await?.map(|_| request)
            }
            None => None,
        };
        let scope: Vec<uuid::Uuid> = std::iter::once(database)
            .chain(rtdb_unit_store::crypt::lineage::descendants(store, database).await?).collect();
        let source_cursor = self.database.state().transactions.head().meta.source_cursor().cloned();
        let publication = self.database.flush_read().publications().publication();
        rtdb_fold_persisted::ledger::erase_ledger::write(
            publication.store.as_ref(), domain, database, position, owed.t_e(), erase_by, owed.erased(), owed.scoped(), &scope,
            predicate, source_cursor, self.database.options.erase_inflight,
        ).await
    }

    async fn publish_and_mark_ledger_entry(&self, position: u64) -> Result<u64> {
        let database = self.database.options.database;
        erase_ledger::publish_entry_keys(self.database.options.units.units(), &self.database.options.domain, database, position).await?;
        if let Some(marks) = self.database.options.domain_storage.masking_marks() {
            marks.advance(database, MaskingMark { erase: Some(position), revocation: None }).await?;
            return marks.read(database).await?.erase.filter(|&at| at >= position).ok_or_else(|| {
                Anomaly::fault("rtdb.multi/erase-ledger", "The masking mark omitted the published erase")
            });
        }
        Ok(position)
    }
}
