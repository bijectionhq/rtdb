//! How a database's head advances under its ancestors' erase masks: every change to its logical census through an
//! inherited erase is recorded as an ordered `LineageMask` effect. The ledgers themselves are read through
//! `ErasureReader` and written only through `rtdb_fold_persisted::ledger::erase_ledger::EraseLedger`.

use std::sync::Arc;

use rtdb_fold_core::erasure::LedgerMark;
use rtdb_fold_persisted::exact_mirror::ExactMasking;
use rtdb_fold_persisted::history::DbHead;
use rtdb_fold_persisted::row_deadlines::{RowDeadlineIndex, RowRemovals};
use rtdb_log::deadline::RowDeadlineHead;
use rtdb_store::register::{Db, Pool};
use rtdb_value::error::Result;

use super::WriterCore;

fn reflected_prefix(head: &DbHead, database: [u8; 16]) -> Option<u64> {
    let cap = head.ancestors().iter().find(|ancestor| ancestor.database_id == database)
        .map(|ancestor| ancestor.forked_at);
    head.applied_erase_mask(database).max(cap)
}

impl WriterCore {
    fn unapplied_lineage_masks(&self, ledgers: &LedgerMark) -> Vec<([u8; 16], u64)> {
        let own = *self.options.database.as_bytes();
        let head = self.state().transactions.head();
        let mut databases = std::collections::BTreeSet::new();
        for (database, _) in &ledgers.0 {
            if *database != own { databases.insert(*database); }
        }
        for ancestor in head.meta.ancestors() {
            if ancestor.database_id != own { databases.insert(ancestor.database_id); }
        }
        let mut erases = Vec::new();
        for database in databases {
            let applied_erase = reflected_prefix(&head.meta, database);
            if let Some(position) = ledgers.newest(database)
                && Some(position) > applied_erase
            {
                erases.push((database, position));
            }
        }
        erases
    }

    /// Confirms that the masks used by a recorded-cut census still belong to that cut, and that no unapplied
    /// ancestor erase mask has changed the database's logical census without advancing its head.
    pub async fn confirm_recorded_masks(&mut self, recorded: u64) -> Result<bool> {
        let Some(ledgers) = self.erasure_reader.read_mark() else { return Ok(false); };
        let own = self.options.database;
        if ledgers.newest(*own.as_bytes()).is_some_and(|position| position > recorded) {
            return Ok(false);
        }
        if !self.unapplied_lineage_masks(&ledgers).is_empty() {
            return Ok(false);
        }
        self.erasure_work().refresh_ledgers_now().await?;
        Ok(self.erasure_reader.read_mark().as_ref() == Some(&ledgers))
    }

    /// Refreshes ancestor masking state afresh and reports whether any inherited erase mask
    /// needs to advance this database's head register.
    pub async fn pending_lineage_masks(&mut self) -> Result<bool> {
        self.erasure_work().refresh_ledgers_now().await?;
        let Some(ledgers) = self.erasure_reader.read_mark() else { return Ok(false); };
        Ok(!self.unapplied_lineage_masks(&ledgers).is_empty())
    }

    /// The single mask-advance path: records new ancestor erase masks as an ordered erase effect
    /// (`rtdb_fold_persisted::sections::LineageMask`), advancing the head so every change to this database's logical census advances its head
    /// version.
    pub async fn apply_lineage_masks(&mut self) -> Result<bool> {
        if !self.pending_lineage_masks().await? {
            return Ok(false);
        }
        let Some(ledgers) = self.erasure_reader.read_mark() else { return Ok(false); };
        let erases = self.unapplied_lineage_masks(&ledgers);
        if !erases.is_empty() {
            let masks = self.erasure_reader.current();
            if self.is_sharded() {
                // SHARD-v2 R57 §3.1, R51: the rows the new prefix of each ancestor's ledger names, which every owner retires from
                // the text sources it holds when the record folds. No owner can read the ledger at a replay, so the record carries them.
                let mut suffix = Vec::new();
                for &(database, through) in &erases {
                    let issuer = uuid::Uuid::from_bytes(database);
                    let after = reflected_prefix(&self.head().meta, database);
                    suffix.extend(self.erasure_reader.inherited_subjects(issuer, after, through).await?);
                }
                let subjects = rtdb_fold_persisted::history::masked_text_subjects(&suffix);
                self.plane().lineage_mask(self, erases, &masks, subjects).await?;
                return Ok(true);
            }
            use rtdb_fold_persisted::sections::{CensusSnapshot, LineageMask, PersistedCensus, TextEraseCorrections};
            use rtdb_format::log_record::shard::ShardId;
            use rtdb_value::schema::{Framed, Schema};
            use rtdb_value::coord::{Cut, DatabaseId, TimedCut, Version};

            let writer_epoch = self.authority()?;
            let time = self.commit_time().await?;
            let removals = self.masked_deadline_rows(&masks).await?;
            let head = self.head();
            let fold = head.census_for_lineage_masks(time, &masks)?;
            let next = self.write_state.writer.as_ref().ok_or_else(rtdb_log::no_writer)?.next;
            let version = self.state().stream.version(next)?;
            let admitted = head.meta.admitted_schemas().schemas()
                .any(|(family, id)| family == TextEraseCorrections::NAME && id == TextEraseCorrections::ID);
            let mut sections = Vec::new();
            if admitted {
                let mut suffix = Vec::new();
                for &(database, through) in &erases {
                    let after = reflected_prefix(&head.meta, database);
                    suffix.extend(self.erasure_reader.inherited_subjects(uuid::Uuid::from_bytes(database), after, through).await?);
                }
                let cut = TimedCut {
                    basis: Cut::new(head.cut().basis.database_id(), version.0),
                    system_time: head.cut().system_time,
                };
                let evidence = head.meta.prepare_inherited_text_erase(cut, &suffix)?.corrections;
                head.meta.with_corrected_lineage_mask(version, &erases, evidence.clone())?;
                sections.push(Framed::encode(&evidence)?.into_untyped());
            }
            let digest = self.persist_census_snapshot(writer_epoch, next.0, &fold).await?;
            let mask_section = Framed::encode(&LineageMask {
                erases: erases.into_iter().map(|(id, pos)| (DatabaseId(id), Version(pos))).collect(),
                rows: Vec::new(),
                subjects: Default::default(),
            })?.into_untyped();
            let census_section = Framed::encode(&CensusSnapshot {
                entries: vec![PersistedCensus { shard: ShardId::HOME, digest }],
            })?.into_untyped();
            sections.extend([mask_section, census_section]);
            let sections = rtdb_history::Entry::new(sections)?;
            self.writes().append_lineage_mask(writer_epoch, sections, removals).await?;
            return Ok(true);
        }
        Ok(false)
    }

    async fn masked_deadline_rows(&self, masks: &rtdb_fold_core::erasure::LineageErasures) -> Result<RowRemovals> {
        let mut removals = RowRemovals::default();
        let Some(objects) = &self.options.row_deadline_store else { return Ok(removals); };
        let head = self.head();
        let tables: Vec<_> = head.snapshot().table_catalog().entries().map(|entry| &entry.table)
            .filter(|table| masks.inherits_erase_of(table)).collect();
        if tables.is_empty() { return Ok(removals); }
        let log = &self.db_log.seat().ok_or_else(rtdb_log::no_writer)?.log;
        let observed = log.head().await.map_err(rtdb_log::log_error)?;
        let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&observed).await.map_err(rtdb_log::log_error)?
            else { return Err(rtdb_log::no_writer()); };
        let pool = Pool::new(log.db.pool.as_str());
        let index = RowDeadlineIndex::new(objects, &self.options.memory, &pool, Db(log.database()));
        for table in tables {
            for row in index.table_rows(roots, table).await? {
                if head.deadline_row_removed_by_mask(&row, masks)? {
                    removals.rows.insert(row);
                }
            }
        }
        Ok(removals)
    }

    pub(super) fn exact_masking(&self) -> Option<Arc<dyn ExactMasking>> {
        let mark = self.erasure_reader.read_mark()?;
        Some(self.erase_ledger().exact_masking(mark))
    }

    /// The single writer of this database's erase ledger and masking mark.
    pub(super) fn erase_ledger(&self) -> rtdb_fold_persisted::ledger::erase_ledger::EraseLedger {
        rtdb_fold_persisted::ledger::erase_ledger::EraseLedger::new(
            Arc::clone(&self.store), self.options.units.units().clone(), self.options.domain.clone(), self.options.database,
            self.options.masking_marks.clone(),
        )
    }
}
