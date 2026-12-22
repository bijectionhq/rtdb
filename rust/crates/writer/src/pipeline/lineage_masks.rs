//! How a database's head advances under its ancestors' erase masks: every change to its logical census through an
//! inherited erase is recorded as an ordered `LineageMask` effect. The ledgers themselves are read through
//! `ErasureReader` and written only through `rtdb_erase_ledger::erase_ledger::EraseLedger`.

use std::{collections::BTreeSet, sync::Arc};

use rtdb_fold_core::erasure::LedgerMark;
use rtdb_fold_persisted::{head::HeadState, history::{MaskedTextSubjects, record_masked_text_subjects}};
use rtdb_row_deadlines::{RowDeadlineIndex, RowRemovals};
use rtdb_log::deadline::RowDeadlineHead;
use rtdb_store::register::Db;
use rtdb_value::error::Result;

use super::{WriterCore, writer::row_deadlines::reactions::MaskedPlaces};

impl WriterCore {
    fn unapplied_lineage_masks(&self, ledgers: &LedgerMark) -> Result<Vec<([u8; 16], u64)>> {
        let own = *self.options.database.as_bytes();
        let head = self.require_prefix()?.transactions.head();
        let mut databases = BTreeSet::new();
        for (database, _) in &ledgers.0 {
            if *database != own { databases.insert(*database); }
        }
        for ancestor in head.meta.ancestors() {
            if ancestor.database_id != own { databases.insert(ancestor.database_id); }
        }
        let mut erases = Vec::new();
        for database in databases {
            let applied_erase = head.reflected_erase_prefix(database);
            if let Some(position) = ledgers.newest(database)
                && Some(position) > applied_erase
            {
                erases.push((database, position));
            }
        }
        Ok(erases)
    }

    /// Confirms that the masks used by a recorded-cut census still belong to that cut, and that no unapplied
    /// ancestor erase mask has changed the database's logical census without advancing its head.
    pub async fn confirm_recorded_masks(&mut self, recorded: u64) -> Result<bool> {
        let Some(ledgers) = self.erasure_reader.read_mark() else { return Ok(false); };
        let own = self.options.database;
        if ledgers.newest(*own.as_bytes()).is_some_and(|position| position > recorded) {
            return Ok(false);
        }
        if !self.unapplied_lineage_masks(&ledgers)?.is_empty() {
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
        Ok(!self.unapplied_lineage_masks(&ledgers)?.is_empty())
    }

    /// The single mask-advance path: records new ancestor erase masks as an ordered erase effect
    /// (`rtdb_fold_persisted::history::lineage_mask::LineageMask`), advancing the head so every change to this database's logical census advances its head
    /// version.
    ///
    /// A mask record states that this history reflects the erases it names, and an image review takes it as proof that a
    /// later root holds none of their rows. So the family erases are resolved first, and the record covers exactly the
    /// ledger prefix that one capture shows resolved. An erase that lands during the resolution waits for the next pass.
    pub async fn apply_lineage_masks(&mut self) -> Result<bool> {
        self.erasure_work().hold_family_closure().await?;
        let Some((masks, ledgers)) = self.erasure_reader.captured_masks() else { return Ok(false); };
        if masks.has_unresolved() { return Ok(false); }
        let erases = self.unapplied_lineage_masks(&ledgers)?;
        if !erases.is_empty() {
            use rtdb_fold_persisted::{history::lineage_mask::LineageMask, sections::{CensusSnapshot, TextEraseCorrections}};
            use rtdb_value::schema::{Framed, Schema};
            use rtdb_value::coord::{Cut, DatabaseId, TimedCut, Version};

            let writer_epoch = self.authority()?;
            let census_moment = self.census_moment().await?;
            let head = self.applied_head()?;
            let masks = head.open_lineage_masks(&self.erasure_reader, &erases).await?;
            let removals = self.masked_deadline_rows(&masks).await?;
            let fold = head.census_for_lineage_masks(census_moment, &masks)?;
            let next = self.seat.phase.writer().ok_or_else(rtdb_log::no_writer)?.next;
            let version = self.require_prefix()?.stream.version(next)?;
            let masked = self.masked_places(&head, &masks, version).await?;
            let admitted = head.meta.admitted_schemas().schemas()
                .any(|(family, id)| family == TextEraseCorrections::NAME && id == TextEraseCorrections::ID);
            let mut sections = Vec::new();
            if admitted {
                let subjects = self.lineage_text_subjects(&head, &erases).await?;
                let cut = TimedCut {
                    basis: Cut::new(head.cut().basis.database_id(), version.0),
                    system_time: head.cut().system_time,
                };
                let evidence = head.meta.prepare_masked_text_erase(cut, &erases, &subjects)?.corrections;
                head.meta.with_corrected_lineage_mask(version, &erases, evidence.clone())?;
                sections.push(Framed::encode(&evidence)?);
            }
            let census = self.persist_census_snapshot(writer_epoch, next, &fold).await?;
            let mask_section = Framed::encode(&LineageMask {
                erases: erases.into_iter().map(|(id, pos)| (DatabaseId(id), Version(pos))).collect(),
                rows: Vec::new(),
                subjects: Default::default(),
            })?;
            let census_section = Framed::encode(&CensusSnapshot::base(census.digest))?;
            sections.extend([mask_section, census_section]);
            let sections = rtdb_history::Entry::new(sections)?;
            self.writes().append_lineage_mask(writer_epoch, sections, removals, masked).await?;
            // The mask has committed. Promote its log-tail claim to its committed projection version.
            if let Err(error) = self.claim_committed_census(version, &census).await {
                tracing::warn!(database = %self.options.database, code = %error.code.name, "Could not claim a masked census at its version");
            }
            return Ok(true);
        }
        Ok(false)
    }

    async fn lineage_text_subjects(&self, head: &HeadState, erases: &[([u8; 16], u64)]) -> Result<MaskedTextSubjects> {
        let mut subjects = MaskedTextSubjects::new();
        for (index, &(database, through)) in erases.iter().enumerate() {
            let issuer_slot = u32::try_from(index).map_err(|_| rtdb_value::error::Anomaly::from_code(
                rtdb_fold_persisted::errors::TRANSACTION_ORDER, "The lineage mask has too many issuer prefixes",
            ))?;
            let after = head.reflected_erase_prefix(database);
            let suffix = self.erasure_reader.inherited_subjects(uuid::Uuid::from_bytes(database), after, through).await?;
            record_masked_text_subjects(&mut subjects, issuer_slot, &suffix);
        }
        Ok(subjects)
    }

    /// What `masks` take from the tables that a reaction of this database follows, so the record at `version` wakes it. The
    /// rows that this database wrote itself are not here: the resolution of the erase names them, and is ordered before.
    async fn masked_places(
        &self, head: &HeadState, masks: &rtdb_fold_core::erasure::LineageErasures, version: rtdb_value::coord::Version,
    ) -> Result<MaskedPlaces> {
        let Some(objects) = &self.options.row_deadline_store else { return Ok(MaskedPlaces::default()); };
        let log = &self.db_log.seat().ok_or_else(rtdb_log::no_writer)?.log;
        let observed = log.head().await.map_err(rtdb_log::log_error)?;
        let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&observed).await.map_err(rtdb_log::log_error)?
            else { return Err(rtdb_log::no_writer()); };
        let index = RowDeadlineIndex::new(objects, &self.options.memory, log.db.cell.as_str(), Db(log.database()));
        let followed: BTreeSet<_> = index.reaction_enrollments(roots).await?.iter()
            .map(|enrollment| enrollment.interest.table.table_ref()).collect();
        if followed.is_empty() { return Ok(MaskedPlaces::default()); }
        let rows = head.rows_under_masks(&self.buffers, &self.options.memory, masks, &followed).await?;
        let closed = masks.closed_units().map(rtdb_value::unit_digest::UnitDigest).collect();
        let series = head.meta.instant_series().close_at(version, &closed)?.erased_by(version)
            .filter(|(table, _)| followed.contains(*table)).map(|(table, place)| (table.clone(), place.to_vec())).collect();
        Ok(MaskedPlaces { rows, series })
    }

    async fn masked_deadline_rows(&self, masks: &rtdb_fold_core::erasure::LineageErasures) -> Result<RowRemovals> {
        let mut removals = RowRemovals::default();
        let Some(objects) = &self.options.row_deadline_store else { return Ok(removals); };
        let head = self.applied_head()?;
        let masks = head.meta.source_erasures(masks);
        let tables: Vec<_> = head.snapshot().table_catalog().entries().map(|entry| &entry.table)
            .filter(|table| masks.inherits_erase_of(table)).collect();
        if tables.is_empty() { return Ok(removals); }
        let log = &self.db_log.seat().ok_or_else(rtdb_log::no_writer)?.log;
        let observed = log.head().await.map_err(rtdb_log::log_error)?;
        let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&observed).await.map_err(rtdb_log::log_error)?
            else { return Err(rtdb_log::no_writer()); };
        let index = RowDeadlineIndex::new(objects, &self.options.memory, log.db.cell.as_str(), Db(log.database()));
        for table in tables {
            let mut rows = index.table_rows(roots, table).await?;
            rows.extend(index.automatic_expiry_rows(roots, table).await?);
            for row in rows {
                if head.deadline_row_removed_by_mask(&row, &masks)? {
                    removals.rows.insert(row);
                }
            }
        }
        Ok(removals)
    }

    /// The single writer of this database's erase ledger and masking mark.
    pub(super) fn erase_ledger(&self) -> rtdb_erase_ledger::erase_ledger::EraseLedger {
        rtdb_erase_ledger::erase_ledger::EraseLedger::new(
            Arc::clone(&self.store), self.options.units.units().clone(), self.options.domain.clone(), self.options.database,
            self.options.masking_marks.clone(),
        )
    }
}
