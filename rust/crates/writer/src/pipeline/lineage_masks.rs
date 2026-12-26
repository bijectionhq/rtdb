//! How a database's head advances under its ancestors' erase masks: every change to its logical census through an
//! inherited erase is recorded as an ordered `LineageMask` effect. The ledgers themselves are read through
//! `ErasureReader` and written only through `rtdb_erase_ledger::erase_ledger::EraseLedger`.

use std::{collections::BTreeSet, sync::Arc};

use rtdb_fold_core::erasure::LedgerMark;
use rtdb_fold_persisted::{head::{HeadState, MaskedEvidence}, history::{MaskedTextSubjects, record_masked_text_subjects}};
use rtdb_history::row_deadline::RowAddress;
use rtdb_row_deadlines::{DeadlineStore, RowDeadlineIndex, RowRemovals};
use rtdb_log::deadline::{RowDeadlineHead, RowDeadlineRoots};
use rtdb_store::register::Db;
use rtdb_value::{coord::Version, error::Result, id::TableRef, schema::Framed, timestamp::Timestamp};

use super::{WriterCore, erasure::unreflected_erase, writer::{fewer_rows, row_deadlines::reactions::MaskedPlaces}};

#[path = "lineage_masks_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lineage_masks_step;
use lineage_masks_step as step;

/// About how many bytes of row evidence one mask record carries, where the erases it names can be divided.
const EVIDENCE_BYTES: u64 = 1 << 20;

/// The same where one ledger entry names all the rows: its mask cannot be divided, and a log record holds 64 MiB.
const ENTRY_EVIDENCE_BYTES: u64 = 32 << 20;

impl WriterCore {
    /// The erases of the ancestors in `ledgers` that no record of this database names yet, the newest of each.
    pub(super) fn unapplied_lineage_masks(&self, ledgers: &LedgerMark) -> Result<Vec<([u8; 16], u64)>> {
        let own = u128::from_be_bytes(*self.options.database.as_bytes());
        let head = self.require_prefix()?.transactions.head();
        let ancestors = head.meta.ancestors();
        let databases: BTreeSet<_> = ledgers.0.iter().map(|(database, _)| *database)
            .chain(ancestors.iter().map(|ancestor| ancestor.database_id))
            .filter(|database| step::is_foreign(u128::from_be_bytes(*database), own)).collect();
        // The nearest first. A fork between the issuer and this database answers an erase of the issuer with one of its own, and
        // no record of this database names the first and leaves out the second (`rtdb_erasure` `frame_bound::takes_before`).
        let mut databases: Vec<_> = databases.into_iter().collect();
        databases.sort_by_key(|database| step::issuer_rank(ancestors.iter().position(|ancestor| ancestor.database_id == *database)));
        Ok(databases.into_iter().filter_map(|database| {
            unreflected_erase(ledgers.newest(database), head.reflected_erase_prefix(database)).map(|position| (database, position))
        }).collect())
    }

    /// Confirms that the masks used by a recorded-cut census still belong to that cut, and that no unapplied
    /// ancestor erase mask has changed the database's logical census without advancing its head.
    pub async fn confirm_recorded_masks(&mut self, recorded: u64) -> Result<bool> {
        let Some(read) = self.erasure_reader.reading() else { return Ok(false); };
        let ledgers = read.mark();
        let own = self.options.database;
        let unreflected = unreflected_erase(ledgers.newest(*own.as_bytes()), Some(recorded));
        let Some(refresh) = step::begin_refresh(ledgers, unreflected, |mark| {
            self.unapplied_lineage_masks(mark).map(|pending| !pending.is_empty())
        })? else { return Ok(false) };
        self.erasure_work().refresh_ledgers_now().await?;
        Ok(refresh.confirms(|mark| self.erasure_reader.reading().map(|now| now.mark() == mark)))
    }

    /// Refreshes ancestor masking state afresh and reports whether any inherited erase mask
    /// needs to advance this database's head register.
    pub async fn pending_lineage_masks(&mut self) -> Result<bool> {
        self.erasure_work().refresh_ledgers_now().await?;
        let Some(read) = self.erasure_reader.reading() else { return Ok(false); };
        Ok(!self.unapplied_lineage_masks(read.mark())?.is_empty())
    }

    /// The single mask-advance path: records new ancestor erase masks as an ordered erase effect
    /// (`rtdb_fold_persisted::history::lineage_mask::LineageMask`), advancing the head so every change to this database's logical census advances its head
    /// version.
    ///
    /// A mask record states that this history reflects the erases it names, and an image review takes it as proof that a
    /// later root holds none of their rows. So the family erases are resolved first, and the record covers exactly the
    /// ledger prefix that one capture shows resolved. An erase that lands during the resolution waits for the next pass.
    ///
    /// It also takes the learned models that this database trained before it knew of the erases, and writes the entries of those
    /// erases of its own first, also the entry that a stopped writer left unwritten. The next part then reads the ledgers again. So where a root is past the mask, this ledger names every model that can hold an erased row, and
    /// a database that names none has none. The review of the ancestor's erase waits for the ones it names.
    ///
    /// Erases that end many counted rows take several records. Each one reflects a prefix of the ledgers and settles exactly
    /// the rows of that prefix, so a writer that opens between two of them goes on behind the last.
    pub async fn apply_lineage_masks(&mut self) -> Result<bool> {
        let mut applied = false;
        while self.apply_lineage_mask_part().await? { applied = true; }
        Ok(applied)
    }

    /// Erases models that this database trained before it knew of `erases` and that can hold a row they take, and answers
    /// whether there was one. Each of its records keeps the earliest deadline of the erases that wait for it.
    async fn erase_models_under(&mut self, erases: &[([u8; 16], u64)]) -> Result<bool> {
        use rtdb_tx::typed::routers::{RouterChange, RouterCommit};

        let head = self.applied_head()?;
        let masks = head.open_lineage_masks(&self.erasure_reader, erases).await?;
        let ids = rtdb_tx::typed::router_maintenance::models_under(&head, &self.buffers, &self.options.memory, &masks).await?;
        if ids.is_empty() { return Ok(false); }
        let mut erase_by = None;
        for &(database, through) in erases {
            let issuer = uuid::Uuid::from_bytes(database);
            for position in self.erasure_reader.inherited_positions(issuer, head.reflected_erase_prefix(database), through)? {
                let entry = rtdb_erase_ledger::erase_ledger::entry(self.store.as_ref(), &self.options.domain, issuer, position).await?;
                erase_by = Some(Timestamp(step::first_deadline(erase_by.map(|first: Timestamp| first.0), entry.erase_by.0)));
            }
        }
        let (epoch, planned) = (self.authority()?.epoch.0, self.erasure_reader.require_reading()?.mark().clone());
        let change = RouterCommit { basis: head.cut().basis, change: RouterChange::Taint { ids, erase_by } };
        Box::pin(self.writes().apply_router(epoch, &planned, rtdb_tx::request::Request::Router(change), None)).await?;
        Ok(true)
    }

    /// Makes the next record of [`Self::apply_lineage_masks`], and answers whether there was one to make.
    pub(super) async fn apply_lineage_mask_part(&mut self) -> Result<bool> {
        self.erasure_work().finish_owed_erasure().await?;
        self.erasure_work().hold_family_closure().await?;
        let reading = self.erasure_reader.reading();
        let Some(mark) = step::resolved_mark(reading.as_ref().map(|read| (read.mark(), read.erasures().has_unresolved())))
            else { return Ok(false) };
        let erases = self.unapplied_lineage_masks(mark)?;
        if erases.is_empty() { return Ok(false); }
        let changed = self.erase_models_under(&erases).await;
        let Some(erases) = step::after_models(erases, changed)? else { return Ok(true) };
        self.record_lineage_mask(erases).await
    }

    /// The correction of the text statistics that the record at `version` carries, where the database admitted its schema.
    #[allow(clippy::needless_borrow, reason = "The shell law `text-statistics-epoch` reads these calls as they stand.")]
    async fn text_corrections(&self, head: &HeadState, erases: &[([u8; 16], u64)], version: Version) -> Result<Vec<Framed>> {
        use rtdb_fold_persisted::sections::TextEraseCorrections;
        use rtdb_value::{coord::{Cut, TimedCut}, schema::Schema};

        let mut sections = Vec::new();
        let admitted = head.meta.admitted_schemas().schemas()
            .any(|(family, id)| step::admits_corrections(family == TextEraseCorrections::NAME, id == TextEraseCorrections::ID));
        if admitted {
            let subjects = self.lineage_text_subjects(&head, &erases).await?;
            let cut = TimedCut {
                basis: Cut::new(head.cut().basis.database_id(), version.0),
                system_time: head.cut().system_time,
            };
            let evidence = head.meta.prepare_masked_text_erase(cut, &erases, &subjects)?.corrections;
            head.meta.with_corrected_lineage_mask(version, erases, evidence.clone())?;
            sections.push(Framed::encode(&evidence)?);
        }
        Ok(sections)
    }

    /// Records a prefix of `erases`, whose models are erased, as the next record of the log.
    async fn record_lineage_mask(&mut self, erases: Vec<([u8; 16], u64)>) -> Result<bool> {
        use rtdb_fold_persisted::{history::lineage_mask::LineageMask, sections::CensusSnapshot};
        use rtdb_value::coord::DatabaseId;

        let writer_epoch = self.authority()?;
        let census_moment = self.census_moment().await?;
        let head = self.applied_head()?;
        let (erases, evidence) = self.masked_evidence(&head, erases).await?;
        let (gone, unread) = (evidence.gone, evidence.unread);
        let masks = head.open_lineage_masks(&self.erasure_reader, &erases).await?;
        let removals = self.masked_deadline_rows(&masks).await?;
        let fold = head.census_for_lineage_masks(census_moment, &masks)?;
        let next = self.seat.phase.writer().ok_or_else(rtdb_log::no_writer)?.next;
        let version = self.require_prefix()?.stream.version(next)?;
        let masked = self.masked_places(&head, &masks, version).await?;
        let mut sections = self.text_corrections(&head, &erases, version).await?;
        let census = self.persist_census_snapshot(writer_epoch, next, &fold).await?;
        let mask_section = Framed::encode(&LineageMask {
            erases: erases.into_iter().map(|(id, pos)| (DatabaseId(id), Version(pos))).collect(),
            rows: evidence.rows,
            subjects: Default::default(),
        })?;
        let census_section = Framed::encode(&CensusSnapshot::base(census.digest))?;
        sections.extend([mask_section, census_section]);
        let sections = rtdb_history::Entry::new(sections)?;
        self.writes().append_lineage_mask(writer_epoch, sections, removals, masked).await?;
        self.report_lost_counts(gone, unread);
        // The mask has committed. Promote its log-tail claim to its committed projection version.
        if let Err(error) = self.claim_committed_census(version, &census).await {
            tracing::warn!(database = %self.options.database, code = %error.code.name, "Could not claim a masked census at its version");
        }
        Ok(true)
    }

    /// Tells an operator, once for the record that settles them, of rows that the totals of this fork leave out for ever.
    pub(super) fn report_lost_counts(&self, gone: u64, unread: u64) {
        if !step::loses_counts(gone, unread) { return; }
        let database = self.options.database;
        self.options.incidents.record(rtdb_observe::Incident::new(
            crate::incidents::KEPT_COUNT_LOST_TOTAL,
            crate::errors::KEPT_COUNT_LOST.name,
            format!("Totals of this fork that keep erased rows leave out rows that an ancestor erased, and stay too low: up to {gone} whose images are gone, {unread} with too much evidence for one record"),
        ).with_database(database.to_string()));
        tracing::warn!(metric = crate::incidents::KEPT_COUNT_LOST_TOTAL, %database, gone, unread,
            "Totals that keep erased rows leave out rows that an ancestor erased, and stay too low");
    }

    /// The erases that the next mask record names, with the evidence of the rows they end whose counts a total keeps. It is
    /// read before the mask applies. A prefix of `erases` is taken where all of them end more rows than one record carries.
    async fn masked_evidence(
        &self, head: &HeadState, mut erases: Vec<([u8; 16], u64)>,
    ) -> Result<(Vec<([u8; 16], u64)>, MaskedEvidence)> {
        loop {
            let shorter = self.shorter_prefix(head, &erases)?;
            let room = step::evidence_room(shorter.is_some(), EVIDENCE_BYTES, ENTRY_EVIDENCE_BYTES);
            let masks = head.open_lineage_masks(&self.erasure_reader, &erases).await?;
            let evidence = head.capture_masked_rows(&self.buffers, &masks, &rtdb_tx::typed::cells::StoredGroups, room).await?;
            match step::retry_prefix(shorter, evidence.unread) {
                Some(prefix) => erases = prefix,
                None => return Ok((erases, evidence)),
            }
        }
    }

    /// About half of `erases`, and none where they are one ledger entry.
    fn shorter_prefix(&self, head: &HeadState, erases: &[([u8; 16], u64)]) -> Result<Option<Vec<([u8; 16], u64)>>> {
        let [(database, through)] = erases else {
            return Ok(fewer_rows(erases.len()).and_then(|kept| erases.get(..kept)).map(<[_]>::to_vec));
        };
        let after = head.reflected_erase_prefix(*database);
        let entries = self.erasure_reader.inherited_positions(uuid::Uuid::from_bytes(*database), after, *through)?;
        Ok(fewer_rows(entries.len()).and_then(|kept| entries.get(..kept)?.last()).map(|through| vec![(*database, *through)]))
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

    /// The row deadlines of this database, with the roots that the head of its log holds.
    async fn open_row_deadlines<'a>(&'a self, objects: &'a DeadlineStore) -> Result<(RowDeadlineIndex<'a>, RowDeadlineRoots)> {
        let log = &self.db_log.seat().ok_or_else(rtdb_log::no_writer)?.log;
        let observed = log.head().await.map_err(rtdb_log::log_error)?;
        let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&observed).await.map_err(rtdb_log::log_error)?
            else { return Err(rtdb_log::no_writer()); };
        let index = RowDeadlineIndex::new(objects, &self.options.memory, log.db.cell.as_str(), Db(log.database()));
        Ok((index, roots))
    }

    /// What `masks` take from the tables that a reaction of this database follows, so the record at `version` wakes it. The
    /// rows that this database wrote itself are not here: the resolution of the erase names them, and is ordered before.
    async fn masked_places(
        &self, head: &HeadState, masks: &rtdb_fold_core::erasure::LineageErasures, version: rtdb_value::coord::Version,
    ) -> Result<MaskedPlaces> {
        let Some(objects) = &self.options.row_deadline_store else { return Ok(MaskedPlaces::default()); };
        let (index, roots) = self.open_row_deadlines(objects).await?;
        let followed: BTreeSet<_> = index.reaction_enrollments(roots).await?.iter()
            .map(|enrollment| enrollment.interest.table.table_ref()).collect();
        if followed.is_empty() { return Ok(MaskedPlaces::default()); }
        let rows = head.rows_under_masks(&self.buffers, &self.options.memory, masks, &followed).await?;
        let closed = masks.closed_units().map(rtdb_value::unit_digest::UnitDigest).collect();
        let (_, lost) = head.meta.instant_series().close_at(version, &closed)?;
        let series = lost.places.into_iter().filter(|(table, _)| followed.contains(table)).collect();
        Ok(MaskedPlaces { rows, series, unnamed: BTreeSet::new() })
    }

    /// What the erase masks take from the places that the reactions of `roots` followed at `cut`, for the restore to it. Each
    /// erase above the cut woke them, and the restore undoes that wake with the rest. An erase of samples leaves only a mark on
    /// its table, so it wakes each place of the table that still has a series. A place that lost every series is named by
    /// nothing, so every enrollment on the table is told of a loss as well. An erase whose ledger entry is retired names no row,
    /// so where one can lie above the cut, every enrollment of every table is told. A restore is refused there before its
    /// record (`ForkHistory::require_named_erases`), and the entry can still retire after that.
    pub(super) async fn places_consumed_at(
        &self, index: &RowDeadlineIndex<'_>, roots: rtdb_log::deadline::RowDeadlineRoots, cut: rtdb_value::coord::TimedCut,
    ) -> Result<MaskedPlaces> {
        let position = cut.basis.version();
        let Some((_, historical)) = index.reaction_cut(roots, position).await? else { return Ok(MaskedPlaces::default()); };
        let followed: BTreeSet<_> = index.reaction_enrollments(historical).await?.iter()
            .map(|enrollment| enrollment.interest.table.table_ref()).collect();
        if followed.is_empty() { return Ok(MaskedPlaces::default()); }
        let head = self.erasure().masked(self.require_prefix()?.transactions.head())?;
        let consumed = head.rows_consumed_at(&self.buffers, &self.options.memory, &followed, cut).await?;
        let samples = head.meta.instant_series();
        let series: BTreeSet<_> = samples.series.keys()
            .filter(|key| followed.contains(&key.table)
                && samples.erased_at(&key.table).is_some_and(|erased| step::erased_after(erased.0, position.0)))
            .map(|key| (key.table.clone(), key.place.clone())).collect();
        let mut unnamed = consumed.unnamed;
        unnamed.extend(tables_told(&head, followed, position));
        Ok(MaskedPlaces { rows: consumed.rows, series: series.into_iter().collect(), unnamed })
    }

    async fn masked_deadline_rows(&self, masks: &rtdb_fold_core::erasure::LineageErasures) -> Result<RowRemovals> {
        let mut removals = RowRemovals::default();
        let Some(objects) = &self.options.row_deadline_store else { return Ok(removals); };
        let head = self.applied_head()?;
        let masks = head.meta.source_erasures(masks);
        let tables: Vec<_> = head.snapshot().table_catalog().entries().map(|entry| &entry.table)
            .filter(|table| masks.inherits_erase_of(table)).collect();
        if tables.is_empty() { return Ok(removals); }
        let (index, roots) = self.open_row_deadlines(objects).await?;
        for table in tables {
            removals.rows.extend(self.masked_rows_of(table, &head, &masks, &index, roots).await?);
        }
        Ok(removals)
    }

    /// The rows of `table` with a deadline that `masks` take from this database.
    async fn masked_rows_of(
        &self, table: &TableRef, head: &HeadState, masks: &rtdb_fold_core::erasure::LineageErasures,
        index: &RowDeadlineIndex<'_>, roots: RowDeadlineRoots,
    ) -> Result<Vec<RowAddress>> {
        let mut rows = index.table_rows(roots, table).await?;
        rows.extend(index.automatic_expiry_rows(roots, table).await?);
        let mut taken = Vec::new();
        for row in rows {
            if head.deadline_row_removed_by_mask(&row, masks)? || head.deadline_row_gone_under(&self.buffers, &row, masks).await? {
                taken.push(row);
            }
        }
        Ok(taken)
    }

    /// The single writer of this database's erase ledger and masking mark.
    pub(super) fn erase_ledger(&self) -> rtdb_erase_ledger::erase_ledger::EraseLedger {
        rtdb_erase_ledger::erase_ledger::EraseLedger::new(
            Arc::clone(&self.store), self.options.units.units().clone(), self.options.domain.clone(), self.options.database,
            self.options.masking_marks.clone(),
        )
    }
}

/// The followed tables whose every enrollment is told of a loss after `position`, because nothing names the places that lost.
fn tables_told(head: &HeadState, followed: BTreeSet<TableRef>, position: Version) -> Vec<TableRef> {
    let samples = head.meta.instant_series();
    let forgotten = head.unnamed_erase_after(position).is_some();
    followed.into_iter()
        .filter(|table| step::warn_table(forgotten, samples.erased_at(table).map(|at| at.0), position.0))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::{step, unreflected_erase};

    #[test]
    fn only_a_resolved_capture_unchanged_by_model_erasure_reaches_the_mask_record() {
        assert_eq!(step::resolved_mark::<u64>(None), None);
        assert_eq!(step::resolved_mark(Some((17, true))), None);
        assert_eq!(step::resolved_mark(Some((17, false))), Some(17));
        assert_eq!(step::after_models::<_, u8>(17, Ok(false)), Ok(Some(17)));
        assert_eq!(step::after_models::<_, u8>(17, Ok(true)), Ok(None));
        assert_eq!(step::after_models(17, Err(9)), Err(9));
    }

    #[test]
    fn an_unknown_loss_reaches_even_tables_without_a_surviving_series() {
        for mark in [None, Some(0), Some(7), Some(8)] {
            assert!(step::warn_table(true, mark, 7));
            assert_eq!(step::warn_table(false, mark, 7), mark == Some(8));
        }
    }

    #[test]
    fn only_a_divisible_overflow_retries_and_irrecoverable_rows_still_count_as_loss() {
        assert_eq!(step::retry_prefix(Some(4), 0), None);
        assert_eq!(step::retry_prefix(Some(4), u64::MAX), Some(4));
        assert_eq!(step::retry_prefix(None::<u64>, 1), None);
        assert!(step::loses_counts(1, 0));
        assert!(step::loses_counts(0, 1));
        assert!(!step::loses_counts(0, 0));
    }

    #[test]
    fn a_recorded_cut_requires_the_same_mark_after_refresh_and_no_unapplied_masks() {
        assert!(step::begin_refresh::<_, u8, _>(3, Some(4), |_| unreachable!()).unwrap().is_none());
        assert!(step::begin_refresh(3, None, |_| Ok::<_, u8>(true)).unwrap().is_none());
        assert!(matches!(step::begin_refresh(3, None, |_| Err(7u8)), Err(7)));
        for (now, expected) in [(None, false), (Some(4), false), (Some(3), true)] {
            let refresh = step::begin_refresh(3, None, |_| Ok::<_, u8>(false)).unwrap().unwrap();
            assert_eq!(refresh.confirms(|mark| now.map(|current| current == mark)), expected);
        }
    }

    #[test]
    fn only_a_reflected_position_covers_an_observed_erase() {
        assert_eq!(unreflected_erase(None, None), None);
        assert_eq!(unreflected_erase(Some(0), None), Some(0));
        assert_eq!(unreflected_erase(Some(0), Some(0)), None);
        assert_eq!(unreflected_erase(Some(7), Some(8)), None);
        assert_eq!(unreflected_erase(Some(u64::MAX), Some(u64::MAX - 1)), Some(u64::MAX));
    }
}
