use std::{collections::BTreeMap, sync::Arc};

use rtdb_fold_core::erasure::{LeftInLedger, LineageErasures, RowBoundaries, Slot};
use rtdb_fold_persisted::{HeadState, index::{Repair, ordered_fronts_at, repaired_sections_at}, persisted::{KeySeek, RowWindowAllowance, ZoneMapPruningStats}};
pub use rtdb_fold_persisted::index::{IndexSections, SectionDerivation};
use rtdb_index::{router::{CommittedRouter, RouterCalibration}, section::{SectionKey, front::{RangeFront, Reading}}};
use rtdb_changes::changes::{surviving_slices, ErasedEdit};
use rtdb_schema::model::ValidTime;
use rtdb_storage_encoding::index_key::{KeyRange, KeyRanges};
use rtdb_format::{event::{StoredEvent, StoredOperation}, zone_map::ZoneMapQuery};
use {
    rtdb_storage_encoding::{id::Iid, time::NewestEvent, coord::Cut as Basis},
    rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp},
    rtdb_storage_encoding::id::{EntityId, TableRef, TypedRange},
    rtdb_domain::scope::RowAccess,
    rtdb_storage_encoding::coord::{TimedCut as Cut, Version},
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod erase_line;
pub use erase_line::EraseLine;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ordered_reads_step;
use ordered_reads_step::{self as step, Asked};

use super::{read_capture::{CapturedHead, HeadAt}, read_files::{DatabaseFiles, ReadBudget}};

/// The keys one bounded window resolved, those without a surviving version included.
pub(crate) struct RowKeyWindow {
    pub entries: Vec<(EntityId, Vec<StoredEvent>)>,
    /// The range holds no key after the window.
    pub exhausted: bool,
}

/// A read at one cut with the tables it seeks resident and their erasure masks held.
pub struct OrderedRanges<'a> {
    head: HeadAt<'a>,
    storage: &'a DatabaseFiles,
    cut: Cut,
    erasures: Arc<LineageErasures>,
}

impl<'a> OrderedRanges<'a> {
    pub async fn open(
        head: &'a CapturedHead, storage: &'a DatabaseFiles, cut: Cut, tables: &[impl std::borrow::Borrow<TableRef> + Sync],
    ) -> Result<Self> {
        let tables = tables.iter().map(std::borrow::Borrow::<TableRef>::borrow);
        for table in tables.clone() {
            let table_list = std::slice::from_ref(table);
            rtdb_fold_persisted::read::check_erasure_pending(head.fold(), cut.basis, &table_list).await?;
        }
        let head = head.read_at(cut).resident(tables).await?;
        let erasures = rtdb_fold_persisted::read::masks(head.fold());
        Ok(Self { head, storage, cut, erasures })
    }

    #[cfg(test)]
    pub(crate) fn head(&self) -> &HeadState { self.head.fold() }

    pub async fn seek(&self, table: &TableRef, seeks: &[KeySeek<'_>], budget: &mut ReadBudget) -> Result<Vec<Vec<(EntityId, Vec<StoredEvent>)>>> {
        let counts = |events: &[StoredEvent]| self.visible(table, events).is_some();
        let seek = self.storage.seek_ranges(&self.head, table, &seeks, &counts, &mut budget.0).await?;
        tracing::trace!(target: "rtdb::operator::typed_seek", pages_decoded = seek.work.pages, versions_decoded = seek.work.versions);
        Ok(seek.entries)
    }

    pub(crate) async fn seek_row_window(
        &self, table: &TableRef, range: &TypedRange, reverse: bool, wanted: std::num::NonZeroUsize,
        allowance: &mut RowWindowAllowance, budget: &mut ReadBudget,
    ) -> Result<RowKeyWindow> {
        let seek = self.storage.seek_row_window(&self.head, table, range, reverse, wanted, allowance, &mut budget.0).await?;
        tracing::trace!(target: "rtdb::operator::typed_seek", pages_decoded = seek.work.pages, versions_decoded = seek.work.versions);
        let exhausted = seek.exhausted;
        let mut answers = seek.entries;
        let entries = step::only_answer(answers.len()).map(|at| answers.swap_remove(at))
            .ok_or_else(|| crate::errors::broken_read("A seek of one storage-key range answered none"))?;
        Ok(RowKeyWindow { entries, exhausted })
    }

    /// The versions that the ranges show, over the head and at the cut of this read. A zone map leaves out pages that hold
    /// no answer, and `stats` counts what it left out.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn seek_projected<T: Send>(
        &self, table: &TableRef, seeks: &[KeySeek<'_>], valid: rtdb_read::filter::ValidSelect, valid_from: Timestamp,
        counts: &(dyn Fn(&[rtdb_fold_persisted::persisted::ProjectedEvent<T>]) -> bool + Send + Sync),
        allowance: Option<&mut RowWindowAllowance>,
        zone_map: Option<&ZoneMapQuery>, stats: Option<&mut ZoneMapPruningStats>, budget: &mut ReadBudget,
        project: impl Fn(&rtdb_format::event::EventRef<'_>) -> Result<Option<T>> + Send + Sync,
        retained_bytes: impl Fn(&T) -> usize + Send + Sync,
    ) -> Result<rtdb_fold_persisted::persisted::RangeSeek<rtdb_fold_persisted::persisted::ProjectedEvent<T>>> {
        let seek = rtdb_fold_persisted::persisted::seek_projected_with_zone_map(
            self.head.fold(), self.storage.engine_files(), table, self.cut, seeks, valid, valid_from, counts, allowance, &mut budget.0,
            zone_map, stats, project, retained_bytes,
        ).await?;
        tracing::trace!(target: "rtdb::operator::typed_seek", pages_decoded = seek.work.pages, versions_decoded = seek.work.versions);
        Ok(seek)
    }

    /// Zero-Arrow compact variant of [`Self::seek_projected`] for `CompactPuts` live batches.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn seek_projected_compact<T: Send>(
        &self, table: &TableRef, seeks: &[KeySeek<'_>], valid: rtdb_read::filter::ValidSelect, valid_from: Timestamp,
        counts: &(dyn Fn(&[rtdb_fold_persisted::persisted::ProjectedEvent<T>]) -> bool + Send + Sync),
        allowance: Option<&mut RowWindowAllowance>,
        zone_map: Option<&ZoneMapQuery>, stats: Option<&mut ZoneMapPruningStats>, budget: &mut ReadBudget,
        project: impl Fn(&rtdb_format::event::EventRef<'_>) -> Result<Option<T>> + Send + Sync,
        project_compact: impl Fn(&rtdb_fold_persisted::live::IndexBatch, usize, rtdb_storage_encoding::time::EventHeader) -> Result<Option<T>> + Send + Sync,
        retained_bytes: impl Fn(&T) -> usize + Send + Sync,
    ) -> Result<rtdb_fold_persisted::persisted::RangeSeek<rtdb_fold_persisted::persisted::ProjectedEvent<T>>> {
        let seek = rtdb_fold_persisted::persisted::seek_projected_with_compact(
            self.head.fold(), self.storage.engine_files(), table, self.cut, seeks, valid, valid_from, counts, allowance, &mut budget.0,
            zone_map, stats, project, project_compact, retained_bytes,
        ).await?;
        tracing::trace!(target: "rtdb::operator::typed_seek", pages_decoded = seek.work.pages, versions_decoded = seek.work.versions);
        Ok(seek)
    }

    /// The versions of each row of `iids`, in their order, over the head and at the cut of this read.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn seek_iids<T: Send + Clone>(
        &self, table: &TableRef, valid: rtdb_read::filter::ValidSelect, valid_from: Timestamp, iids: &[Iid], put_columns: &[String],
        zone_map: Option<&ZoneMapQuery>, stats: Option<&mut ZoneMapPruningStats>, budget: &mut ReadBudget,
        project: impl Fn(&rtdb_format::event::EventRef<'_>) -> Result<Option<T>> + Send + Sync,
        retained_bytes: impl Fn(&T) -> usize + Send + Sync,
    ) -> Result<Vec<Vec<rtdb_fold_persisted::persisted::ProjectedEvent<T>>>> {
        let (histories, _) = rtdb_fold_persisted::persisted::seek_iids_projected_with_zone_map(
            self.head.fold(), self.storage.engine_files(), table, self.cut, valid, valid_from, iids, Some(put_columns), &mut budget.0,
            zone_map, stats, project, retained_bytes,
        ).await?;
        Ok(histories)
    }

    /// Zero-Arrow compact variant of [`Self::seek_iids`] for `CompactPuts` live batches.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn seek_iids_compact<T: Send + Clone>(
        &self, table: &TableRef, valid: rtdb_read::filter::ValidSelect, valid_from: Timestamp, iids: &[Iid], put_columns: &[String],
        zone_map: Option<&ZoneMapQuery>, stats: Option<&mut ZoneMapPruningStats>, budget: &mut ReadBudget,
        project: impl Fn(&rtdb_format::event::EventRef<'_>) -> Result<Option<T>> + Send + Sync,
        project_compact: impl Fn(&rtdb_fold_persisted::live::IndexBatch, usize, rtdb_storage_encoding::time::EventHeader) -> Result<Option<T>> + Send + Sync,
        retained_bytes: impl Fn(&T) -> usize + Send + Sync,
    ) -> Result<Vec<Vec<rtdb_fold_persisted::persisted::ProjectedEvent<T>>>> {
        let (histories, _) = rtdb_fold_persisted::persisted::seek_iids_projected_with_compact(
            self.head.fold(), self.storage.engine_files(), table, self.cut, valid, valid_from, iids, Some(put_columns), &mut budget.0,
            zone_map, stats, project, project_compact, retained_bytes,
        ).await?;
        Ok(histories)
    }

    pub(crate) async fn seek_iid_window<T: Send>(
        &self, table: &TableRef, valid_from: Timestamp, cells: rtdb_domain::cell::CellRange, target: std::num::NonZeroUsize, budget: &mut ReadBudget,
        project: impl Fn(&rtdb_format::event::EventRef<'_>) -> Result<Option<T>> + Send + Sync,
        retained_bytes: impl Fn(&T) -> usize + Send + Sync,
    ) -> Result<rtdb_fold_persisted::persisted::IidWindow<T>> {
        rtdb_fold_persisted::persisted::seek_iid_window(
            self.head.fold(), self.storage.engine_files(), table, self.cut, valid_from, cells, target, &mut budget.0, project, retained_bytes,
        ).await
    }

    pub fn visible<'e>(&self, table: &TableRef, events: &'e [StoredEvent]) -> Option<&'e StoredEvent> {
        visible(events, self.cut.system_time, |event| {
            rtdb_fold_persisted::erasure::stored_event_slot(&self.erasures, table, event)
        })
    }

    /// The newest-first history visible at the cut, with masked coverage preserved for the table's row access.
    pub fn history(&self, table: &TableRef, events: &[StoredEvent], access: RowAccess) -> Vec<StoredEvent> {
        let erased_from = SeenRangeErase::of(events);
        events.iter()
            .filter(|event| step::shown_at(event.system_from.0, self.cut.system_time.0, erased_from.covers(event)))
            .filter_map(|event| {
                let mut event = rtdb_fold_persisted::erasure::masked_stored_event(&self.erasures, table, event.clone())?;
                rtdb_fold_persisted::erasure::project_read_event(&mut event, access);
                Some(event)
            })
            .collect()
    }

    /// The generation of `table` at the cut: the one its index sections are keyed under.
    pub fn generation(&self, table: &TableRef) -> u64 {
        self.head.fold().generation_at(table, self.cut)
    }

    /// The residue is part of the authenticated head at the same cut as the row sections.
    pub fn kept_erased_total(&self, key: &SectionKey, place: &[u8], valid_until: Timestamp) -> Result<rtdb_index::total::KeptTotal> {
        self.head.fold().meta.kept_erased_total(key, place, (self.cut.system_time, self.cut.basis.position()), valid_until)
    }

    pub fn grouped_carries(
        &self, key: &SectionKey, prefix: &[u8], valid_until: Timestamp, width: usize,
    ) -> Result<(rtdb_index::section::WideSummary, Option<Timestamp>)> {
        self.head.fold().meta.grouped_carries_at(key, prefix, self.cut, valid_until, width)
    }

    pub fn kept_erased_places<'b>(&'b self, key: &'b SectionKey) -> impl Iterator<Item = &'b [u8]> {
        self.head.fold().meta.kept_erased_places(key, (self.cut.system_time, self.cut.basis.position()))
    }

    pub fn text_statistics(
        &self, key: &SectionKey, place: &[u8], terms: &[&[u8]], access: rtdb_domain::scope::RowAccess, live_at: Timestamp, limit: usize,
    ) -> std::result::Result<Option<rtdb_text_epochs::epochs::PublishedStatistics>, rtdb_text_epochs::epochs::PartitionLimit> {
        text_statistics(self.head.fold(), &self.erasures, self.cut, key, place, terms, access, live_at, limit)
    }

    pub(crate) fn text_statistics_label(&self, label: &[u8]) -> [u8; 32] {
        self.head.fold().snapshot().lineage_keys().text_statistics_label(label)
    }

    /// Holds one repaired view at the captured cut for both ranked statistics and candidate reads.
    pub async fn index_sections(
        &self, key: &SectionKey, ranges: &KeyRanges, derivation: &dyn SectionDerivation, budget: &mut ReadBudget,
    ) -> Result<IndexSections> {
        let memory = Arc::clone(budget.0.reservation_mut().budget());
        let repair = Repair { memory: &memory, derivation };
        let snapshot = rtdb_fold_persisted::index::section_snapshot(self.head.fold(), &key.table)?;
        repaired_sections_at(snapshot, self.storage.engine_files(), key, ranges.clone(), self.cut.basis.position(), repair).await
    }

    /// The front of each of `ranges` at the captured cut, for a page in key order.
    pub async fn index_fronts(
        &self, key: &SectionKey, ranges: &[KeyRange], reading: Reading, derivation: &dyn SectionDerivation, budget: &mut ReadBudget,
    ) -> Result<Vec<RangeFront<IndexSections>>> {
        let memory = Arc::clone(budget.0.reservation_mut().budget());
        let repair = Repair { memory: &memory, derivation };
        let snapshot = rtdb_fold_persisted::index::section_snapshot(self.head.fold(), &key.table)?;
        ordered_fronts_at(snapshot, self.storage.engine_files(), key, ranges, self.cut.basis.position(), reading, repair).await
    }

    /// Reads the router lifecycle and model rows at this pinned cut under the ranked read's memory admission.
    pub async fn vector_routers(&self, budget: &mut ReadBudget) -> Result<Vec<CommittedRouter>> {
        let mut routers = rtdb_fold_persisted::router_rows::committed_vector_routers(
            self.head.fold(), self.storage.engine_files(), self.cut, &mut budget.0,
        ).await?;
        for router in &mut routers {
            if rtdb_buggify::buggify!("database.vector.probe_all_leaves", 120_000) {
                router.calibration = router.calibration.take().map(RouterCalibration::without_trials);
            }
        }
        Ok(routers)
    }

    pub async fn written_at(&self, time: Timestamp) -> Result<u64> {
        rtdb_fold_persisted::persisted::batch_written_at(self.head.fold(), self.storage.engine_files(), time).await.map(|version| version.0)
    }
}

pub fn text_statistics(
    head: &HeadState, erasures: &LineageErasures, cut: Cut, key: &SectionKey, place: &[u8], terms: &[&[u8]],
    access: rtdb_domain::scope::RowAccess, live_at: Timestamp, limit: usize,
) -> std::result::Result<Option<rtdb_text_epochs::epochs::PublishedStatistics>, rtdb_text_epochs::epochs::PartitionLimit> {
    rtdb_fold_persisted::read::published_text_statistics_at_clock(
        head, erasures, key, place, terms, access, cut.basis.version(), cut.system_time, live_at, limit,
    )
}

/// Lineage erase observations for one table on the held head.
pub struct RangeErasures<'a> {
    order: &'a rtdb_fold_persisted::history::DbHead,
    table: &'a TableRef,
    masks: Arc<LineageErasures>,
    from: Version,
}

impl<'a> RangeErasures<'a> {
    /// For a page that tells of the versions from `from` on. A head whose masks left rows of a later erase of the table in the
    /// ledger refuses: its caller reads them first ([`CapturedHead::telling`]).
    pub fn new(head: &CapturedHead, order: &'a rtdb_fold_persisted::history::DbHead, table: &'a TableRef, from: u64) -> Result<Self> {
        let erasures = Self { order, table, masks: rtdb_fold_persisted::read::masks(head.fold()), from: Version(from) };
        erasures.named_rows().map_err(|left| rtdb_domain::errors::erases_not_known(format_args!(
            "the page asks for the rows that the erase at {} took, and its head left them in the ledger", left.position,
        )))?;
        Ok(erasures)
    }

    fn named_rows(&self) -> std::result::Result<Option<&BTreeMap<Iid, RowBoundaries>>, LeftInLedger> {
        self.masks.named_rows(self.table, |left| self.order.left_erase_since(left, self.from))
    }

    fn line(&self, boundary: &rtdb_fold_core::erasure::LedgerBoundary) -> EraseLine {
        EraseLine::of_issuer(boundary.issuer, self.order.head().basis.database_id())
    }

    /// Whose log recorded the erase event that a row holds at `at`. A fork that filters its parent keeps the events of the
    /// shared history, and their batches name labels only for the rows that it still holds.
    pub fn line_at(&self, at: u64) -> EraseLine {
        EraseLine::of_position(at, self.order.ancestors().first().map(|parent| parent.forked_at))
    }

    /// Each erased row with the receiving version. [`Self::new`] refused where a row that the page tells of is not among them.
    pub fn boundaries(&self, range: std::ops::RangeInclusive<Iid>) -> impl Iterator<Item = (Iid, u64, EraseLine)> + '_ {
        self.named_rows().ok().flatten().into_iter().flat_map(move |entries| entries.range(range.clone())).flat_map(move |(&iid, boundaries)| {
            boundaries.iter().filter_map(move |boundary| {
                self.order.erase_on_history(boundary.issuer, boundary.version.0).map(|at| (iid, at.0, self.line(boundary)))
            })
        })
    }

    /// The closings that may reach the table ([`rtdb_fold_persisted::history::DbHead::closings_reaching`]).
    pub fn closings(&self, asked: impl Fn(u64) -> bool) -> impl Iterator<Item = u64> {
        self.order.closings_reaching(&self.masks, self.table, asked)
    }

    /// The receiving version and whether a surviving image must follow the erase notification.
    pub fn boundaries_of(&self, iid: Iid) -> impl Iterator<Item = (u64, bool, EraseLine)> + '_ {
        self.named_rows().ok().flatten().and_then(|boundaries| boundaries.get(&iid)).into_iter().flatten()
            .filter_map(move |boundary| {
                let at = self.order.erase_on_history(boundary.issuer, boundary.version.0)?;
                let has_image = self.notice_image(boundary);
                Some((at.0, has_image, self.line(boundary)))
            })
    }

    fn notice_image(&self, boundary: &rtdb_fold_core::erasure::LedgerBoundary) -> bool {
        use rtdb_fold_core::erasure::LedgerTarget;

        step::notice_has_image(
            matches!(&boundary.target, LedgerTarget::Exact(_)),
            step::issued_here(boundary.issuer, self.order.head().basis.database_id()),
            self.order.shared_ancestor_through(boundary.issuer), boundary.version.0,
        )
    }

    pub fn hides(&self, event: &StoredEvent) -> bool { self.slot(event).is_some() }

    /// What the current masks leave in place of `event`.
    pub fn slot(&self, event: &StoredEvent) -> Option<Slot> {
        rtdb_fold_persisted::erasure::stored_event_slot(&self.masks, self.table, event)
    }

    /// Every slice of valid time a key's puts still hold at an erase's cut, under the current masks.
    /// A delete or a masked version covers its own slice and leaves the older versions beside it.
    pub(crate) fn surviving<'e>(
        &self, events: &'e [StoredEvent], in_cut: impl Fn(&StoredEvent) -> bool,
    ) -> Vec<(ValidTime, &'e StoredEvent)> {
        let erased_from = SeenRangeErase::of(events);
        surviving_slices(events.iter().filter(|event| in_cut(event)).map(|event| erased_from.judged(event, self.slot(event))))
    }
}

/// The newest erase encountered in one key's history.
#[derive(Default)]
pub struct SeenRangeErase(NewestEvent);

impl SeenRangeErase {
    fn of(events: &[StoredEvent]) -> Self {
        let mut seen = Self::default();
        for event in events.iter().filter(|event| matches!(event.operation, StoredOperation::Erase)) {
            seen.observe(event);
        }
        seen
    }

    /// One version under the newest erase of its key and under its own mask, `slot`.
    fn judged<'e>(&self, event: &'e StoredEvent, slot: Option<Slot>) -> ErasedEdit<&'e StoredEvent> {
        ErasedEdit {
            valid: crate::stored_event::valid_slice(event.valid_time),
            gone: slot == Some(Slot::Erased) || self.covers(event),
            masked: slot.is_some(),
            put: matches!(event.operation, StoredOperation::Put(_)),
            image: event,
        }
    }

    pub fn observe(&mut self, event: &StoredEvent) {
        self.0 = self.0.shown(event.header().precedence());
    }

    pub fn covers(&self, event: &StoredEvent) -> bool {
        self.0.covers(event.header().precedence())
    }
}

/// Resolves a read's position within the published history window.
pub async fn adapter_read_cut(head: &CapturedHead, storage: &DatabaseFiles, at: Option<u64>) -> Result<Cut> {
    use rtdb_history::attachment::read_selector::ReadSelector;
    let selector = match step::asked(at) {
        Asked::Latest => ReadSelector::latest(),
        Asked::Exact(position) => ReadSelector::exact(Basis::new(head.cut().basis.database_id(), position)),
    };
    super::read_capture::resolve(head, storage, selector).await.map(|cut| Cut {
        basis: cut.basis,
        system_time: Timestamp(step::cut_time(cut.recorded_time.map(|time| time.0))),
    }).map_err(|error| {
        if step::cut_retired(at, error.code.name == rtdb_value::error::HISTORY_WINDOW) {
            Anomaly::from_code(rtdb_fold_contract::errors::CUT_RETIRED, "The requested cut is below the published history floor")
        } else {
            error
        }
    })
}

impl CapturedHead {
    /// The put of one row's newest-first history visible at `at` under this head's masks.
    /// A masked version still covers every earlier version over its own valid-time slice.
    pub fn visible_event<'e>(
        &self, table: &TableRef, events: &'e [rtdb_format::event::StoredEvent], at: rtdb_value::timestamp::Timestamp,
    ) -> Option<&'e rtdb_format::event::StoredEvent> {
        visible(events, at, |event| {
            rtdb_fold_persisted::erasure::stored_event_slot(self.fold().snapshot().lineage_erasures(), table, event)
        })
    }
}

/// The put visible at `at` in a newest-first history: the newest version that still holds that instant after every erase
/// ([`ErasedEdit::holds`]), if it shows its image. An erase above the cut counts too.
pub fn visible(
    events: &[StoredEvent], at: Timestamp, slot: impl Fn(&StoredEvent) -> Option<Slot>,
) -> Option<&StoredEvent> {
    let erased_from = SeenRangeErase::of(events);
    events.iter()
        .filter(|event| event.system_from <= at && event.valid_time.contains(at))
        .map(|event| erased_from.judged(event, slot(event)))
        .find_map(|edit| edit.holds().map(|shown| shown.then_some(edit.image)))?
}

#[cfg(test)]
mod tests {
    use rtdb_value::time::Interval;

    use super::*;

    fn event(system_from: i64, operation: StoredOperation) -> StoredEvent {
        StoredEvent {
            position: None, origin: None, entity_key: None, iid: Iid::MIN, system_from: Timestamp(system_from),
            commit_position: 0, valid_time: Interval::new(Timestamp(system_from), Timestamp::MAX).unwrap(), operation,
            recency: None,
        }
    }

    #[tokio::test]
    async fn exact_typed_reads_preserve_the_history_selectors_ahead_refusal() {
        let head = CapturedHead::empty_in_memory([1; 16]);
        let files = DatabaseFiles::from(Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(
            1 << 20, rtdb_effects::system::monotonic(),
        )));
        let ahead = head.cut().basis.position() + 1;
        assert_eq!(adapter_read_cut(&head, &files, Some(ahead)).await.unwrap_err(), rtdb_history::basis::basis_ahead());
    }

    #[test]
    fn retained_definitions_are_visible_only_on_their_own_database_line() {
        let table = TableRef::new("app", "records");
        let at = Basis::new([1; 16], 2);
        let head = rtdb_fold_persisted::history::DbHead::genesis(at.database_id())
            .advance(Cut { basis: at, system_time: Timestamp(10) }).unwrap()
            .define(table.clone(), Default::default(), Timestamp::MIN).unwrap();
        assert!(head.definition(&table, at).is_some());
        assert!(head.definition(&table, Basis::new([1; 16], 1)).is_none());
        let foreign = Basis::new([2; 16], 3);
        assert!(head.definition(&table, foreign).is_none());
        assert_eq!(head.require_applied(foreign).unwrap_err().code, rtdb_fold_persisted::errors::FOREIGN_BASIS);
        assert_eq!(head.require_applied(Basis::new([1; 16], 3)).unwrap_err().code, rtdb_fold_persisted::errors::UNKNOWN_BASIS);
    }

    #[test]
    fn an_erase_does_not_cover_a_later_commit_at_the_same_time() {
        use rtdb_storage_encoding::{position::TxId, time::EventPosition};

        let at = |version, ordinal, operation| StoredEvent {
            position: Some(EventPosition { transaction: TxId(version), ordinal }),
            ..event(10, operation)
        };
        let mut erase = SeenRangeErase::default();
        erase.observe(&at(2, 1, StoredOperation::Erase));
        assert!(erase.covers(&at(1, 2, StoredOperation::Put(Default::default()))));
        assert!(!erase.covers(&at(3, 0, StoredOperation::Put(Default::default()))));
    }

    #[test]
    fn a_key_reads_its_newest_version_at_the_cut_and_is_absent_once_erased_or_deleted() {
        let put = |time| event(time, StoredOperation::Put(Default::default()));
        let history = [put(30), event(20, StoredOperation::DELETE), put(10)];
        let at = |time| visible(&history, Timestamp(time), |_| None).map(|event| event.system_from);
        assert_eq!(at(15), Some(Timestamp(10)));
        assert_eq!(at(25), None, "deleted");
        assert_eq!(at(35), Some(Timestamp(30)));
        assert_eq!(visible(&history, Timestamp(35), |_| Some(Slot::Erased)), None, "hidden by the lineage's erase ledger");
        let erased = [event(40, StoredOperation::Erase), put(10)];
        assert_eq!(visible(&erased, Timestamp(45), |_| None), None, "an erase ends the history");
        assert_eq!(visible(&erased, Timestamp(25), |_| None), None, "an erase masks earlier versions even at a historical cut before it");
        let re_put = [put(50), event(40, StoredOperation::Erase), put(10)];
        assert_eq!(visible(&re_put, Timestamp(25), |_| None), None, "an erase hides puts before it when re-put later");
        assert_eq!(visible(&re_put, Timestamp(55), |_| None).map(|e| e.system_from), Some(Timestamp(50)));
    }

    #[test]
    fn a_masked_version_keeps_older_rows_hidden_only_in_its_own_valid_slice() {
        let put = |time| event(time, StoredOperation::Put(Default::default()));
        let recent = StoredEvent { valid_time: Interval::new(Timestamp(20), Timestamp(30)).unwrap(), ..put(20) };
        let history = [recent, put(10)];
        let mask = |event: &StoredEvent| (event.system_from == Timestamp(20)).then_some(Slot::Tombstone);
        assert_eq!(visible(&history, Timestamp(25), mask), None);
        assert_eq!(visible(&history, Timestamp(35), mask), Some(&history[1]));
    }

    #[tokio::test]
    async fn an_ordered_history_projects_a_persisted_redaction_without_opening_its_slice() -> Result<()> {
        let head = CapturedHead::empty_in_memory([1; 16]);
        let files = DatabaseFiles::from(Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(
            1 << 20, rtdb_effects::system::monotonic(),
        )));
        let table = TableRef::new("app", "records");
        let cut = Cut { system_time: Timestamp(35), ..head.cut() };
        let ordered = OrderedRanges::open(&head, &files, cut, &[&table]).await?;
        let redacted = StoredEvent { valid_time: Interval::from_micros(20, 30)?, ..event(20, StoredOperation::Redacted) };
        let older = event(10, StoredOperation::Put(Default::default()));
        let history = [redacted.clone(), older.clone()];
        assert_eq!(ordered.history(&table, &history, RowAccess::All), history);
        let restricted = ordered.history(&table, &history, RowAccess::Hidden);
        assert_eq!(restricted, [StoredEvent { operation: StoredOperation::DELETE, ..redacted }, older]);
        assert!(visible(&restricted, Timestamp(25), |_| None).is_none());
        assert_eq!(visible(&restricted, Timestamp(35), |_| None), Some(&restricted[1]));
        Ok(())
    }
}
