use rtdb_typed::summary_witness::SummaryWitness;
use rtdb_typed::filter::WitnessSelection;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_fold_persisted::history::ShardPlacement;
use rtdb_format::log_record::shard::ShardId;
use std::{collections::BTreeSet, sync::Arc};

use rtdb_fold_core::erasure::{EraseBasis, EraseHead};
use rtdb_fold_persisted::read::{AdmittedCut, CapturePins, DatabaseCapture, Read, temporal_basis_for_read};
use super::read_selector::{ReadPoint, ReadSelector};
use rtdb_fold_persisted::{HeadState, persisted::basis_ahead};
use super::read_files::DatabaseFiles;
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, logical::LogicalType, ordered::StructFields, id::{Place, TableRef}, coord::{Cut as Basis, TimedCut as Cut, Version}};

/// A held head from which statements load their tables at the selected cut.
#[derive(Clone, Debug)]
pub struct CapturedHead(HeadState);

/// The owner registers and family mask held by the same admission.
#[derive(Clone, Debug)]
pub struct OwnerReadEvidence {
    placed_from: Option<u64>,
    owners: Vec<(Version, Arc<rtdb_fold_persisted::history::IndexHead>)>,
    masks: Vec<u64>,
}

impl OwnerReadEvidence {
    pub fn placed_at(&self, position: u64) -> bool {
        self.placed_from.is_some_and(|first| position >= first)
    }

    pub(crate) fn at_placement(mut self, placed_from: u64) -> Self {
        self.placed_from = (placed_from > 0).then_some(placed_from);
        self
    }

    pub fn covers_at(&self, cut: Version) -> impl Iterator<Item = u64> {
        self.owners.iter().filter(move |(first, _)| *first <= cut)
            .filter_map(move |(_, owner)| owner.edep_at(cut)).chain(self.mask_covers())
    }

    pub fn edep_at(&self, cut: Version) -> Result<Option<u64>> {
        Ok(self.covers_at(cut).max())
    }

    pub(crate) fn join(mut self, other: Self) -> Self {
        self.placed_from = self.placed_from.into_iter().chain(other.placed_from).min();
        self.owners.extend(other.owners);
        self.masks.extend(other.masks);
        self
    }

    pub fn mask_covers(&self) -> impl Iterator<Item = u64> { self.masks.iter().copied() }
}

/// Record a pinned owner's state before consuming any of its sections.
pub(crate) fn observe_pinned_edep(
    report: &rtdb_typed::read::ReadReport, pin: &rtdb_shard::PinnedCut,
) -> Result<()> {
    report.observe_placed_edep(pin.erasure_dependency()?)
}

impl CapturedHead {
    /// The head's state: what a node that runs a shard of this database reads home's placement and roots from.
    pub fn state(&self) -> &HeadState { &self.0 }
}

fn resolve_feed_hold(
    name: &str, pin: Option<rtdb_history::history_pin::HistoryPinState>, after: u64,
    witnessed: rtdb_value::timestamp::Timestamp, floor: u64,
) -> Result<rtdb_index::witness::PlaceCensusHold> {
    let expired = |floor: u64| Anomaly::from_code(rtdb_writer::errors::CUT_RETIRED, "The feed needs its live named history hold")
        .with_context("position", floor.into());
    let live = pin.filter(|pin| pin.holds(Some(witnessed)));
    let hold = rtdb_typed::place_census::named_hold(name.to_owned(), live, rtdb_value::coord::Version(floor))
        .map_err(|_| expired(floor))?;
    if after < hold.from.0 {
        return Err(expired(hold.from.0));
    }
    Ok(hold)
}

#[cfg(test)]
#[test]
fn a_feed_hold_requires_its_cut_and_the_same_live_enrollment() {
    use rtdb_history::history_pin::HistoryPinState;
    use rtdb_value::timestamp::Timestamp;

    let pin = HistoryPinState { time: Timestamp(10), expires: Timestamp(20), at: Some(5), after: Some(3), cursor_started: None };
    let resolve = |pin, cursor, seen| resolve_feed_hold("reader", pin, cursor, Timestamp(seen), 2);
    let hold = resolve(Some(pin), 3, 19).unwrap();
    assert_eq!(resolve(Some(HistoryPinState { expires: Timestamp(25), ..pin }), 4, 20).unwrap(), hold);
    assert_ne!(resolve(Some(HistoryPinState { at: Some(7), ..pin }), 4, 19).unwrap(), hold);
    for failure in [resolve(None, 3, 19), resolve(Some(pin), 2, 19), resolve(Some(pin), 3, 20)] {
        assert_eq!(failure.unwrap_err().code, rtdb_writer::errors::CUT_RETIRED);
    }
}

impl From<HeadState> for CapturedHead {
    fn from(head: HeadState) -> Self {
        Self(head)
    }
}

impl CapturedHead {
    pub(crate) fn fold(&self) -> &HeadState {
        &self.0
    }

    pub fn cut(&self) -> Cut {
        self.0.cut()
    }

    pub fn owner_read_evidence(&self) -> OwnerReadEvidence {
        self.owner_read_evidence_from(Some(Version(0)))
    }

    /// The owner register contributes once the delivered window reaches this owner.
    /// The mask still contributes if this scan admitted it.
    pub(crate) fn owner_read_evidence_from(&self, first: Option<Version>) -> OwnerReadEvidence {
        let placed_from = self.shard_placement().mark_fold_state().placed_from();
        OwnerReadEvidence {
            placed_from: (placed_from > 0).then_some(placed_from),
            owners: first.into_iter().map(|version| (version, Arc::clone(self.0.meta.index()))).collect(),
            masks: self.0.snapshot().lineage_erasures().admitted_custody_edeps().collect(),
        }
    }

    pub fn incarnation_at(&self, position: u64) -> u64 { self.0.meta.incarnation_at(position) }

    pub async fn live_witness(
        &self, storage: &DatabaseFiles, witness: &rtdb_index::witness::WitnessEvidence<WitnessSelection, SummaryWitness>,
        scope: &rtdb_value::labels::ReaderScope, now: rtdb_value::timestamp::Timestamp,
    ) -> Result<rtdb_tx::transact::LiveWitness> {
        let mut tables = vec![witness.selection().table.table_ref()];
        tables.extend(witness.footprint().memberships().map(|membership| membership.section.table.clone()));
        self.check_erasure_pending(self.cut(), &tables).await?;
        rtdb_tx::transact::live_witness(&self.0, storage.engine_files(), witness, scope, now).await
    }

    pub fn erasure_fingerprint(&self) -> [u8; 32] { self.0.erasure_fingerprint() }

    pub fn check_not_undone(&self, position: u64) -> Result<()> {
        self.0.meta.check_not_undone(position)
    }

    pub fn surviving_position_at(&self, position: u64, time: rtdb_value::timestamp::Timestamp) -> u64 {
        self.0.meta.surviving_position_at(position, time)
    }

    /// How many pins (this database's backups) still hold history from before `time`, by the folded witness.
    pub fn pins_before(&self, time: rtdb_value::timestamp::Timestamp) -> u64 {
        self.0.meta.pins().filter(|(_, pin)| pin.time < time).count() as u64
    }

    /// Resolves the same named history hold as a place census, using this page's keeper time.
    pub fn named_feed_hold(
        &self, name: &str, after: u64, witnessed: rtdb_value::timestamp::Timestamp,
    ) -> Result<rtdb_index::witness::PlaceCensusHold> {
        let floor = self.raised_floor().map_or(0, |floor| floor.position);
        let pin = self.0.meta.pin(name).filter(|pin| pin.time >= self.history_floor());
        resolve_feed_hold(name, pin, after, witnessed, floor)
    }

    pub fn census_register(&self) -> &rtdb_format::census::CensusRegister {
        self.0.meta.census_register()
    }

    pub fn census_register_at(&self, position: u64) -> &rtdb_format::census::CensusRegister {
        self.0.meta.census_register_at(position)
    }

    pub async fn exact(&self, storage: &DatabaseFiles, basis: Basis) -> Result<Cut> {
        exact(self, storage, basis).await
    }

    pub fn tables(&self) -> BTreeSet<TableRef> {
        self.0.snapshot().tables()
    }

    pub fn contains_table(&self, table: &TableRef) -> bool {
        self.0.snapshot().contains_table(table)
    }

    pub fn table_shape(&self, table: &TableRef) -> (Option<i32>, StructFields<LogicalType>) {
        let snapshot = self.0.snapshot();
        let oid = snapshot.table_entry(table).map(|entry| entry.oid as i32);
        (oid, snapshot.column_types(table))
    }

    /// How `table`'s rows are keyed, which places a read's predicates bound it to; a table this head cannot key is
    /// home's, so a read of it is routed to home.
    pub fn row_iids(&self, table: &TableRef) -> rtdb_value::id::RowIids {
        self.0.snapshot().row_iids(table).unwrap_or_else(|_| {
            rtdb_value::id::RowIids::new(self.0.snapshot().iids(table), rtdb_value::id::PlacementClass::Home)
        })
    }

    /// Owners that serve the requested places under this captured head.
    pub fn read_shards(&self, places: Option<&BTreeSet<Place>>) -> BTreeSet<ShardId> {
        rtdb_shard::Placement::new(self.shard_placement()).read_shards(places)
    }

    /// The placement this head folded: which shard owns each place.
    pub fn shard_placement(&self) -> &ShardPlacement {
        self.0.meta.shard_placement()
    }

    /// The shard roots this head's catalog lists: the second half of the one rule of adoption (SHARD-v2 R63,
    /// [`ShardPlacement::custody_at`]), a root of a shard's own above a `Place` having been written after its adoption.
    pub fn shard_roots(&self) -> &[rtdb_fold_persisted::catalog::ShardRoot] {
        self.0.catalog().shard_roots()
    }

    pub fn all_tables(&self) -> Result<Vec<TableRef>> {
        all_tables(&self.0)
    }

    pub async fn check_erasure_pending(&self, cut: Cut, tables: &[TableRef]) -> Result<()> {
        rtdb_fold_persisted::read::check_erasure_pending(&self.0, cut, tables).await
    }

    pub fn hides_stored_event(&self, table: &TableRef, event: &rtdb_format::event::StoredEvent) -> bool {
        rtdb_fold_persisted::snapshot::hides_stored_event(self.0.snapshot().lineage_erasures(), table, event)
    }

    pub fn restore_coverage(&self, through: u64) -> rtdb_fold_persisted::history::RestoreCoverage {
        self.0.meta.restore_coverage(through)
    }

    pub fn history_floor(&self) -> rtdb_value::timestamp::Timestamp {
        self.0.catalog().fold().read_floor()
    }

    /// The history floor raise this head folded, if any (`RaiseFloor`): its position and the time of its batch.
    pub fn raised_floor(&self) -> Option<rtdb_fold_persisted::history::RaisedFloor> {
        self.0.meta.raised_floor()
    }

    pub fn has_label_history(&self) -> bool {
        self.0.meta.has_visibility_history()
    }

    pub async fn read(&self, cut: Cut, tables: &[TableRef]) -> Result<DatabaseRead> {
        read(&self.0, cut, tables).await
    }

    /// The empty head of `database`, born with no table, over a fresh in-memory store.
    pub fn empty_in_memory(database: [u8; 16]) -> Self {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        Self(empty_fold(database, &store))
    }

    /// The read of `database`'s empty head at its own cut, over a fresh in-memory buffer pool.
    pub fn empty_capture(database: [u8; 16], monotonic: Arc<dyn rtdb_effects::Monotonic>) -> DatabaseCapture {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let head = empty_fold(database, &store);
        let read = rtdb_fold_persisted::read::read(&head, None, head.cut()).unwrap();
        DatabaseCapture::from_read(read, Arc::new(rtdb_unit_store::cache::BufferPool::new(store, 1 << 20, monotonic))).unwrap()
    }
}

fn empty_fold(database: [u8; 16], store: &Arc<UnitStore>) -> HeadState {
    let mut raw = [0u8; 32];
    raw[..16].copy_from_slice(&database);
    HeadState::empty(
        rtdb_value::coord::SpaceId(raw),
        rtdb_fold_persisted::history::DbHead::genesis(database),
        store,
        rtdb_fold_persisted::catalog::PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)),
        Default::default(),
        rtdb_keys::memory::lineage_keys(),
    )
}

/// The placement in which `shard` owns `ranges` and home the rest, as one placement record at version 1 sets it.
pub fn single_shard_placement(
    ranges: &[rtdb_format::log_record::shard::PlaceRange],
    shard: ShardId,
) -> ShardPlacement {
    rtdb_fold_persisted::history::DbHead::genesis([1; 16])
        .fold_shard_record(&rtdb_format::log_record::shard::ShardRecord::Place { places: ranges.to_vec(), shard, epoch: 1, seat: None }, 1)
        .unwrap()
        .shard_placement()
        .clone()
}

impl EraseBasis for CapturedHead {
    fn erase_position(&self) -> u64 {
        self.0.erase_position()
    }

    fn erase_masks(&self) -> std::sync::Arc<rtdb_fold_core::erasure::LineageErasures> {
        self.0.erase_masks()
    }
}

/// A database cut admitted by the cell's read law. A read across shards (SHARD-v1 §4) answers its erase basis and
/// catalog from its first part, and holds every part beside it.
#[derive(Clone, Debug)]
pub struct DatabaseRead(Read, Option<Arc<ShardParts>>);

/// The parts of a read across shards at one version: each shard's read at its own last batch at or below it.
#[derive(Clone, Debug)]
pub struct ShardParts {
    /// The read's version, with the latest system time any part reads at.
    pub cut: Cut,
    placement: ShardPlacement,
    pub reads: Vec<(ShardId, Read)>,
    /// Every owner's pin at the read's one cut, held while this read lives (SHARD-v2 ix-cut): a session write's read pins the
    /// owners it touches at its basis the way a statement's does. `None` for a read the cut could not be pinned for.
    pub pins: Option<CapturePins>,
}

impl ShardParts {
    /// The coordinate from which the installed shard runtime routes a write over this captured read.
    pub fn write_anchor(&self, places: Option<&BTreeSet<Place>>) -> Option<Place> {
        rtdb_shard::Placement::new(&self.placement).anchor_write(places).map(|route| route.anchor)
    }
}

impl From<Read> for DatabaseRead {
    fn from(read: Read) -> Self {
        Self(read, None)
    }
}

impl DatabaseRead {
    /// A read across shards at `cut` from each shard's admitted part, in shard order: it answers its erase basis and
    /// catalog from its first part, home's where the read touches home.
    pub(crate) fn sharded(cut: Cut, placement: ShardPlacement, parts: Vec<(ShardId, DatabaseRead)>, pins: Option<CapturePins>) -> Result<Self> {
        let reads: Vec<(ShardId, Read)> = parts.into_iter().map(|(shard, part)| (shard, part.0)).collect();
        let first = reads.first().map(|(_, read)| read.clone())
            .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::NO_PART, "A read across shards holds no part"))?;
        Ok(Self(first, Some(Arc::new(ShardParts { cut, placement, reads, pins }))))
    }

    pub fn cut(&self) -> Cut {
        self.1.as_ref().map_or_else(|| self.0.cut(), |parts| parts.cut)
    }

    /// The parts of a read across shards; `None` at one shard, whose read is today's single partition.
    pub fn shard_parts(&self) -> Option<&ShardParts> {
        self.1.as_deref()
    }

    /// `shard`'s part of a read across shards as a read of its own, which a write placed on `shard` resolves against
    /// (SHARD-v1 §3, §4); `None` where the read holds no part of `shard`. A read of one shard is its own part.
    pub fn shard_part(&self, shard: ShardId) -> Option<DatabaseRead> {
        match &self.1 {
            None => (shard == ShardId::HOME).then(|| Self(self.0.clone(), None)),
            Some(parts) => parts.reads.iter().find(|(owner, _)| *owner == shard).map(|(_, read)| Self(read.clone(), None)),
        }
    }

    /// This read with `shard`'s part replaced by `read`: a write's own writes over the one part it resolves on, beside
    /// every other shard's part at the same version. A read of one shard becomes `read`.
    pub fn with_shard_part(self, shard: ShardId, read: Read) -> Result<Self> {
        let Some(parts) = self.1 else { return Ok(Self(read, None)) };
        let ShardParts { cut, placement, mut reads, pins } = Arc::unwrap_or_clone(parts);
        let part = reads.iter_mut().find(|(owner, _)| *owner == shard)
            .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::NO_PART, "A read across shards holds no part of the write's shard"))?;
        part.1 = read;
        let first = reads.first().map(|(_, read)| read.clone())
            .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::NO_PART, "A read across shards holds no part"))?;
        Ok(Self(first, Some(Arc::new(ShardParts { cut, placement, reads, pins }))))
    }

    /// The read a session write resolves against as one read across shards (SHARD-v1 §4, §6.2): every part at the
    /// read's version; `None` at one shard, whose write resolves against [`Self::into_engine_read`].
    pub fn shard_base(&self) -> Option<rtdb_tx::resolution::ShardBase> {
        let parts = self.1.as_deref()?;
        Some(rtdb_tx::resolution::ShardBase { cut: parts.cut, placement: parts.placement.clone(), parts: parts.reads.clone(), pins: parts.pins.clone() })
    }

    /// The read across shards `base` holds: a session write's parts with its own writes over each, which a read inside
    /// the write reads.
    pub fn across(base: rtdb_tx::resolution::ShardBase) -> Result<Self> {
        let rtdb_tx::resolution::ShardBase { cut, placement, parts, pins } = base;
        Self::sharded(cut, placement, parts.into_iter().map(|(shard, read)| (shard, Self::from(read))).collect(), pins)
    }

    /// The database capture an execution engine reads (Pass J D4): today's one partition at one shard, and across
    /// shards each shard's part serving the rows that shard owns, one partition per share, so no row is read twice
    /// where a split left one file in two catalogs; the version `v_r` stays the one this read fixed.
    pub fn into_capture(self, storage: &DatabaseFiles) -> Result<DatabaseCapture> {
        let files = Arc::clone(storage.engine_files());
        match self.1 {
            None => DatabaseCapture::from_read(self.0, files),
            Some(parts) => {
                let ShardParts { cut, placement, reads, pins } = Arc::unwrap_or_clone(parts);
                let basis = temporal_basis_for_read(&self.0)?;
                DatabaseCapture::from_sharded(cut, basis, None, &placement, reads, files, pins.as_ref())
            }
        }
    }

    pub fn tx_basis(&self) -> Option<rtdb_value::position::TransactionKey> {
        self.0.tx_basis()
    }

    pub fn contains_table(&self, table: &TableRef) -> bool {
        self.0.contains_table(table)
    }

    pub fn with_system_time_cap(self, cap: Option<rtdb_value::timestamp::Timestamp>) -> Result<Self> {
        let parts = match self.1 {
            None => None,
            Some(parts) => {
                let ShardParts { cut, placement, reads, pins } = Arc::unwrap_or_clone(parts);
                let reads = reads.into_iter().map(|(shard, read)| Ok((shard, read.with_system_time_cap(cap)?)))
                    .collect::<Result<Vec<_>>>()?;
                Some(Arc::new(ShardParts { cut, placement, reads, pins }))
            }
        };
        Ok(Self(self.0.with_system_time_cap(cap)?, parts))
    }

    /// Retains the admitted read when passing it into an execution engine.
    pub fn engine_read(&self) -> &Read {
        &self.0
    }

    pub fn into_engine_read(self) -> Read {
        self.0
    }
}

impl EraseBasis for DatabaseRead {
    fn erase_position(&self) -> u64 {
        self.0.erase_position()
    }

    fn erase_masks(&self) -> std::sync::Arc<rtdb_fold_core::erasure::LineageErasures> {
        self.0.erase_masks()
    }
}

/// The most tables a read that cannot name its tables loads beyond those already resident.
const UNKNOWN_RESIDENCY_TABLES: usize = 64;

fn all_tables(head: &HeadState) -> Result<Vec<TableRef>> {
    let tables: Vec<TableRef> = head.catalog().tables().cloned().collect();
    within_residency(tables.iter().filter(|table| !head.catalog().is_resident(table)).count(), UNKNOWN_RESIDENCY_TABLES)?;
    Ok(tables)
}

fn within_residency(loading: usize, budget: usize) -> Result<()> {
    if loading <= budget { return Ok(()); }
    Err(rtdb_value::error::Anomaly::overloaded(rtdb_value::error::Overload::AwakeState,
        format!("A read that names no tables would load {loading} tables, over its residency budget of {budget}")))
}

/// The cut `selector` resolves against `head`, refused `rtdb/basis-ahead` if `floor` exceeds the resolved point
/// and `rtdb/history-window` below `head`'s history floor.
/// `ReadPoint::Linearizable` is the head: the caller has already confirmed it.
pub async fn resolve(head: &CapturedHead, storage: &DatabaseFiles, selector: ReadSelector) -> Result<Cut> {
    let cut = select(head, storage, selector).await?;
    let floor = head.history_floor();
    rtdb_fold_persisted::read::within_floor(cut, floor)?;
    if let Some(cap) = selector.cap {
        rtdb_fold_persisted::read::within_floor(Cut { basis: cut.basis, system_time: cap }, floor)?;
    }
    Ok(cut)
}

async fn select(head: &CapturedHead, storage: &DatabaseFiles, selector: ReadSelector) -> Result<Cut> {
    let current = head.cut();
    let resolved = match selector.point {
        ReadPoint::Head | ReadPoint::Linearizable => current,
        ReadPoint::Exact(basis) => exact(head, storage, basis).await?,
        ReadPoint::AsOf(time) => {
            if time >= current.system_time {
                current
            } else {
                let position = storage.batch_at(head, time).await?;
                let position = head.surviving_position_at(position, time);
                exact(head, storage, Basis::new(current.basis.database_id(), position)).await?
            }
        }
    };
    if let Some(floor) = selector.floor {
        require_database_id(current, floor)?;
        if floor > resolved.basis {
            return Err(basis_ahead());
        }
    }
    Ok(resolved)
}

pub async fn exact(head: &CapturedHead, storage: &DatabaseFiles, basis: Basis) -> Result<Cut> {
    let current = head.cut();
    require_database_id(current, basis)?;
    head.check_not_undone(basis.position())?;
    head.fold().meta.check_retained_version(basis.version())?;
    if basis > current.basis {
        if head.fold().meta.restores().iter().any(|restore| restore.at == basis.position())
            && basis.position() <= head.fold().catalog().at().0
        {
            let system_time = storage.recorded_time(head, basis.position()).await?.unwrap_or(rtdb_value::timestamp::Timestamp::MIN);
            return Ok(Cut { basis, system_time });
        }
        return Err(basis_ahead());
    }
    if basis == current.basis { return Ok(current); }
    Ok(Cut { basis, system_time: storage.batch_time(head, basis.position()).await? })
}

/// Stage 1 of staged capture (Pass J §3.1): resolves `selector` against `head` into a principal-free [`AdmittedCut`],
/// which a bound statement opens ([`rtdb_fold_persisted::read::AdmittedRead::open`]).
pub async fn admit(head: &CapturedHead, storage: &DatabaseFiles, selector: ReadSelector) -> Result<AdmittedCut> {
    let cut = resolve(head, storage, selector).await?;
    AdmittedCut::from_head(head.fold().clone(), cut, selector.cap)
}

/// `cut` of `head`, already resolved and gated, admitted for its statements to open.
pub fn admit_cut(head: &CapturedHead, cut: Cut) -> Result<AdmittedCut> {
    AdmittedCut::from_head(head.fold().clone(), cut, None)
}

/// Opens a captured cut with the requested tables resident under the read law.
pub async fn read(head: &HeadState, cut: Cut, tables: &[TableRef]) -> Result<DatabaseRead> {
    rtdb_fold_persisted::read::open(head, cut, tables).await.map(DatabaseRead::from)
}

fn require_database_id(head: Cut, basis: Basis) -> Result<()> {
    if basis.database_id() != head.basis.database_id() {
        return Err(Anomaly::from_code(rtdb_fold_persisted::errors::FOREIGN_BASIS, "The basis belongs to another database id"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn owner_read_evidence_joins_the_mask_with_the_selected_cut() -> Result<()> {
        use rtdb_fold_persisted::history::DbHead;
        use rtdb_value::{coord::Version, timestamp::Timestamp};

        let database = [7; 16];
        let cut = |version| Cut { basis: Basis::new(database, version), system_time: Timestamp(version as i64) };
        let head = DbHead::genesis(database)
            .advance(cut(1))?.with_custody_edep(&test_cover(10))?
            .advance(cut(2))?.with_custody_edep(&test_cover(31))?;
        let admitted = OwnerReadEvidence { placed_from: None, owners: vec![(Version(0), Arc::clone(head.index()))], masks: vec![test_cover(19).0] };
        assert_eq!(admitted.edep_at(Version(1))?, Some(test_cover(19).0));
        assert_eq!(admitted.edep_at(Version(2))?, Some(test_cover(31).0));
        Ok(())
    }

    #[test]
    fn merged_change_evidence_uses_each_owners_register_at_the_delivered_position() -> Result<()> {
        use rtdb_fold_persisted::history::DbHead;
        use rtdb_value::{coord::Version, timestamp::Timestamp};

        let owner = |database, position, stamp| {
            let cut = Cut { basis: Basis::new(database, position), system_time: Timestamp(position as i64) };
            DbHead::genesis(database).advance(cut)?.with_custody_edep(&test_cover(stamp))
        };
        let one = owner([1; 16], 4, 17)?;
        let two = owner([2; 16], 6, 32)?;
        let read = OwnerReadEvidence { placed_from: None, owners: vec![(Version(0), Arc::clone(one.index()))], masks: Vec::new() }
            .join(OwnerReadEvidence { placed_from: None, owners: vec![(Version(8), Arc::clone(two.index()))], masks: vec![test_cover(13).0] });
        assert_eq!(read.edep_at(Version(3))?, Some(test_cover(13).0));
        assert_eq!(read.edep_at(Version(4))?, Some(test_cover(17).0));
        assert_eq!(read.edep_at(Version(7))?, Some(test_cover(17).0));
        assert_eq!(read.edep_at(Version(8))?, Some(test_cover(32).0));
        Ok(())
    }

    #[test]
    fn a_read_that_names_no_tables_is_refused_past_its_residency_budget() {
        within_residency(2, 2).unwrap();
        let refused = within_residency(3, 2).unwrap_err();
        assert_eq!(refused.code.name, "rtdb/overloaded-awake-state");
        assert_eq!(refused.category(), rtdb_value::error::AnomalyCategory::Busy);
    }
}

#[cfg(test)]
fn test_cover(version: u64) -> rtdb_fold_persisted::history::custody_edep::CustodyEdep {
    use rtdb_fold_persisted::history::custody_edep::CustodyEdep;
    CustodyEdep(version)
}
