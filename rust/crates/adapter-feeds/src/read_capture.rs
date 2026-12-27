use rtdb_index_witness::witness::PlaceCensusHold;
use rtdb_typed_model::summary_witness::SummaryWitness;
use rtdb_typed_model::filter::WitnessSelection;
#[cfg(any(test, feature = "test-support"))]
use rtdb_unit_store::unit_store::UnitStore;
use std::{collections::BTreeSet, sync::Arc};

use rtdb_fold_core::erasure::EraseBasis;
use rtdb_fold_persisted::read::{AdmittedCut, Read};
pub use rtdb_fold_persisted::read::{DatabaseCapture, ReadCut};
use rtdb_typed_engine::changes::feed_hold_step::{held, Held};
use rtdb_attachment::read_selector::{ReadPoint, ReadSelector};
use rtdb_fold_persisted::{HeadState, persisted::basis_ahead};
use rtdb_fold_persisted::persisted::{BasisRequest, open_basis};
use super::read_files::DatabaseFiles;
use crate::read_capture_step::{
    FloorAction, erasure_digest_matches, feed_hold_same_bound, floor_check_action,
    needs_left_rows_reload, needs_residency_load, pin_above_floor, pin_precedes_time,
    residency_within_budget,
};
use {rtdb_domain::cut_selection::FloorHeld, rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, ordered::StructFields, id::TableRef, coord::{Cut as Basis, TimedCut as Cut, Version}}};

/// A held head from which statements load their tables at the selected cut.
#[derive(Clone, Debug)]
pub struct CapturedHead(HeadState);

/// The owner registers and family mask held by the same admission.
#[derive(Clone, Debug)]
pub struct OwnerReadEvidence {
    owner: Arc<rtdb_fold_persisted::history::IndexHead>,
    masks: Vec<u64>,
}

impl OwnerReadEvidence {
    pub fn covers_at(&self, cut: Version) -> impl Iterator<Item = u64> {
        self.owner.edep_at(cut).into_iter().chain(self.mask_covers())
    }

    pub fn edep_at(&self, cut: Version) -> Result<Option<u64>> {
        Ok(self.covers_at(cut).max())
    }

    pub fn mask_covers(&self) -> impl Iterator<Item = u64> { self.masks.iter().copied() }

    /// The registers of a database that observed no version, for a source without a head.
    #[cfg(any(test, feature = "test-support"))]
    pub fn genesis() -> Self {
        Self { owner: Arc::clone(rtdb_fold_persisted::history::DbHead::genesis([1; 16]).index()), masks: Vec::new() }
    }
}


impl CapturedHead {
    /// The head's state: what a node that runs a shard of this database reads home's placement and roots from.
    pub fn state(&self) -> &HeadState { &self.0 }

    /// This head for a page that tells of the versions from `from` on, over the tables that `asked` takes. Where its masks left
    /// rows of an erase since then in the ledger, they are read first, for this page alone, and the second value holds their
    /// memory. A page without them would pass the erase, and its reader would keep the row. A ledger that cannot be read refuses
    /// `rtdb.erasure/erases-not-known`.
    pub(crate) async fn telling(
        &self, storage: &DatabaseFiles, asked: impl Fn(&TableRef) -> bool, from: u64,
    ) -> Result<(std::borrow::Cow<'_, Self>, Option<rtdb_fold_persisted::snapshot::LeftRows>)> {
        let mut left = self.0.tables_left_since(Version(from));
        left.retain(|table| asked(table));
        if !needs_left_rows_reload(left.len()) { return Ok((std::borrow::Cow::Borrowed(self), None)); }
        let (whole, rows) = self.0.whole(&left, storage.engine_files().read_memory()).await?;
        Ok((std::borrow::Cow::Owned(Self(whole.into_owned())), rows))
    }
}

/// The named hold of a feed, as one page finds it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FeedHold {
    Live(PlaceCensusHold),
    /// The name has no live hold, or not the one that the reader is bound to. That says nothing of the cursor, so the reader
    /// takes a new hold there.
    Lapsed,
    /// The cursor lies before `floor`, where the hold or the retained history starts.
    Before { floor: u64 },
}

fn resolve_feed_hold(
    name: &str, pin: Option<rtdb_history::history_pin::HistoryPinState>, after: u64,
    witnessed: rtdb_domain::lapse::WitnessedLower, floor: u64, bound: Option<&PlaceCensusHold>,
) -> FeedHold {
    let live = pin.filter(|pin| pin.holds(Some(witnessed)));
    let hold = rtdb_typed_engine::place_census::named_hold(name.to_owned(), live, Version(floor)).ok();
    let same = feed_hold_same_bound(bound.is_some(), hold.as_ref() == bound);
    match (held(after, floor, hold.as_ref().map(|hold| hold.from.0), same), hold) {
        (Held::Live, Some(hold)) => FeedHold::Live(hold),
        (Held::Before { floor }, _) => FeedHold::Before { floor },
        (Held::Lapsed, _) | (Held::Live, None) => FeedHold::Lapsed,
    }
}

#[cfg(test)]
#[test]
fn a_feed_hold_requires_its_cut_and_the_same_live_enrollment() {
    use rtdb_history::history_pin::HistoryPinState;
    use rtdb_value::timestamp::Timestamp;

    let pin = HistoryPinState { time: Timestamp(10), expires: Timestamp(20), at: Some(5), after: Some(3), cursor_started: None, class: rtdb_history::history_pin::PinClass::Read, settling: None, account: None };
    let lower = |micros| rtdb_domain::lapse::WitnessedLower::from_persisted_widened(Timestamp(micros));
    let resolve = |pin, cursor, seen| resolve_feed_hold("reader", pin, cursor, lower(seen), 2, None);
    let hold = resolve(Some(pin), 3, 19);
    assert!(matches!(hold, FeedHold::Live(_)));
    assert_eq!(resolve(Some(HistoryPinState { expires: Timestamp(25), ..pin }), 4, 20), hold);
    let replaced = resolve(Some(HistoryPinState { at: Some(7), ..pin }), 4, 19);
    assert!(matches!(replaced, FeedHold::Live(_)) && replaced != hold);
    for lapsed in [resolve(None, 3, 19), resolve(Some(pin), 3, 20), resolve(None, 2, 19)] {
        assert_eq!(lapsed, FeedHold::Lapsed, "no floor stands for a hold that is gone");
    }
    assert_eq!(resolve(Some(pin), 2, 19), FeedHold::Before { floor: 3 });
    for pin in [None, Some(pin)] {
        assert_eq!(resolve(pin, 1, 19), FeedHold::Before { floor: 2 }, "a new hold cannot reach the cursor either");
    }

    let FeedHold::Live(bound) = hold else { panic!("the hold is live") };
    let bound = |pin, cursor| resolve_feed_hold("reader", pin, cursor, lower(19), 2, Some(&bound));
    assert!(matches!(bound(Some(pin), 4), FeedHold::Live(_)));
    let replacement = HistoryPinState { at: Some(7), ..pin };
    assert_eq!(bound(Some(replacement), 4), FeedHold::Lapsed, "another enrollment under the name is not the reader's hold");
    assert_eq!(bound(Some(replacement), 2), FeedHold::Before { floor: 3 });
}

/// A head as its source holds it, before a read admission applied the family masks in force.
/// It answers where the head stands and what its catalog declares.
/// It opens no row: [`ReadAdmission::mask`](super::read::ReadAdmission::mask) and
/// [`ReadAdmission::admit_owner`](super::read::ReadAdmission::admit_owner) are the only ways to a [`CapturedHead`] outside this crate.
#[derive(Clone, Debug)]
pub struct UnopenedHead(CapturedHead);

impl From<HeadState> for UnopenedHead {
    fn from(head: HeadState) -> Self {
        Self(CapturedHead(head))
    }
}

/// An admitted head closed again, for an owner's admission to open it under the owner rule.
impl From<&CapturedHead> for UnopenedHead {
    fn from(head: &CapturedHead) -> Self {
        Self(head.clone())
    }
}

impl UnopenedHead {
    pub fn descent(&self) -> (&[rtdb_fold_core::ancestry::Ancestor], Option<[u8; 16]>) {
        let meta = &self.0.fold().meta;
        (meta.ancestors(), meta.succeeds_loss())
    }

    pub fn feed_window(&self, observed: u64) -> (u64, bool, bool) {
        let state = self.0.fold();
        (state.ordering_position(), state.meta.placed(), state.meta.restored_after(observed))
    }

    pub async fn feed_time(&self, storage: &DatabaseFiles, position: u64) -> Result<rtdb_value::timestamp::Timestamp> {
        crate::retained_batches::batch_clock(storage.recorded_time(&self.0, position).await, rtdb_value::timestamp::Timestamp::MIN)
    }

    pub fn router_rows_changed(&self, after: u64) -> bool {
        crate::read_progress::router_rows_changed(self.0.fold(), after)
    }

    pub async fn router_places(&self, storage: &DatabaseFiles, after: u64, through: u64) -> Result<BTreeSet<(TableRef, Vec<u8>)>> {
        rtdb_fold_persisted::router_rows::changed_router_places(
            self.0.fold(), storage.engine_files(), Version(after), self.0.cut(), Version(through),
        ).await
    }

    pub fn keyed_history(&self) -> (bool, bool) {
        let meta = &self.0.fold().meta;
        (meta.placed(), meta.index().addresses_signed_from().is_some())
    }

    pub async fn definition(&self, storage: &DatabaseFiles, table: &rtdb_typed_model::model::TableName) -> Result<rtdb_typed_model::model::Defined> {
        crate::feeds::read_definition(&self.0, storage, table).await
    }

    pub async fn feed_definition(
        &self, storage: &DatabaseFiles, table: &rtdb_typed_model::model::TableName, after: u64, inside: bool,
    ) -> Result<crate::feeds::FeedDefinition> {
        crate::feeds::read_applied_feed_definition(&self.0, storage, table, (after, inside)).await
    }

    pub fn place_row(&self, table: &rtdb_typed_model::model::TableName, key: &[u8]) -> Result<rtdb_domain::cell::Cell> {
        rtdb_tx::typed::placer::place_row(self.0.fold(), table, key)
    }


    pub fn cut(&self) -> Cut { self.0.cut() }

    /// The applied Home position, including control records beyond the row cut.
    pub fn applied_version(&self) -> Version { self.0.fold().applied_version() }

    /// The refusal of a read that must see `floor`, where the history of this head shows a restore that undid it.
    pub fn undone_floor(&self, floor: u64) -> Option<Anomaly> { self.0.fold().meta.undone_floor(floor) }

    pub fn contains_table(&self, table: &TableRef) -> bool { self.0.contains_table(table) }

    pub fn raised_floor(&self) -> Option<rtdb_fold_persisted::history::RaisedFloor> { self.0.raised_floor() }

    pub fn pins_before(&self, time: rtdb_value::timestamp::Timestamp) -> u64 { self.0.pins_before(time) }

    pub fn pin_register(
        &self, asked: &[rtdb_history::history_pin::PinAccountAsked], witnessed: rtdb_domain::lapse::WitnessedLower,
    ) -> rtdb_history::history_pin::PinRegister {
        self.0.pin_register(asked, witnessed)
    }

    pub fn named_feed_hold(
        &self, name: &str, after: u64, witnessed: rtdb_domain::lapse::WitnessedLower, bound: Option<&PlaceCensusHold>,
    ) -> FeedHold {
        self.0.named_feed_hold(name, after, witnessed, bound)
    }

    /// Whether this head reads the stored file or page view `file` for `table`. It opens no row.
    pub async fn reads_file(&self, table: &TableRef, file: &str) -> Result<bool> { self.0.fold().reads_file(table, file).await }

    /// The head for this crate's readers of registers, definitions and signed addresses, which hand on no row image.
    /// The shell gate names each of them.
    pub(crate) fn registers(&self) -> &CapturedHead { &self.0 }

    /// The head under the whole family closure `masks`.
    pub(crate) fn opened(&self, masks: &Arc<rtdb_fold_core::erasure::LineageErasures>) -> CapturedHead {
        CapturedHead(self.0.0.for_readers(Arc::clone(masks)))
    }

    /// The head under the family closure `masks` and the erases it folded itself (SHARD-v2 R52).
    pub(crate) fn opened_as_owner(&self, masks: &Arc<rtdb_fold_core::erasure::LineageErasures>) -> CapturedHead {
        let admitted = self.0.0.admit_lineage_erasures(masks);
        let masks = Arc::clone(admitted.snapshot().lineage_erasures());
        CapturedHead(admitted.for_readers(masks))
    }

    /// The head of a database that neither forks nor succeeds another, whose own folded erases are its whole family closure.
    pub(crate) fn opened_alone(&self) -> Option<CapturedHead> {
        let meta = &self.0.0.meta;
        let masks = Arc::clone(self.0.0.snapshot().lineage_erasures());
        (meta.ancestors().is_empty() && meta.succeeds_loss().is_none()).then(|| CapturedHead(self.0.0.for_readers(masks)))
    }

    /// The head with only the masks it held, for a test that reads below an admission.
    #[cfg(any(test, feature = "test-support"))]
    pub fn unmasked(&self) -> CapturedHead { self.0.clone() }
}

impl EraseBasis for UnopenedHead {
    fn erase_head(&self) -> (rtdb_value::coord::Cut, Option<rtdb_value::coord::Version>) { self.0.erase_head() }

    fn erase_masks(&self) -> Arc<rtdb_fold_core::erasure::LineageErasures> { self.0.erase_masks() }
}

/// A head as a read at one selected cut sees it ([`HeadState::read_at`]). Only [`CapturedHead::read_at`] makes one, and the
/// readers of rows at a cut take nothing else. So no read of an older cut sees held copies that became final after it.
#[derive(Clone, Debug)]
pub(crate) struct HeadAt<'a> {
    head: std::borrow::Cow<'a, CapturedHead>,
    cut: Cut,
}

impl std::ops::Deref for HeadAt<'_> {
    type Target = CapturedHead;

    fn deref(&self) -> &CapturedHead { &self.head }
}

impl HeadAt<'_> {
    /// The cut that is read. [`CapturedHead::cut`] is that of the head.
    pub(crate) fn selected(&self) -> Cut { self.cut }

    /// The same read with the files of `tables` open.
    pub(crate) async fn resident(self, tables: &BTreeSet<TableRef>) -> Result<Self> {
        if !needs_residency_load(self.fold().unresident(tables).len()) { return Ok(self); }
        let tables: Vec<_> = tables.iter().cloned().collect();
        let head = CapturedHead(self.fold().make_resident(&tables).await?);
        Ok(Self { head: std::borrow::Cow::Owned(head), cut: self.cut })
    }
}

/// The head a cut was admitted from, still under the masks of that admission.
impl From<&rtdb_fold_persisted::read::AdmittedCut> for CapturedHead {
    fn from(admitted: &rtdb_fold_persisted::read::AdmittedCut) -> Self {
        Self(admitted.head().clone())
    }
}

/// Production opens a head only through [`UnopenedHead`].
#[cfg(any(test, feature = "test-support"))]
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
        OwnerReadEvidence {
            owner: Arc::clone(self.0.meta.index()),
            masks: self.0.snapshot().lineage_erasures().admitted_custody_edeps().collect(),
        }
    }

    pub fn incarnation_at(&self, position: u64) -> u64 { self.0.meta.incarnation_at(position) }

    /// The head's keeper-witnessed lower bound on now ([`rtdb_fold_persisted::history::DbHead::witnessed_lo`]).
    pub fn witnessed_lo(&self) -> Option<rtdb_value::timestamp::Timestamp> { self.0.meta.witnessed_lo() }

    /// The order time of this head's answer at `cut`, whichever cut that is ([`ReadCut::order_time`]).
    pub fn order_time(&self, cut: Cut) -> Option<rtdb_value::order_time::OrderTime> {
        ReadCut::row_fold(&self.0, cut).order_time()
    }

    pub async fn live_witness(
        &self, storage: &DatabaseFiles, witness: &rtdb_index_witness::witness::WitnessEvidence<WitnessSelection, SummaryWitness>,
        scope: &rtdb_domain::scope::ScopeFilter, now: rtdb_value::timestamp::Timestamp,
    ) -> Result<rtdb_tx_contract::premises::LiveWitness> {
        let mut tables = vec![witness.selection().table.table_ref()];
        tables.extend(witness.footprint().memberships().map(|membership| membership.section.table.clone()));
        self.check_erasure_pending(self.cut(), &tables).await?;
        rtdb_tx::transact::live_witness(&self.0, storage.engine_files(), witness, scope, now).await
    }

    pub fn erasure_fingerprint(&self) -> [u8; 32] { self.0.erasure_fingerprint() }

    /// This head as a read at `cut` sees it.
    pub(crate) fn read_at(&self, cut: Cut) -> HeadAt<'_> {
        let head = match self.0.read_at(cut.basis.version()) {
            std::borrow::Cow::Borrowed(_) => std::borrow::Cow::Borrowed(self),
            std::borrow::Cow::Owned(head) => std::borrow::Cow::Owned(Self(head)),
        };
        HeadAt { head, cut }
    }

    pub fn check_not_undone(&self, position: u64) -> Result<()> {
        self.0.meta.check_not_undone(position)
    }

    /// How many pins (this database's backups) still hold history from before `time`, by the folded witness.
    pub fn pins_before(&self, time: rtdb_value::timestamp::Timestamp) -> u64 {
        self.0.meta.pins().filter(|(_, pin)| pin_precedes_time(pin.time.0, time.0)).count() as u64
    }

    /// The pin register (R45 `ReadPinRegister`): each class's budget and its live members, and each asked quota account's,
    /// at `witnessed`, a fresh keeper witness's lower bound, so a pin past its expiry is not counted though nothing folded
    /// its lapse.
    pub fn pin_register(
        &self, asked: &[rtdb_history::history_pin::PinAccountAsked], witnessed: rtdb_domain::lapse::WitnessedLower,
    ) -> rtdb_history::history_pin::PinRegister {
        self.0.meta.pin_register(asked, Some(witnessed))
    }

    /// Resolves the same named history hold as a place census, using this page's keeper time. A reader that began under a hold
    /// passes it as `bound`.
    pub fn named_feed_hold(
        &self, name: &str, after: u64, witnessed: rtdb_domain::lapse::WitnessedLower, bound: Option<&PlaceCensusHold>,
    ) -> FeedHold {
        let floor = self.history_floor();
        let pin = self.0.meta.pin(name).filter(|pin| pin_above_floor(pin.time.0, floor.0));
        resolve_feed_hold(name, pin, after, witnessed, self.floor_version().0, bound)
    }

    pub async fn exact(&self, storage: &DatabaseFiles, basis: Basis) -> Result<ReadCut> {
        exact(self, storage, basis).await
    }

    pub fn tables(&self) -> BTreeSet<TableRef> {
        self.0.snapshot().tables()
    }

    pub fn contains_table(&self, table: &TableRef) -> bool {
        self.0.snapshot().contains_table(table)
    }

    /// How `table`'s rows are keyed, which places a read's predicates bound it to; a table this head cannot key is
    /// home's, so a read of it is routed to home.
    pub fn row_iids(&self, table: &TableRef) -> rtdb_value::id::RowIids {
        self.0.snapshot().row_iids(table).unwrap_or_else(|_| {
            rtdb_value::id::RowIids::new(self.0.snapshot().iids(table), rtdb_value::id::PlacementClass::Home)
        })
    }

    pub fn all_tables(&self) -> Result<Vec<TableRef>> {
        all_tables(&self.0)
    }

    pub async fn check_erasure_pending(&self, cut: Cut, tables: &[TableRef]) -> Result<()> {
        rtdb_fold_persisted::read::check_erasure_pending(&self.0, cut.basis, tables).await
    }

    /// The put of one row's newest-first history visible at `at` under this head's masks.
    /// A masked version still covers every earlier version over its own valid-time slice.
    pub fn visible_event<'e>(
        &self, table: &TableRef, events: &'e [rtdb_format::event::StoredEvent], at: rtdb_value::timestamp::Timestamp,
    ) -> Option<&'e rtdb_format::event::StoredEvent> {
        crate::ordered_reads::visible(events, at, |event| {
            rtdb_fold_persisted::erasure::stored_event_slot(self.0.snapshot().lineage_erasures(), table, event)
        })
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

    /// The version below which this head keeps no history, zero before the first raise.
    pub fn floor_version(&self) -> Version { self.0.meta.floor_version() }

    pub async fn read(&self, cut: Cut, tables: &[TableRef]) -> Result<DatabaseRead> {
        read(&self.0, cut, tables).await
    }

    /// The empty head of `database`, born with no table, over a fresh in-memory store.
    #[cfg(any(test, feature = "test-support"))]
    pub fn empty_in_memory(database: [u8; 16]) -> Self {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        Self(empty_fold(database, &store))
    }
}

#[cfg(any(test, feature = "test-support"))]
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

impl EraseBasis for CapturedHead {
    fn erase_head(&self) -> (rtdb_value::coord::Cut, Option<rtdb_value::coord::Version>) {
        self.0.erase_head()
    }

    fn erase_masks(&self) -> std::sync::Arc<rtdb_fold_core::erasure::LineageErasures> {
        self.0.erase_masks()
    }
}

/// A database cut admitted by the cell's read law.
#[derive(Clone, Debug)]
pub struct DatabaseRead(Read);

impl From<Read> for DatabaseRead {
    fn from(read: Read) -> Self {
        Self(read)
    }
}

impl DatabaseRead {
    pub fn cut(&self) -> ReadCut {
        self.0.cut()
    }

    /// The database capture an execution engine reads.
    #[cfg(any(test, feature = "test-support"))]
    pub fn into_capture(self, storage: &DatabaseFiles) -> Result<DatabaseCapture> {
        DatabaseCapture::from_read(self.0, Arc::clone(storage.engine_files()))
    }

    pub fn tx_basis(&self) -> Option<rtdb_value::position::TransactionKey> {
        self.0.tx_basis()
    }

    pub fn contains_table(&self, table: &TableRef) -> bool {
        self.0.contains_table(table)
    }

    pub fn with_system_time_cap(self, cap: Option<rtdb_value::timestamp::Timestamp>) -> Result<Self> {
        self.0.with_system_time_cap(cap).map(Self)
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
    fn erase_head(&self) -> (rtdb_value::coord::Cut, Option<rtdb_value::coord::Version>) {
        self.0.erase_head()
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
    if residency_within_budget(loading, budget) { return Ok(()); }
    Err(rtdb_value::error::Anomaly::overloaded(rtdb_value::error::Overload::AwakeState,
        format!("A read that names no tables would load {loading} tables, over its residency budget of {budget}")))
}

/// The cut `selector` resolves against `head`, refused `rtdb/history-window` below `head`'s history floor.
/// A floor of the selector that a restore undid is refused with that restore. Below the selector's floor the cut is refused
/// `rtdb/basis-ahead` while `head` is below that floor, and otherwise [`snapshot_before_floor`].
/// `ReadPoint::Linearizable` is the head: the caller has already confirmed it.
pub async fn resolve(head: &CapturedHead, storage: &DatabaseFiles, selector: ReadSelector) -> Result<ReadCut> {
    open(head, storage, selector).await.map(|opened| {
        ReadCut::answered_by(head.fold(), opened.cut(), opened.recorded_time())
    })
}

async fn open<'a>(
    head: &'a CapturedHead, storage: &DatabaseFiles, selector: ReadSelector,
) -> Result<rtdb_history::basis::OpenedBasis<&'a HeadState>> {
    let request = match selector.point {
        ReadPoint::Head | ReadPoint::Linearizable => BasisRequest::Head,
        ReadPoint::Exact(basis) => {
            head.fold().meta.require_database_id(basis)?;
            BasisRequest::Exact(basis.version())
        }
        ReadPoint::AsOf(time) => BasisRequest::AsOf(time),
    };
    let opened = open_basis(
        head.fold(), storage.engine_files(), head.fold().basis_head(),
        request, Version(0), head.history_floor(), None, head.fold(),
    ).await?;
    if let Some(floor) = selector.floor {
        check_selector_floor(head, opened.cut(), floor)?;
    }
    Ok(opened)
}

fn floor_held_flags(checked: FloorHeld<Anomaly>) -> (bool, bool, bool, Option<Anomaly>) {
    match checked {
        FloorHeld::Held => (true, false, false, None),
        FloorHeld::Undone(err) => (false, true, false, Some(err)),
        FloorHeld::HeadBehind => (false, false, true, None),
        FloorHeld::AskedBefore => (false, false, false, None),
    }
}

fn check_selector_floor(head: &CapturedHead, cut: Basis, floor: Basis) -> Result<()> {
    head.fold().meta.require_database_id(floor)?;
    let (held, undone, behind, err) = floor_held_flags(
        head.fold().meta.floor_held(head.fold().applied_version().0, cut.position(), floor.position()),
    );
    match (floor_check_action(held, undone, behind), err) {
        (FloorAction::Allow, _) => Ok(()),
        (FloorAction::ReturnUndone, Some(err)) => Err(err),
        (FloorAction::ReturnBasisAhead, _) => Err(basis_ahead()),
        _ => Err(snapshot_before_floor(cut, floor)),
    }
}

/// The read asked for `asked`, before the `floor` that its session must see. Both are in the coordinates of the caller.
pub fn snapshot_before_floor(asked: Basis, floor: Basis) -> Anomaly {
    Anomaly::from_code(crate::errors::SNAPSHOT_BEFORE_FLOOR, "The snapshot is before a transaction that this session must see")
        .with_context("position", asked.position().into())
        .with_context("floor", floor.position().into())
        .with_remedy(rtdb_value::error::Remedy::CutBeforeFloor { floor: floor.position() })
}

pub async fn exact(head: &CapturedHead, storage: &DatabaseFiles, basis: Basis) -> Result<ReadCut> {
    resolve(head, storage, ReadSelector::exact(basis)).await
}

/// Resolve a seated writer's local cut under the current family masks when the database has predecessors.
pub async fn admit_local_write(
    committed: HeadState, writer: &rtdb_writer::WriterHandle, storage: &DatabaseFiles,
) -> Result<AdmittedCut> {
    let head = UnopenedHead::from(committed);
    let head = match head.opened_alone() {
        Some(head) => head,
        None => head.opened(&writer.read_masks().await?.0),
    };
    admit(&head, storage, ReadSelector::linearizable()).await
}

/// Stage 1 of staged capture (Pass J §3.1): resolves `selector` against `head` into a principal-free [`AdmittedCut`],
/// which a bound statement opens ([`rtdb_fold_persisted::read::AdmittedCut::open`]).
pub async fn admit(head: &CapturedHead, storage: &DatabaseFiles, selector: ReadSelector) -> Result<AdmittedCut> {
    AdmittedCut::from_basis(open(head, storage, selector).await?, selector.cap)
}

/// Opens a captured cut with the requested tables resident under the read law.
pub async fn read(head: &HeadState, cut: Cut, tables: &[TableRef]) -> Result<DatabaseRead> {
    rtdb_fold_persisted::read::open(head, cut, tables).await.map(DatabaseRead::from)
}

/// Checks that `actual` equals the ticket's committed `expected` erasure mask digest,
/// refusing `rtdb/erased-since-basis` on mismatch.
pub fn require_erasure_digest(actual: Option<[u8; 32]>, expected: [u8; 32]) -> Result<()> {
    if !erasure_digest_matches(actual.is_some(), actual == Some(expected)) {
        return Err(Anomaly::from_code(
            rtdb_fold_core::errors::ERASED_SINCE_BASIS,
            "An erasure committed since this analytical query's ticket was issued; re-open the query",
        ));
    }
    Ok(())
}

/// Stateless read-only cut-pinned analytical reader view (Passive Object).
///
/// Holds no writer tenure and no Logkeeper write seat. Executes cut-pinned reads directly
/// from shared sealed object storage (`UnitStore` + `rtdb-read-tiers`) under an isolated
/// analytical [`rtdb_budget::memory::MemoryBudget`], explicit [`rtdb_domain::scope::ScopeFilter`],
/// and pinned live erasure mask digest.
#[derive(Clone)]
pub struct StatelessAnalyticalReader {
    head: CapturedHead,
    storage: DatabaseFiles,
    cut: Cut,
    memory: Arc<rtdb_budget::memory::MemoryBudget>,
    reader_scope: rtdb_domain::scope::ScopeFilter,
    erase_mask_digest: [u8; 32],
}

impl StatelessAnalyticalReader {
    /// Opens a stateless analytical reader pinned to `cut` over `head` and isolated `storage`.
    ///
    /// Verifies that `cut` belongs to `head`'s database, is not inside an undone restore interval,
    /// and is retained above the history floor before pinning its live erasure mask digest.
    pub async fn open_at_cut(
        head: CapturedHead,
        storage: DatabaseFiles,
        cut: Cut,
        memory: Arc<rtdb_budget::memory::MemoryBudget>,
        reader_scope: rtdb_domain::scope::ScopeFilter,
    ) -> Result<Self> {
        head.fold().meta.require_database_id(cut.basis)?;
        head.check_not_undone(cut.basis.position())?;
        exact(&head, &storage, cut.basis).await?;
        let head = head.read_at(cut).head.into_owned();
        let erase_mask_digest = head.erasure_fingerprint();
        Ok(Self { head, storage, cut, memory, reader_scope, erase_mask_digest })
    }

    /// Constructs a stateless analytical reader directly at `head`'s already-admitted cut.
    pub fn from_head_cut(
        head: CapturedHead,
        storage: DatabaseFiles,
        memory: Arc<rtdb_budget::memory::MemoryBudget>,
        reader_scope: rtdb_domain::scope::ScopeFilter,
    ) -> Self {
        let cut = head.cut();
        let erase_mask_digest = head.erasure_fingerprint();
        Self { head, storage, cut, memory, reader_scope, erase_mask_digest }
    }

    pub fn database_id(&self) -> [u8; 16] { self.cut.basis.database_id() }
    pub fn cut(&self) -> Cut { self.cut }
    pub fn head(&self) -> &CapturedHead { &self.head }
    pub fn storage(&self) -> &DatabaseFiles { &self.storage }
    pub fn memory(&self) -> &Arc<rtdb_budget::memory::MemoryBudget> { &self.memory }
    pub fn reader_scope(&self) -> &rtdb_domain::scope::ScopeFilter { &self.reader_scope }
    pub fn reader_scope_digest(&self) -> [u8; 32] { self.reader_scope.read_fingerprint() }
    pub fn erase_mask_digest(&self) -> [u8; 32] { self.erase_mask_digest }

    /// Narrows this reader's `ScopeFilter` to `requested`, failing closed with
    /// `ForbiddenKind::OutOfScope` if any requested label is not covered by the admitted scope.
    pub fn with_narrowed_reader_scope(mut self, requested: &BTreeSet<Vec<u8>>) -> Result<Self> {
        self.reader_scope = self.reader_scope.narrow_to_read_labels(requested)?;
        Ok(self)
    }

    /// Refuses `rtdb/erased-since-basis` unless this reader's pinned erasure mask matches `expected`.
    pub fn require_erasure_digest(&self, expected: [u8; 32]) -> Result<()> {
        if !erasure_digest_matches(true, self.erase_mask_digest == expected) {
            return Err(Anomaly::from_code(
                rtdb_fold_core::errors::ERASED_SINCE_BASIS,
                "The analytical reader's erasure state no longer matches the ticket's committed erasure mask; re-open the query",
            ));
        }
        Ok(())
    }

    /// Allocates a read budget charged exclusively to this analytical reader's isolated memory budget.
    pub fn read_budget(&self) -> Result<super::read_files::ReadBudget> {
        self.storage.analytical_budget(&self.memory)
    }

    /// Reads point histories under this reader's pinned cut, isolated analytical memory budget, and scope.
    pub async fn point_histories(
        &self,
        entities: impl IntoIterator<Item = (TableRef, rtdb_value::id::Iid)>,
    ) -> Result<super::read_files::PointHistories> {
        self.storage
            .point_histories(&self.head, self.cut, entities, self.memory.limit_bytes() as u64, &self.reader_scope)
            .await
    }

    /// Typed refusal returned whenever a caller attempts a write or DML statement on a stateless analytical reader.
    pub fn refuse_write(&self) -> Anomaly {
        Anomaly::from_code(
            crate::errors::FOLLOWER_SOURCE,
            "Stateless analytical reader holds no writer tenure and refuses write statements",
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_head_opens_alone_only_without_a_fork_or_a_lost_predecessor() {
        let head = CapturedHead::empty_in_memory([1; 16]);
        assert!(UnopenedHead::from(&head).opened_alone().is_some());
        let successor = (**head.fold().meta).clone().succeeding_loss([2; 16]);
        assert!(successor.ancestors().is_empty(), "the lost predecessor is no ancestor");
        let successor = UnopenedHead::from(head.fold().clone().with_meta(Arc::new(successor)));
        assert!(successor.opened_alone().is_none());
    }

    #[test]
    fn owner_read_evidence_joins_the_mask_with_the_selected_cut() -> Result<()> {
        use rtdb_fold_persisted::history::DbHead;
        use rtdb_value::{coord::Version, timestamp::Timestamp};

        let database = [7; 16];
        let cut = |version| Cut { basis: Basis::new(database, version), system_time: Timestamp(version as i64) };
        let head = DbHead::genesis(database)
            .advance(cut(1))?.with_custody_edep(&test_cover(10))?
            .advance(cut(2))?.with_custody_edep(&test_cover(31))?;
        let admitted = OwnerReadEvidence { owner: Arc::clone(head.index()), masks: vec![test_cover(19).0] };
        assert_eq!(admitted.edep_at(Version(1))?, Some(test_cover(19).0));
        assert_eq!(admitted.edep_at(Version(2))?, Some(test_cover(31).0));
        Ok(())
    }


    #[test]
    fn a_read_that_names_no_tables_is_refused_past_its_residency_budget() {
        within_residency(2, 2).unwrap();
        let refused = within_residency(3, 2).unwrap_err();
        assert_eq!(refused.code.name, "rtdb/overloaded-awake-state");
        assert_eq!(refused.category(), rtdb_value::error::AnomalyCategory::Busy);
    }

    #[tokio::test]
    async fn stateless_analytical_reader_enforces_scope_erasure_mask_isolated_budget_and_read_only() -> Result<()> {
        use rtdb_budget::memory::MemoryBudget;
        use rtdb_fold_core::erasure::LineageErasures;
        use rtdb_fold_persisted::{PartitionState, live::TransactionBuffer, meta::BranchTable};
        use rtdb_format::event::StoredOperation;
        use rtdb_unit_store::cache::BufferPool;
        use {rtdb_domain::scope::{ScopeGrant, ScopeFilter, ScopeTagColumn}, rtdb_value::{ordered::StructFields, position::{TransactionKey, TxId}, time::Interval, timestamp::Timestamp, key_id::KeyId, value::Value}};

        let database = [9u8; 16];
        let base = CapturedHead::empty_in_memory(database);
        let rows = PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys())?;
        let table = TableRef::new("public", "events");
        let cut = Cut { basis: Basis::new(database, 1), system_time: Timestamp(100) };
        let valid = Interval::from_micros(200, 300)?;
        let mut batch = TransactionBuffer::new(
            rows.snapshot(),
            TransactionKey { tx_id: TxId(1), system_time: cut.system_time },
            MemoryBudget::new(1 << 20),
        )?;
        batch.put(
            table.clone(),
            StructFields::from([
                ("_id".into(), Value::I64(42)),
                ("label".into(), Value::Binary(vec![7])),
                (rtdb_typed_model::model::UNITS.into(), Value::list(vec![Value::Binary(b"tenant-u".to_vec())])),
            ]),
            valid,
        )?;
        let iid = batch.last_buffered_event(&table).unwrap().iid;
        rows.apply(&batch.stage()?)?;

        let meta = base
            .fold()
            .meta
            .advance(cut)?
            .define(
                table.clone(),
                BranchTable { visibility: Some(ScopeTagColumn { column: "label".into() }), ..BranchTable::default() },
                Timestamp::MIN,
            )?;
        let head_before_erase = CapturedHead::from(
            base.fold().clone().with_snapshot(rows.snapshot()).with_meta(Arc::new(meta.clone())),
        );
        let mut mask = LineageErasures::default();
        mask.close_units([KeyId::of(b"tenant-u").0], Timestamp(400));
        let head_after_erase = CapturedHead::from(
            base.fold()
                .clone()
                .with_snapshot(rows.snapshot())
                .with_meta(Arc::new(meta))
                .with_lineage_erasures(Arc::new(mask)),
        );

        let oltp_files = DatabaseFiles::from(Arc::new(BufferPool::in_memory(
            8 << 20,
            rtdb_effects::system::monotonic(),
        )));
        let analytical_files = oltp_files.isolated_for_analytics(2 << 20);
        let analytical_memory = MemoryBudget::new(512 << 10);
        let scope = ScopeFilter::scoped(ScopeGrant { read: BTreeSet::from([vec![7]]), ..ScopeGrant::default() });

        let reader = StatelessAnalyticalReader::open_at_cut(
            head_after_erase.clone(),
            analytical_files,
            cut,
            Arc::clone(&analytical_memory),
            scope,
        )
        .await?;

        assert_eq!(reader.database_id(), database);
        assert_eq!(reader.cut(), cut);
        assert_eq!(reader.erase_mask_digest(), head_after_erase.erasure_fingerprint());
        assert!(reader.require_erasure_digest(head_after_erase.erasure_fingerprint()).is_ok());

        // An erasure-mask mismatch refuses with ERASED_SINCE_BASIS.
        let mismatch = reader.require_erasure_digest(head_before_erase.erasure_fingerprint()).unwrap_err();
        assert_eq!(mismatch.code, rtdb_fold_core::errors::ERASED_SINCE_BASIS);

        // ScopeFilter + live erasure mask hide the closed unit as a delete for scoped readers.
        let histories = reader.point_histories([(table.clone(), iid)]).await?;
        let events = histories.point(&table, iid)?;
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].operation, StoredOperation::DELETE);

        // Isolated analytical MemoryBudget refuses over-budget reservations without touching OLTP pool.
        let mut budget = reader.read_budget()?;
        budget.charge(256 << 10)?;
        assert!(budget.charge(400 << 10).is_err());
        assert_eq!(oltp_files.pool_retained_bytes(), 0);

        // Writes are strictly refused with a typed Anomaly.
        let write_err = reader.refuse_write();
        assert_eq!(write_err.code, crate::errors::FOLLOWER_SOURCE);

        // Narrowing reader scope succeeds for a covered subset and refuses widening fail-closed.
        let covered = BTreeSet::from([vec![7]]);
        let narrowed = reader.clone().with_narrowed_reader_scope(&covered)?;
        assert_eq!(narrowed.reader_scope_digest(), reader.reader_scope_digest());
        let widened = BTreeSet::from([vec![7], vec![8]]);
        let widen_err = reader.with_narrowed_reader_scope(&widened).err().expect("a widened scope is refused");
        assert_eq!(
            widen_err.code.kind,
            rtdb_value::error::Kind::Forbidden(rtdb_value::error::ForbiddenKind::OutOfScope),
        );
        Ok(())
    }
}

#[cfg(test)]
fn test_cover(version: u64) -> rtdb_fold_persisted::history::custody_edep::CustodyEdep {
    use rtdb_fold_persisted::history::custody_edep::CustodyEdep;
    CustodyEdep(version)
}

/// One version of the database line for all witnesses on a feed page.
pub struct AdapterWitnessHead {
    head: CapturedHead,
    cut: Cut,
}



impl AdapterWitnessHead {
    pub fn at_time(head: CapturedHead, system_time: rtdb_value::timestamp::Timestamp) -> Self {
        Self { cut: Cut { system_time, ..head.cut() }, head }
    }

    pub fn captured(&self) -> &CapturedHead { &self.head }

    pub fn cut(&self) -> Cut { self.cut }

    pub fn lineage_keys(&self) -> &rtdb_keys::lineage::LineageKeys { self.head.state().snapshot().lineage_keys() }

    pub fn incarnation(&self) -> u64 { self.head.incarnation_at(self.cut.basis.position()) }

    pub fn check_answer_erasure(&self, erasure: &rtdb_typed_model::recorded_answer::AnswerErasure, at: rtdb_value::coord::Version) -> Result<()> {
        self.head.fold().check_answer_erasure(erasure, at)
    }
}

