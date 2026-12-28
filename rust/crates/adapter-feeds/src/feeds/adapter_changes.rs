//! The touches the adapter's change feed selects from: each applied batch's writes and erases of a typed table's rows,
//! by position (`dev/architecture/transaction.md`). A put carries its stored cells and valid time, which the feed reads
//! under the table's definition.
//!
//! Row events use their recorded versions. An erase in the lineage's ledgers touches each named key at its version on the receiving history,
//! and the puts any erase hides are never delivered. An erase that hides every put of its key is delivered without the
//! key's bytes, which no erased version is read for: as the erase of a requested range of that one key, or as the erase
//! of a wider requested range with the keys it still holds put again beside it. Exact version erasures of a named key
//! deliver the key's surviving point image as a put at the erasing commit. An erase that leaves no label of a row a
//! label-scoped reader may hold ends that reader's feed. Otherwise it admits only the
//! touches the rtdb.v1 feed would show it, and custody withholds every touch from it while the database holds custody
//! groups. A cursor at or inside a restore's undone interval reads the restore's marker, and a page stops at the next
//! restore's position, as `Lineage::feed_bound` decides. At the cap the reader goes on without a rebuild, so there the
//! marker is given only if no erase of the interval removed a row it may hold ([`PastRestore`]): otherwise the feed
//! ends. An end says why to a reader of every row alone ([`feed_end`]), and names the newest restore whose record lies at or below
//! its position, as `Lineage::restore_coverage` decides.

use rtdb_value::error::public;
use std::{collections::{BTreeMap, BTreeSet}, ops::Bound, sync::Arc};

use rtdb_format::event::{ChangeEventOrder, StoredEvent, StoredOperation, change_event_key, is_exact_image_change_key, is_writer_change_key, writer_change_key};
use rtdb_fold_persisted::persisted::{FeedWindow, PageRows, feed_iid_bounds, feed_put_key};
use rtdb_fold_persisted::{history::{AddressCoverage, IndexHead, NamedLine}, sections::{KeyedRowAddress, RowAddress, RowAddresses, RowSlot}};
use super::{clear_history::{Entry, Leaves, is_clear}, cursor_expired, definitions::add_schema_touches, events::{Access, EventPosition, Marker, admits_reader}, line_point::LinePoint, noted_erases::{NotedErase, all_named, note}, opening::{Cursor, Opening, floor_of, last_passed, shows}, page_span, page_start::PageStart, range_change::{Removed, RowErase, SeriesEdit, puts_range_again, requested, tells_series}, row_change::{Ended, LedgerErase, RowErases, RowVersion, Stored, Told, within_time}, row_commit::RowCommit};
use rtdb_domain::cell::KeyHashRange;
use rtdb_storage_encoding::coord::Version;
use rtdb_typed_model::{
    changes::{BeforeImages, CHANGE_WINDOW, Keep, KeyedSelection, PriorImage, PutOrigin, WriterChangeCursor, EraseNotice, ErasedRow, change_before_images, erase_notice, erase_reader, read_erased, Reader, Remains, FeedEnd, WhyEnded, feed_end, keep},
    interest::IndexedSelection, model::ValidTime,
};
use rtdb_typed_engine::{
    changes::{IntervalErase, IntervalErases, PastRestore},
    interest::{IndexedChangeWindow, RegistryHistory, RegistrySnapshot, indexed_change_window},
    storage::{FeedSpan, TypedChangeStream, TypedStoragePort},
};
use crate::HostedStorage;
use crate::read_capture::CapturedHead;
use crate::retained_batches::{FeedHistory, recorded_position};
use crate::ordered_reads::{EraseLine, RangeErasures, SeenRangeErase};
use rtdb_fold_core::erasure::Slot;
use rtdb_fold_persisted::persisted::{FeedRanges, timeseries_store::{Displaced, DisplacedSamples, Revisions}};
use rtdb_storage_encoding::id::RowIids;
use rtdb_typed_model::instant::{Edit, Op, Sample};
use crate::read_files::{DatabaseFiles, ReadBudget};
use super::adapter_changes_step as step;
use adapter_changes_w29_step as page_step;
use adapter_changes_w33_step as erase_step;
use adapter_changes_w40_step as owner_step;
use super::window_events::oldest_first;
use {
    rtdb_domain::scope::{ScopeFilter, RowAccess}, rtdb_storage_encoding::{id::Iid, row_key::{row_prefix_range, row_prefixes, row_key, split_key}, coord::Cut as Basis}, rtdb_value::{error::{Anomaly, Result}, id::TableRef, ordered::StructFields, time::Interval, timestamp::Timestamp, value::Value},
};

#[path = "change_policy.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod change_policy;
#[path = "adapter_changes_w29_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod adapter_changes_w29_step;
#[path = "adapter_changes_w33_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod adapter_changes_w33_step;
#[path = "adapter_changes_w40_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod adapter_changes_w40_step;

/// What a key's touch did at its position.
#[derive(Clone, Debug, PartialEq)]
pub enum AdapterChange {
    InstantSeries(rtdb_typed_model::instant::Edit),
    /// An edit of a series that an erase leaves without a sample to show. It tells a reader the table alone, on every page.
    ErasedSample,
    /// An erase by unit hid rows at its own version and left their names to later records. It tells a reader the table alone:
    /// what he holds of it can be erased.
    ErasedUnnamed,
    /// A put of the row version stored with these cells over `valid`.
    Put { cells: StructFields<Value>, valid: Interval },
    Delete,
    /// An earlier event whose images have been erased. Its receipt and admitted address remain.
    ErasedImage,
    /// A delete whose own evidence or an image it ended was erased. The row's history still names the row, so the event
    /// does too, and a replay ends the row at the removal's own position. It shows no image.
    ErasedRemoval,
    /// An erase of `[key, end)`: of the key alone, or with no key and no end of the whole table.
    Erase { end: Option<Vec<u8>> },
    /// The commit defined, redefined or dropped the table. It names no row.
    Schema,
}

/// One key's touch at its position, with the feed kernel's admission of it: whether the reading scope may see this
/// touch, and two facts of the key rather than of the touch, whether custody withholds it from that scope and the
/// position of the key's latest erase within the page.
#[derive(Clone, Debug, PartialEq)]
pub struct AdapterTouch {
    pub at: u64,
    /// Opaque identity of the writer event within its batch. Independent of a reader's scope and row images.
    pub event_key: [u8; 32],
    pub key: Vec<u8>,
    pub change: AdapterChange,
    pub before: Vec<(Interval, StructFields<Value>)>,
    /// What made a put, and what this scope may be told of the images it replaces. Unstated for anything but a put.
    pub origin: PutOrigin,
    /// The local writer cut for an ordinary edit whose complete predecessor is available.
    /// Repair images and scans with restricted visibility cannot supply this.
    pub transition_cut: Option<Basis>,
    pub visible: bool,
    pub withheld: bool,
    pub latest_erasure: Option<u64>,
}

impl AdapterTouch {
    /// The row that `cells` of this touch's key hold over `valid`, read under `defined` with the columns that the caller needs.
    /// `budget` pays for the defaults that the stored version did not carry.
    pub fn row(
        &self, defined: &rtdb_typed_model::model::Defined, valid: Interval, cells: &StructFields<Value>, columns: Option<&BTreeSet<String>>,
        budget: &mut ReadBudget,
    ) -> Result<rtdb_typed_model::model::Row> {
        rtdb_tx::typed::cells::projected_row(defined, &self.key, valid, cells, columns, |bytes| budget.charge(bytes))
    }
}

/// The rows of one place that a feed read is for.
#[derive(Clone, Debug, PartialEq)]
pub enum PlaceRows {
    /// The rows of these ids.
    Named(BTreeSet<Vec<u8>>),
    /// The rows whose id one of these filters can select. Each filter reads the id.
    Selected(Vec<rtdb_typed_model::filter::Filter>),
}

/// One change-feed read: the touches of `ranges` of `table` after `after`, through `through` or the head, as `scope`
/// reads them, or as an unscoped principal does with none.
#[derive(Clone, Debug)]
pub struct AdapterChangesRequest {
    /// Declared cells needed after visibility and erasure admission. None retains every cell.
    pub columns: Option<BTreeSet<String>>,
    pub table: TableRef,
    pub ranges: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    /// The only rows the caller needs of a place that `ranges` names whole.
    /// The read may still return the place's other rows, and an erase keeps the bounds and the receipt of the whole range.
    pub pinned_rows: BTreeMap<Vec<u8>, PlaceRows>,
    pub after: u64,
    /// Resume within `after` at this inclusive writer receipt.
    /// The adapter resolves how many interests already received the receipt itself.
    pub after_event: Option<[u8; 32]>,
    /// The positioned feed's requested event limit, before interest expansion.
    pub scan_events: Option<usize>,
    pub through: Option<u64>,
    pub scope: ScopeFilter,
}

impl AdapterChangesRequest {
    fn keeps(&self, name: &str) -> bool {
        use rtdb_typed_model::model::{EXPIRES, KEY_PREFIX, UNITS};
        matches!(name, KEY_PREFIX | UNITS | EXPIRES)
            || name == rtdb_schema_vocab::SystemColumn::WrittenBasis.name()
            || self.columns.as_ref().is_none_or(|columns| columns.contains(name))
    }

    fn image(&self, cells: &StructFields<Value>) -> StructFields<Value> {
        if self.columns.is_none() { return cells.clone(); }
        cells.iter().filter(|(name, _)| self.keeps(name))
            .map(|(name, cell)| (name.clone(), cell.clone())).collect()
    }

    fn retained_image(&self, cells: &StructFields<Value>, budget: &mut ReadBudget) -> Result<StructFields<Value>> {
        budget.charge(Value::projected_document_retained_bytes(cells, |name| self.keeps(name))? as u64)?;
        Ok(self.image(cells))
    }

    /// Whether the caller needs the row at `key`, by its id alone.
    fn selects(&self, key: &[u8]) -> bool {
        let Some((place, id)) = split_key(key) else { return true };
        match self.pinned_rows.get(&place) {
            Some(PlaceRows::Selected(filters)) => filters.iter().any(|filter| filter.may_match_id(id)),
            Some(PlaceRows::Named(_)) | None => true,
        }
    }

    pub(super) fn retains_event(&self, at: u64, receipt: [u8; 32]) -> bool {
        page_span::due(self.stands_at(), Version(at), &receipt)
    }

    fn start(&self) -> PageStart { PageStart::of(self.after, self.after_event) }

    pub(super) fn stands_at(&self) -> WriterChangeCursor {
        WriterChangeCursor::after(Version(self.after), self.after_event)
    }

    /// Where a scan of receipts starts. A page that starts at a receipt takes that receipt again, for the interests that have
    /// not had it.
    fn first_receipt(&self) -> Bound<(Version, [u8; 32])> {
        match self.after_event {
            Some(receipt) => Bound::Included((Version(self.after), receipt)),
            None => self.stands_at().unconsumed(),
        }
    }
}

/// A caller can reuse its admission across owner windows. A dropped or failed window
/// must return only the bytes it charged, including a partially projected predecessor.
struct PendingTouches<'a> {
    budget: &'a mut ReadBudget,
    prior: u64,
    complete: bool,
    observe: bool,
}

impl<'a> PendingTouches<'a> {
    fn new(budget: &'a mut ReadBudget, scope: &ScopeFilter) -> Self {
        Self {
            prior: budget.0.charged(), budget, complete: false,
            observe: matches!(scope, ScopeFilter::Unrestricted),
        }
    }
}

impl Drop for PendingTouches<'_> {
    fn drop(&mut self) {
        let bytes = self.budget.0.charged().saturating_sub(self.prior);
        if !self.complete { self.budget.0.release(bytes); }
        if self.observe {
            tracing::debug!(target: "rtdb::operator::physical_read",
                admitted_touch_bytes = bytes, complete = self.complete, "feed touch projection");
        }
    }
}

/// A point route admitted by the historical owner scan at its original receipt.
/// The IID is used only to fetch history and never leaves the owner projection.
pub struct KeyedOwnerReceipt {
    pub position: EventPosition,
    pub iid: Iid,
    pub access: Access,
}

/// The ordinary feed bounds on the certified version line, including an optional partial commit end.
pub struct KeyedOwnerWindow {
    pub after_time: Timestamp,
    pub through: rtdb_storage_encoding::coord::TimedCut,
    pub frontier: Option<EventPosition>,
}

/// A bounded projection of a certified window. Its cursor also covers examined receipts hidden by authorization.
pub struct KeyedOwnerPage {
    pub through: WriterChangeCursor,
    pub touches: Vec<AdapterTouch>,
    pub markers: Vec<Marker>,
}

fn certified_owner_cursor(window: &KeyedOwnerWindow) -> WriterChangeCursor {
    window.frontier.map_or_else(
        || WriterChangeCursor::commit(window.through.basis.version()),
        |position| WriterChangeCursor::event(position.at, position.key),
    )
}

async fn trim_keyed_window_through<Fut: Future<Output = Result<Timestamp>> + Send>(
    window: &mut KeyedOwnerWindow, through: WriterChangeCursor, time_at: &(impl Fn(u64) -> Fut + Sync),
) -> Result<()> {
    if through.version() < window.through.basis.version() {
        window.through = rtdb_storage_encoding::coord::TimedCut {
            basis: Basis::new(window.through.basis.database_id(), through.version().0),
            system_time: time_at(through.version().0).await?,
        };
    }
    Ok(())
}

/// Reads a range of key hashes at the owner that certified its receipt window. `route` names the receipts this owner is
/// responsible for projecting and supplies the original receipt's marker admission evidence.
///
/// The page holds what the signed addresses name. A record that signed none is not in it, and the caller looks for those
/// ([`check_unsigned_erases`]).
#[allow(clippy::too_many_arguments)]
async fn read_keyed_owner_page<Fut: Future<Output = Result<Timestamp>> + Send>(
    head: &CapturedHead, storage: &DatabaseFiles, request: &AdapterChangesRequest, budget: &mut ReadBudget,
    mut window: KeyedOwnerWindow, place: Iid, range: KeyHashRange,
    mut route: impl FnMut(Version, &KeyedRowAddress) -> Result<Option<Access>> + Send,
    time_at: &(impl Fn(u64) -> Fut + Sync), order: &rtdb_fold_persisted::history::DbHead,
) -> Result<KeyedOwnerPage> {
    let certified = certified_owner_cursor(&window);
    let candidates = head.fold().meta.index()
        .keyed_row_addresses(&request.table, place, range, request.first_receipt(), certified.version());
    let limit = rtdb_typed_model::changes::examined(
        step::keyed_scan_limit(request.scan_events, rtdb_typed_model::changes::ChangeLimits::default().event_limit()),
        request.after_event.is_some(),
    );
    let mut receipt_memory = budget.projection()?;
    let mut receipts: Vec<KeyedOwnerReceipt> = Vec::new();
    let mut through = certified;
    for (at, row) in candidates {
        let due = request.retains_event(at.0, row.writer_receipt);
        if owner_step::is_passed_over(due, page_span::reached(certified, at, &row.writer_receipt)) { continue; }
        let Some(access) = route(at, row)? else { continue; };
        if owner_step::is_full(receipts.len(), limit) && let Some(last) = receipts.last() {
            through = WriterChangeCursor::event(last.position.at, last.position.key);
            window.frontier = Some(last.position);
            break;
        }
        receipt_memory.charge((4 * size_of::<KeyedOwnerReceipt>()) as u64)?;
        receipts.push(KeyedOwnerReceipt { position: EventPosition { at, key: row.writer_receipt }, iid: row.iid, access });
    }
    trim_keyed_window_through(&mut window, through, time_at).await?;
    let (touches, markers) = read_keyed_owner_touches(head, storage, request, budget, window, receipts, time_at, order).await?;
    Ok(KeyedOwnerPage { through, touches, markers })
}

#[allow(clippy::too_many_arguments)]
async fn check_one_unsigned_erase<Fut: Future<Output = Result<Timestamp>> + Send>(
    head: &CapturedHead, storage: &DatabaseFiles, table: &TableRef, scope: &ScopeFilter,
    lo: &[u8], after: WriterChangeCursor, through: WriterChangeCursor, scratch: &mut ReadBudget,
    batches: &mut BTreeMap<u64, EraseBatch>, time_at: &(impl Fn(u64) -> Fut + Sync),
    index: &IndexHead, iid: Iid, (at, line): (u64, EraseLine),
) -> Result<()> {
    let named = index.row_addresses(Version(at)..=Version(at)).next().is_some();
    if !step::unsigned_erase_requires_check(at, after.version().0, through.version().0, batches.contains_key(&at), named) {
        return Ok(());
    }
    let time = erase_time(batches, scratch, time_at, at).await?;
    let reads = reads_range(head, table, scope, lo, true, time, Some(at));
    let may_read = reads || may_have_read(head, storage, table, scope, scratch, batches, Some(lo), time, (at, line)).await?;
    let erased = ErasedRow { reads, may_read, named: false, starts_empty: after == WriterChangeCursor::commit(Version(0)) };
    if erase_notice(erased) == EraseNotice::End { return Err(cursor_expired()); }
    Ok(())
}

/// Ends a keyed feed whose window through `through` holds an erase of a row that no signed address names: the page says nothing
/// of it, and the reader may have read the row. `after` is where the reader's state stands: its cursor, or the end of the
/// history that the page gives up. The key hash of the row is unknown, so every keyed feed of the place that has yet to pass
/// the record ends. Where the row's IID does not show its place either, the erase counts for every place of the table.
#[allow(clippy::too_many_arguments)]
async fn check_unsigned_erases<Fut: Future<Output = Result<Timestamp>> + Send>(
    head: &CapturedHead, storage: &DatabaseFiles, request: &AdapterChangesRequest, place: &[u8],
    after: WriterChangeCursor, through: WriterChangeCursor, mut scratch: ReadBudget,
    time_at: &(impl Fn(u64) -> Fut + Sync), order: &rtdb_fold_persisted::history::DbHead,
) -> Result<()> {
    let Some((lo, hi)) = row_prefix_range(place) else { return Ok(()); };
    let (table, scope, index) = (&request.table, &request.scope, order.index());
    let row_iids = head.fold().snapshot().row_iids(table)?;
    let erasures = RangeErasures::new(head, order, table, request.start().first())?;
    let mut batches = BTreeMap::new();
    for (iid, at, line) in erasures.boundaries(feed_iid_bounds(&row_iids, &lo, hi.as_deref())) {
        check_one_unsigned_erase(
            head, storage, table, scope, &lo, after, through, &mut scratch, &mut batches,
            time_at, index, iid, (at, line),
        ).await?;
    }
    Ok(())
}

fn group_keyed_receipts(
    request: &AdapterChangesRequest,
    window: &KeyedOwnerWindow,
    through: u64,
    receipts: impl IntoIterator<Item = KeyedOwnerReceipt>,
    scratch: &mut ReadBudget,
) -> Result<(BTreeMap<Iid, BTreeSet<EventPosition>>, BTreeMap<EventPosition, Access>)> {
    let mut by_row = BTreeMap::<Iid, BTreeSet<EventPosition>>::new();
    let mut addressed = BTreeMap::new();
    for KeyedOwnerReceipt { position, iid, access } in receipts {
        let past_frontier = window.frontier.is_some_and(|end| position > end);
        if !step::keyed_receipt_within_window(position.at.0, through, past_frontier, request.retains_event(position.at.0, position.key)) {
            continue;
        }
        scratch.charge((384 + size_of::<KeyedOwnerReceipt>() + size_of::<EventPosition>()) as u64)?;
        if addressed.insert(position, access).is_some() {
            return Err(Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "The certified owner window repeats a keyed receipt"));
        }
        by_row.entry(iid).or_default().insert(position);
    }
    Ok((by_row, addressed))
}

#[allow(clippy::too_many_arguments)]
async fn check_unkeyed_row_erases<Fut: Future<Output = Result<Timestamp>> + Send>(
    head: &CapturedHead, storage: &DatabaseFiles, request: &AdapterChangesRequest, erasures: &RangeErasures<'_>,
    iid: Iid, selected: &BTreeSet<EventPosition>, through: u64, scratch: &mut ReadBudget,
    erase_times: &mut BTreeMap<u64, EraseBatch>, time_at: &(impl Fn(u64) -> Fut + Sync),
) -> Result<()> {
    for (at, _, line) in erasures.boundaries_of(iid) {
        if at > through || !selected.iter().any(|position| position.at.0 == at) { continue; }
        let time = erase_time(erase_times, scratch, time_at, at).await?;
        if erase_ends_feed(head, storage, request, scratch, erase_times, None, time, (at, line), false).await? {
            return Err(cursor_expired());
        }
    }
    Ok(())
}

fn collect_keyed_owner_markers(
    table: &TableRef, request: &AdapterChangesRequest, addressed: BTreeMap<EventPosition, Access>,
    touches: &[AdapterTouch], budget: &mut ReadBudget,
) -> Result<Vec<Marker>> {
    let mut markers = Vec::new();
    for (position, access) in addressed {
        if !is_exact_image_change_key(&position.key) && admits_reader(&request.scope, &access)
            && touches.binary_search_by_key(&(position.at.0, position.key), |touch| (touch.at, touch.event_key)).is_err()
        {
            budget.charge((4 * size_of::<Marker>() + table.schema.len() + table.table.len()) as u64)?;
            markers.push(Marker { position, table: table.clone() });
        }
    }
    Ok(markers)
}

/// Project the selected receipts held by one owner after historical routing has certified the window.
/// The routing caller supplies only the receipts of its range after its cursor.
pub async fn read_keyed_owner_touches<Fut: Future<Output = Result<Timestamp>> + Send>(
    head: &CapturedHead, storage: &DatabaseFiles, request: &AdapterChangesRequest, budget: &mut ReadBudget,
    window: KeyedOwnerWindow, receipts: impl IntoIterator<Item = KeyedOwnerReceipt>,
    time_at: &(impl Fn(u64) -> Fut + Sync), order: &rtdb_fold_persisted::history::DbHead,
) -> Result<(Vec<AdapterTouch>, Vec<Marker>)> {
    let (table, current, through) = (&request.table, head.cut(), window.through.basis.position());
    let from = rtdb_storage_encoding::coord::TimedCut {
        basis: Basis::new(current.basis.database_id(), request.after), system_time: window.after_time,
    };
    head.check_erasure_pending(from, std::slice::from_ref(table)).await?;
    let mut pending = PendingTouches::new(budget, &request.scope);
    let budget = &mut *pending.budget;
    let mut scratch = budget.projection()?;
    let (by_row, addressed) = group_keyed_receipts(request, &window, through, receipts, &mut scratch)?;
    if by_row.is_empty() {
        pending.complete = true;
        return Ok((Vec::new(), Vec::new()));
    }
    let first = addressed.keys().next().map_or(through, |position| position.at.0);
    let told = FeedWindow { since: change_policy::window_since(first), through };
    let histories = storage.feed_point_histories(
        head, table, by_row.keys().copied(), Some(told), request.columns.as_ref(), &request.scope, &mut scratch,
    ).await?;
    let erasures = RangeErasures::new(head, order, table, request.start().first())?;
    let (mut positions, mut erase_times, mut touches) = (BTreeMap::new(), BTreeMap::new(), Vec::new());
    for (iid, selected) in by_row {
        let events = histories.point(table, iid)?;
        let Some(key) = feed_put_key(events)? else {
            check_unkeyed_row_erases(head, storage, request, &erasures, iid, &selected, through, &mut scratch, &mut erase_times, time_at).await?;
            continue;
        };
        let includes = |at| keyed_selected_contains_version(&selected, at);
        let includes_time = |time: Timestamp| within_time(time.0, window.after_time.0, window.through.system_time.0, true);
        let selected_receipt = |at, key| selected.contains(&EventPosition { at: Version(at), key });
        project_row_touches(
            head, storage, request, budget, key, events, &erasures, &mut scratch, &mut positions, &mut erase_times,
            through, &includes, &includes_time, &selected_receipt, time_at, &mut touches,
        ).await?;
    }
    touches.sort_by_key(|touch| (touch.at, touch.event_key));
    let markers = collect_keyed_owner_markers(table, request, addressed, &touches, budget)?;
    pending.complete = true;
    Ok((touches, markers))
}

fn keyed_selected_contains_version(selected: &BTreeSet<EventPosition>, at: u64) -> bool {
    selected.range(EventPosition { at: Version(at), key: [0; 32] }..).next()
        .is_some_and(|position| position.at.0 == at)
}

/// A restore that the reader of an ended feed missed: back to the batch at `cap`, recorded at `at`. `cap_time` is the batch
/// time at `cap`, absent for the empty prefix or once that batch is no longer readable.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExpiredRestore {
    pub cap: u64,
    pub at: u64,
    pub cap_time: Option<Timestamp>,
}

impl From<rtdb_history::lineage::RestoreMark> for ExpiredRestore {
    fn from(mark: rtdb_history::lineage::RestoreMark) -> Self {
        Self { cap: mark.position, at: mark.at, cap_time: mark.cap_time_micros().map(Timestamp) }
    }
}

/// What a refusal says of the restores that an expired cursor missed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MissedRestores {
    /// The history was read, and no restore's record lies at or below the floor.
    Never,
    /// The newest restore whose record lies at or below the floor.
    Last(ExpiredRestore),
    /// The history was not read, so the refusal says nothing.
    Unread,
}

impl MissedRestores {
    /// What `head`'s history holds of the restores at or below `floor`.
    pub fn of(head: &CapturedHead, floor: u64) -> Self {
        FeedHistory::from_head(head).coverage(floor).map_or(Self::Never, |mark| Self::Last(mark.into()))
    }
}

#[derive(Debug)]
pub enum AdapterChanges {
    /// The cursor is at or inside the undone interval `[cap, at)` of a restore; `cap_time` is the batch time at `cap`.
    Restored { past: PastRestore, cap_time: Option<Timestamp> },
    /// No page follows the cursor, for the cause that `end` names to a reader of every row. `time` is the batch time of the
    /// commit that `end` names while that batch still reads, and never stated to a reader of labels. `restores` names the newest
    /// restore whose record lies at or below that commit.
    Expired { end: FeedEnd, time: Option<Timestamp>, restores: MissedRestores },
    /// The touches in `(after, through]`, ascending by position, with the batch time of every position a page can
    /// end at. `seen` is the applied head.
    Touches {
        seen: u64, through: u64, touches: Vec<AdapterTouch>, times: BTreeMap<u64, Timestamp>, memory: Arc<ReadBudget>,
        /// Internal completeness bound in the final commit, absent when that commit is complete.
        through_event: Option<[u8; 32]>,
        /// Signed positions whose row histories no longer contain an event.
        markers: Vec<Marker>,
        /// The line whose signed addresses named the touches: the page leaves out what that line cannot name. None where the
        /// rows themselves were read, which leaves nothing out.
        named_by: Option<NamedLine>,
    },
}

/// The cap of a restore that undid the interval that a cursor stands in.
pub(crate) struct RestoredFeed { past: PastRestore, cap_time: Option<Timestamp> }

/// Why no page follows a cursor, as [`AdapterChanges::Expired`] says it.
pub(crate) struct EndedFeed { end: FeedEnd, time: Option<Timestamp>, restores: MissedRestores }

/// The touches of a window with the evidence of what they leave out, as [`AdapterChanges::Touches`] says it.
pub(crate) struct TouchPage {
    seen: u64,
    through: u64,
    touches: Vec<AdapterTouch>,
    times: BTreeMap<u64, Timestamp>,
    budget: ReadBudget,
    through_event: Option<[u8; 32]>,
    markers: Vec<Marker>,
    named_by: Option<NamedLine>,
}

type Opened<T> = FeedSpan<T, RestoredFeed, EndedFeed>;

impl From<RestoredFeed> for AdapterChanges {
    fn from(RestoredFeed { past, cap_time }: RestoredFeed) -> Self { Self::Restored { past, cap_time } }
}

impl From<EndedFeed> for AdapterChanges {
    fn from(EndedFeed { end, time, restores }: EndedFeed) -> Self { Self::Expired { end, time, restores } }
}

impl From<TouchPage> for AdapterChanges {
    fn from(page: TouchPage) -> Self {
        let TouchPage { seen, through, touches, times, budget, through_event, markers, named_by } = page;
        Self::Touches { seen, through, touches, times, memory: Arc::new(budget), through_event, markers, named_by }
    }
}

/// The typed change feed of one table that a hosted database serves from its persisted history.
pub(crate) struct HostedFeed<'a> {
    /// The head whose line the reader follows.
    home: &'a CapturedHead,
    storage: &'a DatabaseFiles,
    request: &'a AdapterChangesRequest,
    /// The least version that a cursor may stand at.
    min_floor: u64,
    source: FeedSource<'a>,
}

/// Which log tells the feed. A single head tells its own, at its applied cut.
enum FeedSource<'a> {
    Head(rtdb_storage_encoding::coord::TimedCut),
    /// The receipts that the head signed for one place and range of keys.
    Keyed(rtdb_storage_encoding::coord::TimedCut, &'a KeyedSelection),
    Owner(OwnerFeed<'a>),
}

/// One owner of a placed table, whose archive is complete through a version of home's line.
struct OwnerFeed<'a> {
    owner: &'a CapturedHead,
    cells: Option<rtdb_domain::cell::CellRange>,
    complete: u64,
    line: &'a dyn LineClock,
}

/// The time of the cursor and the version that the page may read through.
pub(crate) struct ReadWindow { after_time: Timestamp, through: u64 }

impl TypedChangeStream for HostedFeed<'_> {
    type Window = ReadWindow;
    type Page = TouchPage;
    type Restored = RestoredFeed;
    type Ended = EndedFeed;

    async fn window(&mut self) -> Result<Opened<ReadWindow>> {
        let Self { home, storage, request, min_floor, .. } = *self;
        let (owner, cells, seen) = match &self.source {
            FeedSource::Head(current) | FeedSource::Keyed(current, _) => (home, None, current.basis.position()),
            FeedSource::Owner(feed) => (feed.owner, feed.cells, feed.complete),
        };
        let feed = &*self;
        let time = |position| feed.time(position);
        open_window(home, owner, cells, storage, request.start(), request.through, seen, min_floor, Follows::Rows(request), &time).await
    }

    async fn events(&mut self, window: ReadWindow) -> Result<Option<TouchPage>> {
        let page = match &self.source {
            FeedSource::Head(current) => self.head_page(current.basis.position(), window).await,
            FeedSource::Keyed(current, keyed) => self.keyed_page(*current, keyed, window).await,
            FeedSource::Owner(feed) => self.owner_page(feed, window).await,
        };
        match page {
            Err(error) if error.code == crate::errors::CURSOR_EXPIRED => Ok(None),
            page => page.map(Some),
        }
    }

    async fn ended(&mut self, why: WhyEnded) -> Result<EndedFeed> {
        let feed = &*self;
        let time = |position| feed.time(position);
        FeedEnding::of(feed.home, Follows::Rows(feed.request), feed.request.start()).end(why, &time).await
    }
}

impl HostedFeed<'_> {
    async fn read(self) -> Result<AdapterChanges> {
        Ok(match HostedStorage::changes(self).await? {
            FeedSpan::Covered(page) => page.into(),
            FeedSpan::Restored(past) => past.into(),
            FeedSpan::Expired(ended) => ended.into(),
        })
    }

    async fn time(&self, position: u64) -> Result<Timestamp> {
        match &self.source {
            FeedSource::Head(current) | FeedSource::Keyed(current, _) => batch_time_at(self.home, self.storage, *current, position).await,
            FeedSource::Owner(feed) => owner_time(feed.owner, self.storage, feed.line, position).await,
        }
    }

    async fn head_page(&self, seen: u64, ReadWindow { after_time, through }: ReadWindow) -> Result<TouchPage> {
        let Self { home: head, storage, request, .. } = *self;
        let time = |position| self.time(position);
        let mut budget = storage.read_budget()?;
        let index = head.fold().meta.index().as_ref();
        let nomination = Nomination::of(head, head, request, through, &budget)?;
        let frontier = nomination.frontier;
        let through = frontier.map_or(through, |position| position.at.0);
        let through_time = time(through).await?;
        let mut touches = collect_touches(
            head, storage, request, &mut budget, request.after, after_time, through, through_time, &nomination, &time, head.fold(), None,
        ).await?;
        add_schema_touches(head, storage, request, page_end(through, frontier), |_| true, &mut budget, &mut touches).await?;
        let markers = read_address_markers(index, request, through, frontier, &touches, &mut budget, None)?;
        let times = page_times(&touches, &markers, through, through_time, &time).await?;
        Ok(TouchPage {
            seen, through, touches, markers, times, budget,
            named_by: None,
            through_event: frontier.map(|position| position.key),
        })
    }

    async fn keyed_page(
        &self, current: rtdb_storage_encoding::coord::TimedCut, keyed: &KeyedSelection, ReadWindow { after_time, through }: ReadWindow,
    ) -> Result<TouchPage> {
        let Self { home: head, storage, request, .. } = *self;
        let time = |position| self.time(position);
        let through_time = time(through).await?;
        let order = &head.fold().meta;
        let line = order.named_line();
        let stands = keyed_stands_cursor(request, &line, through);
        let digest = head.fold().snapshot().lineage_keys().change_place(&request.table, keyed.place());
        let window = KeyedOwnerWindow {
            after_time,
            through: rtdb_storage_encoding::coord::TimedCut { basis: Basis::new(current.basis.database_id(), through), system_time: through_time },
            frontier: None,
        };
        let mut budget = storage.read_budget()?;
        let mut page = read_keyed_page_with_closings(
            head, storage, request, current, window, keyed.place(), digest, keyed.range(), stands, &mut budget, &time, order,
        ).await?;
        let owed = |event| event > stands;
        add_schema_touches(head, storage, request, page.through, owed, &mut budget, &mut page.touches).await?;
        let at = page.through.version().0;
        let through_time = if at == through { through_time } else { time(at).await? };
        let times = page_times(&page.touches, &page.markers, at, through_time, &time).await?;
        Ok(TouchPage {
            seen: current.basis.position(), through: at, touches: page.touches, markers: page.markers, times, budget,
            through_event: page.through.receipt(), named_by: Some(line),
        })
    }

    async fn owner_page(&self, feed: &OwnerFeed<'_>, ReadWindow { after_time, through }: ReadWindow) -> Result<TouchPage> {
        let Self { home, storage, request, .. } = *self;
        let OwnerFeed { owner, cells, complete, .. } = *feed;
        let time = |position| self.time(position);
        let mut budget = storage.read_budget()?;
        let scan = request.scan_events.map(|requested| {
            scan_owner_addresses(owner.fold().meta.index().as_ref(), request, Version(through), requested, cells)
        });
        let mut nomination = Nomination::of_owner(owner, home, request, through, cells, &budget)?;
        let routed = scan.as_ref().filter(|scan| !scan.exhausted).and_then(|scan| scan.through);
        let frontier = nomination.frontier.into_iter().chain(routed).min();
        nomination.frontier = frontier;
        let through = frontier.map_or(through, |position| position.at.0);
        let through_time = time(through).await?;
        let touches = collect_touches(
            owner, storage, request, &mut budget, request.after, after_time, through, through_time, &nomination, &time, home.fold(), cells,
        ).await?;
        let mut unique = unique_touches(touches);
        add_schema_touches(owner, storage, request, page_end(through, frontier), |_| true, &mut budget, &mut unique).await?;
        let markers = owner_page_markers(home, owner, request, scan, (through, frontier), &unique, &mut budget, cells)?;
        let times = page_times(&unique, &markers, through, through_time, &time).await?;
        Ok(TouchPage {
            seen: complete, through, touches: unique, markers, times, budget,
            named_by: None,
            through_event: frontier.map(|position| position.key),
        })
    }
}

/// The touches the request selects, read at the head.
pub async fn read_adapter_changes(head: &CapturedHead, storage: &DatabaseFiles, request: &AdapterChangesRequest) -> Result<AdapterChanges> {
    read_adapter_changes_from_floor(head, storage, request, 0).await
}

/// The touches the request selects, read at the head, refusing any cursor strictly below `min_floor`.
pub async fn read_adapter_changes_from_floor(
    head: &CapturedHead, storage: &DatabaseFiles, request: &AdapterChangesRequest, min_floor: u64,
) -> Result<AdapterChanges> {
    let (head, _rows) = head.telling(storage, |table| *table == request.table, request.start().first()).await?;
    let head = &*head;
    let source = FeedSource::Head(applied_cut(head, storage).await?);
    HostedFeed { home: head, storage, request, min_floor, source }.read().await
}

#[allow(clippy::too_many_arguments)]
async fn read_keyed_page_with_closings<Fut: Future<Output = Result<Timestamp>> + Send>(
    head: &CapturedHead, storage: &DatabaseFiles, request: &AdapterChangesRequest,
    current: rtdb_storage_encoding::coord::TimedCut, window: KeyedOwnerWindow, place: &[u8], digest: Iid,
    range: KeyHashRange, stands: WriterChangeCursor,
    budget: &mut ReadBudget, time: &(impl Fn(u64) -> Fut + Sync),
    order: &rtdb_fold_persisted::history::DbHead,
) -> Result<KeyedOwnerPage> {
    let index = order.index();
    let route = |at: Version, _: &KeyedRowAddress| {
        let basis = Basis::new(current.basis.database_id(), at.0);
        Ok(index.definition(&request.table, basis).filter(|definition| !definition.dropped)
            .map(|definition| Access { governed: definition.visibility.is_some() }))
    };
    let mut page = read_keyed_owner_page(head, storage, request, budget, window, digest, range, route, time, order).await?;
    if index.address_coverage(stands.first_version()) != AddressCoverage::Whole {
        check_unsigned_erases(head, storage, request, place, stands, page.through, budget.projection()?, time, order).await?;
    }
    let owed = |event| event > stands;
    add_closing_touches(head, request, order, page.through, owed, stands == WriterChangeCursor::commit(Version(0)), budget, &mut page.touches)?;
    Ok(page)
}

/// Reads a keyed feed on a never-placed history under the ordinary feed's floor and restore bounds. A feed that stands
/// before the signed line gets the changes that the line can name, and `named_by` says what is missing before them.
pub async fn read_adapter_keyed_changes(
    head: &CapturedHead, storage: &DatabaseFiles, request: &AdapterChangesRequest, min_floor: u64,
    keyed: &KeyedSelection,
) -> Result<AdapterChanges> {
    if head.state().meta.placed() {
        return Err(Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "Keyed Changes requires certified historical owner coverage"));
    }
    let (head, _rows) = head.telling(storage, |table| *table == request.table, request.start().first()).await?;
    let head = &*head;
    let source = FeedSource::Keyed(applied_cut(head, storage).await?, keyed);
    HostedFeed { home: head, storage, request, min_floor, source }.read().await
}

fn keyed_stands_cursor(request: &AdapterChangesRequest, line: &NamedLine, through: u64) -> WriterChangeCursor {
    let stands = request.stands_at();
    line.lost(stands, Version(through)).map_or(stands, |lost| WriterChangeCursor::commit(lost.through))
}

async fn page_times<F: Future<Output = Result<Timestamp>>>(
    touches: &[AdapterTouch], markers: &[Marker], through: u64, through_time: Timestamp, time: &impl Fn(u64) -> F,
) -> Result<BTreeMap<u64, Timestamp>> {
    let mut times = BTreeMap::from([(through, through_time)]);
    for at in touches.iter().map(|touch| touch.at).chain(markers.iter().map(|marker| marker.position.at.0)) {
        if let std::collections::btree_map::Entry::Vacant(entry) = times.entry(at) {
            entry.insert(time(at).await?);
        }
    }
    Ok(times)
}

/// An indexed page of a sealed range uses the same floor and restore bounds as the row page.
/// A stopped window carries the ordinary history response before any registry seeks.
///
/// A sealed history with a placement trail is read from home alone, once home is certified to hold the whole window
/// ([`certify_home_history`]): every registry cell at every retained cut, under the interest's R18 scope and the current R52
/// family mask, and every data-cell owner's rows, which the merge composed into home's. The window's frontier and its
/// terminal registry pin are then home's complete cuts, which the row page and its Exact seal share.
pub async fn read_sealed_registry_window(
    head: &CapturedHead, storage: &DatabaseFiles, after: u64, through: u64, min_floor: u64,
    selections: &BTreeMap<u64, IndexedSelection>, scope: &ScopeFilter, expected: Option<[u8; 32]>,
) -> Result<std::result::Result<(IndexedChangeWindow, ReadBudget), AdapterChanges>> {
    certify_home_history(head)?;
    let (head, _rows) = head.telling(storage, |_| true, after.saturating_add(1)).await?;
    let head = &*head;
    let through = match change_window(head, storage, PageStart { after, inside: false }, Some(through), min_floor, Follows::Every(&[scope])).await? {
        FeedSpan::Covered(open) => open.window.through,
        FeedSpan::Restored(past) => return Ok(Err(past.into())),
        FeedSpan::Expired(ended) => return Ok(Err(ended.into())),
    };
    let mut history = SealedRegistryHistory { head, storage, scope, selections, budget: storage.read_budget()? };
    let window = indexed_change_window(after, through, expected, &mut history).await?;
    Ok(Ok((window, history.budget)))
}

/// Certifies that home's log answers a sealed history's whole version line (SHARD-v2 §2, R46, R60 P1 §4): a sealed database was
/// parked first, as one head and one root, so every shard merged into home and each merge's `Adopted` composed its giver's root
/// into home's. Home then holds, at every retained cut, the registry cells and the rows every past owner wrote, and its batch
/// times are the version line's. A head whose placement still names an owner outside home, or whose catalog still lists a shard's
/// root, keeps history this reader cannot open: refused as unretained, never answered from home's part alone. At one shard home
/// holds everything, as before.
pub(crate) fn certify_home_history(head: &CapturedHead) -> Result<()> {
    let state = head.state();
    let holds_history = state.holds_full_history();
    if !holds_history {
        return Err(Anomaly::from_code(crate::errors::BASIS_UNRETAINED,
            "The sealed history's shards were not merged into home, which holds no other owner's registry or rows"));
    }
    Ok(())
}

struct SealedRegistryHistory<'a> {
    head: &'a CapturedHead,
    storage: &'a DatabaseFiles,
    scope: &'a ScopeFilter,
    selections: &'a BTreeMap<u64, IndexedSelection>,
    budget: ReadBudget,
}

impl RegistryHistory for SealedRegistryHistory<'_> {
    fn comparison_base(&self, after: u64) -> u64 {
        let meta = &self.head.fold().meta;
        page_step::comparison_start(
            after, meta.inherited_birth_version().map(|version| version.0), meta.birth_root_version().map(|version| version.0),
        )
    }

    async fn capture(&mut self, position: u64) -> Result<RegistrySnapshot> {
        let current = self.head.cut();
        let system_time = batch_time_at(self.head, self.storage, current, position).await?;
        let cut = rtdb_storage_encoding::coord::TimedCut { basis: Basis::new(current.basis.database_id(), position), system_time };
        super::adapter_read::capture_indexed_registry(self.head, self.storage, cut, self.scope, self.selections, &mut self.budget).await
    }
}


/// The version line's system time as home keeps it, for a feed over some owners only (SHARD-v2 R58): a stream outside the
/// feed may hold the batch a window's end names, so the feed asks home, which grants every version, rather than the streams
/// it reads.
#[async_trait::async_trait]
pub trait LineClock: Send + Sync {
    /// The system time of the version line at `version`, `None` where home holds none for it (it resumed since).
    async fn time_at(&self, version: u64) -> Result<Option<Timestamp>>;
}

async fn owner_time(head: &CapturedHead, storage: &DatabaseFiles, line: &dyn LineClock, version: u64) -> Result<Timestamp> {
    if matches!(step::owner_time_fallback(version, head.cut().basis.position()), step::OwnerTimeOutcome::GenesisMin) {
        return Ok(Timestamp::MIN);
    }
    if let Some(time) = line.time_at(version).await? { return Ok(time); }
    if let Some(time) = storage.recorded_time(head, version).await? { return Ok(time); }
    match step::owner_time_fallback(version, head.cut().basis.position()) {
        step::OwnerTimeOutcome::GenesisMin | step::OwnerTimeOutcome::UseFallbackMin => Ok(Timestamp::MIN),
        step::OwnerTimeOutcome::MissingUnretained => {
            Err(Anomaly::from_code(crate::errors::BASIS_UNRETAINED, "No retained batch gives the time of the requested version"))
        }
    }
}

/// Projects a single certified owner archive. Cell membership comes from the stored IID or the signed row address before
/// the page strips erased coordinates. A carried owner head can hold other owners' rows.
pub async fn read_adapter_owner_changes(
    home: &CapturedHead, owner: &CapturedHead, cells: Option<rtdb_domain::cell::CellRange>, storage: &DatabaseFiles,
    request: &AdapterChangesRequest, complete: u64, min_floor: u64, line: &dyn LineClock,
) -> Result<AdapterChanges> {
    let after = request.after;
    if step::owner_cursor_past_complete(after, complete) {
        return Err(Anomaly::from_code(crate::errors::BASIS_UNRETAINED, "The cursor is past the version every shard is complete through"));
    }
    let asked = |table: &TableRef| *table == request.table;
    let (home, _home_rows) = home.telling(storage, asked, request.start().first()).await?;
    let (owner, _owner_rows) = owner.telling(storage, asked, request.start().first()).await?;
    let (home, owner) = (&*home, &*owner);
    let source = FeedSource::Owner(OwnerFeed { owner, cells, complete, line });
    HostedFeed { home, storage, request, min_floor, source }.read().await
}

/// `touches` in the order of their receipts, each one once.
fn unique_touches(mut touches: Vec<AdapterTouch>) -> Vec<AdapterTouch> {
    touches.sort_by_key(|touch| (touch.at, touch.event_key));
    let mut unique: Vec<AdapterTouch> = Vec::with_capacity(touches.len());
    for touch in touches {
        if !unique.iter().rev().take_while(|held| held.at == touch.at).any(|held| *held == touch) {
            unique.push(touch);
        }
    }
    unique
}

/// The markers of the page through `through`, up to its frontier. Home's own index holds the slots that `scan` does not read.
#[allow(clippy::too_many_arguments)]
fn owner_page_markers(
    home: &CapturedHead, owner: &CapturedHead, request: &AdapterChangesRequest, scan: Option<OwnerAddressPage>,
    (through, frontier): (u64, Option<EventPosition>), unique: &[AdapterTouch], budget: &mut ReadBudget,
    cells: Option<rtdb_domain::cell::CellRange>,
) -> Result<Vec<Marker>> {
    match scan {
        Some(scan) if request.ranges.is_empty() => {
            let index = home.fold().meta.index().as_ref();
            let first = Version(request.start().first());
            let mut markers = if first <= Version(through) {
                collect_address_markers(
                    index.row_addresses(first..=Version(through))
                        .filter(|commit| commit.local_slots().is_some()), index,
                    request, frontier, unique, budget, cells,
                )?
            } else {
                Vec::new()
            };
            add_scanned_markers(scan.events, request, frontier, unique, budget, &mut markers)?;
            Ok(markers)
        }
        Some(_) => Ok(Vec::new()),
        None => read_address_markers(
            owner.fold().meta.index().as_ref(),
            request, through, None, unique, budget, cells,
        ),
    }
}

/// Adds the scanned addresses that the page tells its reader of and no touch already names.
fn add_scanned_markers(
    events: Vec<(Marker, Access)>, request: &AdapterChangesRequest, frontier: Option<EventPosition>, unique: &[AdapterTouch],
    budget: &mut ReadBudget, markers: &mut Vec<Marker>,
) -> Result<()> {
    for (event, access) in events {
        let position = event.position;
        if frontier.is_some_and(|end| position > end)
            || event.table != request.table || !admits_reader(&request.scope, &access)
            || unique.binary_search_by_key(&(position.at.0, position.key), |touch| (touch.at, touch.event_key)).is_ok()
        {
            continue;
        }
        budget.charge((std::mem::size_of::<Marker>() + event.table.schema.len() + event.table.table.len()) as u64)?;
        markers.push(event);
    }
    Ok(())
}

/// The last receipt that a page may hold: that of its `frontier`, or any receipt of the commit at `through`.
fn page_end(through: u64, frontier: Option<EventPosition>) -> WriterChangeCursor {
    page_span::end_of(through, frontier.map(|end| (end.at, end.key)))
}

/// What a page opens, settled before any row history is read.
#[derive(Default)]
struct Nomination {
    /// The last receipt within the page's event allowance, when another selected receipt follows it.
    frontier: Option<EventPosition>,
    /// The only rows of the requested places with a write through the frontier. `None`: the owner signed none for the window.
    rows: Option<BTreeSet<Iid>>,
    /// Those that a filter of the caller can leave out by their key.
    asked: BTreeSet<Iid>,
    _scratch: Option<ReadBudget>,
}

impl Nomination {
    /// A page of the whole owner nominates its rows, and one of a cell range nominates none.
    fn of_owner(
        owner: &CapturedHead, home: &CapturedHead, request: &AdapterChangesRequest, through: u64,
        cells: Option<rtdb_domain::cell::CellRange>, budget: &ReadBudget,
    ) -> Result<Self> {
        if cells.is_some() { return Ok(Self::default()); }
        Self::of(owner, home, request, through, budget)
    }

    fn of(
        head: &CapturedHead, order: &CapturedHead, request: &AdapterChangesRequest, through: u64, budget: &ReadBudget,
    ) -> Result<Self> {
        if let Some(signed) = Self::signed(head, order, request, through, budget)? { return Ok(signed); }
        let index = order.fold().meta.index().as_ref();
        Ok(Self {
            frontier: request.scan_events.and_then(|limit| local_slot_frontier(index, request, through, limit)),
            ..Self::default()
        })
    }

    /// The owner signs a keyed route with every put and delete of a typed row, so its postings name each changed row of a
    /// place, and an erase names the rows it changed itself. A line signs nothing below the cut a fork inherits, nor before the
    /// schema was admitted (`activity_uncertain`). Where the caller pins a place's rows, only their routes count.
    fn signed(
        head: &CapturedHead, order: &CapturedHead, request: &AdapterChangesRequest, through: u64, budget: &ReadBudget,
    ) -> Result<Option<Self>> {
        let table = &request.table;
        let Some(places) = row_prefixes(&request.ranges) else { return Ok(None); };
        let (meta, first) = (&head.fold().meta, request.start().first());
        let eligible = step::nomination_signed_eligible(
            head.cut().basis == order.cut().basis, meta.placed(),
            rtdb_typed_model::model::typed_table(&table.schema, &table.table),
            meta.instant_series().is_instant_series_table(table),
            crate::read_progress::activity_uncertain(head.fold(), first.saturating_sub(1)),
        );
        if !eligible { return Ok(None); }
        let wanted = request.scan_events.map(step::nomination_wanted_limit);
        let mut scratch = budget.projection()?;
        let (mut receipts, mut asked) = (BTreeMap::new(), BTreeSet::new());
        let row_iids = head.fold().snapshot().row_iids(table)?;
        let start = Bound::Included((Version(first), match request.after_event { Some(k) => k, None => [0; 32] }));
        for place in places {
            Self::collect_place_receipts(head, request, &row_iids, &place, start, through, wanted, &mut scratch, &mut receipts, &mut asked)?;
        }
        let frontier = if wanted.is_some_and(|wanted| receipts.len() == wanted) {
            receipts.pop_last();
            receipts.last_key_value().map(|(position, _)| *position)
        } else { None };
        Ok(Some(Self { frontier, asked, rows: Some(receipts.into_values().collect()), _scratch: Some(scratch) }))
    }

    fn pinned_iids_for_place(
        request: &AdapterChangesRequest, row_iids: &rtdb_storage_encoding::id::RowIids,
        place: &[u8], scratch: &mut ReadBudget,
    ) -> Result<Option<BTreeSet<Iid>>> {
        let Some(PlaceRows::Named(ids)) = request.pinned_rows.get(place) else { return Ok(None); };
        scratch.charge(ids.len().saturating_mul(4 * size_of::<Iid>()) as u64)?;
        Ok(ids.iter().map(|id| {
            let key = row_key(place, id);
            let end = [key.as_slice(), &[0]].concat();
            let iids = feed_iid_bounds(row_iids, &key, Some(&end));
            (iids.start() == iids.end()).then(|| *iids.start())
        }).collect::<Option<BTreeSet<_>>>())
    }

    #[allow(clippy::too_many_arguments)]
    fn collect_place_receipts(
        head: &CapturedHead, request: &AdapterChangesRequest, row_iids: &rtdb_storage_encoding::id::RowIids,
        place: &[u8], start: Bound<(Version, [u8; 32])>, through: u64, wanted: Option<usize>,
        scratch: &mut ReadBudget, receipts: &mut BTreeMap<EventPosition, Iid>, asked: &mut BTreeSet<Iid>,
    ) -> Result<()> {
        let table = &request.table;
        let every_key = KeyHashRange::new(0, rtdb_domain::cell::PLACE_CELLS)
            .ok_or_else(|| crate::errors::broken_read("The key hash domain is empty"))?;
        let pinned = Self::pinned_iids_for_place(request, row_iids, place, scratch)?;
        let place_iid = head.fold().snapshot().lineage_keys().change_place(table, place);
        let routes = head.fold().meta.index().keyed_row_addresses(table, place_iid, every_key, start, Version(through));
        let counted = routes.filter(|(_, row)| {
            page_step::counts_row(is_writer_change_key(&row.writer_receipt), pinned.as_ref().map(|rows| rows.contains(&row.iid)))
        });
        let filtered = matches!(request.pinned_rows.get(place), Some(PlaceRows::Selected(_)));
        Self::keep_least_receipts(counted, wanted, filtered, scratch, receipts, asked)
    }

    /// Keeps the least `wanted` receipts of every place read so far.
    fn keep_least_receipts<'a>(
        counted: impl Iterator<Item = (Version, &'a KeyedRowAddress)>, wanted: Option<usize>, filtered: bool,
        scratch: &mut ReadBudget, receipts: &mut BTreeMap<EventPosition, Iid>, asked: &mut BTreeSet<Iid>,
    ) -> Result<()> {
        for (at, row) in counted {
            let position = EventPosition { at, key: row.writer_receipt };
            let full = wanted.is_some_and(|wanted| receipts.len() == wanted);
            match keep(full, receipts.last_key_value().is_some_and(|(last, _)| position > *last)) {
                Keep::Add => scratch.charge((4 * size_of::<(EventPosition, Iid)>() + 4 * size_of::<Iid>()) as u64)?,
                Keep::Replace => { receipts.pop_last(); }
                Keep::Stop => break,
            }
            receipts.insert(position, row.iid);
            if filtered { asked.insert(row.iid); }
        }
        Ok(())
    }
}

/// The receipt of a series edit: its table and its position in the commit. It names neither the place nor the series, because an
/// erase can take both from the stored edit and a cursor on the edit has to stay valid.
fn series_change_key(table: &TableRef, ordinal: u64) -> [u8; 32] {
    change_event_key(table, ChangeEventOrder::Writer(ordinal), &[b"instant"])
}

fn series_slot_frontier(
    manifest: &rtdb_fold_persisted::history::InstantSeriesManifest,
    request: &AdapterChangesRequest, first: u64, through: u64, requested: usize,
) -> Option<EventPosition> {
    let positions = manifest.events().range(Version(first)..=Version(through))
        .flat_map(|(&at, edits)| edits.iter().filter_map(move |(ordinal, edit)| {
            if edit.table.table_ref() != request.table { return None; }
            let key = series_change_key(&request.table, *ordinal);
            request.retains_event(at.0, key).then_some(EventPosition { at, key })
        }));
    page_span::last_of_page(positions, requested)
}

/// The page end of a scan over the table's writer slots, which name no place.
fn local_slot_frontier(
    index: &IndexHead, request: &AdapterChangesRequest, through: u64, requested: usize,
) -> Option<EventPosition> {
    let first = request.start().first();
    if !step::window_range_nonempty(first, through) { return None; }
    let manifest = index.instant_series();
    if manifest.is_instant_series_table(&request.table) {
        return series_slot_frontier(manifest, request, first, through, requested);
    }
    let positions = index.row_addresses(Version(first)..=Version(through)).flat_map(|commit| {
        let at = commit.version();
        let slots = commit.local_writer_slots().unwrap_or_default();
        let start = change_policy::scan_receipt(at.0, request.after, request.after_event)
            .map_or(0, |key| slots.partition_point(|slot| slot.writer_receipt < key));
        slots.iter().skip(start).filter(move |slot| slot.table == request.table)
            .map(move |slot| EventPosition { at, key: slot.writer_receipt })
    });
    page_span::last_of_page(positions, requested)
}

struct OwnerAddressPage {
    events: Vec<(Marker, Access)>,
    through: Option<EventPosition>,
    exhausted: bool,
}

fn row_matches_owner_scan(table: &TableRef, cells: Option<rtdb_domain::cell::CellRange>, row_table: &TableRef, cell: rtdb_domain::cell::Cell) -> bool {
    row_table == table && cells.is_none_or(|cells| cells.contains(cell))
}

fn scan_owner_addresses(
    head: &IndexHead, request: &AdapterChangesRequest, through: Version, requested: usize,
    cells: Option<rtdb_domain::cell::CellRange>,
) -> OwnerAddressPage {
    let first = Version(request.start().first());
    if !step::window_range_nonempty(first.0, through.0) {
        return OwnerAddressPage { events: Vec::new(), through: None, exhausted: true };
    }
    let mut events = BTreeMap::new();
    let examined = change_policy::scan_count(requested);
    let mut rows = head.row_addresses(first..=through).flat_map(|commit| {
        let at = commit.version();
        let after = change_policy::scan_receipt(at.0, request.after, request.after_event);
        commit.positioned_writer_rows_from(after).into_iter().flatten()
            .filter(move |(row, _)| row_matches_owner_scan(&request.table, cells, &row.table, row.cell))
            .map(move |(row, key)| (EventPosition { at, key }, row.table.clone(), Access { governed: row.governed }))
    });
    let mut last = None;
    for (position, table, access) in rows.by_ref().take(examined) {
        last = Some(position);
        events.insert(position, (Marker { position, table }, access));
    }
    let exhausted = rows.next().is_none();
    let through = if exhausted { events.last_key_value().map(|(&at, _)| at) } else { last };
    OwnerAddressPage { events: events.into_values().collect(), through, exhausted }
}

fn read_address_markers(
    index: &IndexHead, request: &AdapterChangesRequest,
    through: u64, frontier: Option<EventPosition>, touches: &[AdapterTouch], budget: &mut ReadBudget,
    cells: Option<rtdb_domain::cell::CellRange>,
) -> Result<Vec<Marker>> {
    // A routing cell cannot prove membership in a requested row-key range.
    let first = request.start().first();
    if !request.ranges.is_empty() || first > through {
        return Ok(Vec::new());
    }
    let commits = index.row_addresses(Version(first)..=Version(through));
    collect_address_markers(commits, index, request, frontier, touches, budget, cells)
}

fn collect_address_markers<'a>(
    commits: impl IntoIterator<Item = &'a RowAddresses>, head: &IndexHead, request: &AdapterChangesRequest,
    frontier: Option<EventPosition>, touches: &[AdapterTouch], budget: &mut ReadBudget,
    cells: Option<rtdb_domain::cell::CellRange>,
) -> Result<Vec<Marker>> {
    let mut markers = BTreeMap::new();
    for commit in commits {
        let at = commit.version();
        if let Some(slots) = commit.local_writer_slots() {
            if cells.is_none() && admits_local_marker(head, commit, request) {
                add_slot_markers(slots, at, request, frontier, touches, budget, &mut markers)?;
            }
            continue;
        }
        let after = change_policy::scan_receipt(at.0, request.after, request.after_event);
        let Some(rows) = commit.positioned_writer_rows_from(after) else { continue; };
        add_row_markers(rows, at, request, frontier, touches, budget, cells, &mut markers)?;
    }
    Ok(markers.into_values().collect())
}

/// Adds the writer slots of the commit at `at`, which name no place, from the cursor's receipt to the page's frontier.
fn add_slot_markers(
    slots: &[RowSlot], at: Version, request: &AdapterChangesRequest, frontier: Option<EventPosition>, touches: &[AdapterTouch],
    budget: &mut ReadBudget, markers: &mut BTreeMap<EventPosition, Marker>,
) -> Result<()> {
    let start = change_policy::scan_receipt(at.0, request.after, request.after_event)
        .map_or(0, |key| slots.partition_point(|slot| slot.writer_receipt < key));
    for slot in slots.iter().skip(start) {
        let position = EventPosition { at, key: slot.writer_receipt };
        if frontier.is_some_and(|end| position > end) { break; }
        if passes_over_slot(slot, at, request, touches) { continue; }
        if let std::collections::btree_map::Entry::Vacant(entry) = markers.entry(position) {
            budget.charge((std::mem::size_of::<Marker>() + slot.table.schema.len() + slot.table.table.len()) as u64)?;
            entry.insert(Marker { position, table: slot.table.clone() });
        }
    }
    Ok(())
}

fn passes_over_slot(slot: &RowSlot, at: Version, request: &AdapterChangesRequest, touches: &[AdapterTouch]) -> bool {
    slot.table != request.table || !request.retains_event(at.0, slot.writer_receipt)
        || touches.binary_search_by_key(&(at.0, slot.writer_receipt), |touch| (touch.at, touch.event_key)).is_ok()
}

fn passes_over_row(
    row: &RowAddress, at: Version, key: [u8; 32], request: &AdapterChangesRequest, touches: &[AdapterTouch],
    cells: Option<rtdb_domain::cell::CellRange>,
) -> bool {
    row.table != request.table || row.owner != rtdb_writer::cut_evidence::HOME_OWNER || !request.retains_event(at.0, key)
        || cells.is_some_and(|cells| !cells.contains(row.cell))
        || !admits_reader(&request.scope, &Access { governed: row.governed })
        || touches.binary_search_by_key(&(at.0, key), |touch| (touch.at, touch.event_key)).is_ok()
}

/// Adds the signed row addresses of the commit at `at` up to the page's frontier.
#[allow(clippy::too_many_arguments)]
fn add_row_markers<'a>(
    rows: impl Iterator<Item = (&'a RowAddress, [u8; 32])>, at: Version, request: &AdapterChangesRequest,
    frontier: Option<EventPosition>, touches: &[AdapterTouch], budget: &mut ReadBudget,
    cells: Option<rtdb_domain::cell::CellRange>, markers: &mut BTreeMap<EventPosition, Marker>,
) -> Result<()> {
    for (row, key) in rows {
        let position = EventPosition { at, key };
        if frontier.is_some_and(|end| position > end) { break; }
        if passes_over_row(row, at, key, request, touches, cells) { continue; }
        if let std::collections::btree_map::Entry::Vacant(slot) = markers.entry(position) {
            budget.charge((std::mem::size_of::<Marker>() + row.table.schema.len() + row.table.table.len()) as u64)?;
            slot.insert(Marker { position, table: row.table.clone() });
        }
    }
    Ok(())
}

fn admits_local_marker(head: &IndexHead, commit: &RowAddresses, request: &AdapterChangesRequest) -> bool {
    // The head's own id: a replacement holds the commits its source signed, and its definitions name the replacement.
    let basis = Basis::new(head.cut().basis.database_id(), commit.version().0);
    head.definition(&request.table, basis).is_some_and(|definition| {
        !definition.dropped && admits_reader(&request.scope, &Access { governed: definition.visibility.is_some() })
    })
}

/// The touches of the request's ranges that `head` holds in `(after, through]`, ascending by position: one stream's
/// share of a feed page, the window (`after_time`, `through_time` being the system time of the line at its ends) fixed by
/// the caller.
async fn collect_touches<Fut: Future<Output = Result<Timestamp>> + Send>(
    head: &CapturedHead, storage: &DatabaseFiles, request: &AdapterChangesRequest, budget: &mut ReadBudget,
    after: u64, after_time: Timestamp, through: u64, through_time: Timestamp, nomination: &Nomination,
    time_at: &(impl Fn(u64) -> Fut + Sync), order: &rtdb_fold_persisted::HeadState,
    cells: Option<rtdb_domain::cell::CellRange>,
) -> Result<Vec<AdapterTouch>> {
    let from = rtdb_storage_encoding::coord::TimedCut {
        basis: Basis::new(head.cut().basis.database_id(), after), system_time: after_time,
    };
    head.check_erasure_pending(from, std::slice::from_ref(&request.table)).await?;
    let whole = [(Vec::new(), None)];
    let ranges = if request.ranges.is_empty() { &whole[..] } else { &request.ranges };
    let window = TouchWindow { head, storage, request, ranges, cells, after, after_time, through, through_time, nomination };
    if head.fold().meta.instant_series().is_instant_series_table(&request.table) {
        return window.series_touches(budget).await;
    }
    let mut pending = PendingTouches::new(budget, &request.scope);
    let touches = window.row_touches(pending.budget, time_at, order).await?;
    pending.complete = true;
    Ok(touches)
}

struct RowPageState<'a> {
    touches: Vec<AdapterTouch>,
    erase_times: BTreeMap<u64, EraseBatch>,
    latest: BTreeMap<&'a [u8], Option<u64>>,
    named: BTreeSet<Iid>,
}

struct RangeEnd<'a> {
    at: u64,
    time: Timestamp,
    range: &'a [u8; 32],
}

impl TouchWindow<'_> {
    async fn row_touches<Fut: Future<Output = Result<Timestamp>> + Send>(
        &self, budget: &mut ReadBudget, time_at: &(impl Fn(u64) -> Fut + Sync), order: &rtdb_fold_persisted::HeadState,
    ) -> Result<Vec<AdapterTouch>> {
        let request = self.request;
        let mut scratch = budget.projection()?;
        let erasures = RangeErasures::new(self.head, &order.meta, &request.table, request.start().first())?;
        let row_iids = self.head.fold().snapshot().row_iids(&request.table)?;
        let set = self.page_histories(&erasures, &row_iids, budget, &mut scratch).await?;
        let mut touches = Vec::new();
        add_closing_touches(self.head, request, &order.meta, page_end(self.through, self.nomination.frontier),
            |_| true, request.start().is_empty(), budget, &mut touches)?;
        scratch.charge(set.rows().len().saturating_mul(256) as u64)?;
        let mut page = RowPageState { touches, erase_times: BTreeMap::new(), latest: BTreeMap::new(), named: named_rows(&set) };
        self.project_histories(&set, &erasures, &mut page, budget, &mut scratch, time_at).await?;
        self.project_ranges(&set, &erasures, &row_iids, &mut page, budget, &mut scratch, time_at).await?;
        page.touches.sort_by_key(|touch| (touch.at, touch.event_key));
        Ok(page.touches)
    }

    async fn page_histories(
        &self, erasures: &RangeErasures<'_>, row_iids: &RowIids, budget: &ReadBudget, scratch: &mut ReadBudget,
    ) -> Result<FeedRanges> {
        let AdapterChangesRequest { table, columns, scope, .. } = self.request;
        // A cursor inside a commit still owes the rest of it.
        let told = FeedWindow { since: change_policy::window_since(self.request.start().first()), through: self.through };
        let (erased, ended) = self.erased_iids(erasures, row_iids, told, scratch)?;
        if change_policy::named_histories(
            self.nomination.rows.is_some(), rtdb_typed_model::model::typed_table(&table.schema, &table.table),
        ) {
            let selects = |key: &[u8]| self.request.selects(key);
            let rows = PageRows { signed: self.nomination.rows.as_ref(), asked: &self.nomination.asked, selects: &selects, erased: &erased };
            let set = self.storage.feed_named_histories(
                self.head, table, rows, self.ranges, told, self.cells, columns.as_ref(), scope, scratch,
            ).await?;
            if all_named(&ended, &named_rows(&set)) { return Ok(set); }
        }
        // An erase without a readable key clears a whole range. Reopen all its surviving histories.
        *scratch = budget.projection()?;
        self.storage.feed_range_histories(self.head, table, self.ranges, told, self.cells, columns.as_ref(), scope, scratch).await
    }

    fn erased_iids(
        &self, erasures: &RangeErasures<'_>, row_iids: &RowIids, told: FeedWindow, scratch: &mut ReadBudget,
    ) -> Result<(BTreeSet<Iid>, BTreeSet<Iid>)> {
        let (mut erased, mut ended) = (BTreeSet::new(), BTreeSet::new());
        for (lo, hi) in self.ranges {
            if !requested(lo, hi.as_deref()).is_proper() { continue; }
            for (iid, at, _) in erasures.boundaries(feed_iid_bounds(row_iids, lo, hi.as_deref())) {
                let held = self.cells.map(|cells| cells.contains(rtdb_domain::cell::Cell::At(iid.cell())));
                if !erase_step::reads_erased_row(at, told.since, held) { continue; }
                if erased.insert(iid) { scratch.charge((8 * size_of::<Iid>()) as u64)?; }
                if self.includes(at) { ended.insert(iid); }
            }
        }
        Ok((erased, ended))
    }

    fn outside_lane(&self, events: &[StoredEvent]) -> bool {
        self.cells.is_some_and(|cells| change_policy::outside_cells(
            events.first().map(|event| cells.contains(rtdb_domain::cell::Cell::At(event.iid.cell()))),
        ))
    }

    async fn project_histories<'a, Fut: Future<Output = Result<Timestamp>> + Send>(
        &self, set: &'a FeedRanges, erasures: &RangeErasures<'_>, page: &mut RowPageState<'a>,
        budget: &mut ReadBudget, scratch: &mut ReadBudget, time_at: &(impl Fn(u64) -> Fut + Sync),
    ) -> Result<()> {
        let mut positions = BTreeMap::new();
        for (key, events) in set.rows() {
            if self.outside_lane(events) { continue; }
            let latest = project_row_touches(
                self.head, self.storage, self.request, budget, key, events, erasures, scratch, &mut positions, &mut page.erase_times,
                self.through, &|at| self.includes(at), &|time| self.includes_time(time), &|at, key| self.within_frontier(at, key),
                time_at, &mut page.touches,
            ).await?;
            page.latest.insert(key.as_slice(), latest);
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn project_ranges<Fut: Future<Output = Result<Timestamp>> + Send>(
        &self, set: &FeedRanges, erasures: &RangeErasures<'_>, row_iids: &RowIids, page: &mut RowPageState<'_>,
        budget: &mut ReadBudget, scratch: &mut ReadBudget, time_at: &(impl Fn(u64) -> Fut + Sync),
    ) -> Result<()> {
        for bounds @ (lo, hi) in self.ranges {
            if !requested(lo, hi.as_deref()).is_proper() { continue; }
            let mut range_memory = budget.projection()?;
            range_memory.charge(lo.len().saturating_mul(4) as u64)?;
            let possible = feed_iid_bounds(row_iids, lo, hi.as_deref());
            let point = possible.start() == possible.end();
            let erases = self.unnamed_erases(erasures, possible, &page.named, &mut range_memory)?;
            let range = self.head.fold().snapshot().lineage_keys().change_range(&self.request.table, lo, hi.as_deref().unwrap_or_default());
            for (at, NotedErase { line, .. }) in erases {
                let time = erase_time(&mut page.erase_times, scratch, time_at, at).await?;
                let end = RangeEnd { at, time, range: &range };
                let visible = self.range_erase(bounds, &end, line, page, budget, scratch).await?;
                if puts_range_again(point, visible) {
                    self.range_images(bounds, &end, set, erasures, page, budget)?;
                }
            }
        }
        Ok(())
    }

    fn unnamed_erases(
        &self, erasures: &RangeErasures<'_>, possible: std::ops::RangeInclusive<Iid>,
        named: &BTreeSet<Iid>, memory: &mut ReadBudget,
    ) -> Result<BTreeMap<u64, NotedErase>> {
        let mut erases = BTreeMap::new();
        for (iid, at, line) in erasures.boundaries(possible.clone()) {
            let erase = RowErase {
                named: named.contains(&iid), in_page: self.includes(at),
                in_lane: self.cells.is_none_or(|cells| cells.contains(rtdb_domain::cell::Cell::At(iid.cell()))),
            };
            if erase.ends_range() {
                if !erases.contains_key(&at) { memory.charge(96)?; }
                note(&mut erases, at, NotedErase { repair: false, line });
            }
        }
        let ends = self.cells.map(|cells| [possible.start(), possible.end()].map(|iid| cells.contains(rtdb_domain::cell::Cell::At(iid.cell()))));
        if erase_step::passes_owner(ends.map(|[first, last]| (first, last)), !erases.is_empty()) {
            return Err(Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "An erased range has no retained key within the certified owner scope"));
        }
        Ok(erases)
    }

    async fn range_erase(
        &self, (lo, hi): &RequestedRange, end: &RangeEnd<'_>, line: EraseLine,
        page: &mut RowPageState<'_>, budget: &mut ReadBudget, scratch: &ReadBudget,
    ) -> Result<bool> {
        let AdapterChangesRequest { table, scope, .. } = self.request;
        let one_place = within_one_place(lo, hi.as_deref());
        let visible = reads_range(self.head, table, scope, lo, one_place, end.time, Some(end.at));
        let receipt = change_event_key(table, ChangeEventOrder::RangeErase, &[end.range]);
        if self.retains(end.at, receipt) {
            if erase_ends_feed(self.head, self.storage, self.request, scratch, &mut page.erase_times,
                one_place.then_some(lo.as_slice()), end.time, (end.at, line), visible).await?
            {
                return Err(cursor_expired());
            }
            charge_touch(budget, lo, hi.as_deref().unwrap_or_default().len())?;
            page.touches.push(AdapterTouch {
                origin: PutOrigin::Unstated, transition_cut: None,
                at: end.at, event_key: receipt, key: lo.clone(),
                change: AdapterChange::Erase { end: hi.clone() }, before: Vec::new(), visible, withheld: false,
                latest_erasure: erase_step::reached(end.at, self.through),
            });
        }
        Ok(visible)
    }

    fn range_images(
        &self, (lo, hi): &RequestedRange, end: &RangeEnd<'_>, set: &FeedRanges, erasures: &RangeErasures<'_>,
        page: &mut RowPageState<'_>, budget: &mut ReadBudget,
    ) -> Result<()> {
        let table = &self.request.table;
        for (key, events) in set.selected(lo, hi.as_deref().unwrap_or_default()) {
            if self.outside_lane(events) { continue; }
            // The erase clears all valid time. Put back each surviving slice of this generation.
            let generation = generation_at(self.head, table, end.at);
            let surviving = erasures.surviving(events, |event| {
                event_at_or_before(event, end.time, Some(end.at)) && of_generation(event, generation)
            });
            for (slice, event) in surviving {
                self.range_image(end, key, slice, event, page, budget)?;
            }
        }
        Ok(())
    }

    fn range_image(
        &self, end: &RangeEnd<'_>, key: &[u8], slice: ValidTime, event: &StoredEvent,
        page: &mut RowPageState<'_>, budget: &mut ReadBudget,
    ) -> Result<()> {
        let AdapterChangesRequest { table, scope, .. } = self.request;
        let receipt = change_event_key(table, ChangeEventOrder::RangeImage, &[end.range, &event.iid.0, &slice.from.to_be_bytes()]);
        if !self.retains(end.at, receipt) { return Ok(()); }
        let StoredOperation::Put(cells) = &event.operation else { return Ok(()); };
        charge_touch(budget, key, 0)?;
        let valid = Interval::from_micros(slice.from, erase_step::slice_end(slice.to))?;
        let change = AdapterChange::Put { cells: self.request.retained_image(cells, budget)?, valid };
        page.touches.push(AdapterTouch {
            origin: put_again(self.head, table, scope, end.time, end.at), transition_cut: None,
            at: end.at, event_key: receipt, key: key.to_vec(), change, before: Vec::new(),
            visible: readable_at(self.head, table, event, end.time, Some(end.at), scope),
            withheld: false, latest_erasure: page.latest.get(key).copied().flatten(),
        });
        Ok(())
    }
}

fn named_rows(set: &FeedRanges) -> BTreeSet<Iid> {
    set.rows().iter().filter_map(|(_, events)| events.first().map(|event| event.iid)).collect()
}

type RequestedRange = (Vec<u8>, Option<Vec<u8>>);

struct TouchWindow<'a> {
    head: &'a CapturedHead,
    storage: &'a DatabaseFiles,
    request: &'a AdapterChangesRequest,
    ranges: &'a [RequestedRange],
    cells: Option<rtdb_domain::cell::CellRange>,
    after: u64,
    after_time: Timestamp,
    through: u64,
    through_time: Timestamp,
    nomination: &'a Nomination,
}

impl TouchWindow<'_> {
    fn includes(&self, position: u64) -> bool {
        rtdb_typed_model::changes::within(position, self.after, self.through, self.request.after_event.is_some())
    }

    fn includes_time(&self, time: Timestamp) -> bool {
        within_time(time.0, self.after_time.0, self.through_time.0, self.request.after_event.is_some())
    }

    fn within_frontier(&self, at: u64, key: [u8; 32]) -> bool {
        self.nomination.frontier.is_none_or(|end| page_span::reached(WriterChangeCursor::event(end.at, end.key), Version(at), &key))
    }

    fn retains(&self, at: u64, key: [u8; 32]) -> bool {
        change_policy::page_receipt(self.request.retains_event(at, key), self.within_frontier(at, key))
    }

    fn series_notice(&self, at: u64, named: bool) -> EraseNotice {
        let basis = Basis::new(self.head.cut().basis.database_id(), at);
        let visibility = crate::scope_filter::scope_column_at_cut(self.head, &self.request.table, basis);
        let (reads, may_read) = rtdb_typed_model::changes::reads_erased_sample(&self.request.scope, visibility);
        erase_notice(ErasedRow { reads, may_read, starts_empty: self.request.start().is_empty(), named })
    }

    fn check_series(&self) -> Result<()> {
        if !change_policy::series_interest(self.cells.is_some(), self.request.columns.as_ref().map(BTreeSet::len)) {
            return Err(Anomaly::from_code(rtdb_typed_model::errors::INVALID_PREDICATE, "Series changes require a Home interest"));
        }
        // A table mark names no sample, so every reader of part of the table may have held it.
        let marks = self.head.fold().meta.instant_series().erased().get(&self.request.table);
        if let Some(at) = marks.and_then(|marks| marks.newest_within(self.after, self.request.after_event.is_some(), self.through))
            && self.series_notice(at, false) == EraseNotice::End
        {
            return Err(cursor_expired());
        }
        Ok(())
    }

    async fn series_touches(&self, budget: &mut ReadBudget) -> Result<Vec<AdapterTouch>> {
        self.check_series()?;
        let manifest = self.head.fold().meta.instant_series();
        let mark = manifest.erased_at(&self.request.table);
        let mut touches = Vec::new();
        let mut displaced = manifest.displaced_samples();
        for (&version, edits) in manifest.events().range(Version(self.after)..=Version(self.through)) {
            if !self.includes(version.0) { continue; }
            let marked = change_policy::series_marked(mark.map(|at| at.0), version.0);
            let puts = self.staged_puts(edits);
            for (&ordinal, edit) in edits.iter() {
                if edit.table.table_ref() != self.request.table { continue; }
                let event_key = series_change_key(&self.request.table, ordinal);
                let Some(key) = self.series_key(version.0, event_key, edit)? else { continue; };
                charge_touch(budget, &key, rtdb_typed_model::changes::series_event_bytes(edit))?;
                let named = self.displaced_edit(version, ordinal, edit, marked, &puts, &mut displaced, budget)?;
                let change = self.series_image(version, edit, named, budget).await?;
                touches.push(AdapterTouch {
                    at: version.0, event_key, key, change,
                    before: Vec::new(), origin: PutOrigin::Unstated, transition_cut: None,
                    visible: true, withheld: false, latest_erasure: None,
                });
            }
        }
        Ok(touches)
    }

    fn staged_puts<'a>(&self, edits: &'a Revisions<u64, Edit>) -> StagedPuts<'a> {
        let mut puts = StagedPuts::new();
        if self.head.fold().snapshot().lineage_erasures().has_closed_units() {
            for (&ordinal, edit) in edits.iter() {
                let Op::Put(sample) = &edit.op else { continue; };
                if edit.table.table_ref() == self.request.table {
                    puts.entry((&edit.place, &edit.series_id)).or_default().push((ordinal, sample));
                }
            }
        }
        puts
    }

    fn series_key(&self, at: u64, event_key: [u8; 32], edit: &Edit) -> Result<Option<Vec<u8>>> {
        if !self.retains(at, event_key) { return Ok(None); }
        if edit.names_no_series() {
            // An edit that lost its place can be of any place and under any label.
            return match self.series_notice(at, true) {
                EraseNotice::Show => Ok(Some(Vec::new())),
                EraseNotice::Pass => Ok(None),
                EraseNotice::End => Err(cursor_expired()),
            };
        }
        let key = edit.row_key();
        let basis = Basis::new(self.head.cut().basis.database_id(), at);
        let visibility = crate::scope_filter::scope_column_at_cut(self.head, &self.request.table, basis);
        let admitted = rtdb_typed_model::changes::admits_series_event(edit, &self.request.scope, visibility);
        let selected = self.ranges.iter().any(|(lo, hi)| requested(lo, hi.as_deref()).contains(&key));
        Ok(change_policy::named_sample(admitted, selected).then_some(key))
    }

    #[allow(clippy::too_many_arguments)]
    fn displaced_edit(
        &self, version: Version, ordinal: u64, edit: &Edit, marked: bool, puts: &StagedPuts<'_>,
        displaced: &mut DisplacedSamples<'_>, budget: &mut ReadBudget,
    ) -> Result<bool> {
        let masks = self.head.fold().snapshot().lineage_erasures();
        let closed = |unit: &rtdb_storage_encoding::key_id::KeyId| masks.closes_in_memory(&unit.0);
        let kind = match &edit.op {
            Op::Put(sample) => SeriesEdit::Put { erased: sample.is_erased(closed) },
            Op::Point(_) | Op::Span { .. } => SeriesEdit::Removal { lost_key: edit.lost_key(marked) },
        };
        // A put that stands shows its own sample, so what it displaced is not read.
        let removed = if matches!(kind, SeriesEdit::Put { erased: false }) {
            Removed { erased: false, stands: true }
        } else {
            let before = displaced.of(version, edit, masks.has_closed_units().then_some(closed), budget)?;
            let staged = puts.get(&(&edit.place, &edit.series_id)).map(Vec::as_slice).unwrap_or_default();
            removed_samples(marked, before, staged, ordinal, edit, closed)
        };
        Ok(tells_series(kind, removed))
    }

    async fn series_image(&self, version: Version, edit: &Edit, named: bool, budget: &mut ReadBudget) -> Result<AdapterChange> {
        if !named { return Ok(AdapterChange::ErasedSample); }
        let mut image = edit.clone();
        if let Op::Put(row) = &mut image.op {
            self.head.fold().meta.instant_series().materialize(version, row, |bytes| budget.charge(bytes)).await?;
        }
        Ok(AdapterChange::InstantSeries(image))
    }
}

type StagedPuts<'a> = BTreeMap<(&'a Vec<u8>, &'a Vec<u8>), Vec<(u64, &'a Sample)>>;

fn removed_samples(
    marked: bool, before: Displaced, puts: &[(u64, &Sample)], ordinal: u64, edit: &Edit,
    closed: impl Fn(&rtdb_storage_encoding::key_id::KeyId) -> bool,
) -> Removed {
    let staged = |erased| puts.iter().any(|(at, sample)| {
        *at < ordinal && edit.op.covers(sample.at_micros) && sample.is_erased(&closed) == erased
    });
    let (erased, stands) = change_policy::displaced_samples(
        marked, before == Displaced::Erased, before == Displaced::Standing, staged(true), staged(false),
    );
    Removed { erased, stands }
}

/// Include capacity growth and sorting space before allocating the touch or its address.
pub(super) fn charge_touch(budget: &mut ReadBudget, key: &[u8], end: usize) -> Result<()> {
    budget.charge(change_policy::touch_bytes(key.len(), end, 4 * size_of::<AdapterTouch>()) as u64)
}

/// Adds one event for each erase by unit through `through` that hid rows at its own version and left their names to later
/// records. A page passes that version before it can name the rows, so a reader of the table is told there, once, that what he
/// holds can be erased. A reader of labels is not told whose rows they are: his feed ends. `owed` leaves out what the caller
/// has consumed.
#[allow(clippy::too_many_arguments)]
fn add_closing_touches(
    head: &CapturedHead, request: &AdapterChangesRequest, order: &rtdb_fold_persisted::history::DbHead, through: WriterChangeCursor,
    owed: impl Fn(WriterChangeCursor) -> bool, starts_empty: bool, budget: &mut ReadBudget, touches: &mut Vec<AdapterTouch>,
) -> Result<()> {
    let table = &request.table;
    let receipt = change_event_key(table, ChangeEventOrder::Ledger, &[b"unnamed"]);
    let erasures = RangeErasures::new(head, order, table, request.start().first())?;
    let closings = erasures.closings(|at| {
        request.retains_event(at, receipt) && page_span::reached(through, Version(at), &receipt)
            && owed(WriterChangeCursor::event(Version(at), receipt))
    });
    for at in closings {
        let visibility = scope_column_at_change(head, table, Timestamp::MIN, Some(at));
        let (reads, may_read) = rtdb_typed_model::changes::reads_erased_sample(&request.scope, visibility);
        let starts_empty = starts_empty || request.start().is_empty();
        match erase_notice(ErasedRow { reads, may_read, starts_empty, named: true }) {
            EraseNotice::Show => {}
            EraseNotice::Pass => continue,
            EraseNotice::End => return Err(cursor_expired()),
        }
        charge_touch(budget, &[], 0)?;
        touches.push(AdapterTouch {
            at, event_key: receipt, key: Vec::new(), change: AdapterChange::ErasedUnnamed, before: Vec::new(),
            origin: PutOrigin::Unstated, transition_cut: None, visible: true, withheld: false, latest_erasure: None,
        });
    }
    Ok(())
}

/// Apply the same erasure, authorization, valid-time and before-image rules to one stored row history.
async fn project_row_touches<Fut: Future<Output = Result<Timestamp>> + Send>(
    head: &CapturedHead, storage: &DatabaseFiles, request: &AdapterChangesRequest, budget: &mut ReadBudget,
    key: &[u8], events: &[StoredEvent], erasures: &RangeErasures<'_>,
    scratch: &mut ReadBudget, positions: &mut BTreeMap<Timestamp, u64>,
    erase_times: &mut BTreeMap<u64, EraseBatch>, through: u64, includes: &(impl Fn(u64) -> bool + Sync),
    includes_time: &(impl Fn(Timestamp) -> bool + Sync), within_frontier: &(impl Fn(u64, [u8; 32]) -> bool + Sync),
    time_at: &(impl Fn(u64) -> Fut + Sync), touches: &mut Vec<AdapterTouch>,
) -> Result<Option<u64>> {
    let Some(newest) = events.first() else { return Ok(None); };
    let mut row_memory = budget.projection()?;
    row_memory.charge(events.len().saturating_mul(1024) as u64)?;
    let row = RowHistory { head, request, key, events, erasures };
    let mut erases = stored_erases(row, storage, positions, scratch, through).await?;
    let boundaries = ledger_boundaries(row, newest.iid, &mut erases, through, includes, &mut row_memory)?;
    let (held, erased_from) = held_events(row, storage, positions, scratch, includes, includes_time, within_frontier).await?;
    let changes = retained_changes(row, budget, erases, &erased_from, held)?;
    project_ledger(row, storage, budget, scratch, erase_times, &boundaries, newest.iid, erases.reached,
        within_frontier, time_at, touches).await?;
    project_versions(row, storage, budget, scratch, erase_times, &boundaries, erases.reached,
        &erased_from, changes, touches).await?;
    Ok(erases.reached)
}

#[derive(Clone, Copy)]
struct RowHistory<'a> {
    head: &'a CapturedHead,
    request: &'a AdapterChangesRequest,
    key: &'a [u8],
    events: &'a [StoredEvent],
    erasures: &'a RangeErasures<'a>,
}

type HeldEvent = (u64, [u8; 32], bool);
type RetainedChange<'a> = (usize, &'a StoredEvent, u64, [u8; 32], RowVersion, AdapterChange);

async fn stored_erases(
    row: RowHistory<'_>, storage: &DatabaseFiles, positions: &mut BTreeMap<Timestamp, u64>, scratch: &mut ReadBudget,
    through: u64,
) -> Result<RowErases> {
    let RowHistory { events, head, .. } = row;
    let mut erases = RowErases { newest: None, reached: None };
    for event in events.iter().filter(|event| matches!(event.operation, StoredOperation::Erase)) {
        let at = match recorded_position(event) {
            Some(at) => at,
            None => position_at(head, storage, positions, scratch, event.system_from).await?,
        };
        erases = erases.with(at, through);
    }
    Ok(erases)
}

fn ledger_boundaries(
    row: RowHistory<'_>, iid: Iid, erases: &mut RowErases, through: u64,
    includes: &impl Fn(u64) -> bool, row_memory: &mut ReadBudget,
) -> Result<BTreeMap<u64, NotedErase>> {
    let mut boundaries = BTreeMap::<u64, NotedErase>::new();
    for (at, repair, line) in row.erasures.boundaries_of(iid) {
        *erases = erases.with(at, through);
        if at <= through && includes(at) {
            row_memory.charge(128)?;
            note(&mut boundaries, at, NotedErase { repair, line });
        }
    }
    Ok(boundaries)
}

fn observe_erase(erased_from: &mut SeenRangeErase, event: &StoredEvent) {
    if let StoredOperation::Erase = event.operation {
        erased_from.observe(event);
    }
}

fn hidden_change(event: &StoredEvent, erasures: &RangeErasures<'_>, erased_from: &SeenRangeErase) -> bool {
    erase_step::hidden_write(
        matches!(&event.operation, StoredOperation::Put(_) | StoredOperation::Delete(_)),
        erasures.hides(event), erased_from.covers(event),
    )
}

async fn held_events(
    row: RowHistory<'_>, storage: &DatabaseFiles, positions: &mut BTreeMap<Timestamp, u64>, scratch: &mut ReadBudget,
    includes: &(impl Fn(u64) -> bool + Sync), includes_time: &(impl Fn(Timestamp) -> bool + Sync),
    within_frontier: &(impl Fn(u64, [u8; 32]) -> bool + Sync),
) -> Result<(Vec<Option<HeldEvent>>, SeenRangeErase)> {
    let RowHistory { head, request, events, erasures, .. } = row;
    let table = &request.table;
    // Newest first: an erase hides every put at or below it, and a scoped delete is delivered only after a put
    // the scope could read.
    let mut erased_from = SeenRangeErase::default();
    let mut held = Vec::with_capacity(events.len());
    for event in events {
        held.push(None);
        observe_erase(&mut erased_from, event);
        let recorded = recorded_position(event);
        let in_window = recorded.map_or_else(|| includes_time(event.system_from), includes);
        if !in_window { continue; }
        let hidden = hidden_change(event, erasures, &erased_from);
        let at = change_position(head, storage, event, hidden, recorded, positions, scratch).await?;
        let receipt = writer_change_key(table, event.header());
        if !request.retains_event(at, receipt) { continue; }
        if !within_frontier(at, receipt) { continue; }
        if let Some(slot) = held.last_mut() { *slot = Some((at, receipt, hidden)); }
    }
    Ok((held, erased_from))
}

async fn change_position(
    head: &CapturedHead, storage: &DatabaseFiles, event: &StoredEvent, hidden: bool, recorded: Option<u64>,
    positions: &mut BTreeMap<Timestamp, u64>, scratch: &mut ReadBudget,
) -> Result<u64> {
    let stamped = match &event.operation {
        StoredOperation::Put(cells) if !hidden => written(cells),
        _ => None,
    };
    match stamped.or(recorded) {
        Some(at) => Ok(at),
        None => position_at(head, storage, positions, scratch, event.system_from).await,
    }
}

fn retained_changes<'a>(
    row: RowHistory<'a>, budget: &mut ReadBudget, erases: RowErases, erased_from: &SeenRangeErase, held: Vec<Option<HeldEvent>>,
) -> Result<Vec<RetainedChange<'a>>> {
    let RowHistory { events, .. } = row;
    let order = oldest_first(&held);
    let mut changes = Vec::with_capacity(order.len());
    for index in order {
        let (Some(event), Some(&Some((at, receipt, hidden)))) = (events.get(index), held.get(index)) else {
            return Err(crate::errors::broken_read("A page names an event that its row history lacks"));
        };
        let (version, change) = retained_change(row, event, at, hidden, erases, erased_from, budget)?;
        changes.push((index, event, at, receipt, version, change));
    }
    Ok(changes)
}

fn retained_change(
    row: RowHistory<'_>, event: &StoredEvent, at: u64, hidden: bool, erases: RowErases,
    erased_from: &SeenRangeErase, budget: &mut ReadBudget,
) -> Result<(RowVersion, AdapterChange)> {
    let RowHistory { head, request, key, erasures, .. } = row;
    let (table, scope) = (&request.table, &request.scope);
    let disclose_redaction = redaction_disclosed(scope.for_table(scope_column_at_change(head, table, event.system_from, Some(at)).is_some()));
    let end = change_policy::erase_end_bytes(matches!(event.operation, StoredOperation::Erase), key.len());
    charge_touch(budget, key, end)?;
    let version = RowVersion {
        stored: stored(&event.operation), hidden,
        alone: change_policy::inspect_tombstone(hidden, erased_from.covers(event)) && erasures.slot(event) == Some(Slot::Tombstone),
        // Every version after the cursor is held (`open_window`), so an erase alone can have taken the trace of an image.
        commit: RowCommit { at, newest_erase: erases.newest, discloses: disclose_redaction },
    };
    let change = reported_change(request, key, event, budget, version)?;
    Ok((version, change))
}

fn reported_change(
    request: &AdapterChangesRequest, key: &[u8], event: &StoredEvent, budget: &mut ReadBudget, version: RowVersion,
) -> Result<AdapterChange> {
    let erase_end = || Some([key, &[0u8][..]].concat());
    let change = match version.told() {
        Told::Put => {
            let StoredOperation::Put(cells) = &event.operation else {
                return Err(crate::errors::broken_read("A page shows an image that its row history lacks"));
            };
            AdapterChange::Put { cells: request.retained_image(cells, budget)?, valid: event.valid_time }
        }
        Told::Delete => AdapterChange::Delete,
        Told::ErasedImage => AdapterChange::ErasedImage,
        Told::ErasedRemoval => AdapterChange::ErasedRemoval,
        Told::Erase => AdapterChange::Erase { end: erase_end() },
    };
    Ok(change)
}

fn ledger_entry(events: &[StoredEvent], at: u64, repair: bool) -> LedgerErase {
    LedgerErase {
        repair,
        stored: events.iter().any(|event| matches!(event.operation, StoredOperation::Erase) && recorded_position(event) == Some(at)),
    }
}

#[allow(clippy::too_many_arguments)]
async fn project_ledger<Fut: Future<Output = Result<Timestamp>> + Send>(
    row: RowHistory<'_>, storage: &DatabaseFiles, budget: &mut ReadBudget, scratch: &mut ReadBudget,
    erase_times: &mut BTreeMap<u64, EraseBatch>, boundaries: &BTreeMap<u64, NotedErase>, iid: Iid,
    latest_erasure: Option<u64>, within_frontier: &(impl Fn(u64, [u8; 32]) -> bool + Sync),
    time_at: &(impl Fn(u64) -> Fut + Sync), touches: &mut Vec<AdapterTouch>,
) -> Result<()> {
    let RowHistory { head, request, key, events, .. } = row;
    let (table, scope) = (&request.table, &request.scope);
    for (&at, &NotedErase { repair, line }) in boundaries {
        let erase = ledger_entry(events, at, repair);
        if !erase.is_told() { continue; }
        let time = erase_time(erase_times, scratch, time_at, at).await?;
        let position = Some(at);
        let visible = readable_address(head, table, key, time, position, scope)
            || readable_before(head, table, events, time, position, scope);
        let marker = change_event_key(table, ChangeEventOrder::Ledger, &[&iid.0]);
        if request.retains_event(at, marker) && within_frontier(at, marker) {
            project_marker(row, storage, budget, scratch, erase_times, at, line, time, marker, visible, latest_erasure, touches).await?;
        }
        let receipt = change_event_key(table, ChangeEventOrder::ExactImage, &[&iid.0]);
        if erase_step::repair_due(erase.puts_again(visible), request.retains_event(at, receipt), within_frontier(at, receipt)) {
            repair_slices(row, budget, at, time, receipt, latest_erasure, touches)?;
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn project_marker(
    row: RowHistory<'_>, storage: &DatabaseFiles, budget: &mut ReadBudget, scratch: &ReadBudget,
    erase_times: &mut BTreeMap<u64, EraseBatch>, at: u64, line: EraseLine, time: Timestamp, erase_receipt: [u8; 32],
    visible: bool, latest_erasure: Option<u64>, touches: &mut Vec<AdapterTouch>,
) -> Result<()> {
    let RowHistory { head, request, key, .. } = row;
    let erase_end = || Some([key, &[0u8][..]].concat());
    if erase_ends_feed(head, storage, request, scratch, erase_times, Some(key), time, (at, line), visible).await? {
        return Err(cursor_expired());
    }
    charge_touch(budget, key, key.len().saturating_add(1))?;
    touches.push(AdapterTouch {
        origin: PutOrigin::Unstated, transition_cut: None,
        at, event_key: erase_receipt, key: key.to_vec(),
        change: AdapterChange::Erase { end: erase_end() }, visible,
        before: Vec::new(), withheld: false, latest_erasure,
    });
    Ok(())
}

fn repair_slices(
    row: RowHistory<'_>, budget: &mut ReadBudget, at: u64, time: Timestamp, image_receipt: [u8; 32],
    latest_erasure: Option<u64>, touches: &mut Vec<AdapterTouch>,
) -> Result<()> {
    let RowHistory { head, request, key, events, erasures } = row;
    let (table, scope) = (&request.table, &request.scope);
    let position = Some(at);
    let generation = generation_at(head, table, at);
    let at_cut = |event: &StoredEvent| event_at_or_before(event, time, position) && of_generation(event, generation);
    // The marker clears the key over all valid time, so each slice it still holds is put again. The slices share
    // the one repair receipt the writer signed, so a page delivers them together.
    for (slice, survivor) in erasures.surviving(events, at_cut) {
        if !readable_at(head, table, survivor, time, position, scope) { continue; }
        let StoredOperation::Put(cells) = &survivor.operation else { continue };
        charge_touch(budget, key, 0)?;
        let valid = Interval::from_micros(slice.from, erase_step::slice_end(slice.to))?;
        let cells = request.retained_image(cells, budget)?;
        touches.push(AdapterTouch {
            origin: put_again(head, table, scope, time, at), transition_cut: None,
            at, event_key: image_receipt, key: key.to_vec(),
            change: AdapterChange::Put { cells, valid },
            before: Vec::new(), visible: true, withheld: false, latest_erasure,
        });
    }
    Ok(())
}

fn row_visibility(row: RowHistory<'_>, basis: Basis, event: &StoredEvent, version: RowVersion) -> (bool, bool) {
    let RowHistory { head, request, key, events, .. } = row;
    let (table, scope) = (&request.table, &request.scope);
    let at = basis.position();
    let governed = head.fold().meta.definition(table, basis).is_some_and(|definition| definition.visibility.is_some());
    let admits_marker = admits_reader(scope, &Access { governed });
    let visible = match version.told() {
        Told::Put => readable_at(head, table, event, event.system_from, Some(at), scope),
        Told::ErasedImage | Told::ErasedRemoval => admits_marker,
        Told::Delete => readable_address(head, table, key, event.system_from, Some(at), scope),
        Told::Erase => {
            readable_address(head, table, key, event.system_from, Some(at), scope)
                || readable_before(head, table, events, event.system_from, Some(at), scope)
        }
    };
    (visible, admits_marker)
}

fn prior_images<'a>(
    row: RowHistory<'a>, version: RowVersion, erased_from: &SeenRangeErase, event: &StoredEvent,
    index: usize, generation: u64, reads_prior: impl Fn(&StoredEvent) -> bool,
) -> BeforeImages<&'a StructFields<Value>> {
    let RowHistory { events, erasures, .. } = row;
    let prior = events.iter().skip(index + 1).take_while(move |previous| of_generation(previous, generation));
    if version.asks_ended() {
        change_before_images(prior.map(|previous| {
            let image = prior_image(previous, version, erasures, erased_from, &reads_prior);
            (valid_slice(previous.valid_time), image)
        }), valid_slice(event.valid_time))
    } else {
        BeforeImages { readable: Vec::new(), masked: false }
    }
}

fn prior_image<'a>(
    previous: &'a StoredEvent, version: RowVersion, erasures: &RangeErasures<'_>, erased_from: &SeenRangeErase,
    reads_prior: &impl Fn(&StoredEvent) -> bool,
) -> Option<PriorImage<&'a StructFields<Value>>> {
    let masked = |previous: &StoredEvent| version.commit.replaced_hidden(matches!(previous.operation, StoredOperation::Redacted))
        .then_some(PriorImage::Masked);
    match &previous.operation {
        StoredOperation::Redacted => masked(previous),
        StoredOperation::Put(_) | StoredOperation::Delete(_)
            if erasures.hides(previous) || erased_from.covers(previous) => masked(previous),
        StoredOperation::Put(cells) => reads_prior(previous).then_some(PriorImage::Readable(cells)),
        _ => None,
    }
}

#[allow(clippy::too_many_arguments)]
fn told_images(
    request: &AdapterChangesRequest, event: &StoredEvent, version: RowVersion, visible: bool, admits_marker: bool,
    images: BeforeImages<&StructFields<Value>>, mut change: AdapterChange, budget: &mut ReadBudget,
) -> Result<(super::row_change::Telling, AdapterChange, Vec<(Interval, StructFields<Value>)>)> {
    let mut before = Vec::new();
    let ended = Ended { readable: !images.readable.is_empty(), masked: images.masked };
    let telling = version.telling(ended, visible, admits_marker, event.valid_time == Interval::ALL);
    if matches!(telling.told, Told::ErasedRemoval) { change = AdapterChange::ErasedRemoval; }
    if telling.shows_ended {
        for (valid, cells) in images.readable {
            budget.charge((4 * size_of::<(Interval, StructFields<Value>)>()) as u64)?;
            let cells = request.retained_image(cells, budget)?;
            before.push((Interval::from_micros(valid.from, erase_step::slice_end(valid.to))?, cells));
        }
    }
    Ok((telling, change, before))
}

#[allow(clippy::too_many_arguments)]
async fn project_versions(
    row: RowHistory<'_>, storage: &DatabaseFiles, budget: &mut ReadBudget, scratch: &ReadBudget,
    erase_times: &mut BTreeMap<u64, EraseBatch>, boundaries: &BTreeMap<u64, NotedErase>, latest_erasure: Option<u64>,
    erased_from: &SeenRangeErase, changes: Vec<RetainedChange<'_>>, touches: &mut Vec<AdapterTouch>,
) -> Result<()> {
    let RowHistory { head, request, key, events, .. } = row;
    let (table, scope) = (&request.table, &request.scope);
    for (index, event, at, receipt, version, change) in changes {
        let basis = Basis::new(head.cut().basis.database_id(), at);
        let (visible, admits_marker) = row_visibility(row, basis, event, version);
        check_erase_delivery(row, storage, scratch, erase_times, boundaries, event, at, version, visible).await?;
        // The declaration in force at this commit judges the images that the commit replaces, whatever they were written under.
        let reads_prior = |previous: &StoredEvent| readable_at(head, table, previous, event.system_from, Some(at), scope);
        let generation = generation_at(head, table, at);
        let images = prior_images(row, version, erased_from, event, index, generation, reads_prior);
        let (telling, change, before) = told_images(request, event, version, visible, admits_marker, images, change, budget)?;
        let transition_cut = (telling.can_transit && clear_history(events, index, basis, before.len())).then_some(basis);
        touches.push(AdapterTouch {
            at, event_key: receipt, key: key.to_vec(), change, before, origin: telling.origin,
            transition_cut, visible: telling.visible, withheld: false, latest_erasure,
        });
        if !telling.ends_row { continue; }
        surviving_images(row, budget, event, at, receipt, generation, reads_prior, latest_erasure, touches)?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn surviving_images(
    row: RowHistory<'_>, budget: &mut ReadBudget, event: &StoredEvent, at: u64, receipt: [u8; 32], generation: u64,
    reads_prior: impl Fn(&StoredEvent) -> bool, latest_erasure: Option<u64>, touches: &mut Vec<AdapterTouch>,
) -> Result<()> {
    let RowHistory { head, request, key, events, erasures } = row;
    let (table, scope) = (&request.table, &request.scope);
    let at_cut = |older: &StoredEvent| event_at_or_before(older, event.system_from, Some(at)) && of_generation(older, generation);
    for (slice, survivor) in erasures.surviving(events, at_cut) {
        if std::ptr::eq(survivor, event) || !reads_prior(survivor) { continue; }
        let StoredOperation::Put(cells) = &survivor.operation else { continue };
        charge_touch(budget, key, 0)?;
        let valid = Interval::from_micros(slice.from, erase_step::slice_end(slice.to))?;
        let cells = request.retained_image(cells, budget)?;
        touches.push(AdapterTouch {
            origin: put_again(head, table, scope, event.system_from, at), transition_cut: None,
            at, event_key: receipt, key: key.to_vec(),
            change: AdapterChange::Put { cells, valid },
            before: Vec::new(), visible: true, withheld: false, latest_erasure,
        });
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn check_erase_delivery(
    row: RowHistory<'_>, storage: &DatabaseFiles, scratch: &ReadBudget, erase_times: &mut BTreeMap<u64, EraseBatch>,
    boundaries: &BTreeMap<u64, NotedErase>, event: &StoredEvent, at: u64, version: RowVersion, visible: bool,
) -> Result<()> {
    let RowHistory { head, request, key, erasures, .. } = row;
    // The erase that a boundary at the same version names is this one, and its line counts here.
    let line = boundaries.get(&at).map_or(EraseLine::Own, |noted| noted.line).max(erasures.line_at(at));
    if matches!(version.told(), Told::Erase)
        && erase_ends_feed(head, storage, request, scratch, erase_times, Some(key), event.system_from, (at, line), visible).await?
    {
        return Err(cursor_expired());
    }
    Ok(())
}

fn stored<C, U>(operation: &rtdb_format::event::Operation<C, U>) -> Stored {
    use rtdb_format::event::Operation;
    match operation {
        Operation::Put(_) => Stored::Put,
        Operation::Delete(_) => Stored::Delete,
        Operation::Redacted => Stored::Redacted,
        Operation::Erase => Stored::Erase,
    }
}

/// The retained range includes the predecessor at the admitted floor. For point rows
/// the adjacent older edit settles the entire interval, or this is the first edit.
/// Reject unknown ordering, another edit in the commit and any loss before selection.
fn clear_history(events: &[StoredEvent], index: usize, local: Basis, readable: usize) -> bool {
    let Some(event) = events.get(index) else { return false; };
    let newer = index.checked_sub(1).and_then(|newer| events.get(newer)).map(recorded_position);
    let change = history_entry(event, |written| written == Some(local));
    let prior = events.get(index + 1).map(|prior| history_entry(prior, |written| written.is_some()));
    is_clear(local.position(), newer, change, prior, readable)
}

/// `names` says whether the write that an image names is one that the entry can come from.
fn history_entry(event: &StoredEvent, names: impl Fn(Option<Basis>) -> bool) -> Entry {
    let leaves = match &event.operation {
        StoredOperation::Put(cells) if names(super::adapter_read::written(cells)) => Leaves::Image,
        StoredOperation::Delete(units) if units.encoded().is_none() => Leaves::Nothing,
        StoredOperation::Put(_) | StoredOperation::Delete(_) | StoredOperation::Erase | StoredOperation::Redacted => Leaves::Unknown,
    };
    Entry { at: recorded_position(event), whole: event.valid_time == Interval::ALL, leaves }
}

/// The origin of a put that an erase at `at` repeats. A reader of some rows alone is not told that nothing changed.
fn put_again(head: &CapturedHead, table: &TableRef, scope: &ScopeFilter, time: Timestamp, at: u64) -> PutOrigin {
    if redaction_disclosed(scope.for_table(scope_column_at_change(head, table, time, Some(at)).is_some())) {
        PutOrigin::Again
    } else {
        PutOrigin::Unstated
    }
}

fn redaction_disclosed(access: RowAccess<'_>) -> bool {
    use rtdb_storage_encoding::time::EventOp;
    rtdb_fold_persisted::erasure::project_read_op(EventOp::Redacted, access) == EventOp::Redacted
}

/// A window that no rows are read in, with the time of its end.
struct ChangeWindow { window: ReadWindow, through_time: Timestamp }

pub fn applied_position(head: &CapturedHead) -> u64 { change_policy::applied(head.fold().ordering_position(), head.cut().basis.position()) }

/// The head of the version line and its time, which after a restore is that of the cut it went back to.
async fn applied_cut(head: &CapturedHead, storage: &DatabaseFiles) -> Result<rtdb_storage_encoding::coord::TimedCut> {
    let position = applied_position(head);
    Ok(rtdb_storage_encoding::coord::TimedCut {
        basis: Basis::new(head.cut().basis.database_id(), position),
        system_time: crate::retained_batches::batch_clock(storage.recorded_time(head, position).await, Timestamp::MIN)?,
    })
}

/// The rows whose erase a feed's reader must hear of.
#[derive(Clone, Copy)]
enum Follows<'a> {
    /// The rows that the request selects.
    Rows(&'a AdapterChangesRequest),
    /// Any row: the feed names none here, but what it certified can depend on every table that one of the scopes reads.
    Every(&'a [&'a ScopeFilter]),
}

impl Follows<'_> {
    fn series_floor(self, home: &CapturedHead) -> Option<u64> {
        let series = home.fold().meta.instant_series();
        match self {
            Follows::Rows(request) if series.is_instant_series_table(&request.table) => Some(series.retained_floor().0),
            Follows::Rows(_) | Follows::Every(_) => None,
        }
    }

    /// Whether the feed can have to tell of an erased row of `table`.
    fn follows(self, table: &TableRef) -> bool {
        match self {
            Follows::Rows(request) => *table == request.table,
            Follows::Every(_) => true,
        }
    }

    /// Whether the reader reads every row of every table that the feed follows, so that no erase is a secret to it.
    fn reads_every_row(self) -> bool {
        match self {
            Follows::Rows(request) => request.scope == ScopeFilter::Unrestricted,
            Follows::Every(scopes) => !scopes.is_empty() && scopes.iter().all(|scope| **scope == ScopeFilter::Unrestricted),
        }
    }
}

/// The restore as a marker for a cursor in `[cap, at)`, or none for a reader at the cap who may hold a row that an erase
/// of the interval removed. The restore undid the batch of that erase but not the erase, and the feed that goes on after
/// the marker never tells of it.
async fn past_restore(
    head: &CapturedHead, order: &rtdb_fold_persisted::HeadState, storage: &DatabaseFiles, start: PageStart,
    mark: rtdb_history::lineage::RestoreMark, follows: Follows<'_>, cells: Option<rtdb_domain::cell::CellRange>,
) -> Result<Option<PastRestore>> {
    if let Some(past) = PastRestore::inside(start.after, mark.position, mark.at) { return Ok(Some(past)); }
    let starts_empty = start.is_empty();
    // Below their floor the series have let go of their marks, so an erase of the interval can be missing from the list.
    // A feed that names no rows meets that floor here alone.
    let series = order.meta.instant_series();
    if matches!(follows, Follows::Every(_)) && !starts_empty && series.has_tables() && start.after < series.retained_floor().0 {
        return Ok(None);
    }
    let (head, _rows) = head.telling(storage, |table| follows.follows(table), mark.position.saturating_add(1)).await?;
    let erases = interval_erases(&head, order, storage, mark, follows, cells).await?;
    Ok(PastRestore::new(starts_empty, &erases))
}

/// Every table that an erase after `cap` can have taken a row or a sample of.
fn tables_with_erases(head: &CapturedHead, order: &rtdb_fold_persisted::HeadState, cap: u64) -> BTreeSet<TableRef> {
    let masks = head.fold().snapshot().lineage_erasures();
    // An erase that has not named its rows can have taken one of any table.
    let unnamed = masks.closings().next().map(|_| head.fold().snapshot().tables()).unwrap_or_default();
    // The masks name every table with an applied erase, and the catalog each one with an erase they lack yet.
    let pending = head.fold().catalog().tables()
        .filter(|table| head.fold().catalog().last_erase(table).is_some_and(|erase| erase.0 > cap));
    masks.erased_tables().chain(pending).chain(&unnamed).chain(order.meta.instant_series().erased().keys())
        .filter(|table| table.schema != rtdb_fold_core::temporal::time_map::SCHEMA).cloned().collect()
}

/// Adds the newest erase of a sample of the series `table`. The masks name no sample. The series mark each table that lost one,
/// with every erase that did.
fn add_series_erase(
    erases: &mut Vec<IntervalErase>, head: &CapturedHead, order: &rtdb_fold_persisted::HeadState,
    mark: rtdb_history::lineage::RestoreMark, table: &TableRef, scope: &ScopeFilter,
) {
    let cap = mark.position;
    let visibility = crate::scope_filter::scope_column_at_cut(head, table, Basis::new(head.cut().basis.database_id(), cap));
    let marks = order.meta.instant_series().erased().get(table);
    if let Some(at) = marks.and_then(|marks| marks.newest_within(cap, false, mark.at)) {
        let (reads, may_read) = rtdb_typed_model::changes::reads_erased_sample(scope, visibility);
        // A joined span can end above the marker, and one of its erases can lie in the interval.
        erases.push(IntervalErase { at: at.min(mark.at), reads, may_read });
    }
}

/// Adds each erase of the interval that has not named the rows it took of `table`.
fn add_unnamed_erases(
    erases: &mut Vec<IntervalErase>, head: &CapturedHead, boundaries: &RangeErasures<'_>,
    mark: rtdb_history::lineage::RestoreMark, table: &TableRef, scope: &ScopeFilter,
) {
    for at in boundaries.closings(|at| page_step::undone_at(at, mark.position, mark.at)) {
        let (reads, may_read) = rtdb_typed_model::changes::reads_erased_sample(scope, scope_column_at_change(head, table, Timestamp::MIN, Some(at)));
        erases.push(IntervalErase { at, reads, may_read });
    }
}

/// The erases of the interval that name a row between `iids`, in one of `cells`.
fn named_erases(
    boundaries: &RangeErasures<'_>, iids: std::ops::RangeInclusive<Iid>, mark: rtdb_history::lineage::RestoreMark,
    cells: Option<rtdb_domain::cell::CellRange>,
) -> BTreeSet<(u64, EraseLine)> {
    let cap = mark.position;
    boundaries.boundaries(iids)
        .filter(|(iid, at, _)| (cap + 1..=mark.at).contains(at)
            && cells.is_none_or(|cells| cells.contains(rtdb_domain::cell::Cell::At(iid.cell()))))
        .map(|(_, at, line)| (at, line)).collect()
}

/// Adds the erases at `positions`, each of a row of `[lo, hi)`, with what the scope read of it.
#[allow(clippy::too_many_arguments)]
async fn add_named_erases(
    erases: &mut Vec<IntervalErase>, head: &CapturedHead, storage: &DatabaseFiles, scratch: &ReadBudget,
    table: &TableRef, scope: &ScopeFilter, (lo, hi): (&[u8], Option<&[u8]>), positions: BTreeSet<(u64, EraseLine)>,
) -> Result<()> {
    let place = within_one_place(lo, hi);
    for (at, line) in positions {
        let reads = reads_range(head, table, scope, lo, place, Timestamp::MIN, Some(at));
        let may_read = !reads && may_have_read(
            head, storage, table, scope, scratch, &mut BTreeMap::new(), place.then_some(lo), Timestamp::MIN, (at, line),
        ).await?;
        erases.push(IntervalErase { at, reads, may_read });
    }
    Ok(())
}

/// Adds the erases of the rows of `table` in `ranges`, or of all its rows where no range is given.
#[allow(clippy::too_many_arguments)]
async fn add_row_erases(
    erases: &mut Vec<IntervalErase>, head: &CapturedHead, order: &rtdb_fold_persisted::HeadState, storage: &DatabaseFiles,
    mark: rtdb_history::lineage::RestoreMark, cells: Option<rtdb_domain::cell::CellRange>,
    (table, ranges, scope): (&TableRef, &[(Vec<u8>, Option<Vec<u8>>)], &ScopeFilter), scratch: &ReadBudget,
) -> Result<()> {
    let boundaries = RangeErasures::new(head, &order.meta, table, mark.position.saturating_add(1))?;
    add_unnamed_erases(erases, head, &boundaries, mark, table, scope);
    let row_iids = head.row_iids(table);
    let whole = [(Vec::new(), None)];
    let ranges = if ranges.is_empty() { &whole[..] } else { ranges };
    for (lo, hi) in ranges {
        if page_step::holds_no_key(hi.as_ref().map(|end| (end.is_empty(), lo >= end))) { continue; }
        let positions = named_erases(&boundaries, feed_iid_bounds(&row_iids, lo, hi.as_deref()), mark, cells);
        add_named_erases(erases, head, storage, scratch, table, scope, (lo.as_slice(), hi.as_deref()), positions).await?;
    }
    Ok(())
}

/// Every erase of the interval that the restore `mark` undid the batches of, over the rows that `follows` names. `head`
/// holds the rows and `order` places the erases on the line. A listing that cannot read all of them ends in an error.
async fn interval_erases(
    head: &CapturedHead, order: &rtdb_fold_persisted::HeadState, storage: &DatabaseFiles,
    mark: rtdb_history::lineage::RestoreMark, follows: Follows<'_>, cells: Option<rtdb_domain::cell::CellRange>,
) -> Result<IntervalErases> {
    let cap = mark.position;
    let mut erases = Vec::new();
    let selected;
    let requests: Vec<(&TableRef, &[(Vec<u8>, Option<Vec<u8>>)], &ScopeFilter)> = match follows {
        Follows::Rows(request) => vec![(&request.table, request.ranges.as_slice(), &request.scope)],
        Follows::Every(scopes) => {
            selected = tables_with_erases(head, order, cap);
            selected.iter().flat_map(|table| scopes.iter().map(move |scope| (table, Default::default(), *scope))).collect()
        }
    };
    let scratch = storage.read_budget()?;
    let from = rtdb_storage_encoding::coord::TimedCut { basis: Basis::new(head.cut().basis.database_id(), cap), system_time: Timestamp::MIN };
    for (table, ranges, scope) in requests {
        head.check_erasure_pending(from, std::slice::from_ref(table)).await?;
        if order.meta.instant_series().is_instant_series_table(table) {
            add_series_erase(&mut erases, head, order, mark, table, scope);
        } else {
            add_row_erases(&mut erases, head, order, storage, mark, cells, (table, ranges, scope), &scratch).await?;
        }
    }
    Ok(IntervalErases::whole(cap, mark.at, erases))
}

async fn change_window(
    head: &CapturedHead, storage: &DatabaseFiles, start: PageStart, through: Option<u64>, min_floor: u64, follows: Follows<'_>,
) -> Result<Opened<ChangeWindow>> {
    let current = applied_cut(head, storage).await?;
    let time = |position: u64| batch_time_at(head, storage, current, position);
    match open_window(head, head, None, storage, start, through, current.basis.position(), min_floor, follows, &time).await? {
        FeedSpan::Covered(window) => {
            let through_time = time(window.through).await?;
            Ok(FeedSpan::Covered(ChangeWindow { window, through_time }))
        }
        FeedSpan::Restored(past) => Ok(FeedSpan::Restored(past)),
        FeedSpan::Expired(ended) => Ok(FeedSpan::Expired(ended)),
    }
}

/// The time of the cursor and the version that a page from `start` may read through, or why its reader has to start over.
/// `seen` is the last version that the page can show. Every feed is admitted here. A single head is its own `owner`.
#[allow(clippy::too_many_arguments)]
async fn open_window<Fut: Future<Output = Result<Timestamp>> + Send>(
    home: &CapturedHead, owner: &CapturedHead, cells: Option<rtdb_domain::cell::CellRange>, storage: &DatabaseFiles,
    start: PageStart, through: Option<u64>, seen: u64, min_floor: u64, follows: Follows<'_>,
    time: &(impl Fn(u64) -> Fut + Sync),
) -> Result<Opened<ReadWindow>> {
    let after = start.after;
    let upper = start.reach(through, seen, CHANGE_WINDOW);
    let history = FeedHistory::from_head(home);
    let ending = FeedEnding::of(home, follows, start);
    let settled_series = follows.series_floor(home);
    // A retired ledger entry names no row, so a cursor before its erase would pass the erase and never hear of it. So would one
    // under masks that left the rows in the ledger, and each entry point reads those first ([`CapturedHead::telling`]).
    let asked = |table: &TableRef| follows.follows(table);
    let named = owner.fold().erases_named_from(asked).max(home.fold().erases_named_from(asked));
    let named = named.map(|at| at.0);
    let min_floor = floor_of(min_floor, settled_series, owner.floor_version().0, home.floor_version().0, named);
    let floor_time = owner.history_floor().max(home.history_floor());
    let floor = |least| readable_floor(home, storage, start, seen, min_floor, floor_time, follows, least);
    let cursor = Cursor {
        start, seen, floor: min_floor, named,
        restore: history.restore(after).map(|mark| (mark.position, mark)),
    };
    let ends_here = match cursor.opening() {
        Opening::Open { ends_here } => ends_here,
        Opening::Unread => return ending.end(WhyEnded::Unread { readable: floor(after).await? }, time).await.map(FeedSpan::Expired),
        Opening::Restored(mark) => {
            return restored_window(owner, home, storage, start, mark, follows, cells, &ending, time).await;
        }
        Opening::Ahead => return Err(Anomaly::from_code(crate::errors::BASIS_UNRETAINED, "The cursor is past the applied head")),
    };
    let Some(after_time) = retained_clock(home, storage, start, seen, min_floor, floor_time, time).await? else {
        return ending.end(WhyEnded::Unread { readable: floor(after).await? }, time).await.map(FeedSpan::Expired);
    };
    let through = page_through_bound(&history, after, upper, ends_here)?;
    Ok(FeedSpan::Covered(ReadWindow { after_time, through }))
}

fn page_through_bound(history: &FeedHistory<'_>, after: u64, upper: u64, ends_here: bool) -> Result<u64> {
    if ends_here { Ok(after) } else { Ok(history.bound(after, upper)?.through) }
}

async fn retained_clock<Fut: Future<Output = Result<Timestamp>> + Send>(
    home: &CapturedHead, storage: &DatabaseFiles, start: PageStart, seen: u64,
    min_floor: u64, floor_time: Timestamp, time: &(impl Fn(u64) -> Fut + Sync),
) -> Result<Option<Timestamp>> {
    let Some(after_time) = optional_batch_time(time, start.after).await? else { return Ok(None) };
    if cursor_is_expired(home, storage, start, seen, min_floor, after_time, floor_time).await? {
        return Ok(None);
    }
    Ok(Some(after_time))
}

#[allow(clippy::too_many_arguments)]
async fn readable_floor(
    home: &CapturedHead, storage: &DatabaseFiles, start: PageStart, seen: u64,
    min_floor: u64, floor_time: Timestamp, follows: Follows<'_>, least: u64,
) -> Result<u64> {
    let raised = home.raised_floor();
    let kept = if erase_step::floor_is_known(floor_time == Timestamp::MIN, raised.map(|floor| floor.time.0), floor_time.0) {
        min_floor
    } else {
        let survivor = storage.first_surviving_version_at_or_after(home, floor_time).await?;
        erase_step::surviving_floor(survivor, home.cut().basis.position(), seen, min_floor)
    };
    let at = rtdb_typed_model::changes::floor_after(start.after, start.inside, kept.max(least));
    Ok(at)
}

#[allow(clippy::too_many_arguments)]
async fn restored_window<Fut: Future<Output = Result<Timestamp>> + Send>(
    owner: &CapturedHead, home: &CapturedHead, storage: &DatabaseFiles, start: PageStart,
    mark: rtdb_history::lineage::RestoreMark, follows: Follows<'_>, cells: Option<rtdb_domain::cell::CellRange>,
    ending: &FeedEnding<'_>, time: &(impl Fn(u64) -> Fut + Sync),
) -> Result<Opened<ReadWindow>> {
    let Some(past) = past_restore(owner, home.fold(), storage, start, mark, follows, cells).await? else {
        return ending.end(WhyEnded::Erased, time).await.map(FeedSpan::Expired);
    };
    let cap_time = restore_cap_time(time, mark.position).await?;
    Ok(FeedSpan::Restored(RestoredFeed { past, cap_time }))
}

/// The ordinary feed cursor, restore and floor rules, with no row data. `scopes` are those the feed's reader reads under.
#[allow(clippy::too_many_arguments)]
pub async fn read_adapter_progress(
    head: &CapturedHead, storage: &DatabaseFiles, after: u64, include_after: bool, through: Option<u64>, min_floor: u64,
    scopes: &[&ScopeFilter],
) -> Result<AdapterChanges> {
    let start = PageStart { after, inside: include_after };
    let (head, _rows) = head.telling(storage, |_| true, start.first()).await?;
    let head = &*head;
    match change_window(head, storage, start, through, min_floor, Follows::Every(scopes)).await? {
        FeedSpan::Restored(past) => Ok(past.into()),
        FeedSpan::Expired(ended) => Ok(ended.into()),
        FeedSpan::Covered(ChangeWindow { window: ReadWindow { through, .. }, through_time }) => Ok(AdapterChanges::Touches {
            seen: applied_position(head),
            through,
            through_event: None,
            touches: Vec::new(),
            markers: Vec::new(),
            times: BTreeMap::from([(through, through_time)]),
            memory: Arc::new(storage.read_budget()?),
            named_by: None,
        }),
    }
}

pub(crate) fn valid_slice(interval: Interval) -> ValidTime {
    ValidTime::stored(interval.lower().0, interval.upper().0)
}

/// The visibility that a change at `time` is judged by. Only an earlier image that records no position is judged by its time.
pub(super) fn scope_column_at_change<'a>(head: &'a CapturedHead, table: &TableRef, time: Timestamp, position: Option<u64>) -> Option<&'a rtdb_domain::scope::ScopeTagColumn> {
    match position {
        Some(position) => crate::scope_filter::scope_column_at_cut(head, table, Basis::new(head.cut().basis.database_id(), position)),
        None => crate::scope_filter::scope_column_at(head, table, time),
    }
}

fn readable_address(head: &CapturedHead, table: &TableRef, key: &[u8], time: Timestamp, position: Option<u64>, scope: &ScopeFilter) -> bool {
    let visibility = scope_column_at_change(head, table, time, position);
    match (scope, scope.for_table(visibility.is_some())) {
        (ScopeFilter::Scoped { .. }, access) => {
            visibility.is_some_and(|visibility| visibility.column == "_key_prefix")
                && rtdb_storage_encoding::row_key::split_key(key).is_some_and(|(place, _)| access.admits(Some(&place)))
        }
        (_, access) => access == RowAccess::All,
    }
}

/// Whether the keys of `[lo, hi)` all lie in one place, which `lo` names.
fn within_one_place(lo: &[u8], hi: Option<&[u8]>) -> bool {
    split_key(lo).and_then(|(place, _)| row_prefix_range(&place)).is_some_and(|(start, end)| {
        requested(&start, end.as_deref()).covers(requested(lo, hi))
    })
}

/// Whether the scope reads every row that the range at `lo` can hold.
fn reads_range(
    head: &CapturedHead, table: &TableRef, scope: &ScopeFilter, lo: &[u8], within_one_place: bool, time: Timestamp, position: Option<u64>,
) -> bool {
    match scope {
        ScopeFilter::Scoped { .. } => within_one_place && readable_address(head, table, lo, time, position, scope),
        _ => scope.for_table(scope_column_at_change(head, table, time, position).is_some()) == RowAccess::All,
    }
}

/// Whether the erase recorded at `at` ends the request's feed: its reader may hold the erased row and `visible` says that
/// the feed cannot show it the erase.
#[allow(clippy::too_many_arguments)]
async fn erase_ends_feed(
    head: &CapturedHead, storage: &DatabaseFiles, request: &AdapterChangesRequest, scratch: &ReadBudget,
    batches: &mut BTreeMap<u64, EraseBatch>, key: Option<&[u8]>, time: Timestamp, erase: (u64, EraseLine), visible: bool,
) -> Result<bool> {
    let may_read = visible
        || may_have_read(head, storage, &request.table, &request.scope, scratch, batches, key, time, erase).await?;
    Ok(erase_notice(ErasedRow {
        reads: visible, may_read, named: true,
        starts_empty: request.start().is_empty(),
    }) == EraseNotice::End)
}

/// The place and the id that `key` names, where the table's label is its rows' place.
fn labelled_place<'a>(key: Option<&'a [u8]>, visibility: Option<&rtdb_domain::scope::ScopeTagColumn>) -> Option<(Vec<u8>, &'a [u8])> {
    key.filter(|_| visibility.is_some_and(|visibility| visibility.column == "_key_prefix")).and_then(split_key)
}

/// Whether a reader who cannot be shown the erase recorded at `at` may have read its row. A place label is judged by the
/// row's place, where `key` names one. Any other is judged by the labels the erasing batch recorded. Where those are no
/// longer held, or the erase is another database's and no batch here recorded them, the reader may have read the row.
#[allow(clippy::too_many_arguments)]
async fn may_have_read(
    head: &CapturedHead, storage: &DatabaseFiles, table: &TableRef, scope: &ScopeFilter, scratch: &ReadBudget,
    batches: &mut BTreeMap<u64, EraseBatch>, key: Option<&[u8]>, time: Timestamp, (at, line): (u64, EraseLine),
) -> Result<bool> {
    let visibility = scope_column_at_change(head, table, time, Some(at));
    let access = scope.for_table(visibility.is_some());
    let place = labelled_place(key, visibility);
    let reader = erase_reader(scope, visibility.is_some());
    let remains = match (reader, place, scope) {
        (Reader::Labels, Some((place, _)), _) => Remains::Place(access.admits(Some(&place))),
        (Reader::Labels, None, ScopeFilter::Scoped { labels }) if line == EraseLine::Own => {
            Remains::Recorded(match batches.get(&at).and_then(|batch| batch.names) {
                Some(names) => names,
                None => {
                    let names = match storage.batch_names(head, scratch.memory(), labels, at).await? { Some(v) => v, None => true };
                    if let Some(batch) = batches.get_mut(&at) { batch.names = Some(names); }
                    names
                }
            })
        }
        _ => Remains::Unknown,
    };
    let (reads, may_read) = read_erased(reader, remains);
    Ok(step::erased_label_reader_may_have_read(reader == Reader::Labels, reads, may_read))
}

/// The commit of the newest drop of the table at or below `at`, zero without one.
pub(super) fn generation_at(head: &CapturedHead, table: &TableRef, at: u64) -> u64 {
    head.fold().meta.definition_at_version(table, Version(at)).map_or(0, |definition| definition.generation)
}

/// Whether `event` belongs to the table that began at `generation`. A drop deletes no stored row, so the rows of the
/// dropped table still stand in the history, and a table defined again never held them.
pub(super) fn of_generation(event: &StoredEvent, generation: u64) -> bool {
    !rtdb_fold_persisted::census::predates_generation(generation, recorded_position(event))
}

pub(crate) fn readable(head: &CapturedHead, table: &TableRef, event: &StoredEvent, scope: &ScopeFilter) -> bool {
    readable_at(head, table, event, event.system_from, recorded_position(event), scope)
}

fn readable_at(head: &CapturedHead, table: &TableRef, event: &StoredEvent, time: Timestamp, position: Option<u64>, scope: &ScopeFilter) -> bool {
    let StoredOperation::Put(cells) = &event.operation else { return false };
    readable_cells(cells, scope, scope_column_at_change(head, table, time, position))
}

use crate::scope_filter::readable_cells;

/// A restricted feed sees a deletion only if it could read an earlier put of the key.
fn readable_before(head: &CapturedHead, table: &TableRef, events: &[StoredEvent], time: Timestamp, position: Option<u64>, scope: &ScopeFilter) -> bool {
    let access = scope.for_table(scope_column_at_change(head, table, time, position).is_some());
    let is_earlier = |event: &&StoredEvent| point_of(event).is_before(LinePoint { version: position, time: time.0 });
    match access {
        RowAccess::Hidden => false,
        RowAccess::All if !matches!(scope, ScopeFilter::Scoped { .. }) => true,
        RowAccess::All | RowAccess::Labels(_) => events.iter().filter(is_earlier)
            .any(|event| readable(head, table, event, scope)),
    }
}

fn written(cells: &rtdb_value::ordered::StructFields<Value>) -> Option<u64> {
    super::adapter_read::written(cells).map(Basis::position)
}

fn point_of(event: &StoredEvent) -> LinePoint { LinePoint { version: recorded_position(event), time: event.system_from.0 } }

fn event_at_or_before(event: &StoredEvent, time: Timestamp, position: Option<u64>) -> bool {
    point_of(event).is_through(LinePoint { version: position, time: time.0 })
}

/// Whether the histories have lost a version after the cursor. Every feed asks here, so no path has a rule of its own.
async fn cursor_is_expired(
    home: &CapturedHead, storage: &DatabaseFiles, start: PageStart, seen: u64, min_floor: u64, after_time: Timestamp,
    floor_time: Timestamp,
) -> Result<bool> {
    let dropped = after_time < floor_time && floor_drops_a_version(home, storage, start, seen, floor_time).await?;
    Ok(rtdb_typed_model::changes::expired(start.after, min_floor, after_time.0, floor_time.0, dropped))
}

/// Whether the time floor passed a version that a page from `start` can show, up to `seen`. The page of a follower at the
/// newest version shows none, however old that version is. A database younger than its window has no version older than its
/// floor, and its histories are whole although the floor is above the first cursor's time. A fork or an import holds the
/// batch times it inherited, so the versions its source could prune are found here.
async fn floor_drops_a_version(
    home: &CapturedHead, storage: &DatabaseFiles, start: PageStart, seen: u64, floor_time: Timestamp,
) -> Result<bool> {
    // Another owner can hold a version whose time Home does not.
    if !home.state().holds_full_history() { return Ok(shows(start, seen, seen)); }
    let below = match storage.first_surviving_version_at_or_after(home, floor_time).await? {
        Some(first) => first.saturating_sub(1),
        None => home.cut().basis.position(),
    };
    if storage.recorded_time(home, below).await?.is_none() { return Ok(false); }
    // A merge also takes an image that ended at the floor itself, so a version at that time counts as passed.
    let later = storage.first_surviving_version_at_or_after(home, floor_time.following_or_last()).await?;
    Ok(shows(start, last_passed(later, home.cut().basis.position()), seen))
}

async fn batch_time_at(
    head: &CapturedHead, storage: &DatabaseFiles, current: rtdb_storage_encoding::coord::TimedCut, position: u64,
) -> Result<Timestamp> {
    match step::batch_time_source(position, current.basis.position(), head.cut().basis.position(), head.fold().ordering_position()) {
        step::BatchTimeSource::GenesisMin => Ok(Timestamp::MIN),
        step::BatchTimeSource::CurrentCut => Ok(current.system_time),
        step::BatchTimeSource::RecordedOrMin => {
            Ok(match storage.recorded_time(head, position).await? { Some(t) => t, None => Timestamp::MIN })
        }
        step::BatchTimeSource::BatchStorage => storage.batch_time(head, position).await,
    }
}

/// Whether the store says that it no longer retains the position. An object or a part of the history that is only missing
/// says nothing of the retained floor.
fn is_unretained_position(error: &Anomaly) -> bool {
    use rtdb_value::error::NotFoundKind;
    matches!(error.code.detail, Some(public::CUT_RETIRED | public::UNKNOWN_BASIS)) || matches!(error.kind,
        rtdb_value::error::Kind::NotFound(NotFoundKind::NotRetained)
            | rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::ReadExpired)
    )
}

async fn optional_batch_time<Fut: Future<Output = Result<Timestamp>> + Send>(
    time: &(impl Fn(u64) -> Fut + Sync), position: u64,
) -> Result<Option<Timestamp>> {
    match time(position).await {
        Ok(time) => Ok(Some(time)),
        Err(error) if is_unretained_position(&error) => Ok(None),
        Err(error) => Err(error),
    }
}

async fn restore_cap_time<Fut: Future<Output = Result<Timestamp>> + Send>(
    time: &(impl Fn(u64) -> Fut + Sync), cap: u64,
) -> Result<Option<Timestamp>> {
    match change_policy::restore_time_position(cap) {
        Some(at) => optional_batch_time(time, at).await,
        None => Ok(None),
    }
}

/// The feed that a page from `start` belongs to, as its end needs it.
struct FeedEnding<'a> {
    /// The head whose line the reader follows. It is applied through every erase that a page of the feed can meet.
    home: &'a CapturedHead,
    start: PageStart,
    /// The reader reads every row that the feed follows.
    whole: bool,
}

impl<'a> FeedEnding<'a> {
    fn of(home: &'a CapturedHead, follows: Follows<'_>, start: PageStart) -> Self {
        Self { home, start, whole: follows.reads_every_row() }
    }

    async fn end<Fut: Future<Output = Result<Timestamp>> + Send>(
        &self, why: WhyEnded, time: &(impl Fn(u64) -> Fut + Sync),
    ) -> Result<EndedFeed> {
        let end = feed_end(self.whole, self.start.after, self.start.inside, applied_position(self.home), why);
        // A reader of labels gets the same for every cause, because all of it is made of the cursor and the head alone.
        if matches!(end, FeedEnd::Anew { .. }) {
            return Ok(EndedFeed { end, time: None, restores: MissedRestores::of(self.home, end.at()) });
        }
        let restores = match FeedHistory::from_head(self.home).coverage(end.at()) {
            None => MissedRestores::Never,
            Some(mark) => MissedRestores::Last(ExpiredRestore {
                cap: mark.position,
                at: mark.at,
                cap_time: restore_cap_time(time, mark.position).await?,
            }),
        };
        let time = optional_batch_time(time, end.at()).await?;
        Ok(EndedFeed { end, time, restores })
    }
}

/// The end of a feed at the whole commit `after`, below the floor of the archive that it reads, for a reader of every row.
pub fn end_below_floor(home: &CapturedHead, after: u64, floor: u64) -> (FeedEnd, MissedRestores) {
    let end = feed_end(true, after, false, applied_position(home), WhyEnded::Unread { readable: floor });
    (end, MissedRestores::of(home, end.at()))
}

/// What a page learned of one erasing batch.
#[derive(Clone, Copy)]
struct EraseBatch {
    time: Timestamp,
    /// Whether the batch names a label the page's reader reads.
    names: Option<bool>,
}

/// Reads the receiving line's time for the positioned cut once per page.
async fn erase_time<Fut: Future<Output = Result<Timestamp>> + Send>(
    times: &mut BTreeMap<u64, EraseBatch>, scratch: &mut ReadBudget, time_at: &(impl Fn(u64) -> Fut + Sync), at: u64,
) -> Result<Timestamp> {
    match times.entry(at) {
        std::collections::btree_map::Entry::Occupied(held) => Ok(held.get().time),
        std::collections::btree_map::Entry::Vacant(slot) => {
            scratch.charge(128)?;
            Ok(slot.insert(EraseBatch { time: time_at(at).await?, names: None }).time)
        }
    }
}

/// The position of the batch whose system time is `time`, bisected once per distinct time.
async fn position_at(
    head: &CapturedHead, storage: &DatabaseFiles, positions: &mut BTreeMap<Timestamp, u64>, scratch: &mut ReadBudget, time: Timestamp,
) -> Result<u64> {
    if let Some(position) = positions.get(&time) { return Ok(*position); }
    scratch.charge(128)?;
    let position = storage.batch_written_at(head, time).await?;
    positions.insert(time, position);
    Ok(position)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_keys::lineage::LineageKeys;
    use rtdb_storage_encoding::{id::{KEY_PREFIX_COLUMN, PlacementClass, RowIids}, row_key::row_key};
    use rtdb_value::id::EntityId;

    #[test]
    fn retained_images_charge_only_selected_payloads_before_copying() {
        let mut request = AdapterChangesRequest {
            table: TableRef::new("app", "products"), columns: Some(["title".into()].into()),
            ranges: Vec::new(), after: 0, after_event: None, pinned_rows: Default::default(), scan_events: None,
            through: None, scope: ScopeFilter::Unrestricted,
        };
        let cells = StructFields::from([
            ("_key_prefix".into(), Value::Binary(b"home".to_vec())),
            ("title".into(), Value::Utf8("lamp".into())),
            ("notes".into(), Value::Utf8("x".repeat(65536))),
        ]);
        let selected = request.retained_image(&cells, &mut ReadBudget::new(8192).unwrap()).unwrap();
        assert_eq!(selected.len(), 2);
        assert_eq!(selected.get("_key_prefix"), cells.get("_key_prefix"));
        assert_eq!(selected.get("title"), cells.get("title"));
        request.columns = None;
        assert!(request.retained_image(&cells, &mut ReadBudget::new(8192).unwrap()).is_err());
    }

    #[test]
    fn only_a_local_point_write_over_settled_history_can_bind_a_transition() {
        let local = Basis::new([1; 16], 101);
        let put = |cut: Basis| StoredEvent {
            position: None, origin: None, commit_position: 0,
            entity_key: None, iid: Iid([1; 16]), system_from: Timestamp(10),
            valid_time: Interval::ALL, recency: None,
            operation: StoredOperation::Put(StructFields::from([(
                rtdb_schema_vocab::SystemColumn::WrittenBasis.name().into(), Value::Binary(cut.to_bytes().to_vec()),
            )])),
        };
        let current = put(local);
        let prior = put(Basis::new([1; 16], 100));
        assert!(clear_history(std::slice::from_ref(&current), 0, local, 0));
        assert!(!clear_history(std::slice::from_ref(&current), 0, Basis::new([2; 16], 101), 0));
        let pair = [current.clone(), prior.clone()];
        assert!(clear_history(&pair, 0, local, 1));
        assert!(!clear_history(&pair, 0, local, 0));
        let same = [current.clone(), current.clone()];
        assert!(!clear_history(&same, 0, local, 1));
        assert!(!clear_history(&same, 1, local, 0));
        let fragment = StoredEvent { valid_time: Interval::from_micros(0, 5).unwrap(), ..prior.clone() };
        assert!(!clear_history(&[current.clone(), fragment], 0, local, 1));
        let erased = StoredEvent { operation: StoredOperation::Redacted, ..prior };
        assert!(!clear_history(&[current, erased], 0, local, 0));
    }

    #[tokio::test]
    async fn overlapping_ranges_share_one_edit_but_preserve_each_erase_repair() {
        use rtdb_fold_core::erasure::{ErasedSubjects, LineageErasures};
        use rtdb_fold_persisted::{PartitionState, live::TransactionBuffer};
        use rtdb_storage_encoding::position::{TransactionKey, TxId};

        let database = [1; 16];
        let base = CapturedHead::empty_in_memory(database);
        let rows = PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys()).unwrap();
        let storage = DatabaseFiles::from(Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(
            1 << 20, rtdb_effects::system::monotonic(),
        )));
        let table = TableRef::new("app", "products");
        let a = row_key(b"a", b"lamp");
        let b = row_key(b"b", b"lamp");
        let mut masks = LineageErasures::default();
        for version in [1, 2] {
            let tx = TransactionKey { tx_id: TxId(version), system_time: Timestamp(20) };
            let mut batch = TransactionBuffer::new(rows.snapshot(), tx, rtdb_budget::memory::MemoryBudget::new(1 << 20)).unwrap();
            for key in [&b, &a] {
                if version == 1 && key == &a { continue; }
                let basis = Basis::new(database, version as u64);
                batch.put_byte_key(table.clone(), StructFields::from([
                    ("_id".into(), Value::Binary(key.clone())),
                    (rtdb_schema_vocab::SystemColumn::WrittenBasis.name().into(), Value::Binary(basis.to_bytes().to_vec())),
                    ("score".into(), Value::I64(version)),
                ]), Interval::ALL).unwrap();
            }
            if version == 2 {
                let iid = batch.last_buffered_event(&table).unwrap().iid;
                for (version, target) in [(1, iid), (3, Iid([7; 16]))] {
                    masks.record_boundaries(database, &ErasedSubjects {
                        version, t_e: Timestamp(version as i64 * 10),
                        tables: BTreeMap::from([(table.clone(), BTreeMap::from([(target, 0)]))]),
                        versions: BTreeMap::new(),
                    });
                }
            }
            rows.apply(&batch.stage().unwrap()).unwrap();
        }
        let cut = rtdb_storage_encoding::coord::TimedCut { basis: Basis::new(database, 3), system_time: Timestamp(30) };
        let head = CapturedHead::from(base.state().clone().with_snapshot(rows.snapshot())
            .with_meta(Arc::new(base.state().meta.advance(cut).unwrap())).with_lineage_erasures(Arc::new(masks)));
        let request = AdapterChangesRequest {
            columns: Some(["score".into()].into()), table, ranges: vec![(Vec::new(), None), (a.clone(), None)],
            after: 1, after_event: None, pinned_rows: Default::default(), scan_events: None, through: Some(3), scope: ScopeFilter::Unrestricted,
        };
        let touches = collect_touches(&head, &storage, &request, &mut storage.read_budget().unwrap(),
            1, Timestamp(20), 3, Timestamp(30), &Nomination::default(), &|_| async { Ok(Timestamp(30)) }, head.fold(), None,
        ).await.unwrap();
        let edits = touches.iter().filter(|touch| touch.at == 2).collect::<Vec<_>>();
        assert_eq!(edits.len(), 2);
        assert!(edits.iter().all(|touch| touch.transition_cut == Some(Basis::new(database, 2))));
        assert!(edits.iter().find(|touch| touch.key == a).unwrap().before.is_empty());
        let update = edits.iter().find(|touch| touch.key == b).unwrap();
        assert_eq!(update.before[0].1.get("score"), Some(&Value::I64(1)));
        let repairs = touches.iter().filter(|touch| touch.at == 3 && touch.key == a
            && matches!(touch.change, AdapterChange::Put { .. })).collect::<Vec<_>>();
        assert_eq!(repairs.len(), 2);
        assert_ne!(repairs[0].event_key, repairs[1].event_key);
        assert!(repairs.iter().all(|touch| touch.transition_cut.is_none() && touch.latest_erasure == Some(1)));
    }

    #[tokio::test]
    async fn a_commit_that_writes_a_row_twice_gives_both_writes_in_its_order() {
        use rtdb_fold_core::erasure::LineageErasures;
        use rtdb_fold_persisted::{PartitionState, live::TransactionBuffer};
        use rtdb_storage_encoding::position::{TransactionKey, TxId};

        let database = [1; 16];
        let base = CapturedHead::empty_in_memory(database);
        let rows = PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys()).unwrap();
        let storage = DatabaseFiles::from(Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(
            1 << 20, rtdb_effects::system::monotonic(),
        )));
        let table = TableRef::new("app", "products");
        let key = row_key(b"a", b"lamp");
        let tx = TransactionKey { tx_id: TxId(1), system_time: Timestamp(20) };
        let mut batch = TransactionBuffer::new(rows.snapshot(), tx, rtdb_budget::memory::MemoryBudget::new(1 << 20)).unwrap();
        for score in 1..=9 {
            batch.put_byte_key(table.clone(), StructFields::from([
                ("_id".into(), Value::Binary(key.clone())), ("score".into(), Value::I64(score)),
            ]), Interval::ALL).unwrap();
        }
        rows.apply(&batch.stage().unwrap()).unwrap();
        let cut = rtdb_storage_encoding::coord::TimedCut { basis: Basis::new(database, 1), system_time: Timestamp(20) };
        let head = CapturedHead::from(base.state().clone().with_snapshot(rows.snapshot())
            .with_meta(Arc::new(base.state().meta.advance(cut).unwrap())).with_lineage_erasures(Arc::new(LineageErasures::default())));
        let request = AdapterChangesRequest {
            columns: Some(["score".into()].into()), table, ranges: vec![(Vec::new(), None)],
            after: 0, after_event: None, pinned_rows: Default::default(), scan_events: None, through: Some(1), scope: ScopeFilter::Unrestricted,
        };
        let touches = collect_touches(&head, &storage, &request, &mut storage.read_budget().unwrap(),
            0, Timestamp::MIN, 1, Timestamp(20), &Nomination::default(), &|_| async { Ok(Timestamp(20)) }, head.fold(), None,
        ).await.unwrap();
        let score = |cells: &StructFields<Value>| match cells.get("score") { Some(Value::I64(score)) => *score, _ => panic!("no score") };
        let told = touches.iter().map(|touch| {
            let AdapterChange::Put { cells, valid } = &touch.change else { panic!("expected only puts: {touch:?}") };
            assert_eq!((*valid, touch.at), (Interval::ALL, 1));
            (score(cells), touch.before.iter().map(|(_, cells)| score(cells)).collect::<Vec<_>>())
        }).collect::<Vec<_>>();
        assert_eq!(told, (1..=9).map(|write| (write, if write == 1 { vec![] } else { vec![write - 1] })).collect::<Vec<_>>());
        assert!(touches.iter().all(|touch| touch.origin == PutOrigin::Written { masked: false }));
        // A time floor that passed no version takes nothing from the first page.
        let raised = CapturedHead::from(head.fold().clone()
            .with_catalog(Arc::new(head.fold().catalog().with_floor_raised(Timestamp(20)))));
        let same = collect_touches(&raised, &storage, &request, &mut storage.read_budget().unwrap(),
            0, Timestamp::MIN, 1, Timestamp(20), &Nomination::default(), &|_| async { Ok(Timestamp(20)) }, raised.fold(), None,
        ).await.unwrap();
        assert_eq!(same, touches);
    }

    #[tokio::test]
    async fn an_erase_puts_every_surviving_slice_of_a_row_again() {
        use rtdb_fold_core::erasure::{EraseMark, ErasedSubjects, LineageErasures};
        use rtdb_fold_persisted::{PartitionState, live::TransactionBuffer};
        use rtdb_storage_encoding::position::{TransactionKey, TxId};

        let database = [1; 16];
        let base = CapturedHead::empty_in_memory(database);
        let rows = PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys()).unwrap();
        let storage = DatabaseFiles::from(Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(
            1 << 20, rtdb_effects::system::monotonic(),
        )));
        let table = TableRef::new("app", "products");
        let key = row_key(b"a", b"lamp");
        let slice = |from, to| Interval::from_micros(from, to).unwrap();
        let mut last = None;
        for (version, valid, score) in [(1, slice(0, 100), Some(1)), (2, slice(100, 200), Some(2)), (3, slice(40, 60), None)] {
            let tx = TransactionKey { tx_id: TxId(version), system_time: Timestamp(20) };
            let mut batch = TransactionBuffer::new(rows.snapshot(), tx, rtdb_budget::memory::MemoryBudget::new(1 << 20)).unwrap();
            match score {
                Some(score) => batch.put_byte_key(table.clone(), StructFields::from([
                    ("_id".into(), Value::Binary(key.clone())), ("score".into(), Value::I64(score)),
                ]), valid).unwrap(),
                None => batch.delete(table.clone(), &rtdb_value::id::EntityId::Binary(key.clone()), valid).unwrap(),
            }
            last = batch.last_buffered_event(&table);
            rows.apply(&batch.stage().unwrap()).unwrap();
        }
        let deleted = last.unwrap();
        let source = EraseMark { time: deleted.system_from, version: 3, ordinal: deleted.ordinal() };
        // An unnamed erase repairs the range. An erase of the closed delete repairs its own key.
        let unnamed = ErasedSubjects {
            version: 4, t_e: Timestamp(30), versions: BTreeMap::new(),
            tables: BTreeMap::from([(table.clone(), BTreeMap::from([(Iid([7; 16]), 0)]))]),
        };
        let exact = ErasedSubjects {
            version: 4, t_e: Timestamp(30), tables: BTreeMap::new(),
            versions: BTreeMap::from([(table.clone(), BTreeMap::from([
                (deleted.iid, BTreeSet::from([source])),
            ]))]),
        };
        for (erased, end, receipts) in [(unnamed, None, 4), (exact, Some([key.as_slice(), &[0]].concat()), 2)] {
            let mut masks = LineageErasures::default();
            masks.record_boundaries(database, &erased);
            let cut = rtdb_storage_encoding::coord::TimedCut { basis: Basis::new(database, 4), system_time: Timestamp(30) };
            let head = CapturedHead::from(base.state().clone().with_snapshot(rows.snapshot())
                .with_meta(Arc::new(base.state().meta.advance(cut).unwrap())).with_lineage_erasures(Arc::new(masks)));
            let request = AdapterChangesRequest {
                columns: Some(["score".into()].into()), table: table.clone(), ranges: vec![(Vec::new(), None)],
                after: 3, after_event: None, pinned_rows: Default::default(), scan_events: None, through: Some(4), scope: ScopeFilter::Unrestricted,
            };
            let touches = collect_touches(&head, &storage, &request, &mut storage.read_budget().unwrap(),
                3, Timestamp(20), 4, Timestamp(30), &Nomination::default(), &|_| async { Ok(Timestamp(30)) }, head.fold(), None,
            ).await.unwrap();
            assert_eq!(touches[0].change, AdapterChange::Erase { end });
            assert!(touches[1..].iter().all(|touch| touch.origin == PutOrigin::Again), "an erase replaces no image");
            let mut held = touches[1..].iter().map(|touch| {
                let AdapterChange::Put { cells, valid } = &touch.change else { panic!("expected only surviving puts: {touch:?}") };
                (valid.lower().0, valid.upper().0, cells.get("score").cloned())
            }).collect::<Vec<_>>();
            held.sort_by_key(|(from, ..)| *from);
            assert_eq!(held, [(0, 40, Some(Value::I64(1))), (60, 100, Some(Value::I64(1))), (100, 200, Some(Value::I64(2)))]);
            assert_eq!(touches.iter().map(|touch| touch.event_key).collect::<BTreeSet<_>>().len(), receipts);
        }
    }

    /// An erase by unit closes at version 2, a part names the lamp at 3, and the last part resolves it at 4. (Unrun.)
    #[tokio::test]
    async fn an_erase_that_names_its_rows_later_tells_a_reader_once_at_its_own_version() {
        use rtdb_fold_core::erasure::{EraseMark, ErasedSubjects, LineageErasures};
        use rtdb_fold_persisted::{PartitionState, live::TransactionBuffer, meta::BranchTable};
        use {rtdb_domain::scope::{ScopeGrant, ScopeTagColumn}, rtdb_storage_encoding::position::{TransactionKey, TxId}};

        let database = [1; 16];
        let base = CapturedHead::empty_in_memory(database);
        let rows = PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys()).unwrap();
        let storage = DatabaseFiles::from(Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(
            4 << 20, rtdb_effects::system::monotonic(),
        )));
        let (products, orders) = (TableRef::new("app", "products"), TableRef::new("app", "orders"));
        let tx = TransactionKey { tx_id: TxId(1), system_time: Timestamp(20) };
        let mut batch = TransactionBuffer::new(rows.snapshot(), tx, rtdb_budget::memory::MemoryBudget::new(1 << 20)).unwrap();
        batch.put_byte_key(products.clone(), StructFields::from([("_id".into(), Value::Binary(row_key(b"a", b"lamp")))]),
            Interval::from_micros(0, 100).unwrap()).unwrap();
        let put = batch.last_buffered_event(&products).unwrap();
        rows.apply(&batch.stage().unwrap()).unwrap();

        let mut opened = LineageErasures::default();
        opened.issue_family(database, 2, Timestamp(900), [[7; 32]]);
        opened.owe_rows(database, 2);
        let mut naming = opened.clone();
        naming.record_boundaries(database, &ErasedSubjects {
            version: 3, t_e: Timestamp(30), tables: BTreeMap::new(),
            versions: BTreeMap::from([(products.clone(), BTreeMap::from([
                (put.iid, BTreeSet::from([EraseMark { time: put.system_from, version: 1, ordinal: put.ordinal() }])),
            ]))]),
        });
        let mut done = naming.clone();
        done.resolve(database, 2, Version(4));
        let head = |at, masks: &LineageErasures, visibility: Option<ScopeTagColumn>| {
            let cut = |at| rtdb_storage_encoding::coord::TimedCut { basis: Basis::new(database, at), system_time: Timestamp(30) };
            let meta = base.state().meta.advance(cut(1)).unwrap()
                .define(products.clone(), BranchTable { visibility, ..BranchTable::default() }, Timestamp::MIN).unwrap();
            CapturedHead::from(base.state().clone().with_snapshot(rows.snapshot())
                .with_meta(Arc::new(meta.advance(cut(at)).unwrap())).with_lineage_erasures(Arc::new(masks.clone())))
        };
        let request = |table: &TableRef, after, through, scope| AdapterChangesRequest {
            columns: None, table: table.clone(), ranges: vec![(Vec::new(), None)],
            after, after_event: None, pinned_rows: Default::default(), scan_events: None, through: Some(through), scope,
        };
        let told = async |head: &CapturedHead, table: &TableRef, after: u64, through: u64, scope: ScopeFilter| {
            let request = request(table, after, through, scope);
            collect_touches(head, &storage, &request, &mut storage.read_budget().unwrap(),
                after, Timestamp(20), through, Timestamp(30), &Nomination::default(), &|_| async { Ok(Timestamp(30)) }, head.fold(), None,
            ).await.map(|touches| touches.into_iter().map(|touch| (touch.at, touch.change)).collect::<Vec<_>>())
        };
        let every = ScopeFilter::Unrestricted;
        let unnamed = [(2, AdapterChange::ErasedUnnamed)];

        // A page that ends at the closing, served at each stage. Once all rows are named, only their tables are told.
        for (at, masks, elsewhere) in [(2, &opened, true), (3, &naming, true), (4, &done, false)] {
            let head = head(at, masks, None);
            assert_eq!(told(&head, &products, 1, 2, every.clone()).await.unwrap(), unnamed, "head {at}");
            assert_eq!(told(&head, &orders, 1, 2, every.clone()).await.unwrap(), if elsewhere { &unnamed[..] } else { &[] }, "head {at}");
            let source = crate::feeds::feed::ChangeSource {
                head: &head, storage: &storage, memory: &rtdb_budget::memory::MemoryBudget::new(8 << 20), floor: 0,
            };
            for (table, ends) in [(&products, true), (&orders, elsewhere)] {
                let end = source.erase_end(&BTreeSet::from([table.clone()]), &every, false, 1, 2, |_, _, _| true).await.unwrap();
                assert_eq!(end, ends.then_some(2), "a page of the native feed at head {at}");
            }
        }

        // The later record still names the row, for a page over all of it and for a cursor between the parts.
        for (at, masks) in [(3, &naming), (4, &done)] {
            let head = head(at, masks, None);
            let whole = told(&head, &products, 1, at, every.clone()).await.unwrap();
            assert_eq!(whole.iter().filter(|(_, change)| *change == AdapterChange::ErasedUnnamed).count(), 1, "one erase tells a table once");
            assert_eq!(whole[0], unnamed[0]);
            let later = told(&head, &products, 2, at, every.clone()).await.unwrap();
            assert_eq!(later, whole[1..]);
            assert!(later.iter().any(|(at, change)| *at == 3 && matches!(change, AdapterChange::Erase { .. })));
        }

        // A reader of labels is ended, unless he starts from nothing. Where the table has no labels he reads no row of it.
        let labels = ScopeFilter::scoped(ScopeGrant { read: BTreeSet::from([vec![1]]), ..ScopeGrant::default() });
        let governed = head(2, &opened, Some(ScopeTagColumn { column: "owner".into() }));
        assert_eq!(told(&governed, &products, 1, 2, labels.clone()).await.unwrap_err().code, crate::errors::CURSOR_EXPIRED);
        let first = told(&governed, &products, 0, 2, labels.clone()).await.unwrap();
        assert!(first.iter().all(|(_, change)| *change != AdapterChange::ErasedUnnamed));
        assert!(told(&head(2, &opened, None), &products, 1, 2, labels).await.unwrap().is_empty());

        // A restore undid the closing, and no page after its marker tells of it. So a reader at the cap gets no marker.
        let mark = rtdb_history::lineage::RestoreMark { position: 1, cap: Timestamp(20), at: 3 };
        for (masks, passes) in [(&LineageErasures::default(), true), (&opened, false)] {
            let head = head(4, masks, None);
            let request = request(&orders, 1, 4, every.clone());
            let past = past_restore(&head, head.fold(), &storage, request.start(), mark, Follows::Rows(&request), None).await.unwrap();
            assert_eq!(past.is_some(), passes);
        }

        // The series let go of their erase marks below version 3. A feed that names no rows ends there, unless it starts
        // from nothing. A cursor inside version 0 has read a part of it.
        let mut series = rtdb_fold_persisted::history::InstantSeriesManifest::new();
        series.compact_through(Version(3)).unwrap();
        let plain = head(4, &LineageErasures::default(), None);
        let without_series = CapturedHead::from(plain.state().clone().with_instant_series(series.clone()));
        series = rtdb_fold_persisted::history::InstantSeriesManifest::new();
        series.apply_delta(&rtdb_fold_persisted::history::InstantSeriesDelta {
            version: Version(1), registrations: vec![orders.clone()], edits: vec![],
        }).unwrap();
        series.compact_through(Version(3)).unwrap();
        let floored = CapturedHead::from(plain.state().clone().with_instant_series(series));
        for (head, after, inside, passes) in [
            (&floored, 1, false, false), (&floored, 0, true, false), (&floored, 0, false, true), (&floored, 3, false, true),
            (&without_series, 1, false, true),
        ] {
            let mark = rtdb_history::lineage::RestoreMark { position: after, cap: Timestamp(20), at: 4 };
            let start = PageStart { after, inside };
            let past = past_restore(head, head.fold(), &storage, start, mark, Follows::Every(&[&every]), None).await.unwrap();
            assert_eq!(past.is_some(), passes, "after {after}, inside {inside}");
        }
    }

    /// (Unrun.)
    #[test]
    fn a_table_is_open_from_the_version_of_its_declaration_at_a_clock_tie() -> Result<()> {
        use rtdb_fold_persisted::meta::BranchTable;
        use rtdb_domain::scope::ScopeTagColumn;

        let base = CapturedHead::empty_in_memory([1; 16]);
        let (table, time) = (TableRef::new("app", "inventory"), Timestamp(20));
        let mut meta = base.fold().meta.as_ref().clone();
        for (version, visibility) in [(1, Some(ScopeTagColumn { column: "hold".into() })), (2, None)] {
            let cut = rtdb_storage_encoding::coord::TimedCut { basis: Basis::new([1; 16], version), system_time: time };
            meta = meta.advance(cut)?.define(table.clone(), BranchTable { visibility, ..BranchTable::default() }, Timestamp::MIN)?;
        }
        let head = CapturedHead::from(base.fold().clone().with_meta(Arc::new(meta)));
        let storage = DatabaseFiles::from(Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(
            4 << 20, rtdb_effects::system::monotonic(),
        )));
        let source = crate::feeds::feed::ChangeSource {
            head: &head, storage: &storage, memory: &rtdb_budget::memory::MemoryBudget::new(8 << 20), floor: 0,
        };
        let scope = ScopeFilter::PublicOnly;
        for (position, open) in [(1, false), (2, true)] {
            assert_eq!(source.exposes_table(&scope, &table, time, Some(position)), open);
            assert_eq!(readable_address(&head, &table, &row_key(b"a", b"lamp"), time, Some(position), &scope), open);
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_declaration_judges_the_images_that_its_commit_replaces_at_a_clock_tie() -> Result<()> {
        use rtdb_fold_core::erasure::LineageErasures;
        use rtdb_fold_persisted::{PartitionState, live::TransactionBuffer, meta::BranchTable};
        use {rtdb_domain::scope::{ScopeGrant, ScopeTagColumn}, rtdb_storage_encoding::{position::{TransactionKey, TxId}, key_id::KeyId}};

        let database = [1; 16];
        let base = CapturedHead::empty_in_memory(database);
        let rows = PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys())?;
        let table = TableRef::new("app", "inventory");
        let storage = DatabaseFiles::from(Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(
            4 << 20, rtdb_effects::system::monotonic(),
        )));
        let mut meta = base.fold().meta.as_ref().clone();
        for version in [1, 2] {
            let tx = TransactionKey { tx_id: TxId(version), system_time: Timestamp(20) };
            let mut batch = TransactionBuffer::new(rows.snapshot(), tx, rtdb_budget::memory::MemoryBudget::new(8 << 20))?;
            batch.declare_placement(table.clone(), PlacementClass::PartitionBy { column: KEY_PREFIX_COLUMN.into() })?;
            let basis = Basis::new(database, version as u64);
            let cut = rtdb_storage_encoding::coord::TimedCut { basis, system_time: Timestamp(20) };
            let column = if version == 1 { "old_label" } else { "new_label" };
            meta = meta.advance(cut)?.define(table.clone(), BranchTable {
                visibility: Some(ScopeTagColumn { column: column.into() }), ..BranchTable::default()
            }, Timestamp::MIN)?;
            for place in [b"a", b"b"] {
                batch.put_byte_key(table.clone(), StructFields::from([
                    ("_id".into(), Value::Binary(row_key(place, b"lamp"))),
                    (KEY_PREFIX_COLUMN.into(), Value::Binary(place.to_vec())),
                    (rtdb_schema_vocab::SystemColumn::WrittenBasis.name().into(), Value::Binary(basis.to_bytes().to_vec())),
                    ("old_label".into(), Value::Binary(vec![1])),
                    ("new_label".into(), Value::Binary(vec![2])),
                    (rtdb_typed_model::model::UNITS.into(), Value::list(vec![Value::Binary(vec![version as u8])])),
                    ("score".into(), Value::I64(7)),
                    ("notes".into(), Value::Binary(vec![0; 128 << 10])),
                ]), Interval::ALL)?;
            }
            rows.apply(&batch.stage()?)?;
        }
        let head = CapturedHead::from(base.fold().clone().with_snapshot(rows.snapshot()).with_meta(Arc::new(meta)));
        let key = row_key(b"a", b"lamp");
        let mut request = AdapterChangesRequest {
            columns: Some(["score".into()].into()), table: table.clone(),
            ranges: vec![row_prefix_range(b"a").unwrap(), (key.clone(), Some([key.as_slice(), &[0]].concat()))],
            after: 1, after_event: None, pinned_rows: Default::default(), scan_events: None, through: Some(2),
            scope: ScopeFilter::scoped(ScopeGrant { read: BTreeSet::from([vec![1]]), ..ScopeGrant::default() }),
        };
        let time = |_| async { Ok(Timestamp(20)) };
        let mut budget = ReadBudget::new(64 << 10)?;
        let touches = collect_touches(&head, &storage, &request, &mut budget,
            1, Timestamp(20), 2, Timestamp(20), &Nomination::default(), &time, head.fold(), None).await?;
        let [edit] = touches.as_slice() else { panic!("one update of the selected place") };
        assert_eq!(edit.key, key);
        assert!(!edit.visible && edit.before.is_empty(), "the label that the commit declares judges the image that it replaces");
        assert!(edit.transition_cut.is_none());
        request.scope = ScopeFilter::scoped(ScopeGrant { read: BTreeSet::from([vec![2]]), ..ScopeGrant::default() });
        let mut budget = ReadBudget::new(64 << 10)?;
        let touches = collect_touches(&head, &storage, &request, &mut budget,
            1, Timestamp(20), 2, Timestamp(20), &Nomination::default(), &time, head.fold(), None).await?;
        let [edit] = touches.as_slice() else { panic!("one update of the selected place") };
        assert!(edit.visible, "the new declaration admits the row and the image that it replaces");
        assert_eq!(edit.origin, PutOrigin::Unstated, "a reader of one label is not told whether it sees every image");
        assert_eq!(edit.before.len(), 1);
        assert_eq!(edit.before[0].1.get("score"), Some(&Value::I64(7)));
        assert!(!edit.before[0].1.contains_key("notes"));
        assert!(!edit.before[0].1.contains_key("old_label"));

        request.scope = ScopeFilter::Unrestricted;
        let mut masks = LineageErasures::default();
        masks.close_units([KeyId::of(&[1]).0], Timestamp(30));
        let masked = CapturedHead::from(head.fold().with_lineage_erasures(Arc::new(masks)));
        let mut budget = ReadBudget::new(64 << 10)?;
        let touches = collect_touches(&masked, &storage, &request, &mut budget,
            1, Timestamp(20), 2, Timestamp(20), &Nomination::default(), &time, masked.fold(), None).await?;
        let [edit] = touches.as_slice() else { panic!("one update over a closed unit") };
        assert!(edit.origin.masked() && edit.before.is_empty() && edit.transition_cut.is_none());
        request.columns = None;
        let mut budget = ReadBudget::new(64 << 10)?;
        assert!(collect_touches(&head, &storage, &request, &mut budget,
            1, Timestamp(20), 2, Timestamp(20), &Nomination::default(), &time, head.fold(), None).await.is_err());
        assert_eq!(budget.0.charged(), 0);
        budget.charge(42)?;
        let pending = PendingTouches::new(&mut budget, &request.scope);
        pending.budget.charge(64)?;
        drop(pending);
        assert_eq!(budget.0.charged(), 42);
        Ok(())
    }

    #[tokio::test]
    async fn a_keyed_owner_projects_only_routed_receipts_with_ordinary_before_images() {
        use rtdb_budget::memory::MemoryBudget;
        use rtdb_fold_persisted::{PartitionState, live::TransactionBuffer};
        use rtdb_storage_encoding::position::{TransactionKey, TxId};

        let database = [1; 16];
        let base = CapturedHead::empty_in_memory(database);
        let rows = PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys()).unwrap();
        let memory = MemoryBudget::new(1 << 20);
        let table = TableRef::new("app", "jobs");
        let route = |version, id: u8, delete: bool| {
            let key = TransactionKey { tx_id: TxId(version), system_time: Timestamp(version * 10) };
            let mut batch = TransactionBuffer::new(rows.snapshot(), key, Arc::clone(&memory)).unwrap();
            let mut put = |id| batch.put_byte_key(table.clone(), StructFields::from([
                ("_id".into(), Value::Binary(row_key(b"queue", &[id]))),
                ("value".into(), Value::I64(version)),
                ("notes".into(), Value::Binary(vec![0; 32 << 10])),
            ]), Interval::ALL).unwrap();
            put(b'z');
            if delete {
                batch.delete(table.clone(), &rtdb_value::id::EntityId::Binary(row_key(b"queue", &[id])), Interval::ALL).unwrap();
            } else {
                put(id);
            }
            let event = batch.last_buffered_event(&table).unwrap();
            rows.apply(&batch.stage().unwrap()).unwrap();
            KeyedOwnerReceipt {
                position: EventPosition { at: Version(version as u64), key: writer_change_key(&table, event) },
                iid: event.iid, access: Access::default(),
            }
        };
        let first = route(1, b'a', false);
        let second = route(2, b'a', false);
        let deleted = route(3, b'a', true);
        assert_eq!(first.iid, second.iid);
        let position = deleted.position;
        let through = rtdb_storage_encoding::coord::TimedCut { basis: Basis::new(database, 3), system_time: Timestamp(30) };
        let head = CapturedHead::from(base.state().clone().with_snapshot(rows.snapshot())
            .with_meta(Arc::new(base.state().meta.advance(through).unwrap())));
        let storage = DatabaseFiles::from(Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(
            1 << 20, rtdb_effects::system::monotonic(),
        )));
        let request = AdapterChangesRequest {
            columns: Some(["value".into()].into()), table, ranges: Vec::new(), after: 0, after_event: None, pinned_rows: Default::default(), scan_events: Some(2), through: Some(3), scope: ScopeFilter::Unrestricted,
        };
        let mut budget = ReadBudget::new(48 << 10).unwrap();
        let (touches, markers) = read_keyed_owner_touches(&head, &storage, &request, &mut budget,
            KeyedOwnerWindow { after_time: Timestamp::MIN, through, frontier: Some(position) }, [second, deleted],
            &|at| async move { Ok(Timestamp(at as i64 * 10)) }, &head.fold().meta,
        ).await.unwrap();
        assert!(markers.is_empty());
        let [touch, deletion] = touches.as_slice() else { panic!("the two routed receipts") };
        assert_eq!(touch.key, row_key(b"queue", b"a"));
        assert!(!touch.before[0].1.contains_key("notes"));
        assert_eq!(touch.before[0].1.get("value"), Some(&Value::I64(1)));
        assert!(matches!(&touch.change, AdapterChange::Put { cells, .. } if cells.get("value") == Some(&Value::I64(2))));
        assert_eq!((deletion.at, deletion.event_key), (position.at.0, position.key));
        assert_eq!(deletion.key, touch.key);
        assert_eq!(deletion.change, AdapterChange::Delete);
        assert_eq!(deletion.before.len(), 1);
        assert_eq!(deletion.before[0].1.get("value"), Some(&Value::I64(2)));
    }

    /// Every commit writes the row again. The feed that follows it and one that lags 5,000 commits read it in a budget that
    /// a small part of its history passes. Negative control: without the window both pages are refused.
    #[tokio::test]
    async fn a_page_of_a_row_with_a_long_history_reads_its_own_commit_and_the_image_before() {
        use rtdb_budget::memory::MemoryBudget;
        use rtdb_fold_persisted::{PartitionState, live::TransactionBuffer};
        use rtdb_storage_encoding::position::{TransactionKey, TxId};

        const VERSIONS: i64 = 20_000;
        let database = [1; 16];
        let base = CapturedHead::empty_in_memory(database);
        let rows = PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys()).unwrap();
        let memory = MemoryBudget::new(1 << 30);
        let table = TableRef::new("app", "jobs");
        let mut receipts = BTreeMap::new();
        for version in 1..=VERSIONS {
            let key = TransactionKey { tx_id: TxId(version), system_time: Timestamp(version * 10) };
            let mut batch = TransactionBuffer::new(rows.snapshot(), key, Arc::clone(&memory)).unwrap();
            batch.put_byte_key(table.clone(), StructFields::from([
                ("_id".into(), Value::Binary(row_key(b"queue", b"a"))), ("value".into(), Value::I64(version)),
            ]), Interval::ALL).unwrap();
            let event = batch.last_buffered_event(&table).unwrap();
            receipts.insert(version, KeyedOwnerReceipt {
                position: EventPosition { at: Version(version as u64), key: writer_change_key(&table, event) },
                iid: event.iid, access: Access::default(),
            });
            rows.apply(&batch.stage().unwrap()).unwrap();
        }
        let newest = rtdb_storage_encoding::coord::TimedCut { basis: Basis::new(database, VERSIONS as u64), system_time: Timestamp(VERSIONS * 10) };
        let head = CapturedHead::from(base.state().clone().with_snapshot(rows.snapshot())
            .with_meta(Arc::new(base.state().meta.advance(newest).unwrap())));
        let storage = DatabaseFiles::from(Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(
            1 << 20, rtdb_effects::system::monotonic(),
        )));
        for version in [VERSIONS, VERSIONS - 5_000] {
            let receipt = receipts.remove(&version).unwrap();
            let position = receipt.position;
            let request = AdapterChangesRequest {
                columns: Some(["value".into()].into()), table: table.clone(), ranges: Vec::new(), after: version as u64 - 1, after_event: None,
                pinned_rows: Default::default(), scan_events: Some(1), through: Some(version as u64), scope: ScopeFilter::Unrestricted,
            };
            let through = rtdb_storage_encoding::coord::TimedCut { basis: Basis::new(database, version as u64), system_time: Timestamp(version * 10) };
            let (touches, markers) = read_keyed_owner_touches(&head, &storage, &request, &mut ReadBudget::new(256 << 10).unwrap(),
                KeyedOwnerWindow { after_time: Timestamp((version - 1) * 10), through, frontier: Some(position) }, [receipt],
                &|at| async move { Ok(Timestamp(at as i64 * 10)) }, &head.fold().meta,
            ).await.unwrap();
            assert!(markers.is_empty());
            let [touch] = touches.as_slice() else { panic!("the one routed receipt") };
            assert!(matches!(&touch.change, AdapterChange::Put { cells, .. } if cells.get("value") == Some(&Value::I64(version))));
            assert_eq!(touch.before.len(), 1);
            assert_eq!(touch.before[0].1.get("value"), Some(&Value::I64(version - 1)));
        }
    }

    fn labelled_head(database: [u8; 16]) -> CapturedHead {
        let base = CapturedHead::empty_in_memory(database);
        let cut = rtdb_storage_encoding::coord::TimedCut { basis: Basis::new(database, 1), system_time: Timestamp(1) };
        let definition = rtdb_fold_persisted::meta::BranchTable {
            visibility: Some(rtdb_domain::scope::ScopeTagColumn { column: "label".into() }),
            ..Default::default()
        };
        let meta = base.fold().meta.advance(cut).unwrap().define(TableRef::new("app", "jobs"), definition, Timestamp::MIN).unwrap();
        CapturedHead::from(base.fold().clone().with_meta(Arc::new(meta)))
    }

    #[tokio::test]
    async fn a_delete_never_replaces_a_masked_predecessor_with_an_earlier_row() {
        use rtdb_fold_core::erasure::{EraseMark, LineageErasures};
        use {rtdb_domain::scope::ScopeGrant, rtdb_storage_encoding::{position::TxId, time::EventPosition as RowPosition}};

        let head = labelled_head([1; 16]);
        let table = TableRef::new("app", "jobs");
        let storage = DatabaseFiles::from(Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(
            1 << 20, rtdb_effects::system::monotonic(),
        )));
        let row = |version, operation| StoredEvent {
            position: Some(RowPosition { transaction: TxId(version), ordinal: 1 }),
            origin: None, commit_position: 0, entity_key: None, iid: Iid([1; 16]),
            system_from: Timestamp(50), valid_time: Interval::ALL, recency: None, operation,
        };
        let put = |label| StoredOperation::Put(StructFields::from([("label".into(), Value::Binary(vec![label]))]));
        let delete = row(3, StoredOperation::DELETE);
        let receipt = writer_change_key(&table, delete.header());
        let key = row_key(b"queue", b"job");
        let scoped = ScopeFilter::scoped(ScopeGrant { read: BTreeSet::from([vec![7]]), ..ScopeGrant::default() });
        let stranger = ScopeFilter::scoped(ScopeGrant { read: BTreeSet::from([vec![9]]), ..ScopeGrant::default() });
        for (latest, freshly_masked, scope, expected) in [
            (put(7), false, scoped.clone(), (AdapterChange::Delete, true, Some(7))),
            (put(8), false, scoped.clone(), (AdapterChange::Delete, false, None)),
            (put(8), true, scoped.clone(), (AdapterChange::Delete, false, None)),
            (put(7), true, scoped.clone(), (AdapterChange::Delete, false, None)),
            (put(7), true, stranger.clone(), (AdapterChange::Delete, false, None)),
            (put(8), true, ScopeFilter::Unrestricted, (AdapterChange::ErasedRemoval, true, None)),
            (StoredOperation::Redacted, false, scoped.clone(), (AdapterChange::Delete, false, None)),
            (StoredOperation::Redacted, false, stranger.clone(), (AdapterChange::Delete, false, None)),
            // No ledger entry names the erase, so it is older than every open cursor and the row was gone before the delete.
            (StoredOperation::Redacted, false, ScopeFilter::Unrestricted, (AdapterChange::Delete, true, None)),
        ] {
            let redacted = freshly_masked || matches!(latest, StoredOperation::Redacted);
            let latest = row(2, latest);
            let head = if freshly_masked {
                let mut masks = LineageErasures::default();
                masks.erase_version(&table, latest.iid, EraseMark { time: Timestamp(50), version: 2, ordinal: 1 }, (Timestamp(60), 4));
                CapturedHead::from(head.fold().with_lineage_erasures(Arc::new(masks)))
            } else {
                head.clone()
            };
            let request = AdapterChangesRequest {
                columns: None, table: table.clone(), ranges: Vec::new(), after: 1, after_event: None,
                pinned_rows: Default::default(), scan_events: None, through: Some(3), scope,
            };
            let erasures = RangeErasures::new(&head, &head.fold().meta, &table, 0).unwrap();
            let mut touches = Vec::new();
            project_row_touches(&head, &storage, &request, &mut storage.read_budget().unwrap(), &key,
                &[delete.clone(), latest.clone(), row(1, put(7))], &erasures, &mut storage.read_budget().unwrap(), &mut BTreeMap::new(), &mut BTreeMap::new(),
                3, &|at| at == 3 || redacted && at == 2, &|_| false, &|_, _| true,
                &|_| async { Ok(Timestamp(50)) }, &mut touches,
            ).await.unwrap();
            assert_eq!(touches.len(), if redacted { 2 } else { 1 });
            if redacted {
                let redacted = &touches[0];
                assert_eq!(redacted.event_key, writer_change_key(&table, latest.header()));
                assert_eq!(redacted.change, if request.scope == ScopeFilter::Unrestricted { AdapterChange::ErasedImage } else { AdapterChange::Delete });
                // The reader of the row before it is told here that it ended, and one who could not read it is told nothing.
                // The image alone tells of it, so the change itself is visible to a reader of the whole table only.
                assert_eq!(redacted.visible, request.scope == ScopeFilter::Unrestricted);
                assert!(redacted.transition_cut.is_none());
                let ended = redacted.before.iter().map(|(_, cells)| cells.get("label").cloned()).collect::<Vec<_>>();
                assert_eq!(ended, if request.scope == scoped { vec![Some(Value::Binary(vec![7]))] } else { Vec::new() });
            }
            let touch = touches.last().expect("the delete receipt");
            assert_eq!(touch.event_key, receipt);
            assert!(touch.transition_cut.is_none());
            assert_eq!((&touch.change, touch.visible), (&expected.0, expected.1));
            assert_eq!(touch.before.len(), usize::from(expected.2.is_some()));
            if let Some(label) = expected.2 {
                assert_eq!(touch.before[0].1.get("label"), Some(&Value::Binary(vec![label])));
            }
        }
    }

    #[tokio::test]
    async fn a_masked_delete_names_its_row_to_a_whole_table_reader_and_to_a_reader_of_the_image_it_ended() {
        use rtdb_fold_core::erasure::{EraseMark, LineageErasures};
        use {rtdb_domain::scope::ScopeGrant, rtdb_storage_encoding::{position::TxId, time::EventPosition as RowPosition}};

        let head = labelled_head([1; 16]);
        let table = TableRef::new("app", "jobs");
        let storage = DatabaseFiles::from(Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(
            1 << 20, rtdb_effects::system::monotonic(),
        )));
        let row = |version, operation| StoredEvent {
            position: Some(RowPosition { transaction: TxId(version), ordinal: 1 }),
            origin: None, commit_position: 0, entity_key: None, iid: Iid([1; 16]),
            system_from: Timestamp(50), valid_time: Interval::ALL, recency: None, operation,
        };
        let put = StoredOperation::Put(StructFields::from([("label".into(), Value::Binary(vec![7]))]));
        let events = [row(2, StoredOperation::DELETE), row(1, put)];
        let key = row_key(b"queue", b"job");
        let scoped = |label| ScopeFilter::scoped(ScopeGrant { read: BTreeSet::from([vec![label]]), ..ScopeGrant::default() });
        for (erased, scope, change, visible) in [
            (&[2][..], ScopeFilter::Unrestricted, AdapterChange::ErasedRemoval, true),
            (&[2], scoped(7), AdapterChange::ErasedRemoval, true),
            (&[2], scoped(8), AdapterChange::Delete, false),
            (&[1, 2], ScopeFilter::Unrestricted, AdapterChange::ErasedRemoval, true),
            (&[1, 2], scoped(7), AdapterChange::Delete, false),
        ] {
            let mut masks = LineageErasures::default();
            for &version in erased {
                masks.erase_version(&table, Iid([1; 16]), EraseMark { time: Timestamp(50), version, ordinal: 1 }, (Timestamp(60), 4));
            }
            let head = CapturedHead::from(head.fold().with_lineage_erasures(Arc::new(masks)));
            let request = AdapterChangesRequest {
                columns: None, table: table.clone(), ranges: Vec::new(), after: 1, after_event: None,
                pinned_rows: Default::default(), scan_events: None, through: Some(2), scope,
            };
            let erasures = RangeErasures::new(&head, &head.fold().meta, &table, 0).unwrap();
            let mut touches = Vec::new();
            project_row_touches(&head, &storage, &request, &mut storage.read_budget().unwrap(), &key,
                &events, &erasures, &mut storage.read_budget().unwrap(), &mut BTreeMap::new(), &mut BTreeMap::new(),
                2, &|at| at == 2, &|_| false, &|_, _| true,
                &|_| async { Ok(Timestamp(50)) }, &mut touches,
            ).await.unwrap();
            let [touch] = touches.as_slice() else { panic!("the delete receipt") };
            assert_eq!((touch.at, &touch.key, &touch.change, touch.visible), (2, &key, &change, visible));
            assert!(touch.before.is_empty());
        }
    }

    /// The row holds two slices, and an erase hides the image of one. A commit after the erase that ends or replaces that slice
    /// ends nothing: the marker of the erase did, and it put the other slice again. An `erased` event there would take the
    /// other slice from a follower, and no marker comes to put it back. A commit before the erase does name the row as erased,
    /// and puts the other slice again itself, because the marker may be pages away.
    #[tokio::test]
    async fn a_commit_after_the_erase_replaces_no_erased_image() {
        use rtdb_fold_core::erasure::{EraseMark, ErasedSubjects, LineageErasures};
        use rtdb_storage_encoding::{position::TxId, time::EventPosition as RowPosition};

        let database = [1; 16];
        let head = labelled_head(database);
        let table = TableRef::new("app", "jobs");
        let storage = DatabaseFiles::from(Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(
            1 << 20, rtdb_effects::system::monotonic(),
        )));
        let iid = Iid([1; 16]);
        let slice = |from, to| Interval::from_micros(from, to).unwrap();
        let row = |version, valid_time, operation| StoredEvent {
            position: Some(RowPosition { transaction: TxId(version), ordinal: 1 }),
            origin: None, commit_position: 0, entity_key: None, iid,
            system_from: Timestamp(version * 10), valid_time, recency: None, operation,
        };
        let put = |label| StoredOperation::Put(StructFields::from([("label".into(), Value::Binary(vec![label]))]));
        let key = row_key(b"queue", b"job");
        for (erase, removal, masked) in [(3u64, AdapterChange::Delete, false), (5, AdapterChange::ErasedRemoval, true)] {
            let mark = EraseMark { time: Timestamp(20), version: 2, ordinal: 1 };
            let at = Timestamp(erase as i64 * 10);
            let mut masks = LineageErasures::default();
            masks.erase_version(&table, iid, mark, (at, erase));
            masks.record_boundaries(database, &ErasedSubjects {
                version: erase, t_e: at, tables: BTreeMap::new(),
                versions: BTreeMap::from([(table.clone(), BTreeMap::from([(iid, BTreeSet::from([mark]))]))]),
            });
            let head = CapturedHead::from(head.fold().with_lineage_erasures(Arc::new(masks)));
            let request = AdapterChangesRequest {
                columns: None, table: table.clone(), ranges: Vec::new(), after: 3, after_event: None,
                pinned_rows: Default::default(), scan_events: None, through: Some(4), scope: ScopeFilter::Unrestricted,
            };
            let erasures = RangeErasures::new(&head, &head.fold().meta, &table, 0).unwrap();
            for written in [StoredOperation::DELETE, put(8)] {
                let deletes = matches!(written, StoredOperation::Delete(_));
                let events = [row(4, slice(20, 40), written), row(2, slice(20, 40), put(7)), row(1, slice(0, 20), put(7))];
                let mut touches = Vec::new();
                project_row_touches(&head, &storage, &request, &mut storage.read_budget().unwrap(), &key,
                    &events, &erasures, &mut storage.read_budget().unwrap(), &mut BTreeMap::new(), &mut BTreeMap::new(),
                    4, &|at| at == 4, &|_| false, &|_, _| true,
                    &|_| async { Ok(Timestamp(40)) }, &mut touches,
                ).await.unwrap();
                let (touch, again) = touches.split_first().expect("the commit in the page");
                assert_eq!(again.len(), usize::from(masked), "the slice that the row still holds is put again: {touches:?}");
                for held in again {
                    assert_eq!((held.at, held.event_key, held.origin), (4, touch.event_key, PutOrigin::Again));
                    assert!(matches!(&held.change, AdapterChange::Put { valid, .. } if *valid == slice(0, 20)));
                }
                assert!(touch.at == 4 && touch.visible && touch.before.is_empty(), "erase at {erase}");
                if deletes {
                    assert_eq!(touch.change, removal, "erase at {erase}");
                } else {
                    assert_eq!(touch.origin, PutOrigin::Written { masked }, "erase at {erase}");
                }
            }
        }
    }

    /// The erase at 5 took the image of version 2 from the store, and the page ends at 4. The put at 3 must not say that it
    /// replaced nothing, nor that it shows every image: an image that it shows can be one that version 2 had replaced.
    #[tokio::test]
    async fn a_put_says_nothing_of_images_that_an_erase_after_the_page_can_have_taken() {
        use rtdb_fold_core::erasure::{EraseMark, ErasedSubjects, LineageErasures};
        use rtdb_storage_encoding::{position::TxId, time::EventPosition as RowPosition};

        let database = [1; 16];
        let table = TableRef::new("app", "jobs");
        let storage = DatabaseFiles::from(Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(
            1 << 20, rtdb_effects::system::monotonic(),
        )));
        let iid = Iid([1; 16]);
        let slice = |from, to| Interval::from_micros(from, to).unwrap();
        let row = |version, valid_time| StoredEvent {
            position: Some(RowPosition { transaction: TxId(version), ordinal: 1 }),
            origin: None, commit_position: 0, entity_key: None, iid,
            system_from: Timestamp(version * 10), valid_time, recency: None,
            operation: StoredOperation::Put(StructFields::from([("label".into(), Value::Binary(vec![7]))])),
        };
        let mark = EraseMark { time: Timestamp(20), version: 2, ordinal: 1 };
        let key = row_key(b"queue", b"job");
        let stated = PutOrigin::Written { masked: false };
        for (erase, older, before, origin) in [
            (None, None, 0, stated), (Some(2u64), None, 0, stated), (Some(5), None, 0, PutOrigin::Unstated),
            (Some(5), Some(slice(0, 20)), 1, PutOrigin::Unstated), (Some(5), Some(slice(0, 40)), 1, PutOrigin::Unstated),
        ] {
            let mut masks = LineageErasures::default();
            if let Some(erase) = erase {
                masks.record_boundaries(database, &ErasedSubjects {
                    version: erase, t_e: Timestamp(erase as i64 * 10), tables: BTreeMap::new(),
                    versions: BTreeMap::from([(table.clone(), BTreeMap::from([(iid, BTreeSet::from([mark]))]))]),
                });
            }
            let head = CapturedHead::from(labelled_head(database).fold().with_lineage_erasures(Arc::new(masks)));
            let request = AdapterChangesRequest {
                columns: None, table: table.clone(), ranges: Vec::new(), after: 2, after_event: None,
                pinned_rows: Default::default(), scan_events: None, through: Some(4), scope: ScopeFilter::Unrestricted,
            };
            let erasures = RangeErasures::new(&head, &head.fold().meta, &table, 0).unwrap();
            let events = std::iter::once(row(3, slice(0, 40))).chain(older.map(|valid| row(1, valid))).collect::<Vec<_>>();
            let mut touches = Vec::new();
            project_row_touches(&head, &storage, &request, &mut storage.read_budget().unwrap(), &key,
                &events, &erasures, &mut storage.read_budget().unwrap(), &mut BTreeMap::new(), &mut BTreeMap::new(),
                4, &|at| at == 3, &|_| false, &|_, _| true,
                &|_| async { Ok(Timestamp(30)) }, &mut touches,
            ).await.unwrap();
            let [touch] = touches.as_slice() else { panic!("one put in the page: {touches:?}") };
            assert_eq!((touch.before.len(), touch.origin), (before, origin), "erase at {erase:?}, older image {older:?}");
            assert!(erase != Some(5) || touch.transition_cut.is_none());
        }
    }

    /// The erase leaves no label on the row, so the erasing batch's labels decide: a reader of one of them may hold the row
    /// and its feed ends, any other feed goes on, and where the batch's row is gone every label reader's feed ends. A reader
    /// that starts from nothing holds nothing. Negative control: a decision without the batch's labels ends label 8's feed,
    /// which tells it of a row it never could read.
    #[tokio::test]
    async fn an_erase_that_leaves_no_label_ends_only_the_feed_of_a_reader_who_may_hold_the_row() {
        use rtdb_budget::memory::MemoryBudget;
        use rtdb_fold_core::erasure::{EraseMark, ErasedSubjects, LineageErasures};
        use rtdb_fold_persisted::{PartitionState, live::TransactionBuffer};
        use {rtdb_domain::scope::ScopeGrant, rtdb_storage_encoding::{position::{TransactionKey, TxId}, time::EventPosition as RowPosition}};

        let database = [1; 16];
        let table = TableRef::new("app", "jobs");
        let storage = DatabaseFiles::from(Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(
            1 << 20, rtdb_effects::system::monotonic(),
        )));
        let iid = Iid([1; 16]);
        let row = |version, operation| StoredEvent {
            position: Some(RowPosition { transaction: TxId(version), ordinal: 1 }),
            origin: None, commit_position: 0, entity_key: None, iid,
            system_from: Timestamp(50), valid_time: Interval::ALL, recency: None, operation,
        };
        let put = |label| StoredOperation::Put(StructFields::from([("label".into(), Value::Binary(vec![label]))]));
        let key = row_key(b"queue", b"job");
        let scoped = |label| ScopeFilter::scoped(ScopeGrant { read: BTreeSet::from([vec![label]]), ..ScopeGrant::default() });
        let mark = EraseMark { time: Timestamp(50), version: 2, ordinal: 1 };
        let mut masks = LineageErasures::default();
        masks.erase_version(&table, iid, mark, (Timestamp(60), 4));
        masks.record_boundaries(database, &ErasedSubjects {
            version: 4, t_e: Timestamp(60), tables: BTreeMap::new(),
            versions: BTreeMap::from([(table.clone(), BTreeMap::from([(iid, BTreeSet::from([mark]))]))]),
        });
        let masks = Arc::new(masks);
        // The head after four batches, the last of which names `labels`, or one that holds no batch row.
        let head = |labels: Option<&[&[u8]]>| {
            let base = labelled_head(database);
            let Some(labels) = labels else { return CapturedHead::from(base.fold().with_lineage_erasures(Arc::clone(&masks))) };
            let rows = PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys()).unwrap();
            for version in 1..=4 {
                let at = TransactionKey { tx_id: TxId(version), system_time: Timestamp(version * 15) };
                let mut batch = TransactionBuffer::new(rows.snapshot(), at, MemoryBudget::new(1 << 20)).unwrap();
                batch.put_byte_key(TableRef::new("app", "other"), StructFields::from([("_id".into(), Value::Binary(vec![1]))]), Interval::ALL).unwrap();
                let labels = if version == 4 { labels.iter().map(|label| rtdb_fold_persisted::persisted::batch_label(&rtdb_keys::memory::lineage_keys(), label)).collect() } else { Vec::new() };
                rows.apply(&batch.stage().unwrap().with_labels(labels)).unwrap();
            }
            let through = rtdb_storage_encoding::coord::TimedCut { basis: Basis::new(database, 4), system_time: Timestamp(60) };
            let state = base.state().clone().with_snapshot(rows.snapshot())
                .with_meta(Arc::new(base.state().meta.advance(through).unwrap()));
            CapturedHead::from(CapturedHead::from(state).fold().with_lineage_erasures(Arc::clone(&masks)))
        };
        let (named, other, unknown): (&[&[u8]], &[&[u8]], &[&[u8]]) = (&[&[7]], &[&[9]], &[&[]]);
        for (older, labels, scope, after, visible) in [
            (None, Some(named), ScopeFilter::Unrestricted, 3, Some(true)),
            (None, Some(named), ScopeFilter::PublicOnly, 3, Some(false)),
            (None, Some(named), scoped(7), 3, None),
            (None, Some(named), scoped(7), 0, Some(false)),
            (None, Some(named), scoped(8), 3, Some(false)),
            (None, Some(other), scoped(7), 3, Some(false)),
            (None, Some(unknown), scoped(8), 3, None),
            (None, None, scoped(8), 3, None),
            // Another slice this reader can read proves that it may be told.
            (Some(row(1, put(7))), Some(named), scoped(7), 3, Some(true)),
            (Some(row(1, put(7))), Some(named), scoped(8), 3, Some(false)),
        ] {
            let head = head(labels);
            let events = std::iter::once(row(2, StoredOperation::Redacted)).chain(older).collect::<Vec<_>>();
            let request = AdapterChangesRequest {
                columns: None, table: table.clone(), ranges: Vec::new(), after, after_event: None,
                pinned_rows: Default::default(), scan_events: None, through: Some(4), scope,
            };
            let erasures = RangeErasures::new(&head, &head.fold().meta, &table, 0).unwrap();
            let mut touches = Vec::new();
            let page = project_row_touches(&head, &storage, &request, &mut storage.read_budget().unwrap(), &key,
                &events, &erasures, &mut storage.read_budget().unwrap(), &mut BTreeMap::new(), &mut BTreeMap::new(),
                4, &|at| at == 4, &|_| false, &|_, _| true,
                &|_| async { Ok(Timestamp(60)) }, &mut touches,
            ).await;
            match visible {
                Some(visible) => {
                    page.unwrap();
                    assert!(matches!(&touches[0].change, AdapterChange::Erase { .. }));
                    assert_eq!(touches[0].visible, visible);
                }
                None => assert_eq!(page.unwrap_err(), cursor_expired(), "the end says what an expired cursor's says"),
            }
        }
    }

    #[tokio::test]
    async fn a_removal_over_a_masked_and_a_readable_slice_names_its_row_to_the_reader_of_the_readable_one() {
        use rtdb_fold_core::erasure::{EraseMark, LineageErasures};
        use {rtdb_domain::scope::ScopeGrant, rtdb_storage_encoding::{position::TxId, time::EventPosition as RowPosition}};

        let head = labelled_head([1; 16]);
        let table = TableRef::new("app", "jobs");
        let storage = DatabaseFiles::from(Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(
            1 << 20, rtdb_effects::system::monotonic(),
        )));
        let row = |version, valid_time, operation| StoredEvent {
            position: Some(RowPosition { transaction: TxId(version), ordinal: 1 }),
            origin: None, commit_position: 0, entity_key: None, iid: Iid([1; 16]),
            system_from: Timestamp(50), valid_time, recency: None, operation,
        };
        let put = || StoredOperation::Put(StructFields::from([("label".into(), Value::Binary(vec![7]))]));
        let slice = |from, to| Interval::from_micros(from, to).unwrap();
        let events = [
            row(3, Interval::ALL, StoredOperation::DELETE), row(2, slice(20, 40), put()), row(1, slice(1, 20), put()),
        ];
        let key = row_key(b"queue", b"job");
        let scoped = |label| ScopeFilter::scoped(ScopeGrant { read: BTreeSet::from([vec![label]]), ..ScopeGrant::default() });
        for (erased, scope, change, visible, before) in [
            (&[][..], ScopeFilter::Unrestricted, AdapterChange::Delete, true, 2),
            (&[1][..], ScopeFilter::Unrestricted, AdapterChange::ErasedRemoval, true, 0),
            (&[2][..], ScopeFilter::Unrestricted, AdapterChange::ErasedRemoval, true, 0),
            (&[1][..], scoped(7), AdapterChange::Delete, true, 1),
            (&[1][..], scoped(8), AdapterChange::Delete, false, 0),
            (&[1, 2][..], ScopeFilter::Unrestricted, AdapterChange::ErasedRemoval, true, 0),
        ] {
            let mut masks = LineageErasures::default();
            for &version in erased {
                masks.erase_version(&table, Iid([1; 16]), EraseMark { time: Timestamp(50), version, ordinal: 1 }, (Timestamp(60), 4));
            }
            let head = CapturedHead::from(head.fold().with_lineage_erasures(Arc::new(masks)));
            let request = AdapterChangesRequest {
                columns: None, table: table.clone(), ranges: Vec::new(), after: 2, after_event: None,
                pinned_rows: Default::default(), scan_events: None, through: Some(3), scope,
            };
            let erasures = RangeErasures::new(&head, &head.fold().meta, &table, 0).unwrap();
            let mut touches = Vec::new();
            project_row_touches(&head, &storage, &request, &mut storage.read_budget().unwrap(), &key,
                &events, &erasures, &mut storage.read_budget().unwrap(), &mut BTreeMap::new(), &mut BTreeMap::new(),
                3, &|at| at == 3, &|_| false, &|_, _| true,
                &|_| async { Ok(Timestamp(50)) }, &mut touches,
            ).await.unwrap();
            let [touch] = touches.as_slice() else { panic!("the delete receipt") };
            assert_eq!((touch.at, &touch.key, &touch.change, touch.visible, touch.before.len()), (3, &key, &change, visible, before));
            assert!(!touch.origin.masked() && touch.transition_cut.is_none());
        }
    }

    /// `meta` once its writer signs row addresses.
    fn signing(meta: &rtdb_fold_persisted::history::DbHead) -> rtdb_fold_persisted::history::DbHead {
        use rtdb_storage_encoding::schema::Schema;
        let admission = rtdb_history::admission::SchemaAdmitted::from_single(RowAddresses::NAME, RowAddresses::ID);
        meta.admit_schemas(admission, &rtdb_fold_persisted::catalog::roots::base_inventory()).unwrap()
    }

    /// A commit that signed no address leaves no trace in the index, so a keyed page from before the signed line would look
    /// complete if it did not name what it leaves out. The ordinary feed reads the rows themselves instead.
    #[tokio::test]
    async fn a_keyed_page_from_before_the_signed_line_names_its_loss_and_the_ordinary_feed_reads_every_row() {
        use rtdb_typed_model::changes::{LeftOut, LossReason, LostHistory};

        let database = [1; 16];
        let base = CapturedHead::empty_in_memory(database);
        let cut = |at| rtdb_storage_encoding::coord::TimedCut { basis: Basis::new(database, at), system_time: Timestamp(at as i64 * 10) };
        let meta = signing(&base.state().meta.advance(cut(4)).unwrap()).advance(cut(5)).unwrap();
        let head = CapturedHead::from(base.state().clone().with_meta(Arc::new(meta)));
        let storage = DatabaseFiles::from(Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(
            1 << 20, rtdb_effects::system::monotonic(),
        )));
        let request = |after| AdapterChangesRequest {
            columns: None, table: TableRef::new("app", "jobs"), ranges: vec![rtdb_storage_encoding::row_key::row_prefix_range(b"site").unwrap()],
            after, after_event: None, pinned_rows: Default::default(), scan_events: Some(1), through: Some(5),
            scope: ScopeFilter::Unrestricted,
        };
        let keyed = keyed_feed(0..1 << 32);
        let left_out = async |head: &CapturedHead, after| {
            let after = WriterChangeCursor::commit(Version(after));
            let page = read_adapter_keyed_changes(head, &storage, &request(after.version().0), 0, &keyed).await;
            let AdapterChanges::Touches { through: 5, named_by: Some(line), .. } = page.unwrap() else { panic!("a keyed page") };
            line.left_out(after, Version(5))
        };
        assert_eq!(left_out(&head, 0).await, LeftOut::Lost(LostHistory { through: Version(4), reason: LossReason::Unsigned }));
        for after in [4, 5] { assert_eq!(left_out(&head, after).await, LeftOut::Nothing, "from {after}"); }
        let unsigned = CapturedHead::from(base.state().clone().with_meta(Arc::new(base.state().meta.advance(cut(5)).unwrap())));
        assert_eq!(left_out(&unsigned, 0).await, LeftOut::Unrecorded, "no version is recorded from which the line signs");
        let AdapterChanges::Touches { named_by, .. } = read_adapter_changes(&head, &storage, &request(0)).await.unwrap()
            else { panic!("an ordinary page") };
        assert_eq!(named_by, None, "the ordinary page read the rows");
        for (after, covered) in [(3, false), (4, true)] {
            let budget = storage.read_budget().unwrap();
            assert_eq!(Nomination::signed(&head, &head, &request(after), 5, &budget).unwrap().is_some(), covered, "from {after}");
        }
    }

    fn keyed_feed(range: std::ops::Range<u64>) -> KeyedSelection {
        let range = KeyHashRange::new(u32::try_from(range.start).unwrap(), range.end).unwrap();
        KeyedSelection::new(rtdb_typed_model::model::TableName::new("app", "jobs").unwrap(), b"site".to_vec(), range, false).unwrap()
    }

    /// The closing names no row, so it has no key to route it, and each range that stands before it is told once. (Unrun.)
    #[tokio::test]
    async fn every_keyed_feed_is_told_of_an_erase_that_names_its_rows_later() {
        use rtdb_fold_core::erasure::LineageErasures;

        let database = [1; 16];
        let base = CapturedHead::empty_in_memory(database);
        let cut = |at| rtdb_storage_encoding::coord::TimedCut { basis: Basis::new(database, at), system_time: Timestamp(at as i64 * 10) };
        let meta = signing(&base.state().meta.advance(cut(4)).unwrap()).advance(cut(8)).unwrap();
        let mut masks = LineageErasures::default();
        masks.issue_family(database, 6, Timestamp(900), [[7; 32]]);
        masks.owe_rows(database, 6);
        let head = CapturedHead::from(base.state().clone().with_meta(Arc::new(meta)).with_lineage_erasures(Arc::new(masks)));
        let storage = DatabaseFiles::from(Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(
            1 << 20, rtdb_effects::system::monotonic(),
        )));
        for (start, end) in [(0, 1 << 31), (1 << 31, 1 << 32)] {
            for (after, through, told) in [(5, 5, 0), (5, 6, 1), (5, 8, 1), (6, 8, 0)] {
                let request = AdapterChangesRequest {
                    columns: None, table: TableRef::new("app", "jobs"), ranges: vec![rtdb_storage_encoding::row_key::row_prefix_range(b"site").unwrap()],
                    after, after_event: None, pinned_rows: Default::default(), scan_events: Some(1), through: Some(through),
                    scope: ScopeFilter::Unrestricted,
                };
                let page = read_adapter_keyed_changes(&head, &storage, &request, 0, &keyed_feed(start..end)).await.unwrap();
                let AdapterChanges::Touches { touches, .. } = page else { panic!("a keyed page") };
                assert_eq!(touches.len(), told, "range {start} from {after} through {through}");
                assert!(touches.iter().all(|touch| touch.at == 6 && touch.change == AdapterChange::ErasedUnnamed));
            }
        }
    }

    /// The record of a parent's erase signs no address, so a keyed page over it would look complete.
    #[tokio::test]
    async fn a_keyed_feed_ends_at_an_erase_that_signed_no_address() {
        use rtdb_fold_core::erasure::{ErasedSubjects, LineageErasures};
        use rtdb_fold_persisted::{history::DbHead, sections::RowSlot};

        let (issuer, child) = ([1; 16], [2; 16]);
        let table = TableRef::new("app", "jobs");
        let cut = |at| rtdb_storage_encoding::coord::TimedCut { basis: Basis::new(child, at), system_time: Timestamp(at as i64 * 10) };
        let mut ledger = LineageErasures::default();
        ledger.record_boundaries(issuer, &ErasedSubjects {
            version: 5, t_e: Timestamp(30),
            tables: BTreeMap::from([(table.clone(), BTreeMap::from([(Iid([7; 16]), 0)]))]),
            versions: BTreeMap::new(),
        });
        let mut masks = LineageErasures::default();
        masks.extend_inherited(&ledger);
        let base = CapturedHead::empty_in_memory(child);
        let meta = signing(&DbHead::genesis(child).with_ancestors(issuer, 4, &DbHead::genesis(issuer)))
            .advance(cut(8)).unwrap().record_lineage_masks(Version(8), &[(issuer, 5)]);
        assert_eq!([4, 5, 8, 9].map(|first| meta.index().address_coverage(Version(first))), [
            AddressCoverage::Missing, AddressCoverage::BesideErases, AddressCoverage::BesideErases, AddressCoverage::Whole,
        ]);
        let mut signed = meta.clone();
        signed.record_row_addresses(RowAddresses::from_local_slots(child, Version(8), vec![RowSlot {
            table: table.clone(), writer_receipt: [8; 32],
        }]).unwrap()).unwrap();
        let storage = DatabaseFiles::from(Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(
            1 << 20, rtdb_effects::system::monotonic(),
        )));
        let page = async |meta: &DbHead, after, through| {
            let head = CapturedHead::from(
                base.fold().with_lineage_erasures(Arc::new(masks.clone())).with_meta(Arc::new(meta.clone())));
            let request = AdapterChangesRequest {
                columns: None, table: table.clone(), ranges: Vec::new(), after, after_event: None, pinned_rows: Default::default(),
                scan_events: None, through: Some(8), scope: ScopeFilter::Unrestricted,
            };
            check_unsigned_erases(&head, &storage, &request, b"site", request.stands_at(),
                WriterChangeCursor::commit(Version(through)), storage.read_budget().unwrap(),
                &|at| async move { Ok(cut(at).system_time) }, meta).await
        };
        assert_eq!(page(&meta, 7, 8).await.unwrap_err().code, crate::errors::CURSOR_EXPIRED);
        page(&meta, 7, 7).await.expect("the page ends before the record");
        page(&meta, 8, 8).await.expect("the reader passed the record");
        page(&meta, 0, 8).await.expect("no page gave this reader a row");
        page(&signed, 7, 8).await.expect("the page names what this version changed");
    }

    #[tokio::test]
    async fn a_keyed_page_holds_a_bounded_number_of_matching_receipts_and_the_next_one_goes_on() {
        use rtdb_fold_persisted::sections::RowSlot;

        let database = [1; 16];
        let base = CapturedHead::empty_in_memory(database);
        let table = TableRef::new("app", "jobs");
        let cut = |at| rtdb_storage_encoding::coord::TimedCut {
            basis: Basis::new(database, at), system_time: Timestamp(at as i64 * 10),
        };
        let place = Iid([5; 16]);
        let mut meta = signing(&base.state().meta);
        for (at, row_hash) in [(1, 2), (2, 1 << 31), (3, 2)] {
            let receipt = [at as u8; 32];
            meta = meta.advance(cut(at)).unwrap();
            let signed = RowAddresses::from_local_slots(database, Version(at), vec![RowSlot {
                table: table.clone(), writer_receipt: receipt,
            }]).unwrap().with_keyed_rows(vec![KeyedRowAddress {
                writer_receipt: receipt, place_digest: place, iid: Iid([7; 16]), row_hash,
            }]).unwrap();
            meta.record_row_addresses(signed).unwrap();
        }
        let head = CapturedHead::from(base.state().clone().with_meta(Arc::new(meta)));
        let storage = DatabaseFiles::from(Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(
            1 << 20, rtdb_effects::system::monotonic(),
        )));
        let request = AdapterChangesRequest {
            columns: None, table, ranges: Vec::new(), after: 0, after_event: None, pinned_rows: Default::default(), scan_events: Some(1),
            through: Some(3), scope: ScopeFilter::Unrestricted,
        };
        let range = KeyHashRange::new(0, 1 << 31).unwrap();
        let time_at = |at| async move { Ok(cut(at).system_time) };
        let window = || KeyedOwnerWindow { after_time: Timestamp::MIN, through: cut(3), frontier: None };
        let mut budget = storage.read_budget().unwrap();
        let page = read_keyed_owner_page(&head, &storage, &request, &mut budget, window(), place, range,
            |_, _| Ok(Some(Access::default())), &time_at, &head.fold().meta).await.unwrap();
        assert_eq!(page.through, WriterChangeCursor::event(Version(1), [1; 32]));
        assert_eq!(page.markers.iter().map(|marker| marker.position.at).collect::<Vec<_>>(), [Version(1)]);
        let resumed = AdapterChangesRequest { after: 1, after_event: Some([1; 32]), ..request.clone() };
        let next = read_keyed_owner_page(&head, &storage, &resumed, &mut budget, window(), place, range,
            |_, _| Ok(Some(Access::default())), &time_at, &head.fold().meta).await.unwrap();
        assert_eq!(next.through, WriterChangeCursor::commit(Version(3)));
        assert_eq!(next.markers.iter().map(|marker| marker.position.at).collect::<Vec<_>>(), [Version(1), Version(3)]);
    }

    #[test]
    fn a_keyed_scan_takes_the_receipt_of_its_start_again() {
        let boundary = [8; 32];
        let mut request = AdapterChangesRequest {
            columns: None, table: TableRef::new("app", "jobs"), ranges: Vec::new(), after: 3, after_event: Some(boundary),
            pinned_rows: Default::default(), scan_events: Some(1), through: None, scope: ScopeFilter::Unrestricted,
        };
        assert_eq!(request.first_receipt(), Bound::Included((Version(3), boundary)));
        request.after_event = None;
        assert_eq!(request.first_receipt(), Bound::Excluded((Version(3), [u8::MAX; 32])));
    }

    #[tokio::test]
    async fn a_keyed_exact_erase_with_no_survivor_emits_only_the_ledger_marker() {
        let database = [1; 16];
        let base = CapturedHead::empty_in_memory(database);
        let storage = DatabaseFiles::from(Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(
            1 << 20, rtdb_effects::system::monotonic(),
        )));
        let table = TableRef::new("app", "jobs");
        let at = Version(1);
        let cut = rtdb_storage_encoding::coord::TimedCut { basis: Basis::new(database, at.0), system_time: Timestamp(10) };
        let head = CapturedHead::from(base.state().clone().with_meta(Arc::new(base.state().meta.advance(cut).unwrap())));
        let iid = Iid([7; 16]);
        let ledger = change_event_key(&table, ChangeEventOrder::Ledger, &[&iid.0]);
        let repair = change_event_key(&table, ChangeEventOrder::ExactImage, &[&iid.0]);
        let receipts = [ledger, repair].map(|key| KeyedOwnerReceipt { position: EventPosition { at, key }, iid, access: Access::default() });
        let request = AdapterChangesRequest {
            columns: None, table, ranges: Vec::new(), after: 0, after_event: None, pinned_rows: Default::default(), scan_events: None, through: Some(at.0),
            scope: ScopeFilter::Unrestricted,
        };
        let window = KeyedOwnerWindow { after_time: Timestamp::MIN, through: cut, frontier: None };
        let (touches, markers) = read_keyed_owner_touches(&head, &storage, &request, &mut storage.read_budget().unwrap(),
            window, receipts, &|_| async { Ok(Timestamp(10)) }, &head.fold().meta).await.unwrap();
        assert!(touches.is_empty());
        assert_eq!(markers.iter().map(|marker| marker.position.key).collect::<Vec<_>>(), [ledger]);
    }

    #[tokio::test]
    async fn a_changes_floor_keeps_the_first_retained_version_at_a_tie() {
        use rtdb_budget::memory::MemoryBudget;
        use rtdb_fold_persisted::{PartitionState, live::TransactionBuffer};
        use rtdb_storage_encoding::position::{TransactionKey, TxId};

        let base = CapturedHead::empty_in_memory([1; 16]);
        let rows = PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys()).unwrap();
        let memory = MemoryBudget::new(1 << 20);
        for (version, time) in [(1, 10), (2, 20), (3, 20), (4, 30)] {
            let key = TransactionKey { tx_id: TxId(version), system_time: Timestamp(time) };
            let batch = TransactionBuffer::new(rows.snapshot(), key, Arc::clone(&memory)).unwrap();
            rows.apply(&batch.stage().unwrap()).unwrap();
        }
        let head = base.state().clone().with_snapshot(rows.snapshot())
            .with_catalog(Arc::new(base.state().catalog().with_floor_raised(Timestamp(20))))
            .with_meta(Arc::new(base.state().meta.advance(rtdb_storage_encoding::coord::TimedCut {
                basis: Basis::new([1; 16], 4), system_time: Timestamp(30),
            }).unwrap()));
        let head = CapturedHead::from(head);
        let storage = DatabaseFiles::from(Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(
            1 << 20, rtdb_effects::system::monotonic(),
        )));

        for (after, min_floor, expected) in [(1, 0, 2), (2, 3, 3)] {
            assert!(matches!(change_window(&head, &storage, PageStart { after, inside: false }, None, min_floor, Follows::Every(&[&ScopeFilter::Unrestricted])).await.unwrap(),
                FeedSpan::Expired(EndedFeed { end: FeedEnd::Retired { floor }, time: Some(Timestamp(20)), .. }) if floor == expected));
        }
        assert!(matches!(change_window(&head, &storage, PageStart { after: 2, inside: true }, None, 2, Follows::Every(&[&ScopeFilter::Unrestricted])).await.unwrap(),
            FeedSpan::Covered(ChangeWindow { window: ReadWindow { after_time: Timestamp(20), .. }, .. })));
    }

    #[tokio::test]
    async fn a_cursor_before_a_retired_erase_expires_since_no_page_can_name_the_erase() {
        use rtdb_budget::memory::MemoryBudget;
        use rtdb_fold_core::erasure::LineageErasures;
        use rtdb_fold_persisted::{PartitionState, live::TransactionBuffer};
        use rtdb_storage_encoding::position::{TransactionKey, TxId};

        let base = CapturedHead::empty_in_memory([1; 16]);
        let rows = PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys()).unwrap();
        let memory = MemoryBudget::new(1 << 20);
        for (version, time) in [(1, 10), (2, 20), (3, 30), (4, 40)] {
            let key = TransactionKey { tx_id: TxId(version), system_time: Timestamp(time) };
            let batch = TransactionBuffer::new(rows.snapshot(), key, Arc::clone(&memory)).unwrap();
            rows.apply(&batch.stage().unwrap()).unwrap();
        }
        let mut masks = LineageErasures::default();
        masks.retire_through([1; 16], 3);
        let head = CapturedHead::from(base.state().clone().with_snapshot(rows.snapshot())
            .with_meta(Arc::new(base.state().meta.advance(rtdb_storage_encoding::coord::TimedCut {
                basis: Basis::new([1; 16], 4), system_time: Timestamp(40),
            }).unwrap())).with_lineage_erasures(Arc::new(masks)));
        let storage = DatabaseFiles::from(Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(
            1 << 20, rtdb_effects::system::monotonic(),
        )));
        for (after, inside, open) in [(0, false, false), (2, false, false), (3, true, false), (3, false, true), (4, true, true)] {
            let window = change_window(&head, &storage, PageStart { after, inside }, None, 0,
                Follows::Every(&[&ScopeFilter::Unrestricted])).await.unwrap();
            match window {
                FeedSpan::Covered(_) => assert!(open, "{after} {inside}"),
                FeedSpan::Expired(EndedFeed { end: FeedEnd::Retired { floor: 3 }, .. }) => assert!(!open, "{after} {inside}"),
                _ => panic!("{after} {inside}"),
            }
        }
    }

    #[tokio::test]
    async fn the_first_cursor_expires_exactly_when_the_time_floor_passed_a_version() {
        use rtdb_budget::memory::MemoryBudget;
        use rtdb_fold_persisted::{PartitionState, live::TransactionBuffer};
        use rtdb_storage_encoding::position::{TransactionKey, TxId};

        let base = CapturedHead::empty_in_memory([1; 16]);
        let rows = PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys()).unwrap();
        let memory = MemoryBudget::new(1 << 20);
        // The first version records no time, as a control record does.
        for (version, time) in [(2, 10), (3, 20), (4, 30)] {
            let key = TransactionKey { tx_id: TxId(version), system_time: Timestamp(time) };
            let batch = TransactionBuffer::new(rows.snapshot(), key, Arc::clone(&memory)).unwrap();
            rows.apply(&batch.stage().unwrap()).unwrap();
        }
        let storage = DatabaseFiles::from(Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(
            1 << 20, rtdb_effects::system::monotonic(),
        )));
        for (floor_time, expired) in [(-5, None), (10, None), (11, Some(3)), (20, Some(3)), (29, Some(4)), (40, Some(4))] {
            let head = CapturedHead::from(base.state().clone().with_snapshot(rows.snapshot())
                .with_catalog(Arc::new(base.state().catalog().with_floor_raised(Timestamp(floor_time))))
                .with_meta(Arc::new(base.state().meta.advance(rtdb_storage_encoding::coord::TimedCut {
                    basis: Basis::new([1; 16], 4), system_time: Timestamp(30),
                }).unwrap())));
            // A fork and an import record no position floor of their own.
            let window = change_window(&head, &storage, PageStart { after: 0, inside: false }, None, 0, Follows::Every(&[&ScopeFilter::Unrestricted])).await.unwrap();
            match expired {
                None => assert!(matches!(window, FeedSpan::Covered(ChangeWindow { window: ReadWindow { after_time: Timestamp(i64::MIN), through: 4 }, .. })), "{floor_time}"),
                Some(first) => assert!(matches!(window,
                    FeedSpan::Expired(EndedFeed { end: FeedEnd::Retired { floor }, .. }) if floor == first), "{floor_time}"),
            }
            // The same feed goes on from the version that its end names.
            if let FeedSpan::Expired(EndedFeed { end: FeedEnd::Retired { floor }, .. }) = window {
                assert!(matches!(
                    change_window(&head, &storage, PageStart { after: floor, inside: false }, None, 0, Follows::Every(&[&ScopeFilter::Unrestricted])).await.unwrap(),
                    FeedSpan::Covered(_)
                ), "{floor_time}");
            }
            if floor_time == 40 {
                // The floor passed every version that this head serves, and a follower that has them all lost none.
                let quiet = change_window(&head, &storage, PageStart { after: 4, inside: false }, None, 0, Follows::Every(&[&ScopeFilter::Unrestricted])).await.unwrap();
                assert!(matches!(quiet, FeedSpan::Covered(ChangeWindow { window: ReadWindow { through: 4, .. }, .. })));
                let inside = change_window(&head, &storage, PageStart { after: 4, inside: true }, None, 0, Follows::Every(&[&ScopeFilter::Unrestricted])).await.unwrap();
                assert!(matches!(inside, FeedSpan::Expired(EndedFeed { end: FeedEnd::Retired { floor: 4 }, .. })));
            }
            // Versions 2 and 3 have the times 10 and 20. A merge takes what ended at the floor too.
            for (after, open_through) in [(2, 11), (3, 29)] {
                let window = change_window(&head, &storage, PageStart { after, inside: false }, None, 0, Follows::Every(&[&ScopeFilter::Unrestricted])).await.unwrap();
                assert_eq!(matches!(window, FeedSpan::Covered(_)), floor_time <= open_through, "{after} {floor_time}");
            }
        }
    }

    #[tokio::test]
    async fn a_changes_floor_inside_an_undone_interval_reports_the_restore_marker() {
        use rtdb_budget::memory::MemoryBudget;
        use rtdb_fold_persisted::{PartitionState, history::Restore, live::TransactionBuffer};
        use rtdb_storage_encoding::{coord::TimedCut, position::{TransactionKey, TxId}};

        let database = [1; 16];
        let base = CapturedHead::empty_in_memory(database);
        let rows = PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys()).unwrap();
        let memory = MemoryBudget::new(1 << 20);
        for (version, time) in [(1, 10), (2, 20), (3, 30), (5, 50)] {
            let tx = TransactionKey { tx_id: TxId(version), system_time: Timestamp(time) };
            let batch = TransactionBuffer::new(rows.snapshot(), tx, Arc::clone(&memory)).unwrap();
            rows.apply(&batch.stage().unwrap()).unwrap();
        }
        let cut = |position, time| TimedCut { basis: Basis::new(database, position), system_time: Timestamp(time) };
        let meta = base.state().meta.advance(cut(3, 30)).unwrap().restored(Restore {
            position: 2, cap: Timestamp(20), marker_commit: Some(Timestamp(40)), at: 4, through: 3,
            root: [0; 32], scope_change: None, previous_marker: None,
        }).unwrap().advance(cut(5, 50)).unwrap();
        let head = CapturedHead::from(base.state().clone().with_snapshot(rows.snapshot())
            .with_catalog(Arc::new(base.state().catalog().with_floor_raised(Timestamp(30))))
            .with_meta(Arc::new(meta)));
        let storage = DatabaseFiles::from(Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(
            1 << 20, rtdb_effects::system::monotonic(),
        )));

        assert!(matches!(change_window(&head, &storage, PageStart { after: 1, inside: false }, None, 2, Follows::Every(&[&ScopeFilter::Unrestricted])).await.unwrap(),
            FeedSpan::Expired(EndedFeed { end: FeedEnd::Retired { floor: 4 }, .. })));

        // The restore stands beside each end and replaces none. A reader of labels is told the same whatever ended its feed.
        let start = PageStart { after: 1, inside: false };
        let current = applied_cut(&head, &storage).await.unwrap();
        let time = |position: u64| batch_time_at(&head, &storage, current, position);
        let causes = [WhyEnded::Unread { readable: 4 }, WhyEnded::Erased];
        for (why, told) in causes.into_iter().zip([FeedEnd::Retired { floor: 4 }, FeedEnd::Cut { head: 5 }]) {
            for (scope, told) in [(ScopeFilter::Unrestricted, told), (ScopeFilter::PublicOnly, FeedEnd::Anew { at: 5 })] {
                let ended = FeedEnding::of(&head, Follows::Every(&[&scope]), start).end(why, &time).await.unwrap();
                let EndedFeed { end, time, restores: MissedRestores::Last(restore) } = ended else { panic!("{:?} misses the restore", ended.end) };
                assert_eq!((end, restore.cap, restore.at), (told, 2, 4));
                assert!(scope == ScopeFilter::Unrestricted || time.is_none(), "a time would tell which commit was judged");
            }
        }
    }

    #[test]
    fn an_inherited_erase_uses_its_receiving_version_before_resuming_the_feed() {
        use rtdb_fold_core::erasure::{ErasedSubjects, LineageErasures};
        use rtdb_fold_persisted::history::DbHead;

        let (issuer, child) = ([1; 16], [2; 16]);
        let table = TableRef::new("app", "docs");
        let iid = Iid([4; 16]);
        let mut ledger = LineageErasures::default();
        for version in [3, 5, 6] {
            let subjects = ErasedSubjects {
                version, t_e: Timestamp(30),
                tables: BTreeMap::from([(table.clone(), BTreeMap::from([(iid, 0)]))]),
                versions: BTreeMap::new(),
            };
            ledger.record_boundaries(issuer, &subjects);
        }
        let mut masks = LineageErasures::default();
        masks.extend_inherited(&ledger);
        let meta = DbHead::genesis(child).with_ancestors(issuer, 4, &DbHead::genesis(issuer))
            .record_lineage_masks(Version(8), &[(issuer, 5)]);
        let base = CapturedHead::empty_in_memory(child);
        let head = CapturedHead::from(base.fold().with_lineage_erasures(Arc::new(masks)));
        let erasures = RangeErasures::new(&head, &meta, &table, 0).unwrap();

        assert_eq!(erasures.boundaries_of(iid).collect::<Vec<_>>(), vec![(3, false, EraseLine::Inherited), (8, true, EraseLine::Inherited)]);
        assert_eq!(erasures.boundaries(iid..=iid).collect::<Vec<_>>(), vec![(iid, 3, EraseLine::Inherited), (iid, 8, EraseLine::Inherited)]);
        assert_eq!([4, 5].map(|at| erasures.line_at(at)), [EraseLine::Inherited, EraseLine::Own], "the fork's own line begins after 4");

        // The rows of the erase at 7 lie in the ledger alone. A page that tells of 7 is refused, and one that begins after it is not.
        let mut left = LineageErasures::default();
        left.leave_out(child, 7, Timestamp(30), [&table]);
        let short = CapturedHead::from(base.fold().with_lineage_erasures(Arc::new(left)));
        let refused = RangeErasures::new(&short, &meta, &table, 7).err().unwrap();
        assert_eq!(refused.code, rtdb_erase_ledger::errors::ERASES_NOT_KNOWN);
        assert!(RangeErasures::new(&short, &meta, &table, 8).is_ok());
        assert_eq!(short.fold().erases_named_from(|named| *named == table), Some(Version(7)));
        assert_eq!(short.fold().erases_named_from(|named| *named != table), None);
    }

    #[test]
    fn a_positioned_erase_repairs_the_range_at_its_own_version() {
        use rtdb_storage_encoding::{position::TxId, time::EventPosition as RowPosition};

        let time = Timestamp(50);
        let row = |version| StoredEvent {
            position: Some(RowPosition { transaction: TxId(version), ordinal: 1 }),
            origin: None, commit_position: 0, entity_key: None, iid: Iid([1; 16]),
            system_from: time, valid_time: Interval::ALL, recency: None,
            operation: StoredOperation::Put(Default::default()),
        };
        let rows = [row(3), row(2), row(1)];
        let repair = rows.iter().find(|event| event_at_or_before(event, time, Some(2))).unwrap();
        assert_eq!(recorded_position(repair), Some(2));
    }

    #[test]
    fn a_scoped_feed_finds_a_prior_put_at_the_same_commit_time() {
        use {rtdb_domain::scope::ScopeGrant, rtdb_storage_encoding::{position::TxId, time::EventPosition as RowPosition}, rtdb_value::ordered::StructFields};

        let head = labelled_head([1; 16]);
        let table = TableRef::new("app", "jobs");
        let scope = ScopeFilter::scoped(ScopeGrant { read: BTreeSet::from([vec![7]]), ..ScopeGrant::default() });
        let time = Timestamp(50);
        let put = |version| StoredEvent {
            position: Some(RowPosition { transaction: TxId(version), ordinal: 1 }),
            origin: None, commit_position: 0, entity_key: None, iid: Iid([1; 16]),
            system_from: time, valid_time: Interval::ALL, recency: None,
            operation: StoredOperation::Put(StructFields::from([("label".into(), Value::Binary(vec![7]))])),
        };
        assert!(readable_before(&head, &table, &[put(1)], time, Some(2), &scope));
        assert!(!readable_before(&head, &table, &[put(2), put(3)], time, Some(2), &scope));
    }

    #[test]
    fn event_keys_order_writer_operations_and_erase_repairs() {
        let table = TableRef::new("app", "rows");
        let iid = &[7; 16];
        let ledger = change_event_key(&table, ChangeEventOrder::Ledger, &[iid]);
        let write = |ordinal| change_event_key(&table, ChangeEventOrder::Writer(ordinal), &[iid]);
        let reset = change_event_key(&table, ChangeEventOrder::RangeErase, &[&[9; 32]]);
        let repair = change_event_key(&table, ChangeEventOrder::RangeImage, &[&[9; 32], iid]);
        let survivor = change_event_key(&table, ChangeEventOrder::ExactImage, &[iid]);
        assert!(ledger < write(1));
        assert!(write(1) < write(256));
        assert!(write(u64::MAX) < reset);
        assert!(reset < repair);
        assert!(repair < survivor);
        assert_ne!(write(1), change_event_key(&table, ChangeEventOrder::Writer(1), &[&[8; 16]]));
        assert_eq!(write(256), [
            1, 0, 0, 0, 0, 0, 0, 1, 0, 179, 66, 144, 226, 169, 231, 126,
            161, 203, 65, 43, 225, 228, 178, 1, 151, 169, 154, 211, 167, 81, 202, 74,
        ]);
    }

    #[test]
    fn a_series_receipt_names_a_position_and_outlives_the_edit() {
        let table = TableRef::new("app", "rows");
        let receipt = series_change_key(&table, 7);
        assert_ne!(receipt, series_change_key(&table, 8));
        assert_ne!(receipt, series_change_key(&TableRef::new("app", "others"), 7));
        assert!(is_writer_change_key(&receipt));
        assert_eq!(receipt[1..9], 7u64.to_be_bytes());
    }

    #[test]
    fn signed_address_markers_use_original_positions_and_require_governed_table_coverage() {
        use rtdb_fold_persisted::sections::RowAddress;
        use rtdb_domain::cell::Cell;

        let table = TableRef::new("app", "rows");
        let other_table = TableRef::new("app", "different");
        let signed = |table, ordinal| change_event_key(table, ChangeEventOrder::Writer(ordinal), &[b"row"]);
        let receipt = |ordinal| signed(&table, ordinal);
        let row = |table, owner, governed| RowAddress { table, owner, governed, cell: Cell::At(9) };
        let commit = RowAddresses::from_writer([1; 16], Version(6), vec![
            (row(table.clone(), 0, false), receipt(1)),
            (row(table.clone(), 0, true), receipt(3)),
            (row(table.clone(), 0, false), receipt(5)),
            (row(other_table.clone(), 0, false), signed(&other_table, 6)),
            (row(table.clone(), 1, false), receipt(7)),
            (row(table.clone(), 0, false), receipt(9)),
            (row(table.clone(), 0, false), [11; 32]),
        ]).unwrap();
        let surviving = AdapterTouch {
            origin: PutOrigin::Unstated, transition_cut: None,
            at: 6, event_key: receipt(5), key: row_key(b"place", b"id"), change: AdapterChange::Delete,
            before: Vec::new(), visible: true, withheld: false, latest_erasure: None,
        };
        let mut request = AdapterChangesRequest {
            columns: None, table: table.clone(), ranges: Vec::new(), after: 6, after_event: Some(receipt(3)), pinned_rows: Default::default(), scan_events: None, through: Some(6),
            scope: ScopeFilter::Unrestricted,
        };
        let head = rtdb_fold_persisted::history::DbHead::genesis([1; 16]);
        let markers = |request: &AdapterChangesRequest, cells, frontier| {
            collect_address_markers(
                [&commit, &commit], head.index().as_ref(),
                request, frontier, std::slice::from_ref(&surviving), &mut ReadBudget::new(1024).unwrap(), cells,
            ).unwrap().into_iter().map(|marker| (marker.position, marker.table)).collect::<Vec<_>>()
        };
        let delivered = |ordinal| (EventPosition { at: Version(6), key: receipt(ordinal) }, table.clone());
        assert_eq!(markers(&request, None, None), vec![delivered(3), delivered(9)]);
        assert_eq!(markers(&request, None, Some(delivered(3).0)), vec![delivered(3)]);
        assert_eq!(markers(&request, Some(rtdb_domain::cell::CellRange { start: 9, end: Some(10) }), None), vec![delivered(3), delivered(9)]);
        assert!(markers(&request, Some(rtdb_domain::cell::CellRange { start: 10, end: None }), None).is_empty());
        let public = delivered(9);
        request.scope = ScopeFilter::scoped(Default::default());
        assert_eq!(markers(&request, None, None), vec![public.clone()]);
        request.scope = ScopeFilter::PublicOnly;
        assert_eq!(markers(&request, None, None), vec![public]);
    }



    fn row_iids(class: PlacementClass) -> RowIids {
        let keys = LineageKeys::derive(&[0x5a; 32]).unwrap();
        RowIids::new(keys.table(&TableRef::new("app", "items")), class)
    }

    fn placed_rows() -> RowIids {
        row_iids(PlacementClass::PartitionBy { column: KEY_PREFIX_COLUMN.into() })
    }

    fn iid_at(rows: &RowIids, place: &[u8], id: &[u8]) -> Iid {
        rows.of(&EntityId::Binary(row_key(place, id)), Some(&EntityId::Binary(place.to_vec()))).unwrap()
    }

    #[test]
    fn an_unnamed_iid_from_another_place_cannot_erase_the_selected_place() {
        let rows = placed_rows();
        let (lo, hi) = row_prefix_range(b"a").unwrap();
        let a = iid_at(&rows, b"a", b"row");
        let b = iid_at(&rows, b"b", b"row");
        let bounds = feed_iid_bounds(&rows, &lo, hi.as_deref());
        assert!(bounds.contains(&a));
        assert!(!bounds.contains(&b));
        let wider = feed_iid_bounds(&rows, &lo, None);
        assert!(wider.contains(&b));
    }

    #[test]
    fn an_unnamed_point_erase_matches_only_the_placed_iid_of_that_key() {
        let rows = placed_rows();
        let lo = row_key(b"a", b"row");
        let hi = [lo.as_slice(), &[0]].concat();
        let iid = iid_at(&rows, b"a", b"row");
        assert_eq!(feed_iid_bounds(&rows, &lo, Some(&hi)), iid..=iid);
    }

    #[test]
    fn an_unplaced_table_iid_leaves_place_membership_unresolved() {
        let rows = row_iids(PlacementClass::Home);
        let (lo, hi) = row_prefix_range(b"a").unwrap();
        assert_eq!(feed_iid_bounds(&rows, &lo, hi.as_deref()), Iid::MIN..=Iid::MAX);
    }

}
