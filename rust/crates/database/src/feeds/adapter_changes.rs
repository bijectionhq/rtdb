//! The touches the adapter's change feed selects from: each applied batch's writes and erases of a typed table's rows,
//! by position (`dev/architecture/transaction.md`). A put carries its stored cells and valid time, which the feed reads
//! under the table's definition.
//!
//! Row events use their recorded versions. An erase in the lineage's ledgers touches each named key at its version on the receiving history,
//! and the puts any erase hides are never delivered. An erase that hides every put of its key is delivered without the
//! key's bytes, which no erased version is read for: as the erase of a requested range of that one key, or as the erase
//! of a wider requested range with the keys it still holds put again beside it. Exact version erasures of a named key
//! deliver the key's surviving point image as a put at the erasing commit. A label-scoped reader admits only the
//! touches the rtdb.v1 feed would show it, and custody withholds every touch from it while the database holds custody
//! groups. A cursor at or inside a restore's undone interval reads the restore's marker, and a page stops at the next
//! restore's position, as `Lineage::feed_bound` decides. A cursor below the retained history reads the floor and the
//! newest restore whose record lies at or below it, as `Lineage::restore_coverage` decides.

use std::{collections::{BTreeMap, BTreeSet}, ops::{Bound, RangeInclusive}, sync::Arc};

use rtdb_format::{event::{ChangeEventOrder, StoredEvent, StoredOperation, change_event_key, is_exact_image_change_key, writer_change_key}, log_record::shard::ShardId};
use rtdb_value::id::RowIids;
use rtdb_shard::PlacementView;
use rtdb_fold_persisted::{history::IndexHead, sections::{KeyedRowAddress, RowAddresses}};
use super::events::{Access, EventPosition, Marker, admits_reader};
use rtdb_shard::{
    EventAddress, MergedPage, PageLimits, PlacementChange, ScanEvent,
    SectionSource as ShardSections, authenticate_carried_predecessor, merge_change_pages,
};
use rtdb_value::coord::Version;
use rtdb_typed::{changes::{CHANGE_WINDOW, KeySelector, PriorImage, WriterChangeCursor, change_before_images, lanes::Lane}, interest::{IndexedChangeWindow, IndexedSelection, RegistryHistory, RegistrySnapshot, indexed_change_window}, model::ValidTime};
use crate::read_capture::CapturedHead;
use crate::retained_batches::FeedHistory;
use crate::ordered_reads::{RangeErasures, SeenRangeErase};
use crate::read_files::{DatabaseFiles, ReadBudget};
use {
    rtdb_value::{labels::{ReaderScope, RowAccess}, error::{Anomaly, Result}, id::{EntityId, Iid, Place, TableRef}, ordered::StructFields, place::{place_key_range, split_key}, time::Interval, timestamp::Timestamp, value::Value, coord::Cut as Basis},
};

/// What a key's touch did at its position.
#[derive(Clone, Debug, PartialEq)]
pub enum AdapterChange {
    /// A put of the row version stored with these cells over `valid`.
    Put { cells: StructFields<Value>, valid: Interval },
    Delete,
    /// An earlier event whose images have been erased. Its receipt and admitted address remain.
    ErasedImage,
    /// A delete whose event or predecessor was erased. The storage key is used only to route the receipt.
    ErasedDelete,
    /// An erase of `[key, end)`: of the key alone, or with no key and no end of the whole table.
    Erase { end: Option<Vec<u8>> },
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
    pub visible: bool,
    pub withheld: bool,
    pub latest_erasure: Option<u64>,
}

/// One change-feed read: the touches of `ranges` of `table` after `after`, through `through` or the head, as `scope`
/// reads them, or as an unscoped principal does with none.
#[derive(Clone, Debug)]
pub struct AdapterChangesRequest {
    pub table: TableRef,
    pub ranges: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    pub after: u64,
    /// Resume within `after` at this inclusive writer receipt.
    /// The adapter resolves how many interests already received the receipt itself.
    pub after_event: Option<[u8; 32]>,
    /// The positioned feed's requested event limit, before interest expansion.
    pub scan_events: Option<usize>,
    pub through: Option<u64>,
    pub scope: ReaderScope,
}

impl AdapterChangesRequest {
    fn retains_event(&self, at: u64, receipt: [u8; 32]) -> bool {
        at > self.after || (at == self.after && self.after_event.is_some_and(|after| receipt >= after))
    }

    fn scan_after(&self, after: WriterChangeCursor) -> Bound<(Version, [u8; 32])> {
        let transport = match self.after_event {
            Some(receipt) => WriterChangeCursor::event(Version(self.after), receipt),
            None => WriterChangeCursor::commit(Version(self.after)),
        };
        if transport > after && let Some(receipt) = transport.receipt() {
            Bound::Included((transport.version(), receipt))
        } else {
            transport.max(after).unconsumed()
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
    pub through: rtdb_value::coord::TimedCut,
    pub frontier: Option<EventPosition>,
}

/// A bounded projection of a certified lane window. Its cursor also covers examined receipts hidden by authorization.
pub struct KeyedOwnerPage {
    pub through: WriterChangeCursor,
    pub touches: Vec<AdapterTouch>,
    pub markers: Vec<Marker>,
}

/// Read a lane at the owner that certified its receipt window. `route` names the receipts this owner is responsible for
/// projecting and supplies the original receipt's marker admission evidence.
pub async fn read_keyed_lane_owner_page<Fut: Future<Output = Result<Timestamp>> + Send>(
    head: &CapturedHead, storage: &DatabaseFiles, request: &AdapterChangesRequest, budget: &mut ReadBudget,
    mut window: KeyedOwnerWindow, place: Iid, key: &KeySelector, lane: &Lane<WriterChangeCursor>,
    mut route: impl FnMut(Version, &KeyedRowAddress) -> Result<Option<Access>> + Send,
    time_at: &(impl Fn(u64) -> Fut + Sync), order: &rtdb_fold_persisted::history::DbHead,
) -> Result<KeyedOwnerPage> {
    let certified = window.frontier.map_or_else(
        || WriterChangeCursor::commit(window.through.basis.version()),
        |position| WriterChangeCursor::event(position.at, position.key),
    );
    let index = head.fold().meta.index();
    let windows = lane.windows().map(|(range, after)| (range, request.scan_after(after)));
    let candidates = index.keyed_lane_row_addresses(&request.table, place, key, windows, certified.version());
    let maximum = rtdb_typed::changes::ChangeLimits::default().event_limit();
    let limit = request.scan_events.unwrap_or(maximum).clamp(1, maximum);
    let mut receipts = Vec::new();
    let mut through = certified;
    for (at, row) in candidates {
        let candidate = WriterChangeCursor::event(at, row.writer_receipt);
        if candidate > certified { break; }
        if !request.retains_event(at.0, row.writer_receipt) { continue; }
        let Some(access) = route(at, row)? else { continue; };
        if receipts.len() == limit {
            let last: &KeyedOwnerReceipt = receipts.last().expect("a positive limit selected a receipt");
            through = WriterChangeCursor::event(last.position.at, last.position.key);
            window.frontier = Some(last.position);
            break;
        }
        receipts.push(KeyedOwnerReceipt { position: EventPosition { at, key: row.writer_receipt }, iid: row.iid, access });
    }
    if through.version() < window.through.basis.version() {
        window.through = rtdb_value::coord::TimedCut {
            basis: Basis::new(window.through.basis.database_id(), through.version().0),
            system_time: time_at(through.version().0).await?,
        };
    }
    let (touches, markers) = read_keyed_owner_touches(head, storage, request, budget, window, receipts, time_at, order).await?;
    Ok(KeyedOwnerPage { through, touches, markers })
}

/// Project the selected receipts held by one owner after historical routing has certified the window.
/// The routing caller supplies only the disjoint lane ranges' receipts after their constituent cursors.
pub async fn read_keyed_owner_touches<Fut: Future<Output = Result<Timestamp>> + Send>(
    head: &CapturedHead, storage: &DatabaseFiles, request: &AdapterChangesRequest, budget: &mut ReadBudget,
    window: KeyedOwnerWindow, receipts: impl IntoIterator<Item = KeyedOwnerReceipt>,
    time_at: &(impl Fn(u64) -> Fut + Sync), order: &rtdb_fold_persisted::history::DbHead,
) -> Result<(Vec<AdapterTouch>, Vec<Marker>)> {
    let table = &request.table;
    let current = head.cut();
    let through = window.through.basis.position();
    let from = rtdb_value::coord::TimedCut {
        basis: Basis::new(current.basis.database_id(), request.after), system_time: window.after_time,
    };
    head.check_erasure_pending(from, std::slice::from_ref(table)).await?;
    let mut by_row = BTreeMap::<Iid, BTreeSet<EventPosition>>::new();
    let mut addressed = BTreeMap::new();
    for KeyedOwnerReceipt { position, iid, access } in receipts {
        if position.at.0 > through || window.frontier.is_some_and(|end| position > end)
            || !request.retains_event(position.at.0, position.key)
        {
            continue;
        }
        budget.charge((std::mem::size_of::<KeyedOwnerReceipt>() + std::mem::size_of::<EventPosition>()) as u64)?;
        if addressed.insert(position, access).is_some() {
            return Err(Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "The certified owner window repeats a keyed receipt"));
        }
        by_row.entry(iid).or_default().insert(position);
    }
    if by_row.is_empty() { return Ok((Vec::new(), Vec::new())); }
    let histories = storage.feed_point_histories(head, current, table, by_row.keys().copied(), budget).await?;
    let erasures = RangeErasures::new(head, order, table);
    let mut positions = BTreeMap::new();
    let mut erase_times = BTreeMap::new();
    let mut touches = Vec::new();
    for (iid, selected) in by_row {
        let events = histories.point(table, iid)?;
        let Some(key) = events.iter().find_map(|event| match &event.operation {
            StoredOperation::Put(cells) => match cells.get("_id") {
                Some(Value::Binary(key) | Value::FixedSizeBinary(key)) => Some(key.as_slice()),
                _ => None,
            },
            _ => None,
        }) else { continue; };
        let includes = |at| selected.range(EventPosition { at: Version(at), key: [0; 32] }..).next()
            .is_some_and(|position| position.at.0 == at);
        let includes_time = |time| window.after_time <= time && time <= window.through.system_time;
        let selected_receipt = |at, key| selected.contains(&EventPosition { at: Version(at), key });
        project_row_touches(
            head, storage, request, budget, key, events, &erasures, &mut positions, &mut erase_times,
            through, &includes, &includes_time, &selected_receipt, time_at, &mut touches, None,
        ).await?;
    }
    touches.sort_by_key(|touch| (touch.at, touch.event_key));
    let mut markers = Vec::new();
    for (position, access) in addressed {
        if !is_exact_image_change_key(&position.key) && admits_reader(&request.scope, &access)
            && touches.binary_search_by_key(&(position.at.0, position.key), |touch| (touch.at, touch.event_key)).is_err()
        {
            budget.charge((std::mem::size_of::<Marker>() + table.schema.len() + table.table.len()) as u64)?;
            markers.push(Marker { position, table: table.clone() });
        }
    }
    Ok((touches, markers))
}

/// A restore a cursor below the floor missed: back to the batch at `cap`, recorded at `at`. `cap_time` is the batch
/// time at `cap`, absent for the empty prefix or once that batch is no longer readable.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExpiredRestore {
    pub cap: u64,
    pub at: u64,
    pub cap_time: Option<Timestamp>,
}

#[derive(Debug)]
pub enum AdapterChanges {
    /// The cursor is at or inside the undone interval `[cap, at)` of a restore; `cap_time` is the batch time at `cap`.
    Restored { cap: u64, at: u64, cap_time: Option<Timestamp> },
    /// The cursor precedes the retained history, whose oldest position is `floor`, at batch time `floor_time` while
    /// that batch still reads. `last_restore` is the newest restore whose record lies at or below the floor, or none
    /// where the database never folded one.
    Expired { floor: u64, floor_time: Option<Timestamp>, last_restore: Option<ExpiredRestore> },
    /// The touches in `(after, through]`, ascending by position, with the batch time of every position a page can
    /// end at. `seen` is the applied head.
    Touches {
        seen: u64, through: u64, touches: Vec<AdapterTouch>, times: BTreeMap<u64, Timestamp>, memory: Arc<ReadBudget>,
        owner_evidence: Option<crate::read_capture::OwnerReadEvidence>,
        /// Internal completeness bound in the final commit, absent when that commit is complete.
        through_event: Option<[u8; 32]>,
        /// Signed positions whose row histories no longer contain an event.
        markers: Vec<Marker>,
        /// The placement changes of the `Place` records at versions in `(after, through]` (SHARD-v2 ix-interface 3): a place that
        /// moved owners, ordered at its version, each emitted once across pages. Empty at one shard.
        placements: Vec<PlacementChange>,
    },
}

/// The touches the request selects, read at the head.
pub async fn read_adapter_changes(head: &CapturedHead, storage: &DatabaseFiles, request: &AdapterChangesRequest) -> Result<AdapterChanges> {
    read_adapter_changes_from_floor(head, storage, request, 0).await
}

/// The touches the request selects, read at the head, refusing any cursor strictly below `min_floor`.
pub async fn read_adapter_changes_from_floor(
    head: &CapturedHead, storage: &DatabaseFiles, request: &AdapterChangesRequest, min_floor: u64,
) -> Result<AdapterChanges> {
    let (after, through) = (request.after, request.through);
    let (after_time, mut through, mut through_time) = match change_window(head, storage, after, request.after_event.is_some(), through, min_floor, None).await? {
        ChangeWindow::Stopped(stopped) => return Ok(stopped),
        ChangeWindow::Open { after_time, through, through_time } => (after_time, through, through_time),
    };
    let current = head.cut();
    let seen = current.basis.position();
    let time = |position: u64| batch_time_at(head, storage, current, position);
    let mut budget = storage.read_budget()?;
    let index = head.fold().meta.index().as_ref();
    let frontier = request.scan_events.and_then(|limit| local_slot_frontier(index, request, through, limit));
    if let Some(position) = frontier {
        through = position.at.0;
        through_time = time(through).await?;
    }
    let touches = collect_touches(head, storage, request, &mut budget, after, after_time, through, through_time, frontier, &time, head.fold(), None).await?;
    let markers = read_address_markers([(ShardId::HOME, index)], request, through, frontier, &touches, &mut budget, None)?;
    let times = page_times(&touches, &markers, through, through_time, &time).await?;
    Ok(AdapterChanges::Touches {
        seen, through, touches, markers, times, memory: Arc::new(budget), placements: Vec::new(),
        owner_evidence: Some(head.owner_read_evidence()),
        through_event: frontier.map(|position| position.key),
    })
}

/// Read a keyed lane on a never-placed history under the ordinary feed's floor and restore bounds.
pub(crate) async fn read_adapter_keyed_changes(
    head: &CapturedHead, storage: &DatabaseFiles, request: &AdapterChangesRequest, min_floor: u64,
    place: &[u8], key: &KeySelector, lane: &Lane<WriterChangeCursor>,
) -> Result<AdapterChanges> {
    if head.state().meta.placed() {
        return Err(Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "Keyed Changes requires certified historical owner coverage"));
    }
    let (after_time, through, through_time) = match change_window(
        head, storage, request.after, request.after_event.is_some(), request.through, min_floor, None,
    ).await? {
        ChangeWindow::Stopped(stopped) => return Ok(stopped),
        ChangeWindow::Open { after_time, through, through_time } => (after_time, through, through_time),
    };
    let current = head.cut();
    let seen = current.basis.position();
    let time = |position| batch_time_at(head, storage, current, position);
    let order = &head.fold().meta;
    let index = order.index();
    let place = head.fold().snapshot().lineage_keys().change_place(&request.table, place);
    let window = KeyedOwnerWindow {
        after_time,
        through: rtdb_value::coord::TimedCut { basis: Basis::new(current.basis.database_id(), through), system_time: through_time },
        frontier: None,
    };
    let mut budget = storage.read_budget()?;
    let route = |at: Version, _: &KeyedRowAddress| {
        let basis = Basis::new(current.basis.database_id(), at.0);
        Ok(index.definition(&request.table, basis).filter(|definition| !definition.dropped)
            .map(|definition| Access { governed: definition.visibility.is_some() }))
    };
    let page = read_keyed_lane_owner_page(head, storage, request, &mut budget, window, place, key, lane, route, &time, order).await?;
    let at = page.through.version().0;
    let through_time = if at == through { through_time } else { time(at).await? };
    let times = page_times(&page.touches, &page.markers, at, through_time, &time).await?;
    Ok(AdapterChanges::Touches {
        seen, through: at, touches: page.touches, markers: page.markers, times,
        owner_evidence: Some(head.owner_read_evidence()),
        memory: Arc::new(budget), placements: Vec::new(), through_event: page.through.receipt(),
    })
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

/// Indexed SealedChanges uses the same floor and restore bounds as the row page.
/// A stopped window carries the ordinary history response before any registry seeks.
///
/// A sealed history with a placement trail is read from home alone, once home is certified to hold the whole window
/// ([`certify_home_history`]): every registry cell at every retained cut, under the interest's R18 scope and the current R52
/// family mask, and every data-cell owner's rows, which the merge composed into home's. The window's frontier and its
/// terminal registry pin are then home's complete cuts, which the row page and its Exact seal share.
pub async fn read_sealed_registry_window(
    head: &CapturedHead, storage: &DatabaseFiles, after: u64, through: u64, min_floor: u64,
    selections: &BTreeMap<u64, IndexedSelection>, scope: &ReaderScope, expected: Option<[u8; 32]>,
) -> Result<std::result::Result<(IndexedChangeWindow, ReadBudget), AdapterChanges>> {
    certify_home_history(head)?;
    let through = match change_window(head, storage, after, false, Some(through), min_floor, None).await? {
        ChangeWindow::Stopped(stopped) => return Ok(Err(stopped)),
        ChangeWindow::Open { through, .. } => through,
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
    let holds_history = if state.meta.placed() {
        rtdb_shard::home_holds_history(state)
    } else {
        state.holds_full_history()
    };
    if !holds_history {
        return Err(Anomaly::from_code(crate::errors::BASIS_UNRETAINED,
            "The sealed history's shards were not merged into home, which holds no other owner's registry or rows"));
    }
    Ok(())
}

struct SealedRegistryHistory<'a> {
    head: &'a CapturedHead,
    storage: &'a DatabaseFiles,
    scope: &'a ReaderScope,
    selections: &'a BTreeMap<u64, IndexedSelection>,
    budget: ReadBudget,
}

impl RegistryHistory for SealedRegistryHistory<'_> {
    async fn capture(&mut self, position: u64) -> Result<RegistrySnapshot> {
        let current = self.head.cut();
        let system_time = batch_time_at(self.head, self.storage, current, position).await?;
        let cut = rtdb_value::coord::TimedCut { basis: Basis::new(current.basis.database_id(), position), system_time };
        super::adapter_read::capture_indexed_registry(self.head, self.storage, cut, self.scope, self.selections, &mut self.budget).await
    }
}

/// One stream of a feed across shards: a shard and the head it published once it was complete.
pub struct OwnerFeed<'a> {
    pub shard: ShardId,
    pub head: &'a CapturedHead,
}

/// The version line's system time as home keeps it, for a feed over some owners only (SHARD-v2 R58): a stream outside the
/// feed may hold the batch a window's end names, so the feed asks home, which grants every version, rather than the streams
/// it reads.
#[async_trait::async_trait]
pub trait LineClock: Send + Sync {
    /// The system time of the version line at `version`, `None` where home holds none for it (it resumed since).
    async fn time_at(&self, version: u64) -> Result<Option<Timestamp>>;
}

/// The system time of the version line at `version`: the greatest time any stream records at it (SHARD-v2 ix-cut, R36),
/// the one answer every owner's part of a page agrees on, whichever streams hold a batch at the version itself. A feed over
/// some owners asks home's `line` first, since the batch at `version` may lie on a stream it does not read.
async fn line_time(source: &ShardSections, owners: &[OwnerFeed<'_>], line: Option<&dyn LineClock>, version: u64) -> Result<Timestamp> {
    if version == 0 { return Ok(Timestamp::MIN); }
    if let Some(line) = line
        && let Some(time) = line.time_at(version).await?
    {
        return Ok(time);
    }
    let mut time = Timestamp::MIN;
    for owner in owners {
        time = time.max(source.cut_time(owner.head.fold(), rtdb_value::coord::Version(version)).await?);
    }
    Ok(time)
}

/// The touches of a table placed across shards in `(request.after, through]`, `owners` being the streams the feed reads: every
/// stream of the database, or only the owners of the places it selects (SHARD-v2 R58), each complete through `complete` (V5',
/// the version home's Mark vouches for: the page passes no version a stream may still write at or below). `home` is home's
/// head, which holds the restores and the history floor whether or not home is among `owners`; `line` is `Some` for a feed over
/// some owners only, whose window ends may lie on a stream it does not read.
///
/// - One version line: each owner's touches are read in the one window (its ends' times are the line's, not a stream's), kept
///   only where `owns` admits the original owner or the custodian of carried history, and merged by version. A touch two streams
///   both hold (a receiver's adopted tail, a copy home took back after a merge) is emitted once.
/// - Restores, the floor and the window's end are home's (its head carries the global records).
///   Positioned feeds also stop at the owner scans' common receipt frontier.
/// - The placement changes of the window come with the page, so a reader re-routes its places by them.
///
/// The shard layer orders nothing here: the order is each touch's own position.
pub async fn read_adapter_changes_merged(
    home: &CapturedHead, owners: &[OwnerFeed<'_>], line: Option<&dyn LineClock>, storage: &DatabaseFiles,
    request: &AdapterChangesRequest, complete: u64,
    owns: impl Fn(ShardId, &AdapterTouch) -> Result<bool>, placement: &PlacementView, min_floor: u64,
) -> Result<AdapterChanges> {
    read_adapter_change_window(home, owners, line, storage, request, complete, owns, placement, min_floor, None).await
}

/// Projects a single certified owner archive. Cell membership comes from the stored IID or the signed row address before
/// the page strips erased coordinates. A carried owner head can hold other owners' rows.
pub async fn read_adapter_owner_changes(
    home: &CapturedHead, owner: OwnerFeed<'_>, cells: Option<rtdb_value::cell::CellRange>, storage: &DatabaseFiles,
    request: &AdapterChangesRequest, complete: u64, min_floor: u64, line: &dyn LineClock,
) -> Result<AdapterChanges> {
    read_adapter_change_window(home, &[owner], Some(line), storage, request, complete, |_, _| Ok(true),
        home.placement_view(), min_floor, cells).await
}

async fn read_adapter_change_window(
    home: &CapturedHead, owners: &[OwnerFeed<'_>], line: Option<&dyn LineClock>, storage: &DatabaseFiles,
    request: &AdapterChangesRequest, complete: u64,
    owns: impl Fn(ShardId, &AdapterTouch) -> Result<bool>, placement: &PlacementView, min_floor: u64,
    cells: Option<rtdb_value::cell::CellRange>,
) -> Result<AdapterChanges> {
    if owners.is_empty() {
        return Err(Anomaly::from_code(crate::errors::READ_EMPTY, "A feed reads at least one stream"));
    }
    let after = request.after;
    if after > complete {
        return Err(Anomaly::from_code(crate::errors::BASIS_UNRETAINED, "The cursor is past the version every shard is complete through"));
    }
    let mut budget = storage.read_budget()?;
    let source = ShardSections::new(Arc::clone(storage.engine_files()), Arc::clone(budget.0.reservation().budget()));
    let time = |position| line_time(&source, owners, line, position);
    let upper = request.through.unwrap_or(complete).min(complete).min(after.saturating_add(CHANGE_WINDOW));
    let history = FeedHistory::from_head(home);
    let heads = || owners.iter().map(|owner| owner.head).chain([home]);
    let min_floor = heads().filter_map(CapturedHead::raised_floor).map(|floor| floor.position)
        .max().unwrap_or(0).max(min_floor);
    let floor_time = heads().map(CapturedHead::history_floor).max().unwrap_or(Timestamp::MIN);
    if after < min_floor {
        let floor = merged_floor(&time, complete, min_floor, floor_time).await?;
        return expired_floor(&history, floor, &time).await;
    }
    let restore = history.restore(after, upper.max(after));
    let finishes_cap = request.after_event.is_some() && restore.is_some_and(|mark| mark.position == after);
    if let Some(mark) = restore.filter(|_| !finishes_cap) {
        let cap_time = if mark.position == 0 { None } else { Some(line_time(&source, owners, line, mark.position).await?) };
        return Ok(AdapterChanges::Restored { cap: mark.position, at: mark.at, cap_time });
    }
    let after_time = line_time(&source, owners, line, after).await?;
    if after != 0 && after_time < floor_time {
        let floor = merged_floor(&time, complete, min_floor, floor_time).await?;
        return expired_floor(&history, floor, &time).await;
    }
    let through = if finishes_cap { after } else { history.bound(after, upper.max(after))?.through };
    let scan = request.scan_events.map(|requested| {
        scan_routed_addresses(
            owners.iter().map(|owner| (owner.shard, owner.head.fold().meta.index().as_ref())),
            placement, request, Version(through), requested, cells,
        )
    }).transpose()?;
    let index = home.fold().meta.index().as_ref();
    let local = request.scan_events.filter(|_| cells.is_none())
        .and_then(|limit| local_slot_frontier(index, request, through, limit));
    let routed = scan.as_ref().filter(|scan| !scan.exhausted).and_then(|scan| scan.through);
    let frontier = local.into_iter().chain(routed).min();
    let through = frontier.map_or(through, |position| position.at.0);
    let through_time = line_time(&source, owners, line, through).await?;
    let mut touches = Vec::new();
    for owner in owners {
        for touch in collect_touches(owner.head, storage, request, &mut budget, after, after_time, through, through_time, frontier, &time, home.fold(), cells).await? {
            if owns(owner.shard, &touch)? { touches.push(touch); }
        }
    }
    touches.sort_by_key(|touch| (touch.at, touch.event_key));
    let mut unique: Vec<AdapterTouch> = Vec::with_capacity(touches.len());
    for touch in touches {
        if !unique.iter().rev().take_while(|held| held.at == touch.at).any(|held| *held == touch) { unique.push(touch); }
    }
    let markers = match scan {
        Some(scan) if request.ranges.is_empty() => {
            let first = Version(request.after.saturating_add(u64::from(request.after_event.is_none())));
            let mut markers = if first <= Version(through) {
                collect_address_markers(
                    index.row_addresses(first..=Version(through))
                        .filter(|commit| commit.local_slots().is_some()).map(|commit| (ShardId::HOME, commit, index)),
                    request, frontier, &unique, &mut budget, cells,
                )?
            } else {
                Vec::new()
            };
            for event in scan.events {
                let position = event.address.position;
                if frontier.is_some_and(|end| position > end)
                    || event.table != request.table || !admits_reader(&request.scope, &event.access)
                    || unique.binary_search_by_key(&(position.at.0, position.key), |touch| (touch.at, touch.event_key)).is_ok()
                {
                    continue;
                }
                budget.charge((std::mem::size_of::<Marker>() + event.table.schema.len() + event.table.table.len()) as u64)?;
                markers.push(event.marker());
            }
            markers
        }
        Some(_) => Vec::new(),
        None => read_address_markers(
            owners.iter().map(|owner| (owner.shard, owner.head.fold().meta.index().as_ref())),
            request, through, None, &unique, &mut budget, cells,
        )?,
    };
    let mut times = BTreeMap::from([(through, through_time)]);
    for at in unique.iter().map(|touch| touch.at).chain(markers.iter().map(|marker| marker.position.at.0)) {
        if let std::collections::btree_map::Entry::Vacant(entry) = times.entry(at) {
            entry.insert(line_time(&source, owners, line, at).await?);
        }
    }
    let owner_starts = if cells.is_none() {
        rtdb_value::place::places_of_ranges(&request.ranges).map(|names| {
            let iids = home.row_iids(&request.table);
            let places: Vec<_> = names.into_iter().map(|name| iids.place(&EntityId::Binary(name))).collect();
            let read = owners.iter().map(|owner| owner.shard).collect();
            change_window_owner_starts(placement, &places, &read, after)
        }).transpose()?
    } else {
        None
    };
    Ok(AdapterChanges::Touches {
        seen: complete, through, touches: unique, markers, times, memory: Arc::new(budget), placements: placement.changes(after, through),
        owner_evidence: owners.iter().map(|owner| {
            let first = owner_starts.as_ref().map_or(Some(Version(0)), |starts| starts.get(&owner.shard).copied());
            owner.head.owner_read_evidence_from(first).at_placement(placement.first_place())
        }).reduce(crate::read_capture::OwnerReadEvidence::join),
        through_event: frontier.map(|position| position.key),
    })
}

/// A named-place scan can consult streams beyond the delivered window to resolve custody after a handoff.
/// An owner's register is relevant when the window reaches its first tenure, or earlier when it carries a retired giver.
fn change_window_owner_starts(
    placement: &PlacementView, places: &[Place], read: &BTreeSet<ShardId>, after: u64,
) -> Result<BTreeMap<ShardId, Version>> {
    use rtdb_fold_persisted::history::PlacedRange;

    let mut starts = BTreeMap::new();
    for &place in places {
        for owner in placement.owners_between(place, after, after)? {
            starts.insert(owner, Version(after));
        }
    }

    let ranges: Vec<_> = places.iter().copied().filter_map(|place| {
        let Place::At(prefix) = place else { return None };
        let start = u32::from_be_bytes(prefix);
        Some(PlacedRange::Prefixes { start, end: start.checked_add(1) })
    }).collect();
    for change in placement.changes(after, placement.version()) {
        if !change.places.iter().any(|moved| ranges.iter().any(|selected| moved.overlaps(selected))) {
            continue;
        }
        let first = change.from.difference(read).filter_map(|giver| starts.get(giver).copied())
            .min().unwrap_or(Version(change.version));
        let entered = starts.entry(change.to.shard).or_insert(first);
        *entered = (*entered).min(first);
    }
    Ok(starts)
}

fn local_slot_frontier(
    index: &IndexHead, request: &AdapterChangesRequest, through: u64, requested: usize,
) -> Option<EventPosition> {
    let first = request.after.saturating_add(u64::from(request.after_event.is_none()));
    if first > through { return None; }
    let mut positions = index.row_addresses(Version(first)..=Version(through)).flat_map(|commit| {
        let at = commit.version();
        let slots = commit.local_writer_slots().unwrap_or_default();
        let start = request.after_event.filter(|_| at.0 == request.after)
            .map_or(0, |key| slots.partition_point(|slot| slot.writer_receipt < key));
        slots[start..].iter().map(move |slot| EventPosition { at, key: slot.writer_receipt })
    });
    let last = positions.nth(requested.max(1))?;
    positions.next().map(|_| last)
}

fn scan_routed_addresses<'a>(
    heads: impl IntoIterator<Item = (ShardId, &'a IndexHead)>, placement: &PlacementView,
    request: &AdapterChangesRequest, through: Version, requested: usize,
    cells: Option<rtdb_value::cell::CellRange>,
) -> Result<MergedPage> {
    let first = Version(request.after.saturating_add(u64::from(request.after_event.is_none())));
    if first > through {
        return Ok(MergedPage { events: Vec::new(), through: None, exhausted: true });
    }
    // The inclusive resume receipt may already have reached an interest. Keep room for the next receipt.
    let examined = requested.saturating_add(1).max(2);
    let limits = PageLimits { events: examined, bytes: u64::MAX, examined };
    let pages = heads.into_iter().map(|(shard, head)| {
        let events = head.row_addresses(first..=through).flat_map(|commit| {
            let at = commit.version();
            let after = request.after_event.filter(|_| at.0 == request.after);
            commit.positioned_writer_rows_from(after).into_iter().flatten()
                .filter(move |(row, _)| cells.is_none_or(|cells| cells.contains(row.cell)))
                .map(move |(row, key)| {
                ScanEvent {
                    address: EventAddress { position: EventPosition { at, key }, cell: row.cell },
                    table: row.table.clone(),
                    access: Access { governed: row.governed },
                    bytes: (row.table.schema.len() + row.table.table.len() + 32) as u64,
                }
            })
        });
        // The page bounds the events' commits. A later adoption can supply the receipts for those commits.
        let custody = through.max(Version(placement.version()));
        placement.scan_historical_change_owner(shard, custody, events, None, limits, &ReaderScope::Unrestricted)
    }).collect::<Result<Vec<_>>>()?;
    let common = pages.iter().filter(|page| !page.exhausted).filter_map(|page| page.through).min();
    let mut merged = merge_change_pages(pages, limits);
    if !merged.exhausted && merged.events.len() < limits.events {
        merged.through = common.or(merged.through);
    }
    Ok(merged)
}

fn read_address_markers<'a>(
    heads: impl IntoIterator<Item = (ShardId, &'a IndexHead)>, request: &AdapterChangesRequest,
    through: u64, frontier: Option<EventPosition>, touches: &[AdapterTouch], budget: &mut ReadBudget,
    cells: Option<rtdb_value::cell::CellRange>,
) -> Result<Vec<Marker>> {
    // A routing cell cannot prove membership in a requested row-key range.
    let first = request.after.saturating_add(u64::from(request.after_event.is_none()));
    if !request.ranges.is_empty() || first > through {
        return Ok(Vec::new());
    }
    let commits = heads.into_iter().flat_map(|(shard, head)| {
        head.row_addresses(Version(first)..=Version(through)).map(move |commit| (shard, commit, head))
    });
    collect_address_markers(commits, request, frontier, touches, budget, cells)
}

fn collect_address_markers<'a>(
    commits: impl IntoIterator<Item = (ShardId, &'a RowAddresses, &'a IndexHead)>, request: &AdapterChangesRequest,
    frontier: Option<EventPosition>, touches: &[AdapterTouch], budget: &mut ReadBudget,
    cells: Option<rtdb_value::cell::CellRange>,
) -> Result<Vec<Marker>> {
    let mut markers = BTreeMap::new();
    for (shard, commit, head) in commits {
        let at = commit.version();
        if let Some(slots) = commit.local_writer_slots() {
            if cells.is_none() && shard == ShardId::HOME && admits_local_marker(head, commit, request) {
                let start = request.after_event.filter(|_| at.0 == request.after)
                    .map_or(0, |key| slots.partition_point(|slot| slot.writer_receipt < key));
                for slot in &slots[start..] {
                    let position = EventPosition { at, key: slot.writer_receipt };
                    if frontier.is_some_and(|end| position > end) { break; }
                    if slot.table != request.table || !request.retains_event(at.0, slot.writer_receipt)
                        || touches.binary_search_by_key(&(at.0, slot.writer_receipt), |touch| (touch.at, touch.event_key)).is_ok()
                    {
                        continue;
                    }
                    if let std::collections::btree_map::Entry::Vacant(entry) = markers.entry(position) {
                        budget.charge((std::mem::size_of::<Marker>() + slot.table.schema.len() + slot.table.table.len()) as u64)?;
                        entry.insert(Marker { position, table: slot.table.clone() });
                    }
                }
            }
            continue;
        }
        let after = request.after_event.filter(|_| at.0 == request.after);
        let Some(rows) = commit.positioned_writer_rows_from(after) else { continue; };
        for (row, key) in rows {
            let position = EventPosition { at, key };
            if frontier.is_some_and(|end| position > end) { break; }
            if row.table != request.table || row.owner != shard.0 || !request.retains_event(at.0, key)
                || cells.is_some_and(|cells| !cells.contains(row.cell))
                || !admits_reader(&request.scope, &Access { governed: row.governed })
                || touches.binary_search_by_key(&(at.0, key), |touch| (touch.at, touch.event_key)).is_ok()
            {
                continue;
            }
            if let std::collections::btree_map::Entry::Vacant(slot) = markers.entry(position) {
                budget.charge((std::mem::size_of::<Marker>() + row.table.schema.len() + row.table.table.len()) as u64)?;
                slot.insert(Marker { position, table: row.table.clone() });
            }
        }
    }
    Ok(markers.into_values().collect())
}

fn admits_local_marker(head: &IndexHead, commit: &RowAddresses, request: &AdapterChangesRequest) -> bool {
    let basis = Basis::new(commit.database(), commit.version().0);
    head.definition(&request.table, basis).is_some_and(|definition| {
        !definition.dropped && admits_reader(&request.scope, &Access { governed: definition.visibility.is_some() })
    })
}

/// The touches of the request's ranges that `head` holds in `(after, through]`, ascending by position: one stream's
/// share of a feed page, the window (`after_time`, `through_time` being the system time of the line at its ends) fixed by
/// the caller.
async fn collect_touches<Fut: Future<Output = Result<Timestamp>> + Send>(
    head: &CapturedHead, storage: &DatabaseFiles, request: &AdapterChangesRequest, budget: &mut ReadBudget,
    after: u64, after_time: Timestamp, through: u64, through_time: Timestamp, frontier: Option<EventPosition>,
    time_at: &(impl Fn(u64) -> Fut + Sync), order: &rtdb_fold_persisted::HeadState,
    cells: Option<rtdb_value::cell::CellRange>,
) -> Result<Vec<AdapterTouch>> {
    let AdapterChangesRequest { table, ranges, scope, .. } = request;
    let includes = |position| (after < position || (request.after_event.is_some() && after == position)) && position <= through;
    let includes_time = |time| (after_time < time || (request.after_event.is_some() && after_time == time)) && time <= through_time;
    let within_frontier = |at, key| frontier.is_none_or(|end| (EventPosition { at: Version(at), key }) <= end);
    let current = head.cut();
    let from = rtdb_value::coord::TimedCut { basis: Basis::new(current.basis.database_id(), after), system_time: after_time };
    head.check_erasure_pending(from, &[table.clone()]).await?;
    let whole = [(Vec::new(), None)];
    let ranges = if ranges.is_empty() { &whole[..] } else { ranges };
    let set = storage.range_histories(head, current, table, ranges, budget).await?;
    let ranges = ranges.iter().map(|(lo, hi)| {
        Ok((lo, hi, set.range(table, lo, hi.as_deref().unwrap_or_default())?))
    }).collect::<Result<Vec<_>>>()?;
    let named = ranges.iter().flat_map(|(_, _, held)| held.iter())
        .filter_map(|(_, events)| events.first().map(|event| event.iid)).collect::<BTreeSet<_>>();
    let mut positions = BTreeMap::<Timestamp, u64>::new();
    let mut erase_times = BTreeMap::new();
    let mut touches = Vec::new();
    let mut seen_keys = BTreeSet::new();
    let erasures = RangeErasures::new(head, &order.meta, table);
    let row_iids = head.row_iids(table);
    let placed_history = (order.meta.placed() && !row_iids.class().is_home()).then_some(order);
    let withheld = false;
    for (lo, hi, held) in ranges {
        let mut latest_erasures = BTreeMap::<&[u8], Option<u64>>::new();
        for (key, events) in held {
            if cells.is_some_and(|cells| events.first().is_none_or(|event| !cells.contains(rtdb_value::cell::Cell::At(event.iid.cell())))) {
                continue;
            }
            if !seen_keys.insert(key.clone()) { continue; }
            let latest = project_row_touches(
                head, storage, request, budget, key, events, &erasures, &mut positions, &mut erase_times,
                through, &includes, &includes_time, &within_frontier, time_at, &mut touches, placed_history,
            ).await?;
            if !events.is_empty() { latest_erasures.insert(key.as_slice(), latest); }
        }
        // A ledger erase with no readable key can affect this range only if its IID can belong to it.
        // Erase within the requested bounds and put the range's surviving rows again in the same batch.
        let possible_iids = possible_erasure_iids(&row_iids, lo, hi.as_deref());
        let point = possible_iids.start() == possible_iids.end();
        let needs_range_erase = |iid: &Iid| possible_iids.contains(iid) && !named.contains(iid)
            && cells.is_none_or(|cells| cells.contains(rtdb_value::cell::Cell::At(iid.cell())));
        let range_erases: BTreeSet<_> = erasures.boundaries()
            .filter_map(|(iid, at)| (needs_range_erase(&iid) && includes(at)).then_some(at))
            .collect();
        if cells.is_some_and(|cells| !cells.contains(rtdb_value::cell::Cell::At(possible_iids.start().cell()))
            || !cells.contains(rtdb_value::cell::Cell::At(possible_iids.end().cell()))) && !range_erases.is_empty()
        {
            return Err(Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "An erased range has no retained key within the certified owner scope"));
        }
        for at in range_erases {
            let t_e = erase_time(&mut erase_times, time_at, at).await?;
            let position = Some(at);
            let latest_erasure = Some(at).filter(|position| *position <= through);
            let range_end = hi.as_deref().unwrap_or_default();
            let visible = match (scope, split_key(lo)) {
                (ReaderScope::Scoped { .. }, Some((place, _))) => {
                    place_key_range(place).is_some_and(|(_, place_end)| {
                        place_end.as_deref().is_none_or(|end| hi.as_deref().is_some_and(|hi| hi <= end))
                    }) && readable_address(head, table, lo, t_e, position, scope)
                }
                (ReaderScope::Scoped { .. }, None) => false,
                (_, _) => scope.for_table(visibility_at_change(head, table, t_e, position).is_some()) == RowAccess::All,
            };
            let receipt = change_event_key(table, ChangeEventOrder::RangeErase, &[lo, range_end]);
            if request.retains_event(at, receipt) && within_frontier(at, receipt) {
                touches.push(AdapterTouch {
                    at, event_key: receipt, key: lo.clone(),
                    change: AdapterChange::Erase { end: hi.clone() }, before: Vec::new(), visible, withheld, latest_erasure,
                });
            }
            if point || !visible { continue; }
            for (key, events) in held {
                let Some(event) = events.iter().find(|event| event_at_or_before(event, t_e, position)) else { continue };
                if cells.is_some_and(|cells| !cells.contains(rtdb_value::cell::Cell::At(event.iid.cell())))
                    || erasures.hides(event) { continue; }
                let receipt = change_event_key(table, ChangeEventOrder::RangeImage, &[lo, range_end, &event.iid.0]);
                if !request.retains_event(at, receipt) || !within_frontier(at, receipt) { continue; }
                let StoredOperation::Put(cells) = &event.operation else { continue };
                let change = AdapterChange::Put { cells: cells.clone(), valid: event.valid_time };
                touches.push(AdapterTouch {
                    at, event_key: receipt,
                    key: key.clone(), change, before: Vec::new(),
                    visible: readable_at(head, table, event, t_e, position, scope),
                    withheld, latest_erasure: latest_erasures.get(key.as_slice()).copied().flatten(),
                });
            }
        }
    }
    touches.sort_by_key(|touch| (touch.at, touch.event_key));
    Ok(touches)
}

/// Apply the same erasure, authorization, valid-time and before-image rules to one stored row history.
async fn project_row_touches<Fut: Future<Output = Result<Timestamp>> + Send>(
    head: &CapturedHead, storage: &DatabaseFiles, request: &AdapterChangesRequest, budget: &mut ReadBudget,
    key: &[u8], events: &[StoredEvent], erasures: &RangeErasures<'_>, positions: &mut BTreeMap<Timestamp, u64>,
    erase_times: &mut BTreeMap<u64, Timestamp>, through: u64, includes: &(impl Fn(u64) -> bool + Sync),
    includes_time: &(impl Fn(Timestamp) -> bool + Sync), within_frontier: &(impl Fn(u64, [u8; 32]) -> bool + Sync),
    time_at: &(impl Fn(u64) -> Fut + Sync), touches: &mut Vec<AdapterTouch>,
    placed_history: Option<&rtdb_fold_persisted::HeadState>,
) -> Result<Option<u64>> {
    let (table, scope) = (&request.table, &request.scope);
    let withheld = false;
    let Some(newest) = events.first() else { return Ok(None); };
    let erase_end = || Some([key, &[0u8][..]].concat());
    // The latest erase of the key at or below the head: its own erase events and the lineage's erase ledgers.
    let mut latest = None;
    for event in events.iter().filter(|event| matches!(event.operation, StoredOperation::Erase)) {
        let at = match recorded_position(event) {
            Some(at) => at,
            None => position_at(head, storage, positions, event.system_from).await?,
        };
        latest = latest.max(Some(at).filter(|at| *at <= through));
    }
    let mut boundaries = BTreeMap::<u64, bool>::new();
    for (at, repair) in erasures.boundaries_of(newest.iid) {
        if at > through { continue; }
        latest = latest.max(Some(at));
        if includes(at) {
            boundaries.entry(at).and_modify(|held| *held |= repair).or_insert(repair);
        }
    }
    let latest_erasure = latest;
    // Newest first: an erase hides every put at or below it, and a scoped delete is delivered only after a put
    // the scope could read.
    let mut erased_from = SeenRangeErase::default();
    let mut changes = Vec::new();
    for (index, event) in events.iter().enumerate() {
        if let StoredOperation::Erase = event.operation {
            erased_from.observe(event);
        }
        let recorded = recorded_position(event);
        let in_window = match recorded {
            Some(position) => includes(position),
            None => includes_time(event.system_from),
        };
        if !in_window { continue; }
        let hidden = matches!(&event.operation, StoredOperation::Put(_) | StoredOperation::Delete)
            && (erasures.hides(event) || erased_from.covers(event));
        let stamped = match &event.operation {
            StoredOperation::Put(cells) if !hidden => written(cells),
            _ => None,
        };
        let at = match stamped.or(recorded) {
            Some(at) => at,
            None => position_at(head, storage, positions, event.system_from).await?,
        };
        let receipt = writer_change_key(table, event.header());
        if !request.retains_event(at, receipt) { continue; }
        if !within_frontier(at, receipt) { continue; }
        let disclose_redaction = redaction_disclosed(scope.for_table(visibility_at_change(head, table, event.system_from, Some(at)).is_some()));
        let change = match &event.operation {
            StoredOperation::Put(_) if hidden && disclose_redaction => AdapterChange::ErasedImage,
            StoredOperation::Delete if hidden && disclose_redaction => AdapterChange::ErasedDelete,
            StoredOperation::Redacted if disclose_redaction => AdapterChange::ErasedImage,
            StoredOperation::Put(cells) if !hidden => AdapterChange::Put { cells: cells.clone(), valid: event.valid_time },
            StoredOperation::Put(_) | StoredOperation::Delete | StoredOperation::Redacted => AdapterChange::Delete,
            StoredOperation::Erase => AdapterChange::Erase { end: erase_end() },
        };
        changes.push((index, event, at, receipt, disclose_redaction, change));
    }
    for (at, repair) in boundaries {
        if !repair && events.iter().any(|event| {
            matches!(event.operation, StoredOperation::Erase) && recorded_position(event) == Some(at)
        }) {
            continue;
        }
        let time = erase_time(erase_times, time_at, at).await?;
        let position = Some(at);
        let visible = (repair && readable_address(head, table, key, time, position, scope))
            || readable_before(head, table, events, time, position, scope);
        let erase_receipt = change_event_key(table, ChangeEventOrder::Ledger, &[&newest.iid.0]);
        if request.retains_event(at, erase_receipt) && within_frontier(at, erase_receipt) {
            touches.push(AdapterTouch {
                at, event_key: erase_receipt, key: key.to_vec(),
                change: AdapterChange::Erase { end: erase_end() }, visible,
                before: Vec::new(), withheld, latest_erasure,
            });
        }
        let image_receipt = change_event_key(table, ChangeEventOrder::ExactImage, &[&newest.iid.0]);
        let at_cut = |event: &StoredEvent| event_at_or_before(event, time, position);
        if repair && request.retains_event(at, image_receipt)
            && within_frontier(at, image_receipt) && visible
            && let Some(survivor) = erasures.visible_at(events, time, at_cut)
            && readable_at(head, table, survivor, time, position, scope)
            && let StoredOperation::Put(cells) = &survivor.operation
        {
            budget.charge(Value::document_retained_bytes(cells)? as u64)?;
            touches.push(AdapterTouch {
                at, event_key: image_receipt, key: key.to_vec(),
                change: AdapterChange::Put { cells: cells.clone(), valid: survivor.valid_time },
                before: Vec::new(), visible: true, withheld, latest_erasure,
            });
        }
    }
    for (index, event, at, receipt, disclose_redaction, mut change) in changes.into_iter().rev() {
        let admits_marker = || {
            let basis = Basis::new(head.cut().basis.database_id(), at);
            let governed = rtdb_value::labels::Visibility::builtin(table).is_some()
                || head.fold().meta.definition(table, basis).is_some_and(|definition| definition.visibility.is_some());
            admits_reader(scope, &Access { governed })
        };
        let mut visible = match &change {
            AdapterChange::Put { .. } => readable(head, table, event, scope),
            AdapterChange::ErasedImage | AdapterChange::ErasedDelete => admits_marker(),
            AdapterChange::Delete => readable_address(head, table, key, event.system_from, recorded_position(event), scope),
            AdapterChange::Erase { .. } => {
                readable_before(head, table, events, event.system_from, recorded_position(event), scope)
            }
        };
        let mut before = Vec::new();
        if matches!(change, AdapterChange::Put { .. } | AdapterChange::Delete) {
            let deleting = matches!(change, AdapterChange::Delete);
            let edits = events[index + 1..].iter().map(|previous| {
                let image = match &previous.operation {
                    StoredOperation::Redacted => disclose_redaction.then_some(PriorImage::Masked),
                    StoredOperation::Put(_) | StoredOperation::Delete
                        if erasures.hides(previous) || erased_from.covers(previous) =>
                            disclose_redaction.then_some(PriorImage::Masked),
                    StoredOperation::Put(cells) => {
                        let admits = match placed_history.filter(|_| deleting) {
                            Some(home) => readable_carried_predecessor(
                                home, head, table, event.iid, EventPosition { at: Version(at), key: receipt }, previous, cells, scope,
                            ),
                            None => Ok(readable(head, table, previous, scope)),
                        };
                        Some(PriorImage::Readable(admits.map(|admits| admits.then_some(cells))))
                    }
                    _ => None,
                };
                (valid_slice(previous.valid_time), image)
            });
            if let Some(images) = change_before_images(edits, valid_slice(event.valid_time), deleting) {
                for (valid, image) in images {
                    let Some(cells) = image? else { continue; };
                    budget.charge(Value::document_retained_bytes(cells)? as u64)?;
                    before.push((Interval::from_micros(valid.from, valid.to.unwrap_or(i64::MAX))?, cells.clone()));
                }
                visible |= deleting && !before.is_empty();
            } else {
                change = AdapterChange::ErasedDelete;
                visible = admits_marker();
            }
        }
        touches.push(AdapterTouch { at, event_key: receipt, key: key.to_vec(), change, before, visible, withheld, latest_erasure });
    }
    Ok(latest_erasure)
}

fn redaction_disclosed(access: RowAccess<'_>) -> bool {
    use rtdb_value::time::EventOp;
    rtdb_fold_persisted::snapshot::project_read_op(EventOp::Redacted, access) == EventOp::Redacted
}

/// R18 uses the global definition at the predecessor's recorded version.
/// The current R52 mask has already classified the candidate slice at this delete's receipt.
fn readable_carried_predecessor(
    home: &rtdb_fold_persisted::HeadState, head: &CapturedHead, table: &TableRef, iid: Iid,
    delete: EventPosition, previous: &StoredEvent, cells: &StructFields<Value>, scope: &ReaderScope,
) -> Result<bool> {
    let Some(at) = recorded_position(previous).map(Version) else { return Ok(false); };
    if previous.iid != iid || at > delete.at {
        return Err(Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "A delete's predecessor has an inconsistent row or version"));
    }
    authenticate_carried_predecessor(home, head.fold().meta.index(), table, rtdb_value::cell::Cell::At(iid.cell()), delete,
        EventPosition { at, key: writer_change_key(table, previous.header()) })?;
    let visibility = match rtdb_value::labels::Visibility::builtin(table) {
        Some(visibility) => Some(visibility),
        None => match home.meta.definition_at_version(table, at).filter(|definition| !definition.dropped) {
            Some(definition) => definition.visibility.as_ref(),
            None => return Ok(false),
        },
    };
    Ok(readable_cells(cells, scope, visibility))
}

/// A point names one IID, and a range contained in a key-placed table's place is confined to that place's IID prefix.
/// Without either bound, the ledger IID alone cannot rule any key out of the range.
fn possible_erasure_iids(row_iids: &RowIids, lo: &[u8], hi: Option<&[u8]>) -> RangeInclusive<Iid> {
    let place = split_key(lo).map(|(place, _)| place);
    if hi.is_some_and(|hi| hi.strip_suffix(&[0]) == Some(lo)) {
        let locality = place.map(|place| EntityId::Binary(place.to_vec()));
        if let Some(iid) = row_iids.of(&EntityId::Binary(lo.to_vec()), locality.as_ref()) {
            return iid..=iid;
        }
    }
    if row_iids.class().placed_by_key_place()
        && let Some(place) = place
        && let Some((_, end)) = place_key_range(place)
        && end.as_deref().is_none_or(|end| hi.is_some_and(|hi| hi <= end))
        && let Place::At(prefix) = row_iids.place(&EntityId::Binary(place.to_vec()))
    {
        return Iid::placed(prefix, &Iid::MIN.0)..=Iid::placed(prefix, &Iid::MAX.0);
    }
    Iid::MIN..=Iid::MAX
}

enum ChangeWindow {
    Stopped(AdapterChanges),
    Open { after_time: Timestamp, through: u64, through_time: Timestamp },
}

/// Find the first retained version on the common line, including the first at an age floor's timestamp.
async fn merged_floor<Fut: Future<Output = Result<Timestamp>> + Send>(
    time: &(impl Fn(u64) -> Fut + Sync), complete: u64, min_floor: u64, floor_time: Timestamp,
) -> Result<u64> {
    let (mut low, mut high) = (min_floor, complete);
    while low < high {
        let middle = low + (high - low) / 2;
        if time(middle).await? >= floor_time {
            high = middle;
        } else {
            low = middle + 1;
        }
    }
    Ok(low)
}

async fn change_window(
    head: &CapturedHead, storage: &DatabaseFiles, after: u64, include_after: bool, through: Option<u64>, min_floor: u64,
    line: Option<(&dyn LineClock, rtdb_value::coord::TimedCut)>,
) -> Result<ChangeWindow> {
    let current = line.map_or_else(|| head.cut(), |(_, cut)| cut);
    let seen = current.basis.position();
    let upper = through.unwrap_or(seen).min(seen).min(after.saturating_add(CHANGE_WINDOW));
    let time = |position: u64| async move {
        if position != 0 && position != seen
            && let Some((line, _)) = line
            && let Some(time) = line.time_at(position).await?
        {
            return Ok(time);
        }
        batch_time_at(head, storage, current, position).await
    };
    let history = FeedHistory::from_head(head);
    let raised = head.raised_floor();
    let min_floor = min_floor.max(raised.map_or(0, |floor| floor.position));
    let floor_time = head.history_floor();
    let floor = || async move {
        if floor_time == Timestamp::MIN || raised.is_some_and(|floor| floor.time >= floor_time) {
            return Ok::<_, Anomaly>(min_floor);
        }
        Ok(storage.batch_written_at(head, floor_time).await?.max(min_floor))
    };
    if after < min_floor {
        return expired_floor(&history, floor().await?, &time).await.map(ChangeWindow::Stopped);
    }
    let restore = history.restore(after, upper.max(after));
    let finishes_cap = include_after && restore.is_some_and(|mark| mark.position == after);
    if let Some(mark) = restore.filter(|_| !finishes_cap) {
        let cap_time = if mark.position == 0 { None } else { Some(time(mark.position).await?) };
        return Ok(ChangeWindow::Stopped(AdapterChanges::Restored { cap: mark.position, at: mark.at, cap_time }));
    }
    if after > seen {
        return Err(Anomaly::from_code(crate::errors::BASIS_UNRETAINED, "The cursor is past the applied head"));
    }
    let after_time = match time(after).await {
        Ok(after_time) if after == 0 || after_time >= floor_time => after_time,
        Ok(_) => {
            return expired_floor(&history, floor().await?, &time).await.map(ChangeWindow::Stopped);
        }
        Err(error) if is_unretained_position(&error) => {
            return expired_floor(&history, floor().await?, &time).await.map(ChangeWindow::Stopped);
        }
        Err(error) => return Err(error),
    };
    let through = if finishes_cap { after } else { history.bound(after, upper.max(after))?.through };
    Ok(ChangeWindow::Open { after_time, through, through_time: time(through).await? })

}

/// The ordinary feed cursor, restore and floor rules, with no row data.
pub(crate) async fn read_adapter_progress(
    head: &CapturedHead, storage: &DatabaseFiles, after: u64, include_after: bool, through: Option<u64>, min_floor: u64,
    line: Option<(&dyn LineClock, rtdb_value::coord::TimedCut)>,
) -> Result<AdapterChanges> {
    match change_window(head, storage, after, include_after, through, min_floor, line).await? {
        ChangeWindow::Stopped(stopped) => Ok(stopped),
        ChangeWindow::Open { through, through_time, .. } => Ok(AdapterChanges::Touches {
            seen: line.map_or_else(|| head.cut().basis.position(), |(_, cut)| cut.basis.position()),
            owner_evidence: line.is_none().then(|| head.owner_read_evidence()),
            through,
            through_event: None,
            touches: Vec::new(),
            markers: Vec::new(),
            times: BTreeMap::from([(through, through_time)]),
            memory: Arc::new(storage.read_budget()?),
            placements: Vec::new(),
        }),
    }
}

fn valid_slice(interval: Interval) -> ValidTime {
    ValidTime { from: interval.lower().0, to: (interval.upper() != Timestamp::MAX).then_some(interval.upper().0) }
}

fn visibility_at_change<'a>(head: &'a CapturedHead, table: &TableRef, time: Timestamp, position: Option<u64>) -> Option<&'a rtdb_value::labels::Visibility> {
    match position {
        Some(position) => crate::visibility::visibility_at_cut(head, table, Basis::new(head.cut().basis.database_id(), position)),
        None => crate::visibility::visibility_at(head, table, time),
    }
}

fn readable_address(head: &CapturedHead, table: &TableRef, key: &[u8], time: Timestamp, position: Option<u64>, scope: &ReaderScope) -> bool {
    let visibility = visibility_at_change(head, table, time, position);
    match (scope, scope.for_table(visibility.is_some())) {
        (ReaderScope::Scoped { .. }, access) => {
            visibility.is_some_and(|visibility| visibility.column == "_place")
                && rtdb_value::place::split_key(key).is_some_and(|(place, _)| access.admits(Some(place)))
        }
        (_, access) => access == RowAccess::All,
    }
}

fn readable(head: &CapturedHead, table: &TableRef, event: &StoredEvent, scope: &ReaderScope) -> bool {
    readable_at(head, table, event, event.system_from, recorded_position(event), scope)
}

fn readable_at(head: &CapturedHead, table: &TableRef, event: &StoredEvent, time: Timestamp, position: Option<u64>, scope: &ReaderScope) -> bool {
    let StoredOperation::Put(cells) = &event.operation else { return false };
    readable_cells(cells, scope, visibility_at_change(head, table, time, position))
}

use crate::visibility::readable_cells;

/// A restricted feed sees a deletion only if it could read an earlier put of the key.
fn readable_before(head: &CapturedHead, table: &TableRef, events: &[StoredEvent], time: Timestamp, position: Option<u64>, scope: &ReaderScope) -> bool {
    let access = scope.for_table(visibility_at_change(head, table, time, position).is_some());
    let is_earlier = |event: &&StoredEvent| match (recorded_position(event), position) {
        (Some(written), Some(boundary)) => written < boundary,
        _ => event.system_from < time,
    };
    match access {
        RowAccess::Hidden => false,
        RowAccess::All if !matches!(scope, ReaderScope::Scoped { .. }) => true,
        RowAccess::All | RowAccess::Labels(_) => events.iter().filter(is_earlier)
            .any(|event| readable(head, table, event, scope)),
    }
}

fn written(cells: &rtdb_value::ordered::StructFields<Value>) -> Option<u64> {
    super::adapter_read::written(cells).map(Basis::position)
}

/// The position of the batch that wrote `event`, where it records one. Versions that tie a system time (SHARD-v2 V11)
/// are told apart by it alone, so a window over positions never drops or repeats a version at a tie.
fn recorded_position(event: &StoredEvent) -> Option<u64> {
    rtdb_format::event::written_basis(event).map(Basis::position)
        .or_else(|| event.position.and_then(|position| u64::try_from(position.transaction.0).ok()))
}

fn event_at_or_before(event: &StoredEvent, time: Timestamp, position: Option<u64>) -> bool {
    match (recorded_position(event), position) {
        (Some(written), Some(boundary)) => written <= boundary,
        _ => event.system_from <= time,
    }
}

async fn batch_time_at(
    head: &CapturedHead, storage: &DatabaseFiles, current: rtdb_value::coord::TimedCut, position: u64,
) -> Result<Timestamp> {
    match position {
        0 => Ok(Timestamp::MIN),
        position if position == current.basis.position() => Ok(current.system_time),
        position => storage.batch_time(head, position).await,
    }
}

fn is_unretained_position(error: &Anomaly) -> bool {
    matches!(error.kind,
        rtdb_value::error::Kind::NotFound(_)
            | rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::UnknownBasis)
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

async fn expired_floor<Fut: Future<Output = Result<Timestamp>> + Send>(
    history: &FeedHistory<'_>, floor: u64, time: &(impl Fn(u64) -> Fut + Sync),
) -> Result<AdapterChanges> {
    let last_restore = match history.coverage(floor) {
        None => None,
        Some(mark) => Some(ExpiredRestore {
            cap: mark.position,
            at: mark.at,
            cap_time: if mark.position == 0 {
                None
            } else {
                optional_batch_time(time, mark.position).await?
            },
        }),
    };
    let floor_time = optional_batch_time(time, floor).await?;
    Ok(AdapterChanges::Expired { floor, floor_time, last_restore })
}

/// Reads the receiving line's time for the positioned cut once per page.
async fn erase_time<Fut: Future<Output = Result<Timestamp>> + Send>(
    times: &mut BTreeMap<u64, Timestamp>, time_at: &(impl Fn(u64) -> Fut + Sync), at: u64,
) -> Result<Timestamp> {
    match times.entry(at) {
        std::collections::btree_map::Entry::Occupied(held) => Ok(*held.get()),
        std::collections::btree_map::Entry::Vacant(slot) => Ok(*slot.insert(time_at(at).await?)),
    }
}

/// The position of the batch whose system time is `time`, bisected once per distinct time.
async fn position_at(
    head: &CapturedHead, storage: &DatabaseFiles, positions: &mut BTreeMap<Timestamp, u64>, time: Timestamp,
) -> Result<u64> {
    if let Some(position) = positions.get(&time) { return Ok(*position); }
    let position = storage.batch_written_at(head, time).await?;
    positions.insert(time, position);
    Ok(position)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_keys::lineage::LineageKeys;
    use rtdb_value::{id::{KEY_PLACE_COLUMN, PlacementClass}, place::row_key};

    #[tokio::test]
    async fn a_keyed_owner_projects_only_routed_receipts_with_ordinary_before_images() {
        use rtdb_budget::memory::MemoryBudget;
        use rtdb_fold_persisted::{PartitionState, live::TransactionBuffer};
        use rtdb_value::position::{TransactionKey, TxId};

        let database = [1; 16];
        let base = CapturedHead::empty_in_memory(database);
        let rows = PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys()).unwrap();
        let memory = MemoryBudget::new(1 << 20);
        let table = TableRef::new("app", "jobs");
        let route = |version, id: u8, delete: Option<Iid>| {
            let key = TransactionKey { tx_id: TxId(version), system_time: Timestamp(version * 10) };
            let mut batch = TransactionBuffer::new(rows.snapshot(), key, Arc::clone(&memory)).unwrap();
            let mut put = |id| batch.put_byte_key(table.clone(), StructFields::from([
                ("_id".into(), Value::Binary(row_key(b"queue", &[id]))),
                ("value".into(), Value::I64(version)),
            ]), Interval::ALL).unwrap();
            put(b'z');
            if let Some(iid) = delete {
                batch.delete_iid(&table, iid, Interval::ALL).unwrap();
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
        let first = route(1, b'a', None);
        let second = route(2, b'a', None);
        let deleted = route(3, b'a', Some(second.iid));
        assert_eq!(first.iid, second.iid);
        let position = deleted.position;
        let through = rtdb_value::coord::TimedCut { basis: Basis::new(database, 3), system_time: Timestamp(30) };
        let head = CapturedHead::from(base.state().clone().with_snapshot(rows.snapshot())
            .with_meta(Arc::new(base.state().meta.advance(through).unwrap())));
        let storage = DatabaseFiles::from(Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(
            1 << 20, rtdb_effects::system::monotonic(),
        )));
        let request = AdapterChangesRequest {
            table, ranges: Vec::new(), after: 0, after_event: None, scan_events: Some(2), through: Some(3), scope: ReaderScope::Unrestricted,
        };
        let mut budget = storage.read_budget().unwrap();
        let (touches, markers) = read_keyed_owner_touches(&head, &storage, &request, &mut budget,
            KeyedOwnerWindow { after_time: Timestamp::MIN, through, frontier: Some(position) }, [second, deleted],
            &|at| async move { Ok(Timestamp(at as i64 * 10)) }, &head.fold().meta,
        ).await.unwrap();
        assert!(markers.is_empty());
        let [touch, deletion] = touches.as_slice() else { panic!("the two routed receipts") };
        assert_eq!(touch.key, row_key(b"queue", b"a"));
        assert_eq!(touch.before[0].1.get("value"), Some(&Value::I64(1)));
        assert!(matches!(&touch.change, AdapterChange::Put { cells, .. } if cells.get("value") == Some(&Value::I64(2))));
        assert_eq!((deletion.at, deletion.event_key), (position.at.0, position.key));
        assert_eq!(deletion.key, touch.key);
        assert_eq!(deletion.change, AdapterChange::Delete);
        assert_eq!(deletion.before.len(), 1);
        assert_eq!(deletion.before[0].1.get("value"), Some(&Value::I64(2)));
    }

    #[tokio::test]
    async fn a_delete_never_replaces_a_masked_predecessor_with_an_earlier_row() {
        use rtdb_value::{labels::LabelScope, position::TxId, time::EventPosition as RowPosition};

        let head = CapturedHead::empty_in_memory([1; 16]);
        let table = TableRef::new("sys", "held");
        let storage = DatabaseFiles::from(Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(
            1 << 20, rtdb_effects::system::monotonic(),
        )));
        let row = |version, operation| StoredEvent {
            position: Some(RowPosition { transaction: TxId(version), ordinal: 1 }),
            origin: None, commit_position: 0, entity_key: None, iid: Iid([1; 16]),
            system_from: Timestamp(50), valid_time: Interval::ALL, recency: None, operation,
        };
        let put = |label| StoredOperation::Put(StructFields::from([("hold".into(), Value::Binary(vec![label]))]));
        let delete = row(3, StoredOperation::Delete);
        let receipt = writer_change_key(&table, delete.header());
        let key = row_key(b"queue", b"job");
        let scoped = ReaderScope::scoped(LabelScope { read: BTreeSet::from([vec![7]]), ..LabelScope::default() });
        for (latest, scope, expected) in [
            (put(7), scoped.clone(), (AdapterChange::Delete, true, Some(7))),
            (put(8), scoped.clone(), (AdapterChange::Delete, false, None)),
            (StoredOperation::Redacted, scoped.clone(), (AdapterChange::Delete, false, None)),
            (StoredOperation::Redacted, ReaderScope::Unrestricted, (AdapterChange::ErasedDelete, true, None)),
        ] {
            let request = AdapterChangesRequest {
                table: table.clone(), ranges: Vec::new(), after: 1, after_event: None,
                scan_events: None, through: Some(3), scope,
            };
            let erasures = RangeErasures::new(&head, &head.fold().meta, &table);
            let mut touches = Vec::new();
            project_row_touches(&head, &storage, &request, &mut storage.read_budget().unwrap(), &key,
                &[delete.clone(), row(2, latest.clone()), row(1, put(7))], &erasures, &mut BTreeMap::new(), &mut BTreeMap::new(),
                3, &|at| at == 3 || matches!(latest, StoredOperation::Redacted) && at == 2, &|_| false, &|_, _| true,
                &|_| async { Ok(Timestamp(50)) }, &mut touches, None,
            ).await.unwrap();
            assert_eq!(touches.len(), if matches!(latest, StoredOperation::Redacted) { 2 } else { 1 });
            if matches!(latest, StoredOperation::Redacted) {
                let redacted = &touches[0];
                assert_eq!(redacted.event_key, writer_change_key(&table, row(2, latest).header()));
                assert_eq!(redacted.change, if request.scope == ReaderScope::Unrestricted { AdapterChange::ErasedImage } else { AdapterChange::Delete });
                assert_eq!(redacted.visible, request.scope == ReaderScope::Unrestricted);
                assert!(redacted.before.is_empty());
            }
            let touch = touches.last().expect("the delete receipt");
            assert_eq!(touch.event_key, receipt);
            assert_eq!((&touch.change, touch.visible), (&expected.0, expected.1));
            assert_eq!(touch.before.len(), usize::from(expected.2.is_some()));
            if let Some(label) = expected.2 {
                assert_eq!(touch.before[0].1.get("hold"), Some(&Value::Binary(vec![label])));
            }
        }
    }

    #[tokio::test]
    async fn a_hosted_lane_bounds_pages_by_matching_receipts_and_resumes_after_its_own_cursor() {
        use rtdb_fold_persisted::sections::RowSlot;
        use rtdb_typed::changes::lanes::{LaneCount, LaneProgress, Layout};

        let database = [1; 16];
        let base = CapturedHead::empty_in_memory(database);
        let table = TableRef::new("app", "jobs");
        let cut = |at| rtdb_value::coord::TimedCut {
            basis: Basis::new(database, at), system_time: Timestamp(at as i64 * 10),
        };
        let place = Iid([5; 16]);
        let mut meta = base.state().meta.as_ref().clone();
        for (at, row_hash) in [(1, 2), (2, 1 << 31), (3, 2)] {
            let receipt = [at as u8; 32];
            meta = meta.advance(cut(at)).unwrap();
            let signed = RowAddresses::from_local_slots(database, Version(at), vec![RowSlot {
                table: table.clone(), writer_receipt: receipt,
            }]).unwrap().with_keyed_rows(vec![KeyedRowAddress {
                writer_receipt: receipt, place_digest: place, iid: Iid([7; 16]), row_hash,
                column_coordinates: Default::default(),
            }]).unwrap();
            meta.record_row_addresses(signed).unwrap();
        }
        let head = CapturedHead::from(base.state().clone().with_meta(Arc::new(meta)));
        let storage = DatabaseFiles::from(Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(
            1 << 20, rtdb_effects::system::monotonic(),
        )));
        let request = AdapterChangesRequest {
            table, ranges: Vec::new(), after: 0, after_event: None, scan_events: Some(1),
            through: Some(3), scope: ReaderScope::Unrestricted,
        };
        let layout = Layout { generation: Version(1), count: LaneCount::try_from(2).unwrap() };
        let progress = LaneProgress::new(WriterChangeCursor::commit(Version(0)));
        let lane = progress.lane(layout, 0).unwrap();
        let time_at = |at| async move { Ok(cut(at).system_time) };
        let window = || KeyedOwnerWindow { after_time: Timestamp::MIN, through: cut(3), frontier: None };
        let mut budget = storage.read_budget().unwrap();
        let page = read_keyed_lane_owner_page(&head, &storage, &request, &mut budget, window(), place, &KeySelector::RowId, &lane,
            |_, _| Ok(Some(Access::default())), &time_at, &head.fold().meta).await.unwrap();
        assert_eq!(page.through, WriterChangeCursor::event(Version(1), [1; 32]));
        assert_eq!(page.markers.iter().map(|marker| marker.position.at).collect::<Vec<_>>(), [Version(1)]);
        let progress = progress.advance(layout, &lane, page.through, Version(4)).unwrap();
        let lane = progress.lane(layout, 0).unwrap();
        let page = read_keyed_lane_owner_page(&head, &storage, &request, &mut budget, window(), place, &KeySelector::RowId, &lane,
            |_, _| Ok(Some(Access::default())), &time_at, &head.fold().meta).await.unwrap();
        assert_eq!(page.through, WriterChangeCursor::commit(Version(3)));
        assert_eq!(page.markers.iter().map(|marker| marker.position.at).collect::<Vec<_>>(), [Version(3)]);
    }

    #[test]
    fn a_hosted_lane_seeks_at_the_stricter_of_its_frontier_and_the_transport_resume() {
        let boundary = [8; 32];
        let mut request = AdapterChangesRequest {
            table: TableRef::new("app", "jobs"), ranges: Vec::new(), after: 3, after_event: Some(boundary),
            scan_events: Some(1), through: None, scope: ReaderScope::Unrestricted,
        };
        assert_eq!(request.scan_after(WriterChangeCursor::commit(Version(2))), Bound::Included((Version(3), boundary)));
        assert_eq!(request.scan_after(WriterChangeCursor::event(Version(3), boundary)), Bound::Excluded((Version(3), boundary)));
        assert_eq!(request.scan_after(WriterChangeCursor::commit(Version(4))), Bound::Excluded((Version(4), [u8::MAX; 32])));
        request.after_event = None;
        assert_eq!(request.scan_after(WriterChangeCursor::event(Version(3), boundary)), Bound::Excluded((Version(3), [u8::MAX; 32])));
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
        let cut = rtdb_value::coord::TimedCut { basis: Basis::new(database, at.0), system_time: Timestamp(10) };
        let head = CapturedHead::from(base.state().clone().with_meta(Arc::new(base.state().meta.advance(cut).unwrap())));
        let iid = Iid([7; 16]);
        let ledger = change_event_key(&table, ChangeEventOrder::Ledger, &[&iid.0]);
        let repair = change_event_key(&table, ChangeEventOrder::ExactImage, &[&iid.0]);
        let receipts = [ledger, repair].map(|key| KeyedOwnerReceipt { position: EventPosition { at, key }, iid, access: Access::default() });
        let request = AdapterChangesRequest {
            table, ranges: Vec::new(), after: 0, after_event: None, scan_events: None, through: Some(at.0),
            scope: ReaderScope::Unrestricted,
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
        use rtdb_value::position::{TransactionKey, TxId};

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
            .with_meta(Arc::new(base.state().meta.advance(rtdb_value::coord::TimedCut {
                basis: Basis::new([1; 16], 4), system_time: Timestamp(30),
            }).unwrap()));
        let head = CapturedHead::from(head);
        let storage = DatabaseFiles::from(Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(
            1 << 20, rtdb_effects::system::monotonic(),
        )));

        for (after, min_floor, expected) in [(1, 0, 2), (2, 3, 3)] {
            assert!(matches!(change_window(&head, &storage, after, false, None, min_floor, None).await.unwrap(),
                ChangeWindow::Stopped(AdapterChanges::Expired { floor, floor_time: Some(Timestamp(20)), .. }) if floor == expected));
        }
        assert!(matches!(change_window(&head, &storage, 2, true, None, 2, None).await.unwrap(),
            ChangeWindow::Open { after_time: Timestamp(20), .. }));

        let line = |at: u64| async move { Ok(Timestamp([0, 10, 20, 20, 30][at as usize])) };
        assert_eq!(merged_floor(&line, 4, 0, Timestamp(20)).await.unwrap(), 2);
        assert_eq!(merged_floor(&line, 4, 3, Timestamp(20)).await.unwrap(), 3);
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
        let erasures = RangeErasures::new(&head, &meta, &table);

        assert_eq!(erasures.boundaries_of(iid).collect::<Vec<_>>(), vec![(3, false), (8, true)]);
        assert_eq!(erasures.boundaries().collect::<Vec<_>>(), vec![(iid, 3), (iid, 8)]);
    }

    #[test]
    fn a_positioned_erase_repairs_the_range_at_its_own_version() {
        use rtdb_value::{position::TxId, time::EventPosition as RowPosition};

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
        use rtdb_value::{labels::LabelScope, ordered::StructFields, position::TxId, time::EventPosition as RowPosition};

        let head = CapturedHead::empty_in_memory([1; 16]);
        let table = TableRef::new("sys", "held");
        let scope = ReaderScope::scoped(LabelScope { read: BTreeSet::from([vec![7]]), ..LabelScope::default() });
        let time = Timestamp(50);
        let put = |version| StoredEvent {
            position: Some(RowPosition { transaction: TxId(version), ordinal: 1 }),
            origin: None, commit_position: 0, entity_key: None, iid: Iid([1; 16]),
            system_from: time, valid_time: Interval::ALL, recency: None,
            operation: StoredOperation::Put(StructFields::from([("hold".into(), Value::Binary(vec![7]))])),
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
        let reset = change_event_key(&table, ChangeEventOrder::RangeErase, &[b"lo", b"hi"]);
        let repair = change_event_key(&table, ChangeEventOrder::RangeImage, &[b"lo", b"hi", iid]);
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
    fn signed_address_markers_use_original_positions_and_require_governed_table_coverage() {
        use rtdb_fold_persisted::sections::RowAddress;
        use rtdb_value::cell::Cell;

        let table = TableRef::new("app", "rows");
        let row = |table, owner, governed| RowAddress { table, owner, governed, cell: Cell::At(9) };
        let commit = RowAddresses::from_writer([1; 16], Version(6), vec![
            (row(table.clone(), 2, false), [1; 32]),
            (row(table.clone(), 2, true), [3; 32]),
            (row(table.clone(), 2, false), [5; 32]),
            (row(TableRef::new("app", "different"), 2, false), [6; 32]),
            (row(table.clone(), 3, false), [7; 32]),
            (row(table.clone(), 2, false), [9; 32]),
        ]).unwrap();
        let surviving = AdapterTouch {
            at: 6, event_key: [5; 32], key: row_key(b"place", b"id"), change: AdapterChange::Delete,
            before: Vec::new(), visible: true, withheld: false, latest_erasure: None,
        };
        let mut request = AdapterChangesRequest {
            table, ranges: Vec::new(), after: 6, after_event: Some([3; 32]), scan_events: None, through: Some(6),
            scope: ReaderScope::Unrestricted,
        };
        let head = rtdb_fold_persisted::history::DbHead::genesis([1; 16]);
        let markers = |request: &AdapterChangesRequest, cells, frontier| {
            collect_address_markers(
                [(ShardId(1), &commit, head.index().as_ref()), (ShardId(2), &commit, head.index().as_ref()), (ShardId(2), &commit, head.index().as_ref())],
                request, frontier, std::slice::from_ref(&surviving), &mut ReadBudget::new(1024).unwrap(), cells,
            ).unwrap().into_iter().map(|marker| (marker.position, marker.table)).collect::<Vec<_>>()
        };
        let delivered = |key| (EventPosition { at: Version(6), key: [key; 32] }, request.table.clone());
        assert_eq!(markers(&request, None, None), vec![delivered(3), delivered(9)]);
        assert_eq!(markers(&request, None, Some(delivered(3).0)), vec![delivered(3)]);
        assert_eq!(markers(&request, Some(rtdb_value::cell::CellRange { start: 9, end: Some(10) }), None), vec![delivered(3), delivered(9)]);
        assert!(markers(&request, Some(rtdb_value::cell::CellRange { start: 10, end: None }), None).is_empty());
        let public = delivered(9);
        request.scope = ReaderScope::scoped(Default::default());
        assert_eq!(markers(&request, None, None), vec![public.clone()]);
        request.scope = ReaderScope::PublicOnly;
        assert_eq!(markers(&request, None, None), vec![public]);
    }

    #[test]
    fn a_named_change_window_qualifies_the_receiver_at_the_handoff_or_from_carried_history() {
        use rtdb_format::log_record::shard::PlaceRange;
        use rtdb_shard::record_fixtures::place_view;

        let prefix = |start: u8, end: u8| vec![PlaceRange::Prefixes { start: [start, 0, 0, 0], end: Some([end, 0, 0, 0]) }];
        let (giver, receiver) = (ShardId(1), ShardId(2));
        let placed = place_view(&PlacementView::default(), 5, giver, prefix(0x10, 0x20), 1, None);
        let placed = place(&placed, 7, receiver, prefix(0x20, 0x30), 1, None);
        let placement = place(&placed, 11, receiver, prefix(0x10, 0x20), 1, None);
        let places = [Place::At([0x15, 0, 0, 0])];
        let starts = |read| change_window_owner_starts(&placement, &places, &read, 6).unwrap();
        assert_eq!(starts(BTreeSet::from([giver, receiver])),
            BTreeMap::from([(giver, Version(6)), (receiver, Version(11))]));
        assert_eq!(starts(BTreeSet::from([receiver])),
            BTreeMap::from([(giver, Version(6)), (receiver, Version(6))]));
    }

    #[test]
    fn historical_address_scan_keeps_the_giver_and_resumes_at_the_original_receipt() {
        use rtdb_fold_persisted::{history::DbHead, sections::RowAddress};
        use rtdb_format::log_record::shard::PlaceRange;
        use rtdb_shard::record_fixtures::place_view;
        use rtdb_value::{cell::Cell, coord::TimedCut};

        let moved = PlaceRange::Cells { start: 5u64.to_be_bytes(), end: Some(6u64.to_be_bytes()) };
        let giver_placement = place_view(&PlacementView::default(), 12, ShardId(1), vec![moved.clone()], 1, None);
        let placement = place(&giver_placement, 20, ShardId(2), vec![moved], 1, None);
        let table = TableRef::new("public", "notes");
        let row = || RowAddress { table: table.clone(), cell: Cell::At(5), owner: 1, governed: true };
        let record = |keys: &[u8]| RowAddresses::from_writer(
            [1; 16], Version(15), keys.iter().map(|&key| (row(), [key; 32])).collect(),
        ).unwrap();
        let head = |keys: &[u8]| {
            let mut head = DbHead::genesis([1; 16]).advance_at(
                TimedCut { basis: Basis::new([1; 16], 15), system_time: Timestamp(10) }, Timestamp(10),
            ).unwrap();
            head.record_row_addresses(record(keys)).unwrap();
            head
        };
        let giver = head(&[1, 3, 5]);
        let receiver = head(&[3, 5]);
        let mut request = AdapterChangesRequest {
            table, ranges: Vec::new(), after: 12, after_event: None, scan_events: Some(1), through: Some(20),
            scope: ReaderScope::Unrestricted,
        };
        let scan = |request: &AdapterChangesRequest| {
            scan_routed_addresses(
                [(ShardId(1), giver.index().as_ref()), (ShardId(2), receiver.index().as_ref())],
                &placement, request, Version(20), 1, None,
            ).unwrap()
        };
        let page = scan(&request);
        assert_eq!(page.through, Some(EventPosition { at: Version(15), key: [3; 32] }));
        assert!(!page.exhausted);
        assert_eq!(page.events.iter().map(|event| event.address.position.key).collect::<Vec<_>>(), vec![[1; 32], [3; 32]]);
        request.after = 15;
        request.after_event = Some([3; 32]);
        let resumed = scan(&request);
        assert_eq!(resumed.events.iter().map(|event| event.address.position.key).collect::<Vec<_>>(), vec![[3; 32], [5; 32]]);
        assert_eq!(resumed.through.unwrap().key, [5; 32]);
    }

    fn row_iids(class: PlacementClass) -> RowIids {
        let keys = LineageKeys::derive(&[0x5a; 32]).unwrap();
        RowIids::new(keys.table(&TableRef::new("app", "items")), class)
    }

    fn placed_rows() -> RowIids {
        row_iids(PlacementClass::PlaceBy { column: KEY_PLACE_COLUMN.into() })
    }

    fn iid_at(rows: &RowIids, place: &[u8], id: &[u8]) -> Iid {
        rows.of(&EntityId::Binary(row_key(place, id)), Some(&EntityId::Binary(place.to_vec()))).unwrap()
    }

    #[test]
    fn an_unnamed_iid_from_another_place_cannot_erase_the_selected_place() {
        let rows = placed_rows();
        let (lo, hi) = place_key_range(b"a").unwrap();
        let a = iid_at(&rows, b"a", b"row");
        let b = iid_at(&rows, b"b", b"row");
        let bounds = possible_erasure_iids(&rows, &lo, hi.as_deref());
        assert!(bounds.contains(&a));
        assert!(!bounds.contains(&b));
        let wider = possible_erasure_iids(&rows, &lo, None);
        assert!(wider.contains(&b));
    }

    #[test]
    fn an_unnamed_point_erase_matches_only_the_placed_iid_of_that_key() {
        let rows = placed_rows();
        let lo = row_key(b"a", b"row");
        let hi = [lo.as_slice(), &[0]].concat();
        let iid = iid_at(&rows, b"a", b"row");
        assert_eq!(possible_erasure_iids(&rows, &lo, Some(&hi)), iid..=iid);
    }

    #[test]
    fn an_unplaced_table_iid_leaves_place_membership_unresolved() {
        let rows = row_iids(PlacementClass::Home);
        let (lo, hi) = place_key_range(b"a").unwrap();
        assert_eq!(possible_erasure_iids(&rows, &lo, hi.as_deref()), Iid::MIN..=Iid::MAX);
    }

    /// ix-placeset SHARD handoff (SHARD-v2 §2, R46, R60 P1 §4): indexed SealedChanges reads a sealed history from home alone only
    /// while home holds every owner's cells and streams. A trail that still names another owner is unretained, never read short,
    /// and a trail merged back into home is home's history. Fixtures are guesses (unrun): prefixes `[0x4000_0000, 0x8000_0000)` go
    /// to shard 1 at version 4 and back to home at 5, with no stream of its own named.
    #[test]
    fn a_sealed_history_is_read_from_home_only_once_every_owner_merged_back() {
        use rtdb_format::log_record::shard::PlaceRange;
        use rtdb_shard::record_fixtures::place_view;

        let empty = CapturedHead::empty_in_memory([1; 16]);
        let under = |placement: PlacementView| {
            let state = empty.state().clone();
            let meta = placement.to_head(&state.meta);
            CapturedHead::from(state.with_meta(Arc::new(meta)))
        };
        let ranges = || vec![PlaceRange::Prefixes { start: 0x4000_0000u32.to_be_bytes(), end: Some(0x8000_0000u32.to_be_bytes()) }];
        assert!(certify_home_history(&under(PlacementView::default())).is_ok(), "one shard: home holds everything");

        let placed = place_view(&PlacementView::default(), 4, ShardId(1), ranges(), 1, None);
        let refused = certify_home_history(&under(placed.clone())).expect_err("shard 1 still owns a range");
        assert_eq!(refused.code, crate::errors::BASIS_UNRETAINED);

        let merged = place(&placed, 5, ShardId::HOME, ranges(), 0, None);
        assert!(!merged.is_absent(), "the placement trail remains");
        assert!(certify_home_history(&under(merged)).is_ok(), "a trail merged back into home is home's history");
    }
}
