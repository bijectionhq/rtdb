use rtdb_storage_encoding::budget::Budget;

use crate::persisted::page_choice;

use super::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod asked;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod counted;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod distinct;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod restored;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod window_step;
use {asked::{Asked, asked}, distinct::distinct, super::file_choice::{current_may_need, kept}, window_step as step};

/// One range of entity ids a seek walks in their order, ascending, or descending with `reverse`, until `wanted` of its
/// entries count, or to its end without.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KeySeek<'a> {
    pub range: &'a TypedRange,
    pub reverse: bool,
    pub wanted: Option<usize>,
}

impl KeySeek<'_> {
    /// The range as payload bounds `[lo, hi)` within one type whose ids are bytes, string or binary, an empty `hi`
    /// unbounded within it: the bounds the pages' raw `_id` byte bounds are compared with. `None` for a range across
    /// types, which those bounds cannot order.
    pub(super) fn payload(&self) -> Option<(&[u8], &[u8])> {
        let tag_of = |id: EntityId| id.handle_parts(&mut [0; 8]).0;
        let (string, binary) = (tag_of(EntityId::String(String::new())), tag_of(EntityId::Binary(Vec::new())));
        rtdb_format::key_bound::payload(self.range.start(), self.range.end(), string, binary)
    }

    /// Binary payload bounds `[lo, hi)` when the seek lies strictly within [`EntityId::Binary`];
    /// an empty `hi` is unbounded above within binary ids.
    pub(super) fn binary_payload(&self) -> Option<(&[u8], &[u8])> {
        let binary = EntityId::Binary(Vec::new()).handle_parts(&mut [0; 8]).0;
        rtdb_format::key_bound::payload(self.range.start(), self.range.end(), binary, binary)
    }

    /// The single binary entity id payload when the range selects exactly `[key, key || 0x00)`.
    pub(super) fn exact_binary_point(&self) -> Option<&[u8]> {
        let (lo, hi) = self.binary_payload()?;
        rtdb_format::key_bound::is_point(lo, hi).then_some(lo)
    }

    /// The typed key and entity a put with `id` nominates in this range, if any. An id outside it that is not bytes
    /// refuses [`crate::errors::UNORDERED_ID`]: a byte range does not order it.
    pub(super) fn nominee(&self, table: &TableRef, id: &Value, iid: Iid) -> Result<Option<(Vec<u8>, Iid)>> {
        let id = id.owned_entity_id()?;
        match asked(self.range.contains(&id), matches!(id, EntityId::String(_) | EntityId::Binary(_))) {
            Asked::Row => Ok(Some((id.handle_bytes(), iid))),
            Asked::Outside => Ok(None),
            Asked::Unordered => Err(unordered_id(table)),
        }
    }
}

pub(super) const SEEK_HISTORY_BATCH: usize = 256;

/// What a seek decoded of one table: the distinct data pages it read, and the versions those pages and the table's live
/// segments hold.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OrderedWork {
    pub pages: u64,
    pub versions: u64,
}

/// Each seek's entries in its direction, the uncounted ones included, and what reading them decoded.
#[derive(Debug)]
pub struct RangeSeek<E = StoredEvent> {
    /// Every range drained its nomination pages, live runs and pending keys.
    /// A short or exactly full result alone cannot establish this.
    pub exhausted: bool,
    pub entries: Vec<Vec<(EntityId, Vec<E>)>>,
    pub work: OrderedWork,
}

/// Walks each of `seeks` over `table` at `at` in id order, reading off `head`, which has to hold `table` resident.
/// Typed binary seeks nominate live identities from the snapshot's ordered key ranges. Other live seeks read the
/// segments whole. Of each file only the pages whose `_id` byte bounds meet a range nominate keys, in the order of those
/// bounds, where the range lies within one type of byte ids, and every page otherwise. A nominated key resolves, its history read from the pages whose IID bounds may hold it,
/// once no page left unread can hold a key before it; a seek stops once `wanted` of its resolved histories `count`.
/// A resolved history holds the versions a read at `at` sees (`visible::VisibleHistory`): a version a newer one
/// already read supersedes in every valid instant, or a newer erase ends, is neither held nor charged, so a key's cost
/// follows its visible timeline, not how often it was written. Every version held is charged to `admission`.
pub async fn seek_ranges(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, table: &TableRef, at: Cut, seeks: &[KeySeek<'_>],
    counts: &(dyn Fn(&[StoredEvent]) -> bool + Send + Sync), admission: &mut Admission,
) -> Result<RangeSeek> {
    seek_at(head, storage, table, at, seeks, counts, None, admission).await
}

/// One ordered window of storage keys. Every nominated identity counts against
/// the window, including those with no surviving version at the cut. A window that is not exhausted can hold fewer keys
/// than `wanted`: its allowance ended it, and the next one starts after its last key.
pub async fn seek_row_window(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, table: &TableRef, at: Cut,
    range: &TypedRange, reverse: bool, wanted: std::num::NonZeroUsize, allowance: &mut RowWindowAllowance,
    admission: &mut Admission,
) -> Result<RangeSeek> {
    let seeks = [KeySeek { range, reverse, wanted: Some(wanted.get()) }];
    seek_at(head, storage, table, at, &seeks, &|_| true, Some(allowance), admission).await
}

/// One event retained by an ordered seek, with a value projected directly from a put's page.
#[derive(Clone)]
pub struct ProjectedEvent<T> {
    pub header: EventHeader,
    pub put: Option<T>,
}

impl<T> HistoryEvent for ProjectedEvent<T> {
    fn header(&self) -> EventHeader { self.header }
}

/// Seeks ordered histories with automatic O(1) `RTDBDIR3` [`rtdb_format::zone_map::ZoneMapQuery`]
/// page pruning before fetching or decoding persisted Arrow IPC pages.
/// Admitted puts are projected while their pages are in memory. The caller shows versions at valid times from `valid_from`
/// on; one it leaves later than the cut reads from the cut's time.
///
/// Cold tables absent from `head`'s resident view are made resident for this read automatically.
#[allow(clippy::too_many_arguments)]
pub async fn seek_projected_with_zone_map<T: Send>(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, table: &TableRef, at: Cut, seeks: &[KeySeek<'_>],
    valid: rtdb_read::filter::ValidSelect, valid_from: Timestamp,
    counts: &(dyn Fn(&[ProjectedEvent<T>]) -> bool + Send + Sync),
    allowance: Option<&mut RowWindowAllowance>, admission: &mut Admission,
    zone_map: Option<&rtdb_format::zone_map::ZoneMapQuery>,
    stats: Option<&mut crate::persisted::page_reader::ZoneMapPruningStats>,
    project: impl Fn(&EventRef<'_>) -> Result<Option<T>> + Send + Sync, retained_bytes: impl Fn(&T) -> usize + Send + Sync,
) -> Result<RangeSeek<ProjectedEvent<T>>> {
    seek_projected_with_zone_map_prefetch(
        head, storage, table, at, seeks, valid, valid_from, counts, allowance, admission, zone_map, stats,
        crate::persisted::page_reader::PrefetchConfig::default(), project, retained_bytes,
    ).await
}

/// Variant of [`seek_projected_with_zone_map`] accepting an explicit [`crate::persisted::page_reader::PrefetchConfig`].
#[allow(clippy::too_many_arguments)]
pub async fn seek_projected_with_zone_map_prefetch<T: Send>(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, table: &TableRef, at: Cut, seeks: &[KeySeek<'_>],
    valid: rtdb_read::filter::ValidSelect, valid_from: Timestamp,
    counts: &(dyn Fn(&[ProjectedEvent<T>]) -> bool + Send + Sync),
    allowance: Option<&mut RowWindowAllowance>, admission: &mut Admission,
    zone_map: Option<&rtdb_format::zone_map::ZoneMapQuery>,
    stats: Option<&mut crate::persisted::page_reader::ZoneMapPruningStats>,
    prefetch: crate::persisted::page_reader::PrefetchConfig,
    project: impl Fn(&EventRef<'_>) -> Result<Option<T>> + Send + Sync, retained_bytes: impl Fn(&T) -> usize + Send + Sync,
) -> Result<RangeSeek<ProjectedEvent<T>>> {
    let missing = head.unresident([table]);
    let resident;
    let head = if missing.is_empty() {
        head
    } else {
        resident = head.make_resident(&missing).await?;
        &resident
    };
    let reader = seek_reader(head, storage, table, at, admission)?.with_prefetch(prefetch).from_valid(valid_from).standing();
    let open = reader.projection(table, &project);
    let mut charge = Charge { admission, bytes: 0 };
    reader.seek_projecting_with_zone_map(
        table, seeks, counts, SeekVersions::VisibleWithin(valid), allowance, &open, zone_map, stats,
        &mut |event| charge.hold(step::event_charge(EVENT_OVERHEAD, event.put.as_ref().map(&retained_bytes))),
    ).await
}

/// Variant of [`seek_projected_with_zone_map_prefetch`] that also accepts a zero-Arrow
/// compact projector for `CompactPuts` live batches.
#[allow(clippy::too_many_arguments)]
pub async fn seek_projected_with_compact<T: Send>(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, table: &TableRef, at: Cut, seeks: &[KeySeek<'_>],
    valid: rtdb_read::filter::ValidSelect, valid_from: Timestamp,
    counts: &(dyn Fn(&[ProjectedEvent<T>]) -> bool + Send + Sync),
    allowance: Option<&mut RowWindowAllowance>, admission: &mut Admission,
    zone_map: Option<&rtdb_format::zone_map::ZoneMapQuery>,
    stats: Option<&mut crate::persisted::page_reader::ZoneMapPruningStats>,
    project: impl Fn(&EventRef<'_>) -> Result<Option<T>> + Send + Sync,
    project_compact: impl Fn(&crate::live::IndexBatch, usize, EventHeader) -> Result<Option<T>> + Send + Sync,
    retained_bytes: impl Fn(&T) -> usize + Send + Sync,
) -> Result<RangeSeek<ProjectedEvent<T>>> {
    let missing = head.unresident([table]);
    let resident;
    let head = if missing.is_empty() {
        head
    } else {
        resident = Box::pin(head.make_resident(&missing)).await?;
        &resident
    };
    let reader = seek_reader(head, storage, table, at, admission)?
        .with_prefetch(crate::persisted::page_reader::PrefetchConfig::default())
        .from_valid(valid_from)
        .standing();
    let open = reader.projection_with_compact(table, &project, &project_compact);
    let mut charge = Charge { admission, bytes: 0 };
    reader.seek_projecting_with_zone_map(
        table, seeks, counts, SeekVersions::VisibleWithin(valid), allowance, &open, zone_map, stats,
        &mut |event| charge.hold(step::event_charge(EVENT_OVERHEAD, event.put.as_ref().map(&retained_bytes))),
    ).await
}

/// Fetches visible projected histories directly in caller order, probing each distinct physical [`Iid`] once
/// without a Pass-1 `_id` nomination scan, loading each overlapping persisted leaf page
/// at most once with optional `RTDBDIR3` zone-map pruning and put-column projection.
///
/// Cold tables absent from `head`'s resident view are made resident for this read automatically.
#[allow(clippy::too_many_arguments)]
pub async fn seek_iids_projected_with_zone_map<T: Send + Clone>(
    head: &impl ReadBasis,
    storage: &Arc<BufferPool>,
    table: &TableRef,
    at: Cut,
    valid: rtdb_read::filter::ValidSelect,
    valid_from: Timestamp,
    iids: &[Iid],
    put_columns: Option<&[String]>,
    admission: &mut Admission,
    zone_map: Option<&rtdb_format::zone_map::ZoneMapQuery>,
    stats: Option<&mut crate::persisted::page_reader::ZoneMapPruningStats>,
    project: impl Fn(&EventRef<'_>) -> Result<Option<T>> + Send + Sync,
    retained_bytes: impl Fn(&T) -> usize + Send + Sync,
) -> Result<(Vec<Vec<ProjectedEvent<T>>>, OrderedWork)> {
    seek_iids_projected_with_zone_map_prefetch(
        head,
        storage,
        table,
        at,
        valid,
        valid_from,
        iids,
        put_columns,
        admission,
        zone_map,
        stats,
        crate::persisted::page_reader::PrefetchConfig::default(),
        project,
        retained_bytes,
    ).await
}

/// Variant of [`seek_iids_projected_with_zone_map`] accepting an explicit
/// [`crate::persisted::page_reader::PrefetchConfig`].
#[allow(clippy::too_many_arguments)]
pub async fn seek_iids_projected_with_zone_map_prefetch<T: Send + Clone>(
    head: &impl ReadBasis,
    storage: &Arc<BufferPool>,
    table: &TableRef,
    at: Cut,
    valid: rtdb_read::filter::ValidSelect,
    valid_from: Timestamp,
    iids: &[Iid],
    put_columns: Option<&[String]>,
    admission: &mut Admission,
    zone_map: Option<&rtdb_format::zone_map::ZoneMapQuery>,
    stats: Option<&mut crate::persisted::page_reader::ZoneMapPruningStats>,
    prefetch: crate::persisted::page_reader::PrefetchConfig,
    project: impl Fn(&EventRef<'_>) -> Result<Option<T>> + Send + Sync,
    retained_bytes: impl Fn(&T) -> usize + Send + Sync,
) -> Result<(Vec<Vec<ProjectedEvent<T>>>, OrderedWork)> {
    if iids.is_empty() {
        return Ok((Vec::new(), OrderedWork::default()));
    }
    let missing = head.unresident([table]);
    let resident;
    let head = if missing.is_empty() {
        head
    } else {
        resident = head.make_resident(&missing).await?;
        &resident
    };
    let reader = seek_reader(head, storage, table, at, admission)?.with_prefetch(prefetch).from_valid(valid_from);
    let open = reader.projection(table, &project);
    let mut charge = Charge { admission, bytes: 0 };
    let scratch_per_key = size_of::<usize>() + size_of::<Iid>() + 2 * size_of::<Vec<ProjectedEvent<T>>>();
    let scratch = if !iids.is_sorted_by(|left, right| left < right) {
        Some(reader.memory.reserve(step::capped_product(iids.len(), scratch_per_key))?)
    } else {
        None
    };
    let order = scratch.as_ref().map(|_| rtdb_format::probe::permutation(iids));
    let unique;
    let probes = if let Some(indices) = &order {
        unique = distinct(iids, indices, |a, b| a == b);
        unique.as_slice()
    } else {
        iids
    };
    let size = |event: &ProjectedEvent<T>| step::event_charge(EVENT_OVERHEAD, event.put.as_ref().map(&retained_bytes));
    let (histories, work) = reader.seek_iids_projecting_with_zone_map(
        table, probes, put_columns, SeekVersions::VisibleWithin(valid), &open, zone_map, stats,
        &mut |event| charge.hold(size(event)),
    ).await?;
    let Some(order) = order else { return Ok((histories, work)) };
    let histories = restore_order(iids, &order, histories, |event| charge.hold(size(event)))?;
    Ok((histories, work))
}

/// Variant of [`seek_iids_projected_with_zone_map`] that also accepts a zero-Arrow
/// compact projector for `CompactPuts` live batches.
#[allow(clippy::too_many_arguments)]
pub async fn seek_iids_projected_with_compact<T: Send + Clone>(
    head: &impl ReadBasis,
    storage: &Arc<BufferPool>,
    table: &TableRef,
    at: Cut,
    valid: rtdb_read::filter::ValidSelect,
    valid_from: Timestamp,
    iids: &[Iid],
    put_columns: Option<&[String]>,
    admission: &mut Admission,
    zone_map: Option<&rtdb_format::zone_map::ZoneMapQuery>,
    stats: Option<&mut crate::persisted::page_reader::ZoneMapPruningStats>,
    project: impl Fn(&EventRef<'_>) -> Result<Option<T>> + Send + Sync,
    project_compact: impl Fn(&crate::live::IndexBatch, usize, EventHeader) -> Result<Option<T>> + Send + Sync,
    retained_bytes: impl Fn(&T) -> usize + Send + Sync,
) -> Result<(Vec<Vec<ProjectedEvent<T>>>, OrderedWork)> {
    if iids.is_empty() {
        return Ok((Vec::new(), OrderedWork::default()));
    }
    let missing = head.unresident([table]);
    let resident;
    let head = if missing.is_empty() {
        head
    } else {
        resident = Box::pin(head.make_resident(&missing)).await?;
        &resident
    };
    let reader = seek_reader(head, storage, table, at, admission)?
        .with_prefetch(crate::persisted::page_reader::PrefetchConfig::default())
        .from_valid(valid_from);
    let open = reader.projection_with_compact(table, &project, &project_compact);
    let mut charge = Charge { admission, bytes: 0 };
    let scratch_per_key = size_of::<usize>() + size_of::<Iid>() + 2 * size_of::<Vec<ProjectedEvent<T>>>();
    let scratch = if !iids.is_sorted_by(|left, right| left < right) {
        Some(reader.memory.reserve(step::capped_product(iids.len(), scratch_per_key))?)
    } else {
        None
    };
    let order = scratch.as_ref().map(|_| rtdb_format::probe::permutation(iids));
    let unique;
    let probes = if let Some(indices) = &order {
        unique = distinct(iids, indices, |a, b| a == b);
        unique.as_slice()
    } else {
        iids
    };
    let size = |event: &ProjectedEvent<T>| step::event_charge(EVENT_OVERHEAD, event.put.as_ref().map(&retained_bytes));
    let (histories, work) = reader.seek_iids_projecting_with_zone_map(
        table, probes, put_columns, SeekVersions::VisibleWithin(valid), &open, zone_map, stats,
        &mut |event| charge.hold(size(event)),
    ).await?;
    let Some(order) = order else { return Ok((histories, work)) };
    let histories = restore_order(iids, &order, histories, |event| charge.hold(size(event)))?;
    Ok((histories, work))
}

/// The history of each place in `iids`, where `histories` stand in the order of the distinct ids. A row that was asked for
/// twice has its history copied, and `charge` holds the copy.
#[allow(clippy::indexing_slicing, reason = "`order` is a permutation of the places in `iids`.")]
fn restore_order<T: Clone>(
    iids: &[Iid], order: &[usize], histories: Vec<Vec<T>>, mut charge: impl FnMut(&T) -> Result<()>,
) -> Result<Vec<Vec<T>>> {
    let copied = |charge: &mut _, history: &Vec<T>| copy_charged(charge, history);
    let restored = restored::restored(iids, order, histories, |a, b| a == b, &mut charge, copied, missing_history)?;
    let mut output = vec![Vec::new(); iids.len()];
    for (&place, history) in order.iter().rev().zip(restored) { output[place] = history; }
    Ok(output)
}

fn copy_charged<T: Clone>(charge: &mut impl FnMut(&T) -> Result<()>, history: &[T]) -> Result<Vec<T>> {
    history.iter().try_for_each(charge)?;
    Ok(history.to_vec())
}

fn missing_history() -> Anomaly {
    Anomaly::from_code(crate::errors::CORRUPT_PAGE, "A read gave another number of histories than it was asked for")
}

/// A prefix of one ownership run with complete histories for the examined IIDs.
pub struct IidWindow<T> {
    pub histories: Vec<(Iid, Vec<ProjectedEvent<T>>)>,
    /// First cell left for the next page, absent when this run was exhausted.
    pub next: Option<u64>,
}

/// The most rows of one cell, which no page can split.
const MAX_CELL_ROWS: usize = 4096;

/// Refuses a window that is wider than one cell may be, a cut that a restore undid, and a table that is not resident.
fn admit_iid_window(head: &impl ReadBasis, table: &TableRef, at: Cut, target: usize) -> Result<()> {
    if step::past_cell_rows(target, MAX_CELL_ROWS) { return Err(row_window_exhausted()); }
    if at != head.cut() {
        head.check_not_undone(at.basis.position())?;
    }
    if !head.unresident([table]).is_empty() {
        return Err(Anomaly::from_code(crate::errors::RANGE_SEEK_UNRESIDENT, "An IID window needs a resident table"));
    }
    Ok(())
}

/// Resolves a physical-IID prefix at one retained cut, without splitting any cell.
pub async fn seek_iid_window<T: Send>(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, table: &TableRef, at: Cut,
    valid_from: Timestamp, cells: rtdb_domain::cell::CellRange, target: std::num::NonZeroUsize, admission: &mut Admission,
    project: impl Fn(&EventRef<'_>) -> Result<Option<T>> + Send + Sync, retained_bytes: impl Fn(&T) -> usize + Send + Sync,
) -> Result<IidWindow<T>> {
    admit_iid_window(head, table, at, target.get())?;
    let reader = Reader::new(head, storage, at, Arc::clone(admission.reservation_mut().budget()))?
        .showing_from(head.shown_from(table, at)).from_valid(valid_from);
    let (lo, hi) = feed::spans::cells(cells.start, cells.end_wide());
    let cold_tries = reader.resolve_cold_files(table, None).await?;
    let tries: Vec<_> = reader.history_files(table)?.into_iter().chain(cold_tries.iter()).filter(|trie| {
        page_choice::file_meets(None, trie.iids.map(|iids| iids.bounds()), &[(lo, hi)])
    }).collect();
    let mut keyed = reader.open_history_files(table, &tries).await?;

    let wanted = step::probed_ids(target.get());
    let mut iids = reader.iid_prefix(table, (lo, hi), &tries, &mut keyed, wanted).await?;
    let next = if let (Some(first), Some(boundary)) = (iids.first(), iids.get(target.get())) {
        let (first, boundary) = (first.cell(), boundary.cell());
        if step::one_dense_cell(first, boundary) {
            // A dense first cell is indivisible, even when the caller's target is one.
            iids = reader.iid_prefix(table, feed::spans::cells(first, u128::from(first) + 1), &tries, &mut keyed, step::probed_ids(MAX_CELL_ROWS)).await?;
            if step::past_cell_rows(iids.len(), MAX_CELL_ROWS) {
                return Err(row_window_exhausted());
            }
            step::next_cell(first, cells.end_wide())
        } else {
            iids.truncate(iids.partition_point(|iid| iid.cell() < boundary));
            Some(boundary)
        }
    } else {
        None
    };
    if iids.is_empty() { return Ok(IidWindow { histories: Vec::new(), next }); }
    let mut decoded = BTreeMap::new();
    let mut charge = Charge { admission, bytes: 0 };
    let open = reader.projection(table, &project);
    let histories = reader.seek_histories(table, &tries, &mut keyed, &iids, &mut decoded, SeekVersions::Visible,
        None, &open, &mut |event| charge.hold(step::event_charge(EVENT_OVERHEAD, event.put.as_ref().map(&retained_bytes)))).await?;
    Ok(IidWindow { histories: iids.into_iter().zip(histories).collect(), next })
}

/// The most keys that wait in a spent window, and that it looks at while it finds no row.
pub(super) const SPENT_WINDOW_KEYS: usize = 1 << 16;

/// Rows read, of live files or of persisted pages.
#[derive(Debug)]
pub(super) struct RowReads;

/// Versions kept for the answer.
#[derive(Debug)]
pub(super) struct KeptVersions;

/// Live history headers examined.
#[derive(Debug)]
pub(super) struct HistoryHeaders;

/// One page's work across its storage ranges.
///
/// Live nominations, retained versions, and examined live history headers are bounded by
/// `limit + page_limit`. Distinct persisted leaf rows are bounded separately by a clamped multiple
/// of `page_limit`, so that ordered `_id` range seeks over IID-partitioned flushed tries fill their page.
///
/// A window never refuses for its work. Once it is spent it ends after a key that it gave out, and the caller goes on after
/// that key. A spent window that gave none reads on to its first one, because nothing else says where the next one starts.
pub struct RowWindowAllowance {
    pub(super) live_rows: Budget<RowReads>,
    pub(super) persisted_rows: Budget<RowReads>,
    kept: Budget<KeptVersions>,
    history: Budget<HistoryHeaders>,
    /// A key was given out.
    gave: bool,
    /// More was read than the window may read.
    over: bool,
}

impl RowWindowAllowance {
    pub(super) fn nomination_id<'a>(&self, id: Option<&'a Value>) -> Result<&'a Value> {
        id.ok_or_else(|| Anomaly::from_code(crate::errors::CORRUPT_PAGE, "Bounded seek put has no identity"))
    }

    pub fn new(limit: std::num::NonZeroUsize) -> Self {
        let page_limit = rtdb_format::trie::TrieConfig::default().page_limit();
        let (rows, persisted_rows) = step::window_limits(limit.get(), page_limit);
        Self {
            live_rows: Budget::new(rows as u64),
            persisted_rows: Budget::new(persisted_rows as u64),
            kept: Budget::new(rows as u64),
            history: Budget::new(rows as u64),
            gave: false,
            over: false,
        }
    }

    /// Notes that the window gave a key out.
    pub(super) fn gave(&mut self) { self.gave = true; }

    /// Whether more was read than the window may read. It then reads another page only while it gave no key out.
    pub(super) fn spent(&self) -> bool { self.over }

    /// Whether the window ends before its limit.
    pub(super) fn ended(&self) -> bool { step::window_ended(self.gave, self.over) }

    /// Charges live keys that were nominated.
    pub(super) fn read(&mut self, rows: usize) {
        self.over = step::over_after_charge(self.over, self.live_rows.spend(rows as u64));
    }

    /// Charges the rows of a persisted page.
    pub(super) fn read_persisted(&mut self, rows: usize) {
        self.over = step::over_after_charge(self.over, self.persisted_rows.spend(rows as u64));
    }

    pub(super) fn retain(&mut self) {
        self.over = step::over_after_charge(self.over, self.kept.spend(1));
    }

    pub(super) fn examine_history_header(&mut self) {
        self.over = step::over_after_charge(self.over, self.history.spend(1));
    }
}

pub(super) fn row_window_exhausted() -> Anomaly {
    Anomaly::from_code(rtdb_value::errors::ROW_PAGE_UNBOUNDED, "The row window cannot be resolved within one page's storage allowance")
}

pub(super) async fn seek_at(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, table: &TableRef, at: Cut, seeks: &[KeySeek<'_>],
    counts: &(dyn Fn(&[StoredEvent]) -> bool + Send + Sync), allowance: Option<&mut RowWindowAllowance>,
    admission: &mut Admission,
) -> Result<RangeSeek> {
    let reader = seek_reader(head, storage, table, at, admission)?;
    let mut charge = Charge { admission, bytes: 0 };
    reader.seek(table, seeks, counts, SeekVersions::Visible, allowance, &mut |event| charge.event(event)).await
}

fn seek_reader<'a>(
    head: &impl ReadBasis, storage: &'a Arc<BufferPool>, table: &TableRef, at: Cut, admission: &mut Admission,
) -> Result<Reader<'a>> {
    if at != head.cut() {
        head.check_not_undone(at.basis.position())?;
    }
    if !head.unresident([table]).is_empty() {
        return Err(Anomaly::from_code(crate::errors::RANGE_SEEK_UNRESIDENT, "A range is sought on a head that holds its table"));
    }
    let reader = Reader::new(head, storage, at, Arc::clone(admission.reservation_mut().budget()))?;
    Ok(reader.showing_from(head.shown_from(table, at)))
}

/// The snapshot a read at `cut` sees, the cut's position, and whether the cut is the head's.
pub(super) fn view_at(head: &impl ReadBasis, cut: Cut) -> Result<(Snapshot, bool)> {
    let position = rtdb_storage_encoding::position::TxId::from_version(cut.basis.version())
        .ok_or_else(|| Anomaly::from_code(crate::errors::QUERY_BASIS, "SQL does not support this log position"))?.0;
    let at_head = step::covers_head(position, head.snapshot().tx_basis().map(|basis| basis.tx_id.0));
    let snapshot = if at_head { head.snapshot().clone() } else { head.snapshot().clone().with_system_time_cap(Some(cut.system_time))? };
    Ok((snapshot, at_head))
}

/// The live files holding `iid`, or all of them. With a `floor`, those that may hold a version current at a valid and a
/// system time both at or after it: a historical file is skipped once its date does not pass the floor, unless a fork's
/// cap hides the version that closed one of its rows. A dated file does hold current versions: compaction files a row
/// with a bounded valid time under the date that time ends by.
pub(super) fn files_at<'s>(snapshot: &'s Snapshot, floor: Option<Timestamp>, table: &TableRef, iid: Option<Iid>) -> Result<Vec<&'s CatalogTrie>> {
    use super::reader::Placed;
    let floor = floor.map(|floor| floor.0);
    Ok(kept(snapshot.trie_entries(table)?, |trie: &CatalogTrie| current_may_need(
        floor, iid, trie,
        |t: &CatalogTrie, f: i64| t.stands_past(f),
        |t: &CatalogTrie, id: &Iid| t.has_room_for(id),
    )))
}

/// How a batch names `label`: as its digest under the lineage secret, because a batch's row and record outlive the erase of
/// the rows it changed. The unknown label stands for itself.
pub fn batch_label(keys: &LineageKeys, label: &[u8]) -> Vec<u8> {
    if label == time_map::UNKNOWN_LABEL { label.to_vec() } else { keys.batch_label(label).to_vec() }
}

/// The labels that the cell of a stored batch names. What is not a list of labels leaves unknown whom the batch concerns.
pub(super) fn batch_labels(cell: Option<&Value>) -> Vec<Vec<u8>> {
    let label = |cell: &Value| binary_cell(Some(cell)).unwrap_or(time_map::UNKNOWN_LABEL).to_vec();
    match cell {
        None | Some(Value::Null | Value::Undefined) => Vec::new(),
        Some(Value::List(labels)) => labels.iter().map(|cell| label(&cell)).collect(),
        Some(Value::Set(labels)) => labels.iter().map(label).collect(),
        Some(_) => vec![time_map::UNKNOWN_LABEL.to_vec()],
    }
}

#[test]
fn projected_permutation_preserves_duplicates_misses_and_retained_charges() {
    for n in [0, 1, 16, 64, 256, 1024] {
        let iids: Vec<_> = (0..n).rev().map(|i| Iid([(i % 13) as u8; 16])).collect();
        let history = |iid: &Iid| if iid.0[0] % 2 == 0 { vec![iid.0, iid.0] } else { vec![] };
        let expected: Vec<_> = iids.iter().map(history).collect();
        let order = rtdb_format::probe::permutation(&iids);
        let unique = distinct(&iids, &order, |a, b| a == b);
        assert!(unique.windows(2).all(|pair| pair[0] < pair[1]));
        let histories: Vec<_> = unique.iter().map(history).collect();
        let mut charged: usize = histories.iter().map(Vec::len).sum();
        let actual = restore_order(&iids, &order, histories, |_| { charged += 1; Ok(()) }).unwrap();
        assert_eq!(actual, expected);
        assert_eq!(charged, expected.iter().map(Vec::len).sum::<usize>());
    }
}

#[test]
fn repeated_history_refuses_before_delivering_an_unfunded_copy() {
    let iids = [Iid::MAX, Iid::MIN, Iid::MAX];
    let order = rtdb_format::probe::permutation(&iids);
    let mut charges = 0;
    let result = restore_order(&iids, &order, vec![vec![], vec![1, 2]], |_| {
        charges += 1;
        if charges == 2 { return Err(row_window_exhausted()); }
        Ok(())
    });
    assert_eq!(charges, 2);
    assert_eq!(result.unwrap_err().code, rtdb_value::errors::ROW_PAGE_UNBOUNDED);
}

#[test]
fn persisted_window_bounds_include_lookahead_and_saturate() {
    assert_eq!(step::window_limits(1, 10), (11, 160));
    assert_eq!(step::window_limits(16, 10), (26, 170));
    assert_eq!(step::window_limits(256, 10), (266, 2560));
    assert_eq!(step::window_limits(usize::MAX, 10), (usize::MAX, 2560));
    assert_eq!(step::window_limits(1, usize::MAX), (usize::MAX, usize::MAX));
}

#[test]
fn a_failed_charge_still_allows_progress_but_cannot_be_forgotten() {
    let mut window = RowWindowAllowance::new(std::num::NonZeroUsize::MIN);
    window.read_persisted(usize::MAX);
    assert!(window.spent());
    assert!(!window.ended());
    window.read(1);
    window.retain();
    window.examine_history_header();
    window.gave();
    assert!(window.ended());
    assert_eq!(window.live_rows.spent(), 1);
    assert_eq!(window.kept.spent(), 1);
    assert_eq!(window.history.spent(), 1);
}
