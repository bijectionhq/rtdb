use rtdb_value::budget::Budget;

use super::*;

mod counted;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod distinct;
use {counted::CountedBatches, distinct::distinct};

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
        let (&tag, lo) = self.range.start().split_first()?;
        let tag_of = |id: EntityId| id.handle_parts(&mut [0; 8]).0;
        let (string, binary) = (tag_of(EntityId::String(String::new())), tag_of(EntityId::Binary(Vec::new())));
        if tag != string && tag != binary { return None; }
        let hi: &[u8] = match self.range.end().map(<[u8]>::split_first) {
            None if tag == binary => &[],
            Some(Some((&end, hi))) if end == tag && !hi.is_empty() => hi,
            Some(Some((&end, []))) if end == tag + 1 => &[],
            _ => return None,
        };
        Some((lo, hi))
    }

    /// Binary payload bounds `[lo, hi)` when the seek lies strictly within [`EntityId::Binary`];
    /// an empty `hi` is unbounded above within binary ids.
    pub(super) fn binary_payload(&self) -> Option<(&[u8], &[u8])> {
        let binary_tag = EntityId::Binary(Vec::new()).handle_parts(&mut [0; 8]).0;
        if self.range.start().first() != Some(&binary_tag) {
            return None;
        }
        self.payload()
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
        if self.range.contains(&id) { return Ok(Some((id.handle_bytes(), iid))); }
        match id {
            EntityId::String(_) | EntityId::Binary(_) => Ok(None),
            _ => Err(unordered_id(table)),
        }
    }

    pub(super) fn meets(&self, keys: Option<&(Vec<u8>, Vec<u8>)>) -> bool {
        let Some((lo, hi)) = self.payload() else { return true };
        keys.is_none_or(|(min, max)| rtdb_format::metadata::byte_bounds_meet((min.as_slice(), max.as_slice()), lo, hi))
    }

    /// Recompute after each nomination. Equal live keys and equal truncated
    /// page bounds can still change the history at the boundary.
    pub(super) fn settled_prefix(
        &self, candidates: &BTreeSet<(Vec<u8>, Iid)>, room: usize,
        following: Option<Option<&(Vec<u8>, Vec<u8>)>>, next_live: Option<&[u8]>,
    ) -> usize {
        let settled = |(key, _): &&(Vec<u8>, Iid)| self.settled(key, following, next_live);
        if self.reverse {
            candidates.iter().rev().take(room).take_while(settled).count()
        } else {
            candidates.iter().take(room).take_while(settled).count()
        }
    }

    /// Whether no page from `following` on and no live key from `next_live` on can hold a key at or before the typed
    /// `key` in the walk's direction. A range across types settles nothing before its last page: page bounds hold
    /// payloads, which do not order it.
    pub(super) fn settled(
        &self, key: &[u8], following: Option<Option<&(Vec<u8>, Vec<u8>)>>, next_live: Option<&[u8]>,
    ) -> bool {
        let ordered = self.payload().is_some();
        let following = following.map(|page| page.filter(|_| ordered).map(slices));
        rtdb_format::key_bound::settles(self.reverse, key.get(1..).unwrap_or_default(), following, next_live)
    }
}

pub(super) fn slices((min, max): &(Vec<u8>, Vec<u8>)) -> (&[u8], &[u8]) { (min.as_slice(), max.as_slice()) }

pub(super) fn next_live_key<'a>(
    runs: &mut [std::iter::Peekable<impl Iterator<Item = (&'a [u8], Iid)>>], reverse: bool,
) -> Option<(usize, &'a [u8], Iid)> {
    runs.iter_mut().enumerate().filter_map(|(run, keys)| {
        keys.peek().map(|&(key, iid)| (run, key, iid))
    }).min_by(|(_, left, _), (_, right, _)| {
        if reverse { right.cmp(left) } else { left.cmp(right) }
    })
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

/// Seeks ordered histories and projects their admitted puts while their Arrow pages are in memory. The caller shows
/// versions at valid times from `valid_from` on; one it leaves later than the cut reads from the cut's time.
pub async fn seek_projected<T: Send>(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, table: &TableRef, at: Cut, seeks: &[KeySeek<'_>],
    valid: rtdb_typed::filter::ValidSelect, valid_from: Timestamp,
    counts: &(dyn Fn(&[ProjectedEvent<T>]) -> bool + Send + Sync),
    allowance: Option<&mut RowWindowAllowance>, admission: &mut Admission,
    project: impl Fn(&EventRef<'_>) -> Result<Option<T>> + Send + Sync, retained_bytes: impl Fn(&T) -> usize + Send + Sync,
) -> Result<RangeSeek<ProjectedEvent<T>>> {
    seek_projected_with_zone_map(head, storage, table, at, seeks, valid, valid_from, counts, allowance, admission, None, None, project, retained_bytes).await
}

/// Seeks ordered histories with automatic O(1) `RTDBDIR3` [`rtdb_format::zone_map::ZoneMapQuery`]
/// page pruning before fetching or decoding persisted Arrow IPC pages.
///
/// Cold tables absent from `head`'s resident view are made resident for this read automatically.
#[allow(clippy::too_many_arguments)]
pub async fn seek_projected_with_zone_map<T: Send>(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, table: &TableRef, at: Cut, seeks: &[KeySeek<'_>],
    valid: rtdb_typed::filter::ValidSelect, valid_from: Timestamp,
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
    valid: rtdb_typed::filter::ValidSelect, valid_from: Timestamp,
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
        &mut |event| charge.hold(EVENT_OVERHEAD.saturating_add(event.put.as_ref().map_or(0, &retained_bytes))),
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
    valid: rtdb_typed::filter::ValidSelect,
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
    valid: rtdb_typed::filter::ValidSelect,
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
    let scratch_per_key = size_of::<usize>() + size_of::<Iid>() + size_of::<Vec<ProjectedEvent<T>>>();
    let scratch = if !iids.is_sorted_by(|left, right| left < right) {
        Some(reader.memory.reserve(iids.len().saturating_mul(scratch_per_key))?)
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
    let size = |event: &ProjectedEvent<T>| EVENT_OVERHEAD.saturating_add(event.put.as_ref().map_or(0, &retained_bytes));
    let (histories, work) = reader.seek_iids_projecting_with_zone_map(
        table, probes, put_columns, SeekVersions::VisibleWithin(valid), &open, zone_map, stats,
        &mut |event| charge.hold(size(event)),
    ).await?;
    let Some(order) = order else { return Ok((histories, work)) };
    let histories = restore_order(iids, &order, histories, |event| charge.hold(size(event)))?;
    Ok((histories, work))
}

#[allow(clippy::indexing_slicing, reason = "`order` is a permutation of the places in `iids`.")]
fn restore_order<T: Clone>(
    iids: &[Iid], order: &[usize], histories: Vec<Vec<T>>, mut charge: impl FnMut(&T) -> Result<()>,
) -> Result<Vec<Vec<T>>> {
    let mut output = vec![Vec::new(); iids.len()];
    let groups = order.chunk_by(|&a, &b| iids[a] == iids[b]);
    for (group, history) in groups.zip(histories) {
        let [last, others @ ..] = group else { continue };
        for &index in others {
            for event in &history { charge(event)?; }
            output[index] = history.clone();
        }
        output[*last] = history;
    }
    Ok(output)
}

/// A prefix of one ownership run with complete histories for the examined IIDs.
pub struct IidWindow<T> {
    pub histories: Vec<(Iid, Vec<ProjectedEvent<T>>)>,
    /// First cell left for the next page, absent when this run was exhausted.
    pub next: Option<u64>,
}

/// Resolves a physical-IID prefix at one retained cut, without splitting any cell.
pub async fn seek_iid_window<T: Send>(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, table: &TableRef, at: Cut,
    valid_from: Timestamp, cells: rtdb_domain::cell::CellRange, target: std::num::NonZeroUsize, admission: &mut Admission,
    project: impl Fn(&EventRef<'_>) -> Result<Option<T>> + Send + Sync, retained_bytes: impl Fn(&T) -> usize + Send + Sync,
) -> Result<IidWindow<T>> {
    const MAX_CELL_ROWS: usize = 4096;
    if target.get() > MAX_CELL_ROWS { return Err(row_window_exhausted()); }
    if at != head.cut() {
        head.check_not_undone(at.basis.position())?;
    }
    if !head.unresident([table]).is_empty() {
        return Err(Anomaly::from_code(crate::errors::RANGE_SEEK_UNRESIDENT, "An IID window needs a resident table"));
    }
    let reader = Reader::new(head, storage, at, Arc::clone(admission.reservation_mut().budget()))?
        .showing_from(head.shown_from(table, at)).from_valid(valid_from);
    let lo = Iid((u128::from(cells.start) << 64).to_be_bytes());
    let hi = Iid(((cells.end_wide() - 1) << 64 | u128::from(u64::MAX)).to_be_bytes());
    let selection = EventSelection::Span(lo, hi);
    let cold_tries = reader.resolve_cold_files(table, None).await?;
    let tries: Vec<_> = reader.history_files(table)?.into_iter().chain(cold_tries.iter()).filter(|trie| {
        trie.iids.is_none_or(|iids| {
            let (lo, hi) = iids.bounds();
            selection.meets(lo, hi)
        })
    }).collect();
    let mut keyed = reader.open_history_files(table, &tries).await?;

    let wanted = target.get() + 1;
    let mut iids = reader.iid_prefix(table, (lo, hi), &tries, &mut keyed, wanted).await?;
    let next = if let (Some(first), Some(boundary)) = (iids.first(), iids.get(target.get())) {
        let (first, boundary) = (first.cell(), boundary.cell());
        if first == boundary {
            // A dense first cell is indivisible, even when the caller's target is one.
            let (cell_lo, cell_hi) = (Iid((u128::from(first) << 64).to_be_bytes()),
                Iid(((u128::from(first) << 64) | u128::from(u64::MAX)).to_be_bytes()));
            iids = reader.iid_prefix(table, (cell_lo, cell_hi), &tries, &mut keyed, MAX_CELL_ROWS + 1).await?;
            if iids.len() > MAX_CELL_ROWS {
                return Err(row_window_exhausted());
            }
            first.checked_add(1).filter(|next| u128::from(*next) < cells.end_wide())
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
        None, &open, &mut |event| charge.hold(EVENT_OVERHEAD.saturating_add(event.put.as_ref().map_or(0, &retained_bytes)))).await?;
    Ok(IidWindow { histories: iids.into_iter().zip(histories).collect(), next })
}

/// Minimum IID-partitioned persisted trie leaf blocks a bounded row window may scan.
/// Covers a depth-2 4-way IID radix trie (16 leaves) even for `limit = 1` non-point range seeks.
const MIN_PERSISTED_WINDOW_BLOCKS: usize = 16;

/// Maximum IID-partitioned persisted trie leaf blocks a bounded row window may scan.
/// Keeps unindexed persisted range scans bounded even for large page limits.
const MAX_PERSISTED_WINDOW_BLOCKS: usize = 256;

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
/// of `page_limit` so ordered `_id` range seeks over IID-partitioned flushed tries succeed while
/// genuinely unbounded persisted scans still refuse before decoding.
///
/// A window that gave a key out does not refuse: it ends early, and the caller goes on after its last key. The history of a
/// key is read whole once the key is settled, so the versions of one row cannot refuse a window either.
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
        let rows = limit.get().saturating_add(page_limit);
        let persisted_blocks = limit
            .get()
            .saturating_add(1)
            .clamp(MIN_PERSISTED_WINDOW_BLOCKS, MAX_PERSISTED_WINDOW_BLOCKS);
        let persisted_rows = persisted_blocks.saturating_mul(page_limit);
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

    /// Whether the window ends before its limit.
    pub(super) fn ended(&self) -> bool { self.gave && self.over }

    pub(super) fn has_given(&self) -> bool { self.gave }

    /// Notes that more would be read than the window may read.
    pub(super) fn overrun(&mut self) { self.over = true; }

    pub(in crate::persisted) fn read(&mut self, rows: usize) -> Result<()> {
        charge(&mut self.live_rows, rows)
    }

    pub(in crate::persisted) fn read_persisted(&mut self, rows: usize) -> Result<()> {
        charge(&mut self.persisted_rows, rows)
    }

    #[cfg(test)]
    pub(in crate::persisted) fn remaining_persisted(&self) -> usize {
        self.persisted_rows.left() as usize
    }

    /// Charges the rows of a page read for the histories of settled keys.
    pub(super) fn read_history(&mut self, rows: usize) { self.over |= charge(&mut self.persisted_rows, rows).is_err(); }

    pub(super) fn retain(&mut self) { self.over |= charge(&mut self.kept, 1).is_err(); }

    pub(super) fn examine_history_header(&mut self) { self.over |= charge(&mut self.history, 1).is_err(); }
}

/// Spends all of `ask`, or refuses the page and spends nothing.
fn charge<U>(budget: &mut Budget<U>, ask: usize) -> Result<()> {
    if budget.spend(ask as u64) { Ok(()) } else { Err(row_window_exhausted()) }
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
pub(super) fn view_at(head: &impl ReadBasis, cut: Cut) -> Result<(Snapshot, i64, bool)> {
    let position = cut.basis.version().tx_id()
        .ok_or_else(|| Anomaly::from_code(crate::errors::QUERY_BASIS, "SQL does not support this log position"))?.0;
    let at_head = head.snapshot().tx_basis().is_none_or(|basis| position >= basis.tx_id.0);
    let snapshot = if at_head { head.snapshot().clone() } else { head.snapshot().clone().with_system_time_cap(Some(cut.system_time))? };
    Ok((snapshot, position, at_head))
}

/// The live files holding `iid`, or all of them. With a `floor`, those that may hold a version current at a valid and a
/// system time both at or after it: a historical file is skipped once its date does not pass the floor, unless a fork's
/// cap hides the version that closed one of its rows. A dated file does hold current versions: compaction files a row
/// with a bounded valid time under the date that time ends by.
pub(super) fn files_at<'s>(snapshot: &'s Snapshot, floor: Option<Timestamp>, table: &TableRef, iid: Option<Iid>) -> Result<Vec<&'s CatalogTrie>> {
    Ok(snapshot.trie_entries(table)?.into_iter().filter(|trie| {
        floor.is_none_or(|floor| trie.may_hold_at(floor))
            && iid.is_none_or(|iid| rtdb_format::metadata::iid_path::path_contains(trie.key.part(), iid))
    }).collect())
}

/// How a batch names `label`: as its digest under the lineage secret, because a batch's row and record outlive the erase of
/// the rows it changed. The unknown label stands for itself.
pub fn batch_label(keys: &LineageKeys, label: &[u8]) -> Vec<u8> {
    if label == time_map::UNKNOWN_LABEL { label.to_vec() } else { keys.batch_label(label).to_vec() }
}

/// The labels that a scope reads, as batches name them.
#[derive(Clone, Debug)]
pub struct BatchScope(BTreeSet<Vec<u8>>);

impl BatchScope {
    pub fn reading(keys: &LineageKeys, read: &BTreeSet<Vec<u8>>) -> Self {
        Self(read.iter().map(|label| batch_label(keys, label)).collect())
    }

    /// Whether the scope could read a row that a batch naming `named` changed.
    fn meets(&self, named: &[u8]) -> bool {
        if named == time_map::UNKNOWN_LABEL { !self.0.is_empty() } else { self.0.contains(named) }
    }

    pub(super) fn meets_any(&self, named: Option<&Value>) -> bool {
        let meets = |label: &Value| binary_cell(Some(label)).is_some_and(|label| self.meets(label));
        match named {
            Some(Value::List(labels)) => labels.iter().any(|label| meets(&label)),
            Some(Value::Set(labels)) => labels.iter().any(meets),
            _ => false,
        }
    }
}

/// The projected basis of `cut` under `scope`: how many batches wrote, ended or erased a row under a label the scope reads,
/// from the newest restore record at or below the cut, whose position the count starts at ([`rtdb_typed::changes::scoped_number`]).
pub async fn projected_basis(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, cut: Cut, scope: &LabelScope,
) -> Result<u64> {
    let through = cut.basis.position();
    let restored = head.restored_by(through);
    let first = if restored == 0 { 0 } else { restored.saturating_add(1) };
    let seen = if first > through { 0 } else { counted_batches(head, storage, memory, cut, first..=through, scope).await?.meeting };
    Ok(rtdb_typed::changes::scoped_number(restored, seen))
}

/// Whether the batch at `position` names a label that `scope` reads, or none where its row is not held.
pub async fn batch_names(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, position: u64, scope: &LabelScope,
) -> Result<Option<bool>> {
    let counted = counted_batches(head, storage, memory, head.cut(), position..=position, scope).await?;
    Ok((counted.held > 0).then_some(counted.meeting > 0))
}

/// Whether a batch that the live index holds names a label of `scope`.
pub fn live_batch_names(batch: &crate::live::LiveBatch, scope: &BatchScope) -> bool {
    batch.labels.iter().any(|label| scope.meets(label))
}

/// Whether the stored row of a batch names a label of `scope`, or none for an event that holds no row.
pub fn batch_row_names(event: &StoredEvent, scope: &BatchScope) -> Option<bool> {
    let StoredOperation::Put(cells) = &event.operation else { return None };
    Some(scope.meets_any(cells.get(time_map::BATCH_LABELS)))
}

async fn counted_batches(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, cut: Cut,
    positions: std::ops::RangeInclusive<u64>, scope: &LabelScope,
) -> Result<CountedBatches> {
    let table = batches_table();
    let head = head.make_resident(std::slice::from_ref(&table)).await?;
    let reader = Reader::new(&head, storage, cut, Arc::clone(memory))?;
    let scope = BatchScope::reading(reader.snapshot.lineage_keys(), &scope.read);
    let live = reader.snapshot.live().batches();
    let mut counted = CountedBatches::default();
    for (&position, batch) in live.range(positions.clone()) {
        if batch.t <= cut.system_time && reader.snapshot.admits_index_version(position, batch.t) {
            counted.add(live_batch_names(batch, &scope));
        }
    }
    reader.visit(&table, (batch_iid(*positions.start()), batch_iid(*positions.end())), &mut |event| {
        // A flush publishes the batch table before the live index absorbs the cut.
        if batch_pos(event.iid).is_some_and(|position| !live.contains_key(&position))
            && let StoredOperation::Put(cells) = &event.operation
        {
            counted.add(scope.meets_any(cells.get(time_map::BATCH_LABELS)));
        }
        Ok(())
    }).await?;
    Ok(counted)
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
