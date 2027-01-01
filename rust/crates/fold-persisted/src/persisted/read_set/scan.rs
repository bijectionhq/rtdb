
use rtdb_value::error::public;
use super::*;
use crate::unread_cell::{judged_row, told};
use crate::persisted::{page_choice::Rows, page_fetch::halves, row_at_cut::{Answer, Place, answer, placed, within}};
use rtdb_catalog::rebuild_account::{RebuildReason, RebuildScope};
use rtdb_fold_core::erasure::{LineageErasures, Slot};
use rtdb_storage_encoding::coord::Version;
use rtdb_value::error::FaultKind;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod scan_step;

use scan_step::{self as step, GroupNext, GroupRead};

/// A table whose rows a census counts.
struct CountedTable<'a> {
    definition: Option<&'a crate::meta::BranchTable>,
    generation: u64,
    /// The last cut whose rows count.
    last: Cut,
}

impl<'a> CountedTable<'a> {
    /// How the census of `head` at `cut` counts `table`, or none where it counts no row of it.
    fn at(head: &'a crate::HeadState, table: &TableRef, cut: Cut) -> Option<Self> {
        let definition = head.meta.definition_at_version(table, cut.basis.version());
        if !step::counts_table(crate::census::includes(table), definition.map(|definition| definition.dropped)) { return None; }
        let generation = definition.map_or(0, |definition| definition.generation);
        // No restore undoes a row of such a table, so a census at its cut counts every one that the head reads.
        let last = if rtdb_storage_encoding::id::survives_restore(table) { head.cut() } else { cut };
        Some(Self { definition, generation, last })
    }
}

/// Whether `event` was written after the cut at `time` and `position`. Every rebuild from a history asks here. A version whose
/// position is below zero lies on neither side, so it refuses the rebuild.
fn above(event: &StoredEvent, time: Timestamp, position: u64) -> Result<bool> {
    match placed(event.system_from.0, event.position.map(|position| position.transaction.0), time.0, position) {
        Place::Within => Ok(false),
        Place::Above => Ok(true),
        Place::Damaged => Err(crate::errors::CORRUPT_DATA_FILE.because(format!(
            "A stored version of row {:?} has a transaction position below zero", event.iid))),
    }
}

fn weighed(event: &StoredEvent, last: Cut) -> Result<crate::census::CensusEvent> {
    Ok(crate::census::CensusEvent {
        erase: matches!(event.operation, StoredOperation::Erase),
        put: matches!(event.operation, StoredOperation::Put(_)),
        after_cut: above(event, last.system_time, last.basis.position())?,
        written: rtdb_format::event::written_basis(event).map(|basis| basis.position()),
    })
}

/// Counts in `census`, which [`rebuild_census`] made of a fork at `cut`, the rows that `parent` erased after it, and gives
/// for each table how many of them have no image left.
///
/// The erase masks hid those rows from the rebuild. The fork showed them until the erase, so its census holds them until its
/// record of the mask settles their counts. A row that another erase hides stays out: the parent can have settled such a row
/// already in a count that the fork inherited.
pub async fn count_rows_erased_after(
    head: &crate::HeadState, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, cut: Cut, parent: [u8; 16],
    census: &mut crate::census::CensusFold,
) -> Result<BTreeMap<TableRef, u64>> {
    let mut gone = BTreeMap::new();
    let Some(ErasedAbove { all, others, erased, _left }) = rows_erased_above(head, memory, cut.basis.position(), parent).await? else {
        return Ok(gone);
    };
    let hidden = HiddenRows { head, open: head.without_masks(), storage, memory, all, others, cut };
    for (table, iids) in erased {
        let lost = hidden.count_in(&table, iids, census).await?;
        if lost > 0 { gone.insert(table, lost); }
    }
    Ok(gone)
}

/// What [`rows_erased_above`] found in the masks.
struct ErasedAbove {
    /// Every erase mask, including those of the parent above the cut.
    all: LineageErasures,
    /// The erases that hide a row beside those of the parent.
    others: LineageErasures,
    erased: BTreeMap<TableRef, BTreeSet<Iid>>,
    /// The memory that the whole masks were read under. It is held as long as the answer.
    _left: Option<crate::snapshot::LeftRows>,
}

/// The rows that `parent` erased above the position `cut`, and the erases that hide a row whether those stand or not.
///
/// Another erase can hide such a row too, so the masks are asked whole. They are read only where an erase above the cut names a
/// row.
async fn rows_erased_above(
    head: &crate::HeadState, memory: &Arc<MemoryBudget>, cut: u64, parent: [u8; 16],
) -> Result<Option<ErasedAbove>> {
    let held = crate::head::masks(head);
    let left_above = held.left_out(None).iter().any(|&(issuer, position)| step::erased_above(issuer == parent, position, cut));
    if !left_above && held.without_rows_erased_above(parent, cut).is_none() { return Ok(None); }
    let (masks, _left) = head.snapshot().whole_masks(None, memory).await?;
    let Some((others, erased)) = masks.without_rows_erased_above(parent, cut) else { return Ok(None) };
    let all = head.meta.source_erasures(&masks).into_owned();
    Ok(Some(ErasedAbove { all, others: head.meta.source_erasures(&others).into_owned(), erased, _left }))
}

/// What a fork's census takes back of a row that its parent erased after the cut.
enum HiddenRow {
    /// Its versions, oldest first, under the memory that holds them.
    Counted(Vec<StoredEvent>, Arc<MemoryReservation>),
    Uncounted,
    /// The row has no image left.
    Lost,
}

/// The rows that a parent erased after the cut of its fork, as the history without that erase holds them.
struct HiddenRows<'a> {
    head: &'a crate::HeadState,
    open: crate::HeadState,
    storage: &'a Arc<BufferPool>,
    memory: &'a Arc<MemoryBudget>,
    /// Every erase mask, including those of the parent above the cut.
    all: LineageErasures,
    /// The erases that hide a row beside those of the parent.
    others: LineageErasures,
    cut: Cut,
}

impl HiddenRows<'_> {
    /// Counts the rows `iids` of `table`, and gives how many of them have no image left.
    async fn count_in(&self, table: &TableRef, iids: BTreeSet<Iid>, census: &mut crate::census::CensusFold) -> Result<u64> {
        let mut lost = 0;
        let Some(counted) = CountedTable::at(self.head, table, self.cut) else { return Ok(lost) };
        let resident = self.open.make_resident(std::slice::from_ref(table)).await?;
        let reader = Reader::history(&resident, self.storage, Arc::clone(self.memory))?;
        let table_id = crate::census::table_id(self.head.snapshot().lineage_keys(), table);
        for iid in iids {
            match self.row(&reader, table, iid, &counted).await? {
                HiddenRow::Uncounted => {}
                HiddenRow::Lost => lost += 1,
                HiddenRow::Counted(events, _charge) => {
                    census.erase((table_id, iid))?;
                    for event in events { census.apply_event(table, counted.definition, table_id, self.cut.system_time, event)?; }
                }
            }
        }
        Ok(lost)
    }

    async fn row(&self, reader: &Reader<'_>, table: &TableRef, iid: Iid, counted: &CountedTable<'_>) -> Result<HiddenRow> {
        use crate::census::{NewestImage, newest_image};

        let Some((mut events, charge)) = self.returned(reader, table, iid, counted).await? else { return Ok(HiddenRow::Lost) };
        events.sort_unstable_by_key(|event| event.header().precedence());
        let Some(newest) = events.last() else { return Ok(HiddenRow::Uncounted) };
        Ok(match newest_image(self.emptied(table, newest), self.slot(table, newest).is_some()) {
            NewestImage::Held => HiddenRow::Counted(events, charge),
            NewestImage::Ended => HiddenRow::Uncounted,
            NewestImage::Lost => HiddenRow::Lost,
        })
    }

    fn emptied(&self, table: &TableRef, newest: &StoredEvent) -> bool {
        step::image_emptied(
            matches!(newest.operation, StoredOperation::Erase),
            matches!(newest.operation, StoredOperation::Redacted),
            matches!(newest.operation, StoredOperation::Delete(_))
                && self.all_slot(table, newest) == Some(Slot::Tombstone),
        )
    }

    /// The versions of a row that return to the census, or none where the key of the row is lost.
    async fn returned(
        &self, reader: &Reader<'_>, table: &TableRef, iid: Iid, counted: &CountedTable<'_>,
    ) -> Result<Option<(Vec<StoredEvent>, Arc<MemoryReservation>)>> {
        use crate::census::{Returned, returned};

        let mut events = Vec::new();
        let mut held = 4096_usize;
        let mut scratch = self.memory.reserve(held)?;
        let read = reader.visit(table, (iid, iid), &mut |mut event| {
            let slot = self.slot(table, &event);
            let weighed = weighed(&event, counted.last)?;
            match returned(weighed, counted.generation, slot == Some(Slot::Erased), slot == Some(Slot::Tombstone)) {
                Returned::Out => return Ok(()),
                Returned::Removal => event = StoredEvent { operation: StoredOperation::DELETE, ..event },
                Returned::Whole => {}
            }
            held = step::grown(held, event_bytes(&event)?);
            grow(&mut scratch, held)?;
            events.push(event);
            Ok(())
        }).await;
        if read.as_ref().is_err_and(|error| error.has_detail(public::KEY_LOST)) { return Ok(None); }
        told(table, read)?;
        Ok(Some((events, scratch)))
    }

    /// How another erase than the parent's hides `event`.
    fn slot(&self, table: &TableRef, event: &StoredEvent) -> Option<Slot> {
        let version = event.header().version();
        self.others.slot(table, event.iid, event.system_from, version.transaction_version().0, version.ordinal())
    }

    /// How any erase in the lineage hides `event`, including the parent's above the cut.
    fn all_slot(&self, table: &TableRef, event: &StoredEvent) -> Option<Slot> {
        let version = event.header().version();
        self.all.slot(table, event.iid, event.system_from, version.transaction_version().0, version.ordinal())
    }
}

pub async fn rebuild_census(
    head: &crate::HeadState, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, cut: Cut,
) -> Result<crate::census::CensusFold> {
    let mut census = crate::census::CensusFold::empty();
    census.advance(cut.system_time)?;
    let tables = head.catalog().tables().chain(head.snapshot().table_names()).collect::<BTreeSet<_>>();
    for table in tables { count_table(head, storage, memory, cut, table, &mut census).await?; }
    Ok(census)
}

/// Incrementally refreshes [`CensusFold`] for only the named `tables`, preserving every
/// other table's counted rows and totals from `head.meta.census_fold()`.
pub async fn rebuild_census_tables(
    head: &crate::HeadState, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, cut: Cut, tables: &[TableRef],
) -> Result<crate::census::CensusFold> {
    let mut census = head.meta.census_fold().clone();
    census.advance(cut.system_time)?;
    for table in tables {
        if !crate::census::includes(table) { continue; }
        let table_id = crate::census::table_id(head.snapshot().lineage_keys(), table);
        census.drop_table(table_id)?;
        count_table(head, storage, memory, cut, table, &mut census).await?;
    }
    Ok(census)
}

/// Counts in `census` the rows that `table` holds at `cut`. Rows that do not fit the memory together are counted in parts.
async fn count_table(
    head: &crate::HeadState, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, cut: Cut, table: &TableRef,
    census: &mut crate::census::CensusFold,
) -> Result<()> {
    let Some(CountedTable { definition, generation, last }) = CountedTable::at(head, table, cut) else { return Ok(()) };
    let has_persisted = head.catalog().tables().any(|t| t == table) || head.cold_archive(table).is_some();
    if !has_persisted {
        return count_table_live(head, memory, cut, table, definition, generation, last, census);
    }
    let resident = head.make_resident(std::slice::from_ref(table)).await?;
    let reader = Reader::history(&resident, storage, Arc::clone(memory))?;
    let table_id = crate::census::table_id(head.snapshot().lineage_keys(), table);
    let mut spans = vec![(0u128, u128::MAX)];
    while let Some((lower, upper)) = spans.pop() {
        let mut events = Vec::new();
        let mut held = 4096_usize;
        let mut scratch = memory.reserve(held)?;
        let range = (Iid(lower.to_be_bytes()), Iid(upper.to_be_bytes()));
        let visited = reader.visit(table, range, &mut |event| {
            if !crate::census::census_counts(weighed(&event, last)?, generation) { return Ok(()); }
            held = step::grown(held, event_bytes(&event)?);
            grow(&mut scratch, held)?;
            events.push(event);
            Ok(())
        }).await;
        if step::splits_span(exhausted(&visited), lower, upper) {
            let (low, high) = halves(lower, upper);
            spans.extend([high, low]);
            continue;
        }
        told(table, visited)?;
        events.sort_unstable_by_key(|event| (event.iid, event.header().precedence()));
        for event in events { census.apply_event(table, definition, table_id, cut.system_time, event)?; }
    }
    Ok(())
}

/// Zero-`StoredEvent` live-only census recount for tables with no persisted catalog files or cold archive.
/// Mirrors [`count_table`]'s `Reader::visit` filtering, erasure masking, precedence sorting, and measurement
/// directly over live [`IndexBatch`] rows.
#[allow(clippy::too_many_arguments)]
fn count_table_live(
    head: &crate::HeadState,
    memory: &Arc<MemoryBudget>,
    cut: Cut,
    table: &TableRef,
    definition: Option<&crate::meta::BranchTable>,
    generation: u64,
    last: Cut,
    census: &mut crate::census::CensusFold,
) -> Result<()> {
    use rtdb_fold_core::erasure::{EraseMark, EventMask};
    use rtdb_schema_vocab::SystemColumn;
    use rtdb_storage_encoding::coord::Cut as Basis;
    use rtdb_storage_encoding::time::{EventHeader, EventOp};

    let snapshot = head.snapshot();
    let table_id = crate::census::table_id(snapshot.lineage_keys(), table);
    let masks = snapshot.lineage_erasures();
    let table_erased = (!masks.is_empty()).then(|| masks.table(table)).flatten();
    let written_col = SystemColumn::WrittenBasis.name();

    struct LiveCountRow<'a> {
        header: EventHeader,
        batch: &'a crate::live::IndexBatch,
        row: usize,
        masked_delete: bool,
    }

    let mut rows: Vec<LiveCountRow<'_>> = Vec::new();
    for segment in snapshot.iter_segments(table) {
        rows.reserve(segment.row_count() as usize);
        for batch in segment.batches() {
            let is_compact = batch.is_compact();
            for (row, &header) in batch.headers().iter().enumerate() {
                let after_cut = match placed(
                    header.system_from.0,
                    header.position.map(|p| p.transaction.0),
                    last.system_time.0,
                    last.basis.position(),
                ) {
                    Place::Within => false,
                    Place::Above => true,
                    Place::Damaged => {
                        return Err(crate::errors::CORRUPT_DATA_FILE.because(format!(
                            "A stored version of row {:?} has a transaction position below zero",
                            header.iid
                        )));
                    }
                };
                let mask = if masks.is_empty() {
                    EventMask::Retain
                } else if is_compact {
                    crate::erasure::compact_event_mask_with_table(masks, table_erased, table, batch, row)?
                } else {
                    let ev = batch.view().borrow_event(row)?;
                    crate::erasure::page_event_mask_with_table(masks, table_erased, table, &ev, memory)?
                };
                let (masked_delete, census_event) = match mask {
                    EventMask::Erase => continue,
                    EventMask::Delete | EventMask::Redact => (
                        true,
                        crate::census::CensusEvent { erase: false, put: false, after_cut, written: None },
                    ),
                    EventMask::Retain => {
                        let written = if header.op == EventOp::Put {
                            batch.put_binary_cell(row, written_col)?
                                .and_then(|bytes| Basis::from_bytes(bytes).ok())
                                .map(|basis| basis.position())
                        } else {
                            None
                        };
                        (
                            false,
                            crate::census::CensusEvent {
                                erase: header.op == EventOp::Erase,
                                put: header.op == EventOp::Put,
                                after_cut,
                                written,
                            },
                        )
                    }
                };
                if !crate::census::census_counts(census_event, generation) {
                    continue;
                }
                rows.push(LiveCountRow {
                    header,
                    batch,
                    row,
                    masked_delete,
                });
            }
        }
    }
    rows.sort_unstable_by_key(|r| (r.header.iid, r.header.precedence()));
    for r in rows {
        if r.masked_delete {
            let version = r.header.version();
            let mark = EraseMark {
                time: r.header.system_from,
                version: version.transaction_version().0,
                ordinal: version.ordinal(),
            };
            census.apply(
                (table_id, r.header.iid),
                cut.system_time,
                r.header.valid_time,
                mark,
                crate::census::CountedChange::Delete,
            )?;
        } else {
            census.apply_index_batch_row(table, definition, table_id, cut.system_time, r.batch, r.row)?;
        }
    }
    Ok(())
}

/// Whether a read ended because its memory did not hold the rows. It is then tried again with fewer of them.
fn exhausted<T>(read: &Result<T>) -> bool { read.as_ref().is_err_and(|error| error.is_memory_exhausted()) }

/// The newest version of each row among those it was given, in any order.
#[derive(Default)]
struct NewestVersions {
    versions: BTreeMap<Iid, StoredEvent>,
    bytes: usize,
}

impl NewestVersions {
    /// Keeps `event` if it is the newest of its row so far, and lets the one it replaces go.
    fn take(&mut self, event: StoredEvent) -> Result<()> {
        let bytes = event_bytes(&event)?;
        let replaced = match self.versions.get(&event.iid) {
            Some(held) if !super::later::is_later(Some(held.header().precedence()), event.header().precedence()) => return Ok(()),
            Some(held) => event_bytes(held)?,
            None => 0,
        };
        self.bytes = step::replaced(self.bytes, replaced, bytes);
        self.versions.insert(event.iid, event);
        Ok(())
    }
}

/// The storage keys of those of `iids` that `head` holds a version of. No erase mask is applied, so a row that a mask hides is
/// named as well. Only the key column is read.
pub async fn unmasked_row_keys(
    head: &crate::HeadState, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, table: &TableRef, iids: &BTreeSet<Iid>,
) -> Result<Vec<Vec<u8>>> {
    if iids.is_empty() { return Ok(Vec::new()); }
    let open = head.without_masks();
    let resident = open.make_resident(std::slice::from_ref(table)).await?;
    let reader = Reader::history(&resident, storage, Arc::clone(memory))?;
    let iids: Vec<Iid> = iids.iter().copied().collect();
    Ok(reader.stored_keys(table, &iids).await?.into_values().collect())
}

fn live_versions(
    reader: &Reader<'_>, table: &TableRef, scratch: &mut Arc<MemoryReservation>, held: &mut usize,
) -> Result<std::collections::BTreeSet<rtdb_storage_encoding::time::RowVersion>> {
    let mut live = std::collections::BTreeSet::new();
    // A tree node may be less than half full, so an entry takes at most three times its key.
    let stride = 3 * size_of::<rtdb_storage_encoding::time::RowVersion>();
    for segment in reader.snapshot.iter_segments(table) {
        *held = step::live_charge(*held, segment.row_count() as usize, stride);
        grow(scratch, *held)?;
        live.extend(segment.batches().flat_map(|batch| batch.headers()).map(|row| row.version()));
    }
    Ok(live)
}

fn rebuild_event(
    row: std::result::Result<StoredEvent, RebuildReason>, time: Timestamp, position: u64,
    filed: bool, still_live: impl FnOnce(&StoredEvent) -> bool,
) -> Result<std::result::Result<StoredEvent, RebuildReason>> {
    let event = match row { Ok(event) => event, Err(why) => return Ok(Err(why)) };
    if above(&event, time, position)? { return Ok(Err(RebuildReason::Above)); }
    Ok(match answer(true, filed, filed && still_live(&event)) {
        Answer::Taken => Ok(event),
        Answer::Unselected => Err(RebuildReason::Unselected),
        Answer::Live => Err(RebuildReason::Live),
    })
}

fn rebuild_table(
    table: &TableRef, events: &mut [StoredEvent], batch_times: bool, memory: &Arc<MemoryBudget>,
) -> Result<LiveTable> {
    use crate::live::{IndexBatch, TableWrite};
    use rtdb_format::trie::TrieConfig;

    newest_first(events);
    events.reverse();
    let mut rows = LiveTable::new(table.clone(), TrieConfig::default());
    for batch in events.chunk_by(|left, right| left.system_from == right.system_from) {
        let [first, ..] = batch else { continue };
        let columns = if batch_times {
            rtdb_fold_core::temporal::time_map::batches_columns()
        } else {
            IndexBatch::inferred_event_put_types(batch).unwrap_or_default()
        };
        let copied = IndexBatch::copy_events(batch, &columns, memory)?;
        rows = rows.append(&TableWrite::new(columns, Some(copied)), first.system_from)?;
    }
    Ok(rows)
}

fn append_live_batches(
    reader: &Reader<'_>, sources: &mut Sources, time: Timestamp, position: u64,
    scratch: &mut Arc<MemoryReservation>, held: &mut usize, events: &mut Vec<StoredEvent>,
) -> Result<()> {
    // A live batch is in no segment.
    for (&at, batch) in reader.snapshot.live().batches() {
        if !within(batch.t.0, Some(at), time.0, position) {
            sources.leave(None, &RebuildReason::Above)?;
            continue;
        }
        sources.keep(None)?;
        let event = crate::persisted::batch_time_event(at, batch)?;
        *held = step::grown(*held, event_bytes(&event)?);
        grow(scratch, *held)?;
        events.push(event);
    }
    Ok(())
}

/// Rebuild every event at the certified cut.
pub async fn whole_rows_at_cut(
    head: &crate::HeadState, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>,
    table: &TableRef, position: u64, time: Timestamp,
) -> Result<AccountedRows> {
    let resident = head.make_resident(std::slice::from_ref(table)).await?;
    let mut reader = Reader::history(&resident, storage, Arc::clone(memory))?;
    // An archived run above the cut is read too: its rows are then counted as such, and not missed.
    reader.cold_window = Some(crate::persisted::ColdReadWindow { from: Timestamp::MIN, to: Timestamp::MAX });
    let mut sources = Sources::of(&resident, &reader, table).await?;
    let scope = RebuildScope { filtered: false, receipts: *table == receipts_table() };
    let mut scratch = memory.reserve(4096)?;
    let mut held = 4096_usize;
    let batch_times = *table == batches_table();
    // A batch time is in a file and live until its whole flush group landed, and the live one then stands for both. A row
    // leaves the live index with its file, and is asked the same here: a new file that held it twice could never be merged.
    let batches = reader.snapshot.live().batches();
    let live = live_versions(&reader, table, &mut scratch, &mut held)?;
    let still_live = |event: &StoredEvent| step::still_live(
        live.contains(&event.header().version()), batch_times,
        rtdb_fold_core::temporal::time_map::batch_pos(event.iid).is_some_and(|at| batches.contains_key(&at)),
    );
    let selected = EventSelection::Span(Iid::MIN, Iid::MAX);
    let mut events = Vec::new();
    told(table, reader.visit_judged(table, selected, None, None, None, None, |file, row| {
        let taken = rebuild_event(row, time, position, file.is_some(), &still_live)?;
        let mut event = match taken {
            Ok(event) => event,
            Err(why) => return sources.leave(file, &why),
        };
        sources.keep(file)?;
        held = step::grown(held, event_bytes(&event)?);
        grow(&mut scratch, held)?;
        event.recency = None;
        events.push(event);
        Ok(())
    }).await)?;
    if batch_times {
        append_live_batches(&reader, &mut sources, time, position, &mut scratch, &mut held, &mut events)?;
    }
    let account = sources.settle(&scope)?;
    let rows = rebuild_table(table, &mut events, batch_times, memory)?;
    Ok(AccountedRows { rows, account })
}

/// What one segment's index sections are derived again from (round-27 E1 repair, `dev/architecture/index.md`): every event
/// the file or live segment holds, as every read takes it (under its fork cap and the lineage's erase masks), and each of their rows'
/// whole retained history in the snapshot, newest first, which holds the versions the file's events retract.
pub struct SectionRows {
    pub events: Vec<StoredEvent>,
    pub histories: BTreeMap<Iid, Vec<StoredEvent>>,
    pub(super) _charge: Arc<MemoryReservation>,
}

/// The most bytes of rows that one group of [`file_row_groups`] holds. The entries that are derived of a group can take
/// many times that before they are charged: a text index has one for each different word of each row.
const GROUP_BYTES: usize = 2 << 20;

/// Streams disjoint IID groups of a file and their complete retained histories.
/// A group that cannot be admitted is split without carrying its allocations into the next attempt.
pub fn file_row_groups<'a>(
    snapshot: &'a Snapshot, storage: &'a Arc<BufferPool>, memory: &Arc<MemoryBudget>,
    table: &'a TableRef, trie: &'a CatalogTrie, cancellation: &CancellationToken,
) -> impl futures::Stream<Item = Result<SectionRows>> + use<'a> {
    let mut reader = Reader::whole(snapshot.clone(), storage, Arc::clone(memory));
    reader.cancellation = cancellation.clone();
    let (lo, hi) = trie.iids.map_or((Iid::MIN, Iid::MAX), rtdb_format::IidPrefixRange::bounds);
    let bounds = (u128::from_be_bytes(lo.0), u128::from_be_bytes(hi.0));
    futures::stream::try_unfold((reader, vec![bounds]), move |(reader, mut pending)| async move {
        let rows = next_group(&reader, table, trie, &mut pending).await?;
        Ok(rows.map(|rows| (rows, (reader, pending))))
    })
}

/// Reads the next group of `pending` that holds a row. A group that memory does not hold goes back in two halves.
async fn next_group(
    reader: &Reader<'_>, table: &TableRef, trie: &CatalogTrie, pending: &mut Vec<(u128, u128)>,
) -> Result<Option<SectionRows>> {
    while let Some((lo, hi)) = pending.pop() {
        if reader.cancellation.is_cancelled() {
            return Err(Anomaly::from_code(crate::errors::QUERY_CANCELLED, "Index section derivation was cancelled"));
        }
        let span = EventSelection::Span(Iid(lo.to_be_bytes()), Iid(hi.to_be_bytes()));
        let rows_budget = if lo == hi { Arc::clone(&reader.memory) } else { reader.memory.scope_with_limit(GROUP_BYTES) };
        let read = file_rows(reader, table, trie, span, &rows_budget).await;
        match step::group_next(group_read(&read), lo, hi) {
            GroupNext::Skip => {}
            GroupNext::Give => return read.map(Some),
            GroupNext::Split => {
                let (low, high) = halves(lo, hi);
                pending.extend([high, low]);
            }
            GroupNext::Refuse => return Err(Anomaly::from_code(crate::errors::SECTION_ROW_BUDGET,
                format!("Index section cannot admit retained history for row {:?} of {table}", Iid(lo.to_be_bytes())))),
        }
    }
    Ok(None)
}

fn group_read(read: &Result<SectionRows>) -> GroupRead {
    match read {
        Ok(rows) => GroupRead::Rows { empty: rows.events.is_empty() },
        Err(error) if error.is_memory_exhausted() => GroupRead::Exhausted,
        Err(_) => GroupRead::Failed,
    }
}

pub(super) async fn file_rows(
    reader: &Reader<'_>, table: &TableRef, trie: &CatalogTrie, selection: EventSelection<'_>,
    rows_budget: &Arc<MemoryBudget>,
) -> Result<SectionRows> {
    let mut charge = rows_budget.reserve(4096)?;
    let mut held = 4096_usize;
    let Some(entry) = reader.snapshot.table_entry(table) else {
        return Ok(SectionRows { events: Vec::new(), histories: BTreeMap::new(), _charge: charge });
    };
    let erased = reader.snapshot.lineage_erasures();
    let mut events = Vec::new();
    let mut visible = |batch: &EventBatch, row: usize| {
        let judge = |event| trie.clip_event(event).and_then(|event| masked_stored_event(erased, table, event)).ok_or(());
        let Ok(event) = judged_row(batch, row, Some(trie), batch.read_event(row), judge)? else { return Ok(()) };
        held = step::grown(held, event_bytes(&event)?);
        grow(&mut charge, held)?;
        events.push(event);
        Ok(())
    };
    told(table, crate::persisted::page_reader::trie_rows_in(
        reader.storage, &reader.memory, &reader.cancellation, &entry.slug, trie, selection, &mut visible,
    ).await)?;
    section_histories(reader, table, events, charge, held).await
}

/// Reads the events that still reside in memory with the same retained history as a file repair.
pub(crate) async fn live_section_rows(
    snapshot: &Snapshot, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, table: &LiveTable,
) -> Result<SectionRows> {
    let reader = Reader::whole(snapshot.clone(), storage, Arc::clone(memory));
    let mut charge = memory.reserve(4096)?;
    let mut held = 4096_usize;
    let erased = reader.snapshot.lineage_erasures();
    let mut events = Vec::new();
    for row in table.ordered_events()? {
        let judge = |event| masked_stored_event(erased, table.table(), event).ok_or(());
        let judged = judged_row(row.source.batch.view(), row.source.row, None, row.source.event(), judge);
        let Ok(event) = told(table.table(), judged)? else { continue; };
        held = step::grown(held, event_bytes(&event)?);
        grow(&mut charge, held)?;
        events.push(event);
    }
    section_histories(&reader, table.table(), events, charge, held).await
}

/// A history-preserving merge may own only part of an IID's timeline.
/// Resolve before-images from the pinned input root for the exact events written to one output.
pub async fn output_section_rows(
    snapshot: &Snapshot, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>,
    table: &TableRef, events: Vec<StoredEvent>, cancellation: &CancellationToken,
) -> Result<SectionRows> {
    let mut reader = Reader::whole(snapshot.clone(), storage, Arc::clone(memory));
    reader.cancellation = cancellation.clone();
    // The merge retains admission for its output events until derivation finishes.
    section_histories(&reader, table, events, memory.reserve(4096)?, 4096).await
}

/// The whole retained history of each row of `iids` in `snapshot`, newest first, from the hot files and the archive.
/// It owns no event of an output.
pub async fn retained_histories(
    snapshot: &Snapshot, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>,
    table: &TableRef, iids: &BTreeSet<Iid>, cancellation: &CancellationToken,
) -> Result<SectionRows> {
    let mut reader = Reader::whole(snapshot.clone(), storage, Arc::clone(memory));
    reader.cancellation = cancellation.clone();
    row_histories(&reader, table, Vec::new(), iids, memory.reserve(4096)?, 4096).await
}

pub(super) async fn section_histories(
    reader: &Reader<'_>, table: &TableRef, events: Vec<StoredEvent>, charge: Arc<MemoryReservation>, held: usize,
) -> Result<SectionRows> {
    let iids = events.iter().map(|event| event.iid).collect();
    row_histories(reader, table, events, &iids, charge, held).await
}

async fn row_histories(
    reader: &Reader<'_>, table: &TableRef, events: Vec<StoredEvent>, iids: &BTreeSet<Iid>,
    mut charge: Arc<MemoryReservation>, mut held: usize,
) -> Result<SectionRows> {
    let iids: Vec<Iid> = iids.iter().copied().collect();
    let mut histories: BTreeMap<Iid, Vec<StoredEvent>> = BTreeMap::new();
    if !iids.is_empty() {
        let selection = match iids.as_slice() {
            [iid] => EventSelection::Span(*iid, *iid),
            _ => EventSelection::Selected(&iids),
        };
        told(table, reader.visit_selected(table, selection, None, &mut |event| {
            held = step::grown(held, event_bytes(&event)?);
            grow(&mut charge, held)?;
            rtdb_storage_encoding::rows::push_under(&mut histories, event.iid, event);
            Ok(())
        }).await)?;
    }
    for history in histories.values_mut() { newest_first(history); }
    Ok(SectionRows { events, histories, _charge: charge })
}

/// An inclusive IID span or a sorted list of the identities nominated for a key range.
#[derive(Clone, Copy)]
#[doc(hidden)]
pub enum EventSelection<'a> {
    Span(Iid, Iid),
    Selected(&'a [Iid]),
    /// Sorted, disjoint inclusive routing intervals for a union of typed places.
    Intervals { iids: &'a [(Iid, Iid)], keys: &'a [(&'a [u8], &'a [u8])] },
}

impl<'a> EventSelection<'a> {
    fn rows(self) -> Rows<'a> {
        match self {
            Self::Span(lower, upper) => Rows::Between(lower, upper),
            Self::Intervals { iids, .. } => Rows::Within(iids),
            Self::Selected(iids) => Rows::Each(iids),
        }
    }

    /// Whether an id between `first` and `last` may be one the read wants. A read skips a file, a branch or a row on it.
    pub(crate) fn meets(self, first: Iid, last: Iid) -> bool { self.rows().meet(Some((first, last))) }

    /// Below the live lookup threshold we can still prune per identity while
    /// routing each persisted file only once for the whole selection.
    pub(super) fn small_points(&self) -> Option<&[Iid]> {
        match self {
            Self::Span(lower, upper) if lower == upper => Some(std::slice::from_ref(lower)),
            Self::Selected(iids) if iids.len() <= 8 => Some(iids),
            _ => None,
        }
    }

    /// The one id that the read wants, however the selection says it.
    pub(super) fn point(self) -> Option<Iid> {
        match self {
            Self::Span(lower, upper) if lower == upper => Some(lower),
            Self::Selected([one]) => Some(*one),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::time::Interval;

    fn event(row: u8, at: i64, operation: StoredOperation) -> StoredEvent {
        StoredEvent {
            position: None, origin: None, entity_key: None, iid: Iid([row; 16]), system_from: Timestamp(at),
            commit_position: 0, valid_time: Interval::new(Timestamp(at), Timestamp(i64::MAX)).unwrap(), operation, recency: None,
        }
    }

    fn put(row: u8, at: i64) -> StoredEvent {
        event(row, at, StoredOperation::Put(StructFields::from([("value".to_owned(), Value::Binary(vec![0; 64]))])))
    }

    #[test]
    fn a_row_written_again_and_again_is_held_once() {
        let mut one = NewestVersions::default();
        one.take(put(1, 999)).unwrap();
        for order in [(0..1_000).collect::<Vec<_>>(), (0..1_000).rev().collect()] {
            let mut newest = NewestVersions::default();
            for at in order {
                newest.take(put(1, at)).unwrap();
                assert_eq!((newest.versions.len(), newest.bytes), (1, one.bytes));
            }
            assert_eq!(newest.versions[&Iid([1; 16])], put(1, 999));
        }
    }

    #[test]
    fn a_later_erase_replaces_the_version_and_its_bytes() {
        let mut newest = NewestVersions::default();
        for event in [put(1, 1), put(2, 1), event(1, 2, StoredOperation::Erase)] { newest.take(event).unwrap(); }
        assert!(matches!(newest.versions[&Iid([1; 16])].operation, StoredOperation::Erase));
        let held: usize = newest.versions.values().map(|event| event_bytes(event).unwrap()).sum();
        assert_eq!(newest.bytes, held);
    }
}
