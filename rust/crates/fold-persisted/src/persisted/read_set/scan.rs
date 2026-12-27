#![allow(clippy::disallowed_types, reason = "The live versions are a membership test and are never walked.")]

use super::*;
use crate::unread_cell::{judged_row, told, whole_row};
use crate::persisted::{page_choice::Rows, page_fetch::halves, row_at_cut::{Answer, Place, answer, placed, within}};
use rtdb_catalog::rebuild_account::{RebuildReason, RebuildScope};
use rtdb_fold_core::erasure::{LineageErasures, Slot};
use rtdb_history::row_deadline::{ended_slot::{Slice, has_ended}, removal::ShownRow, restored_wake::may_have_consumed};
use rtdb_value::{coord::Version, error::FaultKind};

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
        let last = if rtdb_value::id::survives_restore(table) { head.cut() } else { cut };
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
    let Some(ErasedAbove { others, erased, _left }) = rows_erased_above(head, memory, cut.basis.position(), parent).await? else {
        return Ok(gone);
    };
    let hidden = HiddenRows { head, open: head.without_masks(), storage, memory, others, cut };
    for (table, iids) in erased {
        let lost = hidden.count_in(&table, iids, census).await?;
        if lost > 0 { gone.insert(table, lost); }
    }
    Ok(gone)
}

/// What [`rows_erased_above`] found in the masks.
struct ErasedAbove {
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
    let held = crate::read::masks(head);
    let left_above = held.left_out(None).iter().any(|&(issuer, position)| step::erased_above(issuer == parent, position, cut));
    if !left_above && held.without_rows_erased_above(parent, cut).is_none() { return Ok(None); }
    let (masks, _left) = head.snapshot().whole_masks(None, memory).await?;
    let Some((others, erased)) = masks.without_rows_erased_above(parent, cut) else { return Ok(None) };
    Ok(Some(ErasedAbove { others: head.meta.source_erasures(&others).into_owned(), erased, _left }))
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
        let emptied = matches!(newest.operation, StoredOperation::Erase | StoredOperation::Redacted);
        Ok(match newest_image(emptied, self.slot(table, newest).is_some()) {
            NewestImage::Held => HiddenRow::Counted(events, charge),
            NewestImage::Ended => HiddenRow::Uncounted,
            NewestImage::Lost => HiddenRow::Lost,
        })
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
                Returned::Removal => event = StoredEvent { admission: None, operation: StoredOperation::DELETE, ..event },
                Returned::Whole => {}
            }
            held = step::grown(held, event_bytes(&event)?);
            grow(&mut scratch, held)?;
            events.push(event);
            Ok(())
        }).await;
        if read.as_ref().is_err_and(|error| error.is(&Kind::Fault(FaultKind::KeyLost))) { return Ok(None); }
        told(table, read)?;
        Ok(Some((events, scratch)))
    }

    /// How another erase than the parent's hides `event`.
    fn slot(&self, table: &TableRef, event: &StoredEvent) -> Option<Slot> {
        let version = event.header().version();
        self.others.slot(table, event.iid, event.system_from, version.transaction_version().0, version.ordinal())
    }
}

pub async fn rebuild_census(
    head: &crate::HeadState, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>,
    cut: Cut, register: rtdb_value::census::CensusRegister,
) -> Result<crate::census::CensusFold> {
    let mut census = crate::census::CensusFold::empty(register);
    census.advance(cut.system_time)?;
    let tables = head.catalog().tables().chain(head.snapshot().table_names()).collect::<BTreeSet<_>>();
    for table in tables { count_table(head, storage, memory, cut, table, &mut census).await?; }
    Ok(census)
}

/// Counts in `census` the rows that `table` holds at `cut`. Rows that do not fit the memory together are counted in parts.
async fn count_table(
    head: &crate::HeadState, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, cut: Cut, table: &TableRef,
    census: &mut crate::census::CensusFold,
) -> Result<()> {
    let Some(CountedTable { definition, generation, last }) = CountedTable::at(head, table, cut) else { return Ok(()) };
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

/// Reads the folded row-deadline slots live at `cut`, applying every restore cap and lineage erasure. It visits every stored
/// version and holds one of each slot, so a slot that was set again and again takes no more memory than one. The slots name their
/// rows by iid, so each row's key is read from the row. A row whose version at the cut is erased keeps none, as the erase
/// ended them in the live index ([`ShownRow::keeps_deadlines`]), and a slot whose row showed an erased version since its arm
/// is left out as well ([`has_ended`]). The index itself holds which arms the mask of an ancestor ended.
pub async fn folded_row_deadlines(
    head: &crate::HeadState, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, cut: Cut,
) -> Result<WrittenArmings> {
    let table = row_deadlines_table();
    if !head.catalog().tables().any(|existing| *existing == table) && !head.snapshot().contains_table(&table) {
        return Ok(WrittenArmings::default());
    }
    let entries = folded_slots(head, storage, memory, &table, cut).await?;
    let written = entries.iter().filter_map(|(at, entry)| match entry {
        FoldedRowDeadline::Armed { armed, .. } => Some((armed.event_id, Version(at.coordinate().1))),
        _ => None,
    }).collect();
    let armed_at = armed_times(&entries);
    let folded = slots_by_table(head, entries, cut);
    // Whether a deadline ended is asked of the time of the erase, which only its rows give.
    let (whole, _left) = head.whole(&folded.keys().cloned().collect(), memory).await?;
    let mut rows = Armings::new();
    for (table, slots) in folded { arm_rows(&whole, storage, memory, &table, slots, &armed_at, cut, &mut rows).await?; }
    Ok(WrittenArmings::new(rows, written))
}

/// The newest version at `cut` of each slot of the register `table`, where one is live then.
async fn folded_slots(
    head: &crate::HeadState, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, table: &TableRef, cut: Cut,
) -> Result<Vec<(SlotWrite, FoldedRowDeadline)>> {
    let resident = head.make_resident(std::slice::from_ref(table)).await?;
    let reader = Reader::history(&resident, storage, Arc::clone(memory))?;
    let mut entries = Vec::new();
    let mut spans = vec![(0u128, u128::MAX)];
    while let Some((lower, upper)) = spans.pop() {
        let mut newest = NewestVersions::default();
        let mut scratch = memory.reserve(4096)?;
        let range = (Iid(lower.to_be_bytes()), Iid(upper.to_be_bytes()));
        let visited = reader.visit(table, range, &mut |event| {
            let above = above(&event, cut.system_time, cut.basis.position())?;
            if step::passes_over(above, matches!(event.operation, StoredOperation::Erase)) { return Ok(()); }
            newest.take(event)?;
            grow(&mut scratch, step::grown(newest.bytes, 4096))
        }).await;
        if step::splits_span(exhausted(&visited), lower, upper) {
            let (low, high) = halves(lower, upper);
            spans.extend([high, low]);
            continue;
        }
        visited?;
        for event in newest.versions.into_values() { entries.extend(folded_slot(&event, cut.system_time)?); }
    }
    Ok(entries)
}

/// What a version of a slot says at `time`, or none where it ended before or holds no entry.
fn folded_slot(event: &StoredEvent, time: Timestamp) -> Result<Option<(SlotWrite, FoldedRowDeadline)>> {
    if !event.valid_time.contains(time) { return Ok(None); }
    let StoredOperation::Put(cells) = &event.operation else { return Ok(None) };
    let Some(Value::Binary(bytes)) = cells.get(ROW_DEADLINE_VALUE_COLUMN) else { return Ok(None) };
    Ok(Some((SlotWrite::from(event.header()), decode_folded_row_deadline(bytes)?)))
}

/// The slots of one table by the row that they are of.
type TableSlots = BTreeMap<Iid, BTreeMap<String, Armed>>;

/// The live slots of each table that stands at `cut`.
fn slots_by_table(head: &crate::HeadState, entries: Vec<(SlotWrite, FoldedRowDeadline)>, cut: Cut) -> BTreeMap<TableRef, TableSlots> {
    let mut folded = BTreeMap::<TableRef, TableSlots>::new();
    for (row, slots) in live_folded_slots(entries) {
        if head.meta.definition_at_version(&row.table, cut.basis.version()).is_some_and(|def| def.dropped) { continue; }
        folded.entry(row.table).or_default().insert(row.iid, slots);
    }
    folded
}

/// Adds to `rows` the slots that stand at `cut` of the rows of `table`, each under the key of its row.
#[allow(clippy::too_many_arguments)]
async fn arm_rows(
    head: &crate::HeadState, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, table: &TableRef, mut slots: TableSlots,
    armed_at: &BTreeMap<uuid::Uuid, i64>, cut: Cut, rows: &mut Armings,
) -> Result<()> {
    let resident = head.make_resident(std::slice::from_ref(table)).await?;
    let reader = Reader::history(&resident, storage, Arc::clone(memory))?;
    let iids: Vec<Iid> = slots.keys().copied().collect();
    for row in rows_at_cut_of(head, &reader, memory, table, &iids, cut).await? {
        if !ShownRow::of_masked(row.shown).keeps_deadlines() { continue; }
        let Some((row_key, slots)) = standing_slots(row, &mut slots, armed_at, cut.system_time) else { continue };
        rows.insert(RowAddress { table: table.clone(), row_key }, slots);
    }
    Ok(())
}

/// The slots of `row` that stand at `time`, with the key of the row, or none where no slot does.
fn standing_slots(
    row: RowAtCut, slots: &mut TableSlots, armed_at: &BTreeMap<uuid::Uuid, i64>, time: Timestamp,
) -> Option<(Vec<u8>, BTreeMap<String, Armed>)> {
    // A row with no version left that names its key is erased whole, or this history no longer holds it.
    let (Some(row_key), Some(mut slots)) = (row.key, slots.remove(&row.iid)) else { return None };
    slots.retain(|_, armed| stands(armed, armed_at, time, &row.slices));
    if slots.is_empty() { None } else { Some((row_key, slots)) }
}

/// Whether no version of the row ended `armed` between its arm and `time`.
fn stands(armed: &Armed, armed_at: &BTreeMap<uuid::Uuid, i64>, time: Timestamp, slices: &[Slice]) -> bool {
    !armed_at.get(&armed.event_id).is_some_and(|at| has_ended(*at, time.0, slices))
}

/// A row that a history holds a version of at a cut.
struct RowAtCut {
    iid: Iid,
    /// What the history holds of the version that the row shows then.
    shown: Option<EventOp>,
    /// Whether the reactions of its place may have consumed one of its versions at or below the cut.
    consumed: bool,
    /// The valid time of its versions, for the question whether a deadline of it has ended.
    slices: Vec<Slice>,
    /// The storage key, from the newest version at the cut that still names it.
    key: Option<Vec<u8>>,
}

/// Each of `iids`, which are distinct and increasing, that `reader` holds a version of at `cut`. Only the key column is read.
async fn rows_at_cut_of(
    head: &crate::HeadState, reader: &Reader<'_>, memory: &Arc<MemoryBudget>, table: &TableRef, iids: &[Iid], cut: Cut,
) -> Result<Vec<RowAtCut>> {
    let key_column = ["_id".to_owned()];
    let mut found = Vec::new();
    let mut parts = vec![iids];
    while let Some(part) = parts.pop() {
        let mut histories = BTreeMap::<Iid, Vec<StoredEvent>>::new();
        let mut held = 4096_usize;
        let mut scratch = memory.reserve(held)?;
        let visited = reader.visit_selected(table, EventSelection::Selected(part), Some(&key_column), &mut |event| {
            if above(&event, cut.system_time, cut.basis.position())? { return Ok(()); }
            held = step::grown(held, event_bytes(&event)?);
            grow(&mut scratch, held)?;
            rtdb_value::rows::push_under(&mut histories, event.iid, event);
            Ok(())
        }).await;
        if let Some(middle) = step::splits_rows(exhausted(&visited), part.len()) {
            let (lower, upper) = part.split_at(middle);
            parts.extend([upper, lower]);
            continue;
        }
        visited?;
        for (iid, mut events) in histories {
            newest_first(&mut events);
            let shown = visible::selected_event(&events, cut.system_time, None).map(|event| event.header().op);
            let consumed = events.iter().any(|event| may_have_consumed(event.header().op));
            let slices = head.row_slices(table, &events, cut);
            found.push(RowAtCut { iid, shown, consumed, slices, key: stored_row_key(&events) });
        }
    }
    Ok(found)
}

/// What a history still holds of a row at a cut, for a restore to it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ConsumedRow {
    /// Whether it holds a version that the reactions of the row's place may have consumed ([`may_have_consumed`]).
    pub consumed: bool,
    /// The storage key. A row whose every version an erase has already rewritten names none.
    pub key: Option<Vec<u8>>,
}

/// What `head` holds of each of `iids` at `cut`, without the erase masks. A row without a version there holds nothing.
pub async fn consumed_row_keys(
    head: &crate::HeadState, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, table: &TableRef, iids: &BTreeSet<Iid>, cut: Cut,
) -> Result<BTreeMap<Iid, ConsumedRow>> {
    if iids.is_empty() { return Ok(BTreeMap::new()); }
    let open = head.without_masks();
    let resident = open.make_resident(std::slice::from_ref(table)).await?;
    let reader = Reader::history(&resident, storage, Arc::clone(memory))?;
    let mut rows: BTreeMap<_, _> = iids.iter().map(|iid| (*iid, ConsumedRow::default())).collect();
    let iids: Vec<Iid> = iids.iter().copied().collect();
    for row in rows_at_cut_of(&open, &reader, memory, table, &iids, cut).await? {
        rows.insert(row.iid, ConsumedRow { consumed: row.consumed, key: row.key });
    }
    Ok(rows)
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

/// Rebuilds one table's inherited events at the exact cut: the rows that `filter` selects, or the entries of an index table
/// whose rows it selects. `places` holds the places of the rows selected before, those of the indexed table among them.
#[allow(clippy::too_many_arguments)]
pub async fn filtered_fork_rows(
    head: &crate::HeadState, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>,
    table: &TableRef, filter: &ForkScopeFilter, places: &SelectedPlaces, position: u64, time: Timestamp,
) -> Result<AccountedRows> {
    filter.check()?;
    rows_at_cut(head, storage, memory, table, Some(Filtered { filter, labels: &SelectedLabels::default(), places }), position, time).await
}

/// Every batch time through the exact cut, each with those of its labels that `labels` holds for it. A batch names the
/// label of every row it wrote, and a label can be a place or an account: a filtered fork keeps when each batch was and
/// leaves out the labels of the rows its filter excludes.
pub async fn filtered_batch_times(
    head: &crate::HeadState, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>,
    filter: &ForkScopeFilter, labels: &SelectedLabels, position: u64, time: Timestamp,
) -> Result<AccountedRows> {
    filter.check()?;
    rows_at_cut(head, storage, memory, &batches_table(), Some(Filtered { filter, labels, places: &SelectedPlaces::default() }), position, time).await
}

/// The labels of the rows and samples a filter selects, by the batch that wrote, ended or replaced each, as batches name
/// them ([`batch_label`]).
#[derive(Clone, Debug, Default)]
pub struct SelectedLabels {
    rows: BTreeMap<Timestamp, BTreeSet<Vec<u8>>>,
    samples: BTreeMap<Version, BTreeSet<Vec<u8>>>,
}

impl SelectedLabels {
    /// The labels of the samples and edits in `series`, a manifest that holds the selected series alone. `memory` holds each
    /// block while it is read.
    pub fn of_series(
        keys: &LineageKeys, series: &crate::persisted::timeseries_store::InstantSeriesManifest, memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        let mut samples = BTreeMap::<Version, BTreeSet<Vec<u8>>>::new();
        for (&at, edits) in &series.events {
            samples.entry(at).or_default().extend(edits.iter().map(|(_, edit)| batch_label(keys, &edit.label)));
        }
        for block in series.series.values().flat_map(|store| store.blocks()) {
            let mut held = None;
            let rows = block.samples(|need| { held = Some(memory.reserve(need)?); Ok(()) })?;
            samples.entry(block.created_at).or_default().extend(rows.iter().map(|sample| batch_label(keys, &sample.label)));
            drop(held);
        }
        Ok(Self { rows: BTreeMap::new(), samples })
    }

    /// Adds the label of every version in `rows`, one table's selected rows, under any visibility the table has had. Every
    /// batch that changed a selected row also holds the labels of the row's older versions: a delete, a move to another label
    /// and an erase name the label they took the row from.
    pub fn add_rows(&mut self, keys: &LineageKeys, meta: &crate::history::DbHead, rows: &crate::live::LiveTable) -> Result<()> {
        let columns: BTreeSet<_> = meta.visibility_columns(rows.table()).collect();
        if columns.is_empty() { return Ok(()); }
        let mut changes = BTreeMap::<Iid, BTreeSet<Timestamp>>::new();
        let mut written = BTreeMap::<Iid, BTreeMap<Vec<u8>, Timestamp>>::new();
        for row in rows.ordered_events()? {
            let event = whole_row(rows.table(), &row.source)?;
            changes.entry(event.iid).or_default().insert(event.system_from);
            let StoredOperation::Put(cells) = &event.operation else { continue };
            for label in columns.iter().filter_map(|column| binary_cell(cells.get(*column))) {
                written.entry(event.iid).or_default().entry(label.to_vec())
                    .and_modify(|first| *first = (*first).min(event.system_from)).or_insert(event.system_from);
            }
        }
        for (iid, labels) in written { self.add_labels(keys, changes.get(&iid).ok_or_else(miss)?, labels); }
        Ok(())
    }

    /// Adds each of `labels` of one row for every one of its `changes` since the label was first written.
    fn add_labels(&mut self, keys: &LineageKeys, changes: &BTreeSet<Timestamp>, labels: BTreeMap<Vec<u8>, Timestamp>) {
        for (label, first) in labels {
            let label = batch_label(keys, &label);
            for &at in changes.range(first..) { self.rows.entry(at).or_default().insert(label.clone()); }
        }
    }

    fn holds(&self, at: Option<u64>, time: Timestamp, label: &[u8]) -> bool {
        // The unknown label stands for a change of the whole database, which the fork inherits, and names no row.
        step::keeps_label(
            label == time_map::UNKNOWN_LABEL, self.rows.get(&time).is_some_and(|held| held.contains(label)),
            at.and_then(|at| self.samples.get(&Version(at))).is_some_and(|held| held.contains(label)),
        )
    }

    /// `event`, a row of the batch times, with the labels held for its batch alone.
    fn restrict(&self, event: &mut StoredEvent) {
        let (at, time) = (rtdb_fold_core::temporal::time_map::batch_pos(event.iid), event.system_from);
        let StoredOperation::Put(cells) = &mut event.operation else { return };
        let kept = super::seek::batch_labels(cells.get(time_map::BATCH_LABELS)).into_iter()
            .filter(|label| self.holds(at, time, label)).map(Value::Binary).collect();
        cells.insert(time_map::BATCH_LABELS.to_owned(), Value::Set(kept));
    }
}

/// Rebuilds every event of one table at the exact cut, as [`filtered_fork_rows`] rebuilds a filter's selection: a
/// regional replacement's imported birth image holds its source's whole history at the certified cut.
pub async fn whole_rows_at_cut(
    head: &crate::HeadState, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>,
    table: &TableRef, position: u64, time: Timestamp,
) -> Result<AccountedRows> {
    rows_at_cut(head, storage, memory, table, None, position, time).await
}

async fn rows_at_cut(
    head: &crate::HeadState, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>,
    table: &TableRef, filter: Option<Filtered<'_>>, position: u64, time: Timestamp,
) -> Result<AccountedRows> {
    use crate::live::{IndexBatch, TableWrite};
    use rtdb_format::trie::TrieConfig;

    let resident = head.make_resident(std::slice::from_ref(table)).await?;
    let mut reader = Reader::history(&resident, storage, Arc::clone(memory))?;
    // An archived run above the cut is read too: its rows are then counted as such, and not missed.
    reader.cold_window = Some(crate::persisted::ColdReadWindow { from: Timestamp::MIN, to: Timestamp::MAX });
    let mut sources = Sources::of(&resident, &reader, table).await?;
    let scope = RebuildScope { filtered: filter.is_some(), receipts: *table == receipts_table() };
    let span = EventSelection::Span(Iid::MIN, Iid::MAX);
    let at_cut = |row: std::result::Result<StoredEvent, RebuildReason>| -> Result<std::result::Result<StoredEvent, RebuildReason>> {
        let event = match row { Ok(event) => event, Err(why) => return Ok(Err(why)) };
        Ok(if above(&event, time, position)? { Err(RebuildReason::Above) } else { Ok(event) })
    };
    let mut scratch = memory.reserve(4096)?;
    let mut held = 4096_usize;
    let mut iids = BTreeSet::new();
    let batch_times = *table == batches_table();
    // A batch time is in a file and live until its whole flush group landed, and the live one then stands for both. A row
    // leaves the live index with its file, and is asked the same here: a new file that held it twice could never be merged.
    let batches = reader.snapshot.live().batches();
    let mut live = std::collections::HashSet::new();
    for segment in reader.snapshot.iter_segments(table) {
        // A set entry takes at most twice its key and its control byte.
        held = held.saturating_add((segment.row_count() as usize).saturating_mul(2 * (size_of::<rtdb_value::time::RowVersion>() + 1)));
        grow(&mut scratch, held)?;
        live.extend(segment.batches().flat_map(|batch| batch.headers()).map(|row| row.version()));
    }
    let still_live = |event: &StoredEvent| step::still_live(
        live.contains(&event.header().version()), batch_times,
        rtdb_fold_core::temporal::time_map::batch_pos(event.iid).is_some_and(|at| batches.contains_key(&at)),
    );
    let judged = |event: &StoredEvent, selected: bool, file: Option<&CatalogTrie>| {
        let filed = file.is_some();
        match answer(selected, filed, filed && still_live(event)) {
            Answer::Taken => Ok(()),
            Answer::Unselected => Err(RebuildReason::Unselected),
            Answer::Live => Err(RebuildReason::Live),
        }
    };
    let mut by_row = filter.filter(|_| !batch_times).map(|filtered| Selector::of(filtered, table));
    if let Some(selector) = &mut by_row {
        let columns = selector.columns();
        // The account of a table of which the filter selects no row.
        let mut without = sources.clone();
        told(table, reader.visit_judged(table, span, Some(&columns), None, None, None, |file, row| {
            let event = match at_cut(row)? {
                Ok(event) => event,
                Err(why) => return without.leave(file, &why),
            };
            without.leave(file, &RebuildReason::Unselected)?;
            if step::already_selected(iids.contains(&event.iid), selector.weighs_versions()) { return Ok(()); }
            if selector.selects(&event)? && iids.insert(event.iid) {
                held = held.saturating_add(if selector.weighs_versions() { 256 } else { 64 });
                grow(&mut scratch, held)?;
            }
            Ok(())
        }).await)?;
        if iids.is_empty() {
            return Ok(AccountedRows { rows: LiveTable::new(table.clone(), TrieConfig::default()), account: without.settle(&scope)? });
        }
        // A put can select the versions of its row that were read before it, so they are counted once every put was read.
        told(table, reader.visit_judged(table, span, Some(&columns), None, None, None, |file, row| {
            let kept = at_cut(row)?.and_then(|event| judged(&event, iids.contains(&event.iid) && selector.takes(&event), file));
            match kept {
                Ok(()) => sources.keep(file),
                Err(why) => sources.leave(file, &why),
            }
        }).await)?;
    }

    grow(&mut scratch, held.saturating_add(iids.len().saturating_mul(size_of::<Iid>())))?;
    let iids = iids.into_iter().collect::<Vec<_>>();
    let selected = if by_row.is_none() { span } else { EventSelection::Selected(&iids) };
    let mut events = Vec::new();
    told(table, reader.visit_judged(table, selected, None, None, None, None, |file, row| {
        let taken = at_cut(row)?.and_then(|event| {
            let selected = by_row.as_ref().is_none_or(|selector| selector.takes(&event));
            judged(&event, selected, file).map(|()| event)
        });
        let mut event = match taken {
            Ok(event) => event,
            // The rows of a selection were counted above, over the whole of each file.
            Err(_) if by_row.is_some() => return Ok(()),
            Err(why) => return sources.leave(file, &why),
        };
        match &by_row {
            Some(selector) => selector.settle(&mut event),
            None => sources.keep(file)?,
        }
        held = step::grown(held, event_bytes(&event)?);
        grow(&mut scratch, held)?;
        event.recency = None;
        events.push(event);
        Ok(())
    }).await)?;
    if batch_times {
        // A live batch is in no segment.
        for (&at, batch) in batches {
            if !within(batch.t.0, Some(at), time.0, position) {
                sources.leave(None, &RebuildReason::Above)?;
                continue;
            }
            sources.keep(None)?;
            let event = crate::persisted::batch_time_event(at, batch)?;
            held = step::grown(held, event_bytes(&event)?);
            grow(&mut scratch, held)?;
            events.push(event);
        }
        if let Some(Filtered { labels, .. }) = filter { events.iter_mut().for_each(|event| labels.restrict(event)); }
    }
    let account = sources.settle(&scope)?;
    newest_first(&mut events);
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
            rtdb_value::rows::push_under(&mut histories, event.iid, event);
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
            admission: None, position: None, origin: None, entity_key: None, iid: Iid([row; 16]), system_from: Timestamp(at),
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
