//! The applied batches a change feed reads (bounded-writer-cutover §2.8): each batch's cut, from `rtdb$batches`, and the rows it wrote, read from the live index and the files of the head's catalog and its offloaded cold runs under a stated byte budget.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod batch_step;
pub(crate) use batch_step::batch_clock;

use rtdb_fold_persisted::history::restore::{FeedBound, feed_restored};
use rtdb_query::changes::Interval;
use crate::line_point::{LinePoint, retained_upper};
use crate::stored_event::recorded_position;
use crate::read_capture::{CapturedHead, UnopenedHead};

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_fold_persisted::head::HeadState;
use rtdb_storage_encoding::coord::TimedCut as Cut;
use rtdb_fold_persisted::persisted::ReadKey;
use super::{read_capture, read_files::{DatabaseFiles, ReadBudget}};
use rtdb_fold_core::temporal::time_map;
use {
    rtdb_storage_encoding::{id::Iid, coord::Version, coord::Cut as Basis},
    rtdb_storage_encoding::{id::{EntityId, TableRef}, value::Value},
    rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp},
    rtdb_budget::memory::MemoryBudget,
};
use tokio_util::sync::CancellationToken;


impl UnopenedHead {
    pub async fn feed_time(&self, storage: &DatabaseFiles, position: u64) -> Result<Timestamp> {
        batch_clock(storage.recorded_time(self.registers(), position).await, Timestamp::MIN)
    }
}

/// No page follows the cursor: it is below the retained floor, or an erase removed a row the reader may hold and left nothing
/// to show it by. The SQL feeds answer both alike for every reader and do not say which, so the answer claims of no version that
/// it is gone, and tells of no row, no erase and no range. The reader takes a new read and follows from its cut. The typed
/// feeds turn it into a [`rtdb_changes::changes::FeedEnd`].
pub fn cursor_expired() -> Anomaly {
    Anomaly::from_code(crate::errors::CURSOR_EXPIRED, "The feed cannot go on from this changes cursor. Read again and follow from the basis of that read")
}

/// The bytes the rows, batch times and identities of one change read may hold, charged to the caller's memory budget;
/// a read past it, or past what that budget has left, refuses `ResourceExhausted`.
const CHANGE_READ_BYTES: u64 = 32 << 20;

/// One applied batch: its cut and the cut before it, both from `rtdb$batches`, and the rows it wrote.
pub struct AppliedBatch {
    pub cut: Cut,
    pub previous: Cut,
    pub writes: Vec<BatchWrite>,
}

pub struct BatchWrite {
    pub table: TableRef,
    pub id: EntityId,
    pub event: StoredEvent,
}

/// Restore boundaries from the same head that supplies a change page.
pub struct FeedHistory<'a>(&'a CapturedHead);

impl<'a> FeedHistory<'a> {
    pub fn from_head(head: &'a CapturedHead) -> Self {
        Self(head)
    }

    pub fn bound(&self, after: u64, upper: u64) -> Result<FeedBound> {
        self.0.fold().meta.feed_bound(after, upper)
    }

    pub fn restore(&self, after: u64) -> Option<rtdb_history::lineage::RestoreMark> {
        self.0.fold().meta.feed_restore(after)
    }

    pub fn coverage(&self, floor: u64) -> Option<rtdb_history::lineage::RestoreMark> {
        match self.0.fold().meta.restore_coverage(floor) {
            rtdb_fold_persisted::history::RestoreCoverage::Last(mark) => Some(mark),
            rtdb_fold_persisted::history::RestoreCoverage::None => None,
        }
    }

    /// Refuses `rtdb/feed-restored` for a cursor at `position` where a restore undid it.
    pub fn check_resume(&self, position: u64) -> Result<()> { self.0.fold().meta.check_feed_resume(position) }

    /// The part of `(after, until]` that a page answers from this head, where a restore can hold it back at `bound`.
    /// `read` is where the page then ends, in the reader's coordinates. A descending page is refused there: its reader
    /// would not see that the newest part is missing. The refusal names the restore, and the reader asks for the two sides.
    pub fn interval(
        after: u64, until: Option<u64>, head: u64, read: u64, descending: bool, bound: &FeedBound,
    ) -> Result<Interval> {
        Interval::new(after, until, head, read, descending)
            .ok_or_else(|| batch_step::told_restore(bound.stop, bound.restored).map_or_else(cursor_expired, feed_restored))
    }
}

fn visit_file_writes(
    trie: &rtdb_catalog::CatalogTrie, events: &rtdb_format::batch::EventBatch, mut keep: impl FnMut(StoredEvent) -> Result<()>,
) -> Result<()> {
    for row in 0..events.len() {
        let Some(event) = trie.clip_event(events.read_event(row)?) else { continue; };
        keep(event)?;
    }
    Ok(())
}

/// The batches of `(after, upper]` that wrote to `tables`, or to any table outside `rtdb` when `tables` is empty,
/// ascending by position, under the read law: no version an erase or a revocation of the lineage hides is read, and a
/// read from before an erase whose ledger entry its masks do not hold yet refuses `rtdb/erased-since-basis`. A read resuming after a batch a
/// restore undid refuses `rtdb/feed-restored`; a change page bounds `upper` and reports the marker by
/// `Lineage::feed_bound` before it reads.
pub async fn read_applied_batches(
    head: &CapturedHead, storage: &DatabaseFiles, memory: &Arc<MemoryBudget>, tables: &BTreeSet<TableRef>,
    after: u64, upper: u64,
) -> Result<Vec<AppliedBatch>> {
    head.fold().meta.check_feed_resume(after)?;
    let current = head.cut();
    let Some(upper) = retained_upper(after, upper, current.basis.position()) else {
        return Ok(Vec::new());
    };
    let window = Window {
        after,
        upper,
        from: start_time(head, storage, after).await?,
        through: end_time(head, storage, upper).await?,
    };
    let tables = feed_tables(head, tables);
    let from = Cut { basis: Basis::new(current.basis.database_id(), after), system_time: window.from };
    rtdb_fold_persisted::read::check_erasure_pending(head.fold(), from.basis, &tables).await?;
    let snapshot = read_capture::read(head.fold(), current, &tables).await?;
    let snapshot = snapshot.engine_read();
    let mut admission = ReadBudget::bounded(memory, CHANGE_READ_BYTES)?;
    let placed = retained_writes(head, storage, memory, snapshot, tables, window, &mut admission).await?;
    group_writes(head, storage, placed, &mut admission).await
}

async fn start_time(head: &CapturedHead, storage: &DatabaseFiles, after: u64) -> Result<Timestamp> {
    if batch_step::starts_at_birth(after) { Ok(Timestamp::MIN) } else { storage.batch_time(head, after).await }
}

async fn end_time(head: &CapturedHead, storage: &DatabaseFiles, upper: u64) -> Result<Timestamp> {
    match storage.recorded_time(head, upper).await? {
        None if !batch_step::reads_batch_time(upper, head.cut().basis.position()) => Ok(Timestamp::MIN),
        Some(time) => Ok(time),
        None => storage.batch_time(head, upper).await,
    }
}

fn feed_tables(head: &CapturedHead, tables: &BTreeSet<TableRef>) -> Vec<TableRef> {
    if tables.is_empty() {
        head.fold().snapshot().tables().into_iter()
            .filter(|table| crate::change_step::follows(None, table.schema == time_map::SCHEMA))
            .collect()
    } else {
        tables.iter().cloned().collect()
    }
}

type PlacedWrite = (u64, TableRef, StoredEvent);

async fn retained_writes(
    head: &CapturedHead, storage: &DatabaseFiles, memory: &Arc<MemoryBudget>,
    snapshot: &rtdb_fold_persisted::read::Read, tables: Vec<TableRef>, window: Window, admission: &mut ReadBudget,
) -> Result<Vec<PlacedWrite>> {
    let erased = snapshot.lineage_erasures();
    let cancellation = CancellationToken::new();
    let mut placed = Vec::new();
    let mut unplaced = Vec::new();
    for table in tables {
        let mut keep = |event: StoredEvent| -> Result<()> {
            let Some(event) = rtdb_fold_persisted::erasure::masked_stored_event(erased, &table, event) else { return Ok(()) };
            keep_window_write(&table, event, &window, admission, &mut placed, &mut unplaced)
        };
        visit_table_writes(snapshot, storage, memory, &table, &window, &cancellation, &mut keep).await?;
    }
    place_by_time(head, storage, unplaced, &mut placed).await?;
    Ok(placed)
}

fn keep_window_write(
    table: &TableRef, event: StoredEvent, window: &Window, admission: &mut ReadBudget,
    placed: &mut Vec<PlacedWrite>, unplaced: &mut Vec<(TableRef, StoredEvent)>,
) -> Result<()> {
    let point = LinePoint {
        version: recorded_position(&event),
        time: event.system_from.0,
    };
    if !point.in_window(window.after, window.upper, window.from.0, window.through.0) {
        return Ok(());
    }
    admission.charge(event_bytes(&event)?)?;
    match point.version {
        Some(position) => placed.push((position, table.clone(), event)),
        None => unplaced.push((table.clone(), event)),
    }
    Ok(())
}

fn visit_segment_writes(
    snapshot: &rtdb_fold_persisted::read::Read, table: &TableRef, keep: &mut impl FnMut(StoredEvent) -> Result<()>,
) -> Result<()> {
    for segment in snapshot.iter_segments(table) {
        for row in segment.ordered_events()? {
            keep(row.source.event()?)?;
        }
    }
    Ok(())
}

async fn visit_table_writes(
    snapshot: &rtdb_fold_persisted::read::Read, storage: &DatabaseFiles, memory: &Arc<MemoryBudget>,
    table: &TableRef, window: &Window, cancellation: &CancellationToken, mut keep: impl FnMut(StoredEvent) -> Result<()>,
) -> Result<()> {
    visit_segment_writes(snapshot, table, &mut keep)?;
    let Some(entry) = snapshot.table_entry(table) else { return Ok(()) };
    // An offloaded historical run still holds writes of the positions it covers: a feed resuming before it reads it too.
    let cold = rtdb_fold_persisted::persisted::load_cold_tries_covering(
        snapshot, storage.engine_files(), memory, table, Version(window.after), Version(window.upper),
    ).await?;
    let mut tries = snapshot.trie_entries_covering(table, Version(window.after), Version(window.upper))?;
    tries.extend(&cold);
    for trie in tries {
        storage.visit_full_trie_events(memory, cancellation, &entry.slug, trie, |events| {
            visit_file_writes(trie, events, &mut keep)
        }).await?;
    }
    Ok(())
}

async fn place_by_time(
    head: &CapturedHead, storage: &DatabaseFiles, unplaced: Vec<(TableRef, StoredEvent)>, placed: &mut Vec<PlacedWrite>,
) -> Result<()> {
    // A surviving event without a recorded position uses History to find the batch at its unique system time.
    let mut placements = BTreeMap::<Timestamp, u64>::new();
    for (table, event) in unplaced {
        let position = match placements.get(&event.system_from) {
            Some(&position) => position,
            None => {
                let position = storage.batch_written_at(head, event.system_from).await?;
                placements.insert(event.system_from, position);
                position
            }
        };
        placed.push((position, table, event));
    }
    Ok(())
}

async fn group_writes(
    head: &CapturedHead, storage: &DatabaseFiles, placed: Vec<PlacedWrite>, admission: &mut ReadBudget,
) -> Result<Vec<AppliedBatch>> {
    let ids = identities(head.fold(), storage, &placed, admission).await?;
    let mut by_batch = BTreeMap::<u64, Vec<BatchWrite>>::new();
    for (position, table, event) in placed {
        let Some(Some(id)) = ids.get(&(table.clone(), event.iid)).cloned() else { continue };
        by_batch.entry(position).or_default().push(BatchWrite { table, id, event });
    }
    let cuts = batch_cuts(head.fold(), storage, by_batch.keys().copied(), admission).await?;
    by_batch.into_iter().map(|(position, writes)| {
        let &(cut, previous) = cuts.get(&position).ok_or_else(|| crate::errors::broken_read("A retained batch has no cut"))?;
        Ok(AppliedBatch { cut, previous, writes })
    }).collect()
}

/// Each position's cut and the cut before it, from one read of `rtdb$batches`.
async fn batch_cuts(
    head: &HeadState, storage: &DatabaseFiles, positions: impl Iterator<Item = u64>, admission: &mut ReadBudget,
) -> Result<BTreeMap<u64, (Cut, Cut)>> {
    let positions = positions.collect::<Vec<_>>();
    let mut found = BTreeMap::new();
    if positions.is_empty() { return Ok(found); }
    let keys = positions.iter()
        .flat_map(|&position| [position, batch_step::position_before(position)])
        .map(|pos| ReadKey::BatchTime { pos })
        .collect::<BTreeSet<_>>();
    let times = storage.read_under(head, &keys, admission).await?;
    let database_id = head.cut().basis.database_id();
    let cut = |position: u64| -> Result<Cut> {
        let system_time = batch_step::batch_clock(times.batch_time(position), Timestamp::MIN)?;
        Ok(Cut { basis: Basis::new(database_id, position), system_time })
    };
    for position in positions {
        found.insert(position, batch_step::cut_pair(position, cut(position), &cut)?);
    }
    Ok(found)
}

/// The `_id` of every entity in `written`: from the version itself, else from the entity's history at the head.
/// An entity no version names, such as one erased whole, keeps an empty entry and contributes no write.
async fn identities(
    head: &HeadState, storage: &DatabaseFiles, written: &[(u64, TableRef, StoredEvent)], admission: &mut ReadBudget,
) -> Result<BTreeMap<(TableRef, Iid), Option<EntityId>>> {
    let mut ids = BTreeMap::<_, Option<EntityId>>::new();
    for (_, table, event) in written {
        let name = ids.entry((table.clone(), event.iid)).or_default();
        *name = batch_step::retain_id(name.take(), decoded_id(event));
    }
    let keys = ids.iter().filter(|(_, name)| name.is_none())
        .map(|((table, iid), _)| ReadKey::Point { table: table.clone(), iid: *iid })
        .collect::<BTreeSet<_>>();
    if keys.is_empty() { return Ok(ids); }
    let histories = storage.read_under(head, &keys, admission).await?;
    fill_missing_ids(&mut ids, &histories)?;
    Ok(ids)
}

fn fill_missing_ids(
    ids: &mut BTreeMap<(TableRef, Iid), Option<EntityId>>, histories: &rtdb_fold_persisted::persisted::ReadSet,
) -> Result<()> {
    for ((table, iid), name) in ids {
        if name.is_none() {
            *name = histories.point(table, *iid)?.iter()
                .find_map(|event| batch_step::retain_id(None, decoded_id(event)));
        }
    }
    Ok(())
}

fn decoded_id(event: &StoredEvent) -> Option<Result<EntityId>> {
    event.operation.document()?.get("_id").map(Value::owned_entity_id)
}

/// The batches a version may belong to, in positions and, for a version that records none, in system time.
struct Window {
    after: u64,
    upper: u64,
    from: Timestamp,
    through: Timestamp,
}

fn event_bytes(event: &StoredEvent) -> Result<u64> {
    let document = match &event.operation {
        StoredOperation::Put(cells) => Value::document_retained_bytes(cells)?,
        StoredOperation::Delete(units) => units.encoded().map_or(0, <[u8]>::len),
        StoredOperation::Erase | StoredOperation::Redacted => 0,
    };
    let key = event.entity_key.as_ref().map_or(0, |key| key.len());
    Ok(batch_step::event_charge(document, key))
}

#[test]
fn a_binary_identity_survives_an_invalid_put_and_a_delete() {
    use rtdb_storage_encoding::ordered::StructFields;

    let put = |value| StoredOperation::Put(StructFields::from([("_id".into(), value)]));
    let mut event = StoredEvent {
        position: None, origin: None, entity_key: None,
        iid: Iid::default(), system_from: Timestamp(20), commit_position: 0,
        valid_time: rtdb_value::time::Interval::ALL, recency: None,
        operation: put(Value::Binary(vec![1, 2])),
    };
    let named = batch_step::retain_id(None, decoded_id(&event));
    event.operation = put(Value::Null);
    assert!(matches!(decoded_id(&event), Some(Err(_))));
    let named = batch_step::retain_id(named, decoded_id(&event));
    event.operation = StoredOperation::DELETE;
    assert!(decoded_id(&event).is_none());
    assert_eq!(batch_step::retain_id(named, decoded_id(&event)), Some(EntityId::Binary(vec![1, 2])));
}

#[test]
fn a_retained_window_uses_the_written_version_even_when_commit_times_tie() {
    use crate::line_point::recorded_version;

    assert_eq!(retained_upper(7, 7, 9), None);
    assert_eq!(retained_upper(7, 9, 7), None);
    assert_eq!(retained_upper(7, 8, 9), Some(8));
    assert_eq!(retained_upper(7, u64::MAX, 8), Some(8));
    let at = |written, tx| LinePoint { version: recorded_version(written, tx), time: 30 };
    assert!(at(Some(8), Some(7)).in_window(7, 8, 30, 30));
    assert!(!at(Some(7), Some(8)).in_window(7, 8, 30, 30));
    assert!(at(None, Some(8)).in_window(7, 8, 30, 30));
    assert_eq!(recorded_version(Some(0), Some(8)), Some(0));
    assert_eq!(recorded_version(None, Some(0)), Some(0));
    assert_eq!(recorded_version(None, Some(-1)), None);
    assert_eq!(recorded_version(None, None), None);
}

#[test]
fn inherited_file_writes_clip_change_rows_to_the_fork_window() {
    use crate::feeds::{ChangeImages, append_change_rows};
    use rtdb_catalog::{CatalogTrie, ForkCap, proto::publication};
    use rtdb_format::batch::{EventBatch, build_event_batch};
    use rtdb_format_keys::table_keys::TrieKey;
    use rtdb_storage_encoding::object::PhysicalObjectName;
    use rtdb_value::time::Interval;

    let object = |sequence| {
        let producer: PhysicalObjectName = "~objects/00000000000040008000000000000001/00".parse().unwrap();
        Some(publication::PhysicalObject {
            name: Some(PhysicalObjectName { sequence, ..producer }.history_name().into()),
            sha256: Some(vec![1; 32]), length: Some(8), ..Default::default()
        })
    };
    let trie = CatalogTrie::published(&publication::File {
        data: object(1), metadata: object(2),
        trie_key: Some(TrieKey::l0(Version(4)).unwrap().to_string()), ..Default::default()
    }).unwrap().with_fork_cap(Some(ForkCap {
        at: 4, position: 3, system_time: Timestamp(30), valid_time: Some(Timestamp(5)),
    }));
    let delete = StoredEvent {
        position: None, origin: None, entity_key: None,
        iid: Iid::default(), system_from: Timestamp(20), commit_position: 0,
        valid_time: Interval::from_micros(1, 10).unwrap(), recency: None, operation: StoredOperation::DELETE,
    };
    let events = EventBatch::new(build_event_batch(&[delete], None, None).unwrap()).unwrap();
    let mut rows = Vec::new();
    visit_file_writes(&trie, &events, |write| {
        append_change_rows(&mut rows, &TableRef::new("public", "facts"), &EntityId::Integer(2), &write, &[], &[], ChangeImages::Both)
    }).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].valid, Some(Interval::from_micros(1, 6).unwrap()));
}
