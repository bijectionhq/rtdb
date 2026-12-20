//! The first split's registration scan's read of one of home's files (SHARD-v2 §5.1 K3, X12, R56).
//!
//! A database never placed registers no unit (N = 1). At its first split, between the first `Prepare`, which turns registration
//! on, and the first `Place`, home's scan reads each file its head lists and registers the (unit, cell) pairs its rows attach at
//! the units' anchors with home's markers. This reads one file and answers those pairs.
//!
//! The read is idempotent and keeps no state: a scan that stopped is run again over the same files, and what it registered
//! already is marked at home and is left as it is.

use std::{collections::BTreeSet, sync::Arc};

use arrow_array::RecordBatch;
use rtdb_blob::key::ObjectKey;
use rtdb_budget::memory::MemoryBudget;
use rtdb_catalog::{CatalogTrie, unit_anchor_keys_of, held_copy_source, require_hold_selected, io::{open_input, read_page}};
use rtdb_typed::seek::is_held_units;
use rtdb_fold_persisted::persisted::{DataProjection, route_pages};
use rtdb_format::{batch::EventBatch, event::PageEvent, table_keys::TableSlug};
use rtdb_store::{ExpectedObject, ObjectRead};
use rtdb_unit_store::{cache::BufferPool, unit_store::UnitStore};
use rtdb_value::{error::Result, id::{Iid, TableRef}, time::EventOp, unit_digest::UnitAnchorKey};
use rtdb_value::cell::{Cell};

/// What a file's rows attach: each unit and the cell of the row it is attached to.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FileAttachments {
    /// Each (anchor key of a unit, cell of a row attached to it), where the row's cell is `Cell::Home` for a row of a table no
    /// placement places and otherwise the cell its iid names.
    pub attaches: BTreeSet<(UnitAnchorKey, Cell)>,
}

/// Where the rows of a file lie: the cell each unit its rows attach is registered at (SHARD-v2 R56, R57 §6).
#[derive(Clone, Copy)]
pub enum Locate<'a> {
    /// A table no placement places: every row lies at `Cell::Home`.
    Home,
    /// A table placed by its keys' place: a row lies at the cell its iid names.
    Iid,
    /// `sys.held`: a held copy lies at its source row's cell, the cell the function gives the source table and storage key its
    /// `source_*` columns name (R33, R57 §6), exactly where a live write of the copy registers its units (K3). A copy that names
    /// no source lies at `Home`, as a live write of it does.
    HeldSource(&'a (dyn Fn(&TableRef, &[u8]) -> Cell + Sync)),
}

impl FileAttachments {
    /// Observes `events`, the events of one page of a file of `table`, whose rows lie as `locate` says. A put's units are its
    /// erasure attachments by the shared selector ([`unit_anchor_keys_of`], R75): a held copy's stored
    /// attachments, its hold unit and the exact generation units the decision left open, never a subject unit; every other row's
    /// `_units`. A held posting attaches
    /// nothing of its own: it carries the units its copy's own row registers. A delete attaches the units it carries.
    ///
    /// Refused [`rtdb_catalog::errors::PRE_CUTOVER_HELD`] by a held copy or posting that predates its hold's unit: the
    /// first split registers no such state, and nothing backfills it (hard cutover).
    pub fn observe(&mut self, events: &[PageEvent], table: &TableRef, locate: Locate<'_>, memory: &Arc<MemoryBudget>) -> Result<()> {
        self.observe_selected(events, table, locate, &|_| true, memory)
    }

    fn observe_selected(
        &mut self, events: &[PageEvent], table: &TableRef, locate: Locate<'_>, selected: &(dyn Fn(Cell) -> bool + Sync),
        memory: &Arc<MemoryBudget>,
    ) -> Result<()> {
        for event in events.iter().filter(|event| matches!(event.op, EventOp::Put | EventOp::Delete)) {
            require_hold_selected(table, event, memory)?;
            if is_held_units(table) {
                continue;
            }
            let cell = match locate {
                Locate::Home => Cell::Home,
                Locate::Iid => Cell::At(event.iid.cell()),
                Locate::HeldSource(at) => match held_copy_source(table, event, memory)? {
                    Some((source, key)) => at(&source, &key),
                    None => Cell::Home,
                },
            };
            if !selected(cell) {
                continue;
            }
            for unit in unit_anchor_keys_of(table, event, memory)? {
                self.attaches.insert((unit, cell));
            }
        }
        Ok(())
    }

    /// Observes `page`, a page of a file of `table`, whose rows lie as `locate` says.
    pub fn observe_page(&mut self, page: &RecordBatch, table: &TableRef, locate: Locate<'_>, memory: &Arc<MemoryBudget>) -> Result<()> {
        let events = EventBatch::new(page.clone())?.page_events()?;
        self.observe(&events, table, locate, memory)
    }
}

/// Reads the file's pages whose IID ranges can reach the selected cells and returns the units its selected rows attach.
/// Held rows and home tables have no useful relationship between their IID and their registration cell, so they read whole files.
pub async fn scan_file(
    storage: &Arc<BufferPool>, slug: &TableSlug, trie: &CatalogTrie, table: &TableRef, locate: Locate<'_>,
    selected: &(dyn Fn(Cell) -> bool + Sync), intersects: &(dyn Fn(Iid, Iid) -> bool + Sync), memory: &Arc<MemoryBudget>,
) -> Result<FileAttachments> {
    if matches!(locate, Locate::Iid) {
        let mut routed = route_pages(storage, memory, || Ok(()), slug, trie, intersects).await?;
        if routed.is_indexed() {
            let mut found = FileAttachments::default();
            for page in routed.pages.into_keys() {
                let (batch, _charge) = routed.file.decode_event_page(page, memory, DataProjection::Full, false).await?;
                let events = EventBatch::new(batch)?.page_events()?;
                found.observe_selected(&events, table, locate, selected, memory)?;
            }
            return Ok(found);
        }
    }
    scan_whole_file(storage.object_store(), &trie.data_key(), trie.data_object().as_ref(), table, locate, selected, memory).await
}

async fn scan_whole_file(
    store: &UnitStore, key: &ObjectKey, expected: Option<&ExpectedObject>, table: &TableRef, locate: Locate<'_>,
    selected: &(dyn Fn(Cell) -> bool + Sync), memory: &Arc<MemoryBudget>,
) -> Result<FileAttachments> {
    let read = expected.map_or(ObjectRead::Whole, ObjectRead::Sealed);
    let size = match expected.and_then(|object| object.length) {
        Some(size) => size,
        None => store.head(key).await?.size,
    };
    let size = usize::try_from(size).map_err(crate::invalid)?;
    let allocation = store.whole_object_allocation(key, size)?;
    let _held = memory.reserve(allocation.retained_bytes)?;
    let bytes = {
        let _scratch = memory.reserve(allocation.scratch_bytes)?;
        store.read_object(key, read).await?
    };
    if bytes.len() != size {
        return Err(crate::invalid("Unit backfill read returned a different length"));
    }
    let (mut reader, _opening) = open_input(std::io::Cursor::new(bytes), memory)?;
    let mut found = FileAttachments::default();
    for page in 0..reader.page_count() {
        let batch = read_page(&mut reader, page, memory)?;
        let events = EventBatch::new(batch.as_record_batch().clone())?.page_events()?;
        found.observe_selected(&events, table, locate, selected, memory)?;
    }
    Ok(found)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_format::{batch::build_event_batch, event::{DeleteUnits, StoredEvent, StoredOperation}};
    use rtdb_value::{ordered::StructFields, time::Interval, timestamp::Timestamp, unit_digest::UnitDigest, value::Value};

    /// The column a row's units lie in (`rtdb_typed::model::UNITS`).
    const UNITS: &str = "_units";

    fn notes() -> TableRef { TableRef::new("app", "notes") }

    fn event(iid: [u8; 16], time: i64, operation: StoredOperation) -> StoredEvent {
        StoredEvent {
            admission: None,
            iid: Iid(iid), system_from: Timestamp(time), operation, valid_time: Interval::ALL,
            position: None, commit_position: 0, origin: None, recency: None, entity_key: None,
        }
    }

    fn put(units: &[&[u8]]) -> StoredOperation {
        StoredOperation::Put(StructFields::from([
            (UNITS.into(), Value::List(units.iter().map(|unit| Value::Binary(unit.to_vec())).collect::<Vec<_>>().into())),
        ]))
    }

    fn page(rows: &[StoredEvent]) -> RecordBatch {
        let fields = StructFields::from([(UNITS.into(), Value::List(vec![Value::Binary(vec![1])].into()).logical_type())]);
        build_event_batch(rows, Some(fields), None).unwrap()
    }

    /// SHARD-v2 §5.1 X12: the first split's scan reads each put's units at the cell of its row, reads a delete's units there too, and holds each
    /// pair once, so a re-run over the same page changes nothing.
    #[test]
    fn a_page_s_events_attach_their_units_at_their_rows_cells_and_a_rerun_changes_nothing() {
        let (first, second) = ([0x40, 0, 0, 1, 0, 0, 0, 2, 9, 9, 9, 9, 9, 9, 9, 9], [0x80, 0, 0, 1, 0, 0, 0, 3, 8, 8, 8, 8, 8, 8, 8, 8]);
        let rows = [
            event(first, 3, put(&[b"unit-one", b"unit-shared"])), event(first, 2, StoredOperation::Delete(DeleteUnits::of([b"unit-removal".as_slice()]))), event(second, 1, put(&[b"unit-shared"])),
        ];
        let memory = MemoryBudget::new(1 << 20);
        let mut found = FileAttachments::default();
        found.observe_page(&page(&rows), &notes(), Locate::Iid, &memory).unwrap();
        let key = |unit: &[u8]| UnitAnchorKey::of(unit).unwrap();
        let (cell_a, cell_b) = (Cell::At(Iid(first).cell()), Cell::At(Iid(second).cell()));
        assert_eq!(found.attaches, BTreeSet::from([(key(b"unit-one"), cell_a), (key(b"unit-removal"), cell_a), (key(b"unit-shared"), cell_a), (key(b"unit-shared"), cell_b)]));
        let once = found.clone();
        found.observe_page(&page(&rows), &notes(), Locate::Iid, &memory).unwrap();
        assert_eq!(found, once, "the same page observed twice");
    }

    #[tokio::test]
    async fn a_scoped_scan_does_not_read_an_unrelated_iid_page() {
        use rtdb_catalog::proto::publication::{File, PhysicalObject};
        use rtdb_format::{ipc::{PageDecoder, pages::ARROW_FILE, write_file}, metadata::MetadataBuilder,
            page_directory::PageDirectory, table_keys::TrieKey};
        use rtdb_unit_store::{object_store::StoredUnit, unit_name::UnitName};
        use rtdb_value::{coord::Version, object::PhysicalObjectName};

        let moving = [0x40; 16];
        let remaining = [0x80; 16];
        let pages = [page(&[event(moving, 1, put(&[b"unit/moving"]))]), page(&[event(remaining, 1, put(&[b"remaining"]))])];
        let mut metadata = MetadataBuilder::new(false, false, rtdb_keys::memory::stats_seed());
        let first = metadata.write_leaf(&pages[0]).unwrap();
        let second = metadata.write_leaf(&pages[1]).unwrap();
        metadata.write_iid_branch([None, Some(first), Some(second), None]).unwrap();
        let (metadata, _) = metadata.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
        let memory = MemoryBudget::new(8 << 20);
        let mut data = write_file(pages[0].schema().as_ref(), &pages).unwrap();
        let directory = PageDirectory::capture_bytes(&data, &memory).unwrap();
        let (metadata, run_index) = metadata.write_run_index(&directory, Vec::new()).unwrap();
        let tail = data.len() - 10;
        let footer = tail - arrow_ipc::reader::read_footer_length(data[tail..].try_into().unwrap()).unwrap();
        let decoder = PageDecoder::from_footer(&data[footer..tail], footer as u64, None).unwrap();
        let bad_page = decoder.page_range(1).unwrap();
        data[bad_page.end as usize - 1] ^= 1;

        let store = rtdb_unit_store::memory::writer();
        let names = store.object_allocator().unwrap();
        let unit = |name: PhysicalObjectName| UnitName::new(ObjectKey::new(name.to_string()).unwrap()).unwrap();
        let object = |name: PhysicalObjectName, stored: StoredUnit| PhysicalObject {
            sealed: rtdb_catalog::sealed_under(stored.sealed.map(|sealed| (sealed.seal, sealed.pages))),
            name: Some(name.history_name().into()), length: Some(stored.length), sha256: Some(stored.sha256.to_vec()), version: None,
        };
        let data_name = names.allocate().unwrap();
        let data = object(data_name, store.put_unit(&unit(data_name), &ARROW_FILE, data.into()).await.unwrap());
        let metadata_name = names.allocate().unwrap();
        let metadata = object(metadata_name, store.put_unit(&unit(metadata_name), &rtdb_layout::FIXED, metadata.into()).await.unwrap());
        let trie = CatalogTrie::published(&File {
            trie_key: Some(TrieKey::l0(Version(1)).unwrap().to_string()), data: Some(data), metadata: Some(metadata),
            run_index: Some(run_index.into()), ..File::default()
        }).unwrap();
        let slug = TableSlug::for_oid(1);
        let storage = Arc::new(BufferPool::new(store, 8 << 20, rtdb_effects::system::monotonic()));
        let iid = Iid(moving);
        let cell = Cell::At(iid.cell());
        let found = scan_file(&storage, &slug, &trie, &notes(), Locate::Iid, &|candidate| candidate == cell,
            &|first, last| first <= iid && iid <= last, &memory).await.unwrap();
        assert_eq!(found.attaches, BTreeSet::from([(UnitAnchorKey::of(b"unit/moving").unwrap(), cell)]));
        let remaining = Iid(remaining);
        let unreadable = scan_file(&storage, &slug, &trie, &notes(), Locate::Iid, &|_| true,
            &|first, last| first <= remaining && remaining <= last, &memory).await.unwrap_err();
        assert_eq!(unreadable.code, rtdb_format::errors::FRAME_DIGEST);
    }

    /// A table no placement places registers at `Home`, whatever its rows' iids.
    #[test]
    fn a_row_of_an_unplaced_table_attaches_at_home() {
        let memory = MemoryBudget::new(1 << 20);
        let mut found = FileAttachments::default();
        found.observe_page(&page(&[event([7; 16], 1, put(&[b"unit-home"]))]), &notes(), Locate::Home, &memory).unwrap();
        assert_eq!(found.attaches, BTreeSet::from([(UnitAnchorKey::of(b"unit-home").unwrap(), Cell::Home)]));
    }

    /// The held copy of the row `r1` of `app.placed` at `place`, as a page of `sys.held` stores it. `units` is its `_units` cell:
    /// its hold's unit and each generation unit of its image, or what a copy of an older premise carried.
    /// GUESSED: a held page encodes `hold`, `image` and `source_*` as binary and utf8 columns and `_units` as a list of binary.
    fn held_page(iid: [u8; 16], hold: &[u8], units: &[Vec<u8>], image_units: &[Vec<u8>]) -> RecordBatch {
        let image = serde_json::to_vec(&serde_json::json!({ "units": image_units })).unwrap();
        let copy = StoredOperation::Put(StructFields::from([
            ("hold".into(), Value::Binary(hold.to_vec())), ("image".into(), Value::Binary(image)),
            ("source_table".into(), Value::Utf8("app.placed".into())),
            ("source_place".into(), Value::Binary(b"place".to_vec())), ("source_id".into(), Value::Binary(b"r1".to_vec())),
            (UNITS.into(), Value::List(units.iter().map(|unit| Value::Binary(unit.clone())).collect::<Vec<_>>().into())),
        ]));
        let fields = StructFields::from([
            ("hold".into(), Value::Binary(vec![1]).logical_type()), ("image".into(), Value::Binary(vec![1]).logical_type()),
            ("source_table".into(), Value::Utf8("a".into()).logical_type()),
            ("source_place".into(), Value::Binary(vec![1]).logical_type()), ("source_id".into(), Value::Binary(vec![1]).logical_type()),
            (UNITS.into(), Value::List(vec![Value::Binary(vec![1])].into()).logical_type()),
        ]);
        build_event_batch(&[event(iid, 1, copy)], Some(fields), None).unwrap()
    }

    const COPY: [u8; 16] = [0x40, 0, 0, 1, 0, 0, 0, 2, 9, 9, 9, 9, 9, 9, 9, 9];

    /// The cell `app.placed`'s row `r1` of `place` lies at, as the writer's placer gives it: neither the copy's own iid's cell nor
    /// `Home`, so a registration at any other cell is told apart.
    const SOURCE: Cell = Cell::At(0x9000_0000_0000_0007);

    fn locate_source(table: &TableRef, key: &[u8]) -> Cell {
        assert_eq!(*table, TableRef::new("app", "placed"), "the copy names its source table");
        assert_eq!(key, rtdb_value::place::row_key(b"place", b"r1").as_slice(), "and its source row's storage key");
        SOURCE
    }

    fn generation() -> Vec<u8> { rtdb_value::unit_digest::GenerationUnit { protection: [7; 32], generation: 2 }.to_unit() }

    fn held() -> TableRef { TableRef::new("sys", "held") }

    /// Legal-hold contract (final rule) over SHARD-v2 §5.1 K3, X12, R75: the first split registers a held copy by its hold's unit
    /// and the exact generation units its stored attachments carry, never by a subject unit, and at its
    /// source row's cell, where a live write of the copy registers them: never at the copy's own iid's cell, never at `Home`.
    #[test]
    fn a_held_file_registers_each_copy_by_its_hold_and_generation_units_at_its_source_cell() {
        let hold = rtdb_typed::erase::hold_unit(b"hold-1");
        let page = held_page(COPY, b"hold-1", &[hold.clone(), generation()], &[b"plain".to_vec(), generation()]);
        let memory = MemoryBudget::new(1 << 20);
        let mut found = FileAttachments::default();
        found.observe_page(&page, &held(), Locate::HeldSource(&locate_source), &memory).unwrap();
        assert_eq!(found.attaches, BTreeSet::from([(UnitAnchorKey::of(&hold).unwrap(), SOURCE), (UnitAnchorKey::of(&generation()).unwrap(), SOURCE)]),
            "the hold's unit and the one generation unit, at the source row's cell and no other");
    }

    #[test]
    fn a_scoped_scan_selects_a_held_copy_by_its_source_cell() {
        let hold = rtdb_typed::erase::hold_unit(b"hold-1");
        let page = held_page(COPY, b"hold-1", &[hold.clone(), generation()], &[generation()]);
        let memory = MemoryBudget::new(1 << 20);
        let events = EventBatch::new(page).unwrap().page_events().unwrap();
        let mut found = FileAttachments::default();
        found.observe_selected(&events, &held(), Locate::HeldSource(&locate_source),
            &|cell| cell == Cell::At(Iid(COPY).cell()), &memory).unwrap();
        assert!(found.attaches.is_empty());
        found.observe_selected(&events, &held(), Locate::HeldSource(&locate_source),
            &|cell| cell == SOURCE, &memory).unwrap();
        assert_eq!(found.attaches, BTreeSet::from([(UnitAnchorKey::of(&hold).unwrap(), SOURCE), (UnitAnchorKey::of(&generation()).unwrap(), SOURCE)]));
    }

    /// Legal-hold contract over R75: a held posting attaches nothing of its own, its copy registers the units it carries, so the
    /// first split registers each unit of a copy once, at the copy's source cell, whichever file lists the posting.
    #[test]
    fn a_held_posting_registers_nothing_of_its_own() {
        let units = vec![UnitDigest::of(b"hold").0.to_vec()];
        let posting = StoredOperation::Put(StructFields::from([
            ("erasure_unit_digests".into(), Value::List(units.iter().map(|unit| Value::Binary(unit.clone())).collect::<Vec<_>>().into())),
        ]));
        let fields = StructFields::from([("erasure_unit_digests".into(), Value::List(vec![Value::Binary(vec![1])].into()).logical_type())]);
        let page = build_event_batch(&[event(COPY, 1, posting)], Some(fields), None).unwrap();
        let mut found = FileAttachments::default();
        found.observe_page(&page, &TableRef::new("sys", "held$units"), Locate::Iid, &MemoryBudget::new(1 << 20)).unwrap();
        assert!(found.attaches.is_empty());
    }

    /// Legal-hold contract (no backfill) over R75: a held copy whose attachments do not name its hold's unit, which an older premise
    /// attached by its image's units, is pre-cutover state. The first split refuses it with its typed code and registers nothing.
    #[test]
    fn a_held_copy_with_no_hold_unit_is_refused_as_pre_cutover_state() {
        let memory = MemoryBudget::new(1 << 20);
        let old = held_page(COPY, b"hold-1", &[b"plain".to_vec()], &[b"plain".to_vec()]);
        let mut found = FileAttachments::default();
        let refused = found.observe_page(&old, &held(), Locate::HeldSource(&locate_source), &memory).unwrap_err();
        assert_eq!(refused.code, rtdb_catalog::errors::PRE_CUTOVER_HELD);
        assert!(found.attaches.is_empty(), "nothing registers from a refused file");
    }

    /// Legal-hold contract (no backfill) over R75: a held posting with no erasure units, as a posting of the older column was, is
    /// pre-cutover state and is refused with the same typed code.
    #[test]
    fn a_held_posting_with_no_erasure_units_is_refused_as_pre_cutover_state() {
        let posting = StoredOperation::Put(StructFields::from([("image_unit_digests".into(), Value::List(vec![Value::Binary(vec![1; 32])].into()))]));
        let fields = StructFields::from([("image_unit_digests".into(), Value::List(vec![Value::Binary(vec![1])].into()).logical_type())]);
        let page = build_event_batch(&[event(COPY, 1, posting)], Some(fields), None).unwrap();
        let refused = FileAttachments::default()
            .observe_page(&page, &TableRef::new("sys", "held$units"), Locate::Iid, &MemoryBudget::new(1 << 20)).unwrap_err();
        assert_eq!(refused.code, rtdb_catalog::errors::PRE_CUTOVER_HELD);
    }
}
