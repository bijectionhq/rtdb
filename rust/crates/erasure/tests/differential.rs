use rtdb_store::ObjectStore as _;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use rtdb_unit_store::crypt::StorageDomain;
use rtdb_testkit::local_key_service::LocalKeyService;
use rtdb_testkit::log_cell::LogCell;
use rtdb_writer::{DomainOptions, DomainStorage, MultiDatabase};
use rtdb_erasure::ByReachability;
use rtdb_format::data::{StoredEvent, StoredOperation};
use rtdb_fold_persisted::HeadState;
use rtdb_fold_persisted::persisted::visit_full_trie_events;
use rtdb_testkit::memory_store::MemoryStore;
use rtdb_unit_store::cache::BufferPool;
use rtdb_tx::transact::{Cell, Op, Row, Transact, Window};
use {rtdb_value::{id::{EntityId, Iid, TableRef}, ordered::StructFields, timestamp::Timestamp, value::Value}, rtdb_budget::memory::MemoryBudget};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

/// One write of the workload, applied the same way by both routes.
enum Write { Put(i64, &'static str), Delete(i64) }

const BEFORE_CUT: &[Write] = &[Write::Put(1, "one"), Write::Put(2, "two"), Write::Put(3, "three")];
const AFTER_CUT: &[Write] = &[Write::Put(2, "two again"), Write::Delete(3), Write::Put(4, "four")];

type Documents = BTreeMap<Iid, StructFields<Value>>;

/// The IID the writer and reader derive under the test lineage secret.
fn iid(id: i64) -> Iid { rtdb_testkit::keys::lineage_keys().table(&docs()).of(&EntityId::Integer(id)) }

/// Each live entity's text by `_id` at the end of each cut.
const EXPECTED: [&[(i64, &str)]; 2] = [&[(1, "one"), (2, "two"), (3, "three")], &[(1, "one"), (2, "two again"), (4, "four")]];

fn texts(documents: &Documents) -> BTreeMap<Iid, Value> {
    documents.iter().map(|(iid, cells)| (*iid, cells.get("text").cloned().expect("every row has its text"))).collect()
}

impl Write {
    fn transact(&self, key: u8) -> Transact {
        let op = match self {
            Write::Put(id, text) => Op::Put {
                table: docs(),
                rows: vec![Row {
                    id: EntityId::Integer(*id), valid: None, custody_group: None, protected_columns: Vec::new(), custody_payload: None,
                    cells: StructFields::from([("text".into(), Cell::Value(Value::Utf8((*text).into())))]),
                }],
                if_absent: false,
            },
            Write::Delete(id) => Op::Delete { table: docs(), ids: vec![EntityId::Integer(*id)], valid: None },
        };
        Transact {
            custody_request_digest: None, request_memory: None, anchor: Default::default(), key: vec![key; 16], require: vec![], window: Window::default(),
            guards: vec![], ops: vec![op], otherwise: vec![], requires: vec![],
        }
    }
}

const DATABASE: Uuid = Uuid::from_u128(0x123456789abcdef0123456789abcdef0);

#[tokio::test]
async fn the_same_workload_answers_the_same_before_and_after_reopen() {
    let store = Arc::new(MemoryStore::default());
    let time = Arc::new(AtomicI64::new(10));
    let clock = Arc::clone(&time);
    let memory = MemoryBudget::new(64 << 20);
    let options = DomainOptions {
        runtime_clock: &TestHostClock,
        drift_micros: 5,
        limits: rtdb_fold_persisted::table_catalog::Limits { unpublished_bytes: 64 << 20, l0_files_per_table: 64 },
        fold_meta_limits: rtdb_fold_persisted::meta::FoldMetaLimits::default(),
        flush_max_age: Duration::ZERO,
        cache_bytes: 1 << 20,
        memory: Arc::clone(&memory),
        buffer_bytes: 1 << 20,
        clock: Arc::new(move || Timestamp(clock.load(Ordering::SeqCst))),
        disposal_pace: Duration::from_secs(60),
        artefact_kinds: Vec::new(),
        search_audit: Arc::new(rtdb_search::SearchRunAudit),
        read_cache: None,
        plaintext_cache: None,
        lineage_secrets: Arc::new(rtdb_testkit::keys::TestLineageSecret),
        adapter_erasure: Arc::new(rtdb_erasure::OrderedAdapterErasure),
        erase_backlog: rtdb_writer::DEFAULT_ERASE_BACKLOG,
        erase_ledger_bytes: rtdb_writer::DEFAULT_ERASE_LEDGER_BYTES,
        erase_audit_pages: rtdb_writer::DEFAULT_ERASE_AUDIT_PAGES,
        adapter_receipt_retention: rtdb_writer::DEFAULT_ADAPTER_RECEIPT_RETENTION,
        erase_inflight: rtdb_fold_persisted::meta::erase_inflight::EraseInflight::DEFAULT,
    };
    let storage = DomainStorage::new(
        StorageDomain::new("test").unwrap(), store.clone(), Arc::new(LocalKeyService::default()), rtdb_testkit::keyrings::boot_clock_keyrings(), options, Arc::new(ByReachability),
    ).unwrap();
    let buffers = storage.buffers();
    let logs = LogCell::new(storage.clone(), store.clone());
    logs.create(DATABASE).await.unwrap();
    let mut writer: MultiDatabase = logs.writer(DATABASE, 1).await.unwrap();

    let mut key = 0_u8;
    for (cut, writes) in [BEFORE_CUT, AFTER_CUT].into_iter().enumerate() {
        for write in writes {
            key += 1;
            time.fetch_add(10, Ordering::SeqCst);
            writer.apply_transaction(&write.transact(key)).await.unwrap();
        }
        let live = documents(&writer.head(), &buffers, &memory, &docs()).await;
        writer.flush_writer().flush().await.unwrap().expect("live rows are due");
        let reader = logs.reader(DATABASE).await.unwrap();
        let reopened = documents(&reader.head(), &buffers, &memory, &docs()).await;
        let expected = EXPECTED[cut].iter().map(|(id, text)| (iid(*id), Value::Utf8((*text).into()))).collect::<BTreeMap<_, _>>();
        assert_eq!(texts(&live), expected, "cut {cut}: the entities by `_id`");
        assert_eq!(live, reopened, "cut {cut}: a flush and a fresh reader change no answer");
    }
}

async fn documents(head: &HeadState, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, table: &TableRef)
    -> BTreeMap<Iid, StructFields<Value>>
{
    let head = head.make_resident(std::slice::from_ref(table)).await.unwrap();
    let mut latest = BTreeMap::<Iid, StoredEvent>::new();
    // Visited oldest first, so an event that ties the current one on both keys replaces it.
    let mut offer = |event: StoredEvent| {
        let order = |event: &StoredEvent| (event.system_from, event.position.map(|position| (position.transaction.0, position.ordinal)));
        if latest.get(&event.iid).is_none_or(|current| order(&event) >= order(current)) { latest.insert(event.iid, event); }
    };
    if let Some(entry) = head.snapshot.table_entry(table) {
        let cancellation = CancellationToken::new();
        let mut tries = head.snapshot.trie_entries(table);
        tries.sort_by_key(|trie| trie.key.through());
        for trie in tries {
            visit_full_trie_events(storage, memory, &cancellation, &entry.slug, trie, |events| {
                for row in 0..events.len() { offer(events.read_event(row)?); }
                Ok(())
            }).await.unwrap();
        }
    }
    for segment in head.snapshot.iter_segments(table) {
        for row in segment.ordered_events().unwrap() { offer(row.source.event().unwrap()); }
    }
    latest.into_iter().filter_map(|(iid, event)| match event.operation {
        StoredOperation::Put(cells) => Some((iid, cells.into_iter().filter(|(name, _)| name != "_id").collect())),
        _ => None,
    }).collect()
}

fn docs() -> TableRef { TableRef::new("public", "docs") }

struct TestHostClock;

impl rtdb_budget::runtime::HostClock for TestHostClock {
    fn runtime_now(&self) -> std::time::Instant { tokio::time::Instant::now().into_std() }
    fn steady_now(&self) -> std::time::Instant { std::time::Instant::now() }
    fn wall_now(&self) -> std::time::SystemTime { std::time::SystemTime::now() }
}
