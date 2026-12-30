//! The same workload read live from a writer and from a fresh reader after each flush.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use rtdb_domain::storage_domain::StorageDomain;
use rtdb_keys::memory::LocalKeyService;
use rtdb_writer::{DatabaseOpener, DatabaseSettings, OpenerParts, PoolPorts, WriterHandle};
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_fold_persisted::HeadState;
use rtdb_fold_persisted::persisted::visit_full_trie_events;
use rtdb_unit_store::cache::BufferPool;
use rtdb_tx::transact::{Cell, Effects, Row, RowEffect, GuardedWrite, Window};
use {
    rtdb_storage_encoding::id::Iid,
    rtdb_storage_encoding::{id::{EntityId, TableRef}, ordered::StructFields, value::Value},
    rtdb_value::timestamp::Timestamp,
    rtdb_budget::memory::MemoryBudget,
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{cell_logs::CellLogs, test_support::TestCollection};
use rtdb_erasure::ByReachability;

/// One write of the workload, applied the same way by both routes.
enum Write { Put(i64, &'static str), Delete(i64) }

const BEFORE_CUT: &[Write] = &[Write::Put(1, "one"), Write::Put(2, "two"), Write::Put(3, "three")];
const AFTER_CUT: &[Write] = &[Write::Put(2, "two again"), Write::Delete(3), Write::Put(4, "four")];

type Documents = BTreeMap<Iid, StructFields<Value>>;

/// The IID the writer and reader derive under the test lineage secret.
fn iid(id: i64) -> Iid { rtdb_keys::memory::lineage_keys().table(&docs()).of(&EntityId::Integer(id)) }

/// Each live entity's text by `_id` at the end of each cut.
const EXPECTED: [&[(i64, &str)]; 2] = [&[(1, "one"), (2, "two"), (3, "three")], &[(1, "one"), (2, "two again"), (4, "four")]];

fn texts(documents: &Documents) -> BTreeMap<Iid, Value> {
    documents.iter().map(|(iid, cells)| (*iid, cells.get("text").cloned().expect("every row has its text"))).collect()
}

impl Write {
    fn transact(&self, key: u8) -> GuardedWrite {
        let op = match self {
            Write::Put(id, text) => RowEffect::Put {
                table: docs(),
                rows: vec![Row {
                    id: EntityId::Integer(*id), valid: None,
                    cells: StructFields::from([("text".into(), Cell::Value(Value::Utf8((*text).into())))]),
                }],
                if_absent: false,
            },
            Write::Delete(id) => RowEffect::Delete { table: docs(), ids: vec![EntityId::Integer(*id)], valid: None },
        };
        GuardedWrite {
            adapter: None, request_digest: None, request_memory: None, anchor: Default::default(), key: rtdb_domain::retry_identity::RetryIdentity::perpetual([key.max(1); 16]).unwrap(), require: vec![], window: Window::default(),
            guards: vec![], then: op.into(), otherwise: Effects::default(), requires: vec![],
        }
    }
}

const DATABASE: Uuid = Uuid::from_u128(0x123456789abcdef0123456789abcdef0);

#[tokio::test]
async fn the_same_workload_answers_the_same_before_and_after_reopen() {
    let time = Arc::new(AtomicI64::new(10));
    let memory = MemoryBudget::new(64 << 20);
    let settings = DatabaseSettings {
        log_quota_bytes: None,
        staging_stock_bytes: 64 << 20,
        monotonic: rtdb_effects::system::monotonic(),
        wall: rtdb_effects::manual::SharedWall::over(Arc::clone(&time)),
        limits: rtdb_catalog::Limits { unpublished_bytes: 64 << 20, l0_files_per_table: 64 },
        fold_meta_limits: rtdb_fold_persisted::meta::HeadLimits::default(),
        flush_max_age: Duration::ZERO,
        cache_bytes: 1 << 20,
        memory: Arc::clone(&memory),
        buffer_bytes: 1 << 20,
        lineage_secrets: Arc::new(rtdb_keys::memory::FixedLineageSecret),
        erase_ledger_bytes: rtdb_writer::DEFAULT_ERASE_LEDGER_BYTES,
        adapter_receipt_retention: rtdb_writer::DEFAULT_ADAPTER_RECEIPT_RETENTION,
        legal_erasure_bound: rtdb_writer::DEFAULT_LEGAL_ERASURE_BOUND,
        erase_inflight: rtdb_fold_core::erasure::EraseInflight::DEFAULT,
        hold_lease: rtdb_unit_store::lineage::fork_fence::FENCE_LEASE,
    };
    let (opened, object_retirement) = rtdb_blob::memory::MemoryBlobStore::new("test")
        .open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &rtdb_unit_contract::StorageRoot::root())
        .expect("a memory leaf opens at its root");
    let (units, spaces) = rtdb_unit_store::unit_store::UnitStore::open_provider(&std::env::temp_dir(),
        opened, rtdb_keys::memory::boot_clock_keyrings(), rtdb_unit_store::unit_store::PlaintextTier::Off,
    ).expect("a unit store opens over the leaf");
    let (keys, retirement) = LocalKeyService::new(rtdb_effects::system::entropy()).with_retirement();
    let domain = StorageDomain::new("test").unwrap();
    let objects = rtdb_unit_store::retirement::ObjectRetirement::new(Arc::new(object_retirement));
    let incidents = Arc::new(rtdb_observe::recording::IncidentRecorder::default());
    let keepers = super::cell_logs::cell_keepers();
    let standings = Arc::new(rtdb_writer_retention::standing::memory::MemoryStandings::default());
    let place = rtdb_writer::opener::PoolPlace {
        cell: rtdb_domain::names::CellName::try_from("cell".to_owned()).unwrap(),
        pool: rtdb_domain::placement::PoolId::new("test".to_owned().try_into().unwrap(), "pool".to_owned().try_into().unwrap()),
    };
    let collection = Arc::new(TestCollection::new(ByReachability::new(retirement), rtdb_erasure::CollectionParts {
        cell: rtdb_store::register::Cell::new("cell"),
        domain: domain.clone(),
        units: units.clone(),
        keys: keys.clone(),
        options: rtdb_erasure::ErasureOptions::new(
            settings.pass_resources(), std::time::Duration::from_secs(60), rtdb_writer::DEFAULT_ERASE_AUDIT_PAGES,
        ),
        registers: rtdb_store::register::RegisterStore::new(spaces.registers),
        incidents: incidents.clone(),
        terminals: None,
        objects,
        standings: Arc::clone(&standings) as Arc<dyn rtdb_writer_retention::standing::Standings>,
    }));
    let masking_marks = rtdb_erase_ledger::erase_ledger::MaskingMarks::new(
        rtdb_store::register::RegisterStore::in_memory(), domain.as_str().to_owned(), Arc::clone(units.keys().clock()),
    );
    let storage = DatabaseOpener::new(OpenerParts {
        log: keepers.log(0),
        place,
        standings: Arc::clone(&standings) as Arc<dyn rtdb_writer_retention::standing::Standings>,
        interpreters: rtdb_writer::OpenerInterpreters::aligned(),
        domain: domain.clone(),
        units: units.clone(),
        keys,
        settings: settings.clone(),
        parent_roots: Arc::new(rtdb_fold_persisted::durable_roots::ParentRoots::default()),
        incidents,
        reclaim: collection.clone(),
        ports: PoolPorts { masking_marks: Some(masking_marks), ..PoolPorts::isolated() },
    }).expect("fresh root cache");
    let jobs = Arc::new(rtdb_maintenance::jobs::DomainJobs::new(
        rtdb_maintenance::MergeConfig::new(std::env::temp_dir()),
        domain, units, Arc::clone(storage.page_cache()), Arc::clone(&settings.lineage_secrets), collection,
        Default::default(), Arc::clone(&memory),
        Arc::clone(&settings.monotonic), Arc::new(rtdb_erasure::ProgressCoverage),
        rtdb_fold_core::erasure::ErasurePolicy::new(rtdb_fold_core::erasure::EraseInflight::DEFAULT), storage.masking_marks().cloned(),
    ));
    let buffers = storage.buffers();
    let store = Arc::clone(storage.store());
    let logs = CellLogs::new(keepers, storage, jobs, store, standings);
    logs.create(DATABASE).await.unwrap();
    let writer: WriterHandle = logs.writer(DATABASE, 1).await.unwrap();

    let mut key = 0_u8;
    for (cut, writes) in [BEFORE_CUT, AFTER_CUT].into_iter().enumerate() {
        for write in writes {
            key += 1;
            time.fetch_add(10, Ordering::SeqCst);
            writer.transact(write.transact(key)).await.unwrap();
        }
        let live = documents(&writer.applied_head().await.unwrap(), &buffers, &memory, &docs()).await;
        writer.flush().await.unwrap().expect("live rows are due");
        let reader = logs.reader(DATABASE).await.unwrap();
        let reopened = documents(&reader.applied_head().await.unwrap(), &buffers, &memory, &docs()).await;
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
    if let Some(entry) = head.snapshot().table_entry(table) {
        let cancellation = CancellationToken::new();
        let mut tries = head.snapshot().trie_entries(table).unwrap();
        tries.sort_by_key(|trie| trie.key.through());
        for trie in tries {
            visit_full_trie_events(storage, memory, &cancellation, &entry.slug, trie, |events| {
                for row in 0..events.len() { offer(events.read_event(row)?); }
                Ok(())
            }).await.unwrap();
        }
    }
    for segment in head.snapshot().iter_segments(table) {
        for row in segment.ordered_events().unwrap() { offer(row.source.event().unwrap()); }
    }
    latest.into_iter().filter_map(|(iid, event)| match event.operation {
        StoredOperation::Put(cells) => Some((iid, cells.into_iter().filter(|(name, _)| name != "_id").collect())),
        _ => None,
    }).collect()
}

fn docs() -> TableRef { TableRef::new("public", "docs") }
