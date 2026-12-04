#[path = "../../replication/tests/support/mod.rs"]
mod support;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use rtdb_crypt::{LocalKeyService, StorageDomain};
use rtdb_db::{ByReachability, DomainOptions, DomainStorage, MultiDatabase, test_support::LogCell};
use rtdb_storage::{MemoryStore, sealing::keyrings::UnitKeyrings};
use rtdb_tx::transact::{Cell, Op, Row, Transact, Window};
use rtdb_types::{EntityId, Iid, MemoryBudget, StructFields, Timestamp, Value};
use support::{Harness, docs, documents};
use uuid::Uuid;

/// One write of the workload, applied the same way by both routes.
enum Write { Put(i64, &'static str), Delete(i64) }

const BEFORE_CUT: &[Write] = &[Write::Put(1, "one"), Write::Put(2, "two"), Write::Put(3, "three")];
const AFTER_CUT: &[Write] = &[Write::Put(2, "two again"), Write::Delete(3), Write::Put(4, "four")];

type Documents = BTreeMap<Iid, StructFields<Value>>;

/// The IID both routes key an integer `_id` by: both open under the test lineage secret, so they derive the same one.
fn iid(id: i64) -> Iid { rtdb_types::LineageKeys::for_tests().table(&docs()).of(&EntityId::Integer(id)) }

/// Each live entity's text by `_id` at the end of each cut.
const EXPECTED: [&[(i64, &str)]; 2] = [&[(1, "one"), (2, "two"), (3, "three")], &[(1, "one"), (2, "two again"), (4, "four")]];

fn texts(documents: &Documents) -> BTreeMap<Iid, Value> {
    documents.iter().map(|(iid, cells)| (*iid, cells.get("text").cloned().expect("every row has its text"))).collect()
}

impl Write {
    fn sql(&self) -> String {
        match self {
            Write::Put(id, text) => format!("INSERT INTO docs (_id, text) VALUES ({id}, '{text}')"),
            Write::Delete(id) => format!("DELETE FROM docs WHERE _id = {id}"),
        }
    }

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
            custody_request_digest: None, request_memory: None, key: vec![key; 16], require: vec![], window: Window::default(),
            guards: vec![], ops: vec![op], otherwise: vec![], requires: vec![],
        }
    }
}

/// The default route at both cuts: `(live, reopened)` after the first writes, then after the rest.
async fn default_route() -> [(Documents, Documents); 2] {
    let harness = Harness::new();
    let mut cuts = Vec::new();
    for writes in [BEFORE_CUT, AFTER_CUT] {
        let running = harness.start().await;
        let mut last = None;
        for write in writes { last = Some(running.write(&harness, &write.sql()).await.unwrap()); }
        let live = documents(&running.head(), &running.storage, &harness.memory, &docs()).await;
        running.flush(&harness, last.unwrap()).await;
        running.stop().await;
        let reopened = harness.open().await.unwrap().partition.value().head().unwrap();
        cuts.push((live, documents(&reopened, &harness.storage(), &harness.memory, &docs()).await));
    }
    cuts.try_into().unwrap_or_else(|_| unreachable!())
}


const DATABASE: Uuid = Uuid::from_u128(0x123456789abcdef0123456789abcdef0);

/// The Multi route at both cuts, over a memory head register: `(live, reopened)` as for the default route, where
/// reopening is a fresh reader opened from the cut's root.
async fn multi_route() -> [(Documents, Documents); 2] {
    let store = Arc::new(MemoryStore::default());
    let time = Arc::new(AtomicI64::new(10));
    let clock = Arc::clone(&time);
    let memory = MemoryBudget::new(64 << 20);
    let options = DomainOptions {
        drift_micros: 5,
        limits: rtdb_index::catalog::Limits { unpublished_bytes: 64 << 20, l0_files_per_table: 64 },
        fold_meta_limits: rtdb_index::fold_meta::FoldMetaLimits::default(),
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
        lineage_secrets: Arc::new(rtdb_types::TestLineageSecret),
        erase_backlog: rtdb_db::DEFAULT_ERASE_BACKLOG,
        erase_ledger_bytes: rtdb_db::DEFAULT_ERASE_LEDGER_BYTES,
        erase_audit_pages: rtdb_db::DEFAULT_ERASE_AUDIT_PAGES,
        adapter_receipt_retention: rtdb_db::DEFAULT_ADAPTER_RECEIPT_RETENTION,
        erase_inflight: rtdb_index::erase_inflight::EraseInflight::DEFAULT,
    };
    let storage = DomainStorage::new(
        StorageDomain::new("test").unwrap(), store.clone(), Arc::new(LocalKeyService::default()), UnitKeyrings::in_memory(), options, Arc::new(ByReachability),
    ).unwrap();
    let buffers = storage.buffers();
    let logs = LogCell::new(storage.clone(), store.clone());
    logs.create(DATABASE).await.unwrap();
    let mut writer: MultiDatabase = logs.writer(DATABASE, 1).await.unwrap();

    let mut cuts = Vec::new();
    let mut key = 0_u8;
    for writes in [BEFORE_CUT, AFTER_CUT] {
        for write in writes {
            key += 1;
            time.fetch_add(10, Ordering::SeqCst);
            writer.writes().transact(&write.transact(key)).await.unwrap();
        }
        let live = documents(&writer.head(), &buffers, &memory, &docs()).await;
        writer.flush_writer().flush().await.unwrap().expect("live rows are due");
        let reader = logs.reader(DATABASE).await.unwrap();
        cuts.push((live, documents(&reader.head(), &buffers, &memory, &docs()).await));
    }
    cuts.try_into().unwrap_or_else(|_| unreachable!())
}

#[tokio::test]
async fn the_same_workload_answers_the_same_before_and_after_reopen_and_in_default_and_multi_mode() {
    let default = default_route().await;
    let multi = multi_route().await;
    for (cut, ((default_live, default_reopened), (multi_live, multi_reopened))) in default.iter().zip(&multi).enumerate() {
        let expected = EXPECTED[cut].iter().map(|(id, text)| (iid(*id), Value::Utf8((*text).into()))).collect::<BTreeMap<_, _>>();
        assert_eq!(texts(default_live), expected, "default mode, cut {cut}: the entities by `_id`");
        assert_eq!(texts(multi_live), expected, "Multi, cut {cut}: the entities by `_id`");
        assert_eq!(default_live, default_reopened, "default mode, cut {cut}: a flush and reopen changes no answer");
        assert_eq!(multi_live, multi_reopened, "Multi, cut {cut}: a flush and a fresh reader change no answer");
        assert_eq!(default_live, multi_live, "cut {cut}: both modes give the same answer");
    }
}
