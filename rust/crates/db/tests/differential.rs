#[path = "../../replication/tests/support/mod.rs"]
mod support;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use journal_contract::{MemoryJournal, Principal};
use rtdb_crypt::{LocalKeyService, StorageDomain};
use rtdb_db::{DomainOptions, DomainStorage, MultiDatabase, SignedTime, StampSource};
use rtdb_storage::MemoryStore;
use rtdb_stream_journal::{
    CellId, CellLimits, ClaimKind, Durability, Epoch, Keepers, LogHandle, LogSpec, NodeId, PoolId, Scope, StreamConfig,
};
use rtdb_tx::transact::{Cell, Op, Row, Transact, Window};
use rtdb_types::{Anomaly, AnomalyCategory, EntityId, Iid, MemoryBudget, Result, StructFields, Timestamp, Value};
use support::{Harness, docs, documents};
use uuid::Uuid;

/// One write of the workload, applied the same way by both routes.
enum Write { Put(i64, &'static str), Delete(i64) }

const BEFORE_CUT: &[Write] = &[Write::Put(1, "one"), Write::Put(2, "two"), Write::Put(3, "three")];
const AFTER_CUT: &[Write] = &[Write::Put(2, "two again"), Write::Delete(3), Write::Put(4, "four")];

type Documents = BTreeMap<Iid, StructFields<Value>>;

/// The IID both routes key an integer `_id` by: SQL's `_id` and Multi's `EntityId` each derive it through this.
fn iid(id: i64) -> Iid { EntityId::Integer(id).iid() }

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

#[derive(Default)]
struct NoStamps;
#[async_trait::async_trait]
impl StampSource for NoStamps {
    async fn stamp(&self, _challenge: [u8; 32]) -> Result<SignedTime> {
        Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.clock/unavailable", "No signed time"))
    }
}

fn scope() -> Scope { Scope { cell: CellId::new("cell").unwrap(), pool: PoolId::new("pool").unwrap() } }

const LIMITS: CellLimits = CellLimits { q_cell_ms: 100, quota_bytes: 64 << 20, max_record_bytes: 1 << 20, max_batch_bytes: 4 << 20 };
const DATABASE: Uuid = Uuid::from_u128(0x123456789abcdef0123456789abcdef0);

/// The Multi route at both cuts, over a reference journal: `(live, reopened)` as for the default route, where
/// reopening is a fresh reader opened from the cut's root.
async fn multi_route() -> [(Documents, Documents); 2] {
    let store = Arc::new(MemoryStore::default());
    let time = Arc::new(AtomicI64::new(10));
    let clock = Arc::clone(&time);
    let memory = MemoryBudget::new(64 << 20);
    let options = DomainOptions {
        drift_micros: 5,
        limits: rtdb_index::catalog::Limits { unannounced_bytes: 64 << 20, l0_files_per_table: 64 },
        fold_meta_limits: rtdb_index::fold_meta::FoldMetaLimits::default(),
        flush_max_age: Duration::ZERO,
        cache_bytes: 1 << 20,
        memory: Arc::clone(&memory),
        buffer_bytes: 1 << 20,
        clock: Arc::new(move || Timestamp(clock.load(Ordering::SeqCst))),
        disposal_pace: Duration::from_secs(60),
        notice_cadence: Duration::from_secs(60),
        retired_generation_grace: Duration::from_secs(60),
        artefact_kinds: Vec::new(),
        stamps: Arc::new(NoStamps),
        erasure_observer: None,
        read_cache: None,
        plaintext_cache: None,
    };
    let storage = DomainStorage::new(StorageDomain::new("test").unwrap(), store.clone(), Arc::new(LocalKeyService::default()), options).unwrap();
    let buffers = storage.buffers();
    let journal = MemoryJournal::new();
    let keepers = Keepers::over(Arc::new(journal.handle(Principal::node([1; 32], NodeId(1), scope()))),
        rtdb_stream_journal::JournalId(1), NodeId(1), scope(), LIMITS);
    let genesis = keepers.genesis(LogSpec {
        nonce: DATABASE.as_u128(), writer_scope: scope(), reader_scope: scope(), quiet_ms: None,
        config: StreamConfig::default(), durability: Durability::default(), fork: None,
    }).unwrap();
    let log: LogHandle = keepers.create(genesis).await.unwrap();
    log.claim(Epoch(1), ClaimKind::Writer).await.unwrap();
    let mut writer: MultiDatabase = storage.claimed_residence(DATABASE, log.clone(), Epoch(1), rtdb_identity::NodeKey::generate().unwrap().signer()).await.unwrap();
    writer.open_from_root().await.unwrap();

    let mut cuts = Vec::new();
    let mut key = 0_u8;
    for writes in [BEFORE_CUT, AFTER_CUT] {
        for write in writes {
            key += 1;
            time.fetch_add(10, Ordering::SeqCst);
            writer.transact(&write.transact(key)).await.unwrap();
        }
        let live = documents(&writer.head(), &buffers, &memory, &docs()).await;
        writer.flush().await.unwrap().expect("live rows are due");
        let mut reader = storage.scratch(DATABASE, Some(log.clone())).await.unwrap();
        reader.open_from_root().await.unwrap();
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
