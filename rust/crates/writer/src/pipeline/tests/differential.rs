//! The N = 1 differential (SHARD-v1 §10 "Differential replay"): recorded workloads, run at N = 1 through today's build
//! and through a build from before the SHARD changes, must leave
//!
//! - the same **plaintext** frames, apart from the header's version flag (the header is not part of the plaintext, so
//!   only its kind and recorded time are compared);
//! - the same keyring unit names, modulo the naming scheme: a frame's payload was sealed as
//!   `log-records/{db}/{lsn:016x}` and is now sealed as `log-records/{db}/{stream:08x}/{version:016x}/{ordinal:08x}`,
//!   and at N = 1 the stream and ordinal are 0 and the version is the log position (F3);
//! - byte-identical store units, the root top pages among them, which at N = 1 elide every empty optional field (F6),
//!   and keep their names: home's catalog id is the database's own (`shard_catalog_id(id, HOME) == id`);
//! - every frame on home's stream at its log position: offset 0, ordinal 0 (the header's offset is signed since F2, and
//!   an aligned frame keeps its pre-SHARD bytes).
//!
//! There is no single format version any more: each persisted family carries its own `SchemaId` (Pass B), so a
//! plaintext is compared byte for byte. The fixtures are a frozen golden of N = 1 bytes (SHARD design ruling on Q2,
//! 2026-12-08). Pre-SHARD equality was established by verify-n1b (`5571cbfb42`, 2026-12-07). They are re-captured from
//! main at N = 1 in the final build pass, and after that they change only in an explicit commit that names the format
//! change it absorbs. [`n1_structure`] checks the structural N = 1 law, which needs no golden bytes.
//!
//! A workload is a request stream of `GuardedWrite`s and flushes at fixed clock readings. [`capture`] runs one through
//! today's writer on an in-memory placed cell and records it as JSON; [`compare`] diffs that against the golden
//! fixture the [historical capture tool](https://github.com/bijectionhq/rtdb/blob/16f4027ce5a86b9f2d2409e01b4f72ec603d18d5/dev/differential/shard-n1/capture_n1.rs) records on a checkout of [`BASELINE`].
//! The fixtures live in [`fixture_dir`].

use rtdb_keys::StorageDomain;
use rtdb_observe::recording::IncidentRecorder;
use rtdb_keys::names::LineageId;
use rtdb_unit_store::unit_store::UnitStore;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use logkeeper_contract::Lsn;
use rtdb_history::frame_header::{ContinuingTime, FrameHeader};
use rtdb_tx::transact::{Cell, Effects, Row, RowEffect, GuardedWrite, Window};
use rtdb_value::error::{Anomaly, Code, FaultKind, Kind, Result};
use rtdb_value::id::{EntityId, TableRef};
use rtdb_value::ordered::StructFields;
use rtdb_value::timestamp::Timestamp;
use rtdb_value::value::Value;
use serde_json::{Value as Json, json};
use uuid::Uuid;

const FIXTURE_MALFORMED: Code = Code::new("rtdb.shard-testkit/fixture-malformed", Kind::Fault(FaultKind::Internal));
const FIXTURE_MISSING: Code = Code::new("rtdb.shard-testkit/fixture-missing", Kind::Fault(FaultKind::Internal));
const JSON: Code = Code::new("rtdb.shard-testkit/json", Kind::Fault(FaultKind::Internal));
const UNSTABLE: Code = Code::new("rtdb.shard-testkit/unstable", Kind::Fault(FaultKind::Internal));

/// The last build before the SHARD changes, the parent of `f5fd092042` (SHARD-v1 F1): golden fixtures are captured on a
/// checkout of this commit.
pub const BASELINE: &str = "1a6f6bab45";

/// The two later commits that are not SHARD's but change N = 1 bytes, ported onto [`BASELINE`] before its fixtures are
/// captured using the [historical patch](https://github.com/bijectionhq/rtdb/blob/16f4027ce5a86b9f2d2409e01b4f72ec603d18d5/dev/differential/shard-n1/baseline-ports-490599fcea-9199ae8352.patch), so that the differential
/// isolates SHARD: `490599fcea` opens a created database's log with a `Created` birth record, moving every later
/// position up by one; `9199ae8352` records each batch's keeper-witnessed `commit_ts` after its `admitted_at`.
pub const BASELINE_PORTS: &[&str] = &["490599fcea", "9199ae8352"];

/// The store units whose bytes later non-SHARD commits changed and no port reproduces, by workload and stable unit
/// name: their bytes are not compared, but a unit named here must still exist in the current capture, and a unit not
/// named here is compared byte for byte. Every one is the parked workload's catalog root top page, or the census page
/// a root lists:
///
/// - a root top page's format moved from 13 to 22 through nine non-SHARD commits (cd53bfca0c, 94c99e6c58, 2e560bee13,
///   830a60c6f9, 1d45382bd8, a5fa123c77, 36fb716253, 9b6a5145a2, 08e0c57204), its head gained the persisted census
///   (`census`, `census_registers`, `filtered_birth_census`: cd53bfca0c, 1d45382bd8, 94c99e6c58, 8207bcad8a,
///   9b6a5145a2) and the inherited lineage masks (`applied_lineage_erases`, `applied_lineage_revocations`:
///   36fb716253), and its `next_page` counts the census page;
/// - the census page (`8000000000000016`) is the paged census continuation (830a60c6f9).
///
/// An alignment of each root against the baseline's leaves no other byte different (VERIFY-DEBT, lane verify-n1b).
pub const NON_SHARD_UNIT_DRIFT: &[(&str, &str)] = &[
    ("parked-store-units", "catalog/e3120d5f328d5628d7b5a7a7fae3d7f2074c2d548a6d48d0b1575dccf39ca106/c000000000000006-*"),
    ("parked-store-units", "catalog/e3120d5f328d5628d7b5a7a7fae3d7f2074c2d548a6d48d0b1575dccf39ca106/c00000000000000c-*"),
    ("parked-store-units", "catalog/e3120d5f328d5628d7b5a7a7fae3d7f2074c2d548a6d48d0b1575dccf39ca106/c00000000000000d-*"),
    ("parked-store-units", "catalog/e3120d5f328d5628d7b5a7a7fae3d7f2074c2d548a6d48d0b1575dccf39ca106/8000000000000016"),
];

/// The one database every workload writes.
pub const DATABASE: Uuid = Uuid::from_u128(0x5ea7_0000_0000_4000_8000_0000_0000_0001);

/// The clock reading of the workload's first write; each later write reads 1 ms more.
pub const START_MICROS: i64 = 1_700_000_000_000_000;

/// One step of a workload. The capture tool on the baseline checkout carries an identical copy of these workloads,
/// and the recorded request streams are compared, so a drift between the copies fails the comparison.
#[derive(Clone, Copy, Debug)]
pub enum Write {
    Put(&'static str, i64, &'static str),
    PutMany(&'static str, &'static [i64], &'static str),
    Delete(&'static str, i64),
    Flush,
    /// Parks the database: its writer publishes the parked root, so the store holds data files and catalog pages.
    Park,
}

#[derive(Clone, Copy, Debug)]
pub struct Workload {
    pub name: &'static str,
    pub writes: &'static [Write],
}

/// The recorded workloads.
pub const WORKLOADS: &[Workload] = &[
    Workload {
        name: "puts-deletes-flush",
        writes: &[
            Write::Put("docs", 1, "one"), Write::Put("docs", 2, "two"), Write::Put("docs", 3, "three"),
            Write::Delete("docs", 2), Write::Put("docs", 1, "one again"), Write::Flush,
            Write::Put("docs", 4, "four"), Write::Delete("docs", 3), Write::Flush,
        ],
    },
    Workload {
        name: "many-tables",
        writes: &[
            Write::PutMany("docs", &[1, 2, 3, 4], "first"), Write::PutMany("notes", &[1, 2], "note"), Write::Put("tags", 7, "seven"),
            Write::Flush, Write::PutMany("docs", &[2, 4, 6, 8], "second"), Write::Delete("notes", 1), Write::Put("tags", 7, "again"),
            Write::Flush,
        ],
    },
    Workload {
        name: "unflushed-tail",
        writes: &[
            Write::Put("docs", 10, "ten"), Write::Flush, Write::Put("docs", 11, "eleven"), Write::Delete("docs", 10),
            Write::PutMany("docs", &[12, 13], "tail"),
        ],
    },
    Workload {
        name: "parked-store-units",
        writes: &[
            Write::PutMany("docs", &[1, 2, 3], "first"), Write::Put("notes", 5, "five"), Write::Delete("docs", 2), Write::Flush,
            Write::Put("docs", 1, "again"), Write::Park,
        ],
    },
];

/// The clock reading of a workload's `index`-th step.
pub fn at(index: usize) -> i64 {
    START_MICROS + 1_000 * (index as i64 + 1)
}

/// The request a write sends, `None` for a flush.
pub fn request(write: Write, index: usize) -> Option<GuardedWrite> {
    let row = |id: i64, text: &str| Row {
        id: EntityId::Integer(id), valid: None,
        cells: StructFields::from([("text".into(), Cell::Value(Value::Utf8(text.into())))]),
    };
    let op = match write {
        Write::Put(table, id, text) => RowEffect::Put { table: TableRef::new("public", table), rows: vec![row(id, text)], if_absent: false },
        Write::PutMany(table, ids, text) => RowEffect::Put {
            table: TableRef::new("public", table), rows: ids.iter().map(|&id| row(id, text)).collect(), if_absent: false,
        },
        Write::Delete(table, id) => RowEffect::Delete { table: TableRef::new("public", table), ids: vec![EntityId::Integer(id)], valid: None },
        Write::Flush | Write::Park => return None,
    };
    Some(GuardedWrite {
        adapter: None, request_digest: None, request_memory: None, anchor: rtdb_value::id::Place::Home, key: vec![index as u8 + 1; 16], require: vec![],
        window: Window::default(), guards: vec![], then: op.into(), otherwise: Effects::default(), requires: vec![],
    })
}

pub fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// A frame's kind under the pre-Pass-B names the golden fixtures use: an untimed or genesis frame is `Control`, a
/// committed transaction's `Batch`.
pub fn kind_name(header: &FrameHeader) -> String {
    match header {
        FrameHeader::Genesis { .. } => "Control".into(),
        FrameHeader::Continuing(next) => match next.time {
            ContinuingTime::Untimed => "Control".into(),
            ContinuingTime::Idle(_) => "Idle".into(),
            ContinuingTime::Committed(_) => "Batch".into(),
            ContinuingTime::Pending(_) => "Pending".into(),
            ContinuingTime::Terminal(original) => format!("Terminal:{}", original.0),
        },
    }
}

/// The time a frame's header records, 0 where it records none.
pub fn recorded_micros(header: &FrameHeader) -> i64 {
    match header {
        FrameHeader::Genesis { .. } => 0,
        FrameHeader::Continuing(next) => match next.time {
            ContinuingTime::Committed(time) | ContinuingTime::Pending(time) => time.0,
            ContinuingTime::Untimed | ContinuingTime::Idle(_) | ContinuingTime::Terminal(_) => 0,
        },
    }
}

/// A frame's keyring unit name, in one scheme: `log-records/{db}/{stream}/{version}/{ordinal}` in decimal. The
/// pre-SHARD name `log-records/{db}/{lsn:016x}` maps to stream 0, version `lsn`, ordinal 0; every other name is kept.
pub fn normalize_unit(name: &str) -> String {
    let Some(rest) = name.strip_prefix("log-records/") else { return name.to_owned() };
    let parts: Vec<&str> = rest.split('/').collect();
    match parts.as_slice() {
        [database, position] => match u64::from_str_radix(position, 16) {
            Ok(position) => format!("log-records/{database}/0/{position}/0"),
            Err(_) => name.to_owned(),
        },
        [database, stream, version, ordinal] => {
            match (u32::from_str_radix(stream, 16), u64::from_str_radix(version, 16), u32::from_str_radix(ordinal, 16)) {
                (Ok(stream), Ok(version), Ok(ordinal)) => format!("log-records/{database}/{stream}/{version}/{ordinal}"),
                _ => name.to_owned(),
            }
        }
        _ => name.to_owned(),
    }
}

/// Where the golden fixtures live: `rust/crates/writer/tests/fixtures/shard-n1`, one `<workload>.json` each.
pub fn fixture_dir() -> PathBuf {
    PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/shard-n1"))
}

/// The golden fixture of `workload`.
pub fn load(workload: &str) -> Result<Json> {
    let path = fixture_dir().join(format!("{workload}.json"));
    let text = std::fs::read_to_string(&path)
        .map_err(|error| Anomaly::from_code(FIXTURE_MISSING, format!("{}: {error}", path.display())))?;
    serde_json::from_str(&text).map_err(|error| Anomaly::from_code(FIXTURE_MALFORMED, format!("{}: {error}", path.display())))
}

fn json_error(error: serde_json::Error) -> Anomaly {
    Anomaly::from_code(JSON, error.to_string())
}

const CELL_LIMITS: rtdb_log::CellLimits = rtdb_log::CellLimits::from_quiet_ms(100, 64 << 20, 1 << 20);

struct ClosureWall(Arc<dyn Fn() -> Timestamp + Send + Sync>);

impl rtdb_effects::WallClock for ClosureWall {
    fn now(&self) -> rtdb_effects::WallTime {
        rtdb_effects::WallTime::from_micros((self.0)().0)
    }
}

struct NoneFollowed;

impl rtdb_fold_persisted::catalog::roots::FollowedSuccessors for NoneFollowed {
    fn of(&self, _: &rtdb_fold_persisted::history::DbHead) -> Arc<dyn rtdb_fold_persisted::catalog::Successors> {
        Arc::new(rtdb_fold_persisted::catalog::NoSuccessors)
    }
}

struct NoopCollection;

#[async_trait::async_trait]
impl rtdb_writer::reclaim::DomainReclaim for NoopCollection {
    async fn collect(
        &self, _: &rtdb_writer::DatabaseOpener, _: &rtdb_log::DatabaseLog,
        _: &logkeeper_contract::Versioned<logkeeper_contract::Head>,
    ) -> Result<()> { Ok(()) }
    async fn run_erasures(&self, _: &rtdb_writer::DatabaseOpener, _: &rtdb_log::KeeperTime, _: Uuid) -> Result<()> { Ok(()) }
}

impl rtdb_maintenance::jobs::SuccessorSource for NoopCollection {
    fn followed_successors(
        &self, _: Arc<UnitStore>, _: rtdb_unit_store::unit_store::UnitStore, _: Uuid,
    ) -> Arc<dyn rtdb_fold_persisted::catalog::roots::FollowedSuccessors> {
        Arc::new(NoneFollowed)
    }
    fn successors_through(
        &self, _: Arc<UnitStore>, _: rtdb_unit_store::unit_store::UnitStore, _: Uuid, _: &[Uuid],
    ) -> Arc<dyn rtdb_fold_persisted::catalog::Successors> {
        Arc::new(rtdb_fold_persisted::catalog::NoSuccessors)
    }
}

struct DifferentialCell {
    logs: crate::test_support::cell_logs::CellLogs,
    _lease: Arc<rtdb_keys::memory::ManualLeaseClock>,
}

impl DifferentialCell {
    async fn new(clock: Arc<dyn Fn() -> Timestamp + Send + Sync>) -> Self {
        let memory = rtdb_budget::memory::MemoryBudget::new(64 << 20);
        let settings = rtdb_writer::DatabaseSettings {
            monotonic: rtdb_effects::system::monotonic(),
            wall: Arc::new(ClosureWall(clock)),
            limits: rtdb_fold_persisted::catalog::Limits { unpublished_bytes: 16 << 20, l0_files_per_table: 64 },
            fold_meta_limits: rtdb_fold_persisted::meta::HeadLimits::default(),
            flush_max_age: std::time::Duration::from_secs(60),
            cache_bytes: 1 << 20,
            memory,
            buffer_bytes: 1 << 20,
            lineage_secrets: Arc::new(rtdb_keys::memory::FixedLineageSecret),
            erase_backlog: rtdb_writer::DEFAULT_ERASE_BACKLOG,
            erase_ledger_bytes: rtdb_writer::DEFAULT_ERASE_LEDGER_BYTES,
            adapter_receipt_retention: rtdb_writer::DEFAULT_ADAPTER_RECEIPT_RETENTION,
            legal_erasure_bound: rtdb_writer::DEFAULT_LEGAL_ERASURE_BOUND,
            erase_inflight: rtdb_fold_core::erasure::EraseInflight::DEFAULT,
            hold_lease: rtdb_unit_store::crypt::lineage::hold_fence::HOLD_LEASE,
        };
        let lease = Arc::new(rtdb_keys::memory::ManualLeaseClock::default());
        let keyrings = rtdb_keys::memory::memory_keyrings(lease.clone()).await.expect("a key home in memory opens");
        let (opened, _retirement) = rtdb_blob::memory::MemoryBlobStore::new("test")
            .open_with_retirement(&rtdb_blob::StorageRoot::root())
            .expect("a memory leaf opens at its root");
        let (units, _spaces) = rtdb_unit_store::unit_store::UnitStore::open_provider(
            opened, keyrings, rtdb_unit_store::unit_store::PlaintextTier::Off,
        ).expect("a unit store opens over the leaf");
        let domain = StorageDomain::new("test").unwrap();
        let masking_marks = rtdb_fold_persisted::ledger::erase_ledger::MaskingMarks::new(
            rtdb_log::terminal_register::Registers::in_memory(),
            domain.as_str().to_owned(), Arc::clone(units.keys().clock()),
        );
        let storage = rtdb_writer::DatabaseOpener::new(rtdb_writer::OpenerParts {
            domain: domain.clone(),
            units: units.clone(),
            keys: Arc::new(rtdb_keys::memory::LocalKeyService::default()),
            settings: settings.clone(),
            parent_roots: Arc::new(rtdb_fold_persisted::durable_roots::ParentRoots::cached()),
            incidents: Arc::new(IncidentRecorder::default()),
            reclaim: Arc::new(NoopCollection),
            ports: rtdb_writer::PoolPorts { masking_marks: Some(masking_marks), ..rtdb_writer::PoolPorts::default() },
        });
        let jobs = Arc::new(rtdb_maintenance::jobs::DomainJobs::new(
            domain, units, Arc::clone(storage.page_cache()), Arc::clone(&settings.lineage_secrets), Arc::new(NoopCollection),
            Default::default(), Arc::clone(&settings.memory), settings.erase_ledger_bytes,
            Arc::clone(&settings.monotonic), Arc::clone(&settings.wall),
        ));
        let store = Arc::clone(storage.store());
        let logs = crate::test_support::cell_logs::CellLogs::new(storage, jobs, store).with_limits(CELL_LIMITS);
        logs.set_keeper_interval(0, 1);
        Self { logs, _lease: lease }
    }

    fn logs(&self) -> &crate::test_support::cell_logs::CellLogs {
        &self.logs
    }

    fn storage(&self) -> &rtdb_writer::DatabaseOpener {
        self.logs.storage()
    }

    async fn create(&self, db_id: Uuid) {
        self.logs.create(db_id).await.unwrap();
    }

    async fn writer(&self, db_id: Uuid, node: u8) -> rtdb_writer::WriterHandle {
        rtdb_writer::WriterHandle::new(self.logs.writer(db_id, node).await.unwrap())
    }
}

/// Captures writer epoch, per-group positions and bounds, and the exact application bytes.
/// Keeper signatures and the segment or nonce from a particular run are verified by the log.
fn fixture_plaintext(bytes: &[u8]) -> Result<String> {
    let entry = rtdb_log::segment_log::unframe_payload(bytes)?;
    let mut stable = entry.epoch.0.to_be_bytes().to_vec();
    stable.extend((entry.witnessed.len() as u32).to_be_bytes());
    for folded in &entry.witnessed {
        let interval = folded.interval();
        stable.extend(folded.through.0.to_be_bytes());
        stable.extend(interval.lo.to_be_bytes());
        stable.extend(interval.hi.to_be_bytes());
    }
    stable.extend(entry.record);
    Ok(hex(&stable))
}

/// Runs `workload` at N = 1 through today's writer on a fresh [`DifferentialCell`], its clock and its keepers'
/// pinned to the workload's readings, and answers the cell and the request stream it ran.
async fn run(workload: &Workload) -> Result<(DifferentialCell, Vec<Json>)> {
    let time = Arc::new(AtomicI64::new(START_MICROS));
    let clock = Arc::clone(&time);
    let cell = DifferentialCell::new(Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))).await;
    // The keepers' clock drives each append's witness and so the batch times: pin it, as the writer's, to the workload's.
    let keepers = |micros: i64| cell.logs().set_time(micros);
    keepers(START_MICROS);
    cell.create(DATABASE).await;
    let pipeline = cell.writer(DATABASE, 1).await;
    let mut requests = Vec::new();
    for (index, write) in workload.writes.iter().enumerate() {
        time.store(at(index), Ordering::SeqCst);
        keepers(at(index));
        match (request(*write, index), write) {
            (Some(request), _) => {
                requests.push(json!(hex(&rtdb_tx::transact::peer::encode(&request)?)));
                pipeline.transact(request).await?;
            }
            (None, Write::Park) => {
                requests.push(json!("park"));
                pipeline.park().await?;
            }
            (None, _) => {
                requests.push(json!("flush"));
                pipeline.flush().await?;
            }
        }
    }
    drop(pipeline);
    Ok((cell, requests))
}

/// Runs `workload` at N = 1 through today's writer and records its request stream, every committed frame's kind,
/// recorded time, plaintext and keyring unit name, and every store unit's name and plaintext.
pub async fn capture(workload: &Workload) -> Result<Json> {
    use rtdb_history::frame_header::{ContinuingTime, FrameHeader};
    use rtdb_unit_store::record_payload::{RecordKeys, record_object};

    let (cell, requests) = run(workload).await?;
    let logs = cell.logs();
    let committed = logs.committed(DATABASE).await?;
    let keys = RecordKeys::new(Arc::clone(cell.storage().units().keys()), LineageId(DATABASE.into_bytes()), DATABASE);
    let mut frames = Vec::new();
    for position in 1..=committed.0 {
        let lsn = Lsn(position);
        let Some(record) = logs.record(DATABASE, lsn).await? else { continue };
        let stored = rtdb_log::segment_log::commitment::StoredFrame::decode(&record.bytes)?;
        let header = &stored.opening.header;
        let mut golden = stored.opening.record_leaf.to_vec();
        golden.extend([9, u8::from(header.birth().is_none())]);
        golden.extend(header.segment().0.to_be_bytes());
        golden.extend(header.digest());
        match header {
            FrameHeader::Genesis { birth, .. } => {
                golden.push(0);
                golden.extend(birth.canonical_bytes());
            }
            FrameHeader::Continuing(next) => match next.time {
                ContinuingTime::Untimed => golden.push(0),
                ContinuingTime::Committed(time) => {
                    golden.push(1);
                    golden.extend(time.0.to_be_bytes());
                }
                _ => panic!("{}: unexpected timed frame at {position}", workload.name),
            },
        }
        let mut envelope = b"RTDB-RECORD\x02".to_vec();
        envelope.extend((golden.len() as u32).to_be_bytes());
        envelope.extend(golden);
        assert_eq!(&record.bytes[..record.bytes.len() - stored.ciphertext.len()], envelope.as_slice(),
            "{}: N = 1 opening at {position}", workload.name);
        let coordinates = header.coordinates();
        let address = coordinates.address(lsn)?;
        let opened = keys.open(address, header, &record.plain_commit, stored.ciphertext).await?;
        frames.push(json!({
            "lsn": position,
            "kind": kind_name(header),
            "recorded_micros": recorded_micros(header),
            "plaintext": opened.map(|payload| fixture_plaintext(payload.plaintext())).transpose()?,
            "unit": record_object(DATABASE, address)?.as_str(),
            "stream": coordinates.stream.ordinal(),
            "offset": coordinates.offset,
            "ordinal": coordinates.ordinal,
        }));
    }

    let units_store = cell.storage().units();
    let mut units = BTreeMap::new();
    for object in units_store.list(None).await? {
        if !rtdb_unit_store::unit_name::is_unit(&object.key) { continue; }
        let plaintext = units_store.read_object(&object.key, rtdb_store::ObjectRead::Whole).await?;
        units.insert(object.key.as_str().to_owned(), hex(&plaintext));
    }
    let units: Vec<Json> = units.into_iter().map(|(name, plaintext)| json!({ "name": name, "plaintext": plaintext })).collect();

    Ok(json!({
        "baseline": BASELINE,
        "ports": BASELINE_PORTS,
        "workload": workload.name,
        "database": DATABASE.to_string(),
        "requests": requests,
        "frames": frames,
        "units": units,
    }))
}

/// How many times a stable capture runs a workload: a byte that differs between any two runs is drawn at random, and
/// one that is random but agrees in all four by chance is a 1 in 2^24 event.
pub const RUNS: usize = 4;

/// A unit name with its random parts replaced by `*`: the producer id a flush cut draws for its data files
/// (`~objects/{id}/{n}`, `FreshNames` in `writer/src/flush_cut.rs`) and the salted digest a catalog page is named by
/// (`catalog/{db}/{n}-{digest}`, `PageWrites::SaltedDigest` in `fold-persisted/src/cow_tree.rs`).
pub fn stable_name(name: &str) -> String {
    let random = |part: &str, length: usize| part.len() == length && part.bytes().all(|byte| byte.is_ascii_hexdigit());
    let mut parts: Vec<String> = name.split('/').map(str::to_owned).collect();
    match parts.first().map(String::as_str) {
        Some("~objects") if parts.len() == 3 && random(&parts[1], 32) => parts[1] = "*".into(),
        Some("catalog") if parts.len() == 3 => {
            if let Some((page, digest)) = parts[2].split_once('-')
                && random(digest, 64)
            {
                parts[2] = format!("{page}-*");
            }
        }
        _ => {}
    }
    parts.join("/")
}

/// One plaintext of `runs`, with every byte that differs between them written `xx`; refuses runs that disagree on
/// whether there is a plaintext or on its length.
fn masked(runs: &[Option<&str>]) -> std::result::Result<Json, String> {
    let Some(first) = runs[0] else {
        return if runs.iter().all(Option::is_none) { Ok(Json::Null) } else { Err("a plaintext opens in one run only".into()) };
    };
    let texts: Vec<&str> = runs.iter().map(|run| run.ok_or("a plaintext opens in one run only")).collect::<std::result::Result<_, _>>()?;
    if texts.iter().any(|text| text.len() != first.len() || text.len() % 2 != 0) {
        return Err("a plaintext's length differs between runs".into());
    }
    let mut out = String::with_capacity(first.len());
    for at in (0..first.len()).step_by(2) {
        let byte = &first[at..at + 2];
        out.push_str(if texts.iter().all(|text| &text[at..at + 2] == byte) { byte } else { "xx" });
    }
    Ok(Json::String(out))
}

/// One capture of `runs` of one workload by one build, with what the runs drew at random masked: unit names through
/// [`stable_name`], and every frame or unit plaintext byte that differs between runs written `xx`. Every other field
/// must agree between the runs. Kept identical to the copy in the capture tool.
pub fn stabilise(runs: &[Json]) -> std::result::Result<Json, String> {
    let first = runs.first().ok_or("no run")?;
    for run in runs {
        for name in ["baseline", "ports", "workload", "database", "requests"] {
            if run.get(name) != first.get(name) {
                return Err(format!("{name} differs between runs"));
            }
        }
    }
    let frames: Vec<&Vec<Json>> = runs.iter().map(|run| run["frames"].as_array().ok_or("a run has no frames"))
        .collect::<std::result::Result<_, _>>()?;
    if frames.iter().any(|run| run.len() != frames[0].len()) {
        return Err("the frame count differs between runs".into());
    }
    let mut stable_frames = Vec::with_capacity(frames[0].len());
    for (at, frame) in frames[0].iter().enumerate() {
        let mut stable = frame.clone();
        let object = stable.as_object_mut().ok_or("a frame is not an object")?;
        for run in &frames[1..] {
            let other = run[at].as_object().ok_or("a frame is not an object")?;
            if object.keys().ne(other.keys()) || object.iter().any(|(key, value)| key != "plaintext" && other.get(key) != Some(value)) {
                return Err(format!("frame {at} differs between runs beyond its plaintext"));
            }
        }
        let plaintexts: Vec<Option<&str>> = frames.iter().map(|run| run[at]["plaintext"].as_str()).collect();
        object.insert("plaintext".into(), masked(&plaintexts).map_err(|error| format!("frame {at}: {error}"))?);
        stable_frames.push(stable);
    }
    let mut units: Vec<BTreeMap<String, String>> = Vec::with_capacity(runs.len());
    for run in runs {
        let mut named = BTreeMap::new();
        for unit in run["units"].as_array().ok_or("a run has no units")? {
            let (Some(name), Some(plaintext)) = (unit["name"].as_str(), unit["plaintext"].as_str()) else {
                return Err("a unit has no name or plaintext".into());
            };
            if named.insert(stable_name(name), plaintext.to_owned()).is_some() {
                return Err(format!("two units are named {} once their random parts are masked", stable_name(name)));
            }
        }
        units.push(named);
    }
    if units.iter().any(|run| run.keys().ne(units[0].keys())) {
        return Err("the unit names differ between runs".into());
    }
    let mut stable_units = Vec::with_capacity(units[0].len());
    for name in units[0].keys() {
        let plaintexts: Vec<Option<&str>> = units.iter().map(|run| run.get(name).map(String::as_str)).collect();
        stable_units.push(json!({ "name": name, "plaintext": masked(&plaintexts).map_err(|error| format!("unit {name}: {error}"))? }));
    }
    let mut stable = first.clone();
    stable["frames"] = Json::Array(stable_frames);
    stable["units"] = Json::Array(stable_units);
    Ok(stable)
}

/// [`capture`] run [`RUNS`] times and [`stabilise`]d.
pub async fn capture_stable(workload: &Workload) -> Result<Json> {
    let mut runs = Vec::with_capacity(RUNS);
    for _ in 0..RUNS {
        runs.push(capture(workload).await?);
    }
    stabilise(&runs).map_err(|error| Anomaly::from_code(UNSTABLE, format!("{}: {error}", workload.name)))
}

fn field<'a>(value: &'a Json, name: &str) -> &'a Json {
    value.get(name).unwrap_or(&Json::Null)
}

fn entries(value: &Json, name: &str) -> Vec<Json> {
    field(value, name).as_array().cloned().unwrap_or_default()
}

/// The differences between a golden capture and a current one, empty when they agree.
pub fn compare(golden: &Json, current: &Json) -> Vec<String> {
    let mut differences = Vec::new();
    // A masked byte (`xx`) agrees only with a masked byte, so plaintexts agree only as equal strings.
    let plaintexts_agree = |golden: &Json, current: &Json| golden == current;
    if field(golden, "baseline") != &json!(BASELINE) {
        differences.push(format!("the golden fixture was captured on {}, not on {BASELINE}", field(golden, "baseline")));
    }
    if field(golden, "ports") != &json!(BASELINE_PORTS) {
        differences.push(format!("the golden fixture's baseline carries the ports {}, not {BASELINE_PORTS:?}", field(golden, "ports")));
    }
    if field(golden, "requests") != field(current, "requests") {
        differences.push("the recorded request streams differ: the capture tool's workloads drifted from these".into());
    }

    let (golden_frames, current_frames) = (entries(golden, "frames"), entries(current, "frames"));
    if golden_frames.len() != current_frames.len() {
        differences.push(format!("{} frames before, {} now", golden_frames.len(), current_frames.len()));
    }
    for (before, now) in golden_frames.iter().zip(&current_frames) {
        let lsn = field(before, "lsn");
        for name in ["lsn", "kind", "recorded_micros"] {
            if field(before, name) != field(now, name) {
                differences.push(format!("frame at {lsn}: {name} was {}, is {}", field(before, name), field(now, name)));
            }
        }
        if !plaintexts_agree(field(before, "plaintext"), field(now, "plaintext")) {
            differences.push(format!("frame at {lsn}: plaintext was {}, is {}", field(before, "plaintext"), field(now, "plaintext")));
        }
        let unit = |frame: &Json| field(frame, "unit").as_str().map(normalize_unit);
        if unit(before) != unit(now) {
            differences.push(format!("frame at {lsn}: keyring unit {:?} does not name {:?} under the new scheme", unit(now), unit(before)));
        }
    }

    // At N = 1 every frame of today's build is home's, at its log position (F2, F3).
    for frame in &current_frames {
        let aligned = [("stream", json!(0)), ("offset", json!(0)), ("ordinal", json!(0))];
        if let Some((name, _)) = aligned.iter().find(|(name, value)| field(frame, name) != value) {
            differences.push(format!("frame at {}: {name} is {} at N = 1", field(frame, "lsn"), field(frame, name)));
        }
    }

    let units = |capture: &Json| -> BTreeMap<String, Json> {
        entries(capture, "units").iter()
            .filter_map(|unit| Some((normalize_unit(field(unit, "name").as_str()?), field(unit, "plaintext").clone())))
            .collect()
    };
    let (golden_units, current_units) = (units(golden), units(current));
    let drifted = |name: &str| NON_SHARD_UNIT_DRIFT.iter()
        .any(|(workload, unit)| field(golden, "workload").as_str() == Some(*workload) && *unit == name);
    for (name, plaintext) in &golden_units {
        match current_units.get(name) {
            None => differences.push(format!("unit {name} is gone")),
            Some(_) if drifted(name) => {}
            Some(current) if !plaintexts_agree(plaintext, current) => differences.push(format!("unit {name} has other bytes")),
            Some(_) => {}
        }
    }
    for name in current_units.keys().filter(|name| !golden_units.contains_key(*name) && !drifted(name)) {
        differences.push(format!("unit {name} is new"));
    }
    for (workload, unit) in NON_SHARD_UNIT_DRIFT {
        if field(golden, "workload").as_str() == Some(*workload) && !current_units.contains_key(*unit) {
            differences.push(format!("unit {unit}, a known non-SHARD drift, is gone"));
        }
    }
    differences
}

/// The structural N = 1 law (SHARD-v1 §10; the SHARD design ruling on Q2, 2026-12-08): `n_shards = 1` is the degenerate
/// case of the same machinery, so a database of one shard writes nothing of the multi-shard protocol. Runs `workload` at
/// N = 1 and answers every way its log or its roots break that, empty when none does:
///
/// - every frame is home's at its own log position: no stream tag (so no shard epoch), version offset 0, ordinal 0;
/// - no frame is a marker on another shard's stream;
/// - no record is an `Xact`, a `Copy`, a `Place`, `Prepare`, `Stream`, `Mark` or `Adopted` (SHARD-v2 §9: no Mark, lease, `Xact`,
///   hold, `Place`, extra database or epoch record at N = 1);
/// - no root a `RootPublish` names lists shard roots (`shards`);
/// - no such root is in the masked page format, holds a merge pending or composed, or reads any file masked (SHARD-v2 R60
///   P1 §8, BYTES: a never-placed database never composes or masks);
/// - every `Beacon` is one of three shapes. Anything else is named as a failure:
///   - a genesis frame (`OpenedBody::Created`, `EmptyLoss`, `Forked`);
///   - a sectioned entry (`OpenedBody::Sections`);
///   - a bare untimed control `Beacon` on home's stream.
///
/// The code that writes each kind of `Beacon` at N = 1 (`rust/crates/writer/src/pipeline`):
/// - genesis: `writer.rs` `append_genesis` (`reserve_control(.., Record::Beacon)`);
/// - sections: `writer.rs` `append_sections`, `append_section_group` and `append_restore`; `plan` for a transaction's
///   `TxBatch` entry; `restore.rs` for the `Restored` entry;
/// - bare control beacons:
///   - `park.rs` `park_cold`, when the writer is idle at the root it opened from;
///   - `flush.rs` `seal_tip`, when the writer has appended nothing to its own segment yet;
///   - `writer.rs` `append_control` / `append_group`, the paths those two use.
///
/// There are no idle markers (SHARD-v2 §3): home's `Mark` is the only completeness record, and at N = 1 no Home runs,
/// so no frame carries one; this check asserts no `SchemaAdmitted` for the placement family either, which a database
/// admits only at its first shard.
///
/// Unlike [`compare`], it needs no golden bytes, so it holds across format changes.
pub async fn n1_structure(workload: &Workload) -> Result<Vec<String>> {
    use rtdb_fold_persisted::history::{AnchorAttempts, CarriesFolded, PlacementSnapshot, PlacementTrailSnapshot, SlicedDefinitions};
    use rtdb_format::log_record::shard::ShardRecord;
    use rtdb_history::frame_header::{FrameCoordinates, FrameStream};
    use rtdb_tx::log_entry::OpenedBody;
    use rtdb_unit_store::record_payload::RecordKeys;
    use rtdb_value::schema::Schema;

    const PLACED_ONLY: &[&str] = &[
        ShardRecord::NAME, PlacementSnapshot::NAME, PlacementTrailSnapshot::NAME, CarriesFolded::NAME, "rtdb.fold.VersionedCarries",
        AnchorAttempts::NAME, SlicedDefinitions::NAME, "rtdb.fold.SlicedDefinitionsSnapshot",
    ];

    let (cell, _) = run(workload).await?;
    let logs = cell.logs();
    let committed = logs.committed(DATABASE).await?;
    let keys = RecordKeys::new(Arc::clone(cell.storage().units().keys()), LineageId(DATABASE.into_bytes()), DATABASE);
    let storage = cell.storage();
    let lineage_keys = storage.lineage_keys(DATABASE).await?;
    let mut broken = Vec::new();
    for position in 1..=committed.0 {
        let lsn = Lsn(position);
        let Some(record) = logs.record(DATABASE, lsn).await? else { continue };
        let stored = rtdb_log::segment_log::commitment::StoredFrame::decode(&record.bytes)?;
        let header = &stored.opening.header;
        let coordinates = header.coordinates();
        if coordinates.stream != FrameStream::Home {
            broken.push(format!("frame at {position}: a marker or frame of stream {} at N = 1", coordinates.stream.ordinal()));
        }
        if coordinates != FrameCoordinates::default() {
            broken.push(format!("frame at {position}: coordinates {coordinates:?} at N = 1, not home's at its log position"));
        }
        // R79 CR8: a database never placed writes today's header bytes: no `PLACED` bit and no `HEADER_CONTROL` commitment.
        if header.placed() {
            broken.push(format!("frame at {position}: a PLACED header at N = 1"));
        }
        if header.control().is_some() {
            broken.push(format!("frame at {position}: a HEADER_CONTROL commitment at N = 1"));
        }
        let Some(payload) = keys.open(coordinates.address(lsn)?, header, &record.plain_commit, stored.ciphertext).await? else { continue };
        let (_, body) = rtdb_tx::log_entry::payload_body(payload.plaintext(), header, lsn)?;
        match body {
            OpenedBody::Shard(shard) => {
                let kind = shard.name();
                broken.push(format!("frame at {position}: a {kind} record at N = 1"));
            }
            OpenedBody::Sections(sections) => {
                for family in PLACED_ONLY {
                    if sections.section(family).is_some() {
                        broken.push(format!("frame at {position}: a placed-only {family} section at N = 1"));
                    }
                }
                if let Some(admission) = sections.decode_section::<rtdb_history::admission::SchemaAdmitted>()? {
                    for (family, _) in admission.schemas().filter(|(family, _)| PLACED_ONLY.contains(family)) {
                        broken.push(format!("frame at {position}: a SchemaAdmitted for the placed-only family {family} at N = 1"));
                    }
                }
                if let Some(rtdb_fold_persisted::sections::RootPublish(publish)) = sections.decode_section()? {
                    let root = rtdb_fold_persisted::catalog::roots::root(DATABASE, &publish);
                    let head = rtdb_fold_persisted::head::HeadState::install(
                        root, storage.store(), Arc::clone(storage.page_cache()),
                        rtdb_fold_persisted::live::LiveIndex::new(None, rtdb_format::trie::TrieConfig::default()), lineage_keys.clone(),
                    ).await?;
                    if !head.catalog().shard_roots().is_empty() {
                        broken.push(format!("frame at {position}: its root lists {} shard roots at N = 1", head.catalog().shard_roots().len()));
                    }
                    // BYTES (SHARD-v2 R60 P1 §8): a never-placed database never composes or masks, so its top page keeps
                    // the unmasked format, no merge pends or is composed, and every file is read whole.
                    let catalog = head.catalog();
                    if catalog.writes_masked_format()? || !catalog.pending_merges().is_empty() || !catalog.composed_merges().is_empty() {
                        broken.push(format!("frame at {position}: its root is in the masked format or holds a merge at N = 1"));
                    }
                    for table in catalog.tables().cloned().collect::<Vec<_>>() {
                        if catalog.masked_files(&table) != 0 || catalog.tries(&table).await?.files().iter().any(|file| file.serving_cells.is_some()) {
                            broken.push(format!("frame at {position}: its root reads a file of {table} masked at N = 1"));
                        }
                    }
                }
            }
            // Genesis frames carry the Beacon as their record (SHARD-v1 §11; `rtdb_tx::log_entry::decode_body`).
            OpenedBody::Created(sections) | OpenedBody::EmptyLoss(_, sections) | OpenedBody::Forked { sections, .. } => {
                assert!(sections.section(<rtdb_fold_persisted::history::edep_cover::EdepCoverSection as rtdb_value::schema::Schema>::NAME).is_none());
            }

        }
    }
    Ok(broken)
}

mod tests;
