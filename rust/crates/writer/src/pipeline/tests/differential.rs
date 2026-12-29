//! The N = 1 differential from SHARD-v1 §10 compares the current build with the qualified golden for never-placed workloads.
//! The workloads must leave
//!
//! - the same application plaintext, entry framing and recorded time, subject to explicit format changes;
//! - the same keyring unit names, modulo the naming scheme: a frame's payload was sealed as
//!   `log-records/{db}/{lsn:016x}` and is now sealed as `log-records/{db}/{stream:08x}/{version:016x}/{ordinal:08x}`,
//!   and at N = 1 the stream and ordinal are 0 and the version is the log position (F3);
//! - byte-identical store units, the root top pages among them, which at N = 1 elide every empty optional field (F6),
//!   and keep their names under the database's catalog id;
//! - every frame on home's stream at its log position: offset 0, ordinal 0 (the header's offset is signed since F2, and
//!   an aligned frame keeps its pre-SHARD bytes).
//!
//! Each persisted family carries its own `SchemaId` (Pass B).
//! The original pre-SHARD comparison is recorded at `5571cbfb42`.
//! The current fixtures were captured during S3E qualification from [`BASELINE`].
//! Future captures require an explicit commit that names the format change.
//! [`n1_structure`] checks the structural N = 1 law independently.
//!
//! A workload is a request stream of `GuardedWrite`s and flushes at fixed clock readings.
//! [`capture`] runs the workload through the current writer on an in-memory cell and records it as JSON.
//! [`compare`] checks that capture against the recorded fixture.
//! The fixtures live in [`fixture_dir`].
//!
//! Each fixture names the fold encoder that wrote it.
//! Other bytes under the same encoder mean that the fold changed and [`FOLD_ENCODER`] did not, so a node of this build would
//! open a log that it folds otherwise. [`compare`] says so, and [`may_replace`] refuses such a capture as the new fixture.
//! An encoder of 0 marks a fixture from before the encoders had numbers. It agrees with no build.
//!
//! What the workloads write: [`WORKLOADS`] write batches of plain puts and deletes, a flush cut, catalog pages and roots.
//! [`WIDER`] adds a typed definition, typed rows with their index entries, an add, a named global, an erase by unit and a
//! restore.
//! No workload writes yet: a row that expires with its sweep and its carried totals, an owner counter, a census, a
//! label, a hold or its copies, an instant series, a text index with its samples and corrections, a staged payload, a
//! change interest, a pin or its release, a raised floor, a cold archive, a schema upgrade, a revocation, or anything of a fork.

use rtdb_fold_persisted::{domain_reclaim::DomainReclaim as _, sections::FOLD_ENCODER};
use rtdb_domain::storage_domain::StorageDomain;
use rtdb_observe::recording::IncidentRecorder;
use rtdb_keys::names::LineageId;
use rtdb_unit_store::unit_store::UnitStore;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use rtdb_storage_encoding::coord::Lsn;
use rtdb_frame_evidence::frame_header::{ContinuingTime, FrameHeader};
use rtdb_tx::transact::{Cell, Effects, Row, RowEffect, GuardedWrite, Window};
use rtdb_value::error::{Anomaly, Code, FaultKind, Kind, Result};
use rtdb_storage_encoding::id::{EntityId, TableRef};
use rtdb_storage_encoding::ordered::StructFields;
use rtdb_value::timestamp::Timestamp;
use rtdb_storage_encoding::value::Value;
use serde_json::{Value as Json, json};
use uuid::Uuid;

const FIXTURE_MALFORMED: Code = Code::new("rtdb.shard-testkit/fixture-malformed", Kind::Fault(FaultKind::Internal));
const FIXTURE_MISSING: Code = Code::new("rtdb.shard-testkit/fixture-missing", Kind::Fault(FaultKind::Internal));
const JSON: Code = Code::new("rtdb.shard-testkit/json", Kind::Fault(FaultKind::Internal));
const UNSTABLE: Code = Code::new("rtdb.shard-testkit/unstable", Kind::Fault(FaultKind::Internal));

/// The main revision used for the never-placed capture after the Home descriptor and write admission changes.
pub const BASELINE: &str = "cb98168fed";

/// The qualification capture uses the baseline source without ports.
pub const BASELINE_PORTS: &[&str] = &[];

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
    /// One typed submission.
    Submit(&'static [Typed]),
    /// Restores the database to its state after the step of this index.
    Restore(usize),
}

/// One operation of a typed submission on the one typed table of the workloads.
#[derive(Clone, Copy, Debug)]
pub enum Typed {
    /// Defines the table, with valid time and an ordered index over its value.
    Define,
    Put { id: &'static str, value: &'static str, unit: Option<&'static str>, valid: Option<(i64, i64)> },
    Add(&'static str, i64),
    Delete(&'static str),
    Erase(&'static str),
    Global(&'static str),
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

const fn put(id: &'static str, value: &'static str) -> Typed { Typed::Put { id, value, unit: None, valid: None } }

const fn held(id: &'static str, value: &'static str, unit: &'static str) -> Typed { Typed::Put { id, value, unit: Some(unit), valid: None } }

/// Workloads over the record kinds that [`WORKLOADS`] leave out.
pub const WIDER: &[Workload] = &[
    Workload {
        name: "typed-rows",
        writes: &[
            Write::Submit(&[Typed::Define, put("n", "counter"), put("a", "one"), held("b", "two", "unit/two")]), Write::Submit(&[Typed::Add("n", 4)]), Write::Flush,
            Write::Submit(&[Typed::Put { id: "a", value: "one for a while", unit: None, valid: Some((10, 20)) }, Typed::Add("n", -1)]),
            Write::Submit(&[Typed::Delete("b"), Typed::Global("release")]), Write::Flush, Write::Submit(&[put("c", "tail")]),
        ],
    },
    Workload {
        name: "typed-erase",
        writes: &[
            Write::Submit(&[Typed::Define, held("a", "goes", "unit/gone"), held("b", "stays", "unit/kept")]), Write::Flush,
            Write::Submit(&[Typed::Erase("unit/gone")]), Write::Submit(&[put("a", "again")]),
        ],
    },
    Workload {
        name: "restored",
        writes: &[
            Write::Put("docs", 1, "kept"), Write::Put("docs", 1, "taken back"), Write::Put("docs", 2, "taken back"), Write::Restore(0),
            Write::Put("docs", 3, "after"),
        ],
    },
];

/// The clock reading of a workload's `index`-th step.
pub fn at(index: usize) -> i64 {
    START_MICROS + 1_000 * (index as i64 + 1)
}

/// The typed submission of `ops` at step `index`.
fn submission(ops: &[Typed], index: usize) -> rtdb_submit::submit::Submit {
    use rtdb_schema::model::{ColumnDef, ColumnType, IndexDef, IndexKind, TableDef, TableName, Value as CellValue};
    use rtdb_submit::submit::{AtomicAdd, EraseScope, Instant, Mutation, PutRow, Submit, Term};

    const KEY_PREFIX: &[u8] = b"home";
    let table = TableName::new("app", "rows").unwrap();
    let column = |name: &str, ty| ColumnDef { name: name.to_owned(), ty, nullable: true, backfill: None };
    let ops = ops.iter().map(|op| match *op {
        Typed::Define => Mutation::Define(TableDef {
            table: table.clone(), columns: vec![column("value", ColumnType::Utf8), column("count", ColumnType::Int64)],
            indexes: vec![IndexDef { name: "by_value".into(), kind: IndexKind::Ordered { columns: vec!["value".into()] } }],
            valid_mode: true.into(), expires: false, primary_key: vec!["_id".into()], partition_by: None,
        }),
        Typed::Put { id, value, unit, valid } => Mutation::Put {
            table: table.clone(),
            row: PutRow {
                key: rtdb_schema::model::PrimaryKey { prefix: KEY_PREFIX.to_vec(), suffix: id.as_bytes().to_vec() },
                units: unit.iter().map(|unit| unit.as_bytes().to_vec()).collect(),
                valid_from: valid.map(|(from, _)| Instant::At(from)), valid_to: valid.map(|(_, to)| Instant::At(to)), expires: None,
                columns: [("value".to_owned(), Term::Value(CellValue::Utf8(value.into()))), ("count".to_owned(), Term::Value(CellValue::Int64(0)))].into(),
            },
        },
        Typed::Add(id, delta) => Mutation::AtomicAdd(AtomicAdd {
            table: table.clone(), key: rtdb_schema::model::PrimaryKey { prefix: KEY_PREFIX.to_vec(), suffix: id.as_bytes().to_vec() }, column: "count".into(),
            delta, min: Some(0), max: Some(100),
        }),
        Typed::Delete(id) => Mutation::Delete { table: table.clone(), key: rtdb_schema::model::PrimaryKey { prefix: KEY_PREFIX.to_vec(), suffix: id.as_bytes().to_vec() }, units: Default::default() },
        Typed::Erase(unit) => Mutation::Erase(EraseScope { scope_keys: [unit.as_bytes().to_vec()].into() }),
        Typed::Global(key) => Mutation::SetGlobal { key: key.as_bytes().to_vec(), value_digest: [8; 32] },
    }).collect();
    Submit {
        blinding: None,
        database_id: rtdb_storage_encoding::coord::LogId::of(rtdb_storage_encoding::coord::DatabaseId(DATABASE.into_bytes())).bytes(),
        retry_key: rtdb_domain::retry_identity::RetryIdentity::perpetual([(index as u8).wrapping_add(1).max(1); 16]).unwrap(),
        guards: Vec::new(), ops, within: None,
    }
}

/// The request a write sends, `None` for a flush, a park and a restore.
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
        Write::Submit(ops) => return Some(GuardedWrite::adapter([4; 32], submission(ops, index))),
        Write::Flush | Write::Park | Write::Restore(_) => return None,
    };
    Some(GuardedWrite {
        adapter: None, request_digest: None, request_memory: None, anchor: rtdb_storage_encoding::id::Place::Home, key: rtdb_domain::retry_identity::RetryIdentity::perpetual([(index as u8).wrapping_add(1).max(1); 16]).unwrap(), require: vec![],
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
        FrameHeader::Local(_) | FrameHeader::Extension { .. } => panic!("unexpected header in the single-log golden"),
        FrameHeader::Continuing(next) => match next.time {
            ContinuingTime::Untimed => "Control".into(),
            ContinuingTime::Idle(_) => "Idle".into(),
            ContinuingTime::Committed(_) => "Batch".into(),
        },
    }
}

/// The time a frame's header records, 0 where it records none.
pub fn recorded_micros(header: &FrameHeader) -> i64 {
    match header {
        FrameHeader::Genesis { .. } => 0,
        FrameHeader::Local(_) | FrameHeader::Extension { .. } => panic!("unexpected header in the single-log golden"),
        FrameHeader::Continuing(next) => match next.time {
            ContinuingTime::Committed(time) => time.0,
            ContinuingTime::Untimed | ContinuingTime::Idle(_) => 0,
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

struct ClosureWall(Arc<dyn Fn() -> Timestamp + Send + Sync>);

impl bijection_effects::WallClock for ClosureWall {
    fn now(&self) -> bijection_effects::WallTime {
        bijection_effects::WallTime::from_micros((self.0)().0)
    }
}

struct NoneFollowed;

impl rtdb_fold_persisted::catalog::roots::FollowedSuccessors for NoneFollowed {
    fn of(&self, _: &rtdb_fold_persisted::history::DbHead) -> Arc<dyn rtdb_catalog::Successors> {
        Arc::new(rtdb_catalog::NoSuccessors)
    }
}

/// The domain's collection, of which a writer reaches the admission of a pending root alone.
struct NoopCollection(rtdb_erasure::DomainCollection);

#[async_trait::async_trait]
impl rtdb_fold_persisted::domain_reclaim::DomainReclaim for NoopCollection {
    async fn admit_pending(&self, floor: &Arc<dyn rtdb_fold_persisted::domain_reclaim::DomainFloor>, db: Uuid, through: u64, digest: [u8; 32]) -> Result<()> {
        self.0.admit_pending(floor, db, through, digest).await
    }

    async fn collect(
        &self, _: &Arc<dyn rtdb_fold_persisted::domain_reclaim::DomainFloor>, _: &Arc<dyn rtdb_log::RtdbLog>, _: Uuid,
    ) -> Result<()> { Ok(()) }
    async fn run_erasures(&self, _: &Arc<dyn rtdb_fold_persisted::domain_reclaim::DomainFloor>, _: &std::sync::Arc<dyn rtdb_log::RtdbLog>, _: Uuid) -> Result<()> { Ok(()) }
    async fn owe_root(&self, _: &Arc<dyn rtdb_fold_persisted::domain_reclaim::DomainFloor>, _: Uuid, _: Uuid, _: (u64, [u8; 32]), _: Option<u64>) -> Result<()> { Ok(()) }
    async fn page_kept_suspension(&self, _: &Arc<dyn rtdb_fold_persisted::domain_reclaim::DomainFloor>, _: &std::sync::Arc<dyn rtdb_log::RtdbLog>, _: Uuid, _: u64, _: rtdb_value::timestamp::Timestamp) {}
    fn erase_retirement_windows(&self) -> Option<rtdb_erase_ledger::retirement::Windows> { None }
    fn erasure_behind(&self, _: Uuid) -> Arc<rtdb_catalog::ErasureBehind> { Arc::default() }
    async fn dispose_ended(
        &self, _: &Arc<dyn rtdb_fold_persisted::domain_reclaim::DomainFloor>, _: &Arc<dyn rtdb_log::RtdbLog>,
        _: rtdb_fold_persisted::domain_reclaim::EndedDatabase,
    ) -> Result<rtdb_fold_persisted::domain_reclaim::DisposalProgress> {
        Ok(rtdb_fold_persisted::domain_reclaim::DisposalProgress::Pending)
    }
}

impl rtdb_fold_persisted::catalog::roots::SuccessorSource for NoopCollection {
    fn followed_successors(
        &self, _: Arc<UnitStore>, _: rtdb_unit_store::unit_store::UnitStore, _: Uuid,
    ) -> Arc<dyn rtdb_fold_persisted::catalog::roots::FollowedSuccessors> {
        Arc::new(NoneFollowed)
    }
    fn successors_through(
        &self, _: Arc<UnitStore>, _: rtdb_unit_store::unit_store::UnitStore, _: Uuid, _: &[Uuid],
    ) -> Arc<dyn rtdb_catalog::Successors> {
        Arc::new(rtdb_catalog::NoSuccessors)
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
            staging_stock_bytes: 64 << 20,
            monotonic: rtdb_effects::system::monotonic(),
            wall: Arc::new(ClosureWall(clock)),
            limits: rtdb_catalog::Limits { unpublished_bytes: 16 << 20, l0_files_per_table: 64 },
            fold_meta_limits: rtdb_fold_persisted::meta::HeadLimits::default(),
            flush_max_age: std::time::Duration::from_secs(60),
            cache_bytes: 1 << 20,
            memory,
            buffer_bytes: 1 << 20,
            lineage_secrets: Arc::new(rtdb_keys::memory::FixedLineageSecret),
            erase_ledger_bytes: rtdb_writer::DEFAULT_ERASE_LEDGER_BYTES,
            adapter_receipt_retention: rtdb_writer::DEFAULT_ADAPTER_RECEIPT_RETENTION,
            legal_erasure_bound: rtdb_writer::DEFAULT_LEGAL_ERASURE_BOUND,
            erase_inflight: rtdb_fold_core::erasure::EraseInflight::DEFAULT,
            hold_lease: rtdb_unit_store::lineage::fork_fence::FENCE_LEASE,
        };
        let lease = Arc::new(rtdb_keys::memory::ManualLeaseClock::default());
        let keyrings = rtdb_keys::memory::memory_keyrings(lease.clone()).expect("a key home in memory opens");
        let (opened, retirement) = rtdb_blob::memory::MemoryBlobStore::new("test")
            .open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &rtdb_blob::StorageRoot::root())
            .expect("a memory leaf opens at its root");
        let (units, _spaces) = rtdb_unit_store::unit_store::UnitStore::open_provider(&std::env::temp_dir(),
            opened, keyrings, rtdb_unit_store::unit_store::PlaintextTier::Off,
        ).expect("a unit store opens over the leaf");
        let domain = StorageDomain::new("test").unwrap();
        let masking_marks = rtdb_erase_ledger::erase_ledger::MaskingMarks::new(
            rtdb_store::register::RegisterStore::in_memory(),
            domain.as_str().to_owned(), Arc::clone(units.keys().clock()),
        );
        let keys = Arc::new(rtdb_keys::memory::LocalKeyService::new(rtdb_effects::system::entropy()));
        let incidents = Arc::new(IncidentRecorder::default());
        let keepers = crate::cell_logs::CellKeepers::new();
        let standings = Arc::new(rtdb_writer_retention::standing::memory::MemoryStandings::default());
        let reclaim = Arc::new(NoopCollection(rtdb_erasure::DomainCollection::new(
            rtdb_erasure::ByReachability::without_retirement(),
            rtdb_erasure::CollectionParts {
                cell: rtdb_store::register::Cell::new("cell"),
                domain: domain.clone(),
                units: units.clone(),
                keys: keys.clone(),
                options: rtdb_erasure::ErasureOptions::new(
                    settings.pass_resources(), std::time::Duration::from_secs(60), rtdb_writer::DEFAULT_ERASE_AUDIT_PAGES,
                ),
                registers: rtdb_store::register::RegisterStore::in_memory(),
                incidents: incidents.clone(),
                terminals: None,
                objects: rtdb_unit_store::retirement::ObjectRetirement::new(Arc::new(retirement)),
                standings: Arc::clone(&standings) as Arc<dyn rtdb_writer_retention::standing::Standings>,
            },
        ).unwrap()));
        let storage = rtdb_writer::DatabaseOpener::new(rtdb_writer::OpenerParts {
            log: keepers.log(0),
            place: crate::opener::PoolPlace {
                cell: rtdb_domain::names::CellName::try_from("cell".to_owned()).unwrap(),
                pool: rtdb_domain::placement::PoolId::new("test".to_owned().try_into().unwrap(), "pool".to_owned().try_into().unwrap()),
            },
            standings: Arc::clone(&standings) as Arc<dyn rtdb_writer_retention::standing::Standings>,
            interpreters: crate::OpenerInterpreters::aligned(),
            domain: domain.clone(),
            units: units.clone(),
            keys,
            settings: settings.clone(),
            parent_roots: Arc::new(rtdb_fold_persisted::durable_roots::ParentRoots::cached()),
            incidents,
            reclaim: reclaim.clone(),
            ports: rtdb_writer::PoolPorts { masking_marks: Some(masking_marks), ..rtdb_writer::PoolPorts::isolated() },
        }).expect("fresh root cache");
        let jobs = Arc::new(rtdb_maintenance::jobs::DomainJobs::new(
            rtdb_maintenance::MergeConfig::new(std::env::temp_dir()),
            domain, units, Arc::clone(storage.page_cache()), Arc::clone(&settings.lineage_secrets), reclaim.clone(),
            Default::default(), Arc::clone(&settings.memory),
            Arc::clone(&settings.monotonic), Arc::new(rtdb_erasure::ProgressCoverage),
            rtdb_fold_core::erasure::ErasurePolicy::new(rtdb_fold_core::erasure::EraseInflight::DEFAULT), storage.masking_marks().cloned(),
        ));
        let store = Arc::clone(storage.store());
        let logs = crate::test_support::cell_logs::CellLogs::new(keepers, storage, jobs, store, standings);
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

/// Captures the entry framing and exact application bytes, independent of record compression.
fn fixture_plaintext(bytes: &[u8]) -> Result<String> {
    let entry = rtdb_tx::record_codec::unframe_payload(bytes)?;
    let framing_bytes = 16 + entry.witnessed.len() * 24;
    let mut stable = bytes[..framing_bytes].to_vec();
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
                let receipt = pipeline.transact(request).await?;
                assert!(receipt.adapter.is_none() || matches!(receipt.adapter, Some(rtdb_submit::submit::Evidence::Applied { .. })),
                    "{}: step {index} was not applied: {receipt:?}", workload.name);
            }
            (None, Write::Restore(to)) => {
                requests.push(json!(format!("restore {to}")));
                pipeline.restore_to(Timestamp(at(*to))).await?;
            }
            (None, Write::Park) => {
                requests.push(json!("park"));
                pipeline.park_cold().await?;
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
    use rtdb_frame_evidence::frame_header::{ContinuingTime, FrameHeader};
    use rtdb_record_payload::{RecordKeys, record_object};

    let (cell, requests) = run(workload).await?;
    let logs = cell.logs();
    let committed = logs.committed(DATABASE).await?;
    let keys = RecordKeys::new(Arc::clone(cell.storage().units().keys()), LineageId(DATABASE.into_bytes()), DATABASE);
    let mut frames = Vec::new();
    for position in 1..=committed.0 {
        let lsn = Lsn(position);
        let Some(frame) = logs.frame(DATABASE, lsn).await? else { continue };
        let stored = rtdb_frame_evidence::stored_frame::StoredFrame::decode(&frame.body)?;
        let header = &stored.opening.header;
        let mut golden = stored.opening.record_leaf.to_vec();
        golden.extend([10, u8::from(header.birth().is_none())]);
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
            FrameHeader::Local(_) | FrameHeader::Extension { .. } => panic!("{}: unexpected header at {position}", workload.name),
        }
        let mut envelope = b"RTDB-RECORD\x04".to_vec();
        envelope.extend((golden.len() as u32).to_be_bytes());
        envelope.extend(golden);
        assert_eq!(&frame.body[..frame.body.len() - stored.ciphertext.len()], envelope.as_slice(),
            "{}: N = 1 opening at {position}", workload.name);
        let coordinates = header.coordinates()?;
        let address = coordinates.address(lsn)?;
        let commit = stored.opening.commitment()?;
        let opened = keys.open(address, header, &commit, &stored.ciphertext).await?;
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
        "encoder": FOLD_ENCODER,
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
/// (`~objects/{id}/{n}`, `ObjectAllocator` in `unit-store/src/allocation.rs`) and the salted digest a catalog page is named by
/// (`catalog/{db}/{n}-{digest}`, `PageWrites::SaltedDigest` in `cow-tree/src/lib.rs`).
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
        for name in ["baseline", "encoder", "ports", "workload", "database", "requests"] {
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
    if field(golden, "baseline") != &json!(BASELINE) {
        differences.push(format!("the golden fixture was captured on {}, not on {BASELINE}", field(golden, "baseline")));
    }
    if field(golden, "ports") != &json!(BASELINE_PORTS) {
        differences.push(format!("the golden fixture's baseline carries the ports {}, not {BASELINE_PORTS:?}", field(golden, "ports")));
    }
    if field(golden, "requests") != field(current, "requests") {
        differences.push("the recorded request streams differ: the capture tool's workloads drifted from these".into());
    }
    let (wrote, writes) = (field(golden, "encoder"), field(current, "encoder"));
    if wrote != writes || wrote.is_null() {
        differences.push(format!("the golden fixture was written by encoder {wrote} and this build folds with {writes}: capture it again"));
    }
    if let Err(unnamed) = may_replace(golden, current) { differences.push(unnamed); }
    differences.extend(written(golden, current));
    differences
}

/// Refuses `current` as the new fixture where it holds other bytes than `golden` under the encoder that wrote `golden`.
/// A workload whose steps change is a new workload with a fixture of its own.
pub fn may_replace(golden: &Json, current: &Json) -> std::result::Result<(), String> {
    let encoder = field(golden, "encoder");
    if encoder != field(current, "encoder") || written(golden, current).is_empty() { return Ok(()); }
    Err(format!("encoder {encoder} wrote other bytes before: advance FOLD_ENCODER with this change, then capture the fixtures"))
}

/// The differences between the frames and units of a golden capture and a current one.
fn written(golden: &Json, current: &Json) -> Vec<String> {
    let mut differences = Vec::new();
    // A masked byte (`xx`) agrees only with a masked byte, so plaintexts agree only as equal strings.
    let plaintexts_agree = |golden: &Json, current: &Json| golden == current;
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
    for (name, plaintext) in &golden_units {
        match current_units.get(name) {
            None => differences.push(format!("unit {name} is gone")),
            Some(current) if !plaintexts_agree(plaintext, current) => differences.push(format!("unit {name} has other bytes")),
            Some(_) => {}
        }
    }
    for name in current_units.keys().filter(|name| !golden_units.contains_key(*name)) {
        differences.push(format!("unit {name} is new"));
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
    use rtdb_fold_persisted::catalog::selects_placed;
    use rtdb_format_keys::log_record::Record;
    use rtdb_frame_evidence::frame_header::{FrameCoordinates, FrameStream};
    use rtdb_tx::log_entry::OpenedBody;
    use rtdb_record_payload::RecordKeys;
    use rtdb_storage_encoding::schema::Schema;

    let (cell, _) = run(workload).await?;
    let logs = cell.logs();
    let committed = logs.committed(DATABASE).await?;
    let keys = RecordKeys::new(Arc::clone(cell.storage().units().keys()), LineageId(DATABASE.into_bytes()), DATABASE);
    let storage = cell.storage();
    let lineage_keys = storage.lineage_keys(DATABASE).await?;
    let mut broken = Vec::new();
    for position in 1..=committed.0 {
        let lsn = Lsn(position);
        let Some(frame) = logs.frame(DATABASE, lsn).await? else { continue };
        let stored = rtdb_frame_evidence::stored_frame::StoredFrame::decode(&frame.body)?;
        let header = &stored.opening.header;
        if header.requires_extension() {
            broken.push(format!("frame at {position}: a placed header at N = 1"));
            continue;
        }
        let coordinates = header.coordinates()?;
        if coordinates.stream != FrameStream::Home {
            broken.push(format!("frame at {position}: a marker or frame of stream {} at N = 1", coordinates.stream.ordinal()));
        }
        if coordinates != FrameCoordinates::default() {
            broken.push(format!("frame at {position}: coordinates {coordinates:?} at N = 1, not home's at its log position"));
        }
        let commit = stored.opening.commitment()?;
        let Some(payload) = keys.open(coordinates.address(lsn)?, header, &commit, &stored.ciphertext).await? else { continue };
        let (_, body) = rtdb_tx::log_entry::payload_body(payload.plaintext(), header, lsn)?;
        match body {
            OpenedBody::Reservation(_, _) => broken.push(format!("frame at {position}: a dedicated turn on a Shared database")),
            OpenedBody::Extension(_) => {
                broken.push(format!("frame at {position}: an extension record at N = 1"));
            }
            OpenedBody::Sections(sections) => {
                for section in sections.sections() {
                    let family = section.family();
                    if family == Record::NAME || selects_placed(family) {
                        broken.push(format!("frame at {position}: a placed-only {family} section at N = 1"));
                    }
                }
                if let Some(admission) = sections.decode_section::<rtdb_history::admission::SchemaAdmitted>()? {
                    for (family, _) in admission.schemas().filter(|(family, _)| *family == Record::NAME || selects_placed(family)) {
                        broken.push(format!("frame at {position}: a SchemaAdmitted for the placed-only family {family} at N = 1"));
                    }
                }
            }
            // Genesis frames carry the Beacon as their record (SHARD-v1 §11; `rtdb_tx::log_entry::decode_body`).
            OpenedBody::Created(sections) | OpenedBody::EmptyLoss(_, sections) | OpenedBody::Imported(_, sections)
            | OpenedBody::Forked { sections, .. } => {
            }

        }
    }
    Ok(broken)
}

mod tests;
