#![recursion_limit = "256"]

//! Seeded model-based simulation of one placed Multi database: concurrent SQL clients race flushes, compactions,
//! writer restarts and erasures, and every observation is checked against a reference rebuilt from the database's own
//! bitemporal history.
//!
//! Every write tags the version it creates with a value unique to that operation, so the history read back names, for
//! each version, the operation that made it. The oracle is the law `RTDB.System.Sim.HostHistory`
//! (`verification/rtdb/RTDB/System/Sim/Oracles/HostHistory.lean`), executed clause by clause by
//! `support/history_law.rs`; `verification/rtdb/TRACE.md` § Simulation oracles maps each clause to its guarantee:
//!
//! - `acknowledgedDurable`: an acknowledged write's version is in the history, at the acknowledged system time;
//! - `versionsHaveAuthors` and `erasedVersionsInvisible`: no definitely refused write and no erased version appears;
//! - `versionsTile` and `incrementsFollow`: per row, versions tile system time, and an increment's version is its
//!   predecessor's plus one;
//! - `exactCuts` and `currentIsOpen`: the current answer, and every `FOR SYSTEM_TIME AS OF` answer, equals the history
//!   sliced at that instant;
//! - `conservedTransfers`: every answer of the transfer table sums to the opening balance;
//! - index agreement (`ReferenceAnswer`, no Lean clause): an ordered or search read served by a declared index equals
//!   the reference answer over the base rows;
//! - no resurrection: all of the above still hold after a final flush, compaction and restart.
//!
//! What the run does to storage is judged by `support/storage_law.rs` after every maintenance step and at both final
//! phases: no erasure incident reports a missed keeper-witnessed deadline (`PhysicalErasure`), the cell's memory
//! envelope never admitted past its limit (`BoundedResources`), a keyring newly names only units sealed under it
//! (`publication_names_only_what_it_sealed`) and a retired keyring never reads live again
//! (`retired_keyring_stays_retired`); after the final reclaim and restart, the collection audit names no stray
//! (`ReclamationProgress`).
//! Every keeper witness also judges the time oracle's deadlines (`timeWatch`) and a probe lease from both sides
//! (`leaseWatch`): used only before its fence, ended only after it, never decided by the host clock, and forgotten
//! across every restart.
//!
//! After its other phases each seed also submits typed batches of every kind to a table with features that the seed chooses
//! (`rust/crates/tx/src/transact/tests/pairs/batches.rs`, which the tests of the judge share). The writer checks each record before
//! its append, and a restart replays the records that no root covers from the head before them. A record that the judge writes
//! and the check refuses stops the seed, and so does one that a replay refuses or cannot explain.
//! Some of the restarts open the database with a build that names the statistics of a text index otherwise, so a build opens
//! over the records and the roots of the other one, in both directions.
//!
//! `RTDB_SIM_MODEL_SEED=<n>` replays one seed; `RTDB_SIM_MODEL_SEEDS=<count>` sweeps seeds `1..=count`
//! (default 20) and `RTDB_SIM_MODEL_FIRST=<n>` moves the sweep's first seed.
//! `RTDB_SIM_ADAPTIVE_STEPS=1` shortens four runs in each block of five and deepens the fifth.
//! Single-seed and regression pins always retain their original budgets.
//! Replay an adaptive run with `RTDB_SIM_ADAPTIVE_STEPS=1 RTDB_SIM_MODEL_FIRST=<n> RTDB_SIM_MODEL_SEEDS=1` without sharding.

include!("support/allocator.rs");

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, OnceLock, Weak, atomic::{AtomicI64, Ordering}},
    time::Duration,
};

use arrow_array::{Array, Int32Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};

use rtdb_columnar::read_value;
use bijection_effects::WallTime;
use rtdb_effects::{buggify::BuggifyConfig, buggify::BuggifyGuard, buggify::BuggifyReport, buggify::BuggifySweepStats, deterministic::DeterministicEffects, deterministic::FaultPlan, deterministic::Seed};
use rtdb_log::memory::SimDiskFaults;
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_session::{node_runtime::NodeServices, session::AutonomousTxOptions};
use rtdb_tx::TxOp;
use rtdb_value::{
    error::{Anomaly, OutcomeEffect, Result},
    timestamp::Timestamp,
    value::Value,
};
use tokio::time::Instant;

#[path = "support/history_law.rs"]
mod history_law;
#[path = "support/storage_law.rs"]
mod storage_law;
#[path = "support/placed.rs"]
mod placed;
#[path = "support/recovery_trace.rs"]
mod recovery_trace;
#[path = "support/seed.rs"]
mod seed;
#[path = "support/shrink.rs"]
mod shrink;
#[path = "../../tx/src/transact/tests/pairs/batches.rs"]
mod batches;
use history_law::{Row, Version};
use placed::{Placed, WRITER_RETRIES, backoff, transient_writer_error, writer_backoff};

const DB: &str = "rtdb";
/// The erasure incidents that report a keeper-witnessed deadline missed, by `PhysicalErasure`'s deadline verdict.
const DEADLINE_MISSED: [&str; 5] = [
    rtdb_reclaim::IncidentKind::PunctureLate.metric(),
    rtdb_reclaim::IncidentKind::ReachedPastDeadline.metric(),
    rtdb_reclaim::IncidentKind::DropUnreadableLate.metric(),
    rtdb_reclaim::IncidentKind::FramesHeldLate.metric(),
    rtdb_reclaim::IncidentKind::ImagesHeldLate.metric(),
];
const KEYS: i64 = 6;
const ACCOUNTS: i64 = 4;
const OPENING_BALANCE: i64 = 100;
const VALID_FOREVER: &str = "TIMESTAMP '2200-01-01T00:00:00Z'";

/// Seed-independent inputs only. PreparedSql owns a mutable plan and a node budget,
/// so each world binds these templates locally and opens a fresh snapshot for each audit.
struct ModelSql {
    docs_cuts: [String; CUT_SHAPES.len()],
    balance_cuts: [String; CUT_SHAPES.len()],
    accounts: String,
    history: String,
    docs_at: String,
    balance_at: String,
    search: [String; KEYS as usize],
    search_all: String,
}

// Bound the UNION tree (< 4096 bytes to stay below deep-stack growth) and prepared shapes per world.
const CUT_SHAPES: [usize; 6] = [1, 2, 4, 8, 16, 24];
const CUT_BATCH: usize = 24;

fn cut_queries(columns: &str, table: &str) -> [String; CUT_SHAPES.len()] {
    std::array::from_fn(|idx| {
        let count = CUT_SHAPES[idx];
        let sql = (0..count).map(|i| format!(
            "SELECT {i} AS cut_no, {columns} FROM {table} FOR SYSTEM_TIME AS OF ${} FOR VALID_TIME AS OF {VALID_FOREVER}",
            i + 1,
        )).collect::<Vec<_>>().join(" UNION ALL ");
        assert!(sql.len() < 4096, "cut query shape {count} exceeded deep-stack threshold");
        sql
    })
}

fn decompose_cuts(mut remaining: usize) -> Vec<usize> {
    let mut shapes = Vec::new();
    for (idx, &size) in CUT_SHAPES.iter().enumerate().rev() {
        while remaining >= size {
            shapes.push(idx);
            remaining -= size;
        }
    }
    shapes
}

fn model_sql() -> &'static ModelSql {
    static SQL: OnceLock<ModelSql> = OnceLock::new();
    SQL.get_or_init(|| ModelSql {
        docs_cuts: cut_queries("_id, val, n", "docs"),
        balance_cuts: cut_queries("bal", "acct"),
        accounts: format!(
            "INSERT INTO acct RECORDS {}",
            (1..=ACCOUNTS).map(|id| format!("{{_id: {id}, bal: {OPENING_BALANCE}}}")).collect::<Vec<_>>().join(", ")
        ),
        history: format!(
            "SELECT _id, val, n, _system_from, _system_to FROM docs FOR SYSTEM_TIME ALL FOR VALID_TIME AS OF {VALID_FOREVER}"
        ),
        docs_at: format!("SELECT _id, val, n FROM docs FOR SYSTEM_TIME AS OF $1 FOR VALID_TIME AS OF {VALID_FOREVER}"),
        balance_at: format!("SELECT bal FROM acct FOR SYSTEM_TIME AS OF $1 FOR VALID_TIME AS OF {VALID_FOREVER}"),
        search: std::array::from_fn(|i| format!("SELECT _id FROM docs WHERE MATCH(body, 'tok{}') ORDER BY _id", i + 1)),
        search_all: (1..=KEYS)
            .map(|k| format!("SELECT {k} AS k, _id FROM docs WHERE MATCH(body, 'tok{k}')"))
            .collect::<Vec<_>>()
            .join(" UNION ALL "),
    })
}

struct CatalogFixtures;
impl CatalogMetrics for CatalogFixtures {
    fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> {
        Ok(CatalogRows::new(Vec::new(), Arc::new(())))
    }
}

fn local_for(effects: &rtdb_effects::Effects) -> NodeServices {
    static METRICS: OnceLock<Arc<dyn CatalogMetrics>> = OnceLock::new();
    static INDEXES: OnceLock<Arc<rtdb_query::SideIndexes>> = OnceLock::new();
    NodeServices {
        clock: Arc::clone(effects.wall()),
        cpu: effects.cpu().cloned(),
        entropy: Some(Arc::clone(effects.entropy())),
        monotonic: Arc::clone(effects.monotonic()),
        catalog_metrics: Arc::clone(METRICS.get_or_init(|| Arc::new(CatalogFixtures))),
        execution_observer: None,
        tracer: None,
        scan_fragmenter: None,
        side_indexes: Arc::clone(INDEXES.get_or_init(|| rtdb_engine::node_assembly::default_side_indexes().unwrap())),
        external_tables: Arc::new(rtdb_query::ExternalTables::empty()),
    }
}

fn sim_effects(seed: u64) -> DeterministicEffects {
    DeterministicEffects::with_epoch(
        Seed(seed),
        WallTime::from_secs(1_700_000_000).unwrap(),
        FaultPlan::empty(),
    )
    .unwrap()
}

/// Sample virtual time when the executor runs out of work. The hook installs no deadline
/// of its own and cannot keep the world alive past the seed. Tests that hold the keeper
/// clock fixed use `sim_effects` without this hook.
fn ticking_effects(seed: u64) -> (DeterministicEffects, Arc<OnceLock<Weak<World>>>) {
    let owner = Arc::new(OnceLock::<Weak<World>>::new());
    let clock = Arc::clone(&owner);
    let runtime = DeterministicEffects::with_on_park(
        Seed(seed),
        WallTime::from_secs(1_700_000_000).unwrap(),
        FaultPlan::empty(),
        move || {
            if let Some(world) = clock.get().and_then(Weak::upgrade) {
                world.sync_keeper_clock();
            }
        },
    ).unwrap();
    (runtime, owner)
}

/// SplitMix64, seeded per actor so each actor's schedule depends on the seed alone.
#[derive(Clone)]
struct Rng(u64);

impl Rng {
    fn new(seed: u64, actor: u64) -> Self {
        Self(seed ^ actor.wrapping_mul(0xA24B_AED4_963E_E407) ^ 0x51AA_0DE1_0000_0001)
    }

    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }

    fn chance(&mut self, per_mille: u64) -> bool {
        self.below(1000) < per_mille
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Op {
    Insert { key: i64, tag: String },
    Increment { key: i64, tag: String },
    Delete { key: i64 },
    Transfer { from: i64, to: i64, amount: i64 },
    InteractiveTransfer { from: i64, to: i64, amount: i64 },
    RollbackInsert { key: i64, tag: String },
    Erase { key: i64 },
}

impl Op {
    /// Fixed parameterized SQL templates so the resolver's `MutationPlans` cache hits across every step.
    fn tx_ops(&self, memory: &Arc<rtdb_budget::memory::MemoryBudget>) -> Vec<TxOp> {
        use rtdb_tx::SqlArguments;
        use rtdb_value::logical::{LogicalType, ScalarType};
        let i64_ty = || LogicalType::Scalar(ScalarType::I64);
        let str_ty = || LogicalType::Scalar(ScalarType::Utf8);
        let op = |sql: &'static str, types: Vec<LogicalType>, row: Vec<Value>| -> TxOp {
            let args = SqlArguments::new(types, vec![row], memory).expect("in-memory SQL args fit budget");
            TxOp::sql(sql.to_owned(), Some(args))
        };
        match self {
            Self::Insert { key, tag } => vec![op(
                "INSERT INTO docs RECORDS {_id: $1, val: $2, n: 0, body: $3}",
                vec![i64_ty(), str_ty(), str_ty()],
                vec![Value::I64(*key), Value::Utf8(tag.as_str().into()), Value::Utf8(format!("tok{key} {tag}").into())],
            )],
            Self::Increment { key, tag } => vec![op(
                "UPDATE docs SET n = n + 1, val = $1, body = $2 WHERE _id = $3",
                vec![str_ty(), str_ty(), i64_ty()],
                vec![Value::Utf8(tag.as_str().into()), Value::Utf8(format!("tok{key} {tag}").into()), Value::I64(*key)],
            )],
            Self::Delete { key } => vec![op(
                "DELETE FROM docs WHERE _id = $1",
                vec![i64_ty()],
                vec![Value::I64(*key)],
            )],
            Self::Transfer { from, to, amount } | Self::InteractiveTransfer { from, to, amount } => vec![
                op(
                    "UPDATE acct SET bal = bal - $1 WHERE _id = $2",
                    vec![i64_ty(), i64_ty()],
                    vec![Value::I64(*amount), Value::I64(*from)],
                ),
                op(
                    "UPDATE acct SET bal = bal + $1 WHERE _id = $2",
                    vec![i64_ty(), i64_ty()],
                    vec![Value::I64(*amount), Value::I64(*to)],
                ),
            ],
            Self::RollbackInsert { key, tag } => vec![op(
                "INSERT INTO docs RECORDS {_id: $1, val: $2, n: 777, body: $3}",
                vec![i64_ty(), str_ty(), str_ty()],
                vec![Value::I64(*key), Value::Utf8(tag.as_str().into()), Value::Utf8(format!("tok{key} {tag}").into())],
            )],
            Self::Erase { key } => vec![op(
                "ERASE FROM docs WHERE _id = $1",
                vec![i64_ty()],
                vec![Value::I64(*key)],
            )],
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Outcome {
    Committed(Timestamp),
    /// Definitely not applied: aborted, refused before admission, or refused with a not-applied effect.
    Refused(String),
    /// May have applied: the client cannot tell.
    InDoubt(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Attempt {
    actor: String,
    op: Op,
    outcome: Outcome,
}

impl Attempt {
    /// The attempt as `RTDB.System.Sim.HostAttempt` sees it.
    fn law(&self) -> history_law::Attempt {
        let act = match &self.op {
            Op::Insert { key, tag } => history_law::Act::Insert { key: *key, tag: tag.clone() },
            Op::Increment { key, tag } => history_law::Act::Increment { key: *key, tag: tag.clone() },
            Op::RollbackInsert { key, tag } => history_law::Act::RollbackInsert { key: *key, tag: tag.clone() },
            Op::Delete { key } => history_law::Act::Delete { key: *key },
            Op::Erase { key } => history_law::Act::Erase { key: *key },
            Op::Transfer { .. } | Op::InteractiveTransfer { .. } => history_law::Act::Transfer,
        };
        let answer = match &self.outcome {
            Outcome::Committed(at) => history_law::Answer::Committed(at.0),
            Outcome::Refused(_) => history_law::Answer::Refused,
            Outcome::InDoubt(_) => history_law::Answer::InDoubt,
        };
        history_law::Attempt { act, answer }
    }
}

/// What the run saw, in a form two runs of one seed can be compared by.
#[derive(Default, Debug, PartialEq, Eq)]
struct Journal {
    acct_setup_at: Option<i64>,
    attempts: Vec<Attempt>,
    /// `(label, cut micros or None for current, rows)`.
    reads: Vec<(String, Option<i64>, Vec<Row>)>,
    balances: Vec<(String, Option<i64>, i64)>,
}

fn timestamp_literal(micros: i64) -> String {
    let secs = micros.div_euclid(1_000_000);
    let frac = micros.rem_euclid(1_000_000);
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    let (y, m, d) = civil_from_days(days);
    format!(
        "TIMESTAMP '{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}.{frac:06}Z'",
        rem / 3600,
        (rem / 60) % 60,
        rem % 60
    )
}

/// Howard Hinnant's days-to-civil conversion.
fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (if m <= 2 { y + 1 } else { y }, m, d)
}

fn micros(value: &Value) -> Option<i64> {
    match value {
        Value::Null => None,
        Value::Timestamp { value, unit, .. } => Some(match unit {
            rtdb_value::logical::TimeUnit::Second => value * 1_000_000,
            rtdb_value::logical::TimeUnit::Millisecond => value * 1_000,
            rtdb_value::logical::TimeUnit::Microsecond => *value,
            rtdb_value::logical::TimeUnit::Nanosecond => value / 1_000,
        }),
        other => panic!("expected a timestamp, got {other:?}"),
    }
}

fn int(value: &Value) -> i64 {
    match value {
        Value::I64(v) => *v,
        Value::I32(v) => i64::from(*v),
        other => panic!("expected an integer, got {other:?}"),
    }
}

fn text(value: &Value) -> String {
    match value {
        Value::Utf8(v) => v.to_string(),
        other => panic!("expected text, got {other:?}"),
    }
}

fn col_int(batch: &RecordBatch, col: usize, row: usize) -> i64 {
    let arr = batch.column(col);
    if let Some(a) = arr.as_any().downcast_ref::<Int64Array>() {
        return a.value(row);
    }
    if let Some(a) = arr.as_any().downcast_ref::<Int32Array>() {
        return i64::from(a.value(row));
    }
    int(&read_value(batch.schema_ref().field(col), arr.as_ref(), row).unwrap())
}

fn col_text(batch: &RecordBatch, col: usize, row: usize) -> String {
    let arr = batch.column(col);
    if let Some(a) = arr.as_any().downcast_ref::<StringArray>() {
        return a.value(row).to_owned();
    }
    text(&read_value(batch.schema_ref().field(col), arr.as_ref(), row).unwrap())
}

fn col_micros(batch: &RecordBatch, col: usize, row: usize) -> Option<i64> {
    let arr = batch.column(col);
    if arr.is_null(row) {
        return None;
    }
    if let Some(a) = arr.as_any().downcast_ref::<TimestampMicrosecondArray>() {
        return Some(a.value(row));
    }
    micros(&read_value(batch.schema_ref().field(col), arr.as_ref(), row).unwrap())
}

#[derive(Debug, PartialEq, Eq)]
struct CutAnswer {
    at: i64,
    rows: Vec<Row>,
    balance: Option<i64>,
}

/// Retain the session (and its cancellation scope) only for one quiescent cut audit.
struct AuditSnapshot {
    session: rtdb_session::session::Session,
    context: Arc<rtdb_query::QueryContext>,
}

/// The world one seed runs in: the placed node its clients and maintenance share.
struct World {
    placed: Placed,
    principal: Arc<rtdb_auth::Principal>,
    started: Instant,
    keeper_clock_us: AtomicI64,
    /// Coalesced client failures. The drain supervisor rechecks the current seat on every wake.
    check_writer: tokio::sync::Notify,
    seed: u64,
    /// Prepared reads belong to this node. No snapshot survives a phase boundary.
    reads: Mutex<BTreeMap<&'static str, rtdb_session::PreparedSql>>,
    /// The keyrings the storage oracles have met, and their judgement so far.
    keyrings: Mutex<(BTreeSet<rtdb_keys::names::KeyringId>, storage_law::KeyringWatch)>,
    /// The deadlines the time oracle armed on the first witness, and the witness accumulated since.
    time: Mutex<storage_law::DeadlineProbe>,
    /// The lease the lease oracle granted on the first witness, judged from both sides at every later one.
    lease: Mutex<storage_law::LeaseProbe>,
    /// The boundary ledger's `Sometimes` edges (18-ledger.md) this seed traversed: each is hit only where the run crossed
    /// the unproved integration edge it names, and only after the `Always` judgement of that step passed.
    edges: Mutex<BTreeSet<&'static str>>,
    /// What `RTDB.Recovery.Trace` replays of this run, when the fleet asks for it.
    recovery: recovery_trace::RecoveryTrace,
}

impl World {
    /// Advances `KeeperCell`'s manual wall clock with elapsed virtual time so Logkeeper's X-7
    /// `MonotonicDiverged` guard never fires during long stress seeds.
    fn sync_keeper_clock(&self) {
        let elapsed = i64::try_from(self.started.elapsed().as_micros()).unwrap_or(i64::MAX);
        let prev = self.keeper_clock_us.fetch_max(elapsed, Ordering::SeqCst);
        let target = elapsed.max(prev);
        if target > prev {
            self.placed.cell.set_keeper_interval(target, target + 1);
        }
    }

    async fn session(&self) -> std::result::Result<rtdb_session::session::Session, Anomaly> {
        let mut session = self.placed.node.session(DB, Arc::clone(&self.principal))?;
        let _ = session.state_mut().set_parameter("statement_timeout", Some("3s".into()));
        Ok(session)
    }

    async fn rows(&self, sql: &'static str) -> std::result::Result<Vec<Vec<Value>>, Anomaly> {
        self.snapshot_rows(sql, &[], &mut None).await
    }

    async fn snapshot_batches(
        &self,
        sql: &'static str,
        at: &[i64],
        snapshot: &mut Option<AuditSnapshot>,
        mut on_batch: impl FnMut(&RecordBatch),
    ) -> std::result::Result<(), Anomaly> {
        if snapshot.is_none() {
            let mut session = self.session().await?;
            let context = session.query_context().await?;
            *snapshot = Some(AuditSnapshot { session, context });
        }
        let AuditSnapshot { session, context } = snapshot.as_ref().unwrap();
        let arguments: Vec<_> = at.iter().map(|&value| Value::instant(value, rtdb_value::logical::TimeUnit::Microsecond, "UTC")).collect();
        let statement = {
            let mut reads = self.reads.lock().unwrap();
            if let Some(statement) = reads.get(sql) {
                statement.clone()
            } else {
                let options = rtdb_sql::PrepareOptions {
                    parameter_types: arguments.iter().map(Value::logical_type).enumerate().collect(),
                    ..Default::default()
                };
                let statement = rtdb_session::PreparedSql::prepare_with_cache(sql, context, options, session.shared_plans())?;
                reads.insert(sql, statement.clone());
                statement
            }
        };
        let mut cursor = statement.open_query(Arc::clone(context), arguments).await?;
        while let Some(batch) = cursor.next_batch().await? {
            on_batch(batch.as_record_batch());
        }
        Ok(())
    }

    async fn snapshot_rows(
        &self, sql: &'static str, at: &[i64], snapshot: &mut Option<AuditSnapshot>,
    ) -> std::result::Result<Vec<Vec<Value>>, Anomaly> {
        let mut rows = Vec::new();
        self.snapshot_batches(sql, at, snapshot, |batch| {
            let schema = batch.schema_ref();
            for row in 0..batch.num_rows() {
                rows.push(
                    schema
                        .fields()
                        .iter()
                        .enumerate()
                        .map(|(column, field)| read_value(field, batch.column(column).as_ref(), row).unwrap())
                        .collect(),
                );
            }
        }).await?;
        Ok(rows)
    }

    /// Reads `sql`, retrying only while the database is between writers.
    async fn read(&self, sql: &'static str, at: Option<i64>) -> Vec<Vec<Value>> {
        self.read_snapshot(sql, at.as_slice(), &mut None).await
    }

    async fn read_snapshot(
        &self, sql: &'static str, at: &[i64], snapshot: &mut Option<AuditSnapshot>,
    ) -> Vec<Vec<Value>> {
        let mut rows = Vec::new();
        self.read_snapshot_batches(sql, at, snapshot, &mut rows, Vec::clear, |rows, batch| {
            let schema = batch.schema_ref();
            for row in 0..batch.num_rows() {
                rows.push(
                    schema
                        .fields()
                        .iter()
                        .enumerate()
                        .map(|(column, field)| read_value(field, batch.column(column).as_ref(), row).unwrap())
                        .collect(),
                );
            }
        }).await;
        rows
    }

    async fn read_snapshot_batches<T>(
        &self,
        sql: &'static str,
        at: &[i64],
        snapshot: &mut Option<AuditSnapshot>,
        acc: &mut T,
        mut reset: impl FnMut(&mut T),
        mut on_batch: impl FnMut(&mut T, &RecordBatch),
    ) {
        let mut last = None;
        // Preserve the roughly 19s recovery window as retries spread out.
        const ATTEMPTS: u64 = 27;
        for attempt in 0..ATTEMPTS {
            reset(acc);
            match self.snapshot_batches(sql, at, snapshot, |batch| on_batch(acc, batch)).await {
                Ok(()) => return,
                Err(error) => {
                    *snapshot = None;
                    self.check_writer.notify_one();
                    last = Some(error);
                }
            }
            if attempt + 1 < ATTEMPTS {
                tokio::time::sleep(backoff::delay(5, attempt)).await;
                self.sync_keeper_clock();
            }
        }
        panic!("seed {}: read never completed: {sql} at {at:?}: {last:?}", self.seed)
    }

    async fn execute(&self, op: &Op) -> Outcome {
        self.sync_keeper_clock();
        let mut session = match self.session().await {
            Ok(session) => session,
            Err(error) => return Outcome::Refused(format!("session: {}", error.code.name)),
        };
        let memory = &self.placed.cell.memory;
        match op {
            Op::RollbackInsert { .. } => {
                let settings = rtdb_session::session::TransactionSettings {
                    access: Some(rtdb_session::session::AccessSettings::ReadWrite(Default::default())),
                    ..Default::default()
                };
                if let Err(error) = session.state_mut().begin_with(settings) {
                    return Outcome::Refused(error.code.name.to_owned());
                }
                for tx_op in op.tx_ops(memory) {
                    if let Err(error) = session.state_mut().execute_operation(tx_op).await {
                        let _ = session.state_mut().rollback_tx();
                        return Outcome::Refused(error.code.name.to_owned());
                    }
                }
                let _ = session.state_mut().rollback_tx();
                return Outcome::Refused("rolled-back".into());
            }
            Op::InteractiveTransfer { from, .. } => {
                let settings = rtdb_session::session::TransactionSettings {
                    access: Some(rtdb_session::session::AccessSettings::ReadWrite(Default::default())),
                    ..Default::default()
                };
                if let Err(error) = session.state_mut().begin_with(settings) {
                    return Outcome::Refused(error.code.name.to_owned());
                }
                // Snapshot read inside the interactive write transaction before updating both accounts,
                // reusing a cached PreparedSql via StatementAdmission so claim_reads is preserved.
                const IXFER_READ: &str = "SELECT bal FROM acct WHERE _id = $1";
                let cancel = tokio_util::sync::CancellationToken::new();
                if let Ok(admission) = session.admit_statement_read(&cancel).await {
                    let prepared = {
                        let cached = self.reads.lock().unwrap().get(IXFER_READ).cloned();
                        match cached {
                            Some(stmt) => Ok(stmt),
                            None => {
                                let opts = rtdb_session::StatementOptions::in_public().typed(&[
                                    rtdb_value::logical::LogicalType::Scalar(rtdb_value::logical::ScalarType::I64),
                                ]);
                                let res = admission.binding().prepare(opts, IXFER_READ, session.shared_plans());
                                if let Ok(ref stmt) = res {
                                    self.reads.lock().unwrap().insert(IXFER_READ, stmt.clone());
                                }
                                res
                            }
                        }
                    };
                    if let Ok(stmt) = prepared
                        && let Ok(mut cursor) = admission.execute(&stmt, vec![Value::I64(*from)]).await
                    {
                        while let Ok(Some(_)) = cursor.next_batch().await {}
                    }
                }
                for tx_op in op.tx_ops(memory) {
                    if let Err(error) = session.state_mut().execute_operation(tx_op).await {
                        let _ = session.state_mut().rollback_tx();
                        return Outcome::Refused(error.code.name.to_owned());
                    }
                }
                return match session.state_mut().commit_tx(None).await {
                    Ok(rtdb_session::session::CommitResult::Executed(result)) if result.committed() => {
                        self.recovery.acknowledged(result.tx_key().tx_id);
                        Outcome::Committed(result.tx_key().system_time)
                    }
                    Ok(rtdb_session::session::CommitResult::Executed(result)) => match result.error() {
                        Some(error) if error.effect() == OutcomeEffect::MayHaveApplied => {
                            Outcome::InDoubt(error.code.name.to_owned())
                        }
                        Some(error) => Outcome::Refused(error.code.name.to_owned()),
                        None => Outcome::Refused("aborted".into()),
                    },
                    Ok(_) => Outcome::Refused("unexpected-commit".into()),
                    Err(error) if error.effect() == OutcomeEffect::MayHaveApplied => {
                        Outcome::InDoubt(error.code.name.to_owned())
                    }
                    Err(error) => Outcome::Refused(error.code.name.to_owned()),
                };
            }
            _ => {}
        }
        let operations = op.tx_ops(memory);
        match session.state_mut().execute_tx(operations, AutonomousTxOptions::default()).await {
            Ok(result) if result.committed() => {
                self.recovery.acknowledged(result.tx_key().tx_id);
                Outcome::Committed(result.tx_key().system_time)
            }
            Ok(result) => match result.error() {
                Some(error) if error.effect() == OutcomeEffect::MayHaveApplied => {
                    Outcome::InDoubt(error.code.name.to_owned())
                }
                Some(error) => Outcome::Refused(error.code.name.to_owned()),
                None => Outcome::Refused("aborted".into()),
            },
            Err(error) if error.effect() == OutcomeEffect::MayHaveApplied => Outcome::InDoubt(error.code.name.to_owned()),
            Err(error) => Outcome::Refused(error.code.name.to_owned()),
        }
    }

    /// Executes `op` until it commits or is in doubt, retrying definite refusals only.
    async fn settle(&self, op: &Op) -> Vec<Outcome> {
        let attempts = if matches!(op, Op::RollbackInsert { .. }) { 1 } else { 8 };
        let mut outcomes = Vec::new();
        for attempt in 0..attempts {
            let outcome = self.execute(op).await;
            let done = !matches!(outcome, Outcome::Refused(_));
            if !matches!(outcome, Outcome::Committed(_)) {
                self.check_writer.notify_one();
            }
            outcomes.push(outcome);
            if done || attempt + 1 == attempts {
                break;
            }
            tokio::time::sleep(backoff::delay(3, attempt)).await;
        }
        outcomes
    }

    async fn history_in(&self, snapshot: &mut Option<AuditSnapshot>) -> Vec<Version> {
        let mut versions = Vec::new();
        self.read_snapshot_batches(&model_sql().history, &[], snapshot, &mut versions, Vec::clear, |versions, batch| {
            for r in 0..batch.num_rows() {
                versions.push(Version {
                    row: Row { id: col_int(batch, 0, r), val: col_text(batch, 1, r), n: col_int(batch, 2, r) },
                    from: col_micros(batch, 3, r).expect("a version has a system start"),
                    to: col_micros(batch, 4, r),
                });
            }
        }).await;
        versions.sort_by(|a, b| (a.row.id, a.from).cmp(&(b.row.id, b.from)));
        versions
    }

    async fn history(&self) -> Vec<Version> {
        self.history_in(&mut None).await
    }

    // Each UNION ALL arm performs the actual AS OF scan. The ordinal survives
    // unordered delivery, and slots for empty answers must still reach the judge.
    async fn audit_cuts(
        &self, cuts: &[i64], setup: Option<i64>, snapshot: &mut Option<AuditSnapshot>,
    ) -> Vec<CutAnswer> {
        let sql = model_sql();
        let mut answers: Vec<_> = cuts.iter().map(|&at| CutAnswer {
            at,
            rows: Vec::new(),
            balance: setup.is_some_and(|start| at >= start).then_some(0),
        }).collect();
        let mut offset = 0;
        for shape_idx in decompose_cuts(cuts.len()) {
            let count = CUT_SHAPES[shape_idx];
            let slice = &cuts[offset..offset + count];
            let mut dst = &mut answers[offset..offset + count];
            self.read_snapshot_batches(
                &sql.docs_cuts[shape_idx],
                slice,
                snapshot,
                &mut dst,
                |dst| {
                    for answer in dst.iter_mut() {
                        answer.rows.clear();
                    }
                },
                |dst, batch| {
                    for r in 0..batch.num_rows() {
                        let slot = usize::try_from(col_int(batch, 0, r)).unwrap();
                        dst[slot].rows.push(Row {
                            id: col_int(batch, 1, r),
                            val: col_text(batch, 2, r),
                            n: col_int(batch, 3, r),
                        });
                    }
                },
            ).await;
            offset += count;
        }
        for answer in &mut answers {
            answer.rows.sort();
        }

        let first = answers.partition_point(|answer| answer.balance.is_none());
        let eligible = &cuts[first..];
        if !eligible.is_empty() {
            let balances = &mut answers[first..];
            let mut offset = 0;
            for shape_idx in decompose_cuts(eligible.len()) {
                let count = CUT_SHAPES[shape_idx];
                let slice = &eligible[offset..offset + count];
                self.sync_keeper_clock();
                let mut dst = &mut balances[offset..offset + count];
                self.read_snapshot_batches(
                    &sql.balance_cuts[shape_idx],
                    slice,
                    snapshot,
                    &mut dst,
                    |dst| {
                        for answer in dst.iter_mut() {
                            answer.balance = Some(0);
                        }
                    },
                    |dst, batch| {
                        for r in 0..batch.num_rows() {
                            let slot = usize::try_from(col_int(batch, 0, r)).unwrap();
                            *dst[slot].balance.as_mut().unwrap() += col_int(batch, 1, r);
                        }
                    },
                ).await;
                offset += count;
            }
        }
        answers
    }

    async fn rows_at_in(&self, at: Option<i64>, snapshot: &mut Option<AuditSnapshot>) -> Vec<Row> {
        let sql = match at {
            None => "SELECT _id, val, n FROM docs",
            Some(_) => model_sql().docs_at.as_str(),
        };
        let mut rows = Vec::new();
        self.read_snapshot_batches(sql, at.as_slice(), snapshot, &mut rows, Vec::clear, |rows, batch| {
            for r in 0..batch.num_rows() {
                rows.push(Row { id: col_int(batch, 0, r), val: col_text(batch, 1, r), n: col_int(batch, 2, r) });
            }
        }).await;
        rows.sort();
        rows
    }

    async fn rows_at(&self, at: Option<i64>) -> Vec<Row> {
        self.rows_at_in(at, &mut None).await
    }

    async fn indexed_order_in(&self, snapshot: &mut Option<AuditSnapshot>) -> Vec<(i64, i64)> {
        self.sync_keeper_clock();
        let mut pairs = Vec::new();
        self.read_snapshot_batches(
            "SELECT _id, n FROM docs WHERE n >= 0 ORDER BY n, _id",
            &[],
            snapshot,
            &mut pairs,
            Vec::clear,
            |pairs, batch| {
                for r in 0..batch.num_rows() {
                    pairs.push((col_int(batch, 0, r), col_int(batch, 1, r)));
                }
            },
        ).await;
        pairs
    }

    async fn indexed_order(&self) -> Vec<(i64, i64)> {
        self.indexed_order_in(&mut None).await
    }

    async fn search_hits(&self, sql: &'static str) -> Vec<i64> {
        self.sync_keeper_clock();
        let mut hits = Vec::new();
        self.read_snapshot_batches(sql, &[], &mut None, &mut hits, Vec::clear, |hits, batch| {
            for r in 0..batch.num_rows() {
                hits.push(col_int(batch, 0, r));
            }
        }).await;
        hits
    }

    async fn search_all_hits(&self, snapshot: &mut Option<AuditSnapshot>) -> [Vec<i64>; KEYS as usize] {
        self.sync_keeper_clock();
        let mut by_key: [Vec<i64>; KEYS as usize] = std::array::from_fn(|_| Vec::new());
        self.read_snapshot_batches(
            &model_sql().search_all,
            &[],
            snapshot,
            &mut by_key,
            |by_key| {
                for hits in by_key.iter_mut() {
                    hits.clear();
                }
            },
            |by_key, batch| {
                for r in 0..batch.num_rows() {
                    let k = usize::try_from(col_int(batch, 0, r) - 1).unwrap();
                    by_key[k].push(col_int(batch, 1, r));
                }
            },
        ).await;
        for hits in &mut by_key {
            hits.sort_unstable();
        }
        by_key
    }

    async fn compact_traced(&self, label: &str) {
        let verbose = std::env::var_os("RTDB_SIM_VERBOSE").is_some();
        let db_id = self.placed.database_id(DB);
        let cancellation = tokio_util::sync::CancellationToken::new();
        let mut applied_at_root: BTreeMap<((u64, [u8; 32]), String), (usize, Option<rtdb_maintenance::jobs::JobRoot>)> = BTreeMap::new();
        let mut retries = 0;
        'plan: for pass in 0..256usize {
            let seat = self.placed.seat(DB);
            let Some(root) = seat.maintenance().job_root().await.unwrap() else { return };
            // Mirror production `JobDispatcher::pass_at`: compact before planning sections/artefacts
            // so derived jobs are never built against L0 tries that compaction is about to replace.
            let comp = self.placed.cell.jobs().compaction_requests(db_id, root).await.unwrap();
            let (requests, art_len, sec_len) = if !comp.is_empty() {
                (comp, 0, 0)
            } else {
                let sec = self.placed.cell.jobs().section_requests(db_id, root).await.unwrap().complete().unwrap();
                let sec_len = sec.len();
                let art = self.placed.cell.jobs().artefact_requests(db_id, root, &cancellation).await.unwrap();
                let art_len = art.len();
                let mut reqs = sec;
                reqs.extend(art);
                (reqs, art_len, sec_len)
            };
            if verbose {
                eprintln!(
                    "[sim_model seed={}] {label} pass={pass} root={root:?} reqs={} art={art_len} sec={sec_len}",
                    self.seed, requests.len()
                );
            }
            let mut applied = false;
            let root_id = (root.through, root.digest);
            for request in requests {
                if verbose {
                    eprintln!("[sim_model seed={}] {label} pass={pass} dispatch {request:?}", self.seed);
                }
                let decision = match self.placed.apply_job(DB, request.clone()).await {
                    Ok(decision) => decision,
                    Err(error) if retries < WRITER_RETRIES && transient_writer_error(&error) => {
                        // The job's upload lease and epoch belong to the old plan.
                        self.retry_writer(retries).await;
                        retries += 1;
                        continue 'plan;
                    }
                    Err(error) => panic!("seed {}: {label} applying {request:?}: {error:?}", self.seed),
                };
                if verbose {
                    eprintln!("[sim_model seed={}] {label} pass={pass} decision={decision:?}", self.seed);
                }
                if decision == Some(rtdb_catalog::Decision::Applied) {
                    applied = true;
                    if matches!(request.job, rtdb_maintenance::jobs::JobKind::Compaction { .. }) {
                        // Edge RT-E5 (18-ledger.md): a merge executed on the paused `CurrentThread` runtime, where an
                        // offload that blocks on the runtime deadlocks (RTDB #10).
                        self.reached("compaction_applied_on_paused_current_thread");
                    }
                    let after_root = seat.maintenance().job_root().await.unwrap();
                    let key = (root_id, format!("{:?}", request.job));
                    if let Some((prev_pass, prev_after_root)) = applied_at_root.insert(key, (pass, after_root)) {
                        let head = seat.maintenance().applied_head().await.unwrap();
                        let table = match &request.job {
                            rtdb_maintenance::jobs::JobKind::Compaction { table, .. }
                            | rtdb_maintenance::jobs::JobKind::Artefact { table, .. }
                            | rtdb_maintenance::jobs::JobKind::ColdOffload { table }
                            | rtdb_maintenance::jobs::JobKind::ColdErasure { table, .. } => table,
                            rtdb_maintenance::jobs::JobKind::Sections { key, .. }
                            | rtdb_maintenance::jobs::JobKind::ColdSections { key, .. } => &key.table,
                        };
                        let tries = head.catalog().tries(table).await;
                        panic!(
                            "seed {}: {label} maintenance loop re-applied identical job {:?} at unchanged root {:?} (prev_pass={prev_pass}, pass={pass}, prev_after_root={prev_after_root:?}, after_root={after_root:?}, head_cut={:?}, tries={tries:?})!",
                            self.seed, request.job, root_id, head.cut()
                        );
                    }
                    // If applying this job advanced the root, re-plan immediately instead of building
                    // remaining jobs against a stale root/ledger (avoiding O(N^2) LedgerOvertaken builds).
                    if after_root.map(|r| (r.through, r.digest)) != Some(root_id) {
                        continue 'plan;
                    }
                } else if decision.is_none() && applied {
                    continue 'plan;
                }
            }
            if !applied {
                return;
            }
        }
        panic!("seed {}: {label} compact_traced exceeded 256 passes!", self.seed);
    }

    async fn flush_checked(&self, label: &str) {
        self.sync_keeper_clock();
        let mut retries = 0;
        let mut coverage_retries = 0;
        loop {
            match self.placed.seat(DB).maintenance().retained_root(None).await {
                Ok(_) => return,
                Err(error)
                    if coverage_retries < 2
                        && error.code == rtdb_fold_persisted::errors::BASIS_RETIRED
                        && error.message.as_deref() == Some("No retained root covers the requested position") =>
                {
                    // With `due_reporter: None`, a transient `cover_unrooted` race leaves a restarted
                    // writer's opened root withheld; settle erasures and retry so a fresh root covers it.
                    self.run_erasure_and_reclaim().await;
                    self.sync_keeper_clock();
                    coverage_retries += 1;
                }
                Err(error) if retries < WRITER_RETRIES && transient_writer_error(&error) => {
                    self.retry_writer(retries).await;
                    retries += 1;
                }
                Err(error) => {
                    let db_id = self.placed.database_id(DB);
                    let reg = rtdb_reclaim_ledger::collection::CollectionRecords::new(
                        self.placed.cell.logs().storage().store().as_ref(),
                    )
                    .read_root_register(db_id)
                    .await;
                    let job_root = self.placed.seat(DB).maintenance().job_root().await;
                    panic!(
                        "seed {}: flush({label}) retained_root(None) failed: {error:?}\nroot_register={reg:?}\njob_root={job_root:?}\n(replay: RTDB_SIM_MODEL_SEED={})",
                        self.seed, self.seed
                    );
                }
            }
        }
    }

    async fn run_erasure_and_reclaim(&self) {
        self.sync_keeper_clock();
        let db_id = self.placed.database_id(DB);
        let collector = self.placed.cell.collector();
        let res = collector.run_erasures(db_id).await;
        if std::env::var_os("RTDB_SIM_VERBOSE").is_some() {
            eprintln!("[sim_model seed={}] run_erasures -> {res:?}", self.seed);
        }
        match res {
            // Edge RT-E7 (18-ledger.md): two erase positions settled by one pass share the database keyring, so the second
            // swap is retried above the first's closed swap generation (RTDB #14).
            Ok(settled) if settled.len() >= 2 => {
                self.reached("erase_pass_settled_two_positions");
                self.reached("erasure_swap_floor_retried");
            }
            Ok(_) => {}
            // `Always` for RT-E7: a closed swap generation is retried above its floor inside the pass and never surfaces;
            // a pass that ends on it is the wedge of consecutive erasures.
            Err(error) if error.code == rtdb_blob::error::SWAP_GENERATION_CLOSED => panic!(
                "seed {}: an erasure pass ended on a closed swap generation instead of retrying above it (RTDB #14): {error}\n(replay: RTDB_SIM_MODEL_SEED={})",
                self.seed, self.seed
            ),
            Err(_) => {}
        }
    }

    /// Records that this seed crossed the boundary ledger edge `edge`.
    fn reached(&self, edge: &'static str) {
        self.edges.lock().unwrap().insert(edge);
    }

    /// The roots the database's root register holds pending (a root registered before its erase jobs ran or were armed:
    /// "withheld"), or zero where the register does not read.
    async fn withheld_roots(&self) -> usize {
        rtdb_reclaim_ledger::collection::CollectionRecords::new(self.placed.cell.store().as_ref())
            .read_root_register(self.placed.database_id(DB))
            .await
            .ok()
            .flatten()
            .map_or(0, |register| register.pending().len())
    }

    /// Judges what the run has done to storage so far by `support/storage_law.rs`. `quiescent` adds the collection
    /// audit, which only a run with no writer mid-upload can judge.
    async fn judge_storage(&self, phase: &str, quiescent: bool) {
        let cell = &self.placed.cell;
        shrink::observe("storage", 0, phase);
        let incidents = cell.take_incidents();
        let recorded: Vec<storage_law::ErasureIncident<'_>> = incidents
            .iter()
            .map(|incident| storage_law::ErasureIncident { kind: incident.kind, detail: incident.detail.as_str() })
            .collect();
        self.verdict(phase, storage_law::physical_erasure_deadlines(&recorded, &DEADLINE_MISSED));
        self.verdict(
            phase,
            storage_law::bounded_resources("cell memory", cell.memory.peak_bytes(), cell.memory.limit_bytes()),
        );
        let sample = self.keyring_sample(phase).await;
        let multiple_live_sealers = sample.multiple_live_sealers();
        let verdict = self.keyrings.lock().unwrap().1.observe(sample);
        self.verdict(phase, verdict);
        if multiple_live_sealers {
            self.reached("units_sealed_under_two_keyrings_judged");
        }
        self.judge_time(phase).await;
        if quiescent {
            let audit = cell
                .audit(self.placed.database_id(DB))
                .await
                .unwrap_or_else(|error| panic!("seed {} [{phase}]: the collection audit does not read: {error}", self.seed));
            let audit = storage_law::CollectionAudit {
                strays: audit.strays.iter().map(|key| key.as_str().to_owned()).collect(),
                readable: audit.unreadable.is_empty(),
            };
            self.verdict(phase, storage_law::reclamation_progress(&audit));
        }
    }

    /// Takes one keeper-witnessed interval for the database and judges the probe's deadlines against it by
    /// `storage_law::DeadlineProbe` (`RTDB.System.Sim.timeWatch`): the production judgement
    /// (`rtdb_log::WitnessedDeadline::judge`) of the fresh witness, and the rule over the witness accumulated so far.
    /// True time is the keepers' manual clock, which `sync_keeper_clock` holds at `[t, t + 1]`: the round began no
    /// earlier than the reading before it and ended no later than one past the reading after it. A round that does not
    /// complete is not judged.
    ///
    /// The same witness drives `storage_law::LeaseProbe` (`RTDB.System.Sim.leaseWatch`): a lease granted on the first
    /// witness is judged by the holder's production rule (the generation lease's `rtdb_value::lapse::before` at the
    /// witnessed upper bound) and the granter's (`WitnessedDeadline::judge` is `Past`), with this process's own clock
    /// (`started.elapsed()`, which runs at its own rate and is never synchronised to the keepers) recorded as the host
    /// reading no rule may read, and every restart judged as a reboot that forgets the ceiling (`World::restart`). A
    /// host-monotonic holder (the head lease's rule, `storage_law::head_lease_rule`) sent at the first judgement after
    /// each reboot is judged on a count that runs slow against the keeper clock, within its X-5 rate bound
    /// (`Logkeeper.Lease.monotonic_use_precedes_end`).
    async fn judge_time(&self, phase: &str) {
        let begun = self.keeper_clock_us.load(Ordering::SeqCst);
        let Ok(witness) = self.placed.cell.keeper_time(self.placed.database_id(DB)).witness().await else { return };
        let decided_at = self.keeper_clock_us.load(Ordering::SeqCst).saturating_add(1);
        let host = i64::try_from(self.started.elapsed().as_micros()).unwrap_or(i64::MAX);
        let verdict = self.time.lock().unwrap().observe(
            phase,
            witness.lower().0,
            witness.upper().0,
            begun,
            decided_at,
            |deadline| rtdb_log::WitnessedDeadline::from_micros(deadline).judge(witness),
        );
        self.verdict(phase, verdict);
        let verdict = self.lease.lock().unwrap().observe(
            phase,
            "generation",
            witness.lower().0,
            witness.upper().0,
            host,
            begun,
            decided_at,
            |fence| rtdb_value::lapse::before(Timestamp(fence), witness.witnessed_upper()),
            |fence| rtdb_log::WitnessedDeadline::from_micros(fence).judge(witness) == logkeeper_contract::DeadlineVerdict::Past,
        );
        self.verdict(phase, verdict);
        let verdict = self.lease.lock().unwrap().observe(
            phase,
            "pin",
            witness.lower().0,
            witness.upper().0,
            host,
            begun,
            decided_at,
            |fence| rtdb_value::lapse::before(Timestamp(fence), witness.witnessed_upper()),
            |fence| {
                let settling = rtdb_history::history_pin::PinSettling {
                    request: [0; 32],
                    on: rtdb_history::history_pin::SettlesOn::Refusal,
                    fence: Timestamp(fence),
                };
                rtdb_history::history_pin::past_fence(settling, Some(witness.witnessed_lower()))
            },
        );
        self.verdict(phase, verdict);
        let head = |count| storage_law::head_lease_rule(count, storage_law::PROBE_LEASE_US, storage_law::PROBE_RATE_PPM);
        let verdict =
            self.lease.lock().unwrap().observe_monotonic(phase, "head", begun, storage_law::PROBE_LEASE_US, head);
        self.verdict(phase, verdict);
        let holder = |count| {
            rtdb_value::lapse::holder_lease_holds(
                std::time::Duration::from_micros(count),
                std::time::Duration::from_micros(storage_law::PROBE_LEASE_US),
                std::time::Duration::from_micros(storage_law::PROBE_SKEW_US),
                storage_law::PROBE_RATE_PPM,
            )
        };
        let verdict = self.lease.lock().unwrap().observe_monotonic(
            phase,
            "holder",
            begun,
            storage_law::PROBE_LEASE_US - storage_law::PROBE_SKEW_US,
            holder,
        );
        self.verdict(phase, verdict);
    }

    /// Restarts the database and tells the lease oracle its holder rebooted.
    async fn restart(&self) {
        self.placed.restart(DB).await;
        self.restarted().await;
    }

    /// Restarts the database with the build that `change` leaves, which runs after the old writer ended.
    async fn restart_changing(&self, change: impl FnOnce()) {
        self.placed.node.detach_local(DB.into()).await.unwrap();
        self.placed.seat(DB).shutdown().await.unwrap();
        change();
        self.placed.attach(DB).await;
        self.restarted().await;
    }

    async fn restarted(&self) {
        self.lease.lock().unwrap().reboot();
        self.trace_cut(true).await;
    }

    /// Records the cut the current writer has applied, and whether a writer opened since the last one.
    async fn trace_cut(&self, reopened: bool) {
        self.recovery
            .observe(reopened, async {
                let head = self.placed.seat(DB).maintenance().applied_head().await.ok()?;
                Some(head.cut().basis.version.0)
            })
            .await;
    }

    async fn reattach_if_stepped_down(&self) {
        if !self.placed.seat(DB).handle().is_writer().await {
            self.sync_keeper_clock();
            self.restart().await;
        }
    }

    async fn retry_writer(&self, attempt: u64) {
        writer_backoff(attempt).await;
        self.sync_keeper_clock();
        self.reattach_if_stepped_down().await;
    }

    /// Collection passes over the quiescent database after every lease has passed, until one deletes nothing and owes
    /// nothing or `PASSES` have run: what `storage_law::reclamation_liveness` judges.
    async fn collect_to_quiescence(&self, phase: &str) -> Vec<(usize, usize)> {
        const PASSES: usize = 4;
        self.placed.cell.past_lease();
        let mut passes = Vec::new();
        for _ in 0..PASSES {
            self.sync_keeper_clock();
            let collected = self
                .placed
                .cell
                .collect(self.placed.database_id(DB))
                .await
                .unwrap_or_else(|error| panic!("seed {} [{phase}]: a collection pass failed: {error}", self.seed));
            passes.push((collected.deleted, collected.pending));
            if (collected.deleted, collected.pending) == (0, 0) {
                break;
            }
        }
        passes
    }

    /// The keyring that seals every stored row unit, and the names every keyring met so far records. A unit or
    /// keyring that does not read is left out of the sample, never judged.
    async fn keyring_sample(&self, phase: &str) -> storage_law::KeyringSample {
        let store = self.placed.cell.store();
        let mut sample = storage_law::KeyringSample { label: phase.to_owned(), ..Default::default() };
        let mut rings = self.keyrings.lock().unwrap().0.clone();
        for unit in self.placed.cell.stored_units().await {
            let Ok(seal) = store.seal_of(&unit).await else { continue };
            rings.insert(seal.ring());
            sample.sealed_by.insert(unit.as_str().to_owned(), format!("{:?}", seal.ring()));
        }
        for ring in &rings {
            // The ring remains in the census for the next sample even when this read fails.
            let _ = sample.read_ring(store.keys(), *ring).await;
        }
        self.keyrings.lock().unwrap().0 = rings;
        sample
    }

    fn verdict(&self, phase: &str, verdict: storage_law::Verdict) {
        if let Err(violation) = verdict {
            panic!("seed {} [{phase}]: {violation}\n(replay: RTDB_SIM_MODEL_SEED={})", self.seed, self.seed);
        }
    }

    async fn balance_at(&self, at: Option<i64>) -> i64 {
        self.sync_keeper_clock();
        let sql = match at {
            None => "SELECT bal FROM acct",
            Some(_) => model_sql().balance_at.as_str(),
        };
        let mut total = 0i64;
        self.read_snapshot_batches(sql, at.as_slice(), &mut None, &mut total, |total| *total = 0, |total, batch| {
            for r in 0..batch.num_rows() {
                *total += col_int(batch, 0, r);
            }
        }).await;
        total
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Steps {
    Fixed,
    Brisk,
    Deep,
}

impl Steps {
    fn for_sweep(seed: u64, adaptive: bool, pinned: bool) -> Self {
        if pinned || !adaptive {
            return Self::Fixed;
        }
        // Select one slot per block independently of the five workload profiles and worker order.
        if seed % 5 == Rng::new(seed / 5, 0xD33F).below(5) { Self::Deep } else { Self::Brisk }
    }

    fn plan(self, seed: u64) -> Plan {
        let mut plan = Plan::for_seed(seed);
        match self {
            Self::Fixed => {}
            Self::Brisk => {
                plan.ops_per_client = plan.ops_per_client.div_ceil(2);
                plan.maintenance_steps = plan.maintenance_steps.div_ceil(2);
            }
            Self::Deep => {
                plan.ops_per_client += plan.ops_per_client / 2;
                plan.maintenance_steps += plan.maintenance_steps / 2;
                plan.erase_per_mille = plan.erase_per_mille.max(120);
                plan.reclaim_per_mille = plan.reclaim_per_mille.max(300);
            }
        }
        plan
    }
}

struct Plan {
    profile: &'static str,
    clients: u64,
    ops_per_client: u64,
    maintenance_steps: u64,
    key_space: i64,
    erase_per_mille: u64,
    rollback_per_mille: u64,
    restart_per_mille: u64,
    reclaim_per_mille: u64,
    park_wake_per_mille: u64,
}

impl Plan {
    fn for_seed(seed: u64) -> Self {
        let mut rng = Rng::new(seed, 0xF1A2);
        match seed % 5 {
            0 => Self {
                profile: "balanced",
                clients: 2 + rng.below(3),
                ops_per_client: 12 + rng.below(18),
                maintenance_steps: 4 + rng.below(7),
                key_space: KEYS,
                erase_per_mille: 30 + rng.below(50),
                rollback_per_mille: 80,
                restart_per_mille: 200 + rng.below(250),
                reclaim_per_mille: 180,
                park_wake_per_mille: 80,
            },
            1 => Self {
                profile: "hot-contention",
                clients: 3 + rng.below(3),
                ops_per_client: 14 + rng.below(18),
                maintenance_steps: 5 + rng.below(6),
                key_space: 2,
                erase_per_mille: 20 + rng.below(40),
                rollback_per_mille: 100,
                restart_per_mille: 300 + rng.below(220),
                reclaim_per_mille: 150,
                park_wake_per_mille: 60,
            },
            2 => Self {
                profile: "erase-reclaim-storm",
                clients: 2 + rng.below(3),
                ops_per_client: 12 + rng.below(16),
                maintenance_steps: 6 + rng.below(7),
                key_space: KEYS,
                erase_per_mille: 120 + rng.below(120),
                rollback_per_mille: 60,
                restart_per_mille: 220 + rng.below(180),
                reclaim_per_mille: 350,
                park_wake_per_mille: 80,
            },
            3 => Self {
                profile: "index-history-churn",
                clients: 2 + rng.below(3),
                ops_per_client: 16 + rng.below(18),
                maintenance_steps: 5 + rng.below(7),
                key_space: KEYS,
                erase_per_mille: 40 + rng.below(60),
                rollback_per_mille: 120,
                restart_per_mille: 150 + rng.below(220),
                reclaim_per_mille: 220,
                park_wake_per_mille: 80,
            },
            _ => Self {
                profile: "park-wake-boundary",
                clients: 2 + rng.below(3),
                ops_per_client: 12 + rng.below(16),
                maintenance_steps: 6 + rng.below(6),
                key_space: KEYS,
                erase_per_mille: 40 + rng.below(50),
                rollback_per_mille: 80,
                restart_per_mille: 150 + rng.below(150),
                reclaim_per_mille: 150,
                park_wake_per_mille: 320,
            },
        }
    }
}

fn next_op(rng: &mut Rng, actor: &str, seq: u64, plan: &Plan) -> Op {
    let key = 1 + rng.below(plan.key_space as u64) as i64;
    let tag = format!("{actor}-{seq}");
    if rng.chance(plan.erase_per_mille) {
        return Op::Erase { key };
    }
    if rng.chance(plan.rollback_per_mille) {
        return Op::RollbackInsert { key, tag: format!("rb-{tag}") };
    }
    match rng.below(12) {
        0..=2 => Op::Insert { key, tag },
        3..=6 => Op::Increment { key, tag },
        7 => Op::Delete { key },
        8..=9 => {
            let from = 1 + rng.below(ACCOUNTS as u64) as i64;
            let to = 1 + (from + rng.below(ACCOUNTS as u64 - 1) as i64) % ACCOUNTS;
            Op::Transfer { from, to, amount: 1 + rng.below(7) as i64 }
        }
        _ => {
            let from = 1 + rng.below(ACCOUNTS as u64) as i64;
            let to = 1 + (from + rng.below(ACCOUNTS as u64 - 1) as i64) % ACCOUNTS;
            Op::InteractiveTransfer { from, to, amount: 1 + rng.below(5) as i64 }
        }
    }
}

async fn setup(world: &World, journal: &Mutex<Journal>) {
    let ddl = [
        ("ordered-index", "CREATE INDEX docs_n ON docs (n, _id)"),
        ("search-index", "CREATE SEARCH INDEX docs_body ON docs (body)"),
        ("acct-seed", model_sql().accounts.as_str()),
    ];
    let mut session = world.session().await.unwrap();
    for (label, sql) in ddl {
        world.sync_keeper_clock();
        let result = session
            .state_mut()
            .execute_tx(vec![TxOp::sql(sql.to_owned(), None)], AutonomousTxOptions::default())
            .await
            .unwrap_or_else(|error| panic!("seed {}: setup `{sql}` failed: {error:?}", world.seed));
        assert!(result.committed(), "seed {}: setup `{sql}` aborted: {:?}", world.seed, result.error());
        if label == "acct-seed" {
            journal.lock().unwrap().acct_setup_at = Some(result.tx_key().system_time.0);
        }
    }
    let boot_op = Op::Insert { key: 1, tag: "setup-1".to_owned() };
    let boot_outcome = world.execute(&boot_op).await;
    assert!(
        matches!(boot_outcome, Outcome::Committed(_)),
        "seed {}: setup docs boot insert failed: {boot_outcome:?}",
        world.seed
    );
    journal.lock().unwrap().attempts.push(Attempt { actor: "setup".into(), op: boot_op, outcome: boot_outcome });
    journal.lock().unwrap().balances.push(("setup".into(), None, world.balance_at(None).await));
}

async fn client(world: Arc<World>, journal: Arc<Mutex<Journal>>, plan: Arc<Plan>, id: u64, mask: shrink::Mask) {
    let verbose = std::env::var_os("RTDB_SIM_VERBOSE").is_some();
    let actor = format!("c{id}");
    let mut rng = Rng::new(world.seed, id + 1);
    for seq in 0..plan.ops_per_client {
        let op = next_op(&mut rng, &actor, seq, &plan);
        // Draw the whole step even when masked so later operations keep their original IDs and inputs.
        let read = rng.chance(250);
        let balance_check = rng.chance(250);
        let yield_after = rng.chance(300);
        if !mask.keeps(seq * plan.clients + id) {
            continue;
        }
        if verbose { eprintln!("[sim_model seed={}] {actor} seq={seq} start {op:?}", world.seed); }
        shrink::observe("client", id, (seq, &op));
        let outcomes = world.settle(&op).await;
        shrink::observe("outcome", id, (seq, &outcomes));
        for outcome in outcomes {
            if verbose { eprintln!("[sim_model seed={}] {actor} seq={seq} outcome={outcome:?}", world.seed); }
            journal.lock().unwrap().attempts.push(Attempt { actor: actor.clone(), op: op.clone(), outcome });
        }
        if read {
            shrink::observe_bytes("read", id, &seq.to_le_bytes());
            let rows = world.rows_at(None).await;
            shrink::observe("rows", id, (seq, &rows));
            journal.lock().unwrap().reads.push((format!("{actor}-{seq}"), None, rows));
        }
        if balance_check {
            shrink::observe_bytes("balance", id, &seq.to_le_bytes());
            let balance = world.balance_at(None).await;
            shrink::observe("balance result", id, (seq, &balance));
            journal.lock().unwrap().balances.push((format!("{actor}-{seq}"), None, balance));
        }
        if yield_after {
            tokio::task::yield_now().await;
        }
    }
}

/// Eight slots are coprime to the five client workloads. Every contiguous
/// twenty-seed window schedules each stressor at least twice, independently
/// of sharding, trial masks and the adaptive step budget.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SwarmProfile {
    Regression,
    Fork,
    Cold,
    Compaction,
    Disk,
    Recovery,
    History,
}

impl SwarmProfile {
    fn for_seed(seed: u64) -> Self {
        const ROTATION: [SwarmProfile; 8] = {
            use SwarmProfile::*;
            [Fork, Cold, Compaction, Disk, Recovery, History, History, Disk]
        };
        ROTATION[(seed % ROTATION.len() as u64) as usize]
    }

    fn cold(self, seed: u64) -> bool {
        self == Self::Cold || (self == Self::Regression && seed % 3 == 1)
    }

    fn fork(self, seed: u64) -> bool {
        self == Self::Fork || (self == Self::Regression && seed % 3 == 0)
    }

    fn tune(self, plan: &mut Plan) {
        match self {
            Self::Regression | Self::Disk => {}
            Self::Compaction => {
                plan.maintenance_steps = plan.maintenance_steps.max(6);
                plan.reclaim_per_mille = 500;
                plan.erase_per_mille = plan.erase_per_mille.max(150);
            }
            Self::Recovery => {
                plan.maintenance_steps = plan.maintenance_steps.max(6);
                plan.restart_per_mille = 500;
                plan.park_wake_per_mille = 400;
            }
            Self::Fork | Self::Cold | Self::History => {
                plan.maintenance_steps = plan.maintenance_steps.div_ceil(2);
            }
        }
    }
}

async fn maintenance(world: Arc<World>, plan: Arc<Plan>, swarm: SwarmProfile) -> Vec<String> {
    let verbose = std::env::var_os("RTDB_SIM_VERBOSE").is_some();
    let mut rng = Rng::new(world.seed, 0x3A1E);
    let mut steps = Vec::new();
    for step_idx in 0..plan.maintenance_steps {
        let mut withheld = 0;
        for _ in 0..rng.below(4) {
            tokio::task::yield_now().await;
        }
        tokio::time::sleep(Duration::from_millis(rng.below(15))).await;
        world.sync_keeper_clock();
        let roll = rng.below(1000);
        // Reserve opportunities for the rare seams even on brisk trials.
        // Only observed outcomes below count towards coverage.
        let roll = match (swarm, step_idx) {
            (SwarmProfile::Recovery, 0) => 0,
            (SwarmProfile::Recovery, 1) => plan.restart_per_mille,
            (SwarmProfile::Compaction, 1 | 3) => plan.restart_per_mille + plan.park_wake_per_mille,
            _ => roll,
        };
        match roll {
            roll if roll < plan.restart_per_mille => {
                // Race a flush with restart on ~35% of restart steps so a pending root in the root
                // register crosses a crash/restart boundary (edge RT-E1).
                let raced_flush = if rng.chance(350) || swarm == SwarmProfile::Recovery {
                    let seat = world.placed.seat(DB);
                    let handle = tokio::spawn(async move {
                        let _ = seat.maintenance().retained_root(None).await;
                    });
                    for _ in 0..64 {
                        tokio::task::yield_now().await;
                        if handle.is_finished() || world.withheld_roots().await > 0 {
                            break;
                        }
                    }
                    Some(handle)
                } else {
                    None
                };
                withheld = world.withheld_roots().await;
                if verbose { eprintln!("[sim_model seed={}] maint#{step_idx} restart start (withheld={withheld})", world.seed); }
                world.restart().await;
                if let Some(handle) = raced_flush {
                    handle.abort();
                    let _ = handle.await;
                }
                if verbose { eprintln!("[sim_model seed={}] maint#{step_idx} restart done", world.seed); }
                steps.push("restart".into());
            }
            roll if roll < plan.restart_per_mille + plan.park_wake_per_mille => {
                if verbose { eprintln!("[sim_model seed={}] maint#{step_idx} park-wake start", world.seed); }
                world.run_erasure_and_reclaim().await;
                world.sync_keeper_clock();
                withheld = world.withheld_roots().await;
                let seat = world.placed.seat(DB);
                match seat.maintenance().park_cold().await {
                    Ok(parked) => {
                        assert!(matches!(parked.value, logkeeper_contract::Head::Sealed { .. }));
                        world.placed.node.detach_local(DB.into()).await.unwrap();
                        seat.shutdown().await.unwrap();
                        world.placed.attach(DB).await;
                        world.trace_cut(true).await;
                        if rng.chance(500) || swarm == SwarmProfile::Recovery {
                            // Immediate failover after cold wake exercises empty-wake boundary cut + republish.
                            world.restart().await;
                            steps.push("park-empty-wake-failover".into());
                        } else {
                            steps.push("park-wake".into());
                        }
                    }
                    Err(_) => {
                        world.restart().await;
                        steps.push("park-fallback-restart".into());
                    }
                }
            }
            _ if matches!(swarm, SwarmProfile::History | SwarmProfile::Fork | SwarmProfile::Cold) => {
                world.run_erasure_and_reclaim().await;
                steps.push("reclaim".into());
            }
            roll if roll < plan.restart_per_mille + plan.park_wake_per_mille + plan.reclaim_per_mille => {
                if verbose { eprintln!("[sim_model seed={}] maint#{step_idx} flush start", world.seed); }
                world.flush_checked(&format!("maint#{step_idx}-reclaim")).await;
                if verbose { eprintln!("[sim_model seed={}] maint#{step_idx} compact start", world.seed); }
                world.compact_traced(&format!("maint#{step_idx}")).await;
                if verbose { eprintln!("[sim_model seed={}] maint#{step_idx} reclaim start", world.seed); }
                world.run_erasure_and_reclaim().await;
                if verbose { eprintln!("[sim_model seed={}] maint#{step_idx} flush+compact+reclaim done", world.seed); }
                steps.push("flush+compact+reclaim".into());
            }
            roll if roll < 820 => {
                if verbose { eprintln!("[sim_model seed={}] maint#{step_idx} flush start", world.seed); }
                world.flush_checked(&format!("maint#{step_idx}-flush")).await;
                if verbose { eprintln!("[sim_model seed={}] maint#{step_idx} flush done", world.seed); }
                steps.push("flush".into());
            }
            _ => {
                if verbose { eprintln!("[sim_model seed={}] maint#{step_idx} flush+compact start", world.seed); }
                world.flush_checked(&format!("maint#{step_idx}-compact")).await;
                world.compact_traced(&format!("maint#{step_idx}-compact")).await;
                if verbose { eprintln!("[sim_model seed={}] maint#{step_idx} flush+compact done", world.seed); }
                steps.push("flush+compact".into());
            }
        }
        world.judge_storage(&format!("maint#{step_idx}"), false).await;
        if withheld > 0 {
            // Edge RT-E1 (18-ledger.md): a root the register held pending crossed a restart or a park and wake, and the
            // history and storage laws held after it (seam 1: withheld root, crash, retirement merge).
            world.reached("withheld_root_crossed_restart");
        }
    }
    steps
}

/// Judges every observation in `journal` against `history`, the database's own account of every version.
/// Judges one phase's journal against the database's own history by `RTDB.System.Sim.HostHistory`
/// (`support/history_law.rs`).
fn judge(seed: u64, journal: &Journal, history: &[Version], phase: &str) {
    let attempts: Vec<history_law::Attempt> = journal.attempts.iter().map(Attempt::law).collect();
    let law = history_law::History {
        attempts: &attempts,
        versions: history,
        reads: journal
            .reads
            .iter()
            .map(|(label, cut, rows)| history_law::Read { label: label.as_str(), cut: *cut, rows: rows.as_slice() })
            .collect(),
        balances: journal
            .balances
            .iter()
            .map(|(label, cut, total)| history_law::Balance { label: label.as_str(), cut: *cut, total: *total })
            .collect(),
        opening_total: ACCOUNTS * OPENING_BALANCE,
    };
    if let Err(violation) = law.judge() {
        shrink::observe("history", 0, (journal, history));
        panic!("seed {seed} [{phase}]: {violation}\n(replay: RTDB_SIM_MODEL_SEED={seed})");
    }
}

async fn final_checks(world: &World, journal: &Mutex<Journal>, phase: &str, swarm: SwarmProfile) {
    shrink::observe("final", 0, phase);
    world.trace_cut(false).await;
    // Pins retain their original per-statement admission and cursor schedule.
    // Bulk runs share one quiescent snapshot across the entire phase.
    let mut snapshot = None;
    let bulk = swarm != SwarmProfile::Regression;
    let history = if bulk { world.history_in(&mut snapshot).await } else { world.history().await };
    let current = if bulk { world.rows_at_in(None, &mut snapshot).await } else { world.rows_at(None).await };
    if let Err(violation) = history_law::current_is_open(&history, &current) {
        shrink::observe("open", 0, (&history, &current));
        panic!("seed {} [{phase}]: {violation}", world.seed);
    }
    let by_index = if bulk { world.indexed_order_in(&mut snapshot).await } else { world.indexed_order().await };
    let mut expected: Vec<_> = current.iter().map(|row| (row.id, row.n)).collect();
    expected.sort_unstable_by_key(|&(id, n)| (n, id));
    assert_eq!(by_index, expected, "seed {} [{phase}]: the ordered index read disagrees with the base rows", world.seed);

    // Search index agreement: every live key matches its token, and no deleted/erased key matches.
    if bulk {
        let all_hits = world.search_all_hits(&mut snapshot).await;
        for (idx, key) in (1..=KEYS).enumerate() {
            let expected_hits: Vec<i64> = if current.binary_search_by_key(&key, |row| row.id).is_ok() { vec![key] } else { Vec::new() };
            assert_eq!(
                all_hits[idx], expected_hits,
                "seed {} [{phase}]: search index disagrees with base table for _id {key}",
                world.seed
            );
        }
    } else {
        for (key, sql) in (1..=KEYS).zip(&model_sql().search) {
            let hits = world.search_hits(sql).await;
            let expected_hits: Vec<i64> = if current.binary_search_by_key(&key, |row| row.id).is_ok() { vec![key] } else { Vec::new() };
            assert_eq!(
                hits, expected_hits,
                "seed {} [{phase}]: search index disagrees with base table for _id {key}",
                world.seed
            );
        }
    }

    // Sample cuts at every version boundary and between them.
    let mut cuts: BTreeSet<i64> = BTreeSet::new();
    for version in &history {
        cuts.insert(version.from);
        cuts.insert(version.from - 1);
        if let Some(to) = version.to {
            cuts.insert(to);
            cuts.insert(to - 1);
        }
    }
    let acct_setup_at = {
        let guard = journal.lock().unwrap();
        cuts.extend(guard.attempts.iter().filter_map(|a| match a.outcome {
            Outcome::Committed(at) => Some(at.0),
            _ => None,
        }));
        guard.acct_setup_at
    };
    let cuts: Vec<_> = cuts.into_iter().filter(|at| *at > 0).collect();
    for chunk in cuts.chunks(if bulk { CUT_BATCH } else { 1 }) {
        let answers = if bulk {
            world.audit_cuts(chunk, acct_setup_at, &mut snapshot).await
        } else {
            let at = chunk[0];
            let rows = world.rows_at(Some(at)).await;
            let balance = if acct_setup_at.is_some_and(|setup| at >= setup) {
                Some(world.balance_at(Some(at)).await)
            } else {
                None
            };
            vec![CutAnswer { at, rows, balance }]
        };
        let mut guard = journal.lock().unwrap();
        for CutAnswer { at, rows, balance } in answers {
            guard.reads.push((format!("{phase}-asof"), Some(at), rows));
            if let Some(balance) = balance {
                guard.balances.push((format!("{phase}-asof"), Some(at), balance));
            }
        }
    }
    let guard = journal.lock().unwrap();
    judge(world.seed, &guard, &history, phase);
}

/// Deterministic negative control over closed cold Parquet objects referenced by `table`'s
/// offloaded `ColdManifest`s:
/// 1. Directly verifies that bit-flipping the Thrift footer or trailing `PAR1` magic and
///    truncating the footer on the plaintext Parquet bytes are rejected by `ParquetEventFile::from_bytes`.
/// 2. Injects a bit-flip into the sealed cold Parquet object bytes in the provider leaf and
///    asserts the SQL cold read fails closed (zero silent corrupt rows ever returned).
/// 3. Truncates the sealed cold Parquet object's footer/tail in the provider leaf and asserts
///    the SQL cold read fails closed.
/// 4. Restores the exact original sealed bytes in the provider leaf, invalidates caches, and
///    asserts the SQL cold read recovers exact clean rows.
/// Returns the number of closed cold Parquet objects verified.
async fn verify_cold_parquet_corruption_controls(
    world: &World,
    table: &str,
    valid_time_sql: &'static str,
) -> usize {
    let clean_rows = world.rows(valid_time_sql).await.unwrap_or_else(|err| {
        panic!(
            "seed {}: clean cold Parquet read failed before corruption control: {err:?}",
            world.seed
        )
    });
    assert!(
        !clean_rows.is_empty(),
        "seed {}: expected non-empty clean cold Parquet read before corruption control",
        world.seed
    );

    let head = world.placed.head(DB).await;
    let table_ref = rtdb_value::id::TableRef::new("public", table);
    let archive = head.meta.cold_archive(&table_ref).unwrap_or_else(|| {
        panic!(
            "seed {}: expected ColdArchiveRoot for public.{table} before corruption control",
            world.seed
        )
    });

    let mut seen: BTreeSet<rtdb_blob::ObjectKey> = BTreeSet::new();
    let mut parquet_units: Vec<(rtdb_blob::ObjectKey, bytes::Bytes, bytes::Bytes)> = Vec::new();
    for summary in &archive.manifests {
        let manifest = rtdb_catalog::load_cold_manifest(
            world.placed.cell.buffers.as_ref(),
            &summary.manifest_key,
            &world.placed.cell.memory,
        )
        .await
        .unwrap_or_else(|err| {
            panic!(
                "seed {}: failed to load ColdManifest {}: {err:?}",
                world.seed, summary.manifest_key
            )
        });
        for entry in &manifest.entries {
            if !seen.insert(entry.data_key.clone()) {
                continue;
            }
            let plaintext = world
                .placed
                .cell
                .store()
                .read_source(rtdb_unit_store::page_view::UnitSource::Unit(&entry.data_key), None)
                .await
                .unwrap_or_else(|err| {
                    panic!(
                        "seed {}: failed to read cold unit {}: {err:?}",
                        world.seed, entry.data_key
                    )
                });
            if plaintext.len() >= 12 && &plaintext[..4] == b"PAR1" {
                let sealed = world.placed.cell.read_unit_leaf_bytes(&entry.data_key).await;
                parquet_units.push((entry.data_key.clone(), sealed, plaintext));
            }
        }
    }
    assert!(
        !parquet_units.is_empty(),
        "seed {}: expected at least one closed cold Parquet object in public.{table}'s ColdManifest",
        world.seed
    );

    // Control 1: Plaintext Parquet decoder rejects Thrift-footer corruption, trailing magic
    // bit-flip, and truncated footers independent of storage AEAD sealing.
    for (key, _, plaintext) in &parquet_units {
        let n = plaintext.len();
        assert_eq!(
            &plaintext[n - 4..],
            b"PAR1",
            "seed {}: cold Parquet object {key} missing trailing PAR1 magic",
            world.seed
        );
        let footer_len = u32::from_le_bytes(plaintext[n - 8..n - 4].try_into().unwrap()) as usize;
        assert!(
            footer_len > 0 && n >= 8 + footer_len + 4,
            "seed {}: cold Parquet object {key} has invalid footer length {footer_len} (len={n})",
            world.seed
        );

        let mut bad_footer = plaintext.to_vec();
        bad_footer[n - 8 - footer_len..n - 8].fill(0xFF);
        assert!(
            rtdb_format::parquet::ParquetEventFile::from_bytes(bytes::Bytes::from(bad_footer)).is_err(),
            "seed {}: Parquet decoder accepted corrupted Thrift footer for {key}",
            world.seed
        );

        let mut bad_magic = plaintext.to_vec();
        bad_magic[n - 1] ^= 0x5A;
        assert!(
            rtdb_format::parquet::ParquetEventFile::from_bytes(bytes::Bytes::from(bad_magic)).is_err(),
            "seed {}: Parquet decoder accepted bit-flipped trailing PAR1 magic for {key}",
            world.seed
        );

        assert!(
            rtdb_format::parquet::ParquetEventFile::from_bytes(plaintext.slice(..n - 8)).is_err(),
            "seed {}: Parquet decoder accepted 8-byte truncated footer for {key}",
            world.seed
        );
        assert!(
            rtdb_format::parquet::ParquetEventFile::from_bytes(plaintext.slice(..n - 1)).is_err(),
            "seed {}: Parquet decoder accepted 1-byte truncated trailing magic for {key}",
            world.seed
        );
    }

    // Control 2: Inject a bit-flip into the sealed cold Parquet object bytes in object storage
    // and assert the cold SQL query fails closed (zero silent corrupt rows ever returned).
    for (key, sealed, _) in &parquet_units {
        let mut flipped = sealed.to_vec();
        assert!(
            !flipped.is_empty(),
            "seed {}: sealed cold Parquet object {key} is empty",
            world.seed
        );
        let mid = flipped.len() / 2;
        flipped[mid] ^= 0x5A;
        world
            .placed
            .cell
            .overwrite_unit_leaf_bytes(key, bytes::Bytes::from(flipped))
            .await;
    }
    let bitflip_res = world.rows(valid_time_sql).await;
    assert!(
        bitflip_res.is_err(),
        "seed {}: cold Parquet read MUST fail closed on bit-flipped sealed object bytes, got {bitflip_res:?}",
        world.seed
    );

    // Control 3: Truncate the sealed cold Parquet object's footer/tail bytes in object storage
    // and assert the cold SQL query fails closed.
    for (key, sealed, _) in &parquet_units {
        let trunc_len = sealed.len().saturating_sub(8);
        world
            .placed
            .cell
            .overwrite_unit_leaf_bytes(key, sealed.slice(..trunc_len))
            .await;
    }
    let truncated_res = world.rows(valid_time_sql).await;
    assert!(
        truncated_res.is_err(),
        "seed {}: cold Parquet read MUST fail closed on truncated cold Parquet object/footer, got {truncated_res:?}",
        world.seed
    );

    // Control 4: Restore exact original sealed bytes and assert the clean cold read recovers.
    for (key, sealed, _) in &parquet_units {
        world.placed.cell.overwrite_unit_leaf_bytes(key, sealed.clone()).await;
    }
    let restored_rows = world.rows(valid_time_sql).await.unwrap_or_else(|err| {
        panic!(
            "seed {}: cold Parquet read failed after restoring clean bytes: {err:?}",
            world.seed
        )
    });
    assert_eq!(
        restored_rows, clean_rows,
        "seed {}: restored cold Parquet read disagreed with clean baseline",
        world.seed
    );

    parquet_units.len()
}

/// Submits typed batches over one table, with flushes and restarts between them, and compares the rows before and after each
/// restart at the last commit. A restart can change the build, and the last batch is always one that this build finds from the
/// other. A binding, a hold, a fence and a counter are always among the batches. After every restart the head holds the fence
/// and the counters of the actor as the batches left them. A fork alone has evidence of a descendant, so
/// `transact/tests/pairs.rs` covers the batches that need it.
async fn typed_batches(world: &World) {
    use batches::{ACTOR, Batch, Batches, FENCE, Feature, possible};
    use rtdb_index::projection::OtherBuild;
    use rtdb_typed::{erase::binding, submit::{Alternative, Evidence, Mutation, Submit}};
    use rtdb_value::{coord::{DatabaseId, LogId}, scope::DecisionScope, retry_identity::RetryIdentity};

    const QUARTER: i64 = 5_000;
    const ROWS: &str = "SELECT _id, amount, note FROM app.pairs FOR SYSTEM_TIME AS OF $1 FOR VALID_TIME ALL";

    /// Submits `ops` under one retry key until the writer answers, and says when they applied.
    async fn submit(world: &World, key: u64, ops: Vec<Mutation>, alternative: Option<Alternative>) -> Option<i64> {
        let submit = Submit {
            fence_lineage: Batches::fence_lineage(&ops), blinding: None,
            database_id: LogId::of(DatabaseId::from(world.placed.database_id(DB))).bytes(),
            retry_key: RetryIdentity::perpetual(key.to_be_bytes().repeat(2)).unwrap(),
            guards: Vec::new(), ops, alternative, within: None,
        };
        let mut last = None;
        for attempt in 0..WRITER_RETRIES {
            world.sync_keeper_clock();
            let handle = Arc::clone(world.placed.seat(DB).handle());
            let answer = async {
                let epoch = handle.adapter_writer().await?.epoch;
                let options = rtdb_tx::adapter::AdapterSubmitOptions { fence_actor: Some(ACTOR), ..Default::default() };
                handle.adapter_submit_ordered(
                    epoch, [7; 32], submit.clone(), None, DecisionScope::unrestricted(), Default::default(), None, options,
                    Default::default(), None, None, None,
                ).await
            };
            match answer.await {
                Ok((receipt, _)) => {
                    return matches!(receipt.adapter, Some(Evidence::Applied { .. })).then_some(receipt.system_time.0);
                }
                Err(error) if error.code == rtdb_tx::errors::ERASE_STAMP_PENDING => {
                    if let Some(wait) = error.retry_after() {
                        tokio::time::sleep(wait.saturating_add(Duration::from_millis(1))).await;
                        world.sync_keeper_clock();
                    } else {
                        world.placed.cell.pass_writes();
                    }
                    last = Some(error);
                    continue;
                }
                Err(error) => last = Some(error),
            }
            world.retry_writer(attempt).await;
        }
        panic!("seed {}: the writer never answered a typed batch: {last:?}", world.seed)
    }

    async fn rows(world: &World, at: i64) -> Option<Vec<String>> {
        // A batch can define the table again, so no plan is kept.
        world.reads.lock().unwrap().remove(ROWS);
        let mut last = None;
        const ATTEMPTS: u64 = 27;
        for attempt in 0..ATTEMPTS {
            let mut rows = Vec::new();
            let mut snapshot = None;
            match world.snapshot_batches(ROWS, &[at], &mut snapshot, |batch| {
                let schema = batch.schema_ref();
                for row in 0..batch.num_rows() {
                    let values: Vec<Value> = schema
                        .fields()
                        .iter()
                        .enumerate()
                        .map(|(column, field)| read_value(field, batch.column(column).as_ref(), row).unwrap())
                        .collect();
                    rows.push(format!("{values:?}"));
                }
            }).await {
                Ok(()) => {
                    rows.sort();
                    return Some(rows);
                }
                Err(error) if error.code == rtdb_fold_core::errors::ERASED_ASSERTION => return None,
                Err(error) => {
                    world.check_writer.notify_one();
                    last = Some(error);
                }
            }
            if attempt + 1 < ATTEMPTS {
                tokio::time::sleep(backoff::delay(5, attempt)).await;
                world.sync_keeper_clock();
            }
        }
        panic!("seed {}: read never completed: {ROWS} at [{at}]: {last:?}", world.seed)
    }

    /// A writer opened over the records of `batches`, every change in them has an operation that asks for it, and the head holds
    /// what `all` of them left to the actor.
    async fn replayed(world: &World, all: &Batches, batches: &BTreeSet<Batch>) {
        all.assert_owned(&world.placed.seat(DB).maintenance().applied_head().await.unwrap().meta);
        let unexplained = rtdb_tx::unexplained::totals();
        assert!(unexplained.iter().all(|(_, records)| *records == 0), "seed {}: a replay cannot explain {unexplained:?}", world.seed);
        if !batches.is_empty() { world.reached("typed_batch_replayed"); }
        if batches.contains(&Batch::Bind) { world.reached("typed_binding_replayed"); }
        if batches.contains(&Batch::Hold) { world.reached("typed_hold_replayed"); }
        if batches.contains(&Batch::Fence) { world.reached("typed_fence_replayed"); }
        if batches.contains(&Batch::Count) { world.reached("typed_counter_replayed"); }
    }

    let mut rng = Rng::new(world.seed, 0x7E1D);
    let on = possible(Feature::ALL.into_iter().filter(|_| rng.chance(500)).collect());
    let mut batches = Batches::over(format!("RTDB_SIM_MODEL_SEED={}", world.seed), on, QUARTER);
    batches.register = true;
    for attempt in 0.. {
        match world.placed.cell.install_fence_lineage(Batches::fence_namespace(), FENCE.lineage).await {
            Ok(()) => break,
            Err(error) => assert!(attempt < WRITER_RETRIES, "seed {}: the fence lineage is never installed: {error:?}", world.seed),
        }
        writer_backoff(attempt).await;
    }
    let mut key = 0x7E1D_0000;
    let mut next_key = || { key += 1; key };
    let mut at = submit(world, next_key(), Batches::define_shared(), None).await.expect("the bindings and the series have their tables");
    let head = world.placed.seat(DB).maintenance().applied_head().await.unwrap();
    let subject = rtdb_tx::typed::placer::place_row(&head, &binding::table(), &Batches::subject_key()).unwrap();
    let rtdb_value::cell::Cell::At(cell) = subject else { panic!("a binding has a cell") };
    batches.cell = cell;

    let mut drawn = vec![Batch::Bind, Batch::Fence, Batch::Hold, Batch::Count];
    for _ in 0..8 {
        let batch = Batch::ALL[rng.below(Batch::ALL.len() as u64) as usize];
        let slot = rng.below(drawn.len() as u64 + 1) as usize;
        if !batch.needs_descendant() { drawn.insert(slot, batch); }
    }
    let draws = drawn.len();
    drawn.push(Batch::Put);
    // What the log holds since the last root.
    let mut replayable = BTreeSet::new();
    // Held while the build with another text analyzer runs.
    let mut other_build = None;
    let mut foreign_root = false;
    for (step, batch) in drawn.into_iter().enumerate() {
        let last = step == draws;
        if last && other_build.is_none() {
            world.restart_changing(|| other_build = Some(OtherBuild::enter())).await;
            replayed(world, &batches, &std::mem::take(&mut replayable)).await;
        }
        if !batches.defined {
            batches.now = at;
            at = submit(world, next_key(), batches.define(), None).await.expect("the features make a table");
            batches.defined = true;
            batches.now = at;
            let rows = batches.refill();
            at = submit(world, next_key(), rows, None).await.unwrap_or(at);
        }
        tokio::time::sleep(Duration::from_micros(rng.below(8 * QUARTER as u64))).await;
        world.sync_keeper_clock();
        batches.now = i64::try_from(world.started.elapsed().as_micros()).unwrap_or(i64::MAX).max(at);
        if batches.applies(batch) {
            let ops = batches.ops(batch);
            let alternative = batches.alternative(batch);
            if let Some(applied) = submit(world, next_key(), ops, alternative).await {
                at = applied;
                batches.applied(batch);
                replayable.insert(batch);
            }
        }
        match rng.below(5) {
            0 | 3 if last => {
                world.flush_checked("typed").await;
                replayable.clear();
                foreign_root = true;
            }
            _ if last => {}
            0 => {
                world.flush_checked("typed").await;
                replayable.clear();
            }
            1 | 2 => {
                let before = if batches.defined { rows(world, at).await } else { None };
                let changes = rng.chance(500);
                world.restart_changing(|| {
                    if changes && other_build.take().is_none() { other_build = Some(OtherBuild::enter()); }
                }).await;
                if batches.defined { assert_eq!(rows(world, at).await, before, "seed {}: a restart changed the rows at {at}", world.seed); }
                replayed(world, &batches, &std::mem::take(&mut replayable)).await;
            }
            _ => {}
        }
    }
    // This build opens over what the other one left, writes, covers it with a root, and opens over that.
    let before = rows(world, at).await;
    world.restart_changing(|| drop(other_build.take())).await;
    assert_eq!(rows(world, at).await, before, "seed {}: another build reads other rows at {at}", world.seed);
    if batches.has(Feature::Text) {
        if replayable.contains(&Batch::Put) { world.reached("typed_log_of_another_build_replayed"); }
        if foreign_root { world.reached("typed_root_of_another_build_opened"); }
    }
    replayed(world, &batches, &replayable).await;
    batches.now = i64::try_from(world.started.elapsed().as_micros()).unwrap_or(i64::MAX).max(at);
    let ops = batches.ops(Batch::Put);
    at = submit(world, next_key(), ops, None).await.unwrap_or(at);
    let before = rows(world, at).await;
    world.flush_checked("typed-final").await;
    world.restart().await;
    assert_eq!(rows(world, at).await, before, "seed {}: a flush changed the rows at {at}", world.seed);
    replayed(world, &batches, &BTreeSet::new()).await;
}

/// Outcome of one `sim_model` seed, including `Sometimes` coverage hits and `BUGGIFY` telemetry.
#[derive(Debug, PartialEq, Eq)]
struct SeedOutcome {
    journal: Journal,
    sometimes_hits: BTreeSet<String>,
    buggify: BuggifyReport,
}

fn run_sweep_seed(seed: u64, steps: Steps, mask: shrink::Mask, pinned: bool) -> SeedOutcome {
    let swarm = if pinned { SwarmProfile::Regression } else { SwarmProfile::for_seed(seed) };
    seed::sweep(seed, pinned, swarm.cold(seed), || run_masked_seed(seed, steps, mask, swarm))
}

fn run_seed(seed: u64, steps: Steps) -> SeedOutcome {
    run_masked_seed(seed, steps, shrink::Mask::All, SwarmProfile::Regression)
}

fn run_masked_seed(seed: u64, steps: Steps, mask: shrink::Mask, swarm: SwarmProfile) -> SeedOutcome {
    let mut plan = steps.plan(seed);
    swarm.tune(&mut plan);
    let plan = Arc::new(plan);
    let verbose = std::env::var_os("RTDB_SIM_VERBOSE").is_some();
    if verbose {
        eprintln!("sim_model: seed {seed} profile={} steps={steps:?} swarm={swarm:?}", plan.profile);
    }
    let (deterministic, clock) = ticking_effects(seed);
    let effects = deterministic.effects();
    let buggify_cfg = BuggifyConfig::swarm_for_seed(seed);
    deterministic.block_on(async move {
        let buggify_guard = BuggifyGuard::enter(seed, buggify_cfg);
        let principal = placed::eraser().await;
        let started = Instant::now();
        let cold_merge_config = swarm.cold(seed).then(|| {
            rtdb_maintenance::MergeConfig::default()
                .with_cold_tier(Some(rtdb_maintenance::compact::cold_tier::ColdTierPolicy {
                    warm_window: Duration::ZERO,
                    ..rtdb_maintenance::compact::cold_tier::ColdTierPolicy::default()
                }))
                .with_cold_promotion_now(Some(Timestamp(30 * 86_400_000_000)))
        });
        let world = Arc::new(World {
            placed: Placed::start_simulated(local_for(&effects), &effects, cold_merge_config).await,
            principal,
            started,
            keeper_clock_us: AtomicI64::new(0),
            check_writer: Default::default(),
            seed,
            keyrings: Default::default(),
            time: Default::default(),
            lease: Default::default(),
            edges: Default::default(),
            recovery: recovery_trace::RecoveryTrace::for_seed(seed),
            reads: Default::default(),
        });
        let journal = Arc::new(Mutex::new(Journal::default()));
        clock.set(Arc::downgrade(&world)).unwrap();
        setup(&world, &journal).await;

        // The pinned SimDisk samples its *_ppm fields per thousand. Fault only one segment replica.
        let keepers = world.placed.cell.logs().keeper_set();
        let fault_disk = (swarm == SwarmProfile::Disk || (swarm == SwarmProfile::Regression && seed % 4 == 3))
            && std::env::var_os("RTDB_SIM_CALM_DISK").is_none();
        if fault_disk {
            let members = keepers.members();
            // Start at the seeded member and skip spare keepers without any segment slots.
            let start = (seed % members.len() as u64) as usize;
            let victim = members.iter().cycle().skip(start).take(members.len()).find_map(|member| {
                let report = keepers.verify_corrupt_controls(member.keeper).unwrap_or_else(|err| {
                    panic!("seed {seed}: keeper {:?} negative controls: {err:?}", member.keeper)
                });
                (report.closed_wal > 0 && report.slot_total() > 0).then_some(member.keeper)
            }).unwrap_or_else(|| panic!("seed {seed}: no keeper held a closed WAL and segment slots"));
            world.reached("simdisk_bitflip_rejected");
            // Retained restarts restore the cluster enable bit. Spare and healthy disks keep zero fault rates.
            keepers.set_disk_faults_enabled(true);
            assert!(keepers.set_replica_disk_faults(victim, SimDiskFaults {
                enabled: true,
                fail_before_write_ppm: 2,
                fail_partial_write_ppm: 1,
                fail_before_sync_ppm: 2,
                power_loss_ppm: 0,
                fail_on_read_ppm: 1,
                misdirected_io_ppm: 5,
                crash_tear_tail_ppm: 500,
                crash_reorder_ppm: 400,
                ..SimDiskFaults::calm()
            }));
        }

        let mut clients = tokio::task::JoinSet::new();
        for id in 0..plan.clients {
            clients.spawn(client(Arc::clone(&world), Arc::clone(&journal), Arc::clone(&plan), id, mask.clone()));
        }
        let steps = maintenance(Arc::clone(&world), Arc::clone(&plan), swarm).await;
        // Maintenance hands off sole ownership of restarts here. A notification from
        // before handoff stays pending. Finish each restart before draining another client.
        if fault_disk && !clients.is_empty() {
            world.reattach_if_stepped_down().await;
        }
        while !clients.is_empty() {
            tokio::select! {
                biased;
                joined = clients.join_next() => {
                    joined.unwrap().unwrap_or_else(|error| panic!("seed {seed}: a client panicked: {error:?}"));
                }
                _ = world.check_writer.notified(), if fault_disk => world.reattach_if_stepped_down().await,
            }
        }
        if fault_disk {
            keepers.set_disk_faults_enabled(false);
            // The final client may have triggered a step-down just before drain completed.
            world.reattach_if_stepped_down().await;
            let stats = keepers.disk_stats();
            if stats.misdirected_reads + stats.misdirected_writes > 0 {
                world.reached("simdisk_misdirected_io_injected");
            }
            if stats.read_faults + stats.write_faults + stats.partial_write_faults + stats.sync_faults > 0 {
                world.reached("simdisk_disk_fault_injected");
            }
        }
        if verbose {
            eprintln!("sim_model: seed {seed}: maintenance {steps:?}");
        }
        final_checks(&world, &journal, "live", swarm).await;
        world.judge_storage("live", false).await;

        world.sync_keeper_clock();
        world.flush_checked("final").await;
        world.compact_traced("final").await;
        world.run_erasure_and_reclaim().await;
        world.sync_keeper_clock();
        world.restart().await;
        final_checks(&world, &journal, "after-reclaim-restart", swarm).await;
        // Publish a covering root on the restarted epoch so the predecessor segment sealed by
        // `restart()` is covered and dropped (`RegisteredRetainedRoots`), releasing earlier roots
        // for physical reclamation to quiescence. If `restart()`'s boundary root logged unlogged
        // punctures after publishing its root, `flush_checked` publishes a newer root on the same
        // active segment whose base root is still pinned until that segment is sealed; one
        // additional restart+flush seals and drops it so only the single newest covered root stays.
        world.flush_checked("after-reclaim-restart").await;
        {
            let db_id = world.placed.database_id(DB);
            let records = rtdb_reclaim_ledger::collection::CollectionRecords::new(world.placed.cell.store().as_ref());
            for pass in 0..3 {
                if let Ok(Some(reg)) = records.read_root_register(db_id).await
                    && reg.root_published().count() > 1
                {
                    world.sync_keeper_clock();
                    world.restart().await;
                    world.flush_checked(&format!("after-reclaim-seal-{pass}")).await;
                } else {
                    break;
                }
            }
        }
        world.judge_storage("after-reclaim-restart", true).await;
        let passes = world.collect_to_quiescence("after-reclaim-restart").await;
        if let Err(violation) = storage_law::reclamation_liveness(&passes) {
            let db_id = world.placed.database_id(DB);
            let records = rtdb_reclaim_ledger::collection::CollectionRecords::new(world.placed.cell.store().as_ref());
            let reg = records.read_root_register(db_id).await;
            let rets = records.retirements(db_id).await.map(|r| r.len());
            let audit = world.placed.cell.audit(db_id).await;
            panic!(
                "seed {seed} [after-collection]: {violation}\npasses={passes:?}\nretirements={rets:?}\nroot_register={reg:?}\naudit={audit:?}\n(replay: RTDB_SIM_MODEL_SEED={seed})"
            );
        }
        final_checks(&world, &journal, "after-collection", swarm).await;

        // Dedicated probes run after collection so they cannot affect docs/acct judgements.
        if swarm.fork(seed) {
            use rtdb_fold_persisted::{durable_roots::ForkCut, meta::DEFAULT_HISTORY_WINDOW};
            let exec_on = |db_name: &str, sql: String| {
                let world = Arc::clone(&world);
                let db_name = db_name.to_owned();
                async move {
                    world.sync_keeper_clock();
                    let mut session = world.placed.node.session(&db_name, Arc::clone(&world.principal)).unwrap();
                    let res = session
                        .state_mut()
                        .execute_tx(vec![TxOp::sql(sql, None)], AutonomousTxOptions::default())
                        .await
                        .unwrap();
                    assert!(res.committed(), "seed {seed}: fork probe exec on {db_name} failed: {:?}", res.error());
                    (res.tx_key().tx_id.0 as u64, res.tx_key().system_time)
                }
            };
            let query_on = |db_name: &str, sql: &str| {
                let world = Arc::clone(&world);
                let db_name = db_name.to_owned();
                let sql = sql.to_owned();
                async move {
                    let mut session = world.placed.node.session(&db_name, Arc::clone(&world.principal)).unwrap();
                    let mut cursor = session.query_sql(&sql, vec![]).await.unwrap();
                    let mut out = Vec::new();
                    while let Some(batch) = cursor.next_batch().await.unwrap() {
                        let rb = batch.as_record_batch();
                        for r in 0..rb.num_rows() {
                            out.push((
                                int(&read_value(rb.schema().field(0), rb.column(0).as_ref(), r).unwrap()),
                                text(&read_value(rb.schema().field(1), rb.column(1).as_ref(), r).unwrap()),
                            ));
                        }
                    }
                    out
                }
            };
            let (v1, t1) = exec_on(DB, format!("INSERT INTO fork_probe RECORDS {{_id: 1, val: 'v1-s{seed}'}}")).await;
            let _ = exec_on(DB, format!("UPDATE fork_probe SET val = 'v2-s{seed}' WHERE _id = 1")).await;
            let parent_id = world.placed.database_id(DB);
            let parent_seat = world.placed.seat(DB);
            world.sync_keeper_clock();
            let (at, root) = parent_seat.maintenance().retained_root(None).await.unwrap();
            let child_id = uuid::Uuid::from_u128(0xF02B_5100_0000_0000 + u128::from(seed));
            world
                .placed
                .cell
                .logs()
                .bear_fork(
                    child_id,
                    parent_id,
                    at,
                    root,
                    ForkCut::Exact { position: v1, time: t1, cap: None, valid_time: None },
                    DEFAULT_HISTORY_WINDOW,
                )
                .await
                .unwrap();
            world.placed.attach_existing("sim_fork_exact", child_id).await;
            let exact_before = query_on("sim_fork_exact", "SELECT _id, val FROM fork_probe ORDER BY _id").await;
            assert_eq!(
                exact_before,
                vec![(1, format!("v1-s{seed}"))],
                "seed {seed}: bitemporal exact fork saw post-cut state"
            );
            let _ = exec_on("sim_fork_exact", format!("INSERT INTO fork_probe RECORDS {{_id: 2, val: 'child-s{seed}'}}")).await;
            let parent_after = query_on(DB, "SELECT _id, val FROM fork_probe ORDER BY _id").await;
            assert_eq!(
                parent_after,
                vec![(1, format!("v2-s{seed}"))],
                "seed {seed}: parent state contaminated by child fork write"
            );
            let child_after = query_on("sim_fork_exact", "SELECT _id, val FROM fork_probe ORDER BY _id").await;
            assert_eq!(
                child_after,
                vec![(1, format!("v1-s{seed}")), (2, format!("child-s{seed}"))],
                "seed {seed}: child fork lost isolated state"
            );
            world.reached("bitemporal_fork_isolated");
        } else if swarm.cold(seed) {
            for round in 0..2i64 {
                world.sync_keeper_clock();
                let mut session = world.session().await.unwrap();
                let sql = format!(
                    "INSERT INTO cold_probe RECORDS {{_id: 1, val: 'cold-s{seed}-r{round}-k1', _valid_from: TIMESTAMP '1970-01-01T00:00:0{round}Z', _valid_to: TIMESTAMP '1970-01-01T00:00:0{}Z'}}, {{_id: 2, val: 'cold-s{seed}-r{round}-k2', _valid_from: TIMESTAMP '1970-01-01T00:00:0{round}Z', _valid_to: TIMESTAMP '1970-01-01T00:00:0{}Z'}}",
                    round + 1,
                    round + 1
                );
                let res = session
                    .state_mut()
                    .execute_tx(vec![TxOp::sql(sql, None)], AutonomousTxOptions::default())
                    .await
                    .unwrap();
                assert!(res.committed(), "seed {seed}: cold_probe insert failed: {:?}", res.error());
                world.flush_checked(&format!("cold-probe-r{round}")).await;
            }
            let cold_table = rtdb_value::id::TableRef::new("public", "cold_probe");
            for attempt in 0..4 {
                world.sync_keeper_clock();
                let _ = world.placed.compact_and_offload(DB).await;
                if world.placed.head(DB).await.meta.cold_archive(&cold_table).is_some_and(|a| !a.manifests.is_empty()) {
                    break;
                }
                world.flush_checked(&format!("cold-probe-offload-{attempt}")).await;
            }
            let head = world.placed.head(DB).await;
            let archive = head.meta.cold_archive(&cold_table);
            assert!(
                archive.is_some_and(|a| !a.manifests.is_empty()),
                "seed {seed}: cold_probe failed to graduate/offload to ColdManifest (archive={archive:?})"
            );
            let cold_sql = "SELECT _id, val FROM cold_probe FOR VALID_TIME AS OF TIMESTAMP '1970-01-01T00:00:00.500000Z' ORDER BY _id";
            let rows = world.read(cold_sql, None).await;
            let decoded: Vec<(i64, String)> = rows.iter().map(|r| (int(&r[0]), text(&r[1]))).collect();
            assert_eq!(
                decoded,
                vec![
                    (1, format!("cold-s{seed}-r0-k1")),
                    (2, format!("cold-s{seed}-r0-k2")),
                ],
                "seed {seed}: cold Parquet valid-time read disagreed"
            );
            world.reached("cold_parquet_read_served");
            if verify_cold_parquet_corruption_controls(&world, "cold_probe", cold_sql).await > 0 {
                world.reached("cold_parquet_bitflip_rejected");
            }
        }

        Box::pin(typed_batches(&world)).await;

        let edges = std::mem::take(&mut *world.edges.lock().unwrap());
        let world = Arc::try_unwrap(world).unwrap_or_else(|_| panic!("seed {seed}: the world is still shared"));
        world.placed.stop().await;
        let journal = Arc::try_unwrap(journal).unwrap().into_inner().unwrap();
        let buggify = buggify_guard.finish();

        let mut sometimes_hits = BTreeSet::new();
        for step in &steps {
            sometimes_hits.insert(format!("maint_{step}"));
        }
        for attempt in &journal.attempts {
            match (&attempt.op, &attempt.outcome) {
                (Op::Erase { .. }, Outcome::Committed(_)) => {
                    sometimes_hits.insert("erase_committed".to_owned());
                }
                (Op::RollbackInsert { .. }, Outcome::Refused(_)) => {
                    sometimes_hits.insert("rollback_refused".to_owned());
                }
                (Op::InteractiveTransfer { .. }, Outcome::Committed(_)) => {
                    sometimes_hits.insert("interactive_transfer_committed".to_owned());
                }
                (Op::Transfer { .. }, Outcome::Committed(_)) => {
                    sometimes_hits.insert("transfer_committed".to_owned());
                }
                (Op::Delete { .. }, Outcome::Committed(_)) => {
                    sometimes_hits.insert("delete_committed".to_owned());
                }
                (_, Outcome::InDoubt(_)) => {
                    sometimes_hits.insert("in_doubt_observed".to_owned());
                }
                _ => {}
            }
        }
        if !journal.reads.is_empty() {
            sometimes_hits.insert("asof_and_live_reads_checked".to_owned());
        }
        sometimes_hits.extend(edges.into_iter().map(str::to_owned));
        if buggify.total_fires() > 0 {
            sometimes_hits.insert("buggify_fired".to_owned());
        }
        SeedOutcome { journal, sometimes_hits, buggify }
    })
}

fn configured_seeds() -> Vec<u64> {
    if let Ok(single) = std::env::var("RTDB_SIM_MODEL_SEED") {
        return vec![single.trim().parse().expect("RTDB_SIM_MODEL_SEED must be an integer")];
    }
    let count: u64 = std::env::var("RTDB_SIM_MODEL_SEEDS").ok().and_then(|v| v.trim().parse().ok()).unwrap_or(20);
    let first: u64 = std::env::var("RTDB_SIM_MODEL_FIRST").ok().and_then(|v| v.trim().parse().ok()).unwrap_or(1);
    let mut seeds: Vec<u64> = (first..first + count).collect();
    if let Ok(shard) = std::env::var("RTDB_SIM_MODEL_SHARD") {
        let (idx_s, total_s) = shard
            .split_once('/')
            .expect("RTDB_SIM_MODEL_SHARD must be formatted as '<idx>/<total>' (0-indexed)");
        let idx: usize = idx_s.trim().parse().expect("invalid shard index");
        let total: usize = total_s.trim().parse().expect("invalid shard total");
        assert!(total > 0 && idx < total, "invalid shard {idx}/{total}");
        seeds = seeds
            .into_iter()
            .enumerate()
            .filter_map(|(pos, seed)| (pos % total == idx).then_some(seed))
            .collect();
    }
    seeds
}

#[test]
fn shared_fixture_proof_keeps_grants_and_entropy_seed_local() {
    fn sample() -> [u8; 16] {
        sim_effects(7).block_on(async {
            let eraser = placed::eraser().await;
            let writer = placed::principal().await;
            assert!(Arc::ptr_eq(&eraser, &placed::eraser().await));
            assert!(Arc::ptr_eq(&writer, &placed::principal().await));
            assert!(eraser.rights_on(DB).contains(rtdb_auth::Right::Erase));
            assert!(!writer.rights_on(DB).contains(rtdb_auth::Right::Erase));
            rtdb_effects::entropy::random_uuid_bytes()
        })
    }
    assert_eq!(sample(), sample());
}

#[test]
fn batched_cuts_match_single_queries_across_setup_and_first_insert() {
    let (runtime, clock) = ticking_effects(7);
    let effects = runtime.effects();
    runtime.block_on(async move {
        let world = Arc::new(World {
            principal: placed::eraser().await,
            started: Instant::now(),
            placed: Placed::start_simulated(local_for(&effects), &effects, None).await,
            keeper_clock_us: AtomicI64::new(0),
            check_writer: Default::default(),
            seed: 7,
            keyrings: Default::default(),
            time: Default::default(),
            lease: Default::default(),
            edges: Default::default(),
            recovery: Default::default(),
            reads: Default::default(),
        });
        clock.set(Arc::downgrade(&world)).unwrap();
        let journal = Mutex::new(Journal::default());
        setup(&world, &journal).await;
        let setup_at = journal.lock().unwrap().acct_setup_at.unwrap();
        let inserted = world.history().await[0].from;
        let cuts = [setup_at - 1, setup_at, inserted - 1, inserted];
        let mut expected = Vec::new();
        for at in cuts {
            let rows = world.rows_at(Some(at)).await;
            let balance = if at >= setup_at { Some(world.balance_at(Some(at)).await) } else { None };
            expected.push(CutAnswer { at, rows, balance });
        }
        assert_eq!(world.audit_cuts(&cuts, Some(setup_at), &mut None).await, expected);
        let mut search_expected: [Vec<i64>; KEYS as usize] = std::array::from_fn(|_| Vec::new());
        for (idx, sql) in model_sql().search.iter().enumerate() {
            search_expected[idx] = world.search_hits(sql).await;
        }
        assert_eq!(world.search_all_hits(&mut None).await, search_expected);
        for n in 1..=64 {
            let parts = decompose_cuts(n);
            assert_eq!(parts.iter().map(|&idx| CUT_SHAPES[idx]).sum::<usize>(), n);
        }
        let world = Arc::try_unwrap(world).unwrap_or_else(|_| panic!("clock retained the world"));
        world.placed.stop().await;
    });
}

#[test]
fn failed_client_wakes_a_late_supervisor_without_a_timer() {
    let (runtime, clock) = ticking_effects(7);
    let effects = runtime.effects();
    runtime.block_on(async move {
        let world = Arc::new(World {
            principal: placed::eraser().await,
            started: Instant::now(),
            placed: Placed::start_simulated(local_for(&effects), &effects, None).await,
            keeper_clock_us: AtomicI64::new(0),
            check_writer: Default::default(),
            seed: 7,
            keyrings: Default::default(),
            time: Default::default(),
            lease: Default::default(),
            edges: Default::default(),
            recovery: Default::default(),
            reads: Default::default(),
        });
        clock.set(Arc::downgrade(&world)).unwrap();
        let before = world.started.elapsed();
        tokio::time::sleep(Duration::from_secs(1)).await;
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(world.keeper_clock_us.load(Ordering::SeqCst) >= before.as_micros() as i64 + 1_000_000);

        world.placed.node.detach_local(DB.into()).await.unwrap();
        let outcomes = world.settle(&Op::Insert { key: 1, tag: "detached".into() }).await;
        assert!(matches!(outcomes.as_slice(), [Outcome::Refused(_), ..]));
        tokio::time::timeout(Duration::ZERO, world.check_writer.notified()).await.unwrap();
        let world = Arc::try_unwrap(world).unwrap_or_else(|_| panic!("clock retained the world"));
        world.placed.stop().await;
    });
}

#[test]
fn timestamp_literals_render_rfc3339_micros() {
    assert_eq!(timestamp_literal(1_000_000), "TIMESTAMP '1970-01-01T00:00:01.000000Z'");
    assert_eq!(timestamp_literal(1_700_000_000_123_456), "TIMESTAMP '2023-11-14T22:13:20.123456Z'");
}

#[test]
fn lost_coverage_checkpoint_is_rebuilt_from_retained_publications() {
    let deterministic = sim_effects(70);
    let effects = deterministic.effects();
    deterministic.block_on(async move {
        let principal = placed::eraser().await;
        let started = Instant::now();
        let world = World {
            placed: Placed::start_simulated(local_for(&effects), &effects, None).await,
            principal,
            started,
            keeper_clock_us: AtomicI64::new(0),
            check_writer: Default::default(),
            seed: 70,
            keyrings: Default::default(),
            time: Default::default(),
            lease: Default::default(),
            edges: Default::default(),
            recovery: Default::default(),
            reads: Default::default(),
        };
        let db_id = world.placed.database_id(DB);
        let store = world.placed.cell.logs().storage().store();
        let records = rtdb_reclaim_ledger::collection::CollectionRecords::new(store.as_ref());

        // Publish r1, r2, r3 across three flushes.
        world.sync_keeper_clock();
        let _ = world.execute(&Op::Insert { key: 1, tag: "r1".into() }).await;
        world.sync_keeper_clock();
        let r1 = world.placed.seat(DB).maintenance().retained_root(None).await.unwrap();
        world.sync_keeper_clock();
        let _ = world.execute(&Op::Insert { key: 2, tag: "r2".into() }).await;
        world.sync_keeper_clock();
        let _r2 = world.placed.seat(DB).maintenance().retained_root(None).await.unwrap();
        world.sync_keeper_clock();
        let _ = world.execute(&Op::Insert { key: 3, tag: "r3".into() }).await;
        world.sync_keeper_clock();
        let r3 = world.placed.seat(DB).maintenance().retained_root(None).await.unwrap();

        // Lose the checkpoint update after both coverage records landed.
        let reg = records.read_root_register(db_id).await.unwrap().expect("root register present");
        records.write_root_register(db_id, reg.epoch, [r1], Some(r3)).await.unwrap();

        world.sync_keeper_clock();
        world.restart().await;
        world.sync_keeper_clock();
        let (through, _digest) = world.placed.seat(DB).maintenance().retained_root(None).await.unwrap();
        assert!(through >= r3.0);
        world.placed.stop().await;
    });
}

#[test]
fn a_stale_pending_projection_cannot_revoke_a_covered_cold_root() {
    let deterministic = sim_effects(56);
    let effects = deterministic.effects();
    deterministic.block_on(async move {
        let principal = placed::eraser().await;
        let started = Instant::now();
        let world = World {
            placed: Placed::start_simulated(local_for(&effects), &effects, None).await,
            principal,
            started,
            keeper_clock_us: AtomicI64::new(0),
            check_writer: Default::default(),
            seed: 56,
            keyrings: Default::default(),
            time: Default::default(),
            lease: Default::default(),
            edges: Default::default(),
            recovery: Default::default(),
            reads: Default::default(),
        };
        let db_id = world.placed.database_id(DB);
        let store = world.placed.cell.logs().storage().store();
        let records = rtdb_reclaim_ledger::collection::CollectionRecords::new(store.as_ref());

        // Publish r1, then r2, and restart once so segments below r2 drop and the next restart
        // opens directly from the cold image of r2 with an empty log tail (state.root_publishes == None).
        world.sync_keeper_clock();
        let _ = world.execute(&Op::Insert { key: 1, tag: "r1".into() }).await;
        world.sync_keeper_clock();
        let _r1 = world.placed.seat(DB).maintenance().retained_root(None).await.unwrap();
        world.sync_keeper_clock();
        let _ = world.execute(&Op::Insert { key: 2, tag: "r2".into() }).await;
        world.sync_keeper_clock();
        let r2 = world.placed.seat(DB).maintenance().retained_root(None).await.unwrap();
        world.sync_keeper_clock();
        world.restart().await;

        // Lose the projection of r2 while the certified image and suffix remain.
        let reg = records.read_root_register(db_id).await.unwrap().expect("root register present");
        records.write_root_register(db_id, reg.epoch, [], Some(r2)).await.unwrap();

        world.sync_keeper_clock();
        world.restart().await;
        world.sync_keeper_clock();
        let (through, _digest) = world.placed.seat(DB).maintenance().retained_root(None).await.unwrap();
        assert!(through >= r2.0);
        world.placed.stop().await;
    });
}

#[test]
fn rebuilding_coverage_preserves_outstanding_retirement() {
    let deterministic = sim_effects(24);
    let effects = deterministic.effects();
    deterministic.block_on(async move {
        let principal = placed::eraser().await;
        let started = Instant::now();
        let world = World {
            placed: Placed::start_simulated(local_for(&effects), &effects, None).await,
            principal,
            started,
            keeper_clock_us: AtomicI64::new(0),
            check_writer: Default::default(),
            seed: 24,
            keyrings: Default::default(),
            time: Default::default(),
            lease: Default::default(),
            edges: Default::default(),
            recovery: Default::default(),
            reads: Default::default(),
        };
        let db_id = world.placed.database_id(DB);
        let store = world.placed.cell.logs().storage().store();
        let records = rtdb_reclaim_ledger::collection::CollectionRecords::new(store.as_ref());

        world.sync_keeper_clock();
        let _ = world.execute(&Op::Insert { key: 1, tag: "r1".into() }).await;
        world.sync_keeper_clock();
        let r1 = world.placed.seat(DB).maintenance().retained_root(None).await.unwrap();
        world.sync_keeper_clock();
        let _ = world.execute(&Op::Insert { key: 2, tag: "r2".into() }).await;
        world.sync_keeper_clock();
        let r2 = world.placed.seat(DB).maintenance().retained_root(None).await.unwrap();

        // Lose the derived checkpoint after coverage while
        // `collection/retired/<db>/<at2>-<r2_8>` written by `r2`'s first cut is still present.
        assert!(
            !records.retirements(db_id).await.unwrap().is_empty(),
            "expected pending retirement record from r2 before collection"
        );
        let reg = records.read_root_register(db_id).await.unwrap().expect("root register present");
        records.write_root_register(db_id, reg.epoch, [r1], Some(r2)).await.unwrap();

        // Recover in a new epoch without a new application write.
        world.sync_keeper_clock();
        world.placed.restart(DB).await;
        world.sync_keeper_clock();
        let (through, digest) = world.placed.seat(DB).maintenance().retained_root(None).await.unwrap();
        assert!(through >= r2.0);
        let reg_after = records.read_root_register(db_id).await.unwrap().expect("root register present");
        assert!(reg_after.root_published().any(|id| id == (through, digest)), "published root must be live after replacement");
        world.run_erasure_and_reclaim().await;
        let rows = world.rows_at(None).await;
        assert_eq!(rows.len(), 2);
        world.placed.stop().await;
    });
}

#[test]
fn cold_woken_idle_writer_with_empty_segment_publishes_root_via_beacon() {
    // Regression test for seed 24 (Bug #2): after parking cold and waking into an empty segment whose
    // predecessor is `Predecessor::Checkpoint(cp)` (not `Predecessor::Segment`), publishing a current
    // root (e.g. for `RaiseFloor`, `cover_before_park`, or `publish_catalog`) must append a bare Beacon
    // first so Logkeeper certifies the new root on the active segment instead of failing with
    // `rtdb/unknown-database` (`NotFound`).
    let deterministic = sim_effects(24);
    let effects = deterministic.effects();
    deterministic.block_on(async move {
        let principal = placed::eraser().await;
        let started = Instant::now();
        let world = World {
            placed: Placed::start_simulated(local_for(&effects), &effects, None).await,
            principal,
            started,
            keeper_clock_us: AtomicI64::new(0),
            check_writer: Default::default(),
            seed: 24,
            keyrings: Default::default(),
            time: Default::default(),
            lease: Default::default(),
            edges: Default::default(),
            recovery: Default::default(),
            reads: Default::default(),
        };
        world.sync_keeper_clock();
        let _ = world.execute(&Op::Insert { key: 1, tag: "before-park".into() }).await;
        world.sync_keeper_clock();
        let r1 = world.placed.seat(DB).maintenance().retained_root(None).await.unwrap();
        world.run_erasure_and_reclaim().await;

        // Park cold, detach, wake into an empty segment over `Predecessor::Checkpoint`, then failover
        // while the woken segment is still empty (`head < segment.base`).
        world.sync_keeper_clock();
        let seat = world.placed.seat(DB);
        let parked = seat.maintenance().park_cold().await.unwrap();
        assert!(matches!(parked.value, logkeeper_contract::Head::Sealed { .. }));
        world.placed.node.detach_local(DB.into()).await.unwrap();
        seat.shutdown().await.unwrap();
        world.placed.attach(DB).await;
        world.placed.restart(DB).await;

        // With zero writes on the woken segment, `retained_root(None)` (including under BUGGIFY
        // `writer.flush.force_catalog_due` or any `publish_current_root` path) and a second cold park
        // must both succeed cleanly without `rtdb/unknown-database`.
        let _buggify = rtdb_effects::buggify::BuggifyGuard::enter(
            24,
            rtdb_effects::buggify::BuggifyConfig {
                activation_ppm: 1_000_000,
                default_fire_ppm: 1_000_000,
                fire_scale_ppm: 20_000_000,
                burst_steps: 0,
            },
        );
        world.sync_keeper_clock();
        let (through, _digest) = world.placed.seat(DB).maintenance().retained_root(None).await.unwrap();
        assert!(through >= r1.0);
        let rows = world.rows_at(None).await;
        assert_eq!(rows.len(), 1);
        world.placed.stop().await;
    });
}

#[test]
fn consecutive_erases_on_same_keyring_at_unchanged_keeper_clock_advance_swap_generation() {
    // Regression test for seed 1818 (Bug #3): after erase #1 settles its keyring at
    // `closed_through = now + ERASE_ATTEMPT_LEASE`, a second erase on the same keyring at the same
    // keeper witness time must retry with a generation strictly above `closed_through` instead of
    // failing with `Swap generation <G> is closed`.
    let deterministic = sim_effects(1818);
    let effects = deterministic.effects();
    deterministic.block_on(async move {
        let principal = placed::eraser().await;
        let started = Instant::now();
        let world = World {
            placed: Placed::start_simulated(local_for(&effects), &effects, None).await,
            principal,
            started,
            keeper_clock_us: AtomicI64::new(0),
            check_writer: Default::default(),
            seed: 1818,
            keyrings: Default::default(),
            time: Default::default(),
            lease: Default::default(),
            edges: Default::default(),
            recovery: Default::default(),
            reads: Default::default(),
        };
        let db_id = world.placed.database_id(DB);

        world.sync_keeper_clock();
        let Outcome::Committed(_) = world.execute(&Op::Insert { key: 1, tag: "k1".into() }).await else {
            panic!("insert 1 failed");
        };
        let Outcome::Committed(ins2_ts) = world.execute(&Op::Insert { key: 2, tag: "k2".into() }).await else {
            panic!("insert 2 failed");
        };
        let _ = world.placed.seat(DB).maintenance().retained_root(None).await.unwrap();

        // Advance virtual monotonic time and keeper clock together past the inserts' stamps once,
        // then advance by only 1us between erases (required by strict monotonic `erase_stamp`
        // ceilings while staying 15 minutes inside `closed_through = now + ERASE_ATTEMPT_LEASE`)
        // so the second erase must advance swap generation strictly above `closed_through`.
        let _ = ins2_ts;
        tokio::time::sleep(Duration::from_secs(3)).await;
        world.sync_keeper_clock();
        let erase1_us = world.keeper_clock_us.load(Ordering::SeqCst);
        world.keeper_clock_us.store(i64::MAX, Ordering::SeqCst);

        // Erase key 1 and run erasures; `settle_recovery` closes the shared keyring through `now + 15min`.
        let r1 = world.execute(&Op::Erase { key: 1 }).await;
        assert!(matches!(r1, Outcome::Committed(_)), "erase 1 failed: {r1:?}");
        let _ = world.placed.seat(DB).maintenance().retained_root(None).await.unwrap();
        world.placed.cell.collector().run_erasures(db_id).await.unwrap();

        // Advance the keeper witness by 1us (still 15min below `closed_through`) and erase key 2.
        world.placed.cell.set_keeper_interval(erase1_us + 1, erase1_us + 2);
        let r2 = world.execute(&Op::Erase { key: 2 }).await;
        assert!(matches!(r2, Outcome::Committed(_)), "erase 2 failed: {r2:?}");
        let _ = world.placed.seat(DB).maintenance().retained_root(None).await.unwrap();
        world.placed.cell.collector().run_erasures(db_id).await.unwrap();

        world.keeper_clock_us.store(erase1_us + 1, Ordering::SeqCst);
        assert!(world.rows_at(None).await.is_empty());
        world.judge_storage("consecutive-erases", true).await;
        world.placed.stop().await;
    });
}

#[test]
fn exact_cuts_checks_repeated_observations_and_exclusive_ends() {
    use history_law::{Clause, History, Read};

    let row = Row { id: 1, val: "v".into(), n: 1 };
    let versions = [Version { row: row.clone(), from: 4, to: Some(7) }];
    let one = std::slice::from_ref(&row);
    let mut history = History {
        attempts: &[],
        versions: &versions,
        reads: vec![
            Read { label: "live", cut: None, rows: one },
            Read { label: "before", cut: Some(3), rows: &[] },
            Read { label: "start", cut: Some(4), rows: one },
            Read { label: "end", cut: Some(7), rows: &[] },
        ],
        balances: vec![],
        opening_total: 0,
    };
    history.exact_cuts().unwrap();
    let duplicates = [row.clone(), row.clone()];
    history.reads.push(Read { label: "again", cut: Some(4), rows: &duplicates });
    assert_eq!(history.exact_cuts().unwrap_err().clause, Clause::ExactCuts);
}

#[test]
fn adaptive_budgets_are_seed_local_and_never_change_pins() {
    for block in 0..50 {
        let mut deep = 0;
        for seed in block * 5..block * 5 + 5 {
            assert_eq!(Steps::for_sweep(seed, true, true), Steps::Fixed);
            assert_eq!(Steps::for_sweep(seed, false, false), Steps::Fixed);
            let fixed = Plan::for_seed(seed);
            let steps = Steps::for_sweep(seed, true, false);
            let plan = steps.plan(seed);
            assert_eq!(plan.profile, fixed.profile);
            assert_eq!(plan.clients, fixed.clients);
            match steps {
                Steps::Fixed => unreachable!(),
                Steps::Brisk => {
                    assert!(plan.ops_per_client < fixed.ops_per_client);
                    assert!(plan.maintenance_steps < fixed.maintenance_steps);
                }
                Steps::Deep => {
                    deep += 1;
                    assert!(plan.ops_per_client > fixed.ops_per_client);
                    assert!(plan.maintenance_steps > fixed.maintenance_steps);
                }
            }
        }
        assert_eq!(deep, 1);
    }
}

#[test]
fn swarm_schedules_each_stressor_in_every_twenty_seed_window() {
    use SwarmProfile::*;
    for first in 0..8 {
        for profile in [Fork, Cold, Compaction, Disk, Recovery, History] {
            let hits = (first..first + 20).filter(|&seed| SwarmProfile::for_seed(seed) == profile).count();
            assert!(hits >= 2, "{first}: {profile:?} scheduled {hits} times");
        }
    }
    for seed in 0..40 {
        let swarm = SwarmProfile::for_seed(seed);
        assert_eq!(swarm == Disk, seed % 4 == 3);
        assert_eq!(Regression.cold(seed), seed % 3 == 1);
        assert_eq!(Regression.fork(seed), seed % 3 == 0);
        for steps in [Steps::Fixed, Steps::Brisk, Steps::Deep] {
            let mut plan = steps.plan(seed);
            let operations = plan.clients * plan.ops_per_client;
            swarm.tune(&mut plan);
            assert_eq!(plan.clients * plan.ops_per_client, operations);
            if matches!(swarm, Recovery | Compaction) {
                assert!(plan.maintenance_steps >= 6);
            }
        }
    }
}

#[test]
fn bulk_sweep_replays_the_raw_model_outcome() {
    let sweep = || run_sweep_seed(3, Steps::Fixed, shrink::Mask::All, false);
    assert_eq!(sweep(), sweep());
}

#[test]
fn model_replays_raw_journal_and_coverage() {
    let first = run_seed(7, Steps::Fixed);
    let second = run_seed(7, Steps::Fixed);
    assert_eq!(first.journal, second.journal);
    assert_eq!(first.sometimes_hits, second.sometimes_hits);
    assert_eq!(first.buggify, second.buggify);
}

#[test]
fn idle_restart_publishes_covering_root_and_prunes_obsolete_segment_base_for_reclamation() {
    // Regression test for Bug #3: after flushing a root on segment S1 (whose RootPublish/CoverRoot
    // frames land past the root's `through` LSN) and restarting onto segment S2 with no new data
    // writes, `retained_root(None)` must publish a covering catalog root at S1's end, drop S1, and
    // refresh `RootRegister` so S1's obsolete predecessor base does not wedge physical reclamation.
    let deterministic = sim_effects(1);
    let effects = deterministic.effects();
    deterministic.block_on(async move {
        let principal = placed::eraser().await;
        let started = Instant::now();
        let world = World {
            placed: Placed::start_simulated(local_for(&effects), &effects, None).await,
            principal,
            started,
            keeper_clock_us: AtomicI64::new(0),
            check_writer: Default::default(),
            seed: 1,
            keyrings: Default::default(),
            time: Default::default(),
            lease: Default::default(),
            edges: Default::default(),
            recovery: Default::default(),
            reads: Default::default(),
        };
        let db_id = world.placed.database_id(DB);
        let records = rtdb_reclaim_ledger::collection::CollectionRecords::new(world.placed.cell.store().as_ref());

        // Flush r1 and restart so segment S1 starts above r1 (predecessor_end == r1.0).
        world.sync_keeper_clock();
        let _ = world.execute(&Op::Insert { key: 1, tag: "r1".into() }).await;
        let _ = world.placed.seat(DB).maintenance().retained_root(None).await.unwrap();
        world.restart().await;

        // Write and flush r2 on S1 (creating retirements above r1), then restart onto S2 while idle.
        world.sync_keeper_clock();
        let _ = world.execute(&Op::Insert { key: 1, tag: "r2".into() }).await;
        let _ = world.placed.seat(DB).maintenance().retained_root(None).await.unwrap();
        world.restart().await;

        // With zero new writes on S2, flushing a retained root must cover S1's tail, drop S1, and
        // prune r1 from RootRegister so collection reaches `(0, 0)` quiescence.
        world.flush_checked("idle-after-restart").await;
        let reg = records.read_root_register(db_id).await.unwrap().expect("root register present");
        assert_eq!(
            reg.root_published().count(),
            1,
            "RootRegister must prune obsolete segment base after dropping covered tail: {reg:?}"
        );
        let passes = world.collect_to_quiescence("idle-after-restart").await;
        world.verdict("idle-after-restart", storage_law::reclamation_liveness(&passes));
        world.placed.stop().await;
    });
}

#[test]
fn sim_model_seed_replays_bit_for_bit_identically() {
    let first = run_seed(7, Steps::Fixed);
    let second = run_seed(7, Steps::Fixed);
    if std::env::var_os("RTDB_SIM_CALM_DISK").is_none() {
        assert!(first.sometimes_hits.contains("simdisk_bitflip_rejected"));
    }
    assert!(first.sometimes_hits.contains("cold_parquet_bitflip_rejected"));
    assert!(
        first.journal.attempts.iter().any(|a| matches!(a.outcome, Outcome::Committed(_))),
        "seed 7: expected at least one committed attempt"
    );
    assert_eq!(
        first.journal, second.journal,
        "sim_model seed 7 journal diverged across repeated runs"
    );
    assert_eq!(
        first.sometimes_hits, second.sometimes_hits,
        "sim_model seed 7 Sometimes coverage hits diverged across repeated runs"
    );
    assert_eq!(
        first.buggify, second.buggify,
        "sim_model seed 7 BUGGIFY telemetry diverged across repeated runs"
    );
}

#[test]
fn pinned_wave1_to_3_regression_seeds() {
    // Historical failing seeds through DST Wave 6C.
    for seed in [1u64, 24, 45, 56, 64, 70, 84, 89, 93, 106, 169, 239, 285, 401, 431, 1818] {
        let outcome = run_seed(seed, Steps::Fixed);
        assert!(
            outcome.journal.attempts.iter().any(|a| matches!(a.outcome, Outcome::Committed(_))),
            "pinned seed {seed}: nothing committed"
        );
    }
}

#[test]
fn seeded_model_workload_preserves_history_durability_and_cuts() {
    let seeds = shrink::seeds(configured_seeds);
    let single = std::env::var_os("RTDB_SIM_MODEL_SEED").is_some();
    let pinned = single && std::env::var_os("RTDB_DST_SEED").is_none();
    let adaptive = std::env::var("RTDB_SIM_ADAPTIVE_STEPS").as_deref() == Ok("1");
    let workers = std::env::var("RTDB_SIM_MODEL_THREADS")
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(2usize)
        .clamp(1, seeds.len().max(1));
    let next = std::sync::atomic::AtomicUsize::new(0);
    let failed = std::sync::atomic::AtomicBool::new(false);
    let sometimes_counts: Mutex<BTreeMap<String, usize>> = Mutex::new(BTreeMap::new());
    let buggify_sweep = BuggifySweepStats::new();
    let wall_start = std::time::Instant::now();

    std::thread::scope(|scope| {
        let handles: Vec<_> = (0..workers)
            .map(|_| {
                let seeds_ref = &seeds;
                let next_ref = &next;
                let failed_ref = &failed;
                let sometimes_ref = &sometimes_counts;
                let buggify_ref = &buggify_sweep;
                scope.spawn(move || loop {
                    if failed_ref.load(std::sync::atomic::Ordering::Acquire) {
                        break;
                    }
                    let index = next_ref.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    let Some(&seed) = seeds_ref.get(index) else { break };
                    let steps = Steps::for_sweep(seed, adaptive, pinned);
                    let plan = steps.plan(seed);
                    let count = plan.clients * plan.ops_per_client;
                    let replay_env = if steps == Steps::Fixed {
                        "RTDB_SIM_ADAPTIVE_STEPS=0 "
                    } else {
                        "RTDB_SIM_ADAPTIVE_STEPS=1 "
                    };
                    let replay_env = if single {
                        format!("{replay_env}RTDB_SIM_MODEL_SEED={seed} ")
                    } else {
                        replay_env.to_owned()
                    };
                    let outcome = shrink::run(seed, count, failed_ref, &replay_env, |mask| {
                        let outcome = run_sweep_seed(seed, steps, mask, single);
                        assert!(
                            outcome.journal.attempts.iter().any(|a| matches!(a.outcome, Outcome::Committed(_))),
                            "seed {seed}: nothing committed"
                        );
                        outcome
                    });
                    buggify_ref.merge(&outcome.buggify);
                    let mut guard = sometimes_ref.lock().unwrap();
                    for gate in outcome.sometimes_hits {
                        *guard.entry(gate).or_insert(0) += 1;
                    }
                })
            })
            .collect();
        for handle in handles {
            if let Err(payload) = handle.join() {
                std::panic::resume_unwind(payload);
            }
        }
    });

    let elapsed_secs = wall_start.elapsed().as_secs_f64();
    let seeds_per_sec = seeds.len() as f64 / elapsed_secs.max(1e-6);
    let sometimes_map = sometimes_counts.into_inner().unwrap();
    let buggify_snap = buggify_sweep.stats().sites;
    let buggify_total_fires = buggify_sweep.stats().total_fires();
    eprintln!(
        "sim_model: swept {} seeds across {workers} workers in {elapsed_secs:.2}s ({seeds_per_sec:.2} seeds/s), buggify_compiled={} fires={buggify_total_fires}, sometimes={sometimes_map:?}",
        seeds.len(),
        rtdb_effects::buggify::is_compiled(),
    );
    if rtdb_effects::buggify::is_compiled() && !buggify_snap.is_empty() {
        eprintln!("sim_model BUGGIFY stats:\n{}", buggify_sweep.stats().summary());
    }

    const REQUIRED: &[&str] = &[
        "simdisk_misdirected_io_injected",
        "simdisk_bitflip_rejected",
        "maint_restart",
        "maint_flush+compact+reclaim",
        "erase_committed",
        "rollback_refused",
        "interactive_transfer_committed",
        "transfer_committed",
        "delete_committed",
        "asof_and_live_reads_checked",
        "in_doubt_observed",
        "bitemporal_fork_isolated",
        "cold_parquet_read_served",
        "cold_parquet_bitflip_rejected",
        "erasure_swap_floor_retried",
        "typed_batch_replayed",
        "typed_binding_replayed",
        "typed_hold_replayed",
        "typed_fence_replayed",
        "typed_counter_replayed",
        "typed_log_of_another_build_replayed",
        "typed_root_of_another_build_opened",
    ];
    // The boundary ledger's edges (18-ledger.md): each names the unproved integration edge a severe bug sat in, and
    // the sweep fails when no seed crossed it, since its laws were then judged only away from that edge.
    const EDGES: &[(&str, &str)] = &[
        ("RT-E1", "withheld_root_crossed_restart"),
        ("RT-E2", "maint_park-empty-wake-failover"),
        ("RT-E5", "compaction_applied_on_paused_current_thread"),
        ("RT-E6", "units_sealed_under_two_keyrings_judged"),
        ("RT-E7", "erase_pass_settled_two_positions"),
    ];

    if let Ok(path) = std::env::var("RTDB_SIM_MODEL_RECEIPT_PATH") {
        let buggify_sites: serde_json::Map<String, serde_json::Value> = buggify_snap
            .iter()
            .map(|(site, s)| {
                (
                    (*site).to_owned(),
                    serde_json::json!({
                        "active_seeds": s.active_seeds,
                        "hits": s.hits,
                        "fires": s.fires,
                    }),
                )
            })
            .collect();
        let required: Vec<_> = REQUIRED.iter().copied().chain(EDGES.iter().map(|&(_, gate)| gate)).collect();
        let receipt = serde_json::json!({
            "suite": "sim_model",
            "adaptive_steps": adaptive && !pinned,
            "seeds": seeds,
            "seed_count": seeds.len(),
            "elapsed_secs": elapsed_secs,
            "seeds_per_sec": seeds_per_sec,
            "sometimes_hits": sometimes_map,
            "coverage_min_seeds": 8,
            "required_gates": required,
            "buggify_compiled": rtdb_effects::buggify::is_compiled(),
            "buggify_fires": buggify_total_fires,
            "buggify_sites": buggify_sites,
            "failures": [],
        });
        std::fs::write(&path, serde_json::to_string_pretty(&receipt).unwrap())
            .unwrap_or_else(|e| panic!("failed to write sim_model receipt to {path}: {e}"));
        // The fleet checks the union of shard hits against the full suite's gates.
        if std::env::var_os("RTDB_DST_FLEET_SHARD").is_some() {
            return;
        }
    }

    let allow_short = std::env::var("RTDB_DST_ALLOW_SHORT_RUN").as_deref() == Ok("1");
    if shrink::require_coverage(seeds.len(), allow_short) {
        for &required in REQUIRED {
            assert!(
                sometimes_map.get(required).copied().unwrap_or(0) > 0,
                "sim_model Sometimes coverage gate never hit across {} seeds: {required} (observed: {sometimes_map:?})",
                seeds.len()
            );
        }
        for &(edge, required) in EDGES {
            assert!(
                sometimes_map.get(required).copied().unwrap_or(0) > 0,
                "sim_model boundary ledger edge {edge} never crossed across {} seeds: {required} (observed: {sometimes_map:?})",
                seeds.len()
            );
        }
        let park_hits = sometimes_map.get("maint_park-wake").copied().unwrap_or(0)
            + sometimes_map.get("maint_park-empty-wake-failover").copied().unwrap_or(0);
        assert!(
            park_hits > 0,
            "sim_model Sometimes coverage gate never hit park-wake across {} seeds (observed: {sometimes_map:?})",
            seeds.len()
        );
        if rtdb_effects::buggify::is_compiled() {
            assert!(
                sometimes_map.get("buggify_fired").copied().unwrap_or(0) > 0,
                "sim_model BUGGIFY was compiled in but never fired across {} seeds!",
                seeds.len()
            );
        }
    }
}

#[test]
fn typed_guard_competitor_version_accuracy_under_concurrent_writers_and_restarts() {
    use rtdb_typed::{
        filter::{Predicate, ValidSelect},
        model::{ColumnDef, ColumnType, TableDef, TableName, Value as TypedValue},
        submit::{self as adapter, Evidence, Guard, Refusal, Term},
    };
    use rtdb_value::scope::DecisionScope;

    for seed in 1..=6u64 {
        let (deterministic, clock) = ticking_effects(seed ^ 0xCA55_0000);
        let effects = deterministic.effects();
        deterministic.block_on(async move {
            let table = TableName::new("app", "cas_items").unwrap();
            let def = TableDef {
                table: table.clone(),
                columns: vec![ColumnDef {
                    name: "v".into(),
                    ty: ColumnType::Int64,
                    nullable: false,
                    backfill: None,
                }],
                indexes: Vec::new(),
                valid_mode: false.into(),
                expires: false,
                place_by: None,
                domain: None,
                rewind_exempt: false,
            };

            let mut rng = Rng::new(seed, 0xCA55);
            let principal = placed::eraser().await;
            let started = Instant::now();
            let world = Arc::new(World {
                placed: Placed::start_simulated(local_for(&effects), &effects, None).await,
                principal,
                started,
                keeper_clock_us: AtomicI64::new(0),
                check_writer: Default::default(),
                seed,
                keyrings: Default::default(),
                time: Default::default(),
                lease: Default::default(),
                edges: Default::default(),
                recovery: Default::default(),
                reads: Default::default(),
            });
            clock.set(Arc::downgrade(&world)).unwrap();
            let db_id = world.placed.database_id(DB);
            let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId::from(db_id)).bytes();
            let mut retry_seq = 1u64;
            let mut next_retry = || {
                retry_seq += 1;
                rtdb_value::retry_identity::RetryIdentity::perpetual(retry_seq.to_be_bytes().repeat(2)).unwrap()
            };

            async fn submit_one(
                world: &World,
                database_id: [u8; 32],
                retry: rtdb_value::retry_identity::RetryIdentity,
                guards: Vec<Guard>,
                ops: Vec<adapter::Mutation>,
            ) -> adapter::AdapterReceipt {
                world.sync_keeper_clock();
                let handle = Arc::clone(world.placed.seat(DB).handle());
                let epoch = handle.adapter_writer().await.unwrap().epoch;
                let req = adapter::Submit {
                    fence_lineage: None, blinding: None,
                    database_id,
                    retry_key: retry,
                    guards,
                    ops,
                    alternative: None,
                    within: None,
                };
                handle
                    .adapter_submit(epoch, [7; 32], req, None, DecisionScope::unrestricted())
                    .await
                    .unwrap()
                    .0
            }

            // Define table.
            let def_receipt = submit_one(&world, database_id, next_retry(), Vec::new(), vec![adapter::Mutation::Define(def.clone())]).await;
            assert!(matches!(def_receipt.adapter, Some(Evidence::Applied { .. })));

            // Track exact commit versions per place so every AssertFailed competitor_version is checked against ground truth.
            let mut place_versions: BTreeMap<Vec<u8>, Vec<u64>> = BTreeMap::new();
            let places: Vec<Vec<u8>> = (0..4u8).map(|p| vec![b'p', b'0' + p]).collect();

            // Seed initial values on all 4 places.
            for (idx, place) in places.iter().enumerate() {
                let mut cols = BTreeMap::new();
                cols.insert("v".to_owned(), Term::Value(TypedValue::Int64(idx as i64)));
                let put = adapter::Mutation::Put {
                    table: table.clone(),
                    row: adapter::PutRow {
                        bound_debits: Default::default(),
                        id: place.clone(),
                        place: place.clone(),
                        units: Default::default(),
                        valid_from: None,
                        valid_to: None,
                        expires: None,
                        columns: cols,
                    },
                };
                let r = submit_one(&world, database_id, next_retry(), Vec::new(), vec![put]).await;
                assert!(matches!(r.adapter, Some(Evidence::Applied { .. })));
                place_versions.entry(place.clone()).or_default().push(r.basis.position());
            }

            let mut conflicts_checked = 0usize;
            let mut multi_guard_checked = 0usize;
            for step in 0..24u64 {
                if step % 6 == 3 {
                    world.flush_checked("cas-flush").await;
                }
                if step % 8 == 5 {
                    world.restart().await;
                }

                // Mutate one chosen place unconditionally to advance its commit version.
                let mutated_idx = rng.below(places.len() as u64) as usize;
                let mutated_place = places[mutated_idx].clone();
                let mut cols = BTreeMap::new();
                cols.insert("v".to_owned(), Term::Value(TypedValue::Int64((step + 10) as i64)));
                let put = adapter::Mutation::Put {
                    table: table.clone(),
                    row: adapter::PutRow {
                        bound_debits: Default::default(),
                        id: mutated_place.clone(),
                        place: mutated_place.clone(),
                        units: Default::default(),
                        valid_from: None,
                        valid_to: None,
                        expires: None,
                        columns: cols,
                    },
                };
                let r = submit_one(&world, database_id, next_retry(), Vec::new(), vec![put]).await;
                assert!(matches!(r.adapter, Some(Evidence::Applied { .. })));
                place_versions.entry(mutated_place.clone()).or_default().push(r.basis.position());

                // Build 1-or-2 Unchanged guards referencing stale `since` positions and verify exact earliest `(competitor, guard_index)`.
                let guard_count = 1 + (rng.below(2) as usize);
                let mut guards = Vec::with_capacity(guard_count);
                let mut expected: Option<(u64, usize)> = None;
                for g_idx in 0..guard_count {
                    let p_idx = if g_idx == 0 {
                        mutated_idx
                    } else {
                        rng.below(places.len() as u64) as usize
                    };
                    let place = &places[p_idx];
                    let versions = &place_versions[place];
                    let pick = rng.below(versions.len() as u64) as usize;
                    let since = versions[pick];
                    let earliest = versions.iter().copied().find(|&v| v > since);
                    if let Some(comp) = earliest {
                        expected = Some(match expected {
                            Some((cur_v, cur_g)) if (cur_v, cur_g) <= (comp, g_idx) => (cur_v, cur_g),
                            _ => (comp, g_idx),
                        });
                    }
                    let pred = Predicate {
                        table: table.clone(),
                        places: BTreeSet::from([place.clone()]),
                        families: BTreeSet::new(),
                        valid: ValidSelect::All,
                        filter: None,
                    };
                    guards.push(Guard::Unchanged { predicate: pred, since });
                }

                let probe = submit_one(&world, database_id, next_retry(), guards, Vec::new()).await;
                match (expected, &probe.adapter) {
                    (Some((exp_comp, exp_guard)), Some(Evidence::Refused(Refusal::AssertFailed { guard, competitor }) | Evidence::Unrecorded(Refusal::AssertFailed { guard, competitor }))) => {
                        assert_eq!(
                            (*guard, *competitor),
                            (exp_guard, Some(exp_comp)),
                            "seed {seed} step {step}: AssertFailed reported wrong (guard, competitor_version)",
                        );
                        conflicts_checked += 1;
                        if guard_count == 2 {
                            multi_guard_checked += 1;
                        }
                    }
                    (None, Some(Evidence::Validated { .. })) => {}
                    (exp, got) => panic!("seed {seed} step {step}: expected {exp:?}, got {got:?}"),
                }
            }
            assert!(conflicts_checked >= 8, "seed {seed}: expected at least 8 verified AssertFailed conflicts, got {conflicts_checked}");
            assert!(multi_guard_checked >= 1, "seed {seed}: expected multi-guard earliest-competitor tie-breaking coverage");
            let world = Arc::try_unwrap(world).unwrap_or_else(|_| panic!("seed {seed}: world still shared"));
            world.placed.stop().await;
        });
    }
}

#[test]
fn boundary_cut_empty_wake_failover_and_park_wake_stress() {
    for seed in 1..=8u64 {
        let (deterministic, clock) = ticking_effects(seed ^ 0xB008_0000);
        let effects = deterministic.effects();
        deterministic.block_on(async move {
            let mut rng = Rng::new(seed, 0xB008);
            let principal = placed::eraser().await;
            let started = Instant::now();
            let world = Arc::new(World {
                placed: Placed::start_simulated(local_for(&effects), &effects, None).await,
                principal,
                started,
                keeper_clock_us: AtomicI64::new(0),
                check_writer: Default::default(),
                seed,
                keyrings: Default::default(),
                time: Default::default(),
                lease: Default::default(),
                edges: Default::default(),
                recovery: Default::default(),
                reads: Default::default(),
            });
            clock.set(Arc::downgrade(&world)).unwrap();
            let journal = Mutex::new(Journal::default());
            setup(&world, &journal).await;

            for cycle in 0..4u64 {
                // Write rows, park to cold, wake on an empty segment, immediately failover (producing FlushCut::Boundary { through_tx: None }
                // over the opened parked root), serve concurrent writes, flush, compact, and restart again.
                for seq in 0..3u64 {
                    let key = 1 + rng.below(KEYS as u64) as i64;
                    let op = if seq == 2 && rng.chance(300) {
                        Op::Increment { key, tag: format!("bw-{cycle}-{seq}") }
                    } else {
                        Op::Insert { key, tag: format!("bw-{cycle}-{seq}") }
                    };
                    for outcome in world.settle(&op).await {
                        journal.lock().unwrap().attempts.push(Attempt { actor: "bw".into(), op: op.clone(), outcome });
                    }
                }
                world.run_erasure_and_reclaim().await;
                world.sync_keeper_clock();
                world.placed.park_and_wake(DB).await;
                // Empty wake segment -> failover -> FlushCut::Boundary { through_tx: None } republishing the parked root.
                world.restart().await;

                // Immediately write more rows + transfers after empty-wake failover and flush + restart.
                let post_op = Op::Insert { key: 1 + (cycle as i64 % KEYS), tag: format!("post-bw-{cycle}") };
                for outcome in world.settle(&post_op).await {
                    journal.lock().unwrap().attempts.push(Attempt { actor: "bw-post".into(), op: post_op.clone(), outcome });
                }
                let xfer = Op::Transfer { from: 1, to: 2, amount: 2 };
                for outcome in world.settle(&xfer).await {
                    journal.lock().unwrap().attempts.push(Attempt { actor: "bw-xfer".into(), op: xfer.clone(), outcome });
                }
                world.flush_checked(&format!("bw-cycle-{cycle}")).await;
                world.compact_traced(&format!("bw-cycle-{cycle}")).await;
                world.restart().await;
            }

            final_checks(&world, &journal, "boundary-park-wake", SwarmProfile::Regression).await;
            let world = Arc::try_unwrap(world).unwrap_or_else(|_| panic!("seed {seed}: world still shared"));
            world.placed.stop().await;
        });
    }
}

#[test]
fn bitemporal_fork_branch_isolation_erasure_and_reclaim_dst() {
    use rtdb_fold_persisted::{durable_roots::ForkCut, meta::DEFAULT_HISTORY_WINDOW};
    use uuid::Uuid;

    for seed in 1..=6u64 {
        let (deterministic, clock) = ticking_effects(seed ^ 0xF02B_0000);
        let effects = deterministic.effects();
        deterministic.block_on(async move {
            let principal = placed::eraser().await;
            let started = Instant::now();
            let world = Arc::new(World {
                placed: Placed::start_simulated(local_for(&effects), &effects, None).await,
                principal: Arc::clone(&principal),
                started,
                keeper_clock_us: AtomicI64::new(0),
                check_writer: Default::default(),
                seed,
                keyrings: Default::default(),
                time: Default::default(),
                lease: Default::default(),
                edges: Default::default(),
                recovery: Default::default(),
                reads: Default::default(),
            });
            clock.set(Arc::downgrade(&world)).unwrap();
            let query_db = |db_name: &str, sql: &str| {
                let node = &world.placed.node;
                let principal = Arc::clone(&principal);
                let db_name = db_name.to_owned();
                let sql = sql.to_owned();
                async move {
                    let mut session = node.session(&db_name, principal).unwrap();
                    let mut cursor = session.query_sql(&sql, vec![]).await.unwrap();
                    let mut out = Vec::new();
                    while let Some(batch) = cursor.next_batch().await.unwrap() {
                        let rb = batch.as_record_batch();
                        for r in 0..rb.num_rows() {
                            out.push(
                                rb.schema()
                                    .fields()
                                    .iter()
                                    .enumerate()
                                    .map(|(c, f)| read_value(f, rb.column(c).as_ref(), r).unwrap())
                                    .collect::<Vec<_>>(),
                            );
                        }
                    }
                    out
                }
            };
            let exec_db = |db_name: &str, sql: &str| {
                let node = &world.placed.node;
                let principal = Arc::clone(&principal);
                let db_name = db_name.to_owned();
                let sql = sql.to_owned();
                async move {
                    let mut session = node.session(&db_name, principal).unwrap();
                    let res = session
                        .state_mut()
                        .execute_tx(vec![TxOp::sql(sql, None)], AutonomousTxOptions::default())
                        .await
                        .unwrap();
                    assert!(res.committed(), "exec on {db_name} failed: {:?}", res.error());
                    (res.tx_key().tx_id.0 as u64, res.tx_key().system_time)
                }
            };

            // Seed parent state before fork.
            world.sync_keeper_clock();
            exec_db(DB, "CREATE INDEX docs_n ON docs (n, _id)").await;
            let (v1, t1) = exec_db(DB, "INSERT INTO docs RECORDS {_id: 1, val: 'p-1', n: 10}, {_id: 2, val: 'p-2', n: 20}, {_id: 3, val: 'p-3', n: 30}").await;
            world.sync_keeper_clock();
            let (_v2, _t2) = exec_db(DB, "UPDATE docs SET val = 'p-2-v2', n = 21 WHERE _id = 2").await;
            world.sync_keeper_clock();

            let parent_id = world.placed.database_id(DB);
            let parent_seat = world.placed.seat(DB);
            let (at, root) = parent_seat.maintenance().retained_root(None).await.unwrap();

            // 1. Head fork child.
            let head_child_id = Uuid::from_u128(0xF000_0000 + u128::from(seed) * 10 + 1);
            world
                .placed
                .cell
                .logs()
                .bear_fork(head_child_id, parent_id, at, root, ForkCut::Head, DEFAULT_HISTORY_WINDOW)
                .await
                .unwrap();
            world.placed.attach_existing("child_head", head_child_id).await;

            // 2. Exact historical bitemporal fork at (v1, t1) — must see _id=2 as 'p-2' (n=20), NOT 'p-2-v2' (n=21)!
            let exact_child_id = Uuid::from_u128(0xF000_0000 + u128::from(seed) * 10 + 2);
            world
                .placed
                .cell
                .logs()
                .bear_fork(
                    exact_child_id,
                    parent_id,
                    at,
                    root,
                    ForkCut::Exact { position: v1, time: t1, cap: None, valid_time: None },
                    DEFAULT_HISTORY_WINDOW,
                )
                .await
                .unwrap();
            world.placed.attach_existing("child_exact", exact_child_id).await;

            // Verify immediate fork isolation and exact bitemporal cut before divergent writes.
            let head_rows = query_db("child_head", "SELECT _id, val, n FROM docs ORDER BY _id").await;
            assert_eq!(
                head_rows,
                vec![
                    vec![Value::I64(1), Value::Utf8("p-1".into()), Value::I64(10)],
                    vec![Value::I64(2), Value::Utf8("p-2-v2".into()), Value::I64(21)],
                    vec![Value::I64(3), Value::Utf8("p-3".into()), Value::I64(30)],
                ],
                "seed {seed}: head fork mismatch",
            );
            let exact_rows = query_db("child_exact", "SELECT _id, val, n FROM docs ORDER BY _id").await;
            assert_eq!(
                exact_rows,
                vec![
                    vec![Value::I64(1), Value::Utf8("p-1".into()), Value::I64(10)],
                    vec![Value::I64(2), Value::Utf8("p-2".into()), Value::I64(20)],
                    vec![Value::I64(3), Value::Utf8("p-3".into()), Value::I64(30)],
                ],
                "seed {seed}: exact bitemporal fork saw post-cut version",
            );

            // Divergent writes on parent and both children.
            world.sync_keeper_clock();
            exec_db(DB, "INSERT INTO docs RECORDS {_id: 4, val: 'p-only', n: 40}").await;
            exec_db("child_head", "INSERT INTO docs RECORDS {_id: 5, val: 'ch-only', n: 50}").await;
            exec_db("child_exact", "UPDATE docs SET val = 'ce-upd', n = 22 WHERE _id = 2").await;

            // Parent erases _id = 3 (inherited by both children!).
            exec_db(DB, "ERASE FROM docs WHERE _id = 3").await;
            // Child erases _id = 1 locally (must NOT erase _id = 1 in parent or sibling!).
            exec_db("child_head", "ERASE FROM docs WHERE _id = 1").await;

            // Flush, compact, run erasure & reclaim, and restart ALL THREE databases.
            for name in [DB, "child_head", "child_exact"] {
                world.sync_keeper_clock();
                world.placed.flush(name).await;
                world.placed.compact_all(name).await;
                let id = world.placed.database_id(name);
                let _ = world.placed.cell.collector().run_erasures(id).await;
                world.placed.restart(name).await;
            }

            // Re-verify isolation + parent-to-child erase propagation + reclaim preservation after restart!
            let p_after = query_db(DB, "SELECT _id, val FROM docs ORDER BY _id").await;
            assert_eq!(
                p_after,
                vec![
                    vec![Value::I64(1), Value::Utf8("p-1".into())],
                    vec![Value::I64(2), Value::Utf8("p-2-v2".into())],
                    vec![Value::I64(4), Value::Utf8("p-only".into())],
                ],
                "seed {seed}: parent state corrupted by child writes/erases or reclaim",
            );
            let ch_after = query_db("child_head", "SELECT _id, val FROM docs ORDER BY _id").await;
            assert_eq!(
                ch_after,
                vec![
                    vec![Value::I64(2), Value::Utf8("p-2-v2".into())],
                    vec![Value::I64(5), Value::Utf8("ch-only".into())],
                ],
                "seed {seed}: child_head failed isolation or parent erase propagation",
            );
            let ce_after = query_db("child_exact", "SELECT _id, val FROM docs ORDER BY _id").await;
            assert_eq!(
                ce_after,
                vec![
                    vec![Value::I64(1), Value::Utf8("p-1".into())],
                    vec![Value::I64(2), Value::Utf8("ce-upd".into())],
                ],
                "seed {seed}: child_exact failed isolation or parent erase propagation",
            );

            let world = Arc::try_unwrap(world).unwrap_or_else(|_| panic!("seed {seed}: world still shared"));
            world.placed.stop().await;
        });
    }
}

#[test]
fn cold_manifest_graduation_offload_erasure_and_restart_dst() {
    use rtdb_maintenance::{MergeConfig, compact::cold_tier::ColdTierPolicy};

    for seed in 1..=4u64 {
        let (deterministic, clock) = ticking_effects(seed ^ 0xC01D_0000);
        let effects = deterministic.effects();
        deterministic.block_on(async move {
            let principal = placed::eraser().await;
            let started = Instant::now();
            // Configure immediate cold Parquet graduation + ColdManifest offload for historical runs aged past 1970-01-01.
            let merge_config = MergeConfig::default()
                .with_cold_tier(Some(ColdTierPolicy {
                    warm_window: Duration::ZERO,
                    ..ColdTierPolicy::default()
                }))
                .with_cold_promotion_now(Some(Timestamp(30 * 86_400_000_000)));
            let world = Arc::new(World {
                placed: Placed::start_simulated(local_for(&effects), &effects, Some(merge_config)).await,
                principal: Arc::clone(&principal),
                started,
                keeper_clock_us: AtomicI64::new(0),
                check_writer: Default::default(),
                seed,
                keyrings: Default::default(),
                time: Default::default(),
                lease: Default::default(),
                edges: Default::default(),
                recovery: Default::default(),
                reads: Default::default(),
            });
            clock.set(Arc::downgrade(&world)).unwrap();

            // Write finite valid-time historical rows (1970-01-01T00:00:00Z..00:00:10Z) PLUS live current rows across
            // multiple flushes so compaction routes bounded historical versions into `r19700101` (FileClass::Historical),
            // graduates them to cold Parquet, and offloads them into immutable ColdManifests.
            let exec_sql = |sql: String| {
                let node = &world.placed.node;
                let principal = Arc::clone(&principal);
                async move {
                    let mut session = node.session(DB, principal).unwrap();
                    let res = session
                        .state_mut()
                        .execute_tx(vec![TxOp::sql(sql, None)], AutonomousTxOptions::default())
                        .await
                        .unwrap();
                    assert!(res.committed(), "cold sql failed: {:?}", res.error());
                    res.tx_key().system_time.0
                }
            };
            let read_bitemporal = |sql: String| {
                let node = &world.placed.node;
                let principal = Arc::clone(&principal);
                async move {
                    let mut session = node.session(DB, principal).unwrap();
                    let mut cursor = session.query_sql(&sql, vec![]).await.unwrap();
                    let mut rows = Vec::new();
                    while let Some(batch) = cursor.next_batch().await.unwrap() {
                        let rb = batch.as_record_batch();
                        for r in 0..rb.num_rows() {
                            rows.push(Row {
                                id: int(&read_value(rb.schema().field(0), rb.column(0).as_ref(), r).unwrap()),
                                val: text(&read_value(rb.schema().field(1), rb.column(1).as_ref(), r).unwrap()),
                                n: int(&read_value(rb.schema().field(2), rb.column(2).as_ref(), r).unwrap()),
                            });
                        }
                    }
                    rows
                }
            };
            let read_valid = |valid_ts: &str| {
                read_bitemporal(format!(
                    "SELECT _id, val, n FROM docs FOR VALID_TIME AS OF TIMESTAMP '{valid_ts}' ORDER BY _id"
                ))
            };
            // `storage_law::SplitReads` (`RTDB.System.Sim.splitReads`): every AS-OF cut and the valid-time read answer
            // the same through every split they are read through, hot, graduated, offloaded and restarted.
            let mut split_reads = storage_law::SplitReads::default();
            let mut judge_split = |section: &str, cut: i64, split: &str, rows: Vec<Row>| {
                if let Err(violation) = split_reads.observe(section, cut, split, rows) {
                    panic!("seed {seed}: {violation}");
                }
            };
            const VALID_CUT: i64 = 500_000;
            let mut cuts: Vec<(i64, Vec<Row>)> = Vec::new();
            for round in 0..4i64 {
                let mut cut_ts = 0i64;
                for key in 1..=4i64 {
                    let tag = format!("cold-s{seed}-r{round}-k{key}");
                    let sql = if round < 2 {
                        // Bounded valid-time rows on 1970-01-01 -> finite recency -> routes to `r19700105` Historical run!
                        format!(
                            "INSERT INTO docs RECORDS {{_id: {key}, val: '{tag}', n: {round}, _valid_from: TIMESTAMP '1970-01-01T00:00:0{round}Z', _valid_to: TIMESTAMP '1970-01-01T00:00:0{}Z'}}",
                            round + 1
                        )
                    } else {
                        // Unbounded current rows -> stay in `rc` Current run alongside offloaded historical cold runs.
                        format!("INSERT INTO docs RECORDS {{_id: {key}, val: '{tag}', n: {round}}}")
                    };
                    cut_ts = cut_ts.max(exec_sql(sql).await);
                }
                world.flush_checked(&format!("cold-round-{round}")).await;
                let ts = timestamp_literal(cut_ts);
                let snap = read_bitemporal(format!(
                    "SELECT _id, val, n FROM docs FOR SYSTEM_TIME AS OF {ts} FOR VALID_TIME AS OF {ts} ORDER BY _id"
                )).await;
                judge_split("docs", cut_ts, "hot", snap.clone());
                cuts.push((cut_ts, snap));
            }
            judge_split("docs valid-time", VALID_CUT, "hot", read_valid("1970-01-01T00:00:00.500000Z").await);

            // Trigger compaction (graduating aged `r19700105` runs to cold Parquet) AND cold-manifest offload.
            world.sync_keeper_clock();
            let (total_jobs, offloads) = world.placed.compact_and_offload(DB).await;
            assert!(total_jobs > 0, "seed {seed}: expected compaction/offload jobs to run");
            world.flush_checked("post-cold-offload").await;
            let (_, offloads_pass2) = world.placed.compact_and_offload(DB).await;
            let total_offloads = offloads + offloads_pass2;
            let head_after_offload = world.placed.head(DB).await;
            let docs_table = rtdb_value::id::TableRef::new("public", "docs");
            let archive = head_after_offload.meta.cold_archive(&docs_table);
            assert!(
                total_offloads > 0 || archive.is_some_and(|a| !a.manifests.is_empty()),
                "seed {seed}: expected at least one ColdManifest offload (total_offloads={total_offloads}, cold_archive={archive:?})",
            );

            // A change feed resuming from genesis reads every write, the offloaded historical ones included.
            let captured = rtdb_database::read_capture::CapturedHead::from(head_after_offload.clone());
            let files = world.placed.seat(DB).handle().files();
            let feed_memory = rtdb_budget::memory::MemoryBudget::new(64 << 20);
            let batches = rtdb_database::retained_batches::read_applied_batches(
                &captured, &files, &feed_memory, &BTreeSet::from([docs_table.clone()]), 0, u64::MAX,
            ).await.unwrap();
            let fed: BTreeSet<String> = batches.iter().flat_map(|batch| &batch.writes).filter_map(|write| match &write.event.operation {
                rtdb_format::event::StoredOperation::Put(cells) => cells.get("val").map(text),
                _ => None,
            }).collect();
            for round in 0..4i64 {
                for key in 1..=4i64 {
                    let tag = format!("cold-s{seed}-r{round}-k{key}");
                    assert!(fed.contains(&tag), "seed {seed}: the change feed dropped {tag} after cold-manifest offload: {fed:?}");
                }
            }

            // Verify historical valid-time full scan AND point read served from offloaded cold Parquet / ColdManifests!
            let cold_v0 = read_valid("1970-01-01T00:00:00.500000Z").await;
            assert_eq!(cold_v0.len(), 4, "seed {seed}: expected 4 bounded-valid-time cold rows at t=0.5s, got {cold_v0:?}");
            judge_split("docs valid-time", VALID_CUT, "cold-manifest", cold_v0);
            let checked_parquet = verify_cold_parquet_corruption_controls(
                &world,
                "docs",
                "SELECT _id, val, n FROM docs FOR VALID_TIME AS OF TIMESTAMP '1970-01-01T00:00:00.500000Z' ORDER BY _id",
            )
            .await;
            assert!(
                checked_parquet > 0,
                "seed {seed}: expected cold Parquet corruption control to verify at least one closed object"
            );
            let cold_point = read_bitemporal(
                "SELECT _id, val, n FROM docs FOR VALID_TIME AS OF TIMESTAMP '1970-01-01T00:00:00.500000Z' WHERE _id = 1".to_owned(),
            ).await;
            assert_eq!(
                cold_point,
                vec![Row { id: 1, val: format!("cold-s{seed}-r0-k1"), n: 0 }],
                "seed {seed}: point read over offloaded ColdManifest disagreed",
            );

            // Every historical bitemporal AS-OF cut reads through the cold manifests as it read hot.
            for (cut_ts, _) in &cuts {
                let ts = timestamp_literal(*cut_ts);
                let actual = read_bitemporal(format!(
                    "SELECT _id, val, n FROM docs FOR SYSTEM_TIME AS OF {ts} FOR VALID_TIME AS OF {ts} ORDER BY _id"
                )).await;
                judge_split("docs", *cut_ts, "cold-manifest", actual);
            }

            // Erase key 2 (residing in both offloaded cold Parquet and current runs), flush, compact/offload, reclaim, and restart!
            let erase_out = world.execute(&Op::Erase { key: 2 }).await;
            assert!(matches!(erase_out, Outcome::Committed(_)), "seed {seed}: erase failed: {erase_out:?}");
            world.flush_checked("post-cold-erase").await;
            let _ = world.placed.compact_and_offload(DB).await;
            world.run_erasure_and_reclaim().await;
            world.restart().await;

            // Verify key 2 is absent across current, bounded-valid-time cold reads (scan + point), and ALL historical AS-OF cuts!
            let current_after = world.rows_at(None).await;
            assert!(
                current_after.iter().all(|r| r.id != 2) && current_after.len() == 3,
                "seed {seed}: erased key 2 resurrected or other keys lost after cold restart: {current_after:?}",
            );
            let cold_v0_after = read_valid("1970-01-01T00:00:00.500000Z").await;
            assert!(
                cold_v0_after.iter().all(|r| r.id != 2) && cold_v0_after.len() == 3,
                "seed {seed}: erased key 2 resurrected in cold manifest valid-time read: {cold_v0_after:?}",
            );
            let cold_point_erased = read_bitemporal(
                "SELECT _id, val, n FROM docs FOR VALID_TIME AS OF TIMESTAMP '1970-01-01T00:00:00.500000Z' WHERE _id = 2".to_owned(),
            ).await;
            assert!(
                cold_point_erased.is_empty(),
                "seed {seed}: erased key 2 resurrected in cold manifest point read: {cold_point_erased:?}",
            );
            let cold_point_survivor = read_bitemporal(
                "SELECT _id, val, n FROM docs FOR VALID_TIME AS OF TIMESTAMP '1970-01-01T00:00:00.500000Z' WHERE _id = 1".to_owned(),
            ).await;
            assert_eq!(
                cold_point_survivor,
                vec![Row { id: 1, val: format!("cold-s{seed}-r0-k1"), n: 0 }],
                "seed {seed}: surviving key 1 lost in cold manifest point read after restart",
            );
            // The erase of key 2 starts a new section: its expected reads are the hot reads less key 2 (`LogicalErasure`),
            // and the reads after offload, reclaim and restart must answer them (`splitReads`).
            for (cut_ts, expected_rows) in &cuts {
                let expected_minus_erased: Vec<Row> = expected_rows.iter().filter(|r| r.id != 2).cloned().collect();
                judge_split("docs erased {2}", *cut_ts, "hot less the erased key", expected_minus_erased);
                let ts = timestamp_literal(*cut_ts);
                let actual = read_bitemporal(format!(
                    "SELECT _id, val, n FROM docs FOR SYSTEM_TIME AS OF {ts} FOR VALID_TIME AS OF {ts} ORDER BY _id"
                )).await;
                judge_split("docs erased {2}", *cut_ts, "after offload, reclaim and restart", actual);
            }

            let world = Arc::try_unwrap(world).unwrap_or_else(|_| panic!("seed {seed}: world still shared"));
            world.placed.stop().await;
        });
    }
}
