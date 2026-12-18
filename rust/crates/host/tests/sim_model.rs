#![recursion_limit = "256"]

//! Seeded model-based simulation of one placed Multi database: concurrent SQL clients race flushes, compactions,
//! writer restarts and erasures, and every observation is checked against a reference rebuilt from the database's own
//! bitemporal history.
//!
//! Every write tags the version it creates with a value unique to that operation, so the history read back names, for
//! each version, the operation that made it. The oracles then judge that history against what the clients were told:
//!
//! - acknowledged durability: an acknowledged write's version is in the history, at the acknowledged system time;
//! - no phantom writes: no definitely refused write and no erased version ever appears;
//! - serial history: per row, versions tile system time, and an increment's version is its predecessor's plus one;
//! - exact cut: the current answer, and every `FOR SYSTEM_TIME AS OF` answer, equals the history sliced at that instant;
//! - atomic transfers: every answer of the transfer table sums to the opening balance;
//! - index agreement: an ordered read served by the declared index equals the reference ordering;
//! - no resurrection: all of the above still hold after a final flush, compaction and restart.
//!
//! `RTDB_SIM_MODEL_SEED=<n>` replays one seed; `RTDB_SIM_MODEL_SEEDS=<count>` sweeps seeds `1..=count`
//! (default 4) and `RTDB_SIM_MODEL_FIRST=<n>` moves the sweep's first seed. Every failure names its seed.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, atomic::{AtomicI64, Ordering}},
    time::{Duration, Instant},
};

use rtdb_columnar::read_value;
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_session::{node_runtime::NodeServices, session::AutonomousTxOptions};
use rtdb_tx::TxOp;
use rtdb_value::{
    error::{Anomaly, OutcomeEffect, Result},
    timestamp::Timestamp,
    value::Value,
};

#[path = "support/placed.rs"]
mod placed;
use placed::Placed;

const DB: &str = "rtdb";
const KEYS: i64 = 6;
const ACCOUNTS: i64 = 4;
const OPENING_BALANCE: i64 = 100;
const VALID_FOREVER: &str = "TIMESTAMP '2200-01-01T00:00:00Z'";

struct CatalogFixtures;
impl CatalogMetrics for CatalogFixtures {
    fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> {
        Ok(CatalogRows::new(Vec::new(), Arc::new(())))
    }
}

fn local() -> NodeServices {
    rtdb_host::node_assembly::local_services(&rtdb_effects::system::effects(), Arc::new(CatalogFixtures))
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
    fn statements(&self) -> Vec<String> {
        match self {
            Self::Insert { key, tag } => vec![format!(
                "INSERT INTO docs RECORDS {{_id: {key}, val: '{tag}', n: 0, body: 'tok{key} {tag}'}}"
            )],
            Self::Increment { key, tag } => vec![format!(
                "UPDATE docs SET n = n + 1, val = '{tag}', body = 'tok{key} {tag}' WHERE _id = {key}"
            )],
            Self::Delete { key } => vec![format!("DELETE FROM docs WHERE _id = {key}")],
            Self::Transfer { from, to, amount } | Self::InteractiveTransfer { from, to, amount } => vec![
                format!("UPDATE acct SET bal = bal - {amount} WHERE _id = {from}"),
                format!("UPDATE acct SET bal = bal + {amount} WHERE _id = {to}"),
            ],
            Self::RollbackInsert { key, tag } => vec![format!(
                "INSERT INTO docs RECORDS {{_id: {key}, val: '{tag}', n: 777, body: 'tok{key} {tag}'}}"
            )],
            Self::Erase { key } => vec![format!("ERASE FROM docs WHERE _id = {key}")],
        }
    }

    fn tag(&self) -> Option<&str> {
        match self {
            Self::Insert { tag, .. } | Self::Increment { tag, .. } | Self::RollbackInsert { tag, .. } => Some(tag),
            _ => None,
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

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Row {
    id: i64,
    val: String,
    n: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Version {
    row: Row,
    from: i64,
    to: Option<i64>,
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

/// The world one seed runs in: the placed node its clients and maintenance share.
struct World {
    placed: Placed,
    principal: Arc<rtdb_auth::Principal>,
    started: Instant,
    keeper_clock_us: AtomicI64,
    seed: u64,
}

impl World {
    /// Advances `KeeperCell`'s manual wall clock in lockstep with real elapsed time so Logkeeper's X-7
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

    async fn rows(&self, sql: &str) -> std::result::Result<Vec<Vec<Value>>, Anomaly> {
        let mut session = self.session().await?;
        let mut cursor = session.query_sql(sql, vec![]).await?;
        let mut rows = Vec::new();
        while let Some(batch) = cursor.next_batch().await? {
            let batch = batch.as_record_batch();
            let schema = batch.schema();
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
        }
        Ok(rows)
    }

    /// Reads `sql`, retrying only while the database is between writers.
    async fn read(&self, sql: &str) -> Vec<Vec<Value>> {
        let mut last = None;
        for attempt in 0..200u64 {
            match self.rows(sql).await {
                Ok(rows) => return rows,
                Err(error) => last = Some(error),
            }
            tokio::time::sleep(Duration::from_millis(5 * (attempt + 1).min(20))).await;
        }
        panic!("seed {}: read never completed: {sql}: {last:?}", self.seed)
    }

    async fn execute(&self, op: &Op) -> Outcome {
        self.sync_keeper_clock();
        let mut session = match self.session().await {
            Ok(session) => session,
            Err(error) => return Outcome::Refused(format!("session: {}", error.code.name)),
        };
        match op {
            Op::RollbackInsert { .. } => {
                let settings = rtdb_session::session::TransactionSettings {
                    access: Some(rtdb_session::session::AccessSettings::ReadWrite(Default::default())),
                    ..Default::default()
                };
                if let Err(error) = session.state_mut().begin_with(settings) {
                    return Outcome::Refused(error.code.name.to_owned());
                }
                for sql in op.statements() {
                    if let Err(error) = session.state_mut().execute_operation(TxOp::Sql { sql, args: None }).await {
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
                // Snapshot read inside the interactive write transaction before updating both accounts.
                if let Ok(mut cursor) = session.query_sql(&format!("SELECT bal FROM acct WHERE _id = {from}"), vec![]).await {
                    while let Ok(Some(_)) = cursor.next_batch().await {}
                }
                for sql in op.statements() {
                    if let Err(error) = session.state_mut().execute_operation(TxOp::Sql { sql, args: None }).await {
                        let _ = session.state_mut().rollback_tx();
                        return Outcome::Refused(error.code.name.to_owned());
                    }
                }
                return match session.state_mut().commit_tx(None).await {
                    Ok(rtdb_session::session::CommitResult::Executed(result)) if result.committed() => {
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
        let operations = op.statements().into_iter().map(|sql| TxOp::Sql { sql, args: None }).collect();
        match session.state_mut().execute_tx(operations, AutonomousTxOptions::default()).await {
            Ok(result) if result.committed() => Outcome::Committed(result.tx_key().system_time),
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
        if matches!(op, Op::RollbackInsert { .. }) {
            return vec![self.execute(op).await];
        }
        let mut outcomes = Vec::new();
        for attempt in 0..8u64 {
            let outcome = self.execute(op).await;
            let done = !matches!(outcome, Outcome::Refused(_));
            outcomes.push(outcome);
            if done {
                break;
            }
            tokio::time::sleep(Duration::from_millis(3 * (attempt + 1).min(10))).await;
        }
        outcomes
    }

    async fn history(&self) -> Vec<Version> {
        let sql = format!(
            "SELECT _id, val, n, _system_from, _system_to FROM docs FOR SYSTEM_TIME ALL FOR VALID_TIME AS OF {VALID_FOREVER}"
        );
        let mut versions: Vec<Version> = self
            .read(&sql)
            .await
            .iter()
            .map(|row| Version {
                row: Row { id: int(&row[0]), val: text(&row[1]), n: int(&row[2]) },
                from: micros(&row[3]).expect("a version has a system start"),
                to: micros(&row[4]),
            })
            .collect();
        versions.sort_by(|a, b| (a.row.id, a.from).cmp(&(b.row.id, b.from)));
        versions
    }

    async fn rows_at(&self, at: Option<i64>) -> Vec<Row> {
        let sql = match at {
            None => "SELECT _id, val, n FROM docs".to_owned(),
            Some(at) => format!(
                "SELECT _id, val, n FROM docs FOR SYSTEM_TIME AS OF {} FOR VALID_TIME AS OF {VALID_FOREVER}",
                timestamp_literal(at)
            ),
        };
        let mut rows: Vec<Row> = self
            .read(&sql)
            .await
            .iter()
            .map(|row| Row { id: int(&row[0]), val: text(&row[1]), n: int(&row[2]) })
            .collect();
        rows.sort();
        rows
    }

    async fn indexed_order(&self) -> Vec<(i64, i64)> {
        self.sync_keeper_clock();
        self.read("SELECT _id, n FROM docs WHERE n >= 0 ORDER BY n, _id")
            .await
            .iter()
            .map(|row| (int(&row[0]), int(&row[1])))
            .collect()
    }

    async fn search_hits(&self, token: &str) -> Vec<i64> {
        self.sync_keeper_clock();
        let sql = format!("SELECT _id FROM docs WHERE MATCH(body, '{token}') ORDER BY _id");
        self.read(&sql).await.iter().map(|row| int(&row[0])).collect()
    }

    async fn compact_traced(&self, label: &str) {
        let verbose = std::env::var_os("RTDB_SIM_VERBOSE").is_some();
        let (seat, db_id) = (self.placed.seat(DB), self.placed.database_id(DB));
        let cancellation = tokio_util::sync::CancellationToken::new();
        let mut applied_at_root: BTreeSet<((u64, [u8; 32]), String)> = BTreeSet::new();
        for pass in 0..128usize {
            let Some(root) = seat.maintenance().job_root().await.unwrap() else { return };
            let comp = self.placed.cell.jobs().compaction_requests(db_id, root).await.unwrap();
            let art = self.placed.cell.jobs().artefact_requests(db_id, root, &cancellation).await.unwrap();
            let sec = self.placed.cell.jobs().section_requests(db_id, root).await.unwrap().complete().unwrap();
            if verbose {
                eprintln!(
                    "[sim_model seed={}] {label} pass={pass} root={root:?} comp={} art={} sec={}",
                    self.seed, comp.len(), art.len(), sec.len()
                );
            }
            let mut requests = comp;
            requests.extend(art);
            requests.extend(sec);
            let mut applied = false;
            let root_id = (root.through, root.digest);
            for request in requests {
                if verbose {
                    eprintln!("[sim_model seed={}] {label} pass={pass} dispatch {request:?}", self.seed);
                }
                let decision = self.placed.apply_job(DB, request.clone()).await;
                if verbose {
                    eprintln!("[sim_model seed={}] {label} pass={pass} decision={decision:?}", self.seed);
                }
                if decision == Some(rtdb_catalog::Decision::Applied) {
                    applied = true;
                    let key = (root_id, format!("{:?}", request.job));
                    assert!(
                        applied_at_root.insert(key.clone()),
                        "seed {}: {label} maintenance loop re-applied identical job {:?} at unchanged root {:?}!",
                        self.seed, request.job, root_id
                    );
                }
            }
            if !applied {
                return;
            }
        }
        panic!("seed {}: {label} compact_traced exceeded 128 passes!", self.seed);
    }

    async fn flush_checked(&self, label: &str) {
        self.sync_keeper_clock();
        for attempt in 0..3u8 {
            match self.placed.seat(DB).maintenance().retained_root(None).await {
                Ok(_) => return,
                Err(error)
                    if attempt < 2
                        && error.code == rtdb_fold_persisted::errors::BASIS_RETIRED
                        && error.message.as_deref() == Some("No retained root covers the requested position") =>
                {
                    // With `due_reporter: None`, a transient `cover_unrooted` race leaves a restarted
                    // writer's opened root withheld; settle erasures and retry so a fresh root covers it.
                    self.run_erasure_and_reclaim().await;
                    self.sync_keeper_clock();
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
        let _ = collector.run_erasures(db_id).await;
    }

    async fn balance_at(&self, at: Option<i64>) -> i64 {
        self.sync_keeper_clock();
        let sql = match at {
            None => "SELECT bal FROM acct".to_owned(),
            Some(at) => format!(
                "SELECT bal FROM acct FOR SYSTEM_TIME AS OF {} FOR VALID_TIME AS OF {VALID_FOREVER}",
                timestamp_literal(at)
            ),
        };
        self.read(&sql).await.iter().map(|row| int(&row[0])).sum()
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
}

impl Plan {
    fn for_seed(seed: u64) -> Self {
        let mut rng = Rng::new(seed, 0xF1A2);
        match seed % 4 {
            0 => Self {
                profile: "balanced",
                clients: 2 + rng.below(3),
                ops_per_client: 12 + rng.below(18),
                maintenance_steps: 4 + rng.below(7),
                key_space: KEYS,
                erase_per_mille: 30 + rng.below(50),
                rollback_per_mille: 80,
                restart_per_mille: 200 + rng.below(300),
                reclaim_per_mille: 180,
            },
            1 => Self {
                profile: "hot-contention",
                clients: 3 + rng.below(3),
                ops_per_client: 14 + rng.below(18),
                maintenance_steps: 5 + rng.below(6),
                key_space: 2,
                erase_per_mille: 20 + rng.below(40),
                rollback_per_mille: 100,
                restart_per_mille: 300 + rng.below(250),
                reclaim_per_mille: 150,
            },
            2 => Self {
                profile: "erase-reclaim-storm",
                clients: 2 + rng.below(3),
                ops_per_client: 12 + rng.below(16),
                maintenance_steps: 6 + rng.below(7),
                key_space: KEYS,
                erase_per_mille: 120 + rng.below(120),
                rollback_per_mille: 60,
                restart_per_mille: 250 + rng.below(200),
                reclaim_per_mille: 350,
            },
            _ => Self {
                profile: "index-history-churn",
                clients: 2 + rng.below(3),
                ops_per_client: 16 + rng.below(18),
                maintenance_steps: 5 + rng.below(7),
                key_space: KEYS,
                erase_per_mille: 40 + rng.below(60),
                rollback_per_mille: 120,
                restart_per_mille: 150 + rng.below(250),
                reclaim_per_mille: 220,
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
        ("ordered-index", "CREATE INDEX docs_n ON docs (n, _id)".to_owned()),
        ("search-index", "CREATE SEARCH INDEX docs_body ON docs (body)".to_owned()),
        (
            "acct-seed",
            format!(
                "INSERT INTO acct RECORDS {}",
                (1..=ACCOUNTS).map(|id| format!("{{_id: {id}, bal: {OPENING_BALANCE}}}")).collect::<Vec<_>>().join(", ")
            ),
        ),
    ];
    for (label, sql) in ddl {
        world.sync_keeper_clock();
        let mut session = world.session().await.unwrap();
        let result = session
            .state_mut()
            .execute_tx(vec![TxOp::Sql { sql: sql.clone(), args: None }], AutonomousTxOptions::default())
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

async fn client(world: Arc<World>, journal: Arc<Mutex<Journal>>, plan: Arc<Plan>, id: u64) {
    let verbose = std::env::var_os("RTDB_SIM_VERBOSE").is_some();
    let actor = format!("c{id}");
    let mut rng = Rng::new(world.seed, id + 1);
    for seq in 0..plan.ops_per_client {
        let op = next_op(&mut rng, &actor, seq, &plan);
        if verbose { eprintln!("[sim_model seed={}] {actor} seq={seq} start {op:?}", world.seed); }
        for outcome in world.settle(&op).await {
            if verbose { eprintln!("[sim_model seed={}] {actor} seq={seq} outcome={outcome:?}", world.seed); }
            journal.lock().unwrap().attempts.push(Attempt { actor: actor.clone(), op: op.clone(), outcome });
        }
        if rng.chance(250) {
            let rows = world.rows_at(None).await;
            journal.lock().unwrap().reads.push((format!("{actor}-{seq}"), None, rows));
        }
        if rng.chance(250) {
            let balance = world.balance_at(None).await;
            journal.lock().unwrap().balances.push((format!("{actor}-{seq}"), None, balance));
        }
        if rng.chance(300) {
            tokio::task::yield_now().await;
        }
    }
}

async fn maintenance(world: Arc<World>, plan: Arc<Plan>) -> Vec<String> {
    let verbose = std::env::var_os("RTDB_SIM_VERBOSE").is_some();
    let mut rng = Rng::new(world.seed, 0x3A1E);
    let mut steps = Vec::new();
    for step_idx in 0..plan.maintenance_steps {
        for _ in 0..rng.below(4) {
            tokio::task::yield_now().await;
        }
        tokio::time::sleep(Duration::from_millis(rng.below(15))).await;
        world.sync_keeper_clock();
        match rng.below(1000) {
            roll if roll < plan.restart_per_mille => {
                if verbose { eprintln!("[sim_model seed={}] maint#{step_idx} restart start", world.seed); }
                world.placed.restart(DB).await;
                if verbose { eprintln!("[sim_model seed={}] maint#{step_idx} restart done", world.seed); }
                steps.push("restart".into());
            }
            roll if roll < plan.restart_per_mille + plan.reclaim_per_mille => {
                if verbose { eprintln!("[sim_model seed={}] maint#{step_idx} flush start", world.seed); }
                world.flush_checked(&format!("maint#{step_idx}-reclaim")).await;
                if verbose { eprintln!("[sim_model seed={}] maint#{step_idx} compact start", world.seed); }
                world.compact_traced(&format!("maint#{step_idx}")).await;
                if verbose { eprintln!("[sim_model seed={}] maint#{step_idx} reclaim start", world.seed); }
                world.run_erasure_and_reclaim().await;
                if verbose { eprintln!("[sim_model seed={}] maint#{step_idx} flush+compact+reclaim done", world.seed); }
                steps.push("flush+compact+reclaim".into());
            }
            roll if roll < 750 => {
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
    }
    steps
}

/// Judges every observation in `journal` against `history`, the database's own account of every version.
fn judge(seed: u64, journal: &Journal, history: &[Version], phase: &str) {
    let fail = |what: String| -> ! { panic!("seed {seed} [{phase}]: {what}\n(replay: RTDB_SIM_MODEL_SEED={seed})") };

    // Erasures: the latest committed erase of each key, and the in-doubt ones.
    let mut erased_at: BTreeMap<i64, i64> = BTreeMap::new();
    let mut erase_in_doubt: BTreeSet<i64> = BTreeSet::new();
    for attempt in &journal.attempts {
        if let Op::Erase { key } = attempt.op {
            match attempt.outcome {
                Outcome::Committed(at) => {
                    let entry = erased_at.entry(key).or_insert(at.0);
                    *entry = (*entry).max(at.0);
                }
                Outcome::InDoubt(_) => {
                    erase_in_doubt.insert(key);
                }
                Outcome::Refused(_) => {}
            }
        }
    }
    let touched_by_erase = |key: i64| erased_at.contains_key(&key) || erase_in_doubt.contains(&key);

    // No erased version is visible.
    for version in history {
        if let Some(&at) = erased_at.get(&version.row.id) {
            if version.from < at {
                fail(format!("version {version:?} predates the erase of _id {} at {at} yet is still visible", version.row.id));
            }
        }
    }

    // Tags: each version names the operation that made it, exactly once.
    let mut by_tag: BTreeMap<&str, &Version> = BTreeMap::new();
    for version in history {
        if let Some(previous) = by_tag.insert(version.row.val.as_str(), version) {
            fail(format!("tag {} names two versions: {previous:?} and {version:?}", version.row.val));
        }
    }
    let tags: BTreeMap<&str, Vec<&Attempt>> = journal.attempts.iter().filter_map(|a| a.op.tag().map(|t| (t, a))).fold(
        BTreeMap::new(),
        |mut acc, (tag, attempt)| {
            acc.entry(tag).or_default().push(attempt);
            acc
        },
    );
    for (tag, version) in &by_tag {
        let Some(attempts) = tags.get(tag) else { fail(format!("version {version:?} carries a tag no client wrote")) };
        if attempts.iter().all(|a| matches!(a.outcome, Outcome::Refused(_))) {
            fail(format!("version {version:?} was written by refused attempts {attempts:?}"));
        }
        let committed: Vec<i64> = attempts.iter().filter_map(|a| match a.outcome {
            Outcome::Committed(at) => Some(at.0),
            _ => None,
        }).collect();
        if let Some(&at) = committed.first() {
            if version.from != at {
                fail(format!("version {version:?} starts at {} but its write was acknowledged at {at}", version.from));
            }
        }
    }

    // Acknowledged durability: an acknowledged insert left its version; an acknowledged increment or delete of a row
    // present just before it acted on that row. Note that a 0-row no-op UPDATE/DELETE returns the snapshot cut's
    // `system_time` without minting a new timestamp, so a version whose `to == Some(at)` was already ended at `at`
    // if another committed or in-doubt Delete/mutation on `key` acted at `at`.
    let alive_before = |key: i64, at: i64| history.iter().find(|v| v.row.id == key && v.from < at && v.to.is_none_or(|to| at <= to));
    let other_closed_key_at = |key: i64, at: i64, skip_tag: Option<&str>| {
        journal.attempts.iter().any(|other| match (&other.op, &other.outcome) {
            (Op::Delete { key: k }, Outcome::Committed(t)) if *k == key && t.0 == at => true,
            (Op::Delete { key: k }, Outcome::InDoubt(_)) if *k == key => true,
            (Op::Increment { key: k, tag } | Op::Insert { key: k, tag }, Outcome::Committed(t))
                if *k == key && t.0 == at && Some(tag.as_str()) != skip_tag =>
            {
                true
            }
            _ => false,
        })
    };
    for attempt in &journal.attempts {
        let Outcome::Committed(at) = attempt.outcome else { continue };
        let at = at.0;
        match &attempt.op {
            Op::Insert { key, tag } if !touched_by_erase(*key) => {
                if !by_tag.contains_key(tag.as_str()) {
                    fail(format!("acknowledged insert {attempt:?} left no version"));
                }
            }
            Op::Increment { key, tag } if !touched_by_erase(*key) => {
                if !by_tag.contains_key(tag.as_str()) {
                    if let Some(present) = alive_before(*key, at) {
                        let already_ended = present.to == Some(at) && other_closed_key_at(*key, at, Some(tag.as_str()));
                        if !already_ended {
                            fail(format!("acknowledged increment {attempt:?} left no version although {present:?} was present"));
                        }
                    }
                }
            }
            Op::Delete { key } if !touched_by_erase(*key) => {
                if let Some(present) = alive_before(*key, at) {
                    if present.to != Some(at) {
                        fail(format!("acknowledged delete {attempt:?} did not end {present:?} at its commit"));
                    }
                }
            }
            _ => {}
        }
    }

    // Serial history: per row, versions do not overlap, and an increment's version follows its predecessor by one.
    let mut per_key: BTreeMap<i64, Vec<&Version>> = BTreeMap::new();
    for version in history {
        per_key.entry(version.row.id).or_default().push(version);
    }
    let op_of = |tag: &str| tags.get(tag).and_then(|attempts| attempts.first()).map(|a| a.op.clone());
    for (key, versions) in &per_key {
        for pair in versions.windows(2) {
            let (prev, next) = (pair[0], pair[1]);
            let Some(prev_to) = prev.to else {
                fail(format!("_id {key}: open version {prev:?} precedes {next:?}"));
            };
            if prev.from >= prev_to {
                fail(format!("_id {key}: empty or inverted version {prev:?}"));
            }
            if prev_to > next.from {
                fail(format!("_id {key}: versions overlap: {prev:?} then {next:?}"));
            }
            if let Some(Op::Increment { .. }) = op_of(&next.row.val) {
                if prev_to != next.from {
                    fail(format!("_id {key}: increment {next:?} starts after a gap from {prev:?}"));
                }
                if next.row.n != prev.row.n + 1 {
                    fail(format!("_id {key}: lost update: {prev:?} then increment {next:?}"));
                }
            }
        }
        if let Some(first) = versions.first() {
            if let Some(Op::Increment { .. }) = op_of(&first.row.val) {
                if !touched_by_erase(*key) {
                    fail(format!("_id {key}: the first version {first:?} is an increment of nothing"));
                }
            }
        }
        for version in versions {
            if let Some(Op::Insert { .. }) = op_of(&version.row.val) {
                if version.row.n != 0 {
                    fail(format!("_id {key}: inserted version {version:?} does not hold n = 0"));
                }
            }
        }
    }

    // Exact cut: every read equals the history sliced at its cut.
    let slice = |at: Option<i64>| -> Vec<Row> {
        let mut rows: Vec<Row> = history
            .iter()
            .filter(|v| match at {
                None => v.to.is_none(),
                Some(at) => v.from <= at && v.to.is_none_or(|to| at < to),
            })
            .map(|v| v.row.clone())
            .collect();
        rows.sort();
        rows
    };
    for (label, at, rows) in &journal.reads {
        let expected = slice(*at);
        if at.is_some() && rows != &expected {
            fail(format!("read {label} at {at:?} answered {rows:?}, the history holds {expected:?}"));
        }
        // A current read made during the run saw some cut: each row it saw is a version of the history.
        if at.is_none() {
            for row in rows {
                if !history.iter().any(|v| &v.row == row) && !touched_by_erase(row.id) {
                    fail(format!("read {label} answered {row:?}, which is no version of the history"));
                }
            }
        }
    }

    // Atomic transfers.
    for (label, at, balance) in &journal.balances {
        if *balance != ACCOUNTS * OPENING_BALANCE {
            fail(format!("transfer table read {label} at {at:?} sums to {balance}, not {}", ACCOUNTS * OPENING_BALANCE));
        }
    }
}

async fn final_checks(world: &World, journal: &Mutex<Journal>, phase: &str) {
    let history = world.history().await;
    let current = world.rows_at(None).await;
    let open: Vec<Row> = {
        let mut rows: Vec<Row> = history.iter().filter(|v| v.to.is_none()).map(|v| v.row.clone()).collect();
        rows.sort();
        rows
    };
    assert_eq!(current, open, "seed {} [{phase}]: the current answer is not the history's open versions", world.seed);
    let mut by_index = world.indexed_order().await;
    let mut expected: Vec<(i64, i64)> = open.iter().map(|row| (row.n, row.id)).collect();
    expected.sort();
    let expected: Vec<(i64, i64)> = expected.into_iter().map(|(n, id)| (id, n)).collect();
    assert_eq!(by_index, expected, "seed {} [{phase}]: the ordered index read disagrees with the base rows", world.seed);
    by_index.clear();

    // Search index agreement: every live key matches its token, and no deleted/erased key matches.
    let live_ids: BTreeSet<i64> = open.iter().map(|row| row.id).collect();
    for key in 1..=KEYS {
        let hits = world.search_hits(&format!("tok{key}")).await;
        let expected_hits: Vec<i64> = if live_ids.contains(&key) { vec![key] } else { Vec::new() };
        assert_eq!(
            hits, expected_hits,
            "seed {} [{phase}]: search index disagrees with base table for _id {key}",
            world.seed
        );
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
    let (acct_setup_at, committed): (Option<i64>, Vec<i64>) = {
        let guard = journal.lock().unwrap();
        let committed = guard
            .attempts
            .iter()
            .filter_map(|a| match a.outcome {
                Outcome::Committed(at) => Some(at.0),
                _ => None,
            })
            .collect();
        (guard.acct_setup_at, committed)
    };
    cuts.extend(committed.iter().copied());
    for at in cuts.into_iter().filter(|at| *at > 0) {
        let rows = world.rows_at(Some(at)).await;
        let balance = world.balance_at(Some(at)).await;
        let mut guard = journal.lock().unwrap();
        guard.reads.push((format!("{phase}-asof"), Some(at), rows));
        if acct_setup_at.is_some_and(|setup| at >= setup) {
            guard.balances.push((format!("{phase}-asof"), Some(at), balance));
        }
    }
    let guard = journal.lock().unwrap();
    judge(world.seed, &guard, &history, phase);
}

fn run_seed(seed: u64) -> Journal {
    let plan = Arc::new(Plan::for_seed(seed));
    eprintln!("sim_model: seed {seed} profile={} (replay: RTDB_SIM_MODEL_SEED={seed})", plan.profile);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .rng_seed(tokio::runtime::RngSeed::from_bytes(&seed.to_le_bytes()))
        .build()
        .unwrap();
    runtime.block_on(async move {
        let principal = placed::eraser().await;
        let started = Instant::now();
        let world = Arc::new(World {
            placed: Placed::start(local()).await,
            principal,
            started,
            keeper_clock_us: AtomicI64::new(0),
            seed,
        });
        let journal = Arc::new(Mutex::new(Journal::default()));
        let clock_stop = tokio_util::sync::CancellationToken::new();
        let clock_ticker = {
            let world = Arc::clone(&world);
            let stop = clock_stop.clone();
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        biased;
                        _ = stop.cancelled() => break,
                        _ = tokio::time::sleep(Duration::from_millis(100)) => {
                            world.sync_keeper_clock();
                        }
                    }
                }
            })
        };
        setup(&world, &journal).await;

        let mut clients = tokio::task::JoinSet::new();
        for id in 0..plan.clients {
            clients.spawn(client(Arc::clone(&world), Arc::clone(&journal), Arc::clone(&plan), id));
        }
        let steps = maintenance(Arc::clone(&world), Arc::clone(&plan)).await;
        while let Some(joined) = clients.join_next().await {
            joined.unwrap_or_else(|error| panic!("seed {seed}: a client panicked: {error:?}"));
        }
        eprintln!("sim_model: seed {seed}: maintenance {steps:?}");
        final_checks(&world, &journal, "live").await;

        world.sync_keeper_clock();
        world.flush_checked("final").await;
        world.compact_traced("final").await;
        world.run_erasure_and_reclaim().await;
        world.sync_keeper_clock();
        world.placed.restart(DB).await;
        final_checks(&world, &journal, "after-reclaim-restart").await;

        clock_stop.cancel();
        let _ = clock_ticker.await;
        let world = Arc::try_unwrap(world).unwrap_or_else(|_| panic!("seed {seed}: the world is still shared"));
        world.placed.stop().await;
        Arc::try_unwrap(journal).unwrap().into_inner().unwrap()
    })
}

fn configured_seeds() -> Vec<u64> {
    if let Ok(single) = std::env::var("RTDB_SIM_MODEL_SEED") {
        return vec![single.trim().parse().expect("RTDB_SIM_MODEL_SEED must be an integer")];
    }
    let count: u64 = std::env::var("RTDB_SIM_MODEL_SEEDS").ok().and_then(|v| v.trim().parse().ok()).unwrap_or(4);
    let first: u64 = std::env::var("RTDB_SIM_MODEL_FIRST").ok().and_then(|v| v.trim().parse().ok()).unwrap_or(1);
    (first..first + count).collect()
}

#[test]
fn timestamp_literals_render_rfc3339_micros() {
    assert_eq!(timestamp_literal(1_000_000), "TIMESTAMP '1970-01-01T00:00:01.000000Z'");
    assert_eq!(timestamp_literal(1_700_000_000_123_456), "TIMESTAMP '2023-11-14T22:13:20.123456Z'");
}

#[test]
fn consecutive_unpublished_roots_survive_restart_and_retained_root() {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    runtime.block_on(async move {
        let principal = placed::eraser().await;
        let started = Instant::now();
        let world = World {
            placed: Placed::start(local()).await,
            principal,
            started,
            keeper_clock_us: AtomicI64::new(0),
            seed: 70,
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

        // Simulate r2 and r3 both remaining unpublished (e.g., cover_unrooted failed twice) so
        // RootRegister holds only r1 (published) and r3 (pending), evicting r2.
        let reg = records.read_root_register(db_id).await.unwrap().expect("root register present");
        records.write_root_register(db_id, reg.epoch, [r1], Some(r3)).await.unwrap();

        // Fail over / restart: withhold_unpublished_root must withhold BOTH r2 and r3 so
        // retained_root(None) never selects evicted r2 (which used to fail with rtdb/basis-retired).
        world.sync_keeper_clock();
        world.placed.restart(DB).await;
        world.sync_keeper_clock();
        let (through, _digest) = world.placed.seat(DB).maintenance().retained_root(None).await.unwrap();
        assert!(through >= r1.0);
        world.placed.stop().await;
    });
}

#[test]
fn withheld_cold_root_with_empty_log_tail_is_replaced_by_retained_root() {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    runtime.block_on(async move {
        let principal = placed::eraser().await;
        let started = Instant::now();
        let world = World {
            placed: Placed::start(local()).await,
            principal,
            started,
            keeper_clock_us: AtomicI64::new(0),
            seed: 56,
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
        world.placed.restart(DB).await;

        // Mark r2 pending (unpublished) in RootRegister, then restart with no writes above r2.
        let reg = records.read_root_register(db_id).await.unwrap().expect("root register present");
        records.write_root_register(db_id, reg.epoch, [r2], Some(r2)).await.unwrap();

        world.sync_keeper_clock();
        world.placed.restart(DB).await;
        world.sync_keeper_clock();
        // catalog_due must recognize withheld_root() even when state.root_publishes is None and
        // state.head < state.floor, replacing the withheld cold root instead of failing basis-retired.
        let (through, _digest) = world.placed.seat(DB).maintenance().retained_root(None).await.unwrap();
        assert!(through >= r2.0);
        world.placed.stop().await;
    });
}

#[test]
fn seeded_model_workload_preserves_history_durability_and_cuts() {
    let seeds = configured_seeds();
    let workers = std::env::var("RTDB_SIM_MODEL_THREADS")
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(2usize)
        .clamp(1, seeds.len().max(1));
    let next = std::sync::atomic::AtomicUsize::new(0);
    std::thread::scope(|scope| {
        let handles: Vec<_> = (0..workers)
            .map(|_| {
                scope.spawn(|| loop {
                    let index = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    let Some(&seed) = seeds.get(index) else { break };
                    let journal = run_seed(seed);
                    assert!(
                        journal.attempts.iter().any(|a| matches!(a.outcome, Outcome::Committed(_))),
                        "seed {seed}: nothing committed"
                    );
                })
            })
            .collect();
        for handle in handles {
            if let Err(payload) = handle.join() {
                std::panic::resume_unwind(payload);
            }
        }
    });
}
