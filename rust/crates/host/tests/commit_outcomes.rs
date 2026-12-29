//! What a commit's error says, against what its log holds (`dev/architecture/transaction.md`, "What a commit's error says").
//!
//! After each fault a second writer takes the log over, so no append of the first can still land, and reads the log. An error
//! that says "not applied" needs a log without the write, and a success needs a log with it.

#![recursion_limit = "256"]

mod fixtures;
#[allow(dead_code)]
#[path = "wire_support/mod.rs"]
mod support;

use std::collections::BTreeSet;
use std::sync::{Arc, atomic::{AtomicI64, Ordering}};
use std::time::Duration;

use fixtures::hosted_cell::HostedCell;
use bijection_effects::{WallClock, WallTime};
use rtdb_auth::AuthConfig;
use rtdb_database::{DatabaseHandle, serving::HostedDatabase};
use rtdb_history::attachment::read_selector::ReadSelector;
use rtdb_pgwire::ServerConfig;
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryOptions};
use rtdb_session::serving::Attachment;
use rtdb_tx::transact::{Cell, Effects, GuardedWrite, Row, RowEffect};
use {
    rtdb_value::{error::{OutcomeEffect, Result}, timestamp::Timestamp},
    rtdb_storage_encoding::{id::{EntityId, TableRef}, ordered::StructFields, value::Value},
    rtdb_domain::{scope::{DecisionScope, ScopeFilter}, retry_identity::RetryIdentity},
};
use rtdb_writer::WriterHandle;
use support::{Client, DATABASE, Front, Running, cstring, error_fields, tags};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

/// The tests that judge an end, by source and name.
type Tests = &'static [(&'static str, &'static str)];

/// Declares every place where a commit ends, each with its tests: an end without a test does not compile.
macro_rules! ends {
    ($($end:ident: [$(($source:literal, $test:ident)),+ $(,)?],)+) => {
        #[derive(Clone, Copy, Debug)]
        enum End { $($end),+ }

        impl End {
            const ALL: &'static [Self] = &[$(Self::$end),+];

            fn tests(self) -> Tests {
                match self { $(Self::$end => &[$((include_str!(concat!("../../", $source)), stringify!($test))),+]),+ }
            }
        }
    };
}

ends! {
    NeverReachedAWriter: [
        ("adapter-services/src/data/service.rs", admission_leaves_only_a_keyed_write_unsettled_and_keeps_its_reason),
        ("host/tests/session_serving.rs", a_scratch_database_refuses_writes),
    ],
    AdapterCannotAdmit: [
        ("adapter-services/src/verbs/tests.rs", stale_keyed_order_is_indeterminate_in_hosted_submit_and_status),
    ],
    WriterGone: [("host/tests/commit_outcomes.rs", an_append_that_fails_is_told_as_its_log_shows)],
    StalePremise: [
        ("tx/src/ledger.rs", an_expired_key_leaves_its_prior_use_unknown),
        ("writer/src/pipeline/tests/adapter.rs", fenced_submit_replays_in_the_current_incarnation_or_leaves_prior_use_unknown),
    ],
    RefusedUnrecorded: [("writer/src/pipeline/writer/decisions.rs", a_deposed_writer_refuses_no_retry_as_not_applied)],
    Unrecordable: [("tx/src/transact/tests.rs", a_unit_that_no_index_holds_is_refused_before_the_append_and_replays_from_the_log)],
    BatchNotSent: [
        ("host/tests/commit_outcomes.rs", an_append_that_fails_is_told_as_its_log_shows),
    ],
    AppendUnacknowledged: [
        ("host/tests/commit_outcomes.rs", an_append_that_fails_is_told_as_its_log_shows),
    ],
    EarlierBatchFailed: [("host/tests/commit_outcomes.rs", every_write_of_a_failed_burst_is_told_as_its_log_shows)],
    KeyOfAnotherWrite: [
        ("host/tests/session_serving.rs", a_resend_to_the_writer_with_the_same_fingerprint_returns_the_decided_outcome),
    ],
    StatusLookupFailed: [("writer/src/speculation.rs", a_status_lookup_that_did_not_end_never_says_that_nothing_applied)],
    ControlSilent: [("host/tests/session.rs", while_control_is_silent_a_keyed_commit_gets_only_the_receipt_of_its_own_request)],
    SessionGivesUp: [
        ("session/src/session_write/write_retry.rs", a_reply_that_may_have_applied_is_never_told_as_a_refusal),
        ("session/src/txn.rs", an_undecided_end_keeps_its_reason_and_reports_the_outcome_unknown_only_after_a_lost_send),
    ],
    CallStopped: [
        ("host/tests/commit_outcomes.rs", a_write_cancelled_while_its_append_is_open_may_have_applied),
        ("host/tests/commit_outcomes.rs", a_cancelled_session_is_told_what_its_log_shows),
        ("grpc/src/router.rs", a_flight_call_ends_at_its_deadline_and_an_upload_or_action_may_have_applied),
    ],
    TaskStopped: [("value/src/error.rs", a_codes_kind_carries_its_category_limit_and_effect)],
    ReplyFailedAfterRecord: [
        ("session/src/admission.rs", native_reply_failure_preserves_the_reason_and_leaves_prior_use_unknown),
        ("native-api/src/transact.rs", a_decided_receipt_that_cannot_be_encoded_leaves_its_key_unsettled),
    ],
    ResponseFailedAfterCommit: [
        ("host/tests/commit_outcomes.rs", a_cancelled_session_is_told_what_its_log_shows),
        ("pgwire/src/protocol.rs", a_refusal_after_the_commit_of_a_write_leaves_its_completion_unknown),
    ],
}

#[test]
fn every_end_of_a_commit_has_a_row_in_the_record_and_its_tests_exist() {
    let record = include_str!("../../../../dev/architecture/transaction.md");
    let (_, section) = record.split_once("\n# What a commit's error says\n").unwrap();
    let section = section.split("\n# ").next().unwrap();
    let rows: BTreeSet<&str> = section.lines().filter_map(|line| line.strip_suffix("` |")?.rsplit('`').next()).collect();
    let ends: Vec<String> = End::ALL.iter().map(|end| format!("{end:?}")).collect();
    assert_eq!(rows, ends.iter().map(String::as_str).collect::<BTreeSet<_>>());
    for end in End::ALL {
        for (source, test) in end.tests() {
            assert!(source.contains(&format!("fn {test}(")), "{end:?} names a test that is gone: {test}");
        }
    }
}

/// What a client was told of its write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Told { Applied, NotApplied, Unknown }

impl Told {
    fn of<T>(answer: &Result<T>) -> Self {
        match answer.as_ref().map_err(|error| error.effect()) {
            Ok(_) => Self::Applied,
            Err(OutcomeEffect::NotApplied) => Self::NotApplied,
            Err(OutcomeEffect::MayHaveApplied) => Self::Unknown,
        }
    }

    /// What the frames of an answer through `ReadyForQuery` say. A state of a fault or of an unavailable server leaves the
    /// write open, as `40003` does.
    fn of_frames(frames: &[(u8, Vec<u8>)]) -> Self {
        let Some((_, refusal)) = frames.iter().find(|frame| frame.0 == b'E') else {
            assert!(tags(frames).contains(&b'C'), "an answer completes or fails");
            return Self::Applied;
        };
        let state = error_fields(refusal).0;
        let open = state == "40003" || ["08", "57P", "58", "XX"].iter().any(|class| state.starts_with(class));
        if open { Self::Unknown } else { Self::NotApplied }
    }

    #[track_caller]
    fn agrees(self, stands: bool, case: &str) {
        match self {
            Self::Applied => assert!(stands, "{case}: told as applied, and the log does not hold it"),
            Self::NotApplied => assert!(!stands, "{case}: told as not applied, and the log holds it"),
            Self::Unknown => {}
        }
    }
}

/// What happens to the writer's next append.
#[derive(Clone, Copy, Debug)]
enum Break {
    /// No keeper takes it, nor the one resend of a burst.
    Refused,
    /// No keeper takes it, and the writer cannot know.
    Lost,
    /// The keepers store it, and their reply proves nothing.
    Unread,
    /// The writer is gone before the request.
    Gone,
}

impl Break {
    const ALL: [Self; 4] = [Self::Refused, Self::Lost, Self::Unread, Self::Gone];

    async fn inject(self, cell: &HostedCell, writer: &WriterHandle) {
        let keepers = cell.keepers().keepers();
        match self {
            Self::Refused => {
                // Deposing the writer before it sends makes every keeper refuse its append definitively.
                drop(cell.writer(ID, 3).await);
            }
            Self::Lost => {
                for member in keepers.members() { keepers.cut([1; 32], member.keeper, true); }
            }
            Self::Unread => {
                for member in keepers.members() { keepers.delay_replies(member.keeper, Duration::from_secs(3)); }
            }
            Self::Gone => writer.end_by_panic().await,
        }
    }

    fn heal(self, cell: &HostedCell) {
        let keepers = cell.keepers().keepers();
        for member in keepers.members() {
            keepers.cut([1; 32], member.keeper, false);
            keepers.delay_replies(member.keeper, Duration::ZERO);
        }
    }

    /// What the one write under this fault may be told, and whether the log holds it.
    fn expected(self) -> (&'static [Told], bool) {
        match self {
            Self::Refused => (&[Told::NotApplied], false),
            Self::Lost => (&[Told::Unknown], false),
            Self::Unread => (&[Told::Unknown], true),
            Self::Gone => (&[Told::Unknown, Told::NotApplied], false),
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Surface { Writer, Attachment, Adapter }

impl Surface {
    const ALL: [Self; 3] = [Self::Writer, Self::Attachment, Self::Adapter];

    /// Sends the write `key` to `writer`, and answers whether its receipt is a replay.
    async fn send(self, writer: &Arc<WriterHandle>, cell: &HostedCell, epoch: u64, key: u8, cancellation: &CancellationToken) -> Result<bool> {
        match self {
            Self::Writer => writer.transact(put(key)).await.map(|receipt| receipt.replayed),
            Self::Attachment => attachment(writer, cell).write().transact(put(key).into(), cancellation).await.map(|receipt| receipt.replayed),
            Self::Adapter => {
                let submit = submit(writer.database_id(), key);
                writer.adapter_submit(epoch, [4; 32], submit, None, DecisionScope::unrestricted()).await.map(|(receipt, _)| receipt.replayed)
            }
        }
    }
}

fn attachment(writer: &Arc<WriterHandle>, cell: &HostedCell) -> Attachment {
    Attachment::new(HostedDatabase::new(DatabaseHandle::open(Arc::clone(writer)), Arc::clone(&cell.memory)))
}

fn put(key: u8) -> GuardedWrite {
    GuardedWrite {
        key: RetryIdentity::perpetual(vec![key; 16]).unwrap(), require: vec![], window: Default::default(), guards: vec![], requires: vec![],
        then: Effects::rows(vec![RowEffect::Put {
            table: TableRef::new("public", "notes"),
            rows: vec![Row {
                id: EntityId::Integer(i64::from(key)), valid: None,
                cells: StructFields::from([("title".into(), Cell::Value(Value::Utf8("note".into())))]),
            }],
            if_absent: false,
        }]),
        otherwise: Effects::default(), adapter: None, request_digest: None, request_memory: None, 
        anchor: Default::default(),
    }
}

/// A submit that needs no row and no table before it: it defines a table of its own.
fn submit(database_id: [u8; 16], key: u8) -> rtdb_submit::submit::Submit {
    use rtdb_schema::model::{ColumnDef, ColumnType, TableDef, TableName};
    rtdb_submit::submit::Submit {
        blinding: None,
        database_id: rtdb_storage_encoding::coord::LogId::of(rtdb_storage_encoding::coord::DatabaseId(database_id)).bytes(),
        retry_key: RetryIdentity::perpetual(vec![key; 16]).unwrap(),
        guards: vec![],
        ops: vec![rtdb_submit::submit::Mutation::Define(TableDef {
            table: TableName::new("app", &format!("notes{key}")).unwrap(),
            columns: vec![ColumnDef { name: "text".into(), ty: ColumnType::Utf8, nullable: true, backfill: None }],
            indexes: Vec::new(), valid_mode: false.into(), expires: false, primary_key: vec!["_id".into()], partition_by: None,
        })],
        within: None,
    }
}

const ID: Uuid = Uuid::from_u128(1);

/// A cell whose first writer has one write applied.
async fn faulty_writer(surface: Surface) -> (HostedCell, Arc<WriterHandle>, u64) {
    let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
    cell.create(ID).await;
    let writer = Arc::new(cell.writer(ID, 1).await);
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    assert!(!surface.send(&writer, &cell, epoch, 1, &CancellationToken::new()).await.unwrap());
    (cell, writer, epoch)
}

/// Whether the log holds the write `key`, read by a writer that took the log over: only a stored receipt replays.
async fn stands(surface: Surface, cell: &HostedCell, successor: &Arc<WriterHandle>, key: u8) -> bool {
    let epoch = successor.adapter_writer().await.unwrap().epoch;
    surface.send(successor, cell, epoch, key, &CancellationToken::new()).await.unwrap()
}

#[tokio::test]
async fn an_append_that_fails_is_told_as_its_log_shows() {
    for surface in Surface::ALL {
        for fault in Break::ALL {
            let case = format!("{surface:?} {fault:?}");
            let (cell, writer, epoch) = faulty_writer(surface).await;
            fault.inject(&cell, &writer).await;
            let told = Told::of(&surface.send(&writer, &cell, epoch, 2, &CancellationToken::new()).await);
            fault.heal(&cell);
            let successor = Arc::new(cell.writer(ID, 2).await);
            assert!(stands(surface, &cell, &successor, 1).await, "{case}: the write before the fault is kept");
            let stands = stands(surface, &cell, &successor, 2).await;
            told.agrees(stands, &case);
            let (tolds, held) = fault.expected();
            assert_eq!(stands, held, "{case}");
            assert!(tolds.contains(&told), "{case}: told {told:?}");
        }
    }
}

#[tokio::test]
async fn every_write_of_a_failed_burst_is_told_as_its_log_shows() {
    for fault in [Break::Refused, Break::Lost, Break::Unread] {
        let (cell, writer, _) = faulty_writer(Surface::Writer).await;
        fault.inject(&cell, &writer).await;
        let keys = 2..34u8;
        let answers = futures::future::join_all(keys.clone().map(|key| writer.transact(put(key)))).await;
        fault.heal(&cell);
        let successor = Arc::new(cell.writer(ID, 2).await);
        for (key, answer) in keys.zip(&answers) {
            Told::of(answer).agrees(stands(Surface::Writer, &cell, &successor, key).await, &format!("{fault:?} write {key}"));
        }
    }
}

/// Counts WAL events across keepers and waits until a quorum grows past `before`.
fn wal_lengths(cell: &HostedCell) -> Vec<usize> {
    let keepers = cell.keepers().keepers();
    keepers.members().into_iter().map(|member| keepers.wal(member.keeper).len()).collect()
}

async fn stored_wal(cell: &HostedCell, before: &[usize]) {
    let quorum = before.len() / 2 + 1;
    tokio::time::timeout(Duration::from_secs(10), async {
        while wal_lengths(cell).iter().zip(before).filter(|(now, prev)| now > prev).count() < quorum {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }).await.expect("the keepers store the append");
}

#[tokio::test]
async fn a_write_cancelled_while_its_append_is_open_may_have_applied() {
    let surface = Surface::Attachment;
    let (cell, writer, epoch) = faulty_writer(surface).await;
    let before = wal_lengths(&cell);
    let keepers = cell.keepers().keepers();
    for member in keepers.members() { keepers.delay_replies(member.keeper, Duration::from_secs(10)); }
    let cancellation = CancellationToken::new();
    let (answer, ()) = tokio::join!(surface.send(&writer, &cell, epoch, 2, &cancellation), async {
        stored_wal(&cell, &before).await;
        cancellation.cancel();
    });
    for member in keepers.members() { keepers.delay_replies(member.keeper, Duration::ZERO); }
    assert_eq!(Told::of(&answer), Told::Unknown);
    let successor = Arc::new(cell.writer(ID, 2).await);
    assert!(stands(surface, &cell, &successor, 2).await);
}

/// How a pgwire session commits one statement by itself.
#[derive(Clone, Copy, Debug)]
enum Statement { Autocommit, Returning, Copy }

/// When the cancel request reaches the server.
#[derive(Clone, Copy, Debug)]
enum When { Before, During, After }

struct Ticks(AtomicI64);
impl Ticks { fn tick(&self) -> Timestamp { Timestamp(self.0.fetch_add(1000, Ordering::Relaxed)) } }
impl WallClock for Ticks { fn now(&self) -> WallTime { WallTime::from_micros(self.tick().0) } }

/// Rows enough that a client which reads nothing holds up a `RETURNING`.
const ROWS: usize = 40;

type Wire = Client<tokio::io::DuplexStream>;

impl Statement {
    const ALL: [Self; 3] = [Self::Autocommit, Self::Returning, Self::Copy];

    /// Sends all of the statement but the frame that commits it, which it answers.
    async fn open(self, client: &mut Wire, when: When) -> (u8, Vec<u8>) {
        let title = "n".repeat(4096);
        let values = (0..ROWS).map(|row| format!("({}, '{title}')", row + 2)).collect::<Vec<_>>().join(", ");
        // A statement that waits after the write keeps their one implicit transaction open.
        let wait = match when { When::Before => "; SELECT PG_SLEEP(3600.0)", When::During | When::After => "" };
        match self {
            Self::Autocommit => (b'Q', cstring(&format!("INSERT INTO notes (_id, title) VALUES {values}{wait}"))),
            Self::Returning => (b'Q', cstring(&format!("INSERT INTO notes (_id, title) VALUES {values} RETURNING _id, title{wait}"))),
            Self::Copy => {
                client.send(b'Q', &cstring("COPY notes FROM STDIN WITH (FORMAT 'transit-json')")).await;
                assert_eq!(client.receive().await.0, b'G');
                for row in 0..ROWS { client.send(b'd', format!(r#"["^ ","_id",{},"title","{title}"]"#, row + 2).as_bytes()).await; }
                (b'c', Vec::new())
            }
        }
    }
}

async fn cancel(running: &Running, client: &Wire) {
    let mut socket = tokio::net::TcpStream::connect(running.server.address().as_tcp().unwrap()).await.unwrap();
    for word in [16, 80877102, client.process, client.secret] { socket.write_i32(word).await.unwrap(); }
    socket.flush().await.unwrap();
    let _ = socket.read_to_end(&mut Vec::new()).await;
}

/// The answer to the statement in hand, with a cancel request every few milliseconds until it comes.
async fn cancelled_until_answered(running: &Running, client: &mut Wire) -> Vec<(u8, Vec<u8>)> {
    let twin = (client.process, client.secret);
    let address = running.server.address().as_tcp().unwrap();
    let cancelling = async {
        loop {
            if let Ok(mut socket) = tokio::net::TcpStream::connect(address).await {
                for word in [16, 80877102, twin.0, twin.1] { let _ = socket.write_i32(word).await; }
                let _ = socket.read_to_end(&mut Vec::new()).await;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::select! {
        frames = client.through(b'Z') => frames,
        () = cancelling => unreachable!("the statement is cancelled until it ends"),
    }
}

/// The ids that a writer which took the log over reads.
async fn ids(cell: &HostedCell, now: Timestamp) -> Vec<Value> {
    let successor = attachment(&Arc::new(cell.writer(DATABASE, 2).await), cell);
    let cancellation = CancellationToken::new();
    let read = successor.query().admit(ReadSelector::latest(), now, &cancellation).await.unwrap();
    let snapshot = DatabaseSnapshot::admitted(read.into_admitted(), Arc::clone(&cell.buffers), rtdb_query::open_source).unwrap();
    let catalog = CatalogSnapshot::new("rtdb", std::collections::BTreeMap::from([("rtdb".into(), snapshot)])).unwrap();
    let prepared = rtdb_sql::prepare_in("SELECT _id FROM notes", &rtdb_xtql::Xtql, &catalog, &Default::default(), &cell.memory).unwrap();
    let context = QueryContext::new(catalog, Arc::clone(&cell.memory), now, "UTC", ScopeFilter::Database, QueryOptions::default(), &cancellation).unwrap();
    let mut rows = PreparedQuery::from_prepared(prepared, &cell.memory).unwrap().execute(context, Vec::new()).await.unwrap();
    let mut values = Vec::new();
    while let Some(result) = rows.next_batch().await.unwrap() {
        let batch = result.as_record_batch();
        for index in 0..batch.num_rows() {
            values.push(rtdb_columnar::read_value(batch.schema().field(0), batch.column(0).as_ref(), index).unwrap());
        }
    }
    values
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_session_is_told_what_its_log_shows() {
    for statement in Statement::ALL {
        for when in [When::Before, When::During, When::After] {
            let case = format!("{statement:?} {when:?}");
            let clock = Arc::new(Ticks(AtomicI64::new(3_600_000_000)));
            let stamps = Arc::clone(&clock);
            let cell = HostedCell::new(Arc::new(move || stamps.tick()));
            let wall: Arc<dyn WallClock> = clock.clone();
            let running = Running::start_on(
                wall, cell, ServerConfig::default(), Front::Plain, AuthConfig::InsecureLocalRoot, |_| {}, 0,
            ).await;
            let (near, far) = tokio::io::duplex(1 << 10);
            let peer = rtdb_net::NetAddress::Tcp((std::net::Ipv4Addr::LOCALHOST, 5432).into());
            running.server.serve_connection(rtdb_net::NetStream::plain(far, peer, running.node.monotonic())).unwrap();
            let Ok(mut client) = Client::startup_on(near, "rtdb", "rtdb", None, None).await else { panic!("{case}: startup failed") };
            assert_eq!(tags(&client.query("INSERT INTO notes (_id, title) VALUES (1, 'one')").await), b"CZ");

            let (tag, commit) = statement.open(&mut client, when).await;
            let applied = running.copy_applied_version().await;
            let before = wal_lengths(&running.cell);
            let frames = match when {
                When::Before => {
                    if matches!(statement, Statement::Copy) { cancel(&running, &client).await; }
                    client.send(tag, &commit).await;
                    match statement {
                        Statement::Copy => client.through(b'Z').await,
                        Statement::Autocommit | Statement::Returning => cancelled_until_answered(&running, &mut client).await,
                    }
                }
                When::During => {
                    let keepers = running.cell.keepers().keepers();
                    for member in keepers.members() { keepers.delay_replies(member.keeper, Duration::from_secs(10)); }
                    client.send(tag, &commit).await;
                    stored_wal(&running.cell, &before).await;
                    cancel(&running, &client).await;
                    let mut answer = std::pin::pin!(client.through(b'Z'));
                    let frames = match tokio::time::timeout(Duration::from_secs(2), &mut answer).await {
                        Ok(frames) => frames,
                        // The session waits for its commit rather than leave it: the append is acknowledged now.
                        Err(_) => {
                            for member in keepers.members() { keepers.delay_replies(member.keeper, Duration::ZERO); }
                            answer.await
                        }
                    };
                    for member in keepers.members() { keepers.delay_replies(member.keeper, Duration::ZERO); }
                    frames
                }
                When::After => {
                    client.send(tag, &commit).await;
                    tokio::time::timeout(Duration::from_secs(10), async {
                        while running.copy_applied_version().await <= applied { tokio::time::sleep(Duration::from_millis(2)).await; }
                    }).await.expect("the statement commits");
                    cancel(&running, &client).await;
                    client.through(b'Z').await
                }
            };
            let told = Told::of_frames(&frames);
            let ids = ids(&running.cell, clock.tick()).await;
            let stands = ids.len() > 1;
            assert_eq!(ids.len(), if stands { 1 + ROWS } else { 1 }, "{case}: a statement commits whole");
            told.agrees(stands, &case);
            match (statement, when) {
                (Statement::Autocommit | Statement::Returning, When::Before) => assert_eq!((told, stands), (Told::NotApplied, false), "{case}"),
                // A cancel request between two messages of a COPY may stop nothing.
                (Statement::Copy, When::Before) => {}
                (_, When::During | When::After) => assert!(stands, "{case}: the keepers held it before the cancel"),
            }
        }
    }
}
