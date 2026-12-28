//! The embedded database behind the interface that a hosted one has.
use rtdb_value::error::public;
use std::{future::Future, pin::pin, sync::Arc, task::{Context, Poll, Waker}};

use arrow_array::{Array, StringArray, TimestampMicrosecondArray};
use futures::StreamExt;
use rtdb_embedded::{EmbeddedConfig, EmbeddedDatabase};
use rtdb_client_api::{
    AnalyticalReader, ArrowScan, ChangeEvent, CutRecord, CutWriter, Database, Decision, Feed, Follow, JoinRequest,
    ReadAt, ReadRequest, Schema, Settlement, SubmitError, TableSchema, TableState, ViewRequest, Verify, read_arrow_stream,
    changes::ChangeAction, filter::{Predicate, ValidSelect}, interest::{ChangeProjection, Selection},
    query::{
        equijoin::Mode, join_chain::TupleColumn,
        join_read::{Join, JoinMeasure, JoinOn, JoinOrder, JoinOutput, JoinQuery, JoinWindow, WindowOp}, Answer, Projection, Query, Shape,
    },
};
use rtdb_typed_model::{
    model::{ColumnDef, ColumnType, IndexDef, IndexKind, Value},
    read::{arrow_read_schema_with_system_from, ARROW_SYSTEM_FROM}, submit::{EraseScope, Mutation, Refusal, Term},
    view::{DistinctValue, ViewContent, ViewDef, ViewKind},
};
use {rtdb_storage_encoding::coord::{DatabaseId, Version}, rtdb_value::{error::Kind, timestamp::Timestamp}, rtdb_domain::{retry_identity::RetryIdentity, scope::ScopeFilter, table_versions::{VersionExpectation, VersionMismatch}}};

mod common;
use common::*;

fn open() -> (tempfile::TempDir, EmbeddedDatabase) {
    let parent = tempfile::tempdir().unwrap();
    let session = EmbeddedDatabase::open_local(parent.path().join("db"), config(), PRINCIPAL, ScopeFilter::Unrestricted).unwrap();
    (parent, session)
}

fn commit(session: &EmbeddedDatabase, tag: u8, ops: Vec<Mutation>) -> Version {
    match wait(session.submit(&request(tag, ops))) {
        Ok(Decision::Applied(applied)) => applied.head.cut.through,
        other => panic!("{other:?}"),
    }
}

fn notes(at: ReadAt) -> ReadRequest {
    let query = Query {
        predicate: Predicate {
            table: table(), partition_in: [KEY_PREFIX.to_vec()].into(), partition_prefixes: Default::default(), valid: ValidSelect::All, filter: None,
        },
        shape: Shape::Rows { project: Projection::All, order: vec![], limit: 100, after: None },
        staged: Default::default(), section_after: None,
    };
    ReadRequest { at, asks: vec![query.into()], ..Default::default() }
}

fn count(session: &EmbeddedDatabase, at: ReadAt) -> usize {
    match &wait(session.read(&notes(at))).unwrap().answers[0].answer {
        Answer::Rows { rows, .. } => rows.len(),
        other => panic!("{other:?}"),
    }
}

fn follow(after: Version, limit_commits: u32) -> Follow {
    let selection = Selection {
        table: table(), partition_in: Default::default(), partition_prefixes: Default::default(), filter: None, projection: ChangeProjection::Full,
    };
    Follow { selection, after, limit_commits }
}

#[test]
fn the_last_session_gives_the_directory_back() {
    let (parent, session) = open();
    commit(&session, 1, vec![define(), put(1, "a")]);
    let other = session.with_authority([5; 32], ScopeFilter::Unrestricted);
    drop(session);
    assert_eq!(count(&other, ReadAt::Head), 1);
    drop(other);
    assert!(EmbeddedDatabase::open_local(parent.path().join("db"), config(), PRINCIPAL, ScopeFilter::Unrestricted).is_ok());
}

#[test]
fn the_witnessed_time_is_that_of_the_log() {
    let parent = tempfile::tempdir().unwrap();
    let dial = Dial::at(START);
    let session = EmbeddedDatabase::open_local(parent.path().join("db"), at(&dial), PRINCIPAL, ScopeFilter::Unrestricted).unwrap();
    let first = wait(session.witnessed_time()).unwrap();
    assert!(first >= Timestamp(START));
    dial.set(START - HOUR);
    assert!(wait(session.witnessed_time()).unwrap() >= first, "a clock that was set back takes nothing back");
    dial.set(START + HOUR);
    assert!(wait(session.witnessed_time()).unwrap() >= Timestamp(START + HOUR));
}

#[test]
fn a_session_is_shared_between_threads_as_any_database() {
    let (_parent, session) = open();
    let session: Arc<dyn Database> = Arc::new(session);
    assert_eq!(std::thread::spawn(move || session.id()).join().unwrap(), DatabaseId(ID));
}

#[test]
fn a_schema_is_applied_over_rows_and_then_changes_nothing() {
    let (_parent, session) = open();
    commit(&session, 1, vec![define()]);
    commit(&session, 2, vec![put(1, "a")]);
    let Mutation::Define(mut def) = define() else { panic!("a definition") };
    def.indexes.push(IndexDef { name: "by_text".into(), kind: IndexKind::Ordered { columns: vec!["text".into()] } });
    let schema = Schema::new(vec![TableSchema { def, visibility: None }]).unwrap();
    assert_eq!(wait(session.schema_status(&schema)).unwrap().tables, [(table(), TableState::Differs)]);
    assert!(wait(session.apply_schema(&schema)).unwrap().stands());
    let version = || wait(session.read(&notes(ReadAt::Head))).unwrap().cut.basis.version();
    let applied = version();
    assert!(wait(session.apply_schema(&schema)).unwrap().stands());
    assert_eq!((version(), count(&session, ReadAt::Head)), (applied, 1));
}

#[test]
fn the_same_request_again_has_the_same_decision() {
    let (_parent, session) = open();
    let first = commit(&session, 1, vec![define()]);
    assert_eq!(commit(&session, 1, vec![define()]), first);
    let other = wait(session.submit(&request(1, vec![put(1, "other")])));
    assert!(matches!(other, Ok(Decision::Refused { refusal, .. }) if refusal.key_occupied()));
}

#[test]
fn a_read_is_at_the_cut_that_it_names() {
    let (_parent, session) = open();
    let empty = commit(&session, 1, vec![define()]);
    let head = commit(&session, 2, vec![put(1, "a")]);
    assert_eq!((count(&session, ReadAt::Head), count(&session, ReadAt::AtLeast(head)), count(&session, ReadAt::Exact(empty))), (1, 1, 0));
    let ahead = wait(session.read(&notes(ReadAt::AtLeast(Version(head.0 + 9))))).unwrap_err();
    assert_eq!(ahead.code.detail, Some(public::BASIS_AHEAD));
}

#[test]
fn a_read_that_expects_versions_observes_them_or_learns_which_moved() {
    let (_parent, session) = open();
    let defined = commit(&session, 1, vec![define()]);
    let expecting = |at, catalog| ReadRequest { expect_versions: VersionExpectation::new(Some(catalog), None, vec![]), ..notes(at) };
    let moved = wait(session.read(&expecting(ReadAt::Head, u64::MAX))).unwrap_err();
    let observed = VersionMismatch::of_anomaly(&moved).expect("the mismatch").observed;
    for at in [ReadAt::Head, ReadAt::Exact(defined), ReadAt::AtLeast(defined)] {
        assert_eq!(wait(session.read(&expecting(at, observed.catalog))).unwrap().versions.as_ref(), Some(&observed));
    }
    assert_eq!(wait(session.read(&notes(ReadAt::Head))).unwrap().versions, None);
}

#[test]
fn the_views_of_a_table_follow_each_commit_and_outlive_the_process() {
    let view = |name: &str, scope: &[&str], kind| ViewDef { name: name.into(), scope: scope.iter().map(|&column| column.into()).collect(), kind };
    let views = [
        view("count_of_text", &["text"], ViewKind::Sum { columns: vec!["size".into()] }),
        view("texts", &[], ViewKind::Distinct { columns: vec!["text".into()] }),
        view("largest_of_text", &["text"], ViewKind::TopK { order: vec!["size".into()], descending: true, limit: 2 }),
    ];
    let Mutation::Define(mut def) = define() else { panic!("a definition") };
    def.columns.push(ColumnDef { name: "size".into(), ty: ColumnType::Int64, nullable: false, backfill: None });
    let schema = Schema::new(vec![TableSchema { def, visibility: None }.with_views(&views).unwrap()]).unwrap();
    let sized = |id, text, size| {
        let mut row = row(id, text);
        row.columns.insert("size".into(), Term::Value(Value::Int64(size)));
        Mutation::Put { table: table(), row }
    };
    let text = |text: &str| Value::Utf8(text.into());
    let held = |session: &EmbeddedDatabase, at, view: &ViewDef, scope: Vec<Value>| {
        let selected = notes(at).asks.remove(0).query.predicate;
        let request = ViewRequest { at, view: view.clone(), selected, scope, expect_versions: None, verify: Verify::No };
        wait(session.read_view(&request)).unwrap().content
    };
    let sum = |rows, sum| ViewContent::Sums { rows, sums: vec![sum] };
    let texts = |told: &[(&str, u64)]| {
        ViewContent::Distinct(told.iter().map(|&(told, rows)| DistinctValue { values: vec![text(told)], rows }).collect())
    };
    let largest = |content| {
        let ViewContent::Top(rows) = content else { panic!("a top") };
        rows.into_iter().map(|(row, _)| row.id[0]).collect::<Vec<_>>()
    };

    let (parent, session) = open();
    assert!(wait(session.apply_schema(&schema)).unwrap().stands());
    let before = commit(&session, 1, vec![sized(1, "a", 5), sized(2, "a", 7), sized(3, "a", 6), sized(4, "b", 9)]);
    commit(&session, 2, vec![sized(2, "b", 1), sized(4, "c", 9)]);
    drop(session);
    let session = EmbeddedDatabase::open_local(parent.path().join("db"), config(), PRINCIPAL, ScopeFilter::Unrestricted).unwrap();

    for (at, a, b, distinct, first) in [
        (ReadAt::Exact(before), sum(3, 18), sum(1, 9), texts(&[("a", 3), ("b", 1)]), vec![2, 3]),
        (ReadAt::Head, sum(2, 11), sum(1, 1), texts(&[("a", 2), ("b", 1), ("c", 1)]), vec![3, 1]),
    ] {
        assert_eq!(held(&session, at, &views[0], vec![text("a")]), a);
        assert_eq!(held(&session, at, &views[0], vec![text("b")]), b);
        assert_eq!(held(&session, at, &views[1], vec![]), distinct);
        assert_eq!(largest(held(&session, at, &views[2], vec![text("a")])), first);
    }
}

fn scan(at: Version) -> ArrowScan { ArrowScan::of(at, notes(ReadAt::Head).asks.remove(0).query.predicate, Projection::All) }

#[test]
fn a_scan_gives_each_row_of_its_cut_once_with_the_time_of_its_commit() {
    let (_parent, session) = open();
    commit(&session, 1, vec![define()]);
    let first = commit(&session, 2, vec![put(1, "a"), put(2, "b")]);
    let second = commit(&session, 3, vec![put(3, "c")]);
    commit(&session, 4, vec![put(4, "d")]);
    let read = |at| wait(session.read(&notes(ReadAt::Exact(at)))).unwrap();
    let schema = arrow_read_schema_with_system_from(&read(second).answers[0].def);
    let reader: &dyn AnalyticalReader = &session;
    let scan = ArrowScan { page_rows: 2, include_system_from: true, ..scan(second) };
    let pages = wait(read_arrow_stream(reader, scan).collect::<Vec<_>>());
    assert!(pages.len() > 1);
    let mut rows = Vec::new();
    for page in pages {
        let page = page.unwrap();
        assert_eq!(page.cut, read(second).cut);
        for batch in page.batches {
            assert_eq!(batch.schema(), schema);
            let texts = batch.column_by_name("text").unwrap().as_any().downcast_ref::<StringArray>().unwrap();
            let times = batch.column_by_name(ARROW_SYSTEM_FROM).unwrap().as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap();
            rows.extend((0..batch.num_rows()).map(|row| (texts.value(row).to_owned(), times.value(row))));
        }
    }
    let (then, later) = (read(first).cut.timestamp.0, read(second).cut.timestamp.0);
    assert_eq!(rows, [("a".to_owned(), then), ("b".to_owned(), then), ("c".to_owned(), later)]);
}

#[test]
fn a_scan_of_a_page_that_no_row_fits_ends_with_the_refusal() {
    let (_parent, session) = open();
    let head = commit(&session, 1, vec![define(), put(1, "a")]);
    let read = wait(read_arrow_stream(&session, ArrowScan { max_page_bytes: Some(1), ..scan(head) }).collect::<Vec<_>>());
    let [Err(refused)] = read.as_slice() else { panic!("{read:?}") };
    assert_eq!(refused.code.name, rtdb_typed_model::errors::READ_PAGE_BYTES.name);
}

fn pairs(at: ReadAt) -> JoinRequest {
    let notes = || notes(at).asks.remove(0).query.predicate;
    let id = |relation| TupleColumn { relation, field: "_id".into() };
    let text = |relation| TupleColumn { relation, field: "text".into() };
    JoinRequest::new(at, JoinQuery {
        base: notes(), joins: vec![Join { relation: notes(), mode: Mode::Inner, on: vec![JoinOn { left: text(0), right: "text".into() }] }],
        output: JoinOutput::Rows(vec![id(0), id(1)]), order: vec![JoinOrder { output: 0, descending: true }], skip: 0, limit: 100,
    })
}

#[test]
fn a_join_reads_every_table_at_the_cut_that_it_names() {
    let (_parent, session) = open();
    commit(&session, 1, vec![define()]);
    let before = commit(&session, 2, vec![put(1, "a"), put(2, "b")]);
    commit(&session, 3, vec![put(3, "a")]);
    let ids = |at| wait(session.query_join(&pairs(at))).unwrap().answer.rows;
    let pair = |one, other| vec![Value::Id(vec![one]), Value::Id(vec![other])];
    assert_eq!(ids(ReadAt::Exact(before)), [pair(2, 2), pair(1, 1)]);
    assert_eq!(ids(ReadAt::Head), [pair(3, 1), pair(3, 3), pair(2, 2), pair(1, 1), pair(1, 3)]);
    let page = wait(session.query_join(&pairs(ReadAt::Exact(before)))).unwrap();
    assert_eq!((page.cut.basis.version(), page.answer.more), (before, false));
}

#[test]
fn a_ranked_join_can_be_read_again_at_the_end_of_a_change_page() {
    let (_parent, session) = open();
    commit(&session, 1, vec![define()]);
    commit(&session, 2, vec![put(1, "same")]);
    let mut request = pairs(ReadAt::Head);
    request.join.output = JoinOutput::Window(JoinWindow {
        columns: [0, 1].map(|relation| TupleColumn { relation, field: "_id".into() }).into(),
        partition_by: vec![0], order: vec![JoinOrder { output: 1, descending: true }],
        op: WindowOp::Rank { per_partition_limit: Some(1) },
    });
    let first = wait(session.query_join(&request)).unwrap();
    let row = |a, b| vec![Value::Id(vec![a]), Value::Id(vec![b]), Value::Int64(1)];
    assert_eq!(first.answer.rows, [row(1, 1)]);
    let through = commit(&session, 3, vec![put(2, "same")]);
    commit(&session, 4, vec![put(3, "same")]);
    let Feed::Page(page) = wait(session.changes(&follow(first.cut.basis.version(), 1))).unwrap() else { panic!() };
    assert_eq!(page.through.basis.version(), through);
    request.at = ReadAt::Exact(page.through.basis.version());
    let next = wait(session.query_join(&request)).unwrap();
    assert_eq!(next.answer.rows, [row(2, 2), row(1, 2)]);
}

#[test]
fn a_join_counts_more_rows_than_one_page_of_it_holds() {
    let (_parent, session) = open();
    commit(&session, 1, vec![define()]);
    let row = |id: u16| {
        let Mutation::Put { table, mut row } = put(0, "same") else { panic!("a row") };
        row.id = id.to_be_bytes().to_vec();
        Mutation::Put { table, row }
    };
    for (tag, from) in [(2, 0), (3, 500), (4, 1000)] { commit(&session, tag, (from..from + 500).map(row).collect()); }
    commit(&session, 5, vec![put(1, "other")]);
    let mut request = pairs(ReadAt::Head);
    let [id, text] = ["_id", "text"].map(|field| TupleColumn { relation: 0, field: field.into() });
    request.join.joins[0].on = vec![JoinOn { left: id, right: "_id".into() }];
    request.join.order.clear();
    request.join.output = JoinOutput::Groups { by: vec![text], measures: vec![JoinMeasure::Count] };
    let counted = wait(session.query_join(&request)).unwrap().answer.rows;
    let group = |text: &str, count| vec![Value::Utf8(text.into()), Value::Int64(count)];
    assert_eq!(counted, [group("other", 1), group("same", 1500)]);
}

#[test]
fn a_join_is_held_to_what_a_read_is_held_to() {
    let (_parent, session) = open();
    let head = commit(&session, 1, vec![define(), put(1, "a")]);
    let ahead = wait(session.query_join(&pairs(ReadAt::AtLeast(Version(head.0 + 9))))).unwrap_err();
    assert_eq!(ahead.code.detail, Some(public::BASIS_AHEAD));
    let verified = wait(session.query_join(&JoinRequest { verify: Verify::Certified, ..pairs(ReadAt::Head) })).unwrap_err();
    assert!(matches!(verified.kind, Kind::Unsupported(_)));
    let expect_versions = VersionExpectation::new(Some(u64::MAX), None, vec![]);
    let moved = wait(session.query_join(&JoinRequest { expect_versions, ..pairs(ReadAt::Head) })).unwrap_err();
    assert!(VersionMismatch::of_anomaly(&moved).is_some());
}

#[test]
fn a_database_of_this_process_has_no_certified_writer() {
    let (_parent, session) = open();
    commit(&session, 1, vec![define()]);
    let refused = wait(session.read(&ReadRequest { verify: Verify::Certified, ..notes(ReadAt::Head) })).unwrap_err();
    assert!(matches!(refused.kind, Kind::Unsupported(_)));
}

#[test]
fn the_record_at_a_cut_has_one_digest_for_as_long_as_the_database_lives() {
    let (parent, session) = open();
    let first = commit(&session, 1, vec![define()]);
    let second = commit(&session, 2, vec![put(1, "a")]);
    let record = |session: &EmbeddedDatabase, at| {
        let page = wait(session.read(&ReadRequest { verify: Verify::Record, ..notes(ReadAt::Exact(at)) })).unwrap();
        let verified = page.verified.expect("a verified cut");
        assert_eq!((verified.cut(), verified.writer(), verified.is_committed()), (page.cut, CutWriter::Own, true));
        let CutRecord::Frame { digest } = verified.record() else { panic!("{:?}", verified.record()) };
        digest
    };
    let told = [record(&session, first), record(&session, second)];
    assert_ne!(told[0], told[1]);
    commit(&session, 3, vec![put(2, "b")]);
    drop(session);
    let session = EmbeddedDatabase::open_local(parent.path().join("db"), config(), PRINCIPAL, ScopeFilter::Unrestricted).unwrap();
    assert_eq!([record(&session, first), record(&session, second)], told);
    let joined = wait(session.query_join(&JoinRequest { verify: Verify::Record, ..pairs(ReadAt::Exact(second)) })).unwrap();
    assert_eq!(joined.verified.expect("a verified cut").record(), CutRecord::Frame { digest: told[1] });
    assert_eq!(wait(session.read(&notes(ReadAt::Head))).unwrap().verified, None);
}

#[test]
fn a_follower_waits_for_a_commit_and_goes_on_from_the_page() {
    let (_parent, session) = open();
    let after = commit(&session, 1, vec![define()]);
    let asked = follow(after, 0);
    let mut waiting = pin!(session.changes(&asked));
    let mut context = Context::from_waker(Waker::noop());
    assert!(waiting.as_mut().poll(&mut context).is_pending());
    assert_eq!(count(&session, ReadAt::Head), 0);
    assert!(waiting.as_mut().poll(&mut context).is_pending());

    let first = commit(&session, 2, vec![put(1, "a"), put(2, "b")]);
    let second = commit(&session, 3, vec![put(3, "c")]);
    let Poll::Ready(Ok(Feed::Page(page))) = waiting.as_mut().poll(&mut context) else { panic!("the commit wakes the follower") };
    assert_eq!((page.after, page.through.basis.version()), (after, second));
    assert_eq!(page.commits.iter().map(|commit| (commit.at, commit.events.len())).collect::<Vec<_>>(), [(first, 2), (second, 1)]);
    assert!(matches!(&page.commits[1].events[0], ChangeEvent::Row { change, .. } if matches!(change.action, ChangeAction::Put(_))));

    let Ok(Feed::Page(page)) = wait(session.changes(&follow(after, 1))) else { panic!("a page") };
    assert_eq!((page.through.basis.version(), page.commits.len()), (first, 1));
}

#[test]
fn a_request_that_was_never_sent_is_excluded_for_good() {
    let (_parent, session) = open();
    commit(&session, 1, vec![define()]);
    let lost = request(2, vec![put(1, "a")]);
    assert_eq!(wait(session.settle(&lost)), Ok(Settlement::Excluded));
    assert_eq!(wait(session.settle(&lost)), Ok(Settlement::Excluded));
    assert!(matches!(wait(session.submit(&lost)), Ok(Decision::Refused { refusal, .. }) if refusal.key_occupied()));
    assert_eq!(count(&session, ReadAt::Head), 0);
}

#[test]
fn a_request_that_was_applied_settles_to_its_decision() {
    let (_parent, session) = open();
    commit(&session, 1, vec![define()]);
    let version = commit(&session, 2, vec![put(1, "a")]);
    let Ok(Settlement::Decided(Decision::Applied(applied))) = wait(session.settle(&request(2, vec![put(1, "a")]))) else { panic!("decided") };
    assert_eq!(applied.head.cut.through, version);
}

#[test]
fn a_retired_scope_takes_its_rows_and_no_others() {
    let (_parent, session) = open();
    commit(&session, 1, vec![define()]);
    commit(&session, 2, vec![put_of(1, "a", b"0123456789abcdef"), put(2, "b")]);
    let scope = EraseScope { scope_keys: [b"0123456789abcdef".to_vec()].into() };
    let retired = wait(session.retire_scope(RetryIdentity::perpetual([5; 16]).unwrap(), scope));
    assert!(matches!(retired, Ok(Decision::Applied(_))));
    assert_eq!(count(&session, ReadAt::Head), 1);
}

#[test]
fn advancing_the_floor_expires_an_older_feed_cursor() {
    let (_parent, session) = open();
    let after = commit(&session, 1, vec![define()]);
    let head = commit(&session, 2, vec![put(1, "a")]);
    assert_eq!(wait(session.raise_floor(head)).unwrap().floor.basis.version(), head);
    assert_eq!(wait(session.retained_floor()), Ok(head));
    assert!(matches!(wait(session.changes(&follow(after, 0))), Ok(Feed::Expired(rebuild)) if rebuild.at_least >= Some(head)));
}

#[test]
fn a_request_for_another_database_is_not_applied() {
    let (_parent, session) = open();
    let mut foreign = request(1, vec![define()]);
    foreign.database_id = [3; 32];
    assert!(matches!(wait(session.submit(&foreign)), Err(SubmitError::NotApplied(_))));
}

#[test]
fn commit_proof_binds_the_database_version_and_writer() {
    use rtdb_client_api::{CommitProof, CommitProver};
    let (_parent, session) = open();
    let at = commit(&session, 1, vec![define()]);
    let proof = wait(session.commit_proof(at)).unwrap();
    let cut = session.verify_commit(at, &proof).unwrap();
    assert_eq!(cut.writer(), CutWriter::Own);
    assert_eq!(cut.cut().basis.version(), at);
    assert!(session.verify_commit(Version(at.0 + 1), &proof).is_err());
    let mut bad = proof.into_bytes();
    *bad.last_mut().unwrap() ^= 1;
    assert!(session.verify_commit(at, &CommitProof::from_bytes(bad)).is_err());
}

#[test]
fn opening_returns_the_client_contract_and_lookup_leaves_an_unused_key_free() {
    fn client<T: Database + AnalyticalReader + rtdb_client_api::CommitProver>(_: &T) {}
    let parent = tempfile::tempdir().unwrap();
    let path = parent.path().join("db");
    let database: EmbeddedDatabase = EmbeddedDatabase::open(&path, KEY).unwrap();
    client(&database);
    let mut write = request(1, vec![define(), put(1, "kept")]);
    write.database_id = rtdb_storage_encoding::coord::LogId::of(database.id()).bytes();
    assert_eq!(database.lookup(&write).unwrap(), None);
    let decision = wait(database.submit(&write)).unwrap();
    assert!(matches!(decision, Decision::Applied(_)));
    database.drive(true).unwrap();
    drop(database);
    let reopened = EmbeddedDatabase::open(&path, KEY).unwrap();
    assert_eq!(reopened.lookup(&write).unwrap(), Some(decision.clone()));
    assert_eq!(wait(reopened.settle(&write)).unwrap(), Settlement::Decided(decision));
    assert_eq!(count(&reopened, ReadAt::Head), 1);
}

#[test]
fn shared_interests_filter_one_embedded_snapshot_and_unregister_independently() {
    use rtdb_client_api::{InterestSource, Notice};
    let (_parent, session) = open();
    let session = Arc::new(session);
    let at = commit(&session, 1, vec![define()]);
    let mut feed = session.clone().open(at);
    let all = follow(at, 0).selection;
    let mut elsewhere = all.clone();
    elsewhere.partition_in.insert(b"elsewhere".to_vec());
    feed.register(10, &all);
    feed.register(20, &elsewhere);
    for id in [10, 20] { assert_eq!(wait(feed.next()), Notice::Registered { id, after: at }); }
    let head = commit(&session, 2, vec![put(1, "a")]);
    let Notice::Page(page) = wait(feed.next()) else { panic!("missing page") };
    assert_eq!(page.through.basis.version(), head);
    assert_eq!(page.commits[0].events.iter().map(|event| event.interest).collect::<Vec<_>>(), [10]);
    feed.unregister(10);
    assert_eq!(wait(feed.next()), Notice::Unregistered { id: 10 });
    let head = commit(&session, 3, vec![put(2, "b")]);
    let Notice::Page(page) = wait(feed.next()) else { panic!("missing quiet page") };
    assert_eq!(page.through.basis.version(), head);
    assert!(page.commits.is_empty());
}

#[test]
fn cancelling_an_idle_interest_wait_preserves_the_cursor_and_reply_order() {
    use rtdb_client_api::{InterestSource, Notice};
    let (_parent, session) = open();
    let session = Arc::new(session);
    let at = commit(&session, 1, vec![define()]);
    let mut feed = session.clone().open(at);
    let all = follow(at, 0).selection;
    feed.register(10, &all);
    feed.unregister(10);
    let head = commit(&session, 2, vec![put(1, "a")]);
    assert_eq!(wait(feed.next()), Notice::Registered { id: 10, after: at });
    assert_eq!(wait(feed.next()), Notice::Unregistered { id: 10 });
    assert!(feed.next().as_mut().poll(&mut Context::from_waker(Waker::noop())).is_pending());
    feed.register(20, &all);
    assert_eq!(wait(feed.next()), Notice::Registered { id: 20, after: at });
    let Notice::Page(page) = wait(feed.next()) else { panic!("missing page") };
    assert_eq!(page.through.basis.version(), head);
    assert_eq!(page.commits[0].events[0].interest, 20);
}

#[test]
fn a_renewed_pin_holds_the_floor_until_the_lease_drops() {
    use rtdb_client_api::{Pin, PinClass};
    let (_parent, session) = open();
    let session: Arc<dyn Database> = Arc::new(session);
    let applied = |tag, ops| {
        let Ok(Decision::Applied(done)) = wait(session.submit(&request(tag, ops))) else { panic!("not applied") };
        done.head.cut.through
    };
    let after = applied(1, vec![define()]);
    let now = wait(session.witnessed_time()).unwrap().0;
    let pin = Pin { id: 42, after, until: Timestamp(now + MINUTE), class: PinClass::Read };
    let mut lease = wait(session.clone().pin_lease(pin)).unwrap();
    wait(lease.renew(Timestamp(now + HOUR))).unwrap();
    let head = applied(2, vec![put(1, "a")]);
    assert_eq!(wait(session.raise_floor(head)).unwrap().floor.basis.version(), after);
    drop(lease);
    assert_eq!(wait(session.raise_floor(head)).unwrap().floor.basis.version(), head);
}

#[test]
fn an_embedded_handle_uses_the_sdk_storage_label() {
    assert_eq!(rtdb_embedded::STORAGE_CONTRACT_VERSION, rtdb_client_api::STORAGE_CONTRACT_VERSION);
    assert_eq!(rtdb_embedded::storage_fingerprint(), rtdb_client_api::storage_fingerprint());
    assert!(rtdb_embedded::storage_fingerprint().starts_with(rtdb_embedded::STORAGE_CONTRACT_VERSION));
}

#[test]
fn embedded_database_contract() {
    let (_directory, database) = open();
    wait(rtdb_conformance::check_database(&database)).unwrap();
}
