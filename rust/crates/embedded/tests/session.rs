//! The embedded database behind the interface that a hosted one has.
use rtdb_value::error::public;
use std::{future::Future, pin::pin, sync::Arc, task::{Context, Poll, Waker}};

use arrow_array::{Array, StringArray, TimestampMicrosecondArray};
use futures::StreamExt;
use rtdb_embedded::{EmbeddedConfig, EmbeddedDatabase};
use rtdb_client_api::{
    AnalyticalReader, ArrowScan, ChangeEvent, CutRecord, CutWriter, Database, Decision, Feed, Follow,
    ReadAt, ReadRequest, Schema, Settlement, SubmitError, TableSchema, TableState, ViewRequest, Verify, read_arrow_stream,
    changes::ChangeAction, filter::{Predicate, ValidSelect}, interest::{ChangeProjection, Selection},
    query::{
        Answer, Projection, Query, Shape,
    },
};
use rtdb_schema::model::{ColumnDef, ColumnType, IndexDef, IndexKind, Value};
use rtdb_read::{
    read::{AdapterRow, arrow_read_schema_with_system_from, ARROW_SYSTEM_FROM},
    view::{DistinctValue, ViewContent, ViewDef, ViewKind},
};
use rtdb_submit::submit::{EraseScope, Mutation, Term};
use {rtdb_storage_encoding::coord::{DatabaseId, Version}, rtdb_value::{error::Kind, timestamp::Timestamp}, rtdb_domain::{retry_identity::RetryIdentity, scope::ScopeFilter, table_versions::{VersionExpectation, VersionMismatch}}};

mod common;
use common::*;

fn open() -> (tempfile::TempDir, EmbeddedDatabase) {
    let parent = tempfile::tempdir().unwrap();
    let session = EmbeddedDatabase::open_local(parent.path().join("db"), config(), PRINCIPAL, ScopeFilter::Database).unwrap();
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
fn restricted_handles_cannot_change_retention_or_observe_erasure() {
    let (_parent, owner) = open();
    let head = commit(&owner, 1, vec![define(), put(1, "kept")]);
    let before = wait(owner.retained_floor()).unwrap();
    let restricted = owner.with_authority([5; 32], ScopeFilter::Denied);
    assert!(matches!(wait(restricted.raise_floor(head)).unwrap_err().kind, Kind::Forbidden(_)));
    assert!(matches!(restricted.is_erase_pending(&[7; 16]).unwrap_err().kind, Kind::Forbidden(_)));
    assert_eq!(wait(owner.retained_floor()).unwrap(), before);
    wait(owner.raise_floor(head)).unwrap();
}

#[test]
fn the_last_session_gives_the_directory_back() {
    let (parent, session) = open();
    commit(&session, 1, vec![define(), put(1, "a")]);
    let other = session.with_authority([5; 32], ScopeFilter::Database);
    drop(session);
    assert_eq!(count(&other, ReadAt::Head), 1);
    drop(other);
    assert!(EmbeddedDatabase::open_local(parent.path().join("db"), config(), PRINCIPAL, ScopeFilter::Database).is_ok());
}

#[test]
fn the_witnessed_time_is_that_of_the_log() {
    let parent = tempfile::tempdir().unwrap();
    let dial = Dial::at(START);
    let session = EmbeddedDatabase::open_local(parent.path().join("db"), at(&dial), PRINCIPAL, ScopeFilter::Database).unwrap();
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
fn borrowed_prefetch_preserves_the_cut_order_projection_and_observations() {
    use rtdb_read::filter::{Column, Compare, Filter};
    use rtdb_submit::submit::Guard;

    let (_parent, session) = open();
    let old = commit(&session, 1, vec![define(), put(1, "old"), put_of(2, "second", b"unit/second")]);
    commit(&session, 2, vec![put(1, "new")]);
    let point = |id| {
        let mut ask = notes(ReadAt::Head).asks.remove(0);
        ask.query.predicate.filter = Some(Filter::Compare { column: Column::Id, op: Compare::Eq, value: Value::Id(vec![id]) });
        ask
    };
    let mut keys = point(2);
    keys.query.shape = Shape::PrimaryRows {
        project: Projection::Columns(Default::default()), after: None, limit: 1, include_system_from: false,
    };
    let mut bounded = point(2);
    bounded.query.predicate.filter = Some(Filter::And(vec![
        Filter::Compare { column: Column::Id, op: Compare::Lt, value: Value::Id(vec![2, 0]) },
        Filter::Compare { column: Column::Id, op: Compare::Ge, value: Value::Id(vec![2]) },
    ]));
    let mut residual = point(2);
    residual.query.predicate.filter = Some(Filter::And(vec![
        Filter::Compare { column: Column::Id, op: Compare::Eq, value: Value::Id(vec![2]) },
        Filter::Compare { column: Column::Field("text".into()), op: Compare::Eq, value: Value::Utf8("other".into()) },
    ]));
    let asks = vec![point(2), point(3), point(1), keys, point(2), bounded, residual];
    for at in [ReadAt::Exact(old), ReadAt::Head] {
        for record in [false, true] {
            let batch = ReadRequest { at, asks: asks.clone(), record, verify: Verify::Record, ..Default::default() };
            let page = wait(session.read(&batch)).unwrap();
            assert_eq!(page.answers.len(), asks.len());
            assert_eq!(page.verified.as_ref().unwrap().cut(), page.cut);
            assert!(Arc::ptr_eq(&page.answers[0].def, &page.answers[4].def));
            for (answer, ask) in page.answers.iter().zip(&asks) {
                let single = ReadRequest { at, asks: vec![ask.clone()], record, ..Default::default() };
                let single = wait(session.read(&single)).unwrap();
                assert_eq!(single.cut, page.cut);
                assert_eq!(answer.answer, single.answers[0].answer);
                assert_eq!(answer.def, single.answers[0].def);
                assert_eq!(answer.observation.as_ref().map(|o| &o.recipe), single.answers[0].observation.as_ref().map(|o| &o.recipe));
            }
            assert!(matches!(&page.answers[1].answer, Answer::Rows { rows, resume: None } if rows.is_empty()));
            assert!(matches!(&page.answers[3].answer, Answer::Rows { rows, resume: None } if rows.len() == 1 && rows[0].0.columns.is_empty()));
            assert_eq!(page.answers[5].answer, page.answers[0].answer);
            assert!(matches!(&page.answers[6].answer, Answer::Rows { rows, resume: None } if rows.is_empty()));
        }
    }

    let batch = ReadRequest { asks, record: true, ..Default::default() };
    let mut page = wait(session.read(&batch)).unwrap();
    let absent = page.answers[1].observation.take().unwrap();
    let mut insert = request(3, vec![put(3, "third")]);
    insert.guards.push(Guard::Query(absent.clone()));
    assert!(matches!(wait(session.submit(&insert)), Ok(Decision::Applied(_))));
    let mut stale = request(4, vec![put(4, "fourth")]);
    stale.guards.push(Guard::Query(absent));
    assert!(matches!(wait(session.submit(&stale)), Ok(Decision::Refused { .. })));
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
    let largest = |content: ViewContent<AdapterRow>| {
        let ViewContent::Top(rows) = content else { panic!("a top") };
        rows.into_iter().map(|(row, _)| row.key.suffix[0]).collect::<Vec<_>>()
    };

    let (parent, session) = open();
    assert!(wait(session.apply_schema(&schema)).unwrap().stands());
    let before = commit(&session, 1, vec![sized(1, "a", 5), sized(2, "a", 7), sized(3, "a", 6), sized(4, "b", 9)]);
    commit(&session, 2, vec![sized(2, "b", 1), sized(4, "c", 9)]);
    drop(session);
    let session = EmbeddedDatabase::open_local(parent.path().join("db"), config(), PRINCIPAL, ScopeFilter::Database).unwrap();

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
    assert_eq!(refused.code.name, rtdb_schema::errors::READ_PAGE_BYTES.name);
}

#[test]
fn recording_an_answer_and_checking_its_cut_are_independent() {
    let (_parent, session) = open();
    let at = commit(&session, 1, vec![define(), put(1, "a")]);
    for record in [false, true] {
        for verify in [Verify::No, Verify::Record] {
            let request = ReadRequest { record, verify, ..notes(ReadAt::Exact(at)) };
            let page = wait(session.read(&request)).unwrap();
            assert_eq!(page.verified.is_some(), verify == Verify::Record);
            assert_eq!(page.answers[0].observation.is_some(), record);
        }
    }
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
    let session = EmbeddedDatabase::open_local(parent.path().join("db"), config(), PRINCIPAL, ScopeFilter::Database).unwrap();
    assert_eq!([record(&session, first), record(&session, second)], told);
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
    let database: EmbeddedDatabase = EmbeddedDatabase::open(&path, KEY, rtdb_effects::system::effects()).unwrap();
    client(&database);
    let mut write = request(1, vec![define(), put(1, "kept")]);
    write.database_id = rtdb_storage_encoding::coord::LogId::of(database.id()).bytes();
    assert_eq!(database.lookup(&write).unwrap(), None);
    let decision = wait(database.submit(&write)).unwrap();
    assert!(matches!(decision, Decision::Applied(_)));
    database.drive(true).unwrap();
    drop(database);
    let reopened = EmbeddedDatabase::open(&path, KEY, rtdb_effects::system::effects()).unwrap();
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
    let head = commit(&session, 2, vec![put(1, "a")]);
    for id in [10, 20] { assert_eq!(wait(feed.next()), Notice::Registered { id, after: at }); }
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

#[cfg(feature = "sim")]
#[test]
fn volatile_open_and_cow_fork_isolation_and_speed() {
    let effects = rtdb_effects::system::effects();
    let parent = EmbeddedDatabase::open_volatile(config(), PRINCIPAL, ScopeFilter::Database).unwrap();
    commit(&parent, 1, vec![define(), put(1, "root-a"), put(2, "root-b")]);
    assert_eq!(count(&parent, ReadAt::Head), 2);

    // O(1) CoW fork isolates child mutations from parent and sibling forks.
    let started = std::time::Instant::now();
    let mut forks = Vec::with_capacity(64);
    for _ in 0..64 {
        forks.push(parent.fork_volatile(effects.clone()).unwrap());
    }
    let per_fork_us = started.elapsed().as_micros() / 64;
    eprintln!("fork_volatile avg = {per_fork_us} us/fork (64 forks)");
    assert!(per_fork_us < 2_000, "fork_volatile should be sub-2ms/fork, got {per_fork_us} us");

    let child_a = &forks[0];
    let child_b = &forks[1];
    commit(child_a, 2, vec![put(3, "only-in-a")]);
    assert_eq!(count(child_a, ReadAt::Head), 3);
    assert_eq!(count(child_b, ReadAt::Head), 2);
    assert_eq!(count(&parent, ReadAt::Head), 2);

    // Parent can keep advancing independently without affecting child_b.
    commit(&parent, 3, vec![put(4, "parent-only")]);
    assert_eq!(count(&parent, ReadAt::Head), 3);
    assert_eq!(count(child_b, ReadAt::Head), 2);

    // Full Database conformance holds on a volatile database too.
    let fresh = EmbeddedDatabase::open_volatile(config(), PRINCIPAL, ScopeFilter::Database).unwrap();
    wait(rtdb_conformance::check_database(&fresh)).unwrap();
}

#[cfg(feature = "sim")]
#[test]
fn volatile_erase_and_count_contributors_roundtrip() {
    use rtdb_client_api::query::count_contributors;
    let db = EmbeddedDatabase::open_volatile(config(), PRINCIPAL, ScopeFilter::Database).unwrap();
    let mut row = match put(1, "sealed") {
        Mutation::Put { row, .. } => row,
        _ => unreachable!(),
    };
    row.units.insert(b"unit/secret-0".to_vec());
    commit(&db, 1, vec![define(), Mutation::Put { table: table(), row }]);

    // 1. CompleteCount -> CountContributors redemption
    let pred = Predicate {
        table: table(),
        partition_in: [KEY_PREFIX.to_vec()].into(),
        partition_prefixes: Default::default(),
        valid: ValidSelect::All,
        filter: None,
    };
    let count_q = Query {
        predicate: pred.clone(),
        shape: Shape::CompleteCount,
        staged: Default::default(),
        section_after: None,
    };
    let first = wait(db.read(&ReadRequest {
        at: ReadAt::Head,
        asks: vec![count_q.into()],
        record: true,
        verify: Verify::No,
        ..Default::default()
    })).expect("CompleteCount read");
    let obs = first.answers[0].observation.clone().expect("CompleteCount observation");
    let redeem_q = Query {
        predicate: pred,
        shape: Shape::CountContributors(count_contributors::Request {
            witness: obs,
            columns: Default::default(),
            after: None,
        }),
        staged: Default::default(),
        section_after: None,
    };
    let redeemed = wait(db.read(&ReadRequest {
        at: ReadAt::Exact(first.cut.basis.version()),
        asks: vec![redeem_q.into()],
        record: false,
        verify: Verify::Record,
        ..Default::default()
    })).expect("CountContributors read");
    let cc = redeemed.answers[0].count_contributors.as_ref().expect("count_contributors page");
    assert_eq!(cc.contributors.len(), 1);

    // 2. Erase sealed unit
    let erase_res = wait(db.submit(&request(2, vec![Mutation::Erase(EraseScope {
        scope_keys: [b"unit/secret-0".to_vec()].into(),
    })])));
    match erase_res {
        Ok(Decision::Applied(_)) => {}
        other => panic!("Erase failed: {other:?}"),
    }
    assert_eq!(count(&db, ReadAt::Head), 0);
}

/// Many small rows, each in a transaction of its own, so that an image has far more transactions than megabytes.
#[cfg(feature = "sim")]
fn writes_past_the_log_limit(session: &EmbeddedDatabase, size: usize) {
    commit(session, 1, vec![define()]);
    let writes = (80 << 20) / size;
    for write in 0..writes {
        let mut ask = request(2, vec![put_of((write % 200) as u8, &format!("{write}{}", "x".repeat(size)), KEY_PREFIX)]);
        let mut token = [9; 16];
        token[..8].copy_from_slice(&(write as u64).to_be_bytes());
        ask.retry_key = RetryIdentity::perpetual(token).unwrap();
        match wait(session.submit(&ask)) {
            Ok(Decision::Applied(_)) => {}
            other => panic!("write {write} of {size} bytes: {other:?}"),
        }
    }
}

#[cfg(feature = "sim")]
#[test]
fn a_session_keeps_writing_once_its_log_is_compacted() {
    use rtdb_embedded::{DiskFaults, FaultDisk, Simulation};
    let disk = Arc::new(FaultDisk::new(1, DiskFaults::NONE));
    let session = EmbeddedDatabase::open_memory(&Simulation::over(disk), config(), PRINCIPAL, ScopeFilter::Database).unwrap();
    writes_past_the_log_limit(&session, 30_000);
}
